//! The non-secret session record kept in a shared [`super::SessionStore`].
use std::{
    num::NonZeroU64,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use tonic::Status;
use uuid::Uuid;

use super::{AccountStamp, Session, SessionCredential, SessionScope, VerifiedIdentity};
use crate::warehouse::{SavedBinding, ScopedWarehouses};

// Bump this when the format changes. Frontends reject other versions, so
// clients sign in again instead of reading a record they do not understand.
const VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Record {
    version: u8,
    principal: String,
    credential: Credential,
    scope: Scope,
    expires_unix_ms: u64,
}

#[derive(Serialize, Deserialize)]
enum Credential {
    Unversioned,
    Managed { account: Uuid, revision: i64 },
    Versioned { principal: Uuid, revision: u64 },
}

#[derive(Serialize, Deserialize)]
enum Scope {
    Fixed,
    Warehouse {
        id: String,
        principal: Uuid,
        ownership_subject: Uuid,
        admission_revision: Option<Uuid>,
    },
    CatalogFree(Uuid),
}

pub(super) fn encode(session: &Session, expires_at: SystemTime) -> (Vec<u8>, SystemTime) {
    let record = Record {
        version: VERSION,
        principal: session.principal.to_string(),
        credential: match session.credential {
            SessionCredential::Unversioned => Credential::Unversioned,
            SessionCredential::Managed(stamp) => Credential::Managed {
                account: stamp.id,
                revision: stamp.revision,
            },
            SessionCredential::Versioned(stamp) => Credential::Versioned {
                principal: stamp.principal_id,
                revision: stamp.credential_revision.get(),
            },
        },
        scope: match &session.scope {
            SessionScope::Fixed => Scope::Fixed,
            SessionScope::Warehouse(binding) => {
                let saved = binding.saved();
                Scope::Warehouse {
                    id: saved.id,
                    principal: saved.principal_id,
                    ownership_subject: saved.ownership_subject,
                    admission_revision: saved.admission_revision,
                }
            }
            SessionScope::CatalogFree(principal) => Scope::CatalogFree(*principal),
        },
        expires_unix_ms: unix_ms(expires_at),
    };
    let bytes = serde_json::to_vec(&record).expect("session records always serialize");
    (bytes, expires_at)
}

/// Rebuild a saved session. `None` means it expired or cannot be read here.
pub(super) async fn decode(
    bytes: &[u8],
    warehouses: Option<&ScopedWarehouses>,
) -> Result<Option<Session>, Status> {
    let Ok(record) = serde_json::from_slice::<Record>(bytes) else {
        return Ok(None);
    };
    let remaining = record
        .expires_unix_ms
        .saturating_sub(unix_ms(SystemTime::now()));
    if record.version != VERSION || remaining == 0 {
        return Ok(None);
    }
    let credential = match record.credential {
        Credential::Unversioned => SessionCredential::Unversioned,
        Credential::Managed { account, revision } => SessionCredential::Managed(AccountStamp {
            id: account,
            revision,
        }),
        Credential::Versioned {
            principal,
            revision,
        } => match NonZeroU64::new(revision) {
            Some(revision) => SessionCredential::Versioned(VerifiedIdentity {
                principal_id: principal,
                credential_revision: revision,
            }),
            None => return Ok(None),
        },
    };
    let principal: std::sync::Arc<str> = record.principal.into();
    let scope = match record.scope {
        Scope::Fixed => SessionScope::Fixed,
        Scope::CatalogFree(principal) => SessionScope::CatalogFree(principal),
        Scope::Warehouse {
            id,
            principal: principal_id,
            ownership_subject,
            admission_revision,
        } => {
            let Some(warehouses) = warehouses else {
                return Ok(None);
            };
            let saved = SavedBinding {
                id,
                principal_id,
                ownership_subject,
                admission_revision,
            };
            SessionScope::Warehouse(warehouses.restore(principal.clone(), saved).await?)
        }
    };
    Ok(Some(Session {
        principal,
        credential,
        scope,
        expires: Instant::now() + Duration::from_millis(remaining),
    }))
}

fn unix_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).map_or(0, |elapsed| {
        elapsed.as_millis().try_into().unwrap_or(u64::MAX)
    })
}
