//! Authentication terminates at the Flight SQL frontend. Sessions and passwords
//! never enter query plans, scheduling messages, or the write journal.
pub(crate) mod accounts;
mod administration;
mod identity;
mod middleware;
pub(crate) mod password;
mod record;
mod store;

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    future::Future,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};
use tonic::{
    metadata::{Ascii, MetadataMap, MetadataValue},
    Request, Status,
};
use zeroize::Zeroizing;

use crate::warehouse::{ScopedWarehouses, WarehouseBinding, WarehouseReader};

pub(crate) use accounts::AccountStamp;
use accounts::Accounts;
pub(crate) use administration::UserChange;
pub use identity::{IdentityProvider, VerifiedIdentity, VersionedIdentityProvider};
pub(crate) use middleware::AuthLayer;
pub(crate) use password::valid_username;
pub use password::MAX_PASSWORD;
pub use store::SessionStore;

/// How long a login waits for a password check to finish when all are busy.
const LOGIN_SLOT_WAIT: Duration = Duration::from_secs(2);

pub(crate) struct SessionLimits {
    pub(crate) ttl: Duration,
    pub(crate) max_sessions: usize,
    pub(crate) max_password_checks: usize,
}

#[derive(Clone, Default)]
pub(crate) struct Caller {
    pub(crate) principal: Option<Arc<str>>,
    pub(crate) session: Option<[u8; 32]>,
    pub(crate) warehouse: Option<WarehouseReader>,
    pub(crate) catalog_free: Option<uuid::Uuid>,
}

impl Caller {
    pub(crate) fn reject_catalog_free(&self) -> Result<(), Status> {
        if self.catalog_free.is_some() {
            return Err(crate::catalog_free::denied());
        }
        Ok(())
    }

    pub(crate) fn of<T>(request: &Request<T>) -> Self {
        request
            .extensions()
            .get::<Self>()
            .cloned()
            .unwrap_or_default()
    }
}

#[derive(Clone)]
struct Session {
    principal: Arc<str>,
    credential: SessionCredential,
    scope: SessionScope,
    expires: Instant,
}

#[derive(Clone, Copy)]
enum SessionCredential {
    Unversioned,
    Managed(AccountStamp),
    Versioned(VerifiedIdentity),
}

impl SessionCredential {
    fn managed_stamp(self) -> Option<AccountStamp> {
        match self {
            Self::Managed(stamp) => Some(stamp),
            _ => None,
        }
    }
}

#[derive(Clone)]
enum SessionScope {
    Fixed,
    Warehouse(WarehouseBinding),
    CatalogFree(uuid::Uuid),
}

enum Users {
    File(HashMap<String, Arc<password::Verifier>>),
    Managed(Accounts, Option<Arc<dyn IdentityProvider>>),
    ScopedIdentity {
        provider: ScopedIdentityProvider,
        catalog_free: Option<Arc<dyn crate::CatalogFreeSql>>,
    },
}

pub(crate) enum ScopedIdentityProvider {
    LoginOnly(Arc<dyn IdentityProvider>),
    Versioned(Arc<dyn VersionedIdentityProvider>),
}

impl ScopedIdentityProvider {
    async fn verify_login(
        &self,
        username: &str,
        password: &str,
    ) -> Result<(uuid::Uuid, SessionCredential), Status> {
        match self {
            Self::LoginOnly(provider) => Ok((
                verify_identity(provider.as_ref(), username, password).await?,
                SessionCredential::Unversioned,
            )),
            Self::Versioned(provider) => {
                let stamp = provider_call(provider.authenticate(username, password))
                    .await?
                    .ok_or_else(invalid)?;
                Ok((stamp.principal_id, SessionCredential::Versioned(stamp)))
            }
        }
    }
}

pub(crate) struct Auth {
    users: Users,
    dummy: password::Verifier,
    warehouses: Option<ScopedWarehouses>,
    // With a shared store this holds the sessions used on this frontend, and
    // the store decides whether each one is still signed in.
    sessions: Mutex<HashMap<[u8; 32], Session>>,
    shared: Option<Arc<dyn SessionStore>>,
    password_checks: Arc<tokio::sync::Semaphore>,
    limits: SessionLimits,
}

impl Auth {
    pub(crate) fn load(path: &Path, limits: SessionLimits) -> anyhow::Result<Arc<Self>> {
        Self::load_file(path, limits, None, None)
    }

    pub(crate) fn load_scoped(
        path: &Path,
        limits: SessionLimits,
        warehouses: ScopedWarehouses,
        shared: Option<Arc<dyn SessionStore>>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::load_file(path, limits, Some(warehouses), shared)
    }

    fn load_file(
        path: &Path,
        limits: SessionLimits,
        warehouses: Option<ScopedWarehouses>,
        shared: Option<Arc<dyn SessionStore>>,
    ) -> anyhow::Result<Arc<Self>> {
        let users = password::load(path)?
            .into_iter()
            .map(|(name, secret)| (name, Arc::new(secret)))
            .collect();
        Self::configured(Users::File(users), limits, warehouses, shared)
    }

    pub(crate) fn scoped_with_identity(
        limits: SessionLimits,
        provider: ScopedIdentityProvider,
        warehouses: ScopedWarehouses,
        catalog_free: Option<Arc<dyn crate::CatalogFreeSql>>,
        shared: Option<Arc<dyn SessionStore>>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::configured(
            Users::ScopedIdentity {
                provider,
                catalog_free,
            },
            limits,
            Some(warehouses),
            shared,
        )
    }

    pub(crate) async fn managed(
        database: &str,
        limits: SessionLimits,
    ) -> anyhow::Result<Arc<Self>> {
        Self::new(
            Users::Managed(Accounts::open(database).await?, None),
            limits,
        )
    }

    pub(crate) async fn managed_with_identity(
        database: &str,
        limits: SessionLimits,
        identity: Arc<dyn IdentityProvider>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::new(
            Users::Managed(Accounts::open(database).await?, Some(identity)),
            limits,
        )
    }

    fn new(users: Users, limits: SessionLimits) -> anyhow::Result<Arc<Self>> {
        Self::configured(users, limits, None, None)
    }

    fn configured(
        users: Users,
        limits: SessionLimits,
        warehouses: Option<ScopedWarehouses>,
        shared: Option<Arc<dyn SessionStore>>,
    ) -> anyhow::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            users,
            dummy: password::Verifier::derive(b"not a user credential")?,
            warehouses,
            sessions: Default::default(),
            shared,
            password_checks: Arc::new(tokio::sync::Semaphore::new(limits.max_password_checks)),
            limits,
        }))
    }

    pub(crate) async fn login(
        self: &Arc<Self>,
        metadata: &MetadataMap,
    ) -> Result<MetadataValue<Ascii>, Status> {
        let encoded = authorization(metadata)?
            .strip_prefix("Basic ")
            .ok_or_else(invalid)?;
        if encoded.len() > 1500 {
            return Err(invalid());
        }
        // Arrow Go (and therefore ADBC) uses unpadded Base64 for Basic auth.
        let credentials = Zeroizing::new(
            STANDARD
                .decode(encoded)
                .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(encoded))
                .map_err(|_| invalid())?,
        );
        let name_end = credentials
            .iter()
            .position(|&b| b == b':')
            .ok_or_else(invalid)?;
        let (name, password) = (&credentials[..name_end], &credentials[name_end + 1..]);
        if !(1..=64).contains(&name.len())
            || !(1..=password::MAX_PASSWORD).contains(&password.len())
        {
            return Err(invalid());
        }
        let username = std::str::from_utf8(name).map_err(|_| invalid())?.to_owned();
        let password = std::str::from_utf8(password).map_err(|_| invalid())?;
        let permit = tokio::time::timeout(
            LOGIN_SLOT_WAIT,
            self.password_checks.clone().acquire_owned(),
        )
        .await
        .map_err(|_| Status::resource_exhausted("Too many concurrent login attempts; retry later"))?
        .map_err(|_| Status::internal("Login verification failed"))?;
        let (account, verifier) = match &self.users {
            Users::ScopedIdentity { provider, .. } => {
                let (id, credential) = provider.verify_login(&username, password).await?;
                drop(credentials);
                let principal = identity_principal(id);
                let scope = if crate::catalog_free::requested(metadata)? {
                    if !crate::catalog_free::authorized(self.catalog_free_handler()?, id).await? {
                        return Err(crate::catalog_free::denied());
                    }
                    SessionScope::CatalogFree(id)
                } else {
                    let warehouses = self.warehouses.as_ref().ok_or_else(provider_unavailable)?;
                    SessionScope::Warehouse(
                        warehouses
                            .select(metadata, principal.clone(), Some(id))
                            .await?,
                    )
                };
                // Keep the login permit through the final provider check.
                return self.finish_login(principal, credential, scope).await;
            }
            Users::Managed(users, Some(identity)) => {
                let id = verify_identity(identity.as_ref(), &username, password).await?;
                drop(credentials);
                let account = users.enabled_stamp(id).await?.ok_or_else(invalid)?;
                return self
                    .finish_login(
                        identity_principal(account.id),
                        SessionCredential::Managed(account),
                        SessionScope::Fixed,
                    )
                    .await;
            }
            Users::File(users) => (None, users.get(&username).cloned()),
            Users::Managed(users, None) => match users.credentials(&username).await? {
                Some((account, verifier)) => (Some(account), Some(Arc::new(verifier))),
                None => (None, None),
            },
        };
        let auth = self.clone();
        let (valid, permit) = tokio::task::spawn_blocking(move || {
            let valid = verifier
                .as_deref()
                .unwrap_or(&auth.dummy)
                .verify(&credentials[name_end + 1..])
                && verifier.is_some();
            (valid, permit)
        })
        .await
        .map_err(|_| Status::internal("Login verification failed"))?;
        if !valid {
            return Err(invalid());
        }
        let principal =
            account.map_or_else(|| username.into(), |account| identity_principal(account.id));
        // Keep the login concurrency permit during optional catalog selection.
        let scope = match &self.warehouses {
            Some(warehouses) => {
                if crate::catalog_free::requested(metadata)? {
                    return Err(crate::catalog_free::denied());
                }
                SessionScope::Warehouse(warehouses.select(metadata, principal.clone(), None).await?)
            }
            None => SessionScope::Fixed,
        };
        drop(permit);
        let credential = account.map_or(SessionCredential::Unversioned, SessionCredential::Managed);
        self.finish_login(principal, credential, scope).await
    }

    async fn finish_login(
        &self,
        principal: Arc<str>,
        credential: SessionCredential,
        scope: SessionScope,
    ) -> Result<MetadataValue<Ascii>, Status> {
        self.reclaim_managed_at_capacity().await?;
        if !self.is_current(credential).await? {
            return Err(invalid());
        }
        let mut random = Zeroizing::new([0; 32]);
        SystemRandom::new()
            .fill(random.as_mut())
            .map_err(|_| Status::internal("Cannot create login session"))?;
        let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(random.as_ref()));
        let mut header: MetadataValue<Ascii> = format!("Bearer {}", token.as_str())
            .parse()
            .map_err(|_| Status::internal("Cannot encode login session"))?;
        header.set_sensitive(true);
        let id: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let session = Session {
            principal,
            credential,
            scope,
            expires: Instant::now() + self.limits.ttl,
        };
        let record = self
            .shared
            .is_some()
            .then(|| record::encode(&session, SystemTime::now() + self.limits.ttl));
        self.remember(id, session, true)?;
        if let (Some(shared), Some((record, expires_at))) = (&self.shared, record) {
            let saved = store_call(shared.insert(id, record, expires_at)).await;
            if !matches!(saved, Ok(true)) {
                self.forget(&id)?;
                saved?;
                return Err(Status::internal("Cannot create unique login session"));
            }
        }
        Ok(header)
    }

    // Add a session to this frontend's map, within its capacity.
    fn remember(&self, id: [u8; 32], session: Session, new: bool) -> Result<(), Status> {
        let mut sessions = self.sessions.lock().map_err(registry_unavailable)?;
        let now = Instant::now();
        sessions.retain(|_, session| session.expires > now);
        if !new && sessions.contains_key(&id) {
            return Ok(());
        }
        if sessions.len() >= self.limits.max_sessions {
            if let SessionCredential::Versioned(current) = session.credential {
                // Do not probe the provider for unrelated users. Even if the
                // currentness check raced a change, never remove newer stamps.
                sessions.retain(|_, session| {
                    !matches!(session.credential, SessionCredential::Versioned(old)
                        if old.principal_id == current.principal_id
                            && old.credential_revision < current.credential_revision)
                });
            }
        }
        if sessions.len() >= self.limits.max_sessions {
            return Err(Status::resource_exhausted(
                "Too many active login sessions; close unused connections or wait for them to expire",
            ));
        }
        match sessions.entry(id) {
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(session),
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(Status::internal("Cannot create unique login session"));
            }
        };
        Ok(())
    }

    pub(crate) async fn close(&self, id: &[u8; 32]) -> Result<(), Status> {
        self.forget(id)?;
        if let Some(shared) = &self.shared {
            store_call(shared.remove(*id)).await?;
        }
        Ok(())
    }

    fn forget(&self, id: &[u8; 32]) -> Result<(), Status> {
        self.sessions
            .lock()
            .map_err(registry_unavailable)?
            .remove(id);
        Ok(())
    }

    // Used under the handle lock. CloseSession revokes first, releases the
    // session lock, then purges handles, so a late planner cannot recreate them.
    pub(crate) fn with_live_sessions<T>(
        &self,
        f: impl FnOnce(&dyn Fn(&[u8; 32]) -> bool) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let sessions = self
            .sessions
            .lock()
            .map_err(|_| Status::internal("Session registry unavailable"))?;
        let now = Instant::now();
        f(&|id| {
            sessions
                .get(id)
                .is_some_and(|session| session.expires > now)
        })
    }

    async fn is_current(&self, credential: SessionCredential) -> Result<bool, Status> {
        match (&self.users, credential) {
            (
                Users::File(_)
                | Users::ScopedIdentity {
                    provider: ScopedIdentityProvider::LoginOnly(_),
                    ..
                },
                SessionCredential::Unversioned,
            ) => Ok(true),
            (Users::Managed(users, _), SessionCredential::Managed(account)) => {
                users.is_current(account).await
            }
            (
                Users::ScopedIdentity {
                    provider: ScopedIdentityProvider::Versioned(provider),
                    ..
                },
                SessionCredential::Versioned(stamp),
            ) => provider_call(provider.is_current(stamp)).await,
            _ => Ok(false),
        }
    }

    async fn reclaim_managed_at_capacity(&self) -> Result<(), Status> {
        let Users::Managed(users, _) = &self.users else {
            return Ok(());
        };
        let candidates = {
            let mut sessions = self.sessions.lock().map_err(registry_unavailable)?;
            let now = Instant::now();
            sessions.retain(|_, session| session.expires > now);
            if sessions.len() < self.limits.max_sessions {
                return Ok(());
            }
            sessions
                .iter()
                .filter_map(|(id, session)| session.credential.managed_stamp().map(|s| (*id, s)))
                .collect::<Vec<_>>()
        };
        let ids = candidates
            .iter()
            .map(|(_, account)| account.id)
            .collect::<Vec<_>>();
        let revisions = users.active_revisions(&ids).await?;
        let mut sessions = self.sessions.lock().map_err(registry_unavailable)?;
        for (id, account) in candidates {
            if revisions.get(&account.id) != Some(&account.revision) {
                sessions.remove(&id);
            }
        }
        Ok(())
    }

    async fn authenticate(&self, token: &str) -> Result<Caller, Status> {
        if token.len() != 43 {
            return Err(invalid());
        }
        let id: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.recheck_session(id).await
    }

    pub(crate) async fn recheck_session(&self, id: [u8; 32]) -> Result<Caller, Status> {
        let before = self.live_session(&id).await?;
        let (warehouse, catalog_free) = match &before.scope {
            SessionScope::Fixed => (None, None),
            SessionScope::Warehouse(binding) => {
                let warehouses = self.warehouses.as_ref().ok_or_else(expired)?;
                let Some(reader) = warehouses.recheck(before.principal, binding).await? else {
                    self.close(&id).await?;
                    return Err(Status::permission_denied("Warehouse access denied"));
                };
                (Some(reader), None)
            }
            SessionScope::CatalogFree(principal) => {
                if !crate::catalog_free::authorized(self.catalog_free_handler()?, *principal)
                    .await?
                {
                    self.close(&id).await?;
                    return Err(crate::catalog_free::denied());
                }
                (None, Some(*principal))
            }
        };
        // Check the original stamp after async scope checks, not a new one.
        if !self.is_current(before.credential).await? {
            self.close(&id).await?;
            return Err(expired());
        }
        // Logout or expiration may have happened during an async check.
        let session = self.local_session(&id)?;
        Ok(Caller {
            principal: Some(session.principal),
            session: Some(id),
            warehouse,
            catalog_free,
        })
    }

    pub(crate) fn catalog_free_handler(&self) -> Result<&dyn crate::CatalogFreeSql, Status> {
        match &self.users {
            Users::ScopedIdentity {
                catalog_free: Some(handler),
                ..
            } => Ok(handler.as_ref()),
            _ => Err(crate::catalog_free::denied()),
        }
    }

    // With a shared store, the store decides whether the session is signed in.
    // A session from another frontend is rebuilt here and checked like a new
    // login; the caller then rechecks its credential and warehouse access.
    async fn live_session(&self, id: &[u8; 32]) -> Result<Session, Status> {
        let Some(shared) = &self.shared else {
            return self.local_session(id);
        };
        let Some(saved) = store_call(shared.get(*id)).await? else {
            self.forget(id)?;
            return Err(expired());
        };
        if let Ok(session) = self.local_session(id) {
            return Ok(session);
        }
        // Boxed: rebuilding a warehouse binding nests deeply inside the
        // middleware future.
        let session = Box::pin(record::decode(&saved, self.warehouses.as_ref()))
            .await?
            .ok_or_else(expired)?;
        self.remember(*id, session.clone(), false)?;
        Ok(session)
    }

    fn local_session(&self, id: &[u8; 32]) -> Result<Session, Status> {
        self.sessions
            .lock()
            .map_err(registry_unavailable)?
            .get(id)
            .filter(|session| session.expires > Instant::now())
            .cloned()
            .ok_or_else(expired)
    }
}

async fn verify_identity(
    identity: &dyn IdentityProvider,
    username: &str,
    password: &str,
) -> Result<uuid::Uuid, Status> {
    provider_call(identity.authenticate(username, password))
        .await?
        .ok_or_else(invalid)
}

async fn provider_call<T>(work: impl Future<Output = anyhow::Result<T>>) -> Result<T, Status> {
    tokio::time::timeout(Duration::from_secs(5), work)
        .await
        .map_err(|_| provider_unavailable())?
        .map_err(|_| provider_unavailable())
}

async fn store_call<T>(work: impl Future<Output = anyhow::Result<T>>) -> Result<T, Status> {
    let unavailable = || Status::unavailable("Session store unavailable");
    tokio::time::timeout(Duration::from_secs(5), work)
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())
}

fn identity_principal(id: uuid::Uuid) -> Arc<str> {
    // A colon is not legal in a legacy file username.
    format!("account:{id}").into()
}

fn provider_unavailable() -> Status {
    Status::unavailable("Identity provider unavailable")
}

fn authorization(headers: &MetadataMap) -> Result<&str, Status> {
    let all = headers.get_all("authorization");
    let mut values = all.iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or_else(invalid)?;
    if values.next().is_some() {
        return Err(invalid());
    }
    Ok(value)
}

fn registry_unavailable<T>(_: std::sync::PoisonError<T>) -> Status {
    Status::internal("Session registry unavailable")
}

fn expired() -> Status {
    Status::unauthenticated("Flight SQL session is invalid or expired; reconnect")
}

fn invalid() -> Status {
    Status::unauthenticated("Invalid or missing Flight SQL credentials")
}
