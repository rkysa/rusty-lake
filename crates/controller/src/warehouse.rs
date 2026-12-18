//! Bind a warehouse at login and recheck access without changing the binding.
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use lance::LanceCatalog;
use tonic::{metadata::MetadataMap, Status};
use uuid::Uuid;

use crate::{ExtensionCaller, ScopedReadAccess};

pub(crate) mod journals;
use journals::{ScopedJournals, WarehouseWrite};

#[cfg(test)]
mod revision_tests;
#[cfg(test)]
mod tests;

/// Flight SQL handshake metadata key for selecting a warehouse in scoped read mode.
pub const WAREHOUSE_HEADER: &str = "x-rusty-lake-warehouse";

const AUTHORIZATION_TIMEOUT: Duration = Duration::from_secs(5);

fn valid_warehouse_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

type Callback<T> = dyn Fn(ExtensionCaller, String) -> Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send>>
    + Send
    + Sync;

pub(crate) type TableOwnerResolver = dyn Fn(String, String) -> Pin<Box<dyn Future<Output = anyhow::Result<Option<Uuid>>> + Send>>
    + Send
    + Sync;

#[derive(Clone)]
pub(crate) struct WarehouseBinding {
    id: Arc<str>,
    catalog: Arc<LanceCatalog>,
    principal_id: Uuid,
    ownership_subject: Uuid,
    admission_revision: Option<Uuid>,
    write_state: Option<Arc<WarehouseWrite>>,
}

/// The parts of a binding that another frontend needs to rebuild it.
pub(crate) struct SavedBinding {
    pub(crate) id: String,
    pub(crate) principal_id: Uuid,
    pub(crate) ownership_subject: Uuid,
    pub(crate) admission_revision: Option<Uuid>,
}

impl WarehouseBinding {
    pub(crate) fn saved(&self) -> SavedBinding {
        SavedBinding {
            id: self.id.to_string(),
            principal_id: self.principal_id,
            ownership_subject: self.ownership_subject,
            admission_revision: self.admission_revision,
        }
    }
}

#[derive(Clone)]
pub(crate) struct WarehouseReader {
    pub(crate) id: Arc<str>,
    pub(crate) catalog: Arc<LanceCatalog>,
    pub(crate) access: Arc<ScopedReadAccess>,
    pub(crate) write_state: Option<Arc<WarehouseWrite>>,
}

type Selection = Option<(Arc<LanceCatalog>, Uuid)>;

pub(crate) struct ScopedWarehouses {
    select: Box<Callback<Selection>>,
    recheck: Box<Callback<Option<ScopedReadAccess>>>,
    journals: ScopedJournals,
    admission_revisions: bool,
}

impl ScopedWarehouses {
    pub(crate) fn new<F, Fut, C, Check>(select: F, recheck: C, journals: ScopedJournals) -> Self
    where
        F: Fn(ExtensionCaller, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Selection>> + Send + 'static,
        C: Fn(ExtensionCaller, String) -> Check + Send + Sync + 'static,
        Check: Future<Output = anyhow::Result<Option<ScopedReadAccess>>> + Send + 'static,
    {
        Self {
            select: Box::new(move |caller, requested| Box::pin(select(caller, requested))),
            recheck: Box::new(move |caller, bound| Box::pin(recheck(caller, bound))),
            journals,
            admission_revisions: false,
        }
    }

    pub(crate) fn with_admission_revisions(mut self, enabled: bool) -> Self {
        self.admission_revisions = enabled;
        self
    }

    pub(crate) async fn select(
        &self,
        metadata: &MetadataMap,
        principal: Arc<str>,
        verified_id: Option<Uuid>,
    ) -> Result<WarehouseBinding, Status> {
        let invalid = || Status::invalid_argument("Supply one valid warehouse ID at login");
        let headers = metadata.get_all(WAREHOUSE_HEADER);
        let mut values = headers.iter();
        let requested = values
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or_else(invalid)?;
        if values.next().is_some() || !valid_warehouse_id(requested) {
            return Err(invalid());
        }
        let unavailable = || Status::unavailable("Warehouse catalog unavailable");
        let (catalog, principal_id) = self
            .catalog(principal.clone(), requested, verified_id)
            .await?;
        let (admission_revision, ownership_subject) = if self.admission_revisions {
            let access = tokio::time::timeout(
                AUTHORIZATION_TIMEOUT,
                (self.recheck)(ExtensionCaller(Some(principal)), requested.to_owned()),
            )
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
            access
                .filter(|a| {
                    a.principal.id == principal_id && !a.principal.ownership_subject.is_nil()
                })
                .and_then(|a| {
                    a.admission_revision
                        .map(|rev| (Some(rev), a.principal.ownership_subject))
                })
                .ok_or_else(|| Status::permission_denied("Warehouse admission unavailable"))?
        } else {
            (None, principal_id)
        };
        let write_state = self.write_state(requested, &catalog).await?;
        Ok(WarehouseBinding {
            id: requested.into(),
            catalog,
            principal_id,
            ownership_subject,
            admission_revision,
            write_state,
        })
    }

    /// Rebuild a binding saved by another frontend. The catalog must still
    /// resolve to the same account; callers then recheck access as usual.
    pub(crate) async fn restore(
        &self,
        principal: Arc<str>,
        saved: SavedBinding,
    ) -> Result<WarehouseBinding, Status> {
        if !valid_warehouse_id(&saved.id) {
            return Err(Status::permission_denied("Warehouse access denied"));
        }
        let (catalog, principal_id) = self
            .catalog(principal, &saved.id, Some(saved.principal_id))
            .await?;
        let write_state = self.write_state(&saved.id, &catalog).await?;
        Ok(WarehouseBinding {
            id: saved.id.into(),
            catalog,
            principal_id,
            ownership_subject: saved.ownership_subject,
            admission_revision: saved.admission_revision,
            write_state,
        })
    }

    async fn catalog(
        &self,
        principal: Arc<str>,
        requested: &str,
        expected: Option<Uuid>,
    ) -> Result<(Arc<LanceCatalog>, Uuid), Status> {
        let unavailable = || Status::unavailable("Warehouse catalog unavailable");
        let (catalog, principal_id) = tokio::time::timeout(
            AUTHORIZATION_TIMEOUT,
            (self.select)(ExtensionCaller(Some(principal)), requested.to_owned()),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?
        .filter(|(_, principal_id)| expected.is_none_or(|id| *principal_id == id))
        .ok_or_else(|| Status::permission_denied("Warehouse access denied"))?;
        if !catalog.has_explicit_storage_scope() {
            return Err(unavailable());
        }
        Ok((catalog, principal_id))
    }

    async fn write_state(
        &self,
        requested: &str,
        catalog: &Arc<LanceCatalog>,
    ) -> Result<Option<Arc<WarehouseWrite>>, Status> {
        let unavailable = || Status::unavailable("Warehouse catalog unavailable");
        tokio::time::timeout(
            AUTHORIZATION_TIMEOUT,
            self.journals.select(requested, catalog),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())
    }

    pub(crate) async fn recheck(
        &self,
        principal: Arc<str>,
        binding: &WarehouseBinding,
    ) -> Result<Option<WarehouseReader>, Status> {
        let unavailable = || Status::unavailable("Warehouse authorization unavailable");
        let access = tokio::time::timeout(
            AUTHORIZATION_TIMEOUT,
            (self.recheck)(ExtensionCaller(Some(principal)), binding.id.to_string()),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
        // A session that began on a standby gains writes after takeover.
        let write_state = match &binding.write_state {
            None if self.journals.postgres_owned() => {
                self.write_state(&binding.id, &binding.catalog).await?
            }
            state => state.clone(),
        };
        Ok(access
            .filter(|access| {
                access.principal.id == binding.principal_id
                    && access.principal.ownership_subject == binding.ownership_subject
                    && binding
                        .admission_revision
                        .is_none_or(|saved| access.admission_revision == Some(saved))
            })
            .map(|access| WarehouseReader {
                id: binding.id.clone(),
                catalog: binding.catalog.clone(),
                access: Arc::new(access),
                write_state,
            }))
    }
}
