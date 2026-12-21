//! Common control ledger interface; local backend is retained for development.
use super::journal::{scoped_postgres::PgJournal, Journal, Key, Operation, PendingOperations};
use super::postgres::{Postgres, OPAQUE_URI};
use std::sync::Arc;
use tonic::Status;

pub(crate) enum Control {
    Local(Arc<Journal>),
    Postgres(Postgres),
    ScopedPostgres(Arc<PgJournal>),
}
impl From<Journal> for Control {
    fn from(value: Journal) -> Self {
        Self::Local(Arc::new(value))
    }
}
impl Control {
    /// Refuse new writes early while this journal owner shuts down.
    pub(crate) fn admitting(&self) -> Result<(), Status> {
        match self {
            Self::ScopedPostgres(p) => p.admitting(),
            _ => Ok(()),
        }
    }
    pub(crate) async fn operations(&self) -> Result<Vec<Operation>, Status> {
        match self {
            Self::Local(j) => j.operations(),
            Self::Postgres(p) => p.operations().await,
            Self::ScopedPostgres(p) => p.operations(false).await,
        }
    }
    /// A lost worker reply needs only the admitted operation, not every receipt.
    pub(crate) async fn operation(&self, id: &str) -> Result<Operation, Status> {
        match self {
            Self::ScopedPostgres(p) => p.operation(id).await,
            _ => self
                .operations()
                .await?
                .into_iter()
                .find(|op| op.id == id)
                .ok_or_else(|| Status::not_found("Unknown write operation")),
        }
    }
    async fn unresolved(&self) -> Result<Vec<Operation>, Status> {
        match self {
            Self::ScopedPostgres(p) => p.operations(true).await,
            _ => Ok(self
                .operations()
                .await?
                .into_iter()
                .filter(|op| op.state == "pending")
                .collect()),
        }
    }
    pub(crate) async fn pending_scoped_operations(&self) -> Result<PendingOperations, Status> {
        match self {
            Self::Local(j) => j.pending_scoped_operations(),
            Self::ScopedPostgres(j) => j.inspect().await,
            Self::Postgres(_) => Err(Status::permission_denied("No bound warehouse journal")),
        }
    }

    #[cfg(test)]
    pub(crate) async fn begin(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
    ) -> Result<Operation, Status> {
        match self {
            Self::Local(j) => j.begin(key, sql, intent),
            Self::Postgres(p) => p.begin(key, sql, intent).await,
            Self::ScopedPostgres(_) => Err(Status::invalid_argument("Missing warehouse actor")),
        }
    }
    pub(crate) async fn begin_request(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<Operation, Status> {
        match self {
            Self::Local(j) => j.begin_request(key, sql, intent, request_id, owner),
            Self::Postgres(p) => p.begin_request(key, sql, intent, request_id, owner).await,
            Self::ScopedPostgres(p) => p.begin_request(key, sql, intent, request_id, owner).await,
        }
    }
    pub(crate) async fn request_result(
        &self,
        id: &str,
        sql: &str,
        key: Option<&Key>,
        owner: Option<&str>,
    ) -> Result<Option<i64>, Status> {
        self.reconcile(None).await?;
        let op = match self {
            Self::ScopedPostgres(p) => p.finished_request(id).await?,
            _ => self
                .operations()
                .await?
                .into_iter()
                .find(|o| o.request_id.as_deref() == Some(id)),
        };
        if let Some(op) = op {
            op.check_request(sql, key, owner)?;
            return match op.state.as_str() {
                "committed" => Ok(op.rows),
                "fenced" => Err(Status::aborted("Request was fenced without publication; use a new ID only for a new intentional attempt")),
                _ => Err(Status::failed_precondition(format!("Request remains pending as operation {}; recover it, do not resubmit under another ID",op.id))),
            };
        }
        Ok(None)
    }
    pub(crate) async fn committed(&self, id: &str, rows: i64) -> Result<(), Status> {
        match self {
            Self::Local(j) if j.is_scoped() => {
                let j = j.clone();
                let id = id.to_owned();
                tokio::task::spawn_blocking(move || j.committed(&id, rows))
                    .await
                    .map_err(|_| Status::unavailable("Warehouse journal unavailable"))?
            }
            Self::Local(j) => j.committed(id, rows),
            Self::Postgres(p) => p.terminal(id, "committed", Some(rows)).await,
            Self::ScopedPostgres(p) => p.committed(id, rows).await,
        }
    }
    async fn resolution(&self, id: &str, resolution: lance::WriteResolution) -> Result<(), Status> {
        match resolution {
            lance::WriteResolution::Committed(rows) => {
                self.committed(
                    id,
                    i64::try_from(rows).map_err(|_| Status::internal("Write count overflow"))?,
                )
                .await
            }
            lance::WriteResolution::Fenced => match self {
                Self::Postgres(p) => p.terminal(id, "fenced", None).await,
                Self::Local(_) | Self::ScopedPostgres(_) => {
                    unreachable!("reconciliation delegated")
                }
            },
            lance::WriteResolution::Unresolved => Ok(()),
        }
    }
    pub(crate) async fn reconcile(&self, key: Option<&Key>) -> Result<(), Status> {
        match self {
            Self::Local(j) => return j.reconcile(key).await,
            Self::ScopedPostgres(j) => return j.reconcile(key).await,
            Self::Postgres(_) => (),
        }
        for op in self.operations().await?.into_iter().filter(|o| {
            o.state == "pending" && o.intent.uri != OPAQUE_URI && key.is_none_or(|k| k == &o.key)
        }) {
            if let Ok(resolution) = lance::resolve_write(&op.intent).await {
                self.resolution(&op.id, resolution).await?;
            }
        }
        Ok(())
    }
    pub(crate) async fn admit(&self, key: &Key) -> Result<(), Status> {
        if let Self::Local(j) = self {
            return j.admit(key).await;
        }
        self.reconcile(Some(key)).await?;
        if let Some(op) = self.unresolved().await?.into_iter().find(|o| {
            &o.key == key
                || o.intent.uri == OPAQUE_URI
                || o.intent.kind == lance::WriteKind::Catalog
        }) {
            if matches!(self, Self::ScopedPostgres(_)) {
                return Err(super::journal::blocked(&op.id, true));
            }
            return Err(Status::failed_precondition(format!(
                "Unresolved operation {} blocks write; inspect system.write_operations",
                op.id
            )));
        }
        Ok(())
    }
    pub(crate) async fn admit_namespace_change(&self) -> Result<(), Status> {
        if let Self::Local(j) = self {
            return j.admit_namespace_change();
        }
        if let Self::ScopedPostgres(j) = self {
            j.reconcile(None).await?;
        }
        if !self.unresolved().await?.is_empty() {
            return Err(Status::failed_precondition(
                "Namespace changes blocked by unresolved operations",
            ));
        }
        Ok(())
    }
    /// DDL/ingestion lack fixed-slot commit identities. In PG mode persist a
    /// global barrier before side effects; no automatic recovery or clearing.
    #[cfg(test)]
    pub(crate) async fn begin_opaque(
        &self,
        key: Key,
        sql: &str,
    ) -> Result<Option<Operation>, Status> {
        if let Self::Local(_) = self {
            return Ok(None);
        }
        let intent = lance::WriteIntent {
            kind: lance::WriteKind::Dml,
            uri: OPAQUE_URI.into(),
            read_version: 1,
            mutation_id: String::new(),
            creation_transaction: "opaque".into(),
        };
        self.begin(key, sql, intent).await.map(Some)
    }
    pub(crate) async fn recover(&self, id: &str) -> Result<Operation, Status> {
        match self {
            Self::Local(j) => return j.recover(id).await,
            Self::ScopedPostgres(j) => return j.recover(id).await,
            Self::Postgres(_) => (),
        }
        let op = self.operation(id).await?;
        if op.state == "pending" {
            if op.intent.uri == OPAQUE_URI || op.intent.mutation_id.is_empty() {
                return Err(Status::failed_precondition("DDL/ingestion or legacy operation has no fencing identity; barrier retained. Manual quiescence and operator investigation required."));
            }
            let resolution = lance::fence_write(&op.intent)
                .await
                .map_err(|_| Status::unknown("Recovery unresolved; barrier retained"))?;
            self.resolution(id, resolution).await?;
        }
        let op = self.operation(id).await?;
        if op.state == "pending" {
            return Err(Status::failed_precondition(
                "No conclusive commit or fence; barrier retained",
            ));
        }
        Ok(op)
    }
}
