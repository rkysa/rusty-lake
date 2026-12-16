//! Operations which need the original, bound catalog identity in addition to
//! the common write ledger. Keep the proof attached to the journal that read it.
use super::{scoped_postgres::PgJournal, *};
use crate::control::Control;

pub(crate) enum Proof {
    File(VerifiedScopedCommit),
    Postgres(Arc<PgJournal>, String, i64),
}

impl Proof {
    pub(crate) async fn record(self) -> Result<(), Status> {
        match self {
            Self::File(proof) => blocking(move || proof.record()).await,
            Self::Postgres(journal, id, rows) => journal.committed(&id, rows).await,
        }
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, Status> + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| recovery_unavailable())?
}

fn unbound() -> Status {
    Status::permission_denied("No bound warehouse journal")
}

impl Control {
    pub(crate) async fn verify_scoped_commit(&self, id: &str) -> Result<Option<Proof>, Status> {
        match self {
            Self::Local(j) => Ok(j.verify_scoped_commit(id).await?.map(Proof::File)),
            Self::ScopedPostgres(j) => Ok(j
                .proof(id)
                .await?
                .map(|rows| Proof::Postgres(j.clone(), id.into(), rows))),
            Self::Postgres(_) => Err(unbound()),
        }
    }

    pub(super) async fn scoped_request(
        &self,
        id: &str,
        key: &Key,
        sql: &str,
        owner: &str,
    ) -> Result<Option<Operation>, Status> {
        match self {
            Self::Local(j) => j.scoped_request(id, key, sql, owner),
            Self::ScopedPostgres(j) => {
                let op = j.request(id).await?;
                if let Some(op) = &op {
                    op.check_request(sql, Some(key), Some(owner))?;
                }
                Ok(op)
            }
            Self::Postgres(_) => Err(unbound()),
        }
    }

    pub(crate) async fn record_absent_drop(
        &self,
        snapshot: lance::ScopedCatalogSnapshot,
        parent: Option<uuid::Uuid>,
        key: Key,
        sql: String,
        request: String,
        actor: String,
    ) -> Result<(), Status> {
        match self {
            Self::Local(j) => {
                let journal = j.clone();
                blocking(move || {
                    journal.record_absent_drop(&snapshot, parent, key, sql, request, actor)
                })
                .await
            }
            Self::ScopedPostgres(j) => {
                let op =
                    absent_drop::receipt(&j.scope, &snapshot, parent, key, sql, request, actor)?;
                j.insert(op).await.map(|_| ())
            }
            Self::Postgres(_) => Err(unbound()),
        }
    }

    pub(crate) async fn begin_object_drop(
        &self,
        key: Key,
        sql: String,
        intent: lance::WriteIntent,
        request: String,
        actor: String,
        original: DroppedObject,
    ) -> Result<Operation, Status> {
        match self {
            Self::Local(j) => {
                let journal = j.clone();
                blocking(move || {
                    journal.begin_object_drop(key, &sql, intent, &request, &actor, original)
                })
                .await
            }
            Self::ScopedPostgres(j) => {
                j.insert(Operation::pending(
                    key,
                    &sql,
                    intent,
                    Some(request),
                    Some(actor),
                    Some(BoundCatalogEffect::Drop(original)),
                ))
                .await
            }
            Self::Postgres(_) => Err(unbound()),
        }
    }

    pub(crate) async fn begin_table_owner_transfer(
        &self,
        key: Key,
        sql: String,
        intent: lance::WriteIntent,
        request: String,
        actor: String,
        transfer: TableOwnerTransfer,
    ) -> Result<Operation, Status> {
        match self {
            Self::Local(j) => {
                let journal = j.clone();
                blocking(move || {
                    journal
                        .begin_table_owner_transfer(key, &sql, intent, &request, &actor, transfer)
                })
                .await
            }
            Self::ScopedPostgres(j) => {
                j.insert(Operation::pending(
                    key,
                    &sql,
                    intent,
                    Some(request),
                    Some(actor),
                    Some(BoundCatalogEffect::Transfer(transfer)),
                ))
                .await
            }
            Self::Postgres(_) => Err(unbound()),
        }
    }
}

impl PgJournal {
    pub(crate) async fn begin_request(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request: Option<String>,
        actor: Option<String>,
    ) -> Result<Operation, Status> {
        self.insert(Operation::pending(key, sql, intent, request, actor, None))
            .await
    }
}
