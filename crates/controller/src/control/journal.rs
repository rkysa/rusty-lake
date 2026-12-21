//! One-host durable intent ledger. Atomic replacement + fsync before submission.
//! This does not elect an owner across independent hosts. Explicit offline write
//! recovery can occupy a worker's fixed manifest slot with a durable fence.
use crate::{
    authorization::{owner_statement, Resource},
    catalog::{indexes, management},
};
use lance::{NamespaceIdentity, NamespaceOwner, ObjectPath, RelationKind};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, TryLockError},
};
use tonic::Status;

#[path = "absent_drop.rs"]
mod absent_drop;
#[path = "cold_journal.rs"]
mod cold;
#[path = "scoped_access.rs"]
mod scoped_access;
#[path = "scoped_postgres.rs"]
pub(crate) mod scoped_postgres;
pub use cold::ColdScopedJournal;

pub(crate) type Key = [String; 3];
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Operation {
    pub id: String,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub key: Key,
    pub sql: String,
    pub intent: lance::WriteIntent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_view: Option<NamespaceIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_table: Option<NamespaceIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped_namespace: Option<NamespaceIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub absent_parent: Option<uuid::Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table_owner_transfer: Option<TableOwnerTransfer>,
    pub state: String,
    pub rows: Option<i64>,
    /// Marks the write as running in this frontend; never persisted.
    #[serde(skip)]
    pub(crate) lease: Option<Arc<super::live_writes::WriteLease>>,
}

impl Operation {
    pub(crate) fn check_request(
        &self,
        sql: &str,
        key: Option<&Key>,
        owner: Option<&str>,
    ) -> Result<(), Status> {
        if self.owner.as_deref() != owner {
            return Err(Status::permission_denied(
                "Request ID is not available to this caller",
            ));
        }
        if self.sql != sql || key.is_some_and(|key| key != &self.key) {
            return Err(Status::invalid_argument(
                "Request ID reused with different statement/payload",
            ));
        }
        Ok(())
    }

    fn pending(
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
        effect: Option<BoundCatalogEffect>,
    ) -> Self {
        let mut op = Self {
            id: uuid::Uuid::new_v4().to_string(),
            request_id,
            owner,
            key,
            sql: sql.into(),
            intent,
            dropped_view: None,
            dropped_table: None,
            dropped_namespace: None,
            absent_parent: None,
            table_owner_transfer: None,
            state: "pending".into(),
            rows: None,
            lease: None,
        };
        match effect {
            Some(BoundCatalogEffect::Drop(DroppedObject::View(id))) => op.dropped_view = Some(id),
            Some(BoundCatalogEffect::Drop(DroppedObject::Table(id))) => op.dropped_table = Some(id),
            Some(BoundCatalogEffect::Drop(DroppedObject::Namespace(id))) => {
                op.dropped_namespace = Some(id)
            }
            Some(BoundCatalogEffect::Transfer(transfer)) => {
                op.table_owner_transfer = Some(transfer)
            }
            None => (),
        }
        op
    }

    fn dropped_object(&self) -> Option<DroppedObject> {
        match (
            self.dropped_view,
            self.dropped_table,
            self.dropped_namespace,
        ) {
            (Some(identity), None, None) => Some(DroppedObject::View(identity)),
            (None, Some(identity), None) => Some(DroppedObject::Table(identity)),
            (None, None, Some(identity)) => Some(DroppedObject::Namespace(identity)),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum DroppedObject {
    View(NamespaceIdentity),
    Table(NamespaceIdentity),
    Namespace(NamespaceIdentity),
}

impl DroppedObject {
    pub(crate) fn new(resource: Resource, identity: NamespaceIdentity) -> Self {
        match resource {
            Resource::Relation(RelationKind::View) => Self::View(identity),
            Resource::Relation(RelationKind::Table) => Self::Table(identity),
            Resource::Namespace => Self::Namespace(identity),
        }
    }

    fn resource(self) -> Resource {
        match self {
            Self::View(_) => Resource::Relation(RelationKind::View),
            Self::Table(_) => Resource::Relation(RelationKind::Table),
            Self::Namespace(_) => Resource::Namespace,
        }
    }

    pub(crate) fn identity(self) -> NamespaceIdentity {
        match self {
            Self::View(identity) | Self::Table(identity) | Self::Namespace(identity) => identity,
        }
    }

    fn bound_path(self, key: &Key, sql: &str) -> Option<ObjectPath> {
        let path = match self.resource() {
            Resource::Relation(expected) => {
                let (_, path, _) =
                    management::drop_relation_statement(sql, |kind| kind == expected).ok()??;
                path
            }
            Resource::Namespace => {
                let change = management::namespace_change(sql).ok()??;
                management::drop_namespace_path(change).ok()?.0
            }
        };
        (lance::ledger_key(&path) == *key).then_some(path)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TableOwnerTransfer {
    pub(crate) original: NamespaceIdentity,
    pub(crate) recipient: uuid::Uuid,
}

impl TableOwnerTransfer {
    fn bound_path(self, key: &Key, sql: &str) -> Option<ObjectPath> {
        let (_, path, _) = owner_statement(sql, |_| true).ok()??;
        (lance::ledger_key(&path) == *key).then_some(path)
    }

    fn valid(
        self,
        key: &Key,
        sql: &str,
        intent: &lance::WriteIntent,
        request_id: Option<&str>,
        owner: Option<&str>,
    ) -> bool {
        let uuid = |value: &str| uuid::Uuid::parse_str(value).ok();
        intent.kind == lance::WriteKind::Catalog
            && uuid(&intent.mutation_id).is_some()
            && uuid(&intent.creation_transaction).is_some()
            && request_id.and_then(uuid).is_some()
            && owner.and_then(uuid).is_some_and(|id| id != self.recipient)
            && !self.recipient.is_nil()
            && self.original.owner != NamespaceOwner::User(self.recipient)
            && self.bound_path(key, sql).is_some()
    }
}

#[derive(Clone, Copy)]
enum BoundCatalogEffect {
    Drop(DroppedObject),
    Transfer(TableOwnerTransfer),
}

pub(crate) const MAX_INSPECTED_OPERATIONS: usize = 100;

pub(crate) struct PendingOperation {
    pub id: String,
    pub blocks_all_writes: bool,
}

pub(crate) struct PendingOperations {
    pub entries: Vec<PendingOperation>,
    pub truncated: bool,
}

#[derive(Default, Serialize, Deserialize)]
struct Ledger {
    format: u32,
    root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scoped: Option<ScopedIdentity>,
    operations: BTreeMap<String, Operation>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ScopedIdentity {
    warehouse_id: String,
    catalog_generation: String,
}
struct State {
    ledger: Ledger,
    // Derived, never serialized. Inspection must not walk a potentially long
    // history of terminal operations or clone raw operation records.
    pending: BTreeSet<String>,
    poisoned: bool,
}
pub(crate) struct Journal {
    directory: PathBuf,
    state: Mutex<State>,
    scoped: Option<ScopedRecovery>,
    _lock: File,
}

struct ScopedRecovery {
    identity: ScopedIdentity,
    catalog: Arc<lance::LanceCatalog>,
}

/// Proof of one scoped operation's exact Lance commit. The proof carries its
/// journal so recording it cannot be redirected to another warehouse.
pub(crate) struct VerifiedScopedCommit {
    journal: Arc<Journal>,
    id: String,
    rows: i64,
}

impl VerifiedScopedCommit {
    pub(crate) fn record(self) -> Result<(), Status> {
        self.journal.record_scoped_commit(&self.id, self.rows)
    }
}

impl ScopedRecovery {
    async fn committed_rows(&self, op: &Operation) -> Result<Option<i64>, Status> {
        match op.state.as_str() {
            "committed" => return Ok(None),
            "pending" => (),
            _ => return Err(recovery_unresolved()),
        }
        let snapshot = self.snapshot().await.ok_or_else(recovery_unresolved)?;
        let rows = scoped_committed_rows(&snapshot, op)
            .await
            .and_then(|rows| i64::try_from(rows).ok())
            .ok_or_else(recovery_unresolved)?;
        Ok(Some(rows))
    }

    async fn snapshot(&self) -> Option<lance::ScopedCatalogSnapshot> {
        // Errors and catalog replacements are not evidence of non-publication.
        self.catalog
            .scoped_snapshot()
            .await
            .ok()
            .filter(|snapshot| snapshot.generation() == self.identity.catalog_generation)
    }
}

/// The table whose next version an unpublished append or filtered delete
/// would take, when its barrier may be settled by claiming that version.
/// Catalog changes, drops, index and maintenance work and owner transfers
/// settle only from commit evidence.
fn scoped_fence_path(op: &Operation) -> Option<ObjectPath> {
    if op.table_owner_transfer.is_some() || op.dropped_object().is_some() {
        return None;
    }
    let [catalog, schema, table] = &op.key;
    match op.intent.kind {
        lance::WriteKind::Dml => Some(lance::resolved_path(catalog, schema, table)),
        lance::WriteKind::ScopedDelete => Some(scoped_delete_target(&op.key, &op.sql)?.path),
        _ => None,
    }
}

fn scoped_delete_target(key: &Key, sql: &str) -> Option<management::ScopedDelete> {
    let target = management::scoped_delete_statement(sql).ok()??;
    (lance::ledger_key(&target.path) == *key).then_some(target)
}

fn scoped_index_target(
    key: &Key,
    sql: &str,
    kind: lance::WriteKind,
) -> Option<indexes::ScopedFtsIndex> {
    let target = match kind {
        lance::WriteKind::ScopedFtsIndex => indexes::scoped_fts_index_statement(sql),
        lance::WriteKind::ScopedFtsOptimize => indexes::scoped_fts_optimize_statement(sql),
        lance::WriteKind::ScopedFtsDrop => indexes::scoped_fts_drop_statement(sql),
        lance::WriteKind::ScopedMaintenance => indexes::scoped_maintenance_statement(sql),
        _ => return None,
    }
    .ok()??;
    (lance::ledger_key(&target.path) == *key).then_some(target)
}

fn valid_scoped_dataset_request(
    key: &Key,
    sql: &str,
    intent: &lance::WriteIntent,
    request_id: Option<&str>,
    owner: Option<&str>,
) -> bool {
    let uuid = |value| uuid::Uuid::parse_str(value).is_ok();
    request_id.is_some_and(uuid)
        && owner.is_some_and(uuid)
        && uuid(&intent.creation_transaction)
        && uuid(&intent.mutation_id)
        && match intent.kind {
            lance::WriteKind::ScopedDelete => scoped_delete_target(key, sql).is_some(),
            lance::WriteKind::ScopedFtsIndex
            | lance::WriteKind::ScopedFtsOptimize
            | lance::WriteKind::ScopedFtsDrop
            | lance::WriteKind::ScopedMaintenance => {
                scoped_index_target(key, sql, intent.kind).is_some()
            }
            _ => false,
        }
}

pub(super) fn blocked(id: &str, scoped: bool) -> Status {
    let inspection = if scoped {
        "use SHOW WRITE OPERATIONS if authorized"
    } else {
        "inspect system.write_operations"
    };
    let mut status = Status::failed_precondition(format!("Table write blocked by unresolved operation {id}; {inspection}. No automatic retry or timeout unlock."));
    status
        .metadata_mut()
        .insert("erica-operation-id", id.parse().expect("UUID metadata"));
    status
}

fn recovery_unavailable() -> Status {
    Status::unavailable("Write operation recovery unavailable; do not replay the write")
}

fn recovery_unresolved() -> Status {
    Status::failed_precondition("Recovery has no conclusive evidence; barrier retained")
}

fn error(e: impl std::fmt::Display) -> Status {
    Status::internal(format!("Write journal: {e}"))
}
impl Journal {
    pub(crate) fn is_scoped(&self) -> bool {
        self.scoped.is_some()
    }

    pub(crate) fn open(directory: &Path, root: &str) -> anyhow::Result<Self> {
        Self::open_with_identity(directory, root, None)
    }

    pub(crate) fn open_scoped(
        directory: &Path,
        catalog: Arc<lance::LanceCatalog>,
        warehouse_id: String,
        catalog_generation: String,
    ) -> anyhow::Result<Self> {
        Self::open_with_identity(
            directory,
            catalog.root(),
            Some(ScopedRecovery {
                catalog: catalog.clone(),
                identity: ScopedIdentity {
                    warehouse_id,
                    catalog_generation,
                },
            }),
        )
    }

    fn open_with_identity(
        directory: &Path,
        root: &str,
        scoped: Option<ScopedRecovery>,
    ) -> anyhow::Result<Self> {
        // Sync every newly created parent, including nested --state-dir paths.
        let mut created = Vec::new();
        let mut ancestor = directory;
        while !ancestor.exists() {
            created.push(ancestor.to_path_buf());
            ancestor = ancestor
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
        }
        fs::create_dir_all(directory)?;
        for path in created.iter().rev() {
            let path = fs::canonicalize(path)?;
            if let Some(parent) = path.parent() {
                File::open(parent)?.sync_all()?;
            }
            File::open(path)?.sync_all()?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(directory, fs::Permissions::from_mode(0o700))?;
        }
        // Persist creation of the state directory itself, not just its contents.
        let directory = fs::canonicalize(directory)?;
        if let Some(parent) = directory.parent() {
            File::open(parent)?.sync_all()?;
        }
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("owner.lock"))?;
        lock.try_lock()
            .map_err(|_| anyhow::anyhow!("Journal is already owned by another frontend"))?;
        let identity = scoped.as_ref().map(|scope| scope.identity.clone());
        // Keep stock format 1 unchanged; older stock binaries reject format 2.
        let format = if scoped.is_some() { 2 } else { 1 };
        let path = directory.join("operations.json");
        let (ledger, fresh): (Ledger, bool) = match fs::read(path) {
            Ok(bytes) => {
                let ledger: Ledger = serde_json::from_slice(&bytes)?;
                anyhow::ensure!(
                    ledger.format == format && ledger.root == root,
                    "Journal format/catalog root mismatch"
                );
                anyhow::ensure!(
                    ledger.scoped == identity,
                    "Journal warehouse binding mismatch"
                );
                (ledger, false)
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (
                Ledger {
                    format,
                    root: root.to_owned(),
                    scoped: identity,
                    ..Default::default()
                },
                true,
            ),
            Err(err) => return Err(err.into()),
        };
        Self::validate_records(&ledger)?;
        let pending = ledger
            .operations
            .iter()
            .filter(|(_, op)| op.state == "pending")
            .map(|(id, _)| id.clone())
            .collect();
        let mut state = State {
            ledger,
            pending,
            poisoned: false,
        };
        // Persist a scoped binding even before admitting the first operation.
        if fresh && scoped.is_some() {
            Self::persist(&directory, &mut state)?;
        }
        Ok(Self {
            directory,
            state: Mutex::new(state),
            scoped,
            _lock: lock,
        })
    }

    fn validate_records(ledger: &Ledger) -> anyhow::Result<()> {
        for (id, op) in &ledger.operations {
            Self::validate_record(ledger, id, op)?;
        }
        Ok(())
    }

    fn validate_record(ledger: &Ledger, id: &str, op: &Operation) -> anyhow::Result<()> {
        let scoped = ledger.scoped.as_ref();
        absent_drop::validate(ledger, op)?;
        anyhow::ensure!(
            id == &op.id && uuid::Uuid::parse_str(id).is_ok(),
            "Invalid operation identity"
        );
        anyhow::ensure!(
            matches!(op.state.as_str(), "pending" | "committed" | "fenced"),
            "Invalid operation state"
        );
        anyhow::ensure!(
            (matches!(op.state.as_str(), "pending" | "fenced") && op.rows.is_none())
                || (op.state == "committed" && op.rows.is_some_and(|rows| rows >= 0)),
            "Invalid operation result"
        );
        // Schema is a reversible projection of the namespace suffix.
        for (i, component) in op.key.iter().enumerate() {
            anyhow::ensure!(
                component
                    .split(if i == 1 { '.' } else { '\0' })
                    .all(|part| !part.is_empty()
                        && part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'))
                    && !component.contains('\0'),
                "Invalid destination key"
            );
        }
        anyhow::ensure!(!op.intent.uri.is_empty(), "Missing dataset URI");
        anyhow::ensure!(
            op.intent.read_version > 0 && !op.intent.creation_transaction.is_empty(),
            "Invalid dataset identity"
        );
        anyhow::ensure!(
            op.intent.mutation_id.is_empty()
                || uuid::Uuid::parse_str(&op.intent.mutation_id).is_ok(),
            "Invalid mutation identity"
        );
        if matches!(
            op.intent.kind,
            lance::WriteKind::ScopedDelete
                | lance::WriteKind::ScopedFtsIndex
                | lance::WriteKind::ScopedFtsOptimize
                | lance::WriteKind::ScopedFtsDrop
                | lance::WriteKind::ScopedMaintenance
        ) {
            anyhow::ensure!(
                scoped.is_some()
                    && (op.intent.kind == lance::WriteKind::ScopedDelete
                        || op.rows.unwrap_or(0) == 0)
                    && valid_scoped_dataset_request(
                        &op.key,
                        &op.sql,
                        &op.intent,
                        op.request_id.as_deref(),
                        op.owner.as_deref(),
                    ),
                "Invalid scoped dataset mutation record"
            );
        }
        if op.dropped_view.is_some() || op.dropped_table.is_some() || op.dropped_namespace.is_some()
        {
            anyhow::ensure!(
                scoped.is_some()
                    && op.intent.kind == lance::WriteKind::Catalog
                    && op
                        .owner
                        .as_deref()
                        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
                    && op
                        .request_id
                        .as_deref()
                        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
                    && op
                        .dropped_object()
                        .and_then(|drop| drop.bound_path(&op.key, &op.sql))
                        .is_some()
                    && matches!(
                        (op.state.as_str(), op.rows),
                        ("pending", None) | ("committed", Some(0))
                    ),
                "Invalid scoped drop record"
            );
        }
        if let Some(transfer) = op.table_owner_transfer {
            anyhow::ensure!(
                scoped.is_some()
                    && op.dropped_view.is_none()
                    && op.dropped_table.is_none()
                    && op.dropped_namespace.is_none()
                    && transfer.valid(
                        &op.key,
                        &op.sql,
                        &op.intent,
                        op.request_id.as_deref(),
                        op.owner.as_deref()
                    )
                    && matches!(
                        (op.state.as_str(), op.rows),
                        ("pending", None) | ("committed", Some(0))
                    ),
                "Invalid scoped table ownership transfer record"
            );
        }
        Ok(())
    }
    fn persist(directory: &Path, state: &mut State) -> Result<(), Status> {
        let result = (|| -> anyhow::Result<()> {
            let mut file = tempfile::NamedTempFile::new_in(directory)?;
            file.write_all(&serde_json::to_vec(&state.ledger)?)?;
            file.as_file().sync_all()?;
            file.persist(directory.join("operations.json"))?;
            File::open(directory)?.sync_all()?;
            Ok(())
        })();
        if let Err(e) = result {
            state.poisoned = true;
            return Err(error(e));
        }
        Ok(())
    }
    pub(crate) fn operations(&self) -> Result<Vec<Operation>, Status> {
        let state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error(
                "I/O failure: restart with the same journal before any writes",
            ));
        }
        Ok(state.ledger.operations.values().cloned().collect())
    }
    /// Snapshot only unresolved operations. No persistence, reconciliation, or
    /// storage I/O. Refuse a busy journal rather than waiting for disk under a
    /// write lock or revealing a partial in-memory write.
    pub(crate) fn pending_scoped_operations(&self) -> Result<PendingOperations, Status> {
        if self.scoped.is_none() {
            return Err(Status::permission_denied("No bound warehouse journal"));
        }
        let unavailable = || Status::unavailable("Warehouse journal unavailable");
        let state = self.state.try_lock().map_err(|e| match e {
            TryLockError::WouldBlock => Status::unavailable("Warehouse journal busy; try again"),
            TryLockError::Poisoned(_) => unavailable(),
        })?;
        if state.poisoned {
            return Err(unavailable());
        }
        let entries = state
            .pending
            .iter()
            .take(MAX_INSPECTED_OPERATIONS)
            .map(|id| {
                let op = state.ledger.operations.get(id).ok_or_else(unavailable)?;
                Ok(PendingOperation {
                    id: id.clone(),
                    blocks_all_writes: op.intent.kind == lance::WriteKind::Catalog
                        || op.intent.uri == super::postgres::OPAQUE_URI,
                })
            })
            .collect::<Result<_, Status>>()?;
        Ok(PendingOperations {
            entries,
            truncated: state.pending.len() > MAX_INSPECTED_OPERATIONS,
        })
    }

    #[cfg(test)]
    pub(crate) fn begin(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
    ) -> Result<Operation, Status> {
        self.begin_request(key, sql, intent, None, None)
    }
    pub(crate) fn begin_request(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<Operation, Status> {
        self.begin_bound_request(key, sql, intent, request_id, owner, None)
    }

    pub(crate) fn begin_object_drop(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: &str,
        owner: &str,
        original: DroppedObject,
    ) -> Result<Operation, Status> {
        if self.scoped.is_none() {
            return Err(Status::permission_denied("No bound warehouse journal"));
        }
        if intent.kind != lance::WriteKind::Catalog
            || original.bound_path(&key, sql).is_none()
            || uuid::Uuid::parse_str(request_id).is_err()
            || uuid::Uuid::parse_str(owner).is_err()
        {
            return Err(error("Invalid scoped drop intent"));
        }
        self.begin_bound_request(
            key,
            sql,
            intent,
            Some(request_id.into()),
            Some(owner.into()),
            Some(BoundCatalogEffect::Drop(original)),
        )
    }

    pub(crate) fn begin_table_owner_transfer(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: &str,
        owner: &str,
        transfer: TableOwnerTransfer,
    ) -> Result<Operation, Status> {
        if !self.is_scoped() {
            return Err(Status::permission_denied("No bound warehouse journal"));
        }
        if !transfer.valid(&key, sql, &intent, Some(request_id), Some(owner)) {
            return Err(error("Invalid scoped table ownership transfer intent"));
        }
        self.begin_bound_request(
            key,
            sql,
            intent,
            Some(request_id.into()),
            Some(owner.into()),
            Some(BoundCatalogEffect::Transfer(transfer)),
        )
    }
}

impl super::Control {
    pub(crate) async fn table_owner_transfer_request(
        &self,
        request_id: &str,
        key: &Key,
        sql: &str,
        owner: &str,
    ) -> Result<Option<(String, TableOwnerTransfer)>, Status> {
        self.scoped_request(request_id, key, sql, owner)
            .await?
            .map(|op| {
                let transfer = op.table_owner_transfer.ok_or_else(|| {
                    Status::failed_precondition("Missing original table ownership transfer")
                })?;
                Ok((op.id, transfer))
            })
            .transpose()
    }

    /// Check request ownership and its exact statement without reconciling or
    /// examining the current destination. Only an admitted drop can be replayed.
    pub(crate) async fn object_drop_request(
        &self,
        request_id: &str,
        key: &Key,
        sql: &str,
        owner: &str,
        resource: Resource,
    ) -> Result<Option<(String, DroppedObject)>, Status> {
        self.scoped_request(request_id, key, sql, owner)
            .await?
            .map(|op| {
                let original = op
                    .dropped_object()
                    .filter(|drop| drop.resource() == resource)
                    .ok_or_else(|| Status::failed_precondition("Missing original drop identity"))?;
                Ok((op.id, original))
            })
            .transpose()
    }
}

impl Journal {
    fn scoped_request(
        &self,
        request_id: &str,
        key: &Key,
        sql: &str,
        owner: &str,
    ) -> Result<Option<Operation>, Status> {
        if self.scoped.is_none() {
            return Err(Status::permission_denied("No bound warehouse journal"));
        }
        let state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error("journal unavailable"));
        }
        state
            .ledger
            .operations
            .values()
            .find(|op| op.request_id.as_deref() == Some(request_id))
            .map(|op| {
                op.check_request(sql, Some(key), Some(owner))?;
                Ok(op.clone())
            })
            .transpose()
    }

    fn begin_bound_request(
        &self,
        key: Key,
        sql: &str,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
        effect: Option<BoundCatalogEffect>,
    ) -> Result<Operation, Status> {
        if intent.kind == lance::WriteKind::ScopedAbsentDrop {
            return Err(error("An absent drop cannot be admitted for execution"));
        }
        if matches!(
            intent.kind,
            lance::WriteKind::ScopedDelete
                | lance::WriteKind::ScopedFtsIndex
                | lance::WriteKind::ScopedFtsOptimize
                | lance::WriteKind::ScopedFtsDrop
                | lance::WriteKind::ScopedMaintenance
        ) && (self.scoped.is_none()
            || effect.is_some()
            || !valid_scoped_dataset_request(
                &key,
                sql,
                &intent,
                request_id.as_deref(),
                owner.as_deref(),
            ))
        {
            return Err(error("Invalid scoped dataset mutation intent"));
        }
        let mut state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error("journal unavailable"));
        }
        if request_id.as_ref().is_some_and(|id| {
            state
                .ledger
                .operations
                .values()
                .any(|o| o.request_id.as_ref() == Some(id))
        }) {
            return Err(Status::already_exists("Request identity already admitted"));
        }
        if state.ledger.operations.values().any(|op| {
            op.state == "pending"
                && (op.key == key
                    || op.intent.kind == lance::WriteKind::Catalog
                    || intent.kind == lance::WriteKind::Catalog
                    || op.intent.uri == super::postgres::OPAQUE_URI
                    || intent.uri == super::postgres::OPAQUE_URI)
        }) {
            return Err(Status::failed_precondition("Table has an unresolved write"));
        }
        let op = Operation::pending(key, sql, intent, request_id, owner, effect);
        state.pending.insert(op.id.clone());
        state.ledger.operations.insert(op.id.clone(), op.clone());
        Self::persist(&self.directory, &mut state)?;
        Ok(op)
    }
    pub(crate) fn committed(&self, id: &str, rows: i64) -> Result<(), Status> {
        let mut state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error("journal unavailable"));
        }
        self.mark_committed(&mut state, id, rows)
    }

    fn mark_committed(&self, state: &mut State, id: &str, rows: i64) -> Result<(), Status> {
        let op = state
            .ledger
            .operations
            .get_mut(id)
            .ok_or_else(|| error("Missing operation"))?;
        op.state = "committed".into();
        op.rows = Some(rows);
        state.pending.remove(id);
        Self::persist(&self.directory, state)
    }

    fn operation(&self, id: &str) -> Result<Operation, Status> {
        let state = self.state.lock().map_err(error)?;
        if state.poisoned {
            return Err(error(
                "I/O failure: restart with the same journal before any writes",
            ));
        }
        state
            .ledger
            .operations
            .get(id)
            .cloned()
            .ok_or_else(|| Status::not_found("Unknown write operation"))
    }

    /// Look up just this ID in the bound journal, then read exact commit
    /// evidence without changing journal or storage. `None` means it was
    /// already recorded as committed. A missing commit never permits fencing.
    pub(crate) async fn verify_scoped_commit(
        self: &Arc<Self>,
        id: &str,
    ) -> Result<Option<VerifiedScopedCommit>, Status> {
        Ok(self
            .scoped_commit_rows(id)
            .await?
            .map(|rows| VerifiedScopedCommit {
                journal: self.clone(),
                id: id.to_owned(),
                rows,
            }))
    }

    async fn scoped_commit_rows(&self, id: &str) -> Result<Option<i64>, Status> {
        let scope = self
            .scoped
            .as_ref()
            .ok_or_else(|| Status::permission_denied("No bound warehouse journal"))?;
        let op = self.operation(id).map_err(|status| {
            if status.code() == tonic::Code::NotFound {
                status
            } else {
                recovery_unavailable()
            }
        })?;
        scope.committed_rows(&op).await
    }

    fn record_scoped_commit(&self, id: &str, rows: i64) -> Result<(), Status> {
        let mut state = self.state.lock().map_err(|_| recovery_unavailable())?;
        if state.poisoned {
            return Err(recovery_unavailable());
        }
        match state.ledger.operations.get(id).map(|op| op.state.as_str()) {
            Some("pending") => self
                .mark_committed(&mut state, id, rows)
                .map_err(|_| recovery_unavailable()),
            Some("committed") => Ok(()),
            _ => Err(recovery_unresolved()),
        }
    }
    pub(crate) async fn reconcile(&self, key: Option<&Key>) -> Result<(), Status> {
        let pending: Vec<_> = self
            .operations()?
            .into_iter()
            .filter(|op| op.state == "pending" && key.is_none_or(|key| key == &op.key))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        if let Some(scope) = &self.scoped {
            return self.reconcile_scoped(scope, pending).await;
        }
        for op in pending {
            // Failure to read evidence is not evidence of non-publication.
            if let Ok(resolution) = lance::resolve_write(&op.intent).await {
                self.record_resolution(&op.id, resolution)?;
            }
        }
        Ok(())
    }
    async fn reconcile_scoped(
        &self,
        scope: &ScopedRecovery,
        pending: Vec<Operation>,
    ) -> Result<(), Status> {
        let Some(snapshot) = scope.snapshot().await else {
            return Ok(());
        };
        for op in pending {
            if let Some(rows) = scoped_committed_rows(&snapshot, &op).await {
                self.record_resolution(&op.id, lance::WriteResolution::Committed(rows))?;
            }
        }
        Ok(())
    }

    fn record_resolution(
        &self,
        id: &str,
        resolution: lance::WriteResolution,
    ) -> Result<(), Status> {
        match resolution {
            lance::WriteResolution::Committed(rows) => {
                let rows = i64::try_from(rows).map_err(error)?;
                self.committed(id, rows)
            }
            lance::WriteResolution::Fenced => {
                let mut state = self.state.lock().map_err(error)?;
                if state.poisoned {
                    return Err(error("journal unavailable"));
                }
                let op = state
                    .ledger
                    .operations
                    .get_mut(id)
                    .ok_or_else(|| error("Missing operation"))?;
                op.state = "fenced".into();
                op.rows = None;
                state.pending.remove(id);
                Self::persist(&self.directory, &mut state)
            }
            lance::WriteResolution::Unresolved => Ok(()),
        }
    }
    /// Internal recovery. The stock fencing path requires the exclusive
    /// journal owner and quiescence; scoped recovery only reads commit evidence.
    pub(crate) async fn recover(&self, id: &str) -> Result<Operation, Status> {
        if self.scoped.is_some() {
            if let Some(rows) = self.scoped_commit_rows(id).await? {
                self.record_scoped_commit(id, rows)?;
            }
            return self.operation(id);
        }
        let op = self.operation(id)?;
        if op.state != "pending" {
            return Ok(op);
        }
        if op.intent.mutation_id.is_empty() {
            return Err(Status::failed_precondition(
                "Legacy operation without commit identity cannot be fenced",
            ));
        }
        let resolution = lance::fence_write(&op.intent)
            .await
            .map_err(|e| Status::unknown(format!("Recovery unresolved; barrier retained: {e}")))?;
        self.record_resolution(id, resolution)?;
        let op = self.operation(id)?;
        if op.state == "pending" {
            return Err(recovery_unresolved());
        }
        Ok(op)
    }
    pub(crate) async fn admit(&self, key: &Key) -> Result<(), Status> {
        self.reconcile(Some(key)).await?;
        if let Some(op) = self.operations()?.into_iter().find(|op| {
            op.state == "pending"
                && (&op.key == key
                    || op.intent.kind == lance::WriteKind::Catalog
                    || op.intent.uri == super::postgres::OPAQUE_URI)
        }) {
            return Err(blocked(&op.id, self.is_scoped()));
        }
        Ok(())
    }
    pub(crate) fn admit_namespace_change(&self) -> Result<(), Status> {
        if self.operations()?.iter().any(|op| op.state == "pending") {
            return Err(Status::failed_precondition(
                "Namespace changes blocked while write operations remain unresolved",
            ));
        }
        Ok(())
    }
}

async fn scoped_committed_rows(
    snapshot: &lance::ScopedCatalogSnapshot,
    op: &Operation,
) -> Option<u64> {
    let [catalog, schema, table] = &op.key;
    let outcome = if let Some(transfer) = op.table_owner_transfer {
        let (resource, path, _) = owner_statement(&op.sql, |_| true).ok()??;
        if lance::ledger_key(&path) != op.key {
            return None;
        }
        snapshot
            .committed_owner_transfer(
                resource.native(),
                &path,
                transfer.original,
                transfer.recipient,
                &op.intent,
            )
            .await
    } else if let Some(original) = op.dropped_object() {
        let path = original.bound_path(&op.key, &op.sql)?;
        match original {
            DroppedObject::View(identity) => {
                snapshot
                    .committed_view_drop(&path, identity, &op.intent)
                    .await
            }
            DroppedObject::Table(identity) => {
                snapshot
                    .committed_table_drop(&path, identity, &op.intent)
                    .await
            }
            DroppedObject::Namespace(identity) => {
                snapshot
                    .committed_namespace_drop(&path, identity, &op.intent)
                    .await
            }
        }
    } else if op.intent.kind == lance::WriteKind::ScopedDelete {
        let target = scoped_delete_target(&op.key, &op.sql)?;
        snapshot
            .committed_delete(&target.path, &target.predicate, &op.intent)
            .await
    } else if matches!(
        op.intent.kind,
        lance::WriteKind::ScopedFtsIndex
            | lance::WriteKind::ScopedFtsOptimize
            | lance::WriteKind::ScopedFtsDrop
            | lance::WriteKind::ScopedMaintenance
    ) {
        let target = scoped_index_target(&op.key, &op.sql, op.intent.kind)?;
        match target.action {
            indexes::ScopedFtsIndexAction::Maintenance(action) => {
                snapshot
                    .committed_table_maintenance(&target.path, &action, &op.intent)
                    .await
            }
            indexes::ScopedFtsIndexAction::Create { column } => {
                snapshot
                    .committed_fts_index(&target.path, &column, &target.name, &op.intent)
                    .await
            }
            indexes::ScopedFtsIndexAction::Optimize => {
                snapshot
                    .committed_fts_optimization(&target.path, &target.name, &op.intent)
                    .await
            }
            indexes::ScopedFtsIndexAction::Drop => {
                snapshot
                    .committed_fts_drop(&target.path, &target.name, &op.intent)
                    .await
            }
        }
    } else if op.intent.kind != lance::WriteKind::Catalog {
        snapshot
            .committed_append(&lance::resolved_path(catalog, schema, table), &op.intent)
            .await
    } else if let Ok(Some(lance::CatalogChange::CreateNamespace {
        path,
        database: false,
        ..
    })) = crate::catalog::management::namespace_change(&op.sql)
    {
        // The immutable SQL gives the native path. The ledger key must agree,
        // and namespace commits have a distinct marker.
        if lance::ledger_key(&path) != op.key {
            return None;
        }
        snapshot
            .committed_namespace_creation(&path, &op.intent)
            .await
    } else if let Some((path, _)) =
        crate::catalog::management::create_view_statement(&op.sql).ok()?
    {
        if lance::ledger_key(&path) != op.key {
            return None;
        }
        snapshot.committed_view_creation(&path, &op.intent).await
    } else {
        // Existing table and Arrow entries keep their original format.
        snapshot
            .committed_table_creation(&lance::resolved_path(catalog, schema, table), &op.intent)
            .await
    };
    // Unreadable evidence must never lift the barrier.
    outcome.ok().flatten()
}
