//! PostgreSQL persistence for scoped catalogs. One non-reconnecting session owns
//! the deployment. No database transaction spans a catalog or worker call.
use super::*;
use crate::control::Control;
use anyhow::ensure;
use std::time::Duration;
use tokio::time::timeout;
use tokio_postgres::{Client, Row, Transaction};
use uuid::Uuid;

const LOCK_CLASS: i32 = 0x53434f50;

pub(crate) struct Owner {
    client: tokio::sync::Mutex<Option<Client>>,
    epoch: i64,
    deadline: Duration,
    /// The journal schema can record that a write can never publish.
    fencing: bool,
    live: Arc<crate::control::live_writes::LiveWrites>,
}

pub(crate) struct PgJournal {
    owner: Arc<Owner>,
    warehouse: Uuid,
    pub(super) scope: ScopedRecovery,
}

fn unavailable(_: impl std::fmt::Display) -> Status {
    // SQL errors may contain statements, object names or constraint values.
    Status::unavailable("Warehouse journal unavailable or ownership lost; preserve pending writes and restart the frontend")
}

/// Who executes writes for the journal database right now.
pub(crate) enum Writer {
    /// This frontend owns the journals.
    Local,
    /// Another frontend owns them and advertised this address.
    Remote(String),
    /// No frontend owns them, or the owner hasn't advertised an address yet.
    Vacant,
}

/// Journal ownership held from startup, or awaited as a standby that keeps
/// serving reads and takes over when the current owner's session ends.
pub(crate) struct Ownership {
    owner: std::sync::OnceLock<Arc<Owner>>,
    standby: Option<Standby>,
}

struct Standby {
    client: tokio::sync::Mutex<Option<Client>>,
    address: String,
    fencing: bool,
}

const TAKEOVER_INTERVAL: Duration = Duration::from_secs(2);

impl Ownership {
    /// Own the journals now or fail, as a single frontend does.
    pub(crate) async fn claim(client: Client) -> anyhow::Result<Arc<Self>> {
        let owner = Owner::claim(client).await?;
        Ok(Arc::new(Self {
            owner: owner.into(),
            standby: None,
        }))
    }

    /// Own the journals now if no other frontend does; otherwise wait as a
    /// standby. Every owner records `address` so standbys can forward writes.
    pub(crate) async fn standby(client: Client, address: String) -> anyhow::Result<Arc<Self>> {
        let deadline = Duration::from_secs(20);
        let fencing = timeout(deadline, Owner::prepare(&client, true))
            .await
            .map_err(unavailable)??;
        let ownership = Self {
            owner: Default::default(),
            standby: Some(Standby {
                client: tokio::sync::Mutex::new(Some(client)),
                address,
                fencing,
            }),
        };
        ownership.try_take_over().await?;
        Ok(Arc::new(ownership))
    }

    pub(crate) fn owner(&self) -> Option<Arc<Owner>> {
        self.owner.get().cloned()
    }

    /// Stop admitting writes and wait up to `limit` for the running ones
    /// to record their outcome. Returns whether they all finished.
    pub(crate) async fn drain(&self, limit: Duration) -> bool {
        match self.owner() {
            Some(owner) => owner.drain(limit).await,
            None => true,
        }
    }

    /// Take over as soon as the lock is free, then return only when
    /// ownership is lost. Serving stops on any error.
    pub(crate) async fn run(&self) -> anyhow::Result<()> {
        loop {
            if let Some(owner) = self.owner() {
                return owner.monitor().await;
            }
            tokio::time::sleep(TAKEOVER_INTERVAL).await;
            self.try_take_over().await?;
        }
    }

    async fn try_take_over(&self) -> anyhow::Result<()> {
        let Some(standby) = &self.standby else {
            return Ok(());
        };
        let deadline = Duration::from_secs(20);
        let mut slot = standby.client.lock().await;
        let Some(client) = slot.as_ref() else {
            return Ok(());
        };
        // An error after the lock is taken must end serving: this session
        // could hold the lock without having recorded a new epoch.
        let epoch = timeout(deadline, Owner::acquire(client, Some(&standby.address)))
            .await
            .map_err(unavailable)??;
        if let Some(epoch) = epoch {
            let client = slot.take().expect("standby client");
            let _ = self.owner.set(Arc::new(Owner::new(
                client,
                epoch,
                deadline,
                standby.fencing,
            )));
        }
        Ok(())
    }

    /// The frontend that executes writes now. A stale address is possible
    /// right after a takeover; callers retry only when nothing was sent.
    pub(crate) async fn writer(&self) -> Result<Writer, Status> {
        if self.owner.get().is_some() {
            return Ok(Writer::Local);
        }
        let Some(standby) = &self.standby else {
            return Ok(Writer::Vacant);
        };
        let slot = timeout(Duration::from_secs(5), standby.client.lock())
            .await
            .map_err(unavailable)?;
        let Some(client) = slot.as_ref() else {
            // Ownership was just taken by this frontend.
            return Ok(Writer::Local);
        };
        let row = timeout(
            Duration::from_secs(5),
            client.query_one(
                "SELECT address, EXISTS (SELECT FROM pg_locks WHERE locktype='advisory'
                AND classid=$1::int::oid AND objid=1 AND objsubid=2 AND granted)
            FROM warehouse_journal.owner WHERE singleton AND version = 1",
                &[&LOCK_CLASS],
            ),
        )
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
        let address: Option<String> = row.try_get(0).map_err(unavailable)?;
        let held: bool = row.try_get(1).map_err(unavailable)?;
        Ok(match address {
            Some(address) if held && address != standby.address => Writer::Remote(address),
            _ => Writer::Vacant,
        })
    }
}

impl Owner {
    pub(crate) async fn claim(client: Client) -> anyhow::Result<Arc<Self>> {
        Self::claim_with_timeout(client, Duration::from_secs(20)).await
    }

    pub(crate) async fn claim_with_timeout(
        client: Client,
        deadline: Duration,
    ) -> anyhow::Result<Arc<Self>> {
        let (fencing, epoch) = timeout(deadline, async {
            let fencing = Self::prepare(&client, false).await?;
            anyhow::Ok((fencing, Self::acquire(&client, None).await?))
        })
        .await
        .map_err(unavailable)??;
        let epoch = epoch.ok_or_else(|| {
            anyhow::anyhow!("Warehouse journals already owned by another frontend")
        })?;
        Ok(Arc::new(Self::new(client, epoch, deadline, fencing)))
    }

    fn new(client: Client, epoch: i64, deadline: Duration, fencing: bool) -> Self {
        Self {
            client: tokio::sync::Mutex::new(Some(client)),
            epoch,
            deadline,
            fencing,
            live: Default::default(),
        }
    }

    /// Check the schema and privileges. Returns whether the optional
    /// fencing upgrade ([`crate::SCOPED_JOURNAL_FENCING_SQL`]) is installed.
    async fn prepare(client: &Client, advertise: bool) -> anyhow::Result<bool> {
        client
            .batch_execute(
                "SET search_path = pg_catalog; SET synchronous_commit = on;
            SET statement_timeout = '15s'; SET lock_timeout = '5s'",
            )
            .await
            .map_err(unavailable)?;
        let ready: bool = client.query_one("SELECT current_setting('fsync') = 'on'
            AND has_table_privilege('warehouse_journal.bindings','SELECT')
            AND has_table_privilege('warehouse_journal.bindings','INSERT')
            AND has_table_privilege('warehouse_journal.operations','SELECT')
            AND has_table_privilege('warehouse_journal.operations','INSERT')
            AND has_column_privilege('warehouse_journal.operations','payload','UPDATE')
            AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid='warehouse_journal.operations'::regclass
                AND tgname='check_receipt' AND tgenabled IN ('O','A'))", &[])
            .await.map_err(unavailable)?.get(0);
        ensure!(
            ready,
            "Durable warehouse journal or permissions unavailable"
        );
        if advertise {
            let ready: bool = client
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_attribute WHERE attname = 'address'
                    AND attrelid = 'warehouse_journal.owner'::regclass AND NOT attisdropped)
                    AND has_column_privilege('warehouse_journal.owner','address','SELECT')
                    AND has_column_privilege('warehouse_journal.owner','address','UPDATE')",
                    &[],
                )
                .await
                .map_err(unavailable)?
                .get(0);
            ensure!(
                ready,
                "Write forwarding needs the journal owner address column and its privileges"
            );
        }
        let fencing = client
            .query_one(
                "SELECT EXISTS (SELECT FROM pg_constraint WHERE conname = 'operations_receipt'
                AND conrelid = 'warehouse_journal.operations'::regclass AND convalidated)",
                &[],
            )
            .await
            .map_err(unavailable)?
            .get(0);
        Ok(fencing)
    }

    /// Take the session lock if it is free and start a new epoch.
    async fn acquire(client: &Client, address: Option<&str>) -> anyhow::Result<Option<i64>> {
        let owned: bool = client
            .query_one("SELECT pg_try_advisory_lock($1, 1)", &[&LOCK_CLASS])
            .await
            .map_err(unavailable)?
            .get(0);
        if !owned {
            return Ok(None);
        }
        let epoch = match address {
            None => {
                client
                    .query_one(
                        "UPDATE warehouse_journal.owner SET epoch = epoch + 1
                    WHERE singleton AND version = 1 RETURNING epoch",
                        &[],
                    )
                    .await
            }
            Some(address) => {
                client
                    .query_one(
                        "UPDATE warehouse_journal.owner SET epoch = epoch + 1, address = $1
                    WHERE singleton AND version = 1 RETURNING epoch",
                        &[&address],
                    )
                    .await
            }
        }
        .map_err(unavailable)?;
        Ok(Some(epoch.try_get(0).map_err(unavailable)?))
    }

    /// Bound the wait for the wire response as well as database execution.
    /// A lost COMMIT acknowledgment never authorizes dispatch. Do not reuse a
    /// stalled session or acquire a new epoch on behalf of a running server.
    async fn transaction<T>(
        &self,
        work: impl AsyncFnOnce(&Transaction<'_>) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let mut slot = timeout(self.deadline, self.client.lock())
            .await
            .map_err(unavailable)?;
        let client = slot.as_mut().ok_or_else(|| unavailable("retired"))?;
        let result = timeout(self.deadline, async {
            let tx = client.transaction().await.map_err(unavailable)?;
            tx.query_one("SELECT 1 FROM warehouse_journal.owner WHERE singleton AND epoch=$1 AND version=1
                AND EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND pid=pg_backend_pid()
                    AND classid=$2::int::oid AND objid=1 AND objsubid=2 AND granted AND mode='ExclusiveLock')
                FOR SHARE", &[&self.epoch, &LOCK_CLASS]).await.map_err(unavailable)?;
            let value = work(&tx).await?;
            tx.commit().await.map_err(unavailable)?;
            Ok(value)
        }).await;
        match result {
            Ok(result) => result,
            Err(error) => {
                slot.take();
                Err(unavailable(error))
            }
        }
    }

    /// Stop admitting writes; wait up to `limit` for the running ones.
    pub(crate) async fn drain(&self, limit: Duration) -> bool {
        self.live.drain(limit).await
    }

    /// End serving on lost ownership even when no write arrives. This probe
    /// is for availability only: every journal transaction independently
    /// verifies the session lock and epoch before doing any work.
    pub(crate) async fn monitor(&self) -> anyhow::Result<()> {
        loop {
            tokio::time::sleep(Duration::from_secs(3)).await;
            self.transaction(async |_| Ok(())).await?;
        }
    }

    pub(crate) async fn bind(
        self: &Arc<Self>,
        warehouse: Uuid,
        id: &str,
        catalog: Arc<lance::LanceCatalog>,
        generation: String,
    ) -> anyhow::Result<Control> {
        ensure!(
            !warehouse.is_nil() && catalog.has_explicit_storage_scope(),
            "Invalid journal scope"
        );
        let journal = PgJournal {
            owner: self.clone(),
            warehouse,
            scope: ScopedRecovery {
                catalog,
                identity: ScopedIdentity {
                    warehouse_id: id.to_owned(),
                    catalog_generation: generation,
                },
            },
        };
        self.transaction(async |tx| {
            tx.execute("INSERT INTO warehouse_journal.bindings(warehouse_uuid,warehouse_id,catalog_root,catalog_generation)
                VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING", &[&warehouse, &id, &journal.scope.catalog.root(), &journal.scope.identity.catalog_generation])
                .await.map_err(unavailable)?;
            journal.check_binding(tx).await
        }).await?;
        Ok(Control::ScopedPostgres(Arc::new(journal)))
    }
}

fn storage_path(uri: &str) -> &str {
    uri.strip_prefix("file://")
        .filter(|path| path.starts_with('/'))
        .unwrap_or(uri)
}

impl PgJournal {
    async fn check_binding(&self, tx: &Transaction<'_>) -> Result<(), Status> {
        tx.query_one(
            "SELECT 1 FROM warehouse_journal.bindings WHERE warehouse_uuid=$1 AND warehouse_id=$2
            AND catalog_root=$3 AND catalog_generation=$4",
            &[
                &self.warehouse,
                &self.scope.identity.warehouse_id,
                &self.scope.catalog.root(),
                &self.scope.identity.catalog_generation,
            ],
        )
        .await
        .map_err(unavailable)?;
        Ok(())
    }

    async fn transaction<T>(
        &self,
        work: impl AsyncFnOnce(&Transaction<'_>) -> Result<T, Status>,
    ) -> Result<T, Status> {
        self.owner
            .transaction(async |tx| {
                self.check_binding(tx).await?;
                work(tx).await
            })
            .await
    }

    fn validate(&self, id: &str, op: &Operation) -> Result<(), Status> {
        let binding = Ledger {
            format: 2,
            root: self.scope.catalog.root().to_owned(),
            scoped: Some(self.scope.identity.clone()),
            ..Default::default()
        };
        Journal::validate_record(&binding, id, op).map_err(unavailable)?;
        if (op.state == "fenced" && scoped_fence_path(op).is_none())
            || op
                .owner
                .as_deref()
                .and_then(|s| Uuid::parse_str(s).ok())
                .is_none()
            || !storage_path(&op.intent.uri)
                .strip_prefix(storage_path(&binding.root).trim_end_matches('/'))
                .is_some_and(|suffix| {
                    suffix.starts_with('/')
                        && suffix[1..]
                            .split('/')
                            .all(|part| !matches!(part, "" | "." | ".."))
                })
        {
            return Err(unavailable("Invalid scoped record"));
        }
        Ok(())
    }

    fn decode(&self, row: Row) -> Result<Operation, Status> {
        let op: Operation =
            serde_json::from_value(row.try_get(1).map_err(unavailable)?).map_err(unavailable)?;
        self.validate(row.try_get(0).map_err(unavailable)?, &op)?;
        Ok(op)
    }

    pub(crate) async fn operations(&self, pending_only: bool) -> Result<Vec<Operation>, Status> {
        let rows = self
            .transaction(async |tx| {
                tx.query(
                    "SELECT id,payload FROM warehouse_journal.operations
                WHERE warehouse_uuid=$1 AND (NOT $2 OR state='pending') ORDER BY id",
                    &[&self.warehouse, &pending_only],
                )
                .await
                .map_err(unavailable)
            })
            .await?;
        rows.into_iter().map(|row| self.decode(row)).collect()
    }

    pub(crate) async fn inspect(&self) -> Result<PendingOperations, Status> {
        let rows = self.transaction(async |tx| {
            tx.query("SELECT id,payload->'intent'->>'kind'='Catalog' FROM warehouse_journal.operations
                WHERE warehouse_uuid=$1 AND state='pending' ORDER BY id LIMIT $2",
                &[&self.warehouse, &(MAX_INSPECTED_OPERATIONS as i64 + 1)]).await.map_err(unavailable)
        }).await?;
        let truncated = rows.len() > MAX_INSPECTED_OPERATIONS;
        let entries = rows
            .into_iter()
            .take(MAX_INSPECTED_OPERATIONS)
            .map(|row| {
                let id: String = row.try_get(0).map_err(unavailable)?;
                Uuid::parse_str(&id).map_err(unavailable)?;
                Ok(PendingOperation {
                    id,
                    blocks_all_writes: row.try_get(1).map_err(unavailable)?,
                })
            })
            .collect::<Result<_, Status>>()?;
        Ok(PendingOperations { entries, truncated })
    }

    pub(crate) async fn request(&self, request: &str) -> Result<Option<Operation>, Status> {
        let row = self
            .transaction(async |tx| {
                tx.query_opt(
                    "SELECT id,payload FROM warehouse_journal.operations
                WHERE warehouse_uuid=$1 AND request_id=$2",
                    &[&self.warehouse, &request],
                )
                .await
                .map_err(unavailable)
            })
            .await?;
        row.map(|r| self.decode(r)).transpose()
    }

    pub(crate) async fn operation(&self, id: &str) -> Result<Operation, Status> {
        let row = self
            .transaction(async |tx| {
                tx.query_opt(
                    "SELECT id,payload FROM warehouse_journal.operations
                WHERE warehouse_uuid=$1 AND id=$2",
                    &[&self.warehouse, &id],
                )
                .await
                .map_err(unavailable)
            })
            .await?;
        self.decode(row.ok_or_else(|| Status::not_found("Unknown write operation"))?)
    }

    pub(super) async fn insert(&self, mut op: Operation) -> Result<Operation, Status> {
        self.validate(&op.id, &op)?;
        // Live before the pending record is visible, so it is never settled
        // while it runs. Refused once shutdown has begun.
        let lease = self.owner.live.lease(&op.id)?;
        let payload = serde_json::to_value(&op).map_err(unavailable)?;
        let global = matches!(
            op.intent.kind,
            lance::WriteKind::Catalog | lance::WriteKind::ScopedAbsentDrop
        );
        self.transaction(async |tx| {
            // The owner session serializes admission. Check again here even
            // if another destination was admitted after planning began.
            let blocked: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT FROM warehouse_journal.operations
                WHERE warehouse_uuid=$1 AND state='pending' AND ($2 OR destination=$3
                    OR payload->'intent'->>'kind'='Catalog'))",
                    &[&self.warehouse, &global, &payload["key"]],
                )
                .await
                .map_err(unavailable)?
                .get(0);
            if blocked {
                return Err(Status::failed_precondition(
                    "Unresolved operation blocks warehouse write",
                ));
            }
            let added = tx
                .execute(
                    "INSERT INTO warehouse_journal.operations(warehouse_uuid,id,payload)
                VALUES($1,$2,$3) ON CONFLICT (warehouse_uuid,request_id) DO NOTHING",
                    &[&self.warehouse, &op.id, &payload],
                )
                .await
                .map_err(unavailable)?;
            if added != 1 {
                return Err(Status::already_exists("Request identity already admitted"));
            }
            Ok(())
        })
        .await?;
        op.lease = Some(Arc::new(lease));
        Ok(op)
    }

    pub(crate) async fn committed(&self, id: &str, rows: i64) -> Result<(), Status> {
        self.record(id, "committed", Some(rows)).await
    }

    /// Record a pending operation's outcome once. Repeating the same outcome
    /// is accepted; a different one is refused.
    async fn record(&self, id: &str, state: &str, rows: Option<i64>) -> Result<(), Status> {
        self.transaction(async |tx| {
            let row = tx
                .query_opt(
                    "SELECT id,payload FROM warehouse_journal.operations
                WHERE warehouse_uuid=$1 AND id=$2 FOR UPDATE",
                    &[&self.warehouse, &id],
                )
                .await
                .map_err(unavailable)?
                .ok_or_else(|| Status::not_found("Unknown write operation"))?;
            let mut op = self.decode(row)?;
            if op.state == "pending" {
                op.state = state.into();
                op.rows = rows;
                self.validate(id, &op)?;
                let payload = serde_json::to_value(op).map_err(unavailable)?;
                let changed = tx
                    .execute(
                        "UPDATE warehouse_journal.operations SET payload=$3
                    WHERE warehouse_uuid=$1 AND id=$2 AND state='pending'",
                        &[&self.warehouse, &id, &payload],
                    )
                    .await
                    .map_err(unavailable)?;
                if changed != 1 {
                    return Err(recovery_unavailable());
                }
            } else if op.state != state || op.rows != rows {
                return Err(Status::failed_precondition(
                    "Terminal write outcome cannot be changed",
                ));
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn reconcile(&self, key: Option<&Key>) -> Result<(), Status> {
        let pending = self.operations(true).await?;
        if pending.is_empty() {
            return Ok(());
        }
        let Some(snapshot) = self.scope.snapshot().await else {
            return Ok(());
        };
        for op in pending
            .iter()
            .filter(|op| key.is_none_or(|key| key == &op.key))
        {
            self.settle(&snapshot, op).await?;
        }
        Ok(())
    }

    /// Record a pending operation's outcome from durable evidence: committed
    /// if its commit exists, or fenced once its writer is gone and the only
    /// slot it could publish is provably closed to it. Otherwise it stays
    /// pending and keeps its barrier.
    async fn settle(
        &self,
        snapshot: &lance::ScopedCatalogSnapshot,
        op: &Operation,
    ) -> Result<(), Status> {
        let committed = async || match scoped_committed_rows(snapshot, op).await {
            Some(rows) => Ok(Some(i64::try_from(rows).map_err(unavailable)?)),
            None => Ok::<_, Status>(None),
        };
        if let Some(rows) = committed().await? {
            return self.committed(&op.id, rows).await;
        }
        if !self.owner.fencing || self.owner.live.is_live(&op.id) {
            return Ok(());
        }
        let Some(path) = scoped_fence_path(op) else {
            return Ok(());
        };
        // Storage errors prove nothing; the barrier stays until a later try.
        // Boxed: the storage future is deep and this runs inside request handlers.
        let fence: futures::future::BoxFuture<'_, _> =
            Box::pin(snapshot.fence_table_write(&path, &op.intent));
        match fence.await {
            Ok(lance::WriteResolution::Fenced) => self.record(&op.id, "fenced", None).await,
            Ok(_) | Err(_) => match committed().await? {
                Some(rows) => self.committed(&op.id, rows).await,
                None => Ok(()),
            },
        }
    }

    /// Refuse new writes once shutdown has begun.
    pub(crate) fn admitting(&self) -> Result<(), Status> {
        self.owner.live.admitting()
    }

    /// The operation for `request`, after any live write of it here ends.
    pub(crate) async fn finished_request(
        &self,
        request: &str,
    ) -> Result<Option<Operation>, Status> {
        let op = self.request(request).await?;
        let Some(finished) = op
            .as_ref()
            .filter(|op| op.state == "pending")
            .and_then(|op| self.owner.live.finished(&op.id))
        else {
            return Ok(op);
        };
        finished.await;
        let key = op.expect("pending operation").key;
        self.reconcile(Some(&key)).await?;
        self.request(request).await
    }

    pub(super) async fn proof(&self, id: &str) -> Result<Option<i64>, Status> {
        let op = self.operation(id).await?;
        self.scope.committed_rows(&op).await
    }

    pub(crate) async fn recover(&self, id: &str) -> Result<Operation, Status> {
        let op = self.operation(id).await?;
        if op.state == "pending" {
            let snapshot = self
                .scope
                .snapshot()
                .await
                .ok_or_else(recovery_unresolved)?;
            self.settle(&snapshot, &op).await?;
        }
        let op = self.operation(id).await?;
        if op.state == "pending" {
            return Err(recovery_unresolved());
        }
        Ok(op)
    }
}
