//! Durable evidence and fixed-slot fencing for one pinned DML or index operation.
//! Absence alone never proves failure. A tagged, data-preserving transaction
//! must win the exact same atomic manifest slot as the old worker.
use crate::{external, invalid, storage_options, LanceTable};
use datafusion::{
    common::Result,
    datasource::{provider_as_source, source_as_provider},
    logical_expr::LogicalPlan,
};
use lance_sdk::dataset::{builder::DatasetBuilder, Dataset};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WriteKind {
    #[default]
    Dml,
    Index,
    Catalog,
    Compaction,
    /// Filtered delete with explicit warehouse storage and a typed commit marker.
    ScopedDelete,
    /// Inverted index creation with scoped storage and a typed commit marker.
    ScopedFtsIndex,
    /// Inverted index optimization with a separately authorized worker capability.
    ScopedFtsOptimize,
    /// Inverted index metadata removal with a separately authorized worker capability.
    ScopedFtsDrop,
    /// Typed worker operation resolved only through its bound catalog, SQL and original slot.
    ScopedMaintenance,
    /// Terminal controller receipt of absence at a catalog version. No mutation was submitted.
    ScopedAbsentDrop,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WriteIntent {
    /// Old journal records default to DML; legacy index records had empty IDs
    /// and remain deliberately unrecoverable rather than being upgraded.
    #[serde(default)]
    pub kind: WriteKind,
    pub uri: String,
    pub read_version: u64,
    pub mutation_id: String,
    /// First transaction UUID distinguishes a replacement dataset at the same URI.
    pub creation_transaction: String,
}

/// Bind the logical target's identity before it is serialized/submitted. Normal
/// unbound providers still generate a different ID for each physical mutation.
pub async fn prepare_write(mut plan: LogicalPlan) -> Result<(LogicalPlan, Option<WriteIntent>)> {
    let LogicalPlan::Dml(dml) = &mut plan else {
        if let LogicalPlan::TableScan(scan) = &plan {
            let provider = source_as_provider(&scan.source)?;
            if let Some(fts) = provider.downcast_ref::<crate::FtsTable>() {
                if !fts.is_write() {
                    return Ok((plan, None));
                }
                if fts.scoped_index_kind().is_some() {
                    return Err(invalid(
                        "Prepared scoped FTS index cannot use ambient storage",
                    ));
                }
                let mut fts = fts.clone();
                fts.snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
                fts.snapshot.fixed_mutation_id = true;
                let snapshot = &fts.snapshot;
                let ds = DatasetBuilder::from_uri(&snapshot.uri)
                    .with_version(snapshot.version)
                    .with_storage_options(storage_options())
                    .load()
                    .await
                    .map_err(external)?;
                let creation = ds
                    .read_transaction_by_version(1)
                    .await
                    .map_err(external)?
                    .ok_or_else(|| invalid("Missing creation transaction"))?;
                let intent = WriteIntent {
                    kind: fts.write_kind(),
                    uri: snapshot.uri.clone(),
                    read_version: snapshot.version,
                    mutation_id: snapshot.mutation_id.clone(),
                    creation_transaction: creation.uuid,
                };
                fts.creation_transaction = Some(intent.creation_transaction.clone());
                if let LogicalPlan::TableScan(scan) = &mut plan {
                    scan.source = provider_as_source(Arc::new(fts));
                }
                return Ok((plan, Some(intent)));
            }
        }
        return Ok((plan, None));
    };
    let provider = source_as_provider(&dml.target)?;
    let unified = provider.downcast_ref::<crate::LanceProvider>();
    let table = unified
        .and_then(crate::LanceProvider::as_table)
        .or_else(|| provider.downcast_ref::<LanceTable>())
        .ok_or_else(|| invalid("Write target is not a Lance table"))?;
    // Scoped targets must be prepared through their bound catalog, never reopened
    // using the stock process storage configuration (including append targets).
    if table.scan_scope.is_some()
        || table.scoped_delete.is_some()
        || table.snapshot.append_creation.is_some()
    {
        return Err(invalid("Scoped DML cannot use ambient storage"));
    }
    let mut table = table.clone();
    table.snapshot.mutation_id = uuid::Uuid::new_v4().to_string();
    table.snapshot.fixed_mutation_id = true;
    let ds = DatasetBuilder::from_uri(&table.snapshot.uri)
        .with_version(table.snapshot.version)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    let intent = WriteIntent {
        kind: WriteKind::Dml,
        uri: table.snapshot.uri.clone(),
        read_version: table.snapshot.version,
        mutation_id: table.snapshot.mutation_id.clone(),
        creation_transaction: creation_transaction(&ds).await?,
    };
    dml.target = if unified.is_some() {
        provider_as_source(Arc::new(crate::LanceProvider::table(table)))
    } else {
        provider_as_source(Arc::new(table))
    };
    Ok((plan, Some(intent)))
}

pub(crate) async fn creation_transaction(ds: &Dataset) -> Result<String> {
    ds.read_transaction_by_version(1)
        .await
        .map_err(external)?
        .map(|tx| tx.uuid)
        .ok_or_else(|| invalid("Missing creation transaction: cannot safely journal this dataset"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteResolution {
    Committed(u64),
    Fenced,
    Unresolved,
}

/// Positive proof only; foreign commits, missing history and replacement tables
/// do not authorize a new write. Fences use a separate property, never a result ID.
pub async fn resolve_write(intent: &WriteIntent) -> Result<WriteResolution> {
    match intent.kind {
        WriteKind::ScopedAbsentDrop => {
            return Err(invalid(
                "A missing-object receipt has no storage write to recover",
            ))
        }
        WriteKind::ScopedMaintenance => {
            return Err(invalid(
                "Scoped maintenance requires bound warehouse recovery",
            ))
        }
        WriteKind::ScopedDelete => {
            return Err(invalid("Scoped DELETE requires bound warehouse recovery"));
        }
        WriteKind::ScopedFtsIndex | WriteKind::ScopedFtsOptimize | WriteKind::ScopedFtsDrop => {
            return Err(invalid(
                "Scoped FTS index requires bound warehouse recovery",
            ));
        }
        _ => {}
    }
    crate::validate_uri(&intent.uri)?;
    // Legacy index actions had no identity; never invent recovery evidence.
    if intent.mutation_id.is_empty() {
        return Ok(WriteResolution::Unresolved);
    }
    let candidate = candidate_version(intent)?;
    let ds = DatasetBuilder::from_uri(&intent.uri)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    resolve_loaded_write(&ds, intent, candidate, Evidence::Stock).await
}

pub(crate) async fn resolve_scoped_append(
    ds: &Dataset,
    intent: &WriteIntent,
) -> Result<Option<u64>> {
    scoped_commit(ds, intent, Evidence::Append).await
}

pub(crate) async fn resolve_scoped_delete(
    ds: &Dataset,
    intent: &WriteIntent,
    predicate: &str,
) -> Result<Option<u64>> {
    scoped_commit(ds, intent, Evidence::Delete(predicate)).await
}

pub(crate) const SCOPED_FTS_INDEX_PROPERTY: &str = "erica.scoped_fts_index_create";

pub(crate) fn scoped_fts_index_marker(id: &str, column: &str, name: &str) -> Result<String> {
    serde_json::to_string(&(id, column, name)).map_err(external)
}

pub(crate) async fn resolve_scoped_fts_index(
    ds: &Dataset,
    intent: &WriteIntent,
    column: &str,
    name: &str,
) -> Result<Option<u64>> {
    let Some(field) = ds.schema().field(column) else {
        return Ok(None);
    };
    let marker = scoped_fts_index_marker(&intent.mutation_id, column, name)?;
    scoped_commit(
        ds,
        intent,
        Evidence::FtsIndex {
            field: field.id,
            name,
            marker: &marker,
        },
    )
    .await
}

pub(crate) async fn resolve_scoped_fts_optimization(
    ds: &Dataset,
    intent: &WriteIntent,
    name: &str,
) -> Result<Option<u64>> {
    let marker = crate::fts::scoped_optimize::marker(&intent.mutation_id, name)?;
    scoped_commit(
        ds,
        intent,
        Evidence::FtsOptimize {
            name,
            marker: &marker,
        },
    )
    .await
}

pub(crate) async fn resolve_scoped_fts_drop(
    ds: &Dataset,
    intent: &WriteIntent,
    name: &str,
) -> Result<Option<u64>> {
    let marker = crate::fts::scoped_drop::marker(&intent.mutation_id, name)?;
    scoped_commit(
        ds,
        intent,
        Evidence::FtsDrop {
            name,
            marker: &marker,
        },
    )
    .await
}

#[derive(Clone, Copy)]
pub(crate) enum ScopedCatalogOperation {
    TableCreation,
    NamespaceCreation,
    ViewCreation,
    ViewDrop(crate::NamespaceIdentity),
    TableDrop(crate::NamespaceIdentity),
    NamespaceDrop(crate::NamespaceIdentity),
    OwnerTransfer {
        kind: crate::OwnedObjectKind,
        original: crate::NamespaceIdentity,
        recipient: uuid::Uuid,
    },
}

impl ScopedCatalogOperation {
    pub(crate) fn property(self) -> &'static str {
        match self {
            Self::TableCreation => "erica.scoped_creation",
            Self::NamespaceCreation => "erica.scoped_namespace_creation",
            Self::ViewCreation => "erica.scoped_view_creation",
            Self::ViewDrop(_) => "erica.scoped_view_drop",
            Self::TableDrop(_) => "erica.scoped_table_drop",
            Self::NamespaceDrop(_) => "erica.scoped_namespace_drop",
            Self::OwnerTransfer { kind, .. } => match kind {
                crate::OwnedObjectKind::Table => "erica.scoped_table_owner_transfer",
                crate::OwnedObjectKind::View => "erica.scoped_view_owner_transfer",
                crate::OwnedObjectKind::Namespace => "erica.scoped_namespace_owner_transfer",
            },
        }
    }

    pub(crate) fn marker(self, path: &[String]) -> Result<String> {
        match self {
            Self::ViewDrop(identity)
            | Self::TableDrop(identity)
            | Self::NamespaceDrop(identity) => serde_json::to_string(&(path, identity)),
            Self::OwnerTransfer {
                original,
                recipient,
                ..
            } => serde_json::to_string(&(path, original, recipient)),
            _ => serde_json::to_string(path),
        }
        .map_err(external)
    }
}

pub(crate) async fn resolve_scoped_catalog(
    ds: &Dataset,
    intent: &WriteIntent,
    operation: ScopedCatalogOperation,
    path: &[String],
) -> Result<Option<u64>> {
    let marker = operation.marker(path)?;
    scoped_commit(ds, intent, Evidence::Catalog(operation, &marker)).await
}

async fn scoped_commit(
    ds: &Dataset,
    intent: &WriteIntent,
    evidence: Evidence<'_>,
) -> Result<Option<u64>> {
    if intent.mutation_id.is_empty() {
        return Ok(None);
    }
    Ok(
        match resolve_loaded_write(ds, intent, candidate_version(intent)?, evidence).await? {
            WriteResolution::Committed(rows) => Some(rows),
            _ => None,
        },
    )
}

#[derive(Clone, Copy)]
enum Evidence<'a> {
    Stock,
    Append,
    Delete(&'a str),
    FtsIndex {
        field: i32,
        name: &'a str,
        marker: &'a str,
    },
    FtsOptimize {
        name: &'a str,
        marker: &'a str,
    },
    FtsDrop {
        name: &'a str,
        marker: &'a str,
    },
    Catalog(ScopedCatalogOperation, &'a str),
}

fn candidate_version(intent: &WriteIntent) -> Result<u64> {
    intent
        .read_version
        .checked_add(1)
        .ok_or_else(|| invalid("Version overflow"))
}

async fn resolve_loaded_write(
    ds: &Dataset,
    intent: &WriteIntent,
    candidate: u64,
    evidence: Evidence<'_>,
) -> Result<WriteResolution> {
    let Some(creation) = ds.read_transaction_by_version(1).await.map_err(external)? else {
        return Ok(WriteResolution::Unresolved);
    };
    if creation.uuid != intent.creation_transaction || ds.version_id() < candidate {
        return Ok(WriteResolution::Unresolved);
    }
    let Some(tx) = ds
        .read_transaction_by_version(candidate)
        .await
        .map_err(external)?
    else {
        return Ok(WriteResolution::Unresolved);
    };
    let Some(properties) = tx.transaction_properties else {
        return Ok(WriteResolution::Unresolved);
    };
    use lance_table::transaction::Operation;
    let matches_operation = match evidence {
        Evidence::Append => matches!(&tx.operation, Operation::Append { .. }),
        Evidence::Delete(predicate) => {
            matches!(&tx.operation, Operation::Delete { .. })
                && properties
                    .get(crate::mutation::SCOPED_DELETE_PROPERTY)
                    .map(String::as_str)
                    == Some(predicate)
        }
        Evidence::FtsIndex {
            field,
            name,
            marker,
        } => {
            matches!(&tx.operation, Operation::CreateIndex { new_indices, removed_indices }
                if removed_indices.is_empty() && matches!(new_indices.as_slice(), [idx]
                    if idx.name == name && idx.fields.as_slice() == [field]
                        && idx.dataset_version == intent.read_version
                        && idx.index_details.as_ref().is_some_and(|d| d.type_url.ends_with(".InvertedIndexDetails"))))
                && properties
                    .get(SCOPED_FTS_INDEX_PROPERTY)
                    .map(String::as_str)
                    == Some(marker)
                && properties.get("erica.rows").map(String::as_str) == Some("0")
        }
        Evidence::FtsOptimize { name, marker } => {
            tx.read_version == intent.read_version
                && properties
                    .get(crate::fts::scoped_optimize::PROPERTY)
                    .map(String::as_str)
                    == Some(marker)
                && properties.get("erica.rows").map(String::as_str) == Some("0")
                && crate::fts::scoped_optimize::matches_commit(
                    ds,
                    intent.read_version,
                    name,
                    &tx.operation,
                )
                .await?
        }
        Evidence::FtsDrop { name, marker } => {
            tx.read_version == intent.read_version
                && properties
                    .get(crate::fts::scoped_drop::PROPERTY)
                    .map(String::as_str)
                    == Some(marker)
                && properties.get("erica.rows").map(String::as_str) == Some("0")
                && crate::fts::scoped_drop::matches_commit(
                    ds,
                    intent.read_version,
                    name,
                    &tx.operation,
                )
                .await?
        }
        _ => true,
    };
    if tx.read_version != intent.read_version || !matches_operation {
        return Ok(WriteResolution::Unresolved);
    }
    if properties.get("erica.fenced_mutation_id") == Some(&intent.mutation_id)
        && matches!(&tx.operation, lance_table::transaction::Operation::Append { fragments } if fragments.is_empty())
    {
        return Ok(WriteResolution::Fenced);
    }
    if matches!(
        intent.kind,
        WriteKind::ScopedFtsIndex | WriteKind::ScopedFtsOptimize | WriteKind::ScopedFtsDrop
    ) {
        return Ok(
            if matches!(
                (intent.kind, evidence),
                (WriteKind::ScopedFtsIndex, Evidence::FtsIndex { .. })
                    | (WriteKind::ScopedFtsOptimize, Evidence::FtsOptimize { .. })
                    | (WriteKind::ScopedFtsDrop, Evidence::FtsDrop { .. })
            ) {
                WriteResolution::Committed(0)
            } else {
                WriteResolution::Unresolved
            },
        );
    }
    if intent.kind == WriteKind::Catalog {
        let catalog_operation = (matches!(&tx.operation, Operation::Overwrite { .. })
            && match evidence {
                Evidence::Stock => true,
                Evidence::Append
                | Evidence::Delete(_)
                | Evidence::FtsIndex { .. }
                | Evidence::FtsOptimize { .. }
                | Evidence::FtsDrop { .. } => false,
                Evidence::Catalog(operation, marker) => {
                    properties.get(operation.property()).map(String::as_str) == Some(marker)
                        && (matches!(operation, ScopedCatalogOperation::TableCreation)
                            || properties.get("erica.rows").map(String::as_str) == Some("0"))
                }
            })
            || (matches!(evidence, Evidence::Stock)
                && matches!(&tx.operation, Operation::UpdateConfig {
                config_updates: None, table_metadata_updates: Some(update),
                schema_metadata_updates: None, field_metadata_updates,
            } if !update.replace && field_metadata_updates.is_empty()
                && matches!(update.update_entries.as_slice(), [entry] if entry.key == "erica.sql_views.v1")));
        return Ok(
            if catalog_operation
                && properties.get("erica.catalog_operation_id") == Some(&intent.mutation_id)
            {
                match properties.get("erica.rows") {
                    Some(rows) => WriteResolution::Committed(rows.parse().map_err(external)?),
                    None => WriteResolution::Unresolved,
                }
            } else {
                WriteResolution::Unresolved
            },
        );
    }
    if intent.kind == WriteKind::Compaction {
        let operation = matches!(
            &tx.operation,
            lance_table::transaction::Operation::Rewrite { .. }
        ) || matches!(&tx.operation, lance_table::transaction::Operation::Append { fragments } if fragments.is_empty());
        return Ok(
            if operation
                && properties.get("erica.compaction_operation_id") == Some(&intent.mutation_id)
                && properties.get("erica.rows").map(String::as_str) == Some("0")
            {
                WriteResolution::Committed(0)
            } else {
                WriteResolution::Unresolved
            },
        );
    }
    if intent.kind == WriteKind::Index {
        let index_operation = matches!(
            &tx.operation,
            lance_table::transaction::Operation::CreateIndex { .. }
        ) || matches!(&tx.operation, lance_table::transaction::Operation::Append { fragments } if fragments.is_empty());
        return Ok(
            if index_operation
                && properties.get("erica.index_operation_id") == Some(&intent.mutation_id)
                && properties.get("erica.rows").map(String::as_str) == Some("0")
            {
                WriteResolution::Committed(0)
            } else {
                WriteResolution::Unresolved
            },
        );
    }
    if properties.get("erica.mutation_id") != Some(&intent.mutation_id) {
        return Ok(WriteResolution::Unresolved);
    }
    match properties.get("erica.rows") {
        Some(rows) => Ok(WriteResolution::Committed(rows.parse().map_err(external)?)),
        None => Ok(WriteResolution::Unresolved),
    }
}

pub async fn committed_rows(intent: &WriteIntent) -> Result<Option<u64>> {
    Ok(match resolve_write(intent).await? {
        WriteResolution::Committed(rows) => Some(rows),
        _ => None,
    })
}

/// Explicit operator recovery, not a timeout or a SQL retry. The old worker is
/// restricted to read_version + 1 by FixedVersionCommit. An empty Append races
/// it for that SAME immutable manifest. If our fence wins, every stale attempt
/// loses that slot and is forbidden from rebasing to the following version.
/// This is only valid with Erica's fixed-slot DML/index protocol and retained history.
pub async fn fence_write(intent: &WriteIntent) -> Result<WriteResolution> {
    fence_with_handler(intent, None).await
}

pub(crate) async fn fence_with_handler(
    intent: &WriteIntent,
    inner: Option<Arc<dyn lance_table::io::commit::CommitHandler>>,
) -> Result<WriteResolution> {
    uuid::Uuid::parse_str(&intent.mutation_id).map_err(external)?;
    let outcome = resolve_write(intent).await?;
    if outcome != WriteResolution::Unresolved {
        return Ok(outcome);
    }
    let latest = DatasetBuilder::from_uri(&intent.uri)
        .with_storage_options(storage_options())
        .load()
        .await
        .map_err(external)?;
    let creation = latest
        .read_transaction_by_version(1)
        .await
        .map_err(external)?;
    if creation.is_none_or(|tx| tx.uuid != intent.creation_transaction) {
        return Err(invalid("Dataset identity changed; cannot fence"));
    }
    // A foreign slot is not our recovery evidence. Preserve the barrier rather
    // than changing a table on the basis of unrelated or incomplete history.
    if latest.version_id() != intent.read_version {
        return resolve_write(intent).await;
    }
    let builder = DatasetBuilder::from_uri(&intent.uri).with_storage_options(storage_options());
    let attempt = claim_slot_with(builder, &intent.uri, intent, inner).await;
    // Never infer success/failure from the RPC. Read durable evidence even when
    // the publish reply was lost. Read errors or foreign evidence stay blocked.
    let outcome = resolve_write(intent).await?;
    if outcome != WriteResolution::Unresolved {
        return Ok(outcome);
    }
    attempt?;
    Ok(WriteResolution::Unresolved)
}

/// Publish the empty fence Append for `intent` at exactly `read_version + 1`
/// through `builder`, which carries the table's storage configuration.
pub(crate) async fn claim_slot(
    builder: DatasetBuilder,
    uri: &str,
    intent: &WriteIntent,
) -> Result<()> {
    claim_slot_with(builder, uri, intent, None).await
}

async fn claim_slot_with(
    builder: DatasetBuilder,
    uri: &str,
    intent: &WriteIntent,
    inner: Option<Arc<dyn lance_table::io::commit::CommitHandler>>,
) -> Result<()> {
    use crate::mutation::FixedVersionCommit;
    use lance_sdk::dataset::write::CommitBuilder;
    use lance_table::{
        io::commit::{ConditionalPutCommitHandler, RenameCommitHandler},
        transaction::{Operation, Transaction},
    };
    let expected = candidate_version(intent)?;
    let inner = inner.unwrap_or_else(|| {
        if crate::storage::cloud_uri(uri) {
            Arc::new(ConditionalPutCommitHandler)
        } else {
            Arc::new(RenameCommitHandler)
        }
    });
    #[cfg(feature = "recovery-test-hooks")]
    let inner = crate::recovery_test_hooks::wrap(inner, uri);
    let handler = Arc::new(FixedVersionCommit { expected, inner });
    let ds = builder
        .with_version(intent.read_version)
        .with_commit_handler(handler.clone())
        .load()
        .await
        .map_err(external)?;
    let mut tx = Transaction::new(
        intent.read_version,
        Operation::Append { fragments: vec![] },
        None,
    );
    tx.transaction_properties = Some(Arc::new(
        [(FENCE_PROPERTY.to_owned(), intent.mutation_id.clone())].into(),
    ));
    CommitBuilder::new(Arc::new(ds))
        .with_commit_handler(handler)
        .with_max_retries(0)
        .with_skip_auto_cleanup(true)
        .execute(tx)
        .await
        .map(|_| ())
        .map_err(crate::outcome::write_error)
}

const FENCE_PROPERTY: &str = "erica.fenced_mutation_id";

/// Whether the only slot this write could publish is closed to it. Our own
/// fence, or a transaction that does not mention this mutation, is `Fenced`.
/// A transaction that does mention it (the write itself) or missing history
/// is `Unresolved`: only commit evidence can settle that.
pub(crate) async fn closed_slot(ds: &Dataset, intent: &WriteIntent) -> Result<WriteResolution> {
    let slot = candidate_version(intent)?;
    if intent.mutation_id.is_empty() || ds.version_id() < slot {
        return Ok(WriteResolution::Unresolved);
    }
    let Some(tx) = ds
        .read_transaction_by_version(slot)
        .await
        .map_err(external)?
    else {
        return Ok(WriteResolution::Unresolved);
    };
    let properties = tx.transaction_properties.as_deref();
    let fence = properties.and_then(|p| p.get(FENCE_PROPERTY)) == Some(&intent.mutation_id)
        && tx.read_version == intent.read_version
        && matches!(&tx.operation, lance_table::transaction::Operation::Append { fragments } if fragments.is_empty());
    if fence {
        return Ok(WriteResolution::Fenced);
    }
    let mentions =
        properties.is_some_and(|p| p.values().any(|value| value.contains(&intent.mutation_id)));
    Ok(if mentions {
        WriteResolution::Unresolved
    } else {
        WriteResolution::Fenced
    })
}
