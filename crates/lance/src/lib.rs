//! Shared Lance integration. All services must install the same codecs.
mod catalog;
mod maintenance;
#[cfg(test)]
mod maintenance_tests;
#[cfg(test)]
mod minio_cleanup_tests;
use catalog::write as catalog_write;
pub use maintenance::{cleanup_table, prepare_cleanup, CleanupReport, CleanupTarget};
mod codec;
mod planning;
mod search;
mod storage;
mod table;
mod write;

use planning::{ann_planner, compat, vector_optimizer};
use search::{fts, vector};
use table::{provider, scan, unified_provider};
#[cfg(feature = "recovery-test-hooks")]
use write::recovery_test_hooks;
#[cfg(test)]
use write::{fencing_tests, minio_fencing_tests};
use write::{mutation, outcome, recovery};

pub use vector_optimizer::ExactVectorTopK;

pub use catalog::{
    catalog_ownership, display_schema, ledger_key, namespace_ownership, namespace_path,
    object_path, parse_path, planning_namespace, quoted_path, resolved_path, sql_namespace,
    table_reference, validate_path, validate_schema, view_definitions, CatalogOwnership,
    LanceCatalog, NamespaceIdentity, NamespaceOwner, ObjectPath, OwnedObjectKind, RelationKind,
    ScopedCatalogSnapshot, ViewDefinition, ViewPath, WriteOptions, DATABASE, DEFAULT_SCHEMA,
    ROOT_CATALOG, ROOT_SCHEMA,
};
pub use catalog_write::{
    prepare_catalog_write, publish_catalog_change, validate_catalog_change, CatalogChange,
};
pub use codec::{
    logical_codec, logical_codec_with_scope_encoder, physical_codec, physical_codec_for_executor,
    physical_codec_with_embedding, ScanOperation, ScanScopeEncoder,
};
pub use compat::{scheduler_session_state, SerializableMemoryProjection};
pub use fts::{
    register_fts, register_fts_search, register_scoped_fts_indexes, register_scoped_vector_indexes,
    FtsTable, MaintenanceKind, TableMaintenance,
};
pub use outcome::WriteFailure;
pub use provider::LanceTable;
pub use recovery::{
    committed_rows, fence_write, prepare_write, resolve_write, WriteIntent, WriteKind,
    WriteResolution,
};
pub use scan::LanceScan;
pub use storage::{storage_options, ScanStorage, ScanStorageResolver, ScopedObjectStore};
pub use unified_provider::LanceProvider;
pub use vector::{register_vector, VectorTable};

use datafusion::common::{DataFusionError, Result};

fn external(error: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

fn invalid(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(message.into())
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Snapshot {
    pub uri: String,
    pub version: u64,
    pub schema: arrow_schema::Schema,
    pub fragments: Vec<u64>,
    #[serde(default)]
    pub mutation_id: String,
    #[serde(default)]
    pub fixed_mutation_id: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub append_creation: Option<String>,
}

impl Snapshot {
    fn validate(&self) -> Result<()> {
        if self.uri.starts_with("gs://") {
            storage::cloud_path(&self.uri)?;
        } else {
            validate_uri(&self.uri)?;
        }
        if self.version == 0 {
            return Err(invalid("Lance snapshot version must be positive"));
        }
        if let Some(creation) = &self.append_creation {
            if !self.fixed_mutation_id || uuid::Uuid::parse_str(creation).is_err() {
                return Err(invalid("Invalid scoped append creation identity"));
            }
        }
        let unique: std::collections::HashSet<_> = self.fragments.iter().collect();
        if unique.len() != self.fragments.len() {
            return Err(invalid("Duplicate Lance fragment IDs"));
        }
        Ok(())
    }

    fn validate_scope(&self, scope: Option<&str>) -> Result<()> {
        match scope {
            Some(scope) => storage::validate_scan_scope(scope),
            None => validate_uri(&self.uri),
        }
    }
}

fn validate_uri(uri: &str) -> Result<()> {
    if uri.is_empty() || uri.contains('?') || uri.contains('#') || uri.contains('@') {
        return Err(invalid(
            "Dataset URI must be nonempty and contain no credentials, query, or fragment",
        ));
    }
    if uri.contains("://") && !uri.starts_with("s3://") && !uri.starts_with("file://") {
        return Err(invalid("Only local files and s3:// datasets are supported"));
    }
    Ok(())
}
