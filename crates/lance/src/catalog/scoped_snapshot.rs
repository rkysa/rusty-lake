//! Read ownership, view definitions and table locations from one directory manifest.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use datafusion::{
    arrow::{
        datatypes::SchemaRef,
        record_batch::{RecordBatchIterator, RecordBatchReader},
    },
    common::Result,
    datasource::{empty::EmptyTable, provider_as_source},
    logical_expr::{
        dml::{DmlStatement, WriteOp},
        LogicalPlan, LogicalPlanBuilder,
    },
    prelude::SessionContext,
};
use lance_sdk::dataset::builder::DatasetBuilder;

use super::{
    change::{change_rows, CatalogChange},
    options::ScopedStorage,
    ownership,
    views::{ViewDefinition, ViewPath},
    CatalogOwnership, LanceCatalog, NamespaceIdentity, NamespaceOwner, ObjectPath, OwnedObjectKind,
    RelationKind,
};
use crate::{
    external, invalid,
    mutation::ScopedDelete,
    recovery::{
        resolve_scoped_append, resolve_scoped_catalog, resolve_scoped_delete,
        resolve_scoped_fts_drop, resolve_scoped_fts_index, resolve_scoped_fts_optimization,
        ScopedCatalogOperation,
    },
    FtsTable, LanceTable, WriteIntent, WriteKind, WriteOptions, WriteResolution,
};

#[cfg(test)]
#[path = "scoped_snapshot_tests.rs"]
mod tests;

/// A scoped catalog manifest pinned for read authorization and table lookup.
pub struct ScopedCatalogSnapshot {
    catalog: Arc<LanceCatalog>,
    generation: String,
    version: u64,
    ownership: Arc<CatalogOwnership>,
    views: BTreeMap<ViewPath, ViewDefinition>,
    locations: Arc<BTreeMap<ObjectPath, String>>,
}

impl LanceCatalog {
    /// Read the current manifest using this catalog's explicit storage settings.
    pub async fn scoped_snapshot(self: &Arc<Self>) -> Result<ScopedCatalogSnapshot> {
        let source = self
            .snapshot_source
            .read()
            .map_err(|_| invalid("Scoped catalog unavailable"))?
            .clone()
            .unwrap_or_else(|| self.clone());
        source.read_scoped_snapshot().await
    }

    /// Install the explicit S3 connection of a verified snapshot for *future scoped snapshots*
    /// on this handle (including bound journal recovery). The trusted host must compare its
    /// current credential revision and supply the generation pinned at admission. This does
    /// not change stock directory APIs or an in-flight snapshot, nor does it replace a journal.
    pub fn refresh_scoped_snapshot_credentials(
        &self,
        verified: &ScopedCatalogSnapshot,
        admitted_generation: &str,
    ) -> Result<()> {
        let candidate = &verified.catalog;
        if !self.root.starts_with("s3://")
            || self.root != candidate.root
            || self.database != candidate.database
            || admitted_generation.is_empty()
            || verified.generation() != admitted_generation
            || !self
                .storage
                .as_ref()
                .zip(candidate.storage.as_ref())
                .is_some_and(|(a, b)| a.same_location_and_options(b))
        {
            return Err(invalid(
                "Cannot change scoped catalog location, storage settings or generation",
            ));
        }
        // Detach the immutable verified connection to prevent reference cycles and chains.
        let connection = Arc::new(candidate.database_handle(&self.database));
        *self
            .snapshot_source
            .write()
            .map_err(|_| invalid("Scoped catalog unavailable"))? = Some(connection);
        Ok(())
    }

    async fn read_scoped_snapshot(self: &Arc<Self>) -> Result<ScopedCatalogSnapshot> {
        let storage = self
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        let uri = format!("{}/__manifest", self.root().trim_end_matches('/'));
        ScopedStorage::check_location(self.root(), &uri).await?;
        let ds = storage
            .configure(DatasetBuilder::from_uri(&uri))
            .load()
            .await
            .map_err(external)?;
        if !ds.manifest().base_paths.is_empty() {
            return Err(invalid("Scoped catalog manifest has external base paths"));
        }
        for key in [
            "lance.namespace.manifest.reader_feature_flags",
            "lance.namespace.manifest.writer_feature_flags",
        ] {
            if let Some(raw) = ds.metadata().get(key) {
                if raw.parse::<u64>().map_err(external)? != 0 {
                    return Err(invalid("Unsupported scoped catalog feature flags"));
                }
            }
        }
        let creation = ds
            .read_transaction_by_version(1)
            .await
            .map_err(external)?
            .ok_or_else(|| invalid("Missing catalog creation transaction"))?;
        let batch = ownership::read_batch(&ds).await?;
        let view_rows = ownership::read_view_rows(&ds, &batch)?;
        let ownership = ownership::identities(&batch, &view_rows)?;
        let mut views = BTreeMap::new();
        for (namespace, (_, definitions)) in view_rows {
            for (name, definition) in definitions {
                let mut path = namespace.clone();
                path.push(name);
                super::validate_path(&path)?;
                views.insert(path, definition);
            }
        }
        let ids = ownership::strings(&batch, "object_id")?;
        let kinds = ownership::strings(&batch, "object_type")?;
        let locations = ownership::strings(&batch, "location")?;
        let locations = (0..batch.num_rows())
            .filter(|row| kinds.value(*row) == "table")
            .filter_map(|row| {
                super::views::text(locations, row).map(|location| {
                    (
                        super::views::namespace_path(ids.value(row)),
                        location.to_owned(),
                    )
                })
            })
            .collect();
        Ok(ScopedCatalogSnapshot {
            catalog: self.clone(),
            generation: creation.uuid,
            version: ds.version_id(),
            ownership: Arc::new(ownership),
            views,
            locations: Arc::new(locations),
        })
    }
}

impl ScopedCatalogSnapshot {
    pub fn generation(&self) -> &str {
        &self.generation
    }
    pub fn version(&self) -> u64 {
        self.version
    }
    pub fn ownership(&self) -> Arc<CatalogOwnership> {
        self.ownership.clone()
    }

    /// View definitions from the same version as the ownership records.
    pub fn views(&self) -> &BTreeMap<ViewPath, ViewDefinition> {
        &self.views
    }

    fn manifest_uri(&self) -> String {
        format!("{}/__manifest", self.catalog.root().trim_end_matches('/'))
    }

    /// Prepare a journal intent for creating an owned table.
    pub async fn prepare_create_table(&self, change: &CatalogChange) -> Result<WriteIntent> {
        if !matches!(change, CatalogChange::CreateOwnedTable { .. }) {
            return Err(invalid("Expected an owned table creation"));
        }
        self.prepare_catalog_change(change, None).await
    }

    /// Prepare a journal intent for creating an owned namespace, with no data staging.
    pub async fn prepare_create_namespace(&self, change: &CatalogChange) -> Result<WriteIntent> {
        if !matches!(change, CatalogChange::CreateOwnedNamespace { .. }) {
            return Err(invalid("Expected an owned namespace creation"));
        }
        self.prepare_catalog_change(change, None).await
    }

    /// Prepare a journal intent for an owned view in an existing namespace.
    /// The controller supplies a validated definition and its native dependencies.
    pub async fn prepare_create_view(&self, change: &CatalogChange) -> Result<WriteIntent> {
        if change.scoped_view_path().is_none() {
            return Err(invalid("Expected an owned view inside a namespace"));
        }
        self.prepare_catalog_change(change, None).await
    }

    /// Prepare metadata-only deletion of this exact owned view inside a namespace.
    pub async fn prepare_drop_view(
        &self,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<WriteIntent> {
        let change = self.owned_relation_drop(RelationKind::View, path, expected)?;
        self.prepare_catalog_change(&change, Some(expected)).await
    }

    /// Prepare an exact manifest-only drop of an owned table. A dependency
    /// from any saved view blocks the drop, regardless of view visibility.
    pub async fn prepare_drop_table(
        &self,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<WriteIntent> {
        let change = self.owned_relation_drop(RelationKind::Table, path, expected)?;
        self.prepare_catalog_change(&change, Some(expected)).await
    }

    /// Prepare deletion of exactly this owned, empty namespace. Check its
    /// complete pinned manifest, never a caller's filtered catalog view.
    pub async fn prepare_drop_namespace(
        &self,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<WriteIntent> {
        let change = self.owned_namespace_drop(path, expected)?;
        self.prepare_catalog_change(&change, Some(expected)).await
    }

    fn owned_namespace_drop(
        &self,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<CatalogChange> {
        if path.is_empty() || self.ownership.namespaces.get(path) != Some(&Some(expected)) {
            return Err(invalid("Expected the original owned namespace"));
        }
        Ok(CatalogChange::DropNamespace {
            path: path.to_vec(),
            if_exists: false,
            database: false,
        })
    }

    fn owned_relation_drop(
        &self,
        kind: RelationKind,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<CatalogChange> {
        if path.len() < 2 || self.ownership.relations.get(path) != Some(&(kind, Some(expected))) {
            return Err(invalid(
                "Expected the original owned relation inside a namespace",
            ));
        }
        let path = path.to_vec();
        Ok(match kind {
            RelationKind::View => CatalogChange::DropView {
                path,
                if_exists: false,
            },
            RelationKind::Table => CatalogChange::DropTable {
                path,
                if_exists: false,
            },
        })
    }

    /// Prepare a metadata-only change of owner of the exact native table.
    /// The caller binds and authorizes both identities before publication.
    pub async fn prepare_table_owner_transfer(
        &self,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
    ) -> Result<WriteIntent> {
        self.prepare_owner_transfer(OwnedObjectKind::Table, path, original, recipient)
            .await
    }

    /// Bind the original native resource and its new user owner to this snapshot's fixed manifest slot.
    pub async fn prepare_owner_transfer(
        &self,
        kind: OwnedObjectKind,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
    ) -> Result<WriteIntent> {
        let change = self.owner_transfer(kind, path, original, recipient)?;
        self.prepare_catalog_change(&change, Some(original)).await
    }

    fn owner_transfer(
        &self,
        kind: OwnedObjectKind,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
    ) -> Result<CatalogChange> {
        let identity = NamespaceIdentity {
            owner: NamespaceOwner::User(recipient),
            ..original
        };
        if recipient.is_nil() || identity == original {
            return Err(invalid("Expected a different user owner"));
        }
        match kind.relation() {
            Some(k)
                if path.len() > 1
                    && self.ownership.relations.get(path) == Some(&(k, Some(original))) =>
            {
                Ok(CatalogChange::SetRelationOwner {
                    path: path.to_vec(),
                    kind: k,
                    expected: Some(original),
                    identity,
                })
            }
            None if !path.is_empty()
                && self.ownership.namespaces.get(path) == Some(&Some(original)) =>
            {
                Ok(CatalogChange::SetNamespaceOwner {
                    path: path.to_vec(),
                    expected: Some(original),
                    identity,
                })
            }
            _ => Err(invalid("Expected the original owned object")),
        }
    }

    async fn prepare_catalog_change(
        &self,
        change: &CatalogChange,
        expected_owner: Option<NamespaceIdentity>,
    ) -> Result<WriteIntent> {
        let storage = self
            .catalog
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        let intent = WriteIntent {
            kind: WriteKind::Catalog,
            uri: self.manifest_uri(),
            read_version: self.version,
            mutation_id: uuid::Uuid::new_v4().to_string(),
            creation_transaction: self.generation.clone(),
        };
        ScopedStorage::check_location(self.catalog.root(), &intent.uri).await?;
        change_rows(&intent, change, Some(storage), expected_owner).await?;
        Ok(intent)
    }

    /// Publish only an empty owned table, using this snapshot's credentials
    /// for staging and its pinned manifest version for the commit slot.
    pub async fn publish_create_table(
        &self,
        intent: &WriteIntent,
        change: &CatalogChange,
        schema: SchemaRef,
    ) -> Result<u64> {
        self.publish_create_from_reader(
            intent,
            change,
            Box::new(RecordBatchIterator::new(std::iter::empty(), schema)),
            WriteOptions::default(),
        )
        .await
    }

    /// Stage Arrow data and publish an owned table using this snapshot. The
    /// reader should be fully spooled before the host admits the journal intent.
    pub async fn publish_create_from_reader(
        &self,
        intent: &WriteIntent,
        change: &CatalogChange,
        reader: Box<dyn RecordBatchReader + Send>,
        options: WriteOptions,
    ) -> Result<u64> {
        if !matches!(change, CatalogChange::CreateOwnedTable { .. })
            || !self.is_catalog_intent(intent)
            || self.version != intent.read_version
        {
            return Err(invalid(
                "Expected a table creation for this catalog snapshot",
            ));
        }
        super::write::publish_scoped_creation(&self.catalog, intent, change, Some(reader), options)
            .await
    }

    /// Create only an owned namespace in this snapshot's pinned manifest slot.
    pub async fn publish_create_namespace(
        &self,
        intent: &WriteIntent,
        change: &CatalogChange,
    ) -> Result<u64> {
        if !matches!(change, CatalogChange::CreateOwnedNamespace { .. })
            || !self.is_catalog_intent(intent)
            || self.version != intent.read_version
        {
            return Err(invalid(
                "Expected a namespace creation for this catalog snapshot",
            ));
        }
        super::write::publish_scoped_creation(
            &self.catalog,
            intent,
            change,
            None,
            WriteOptions::default(),
        )
        .await
    }

    /// Publish an owned view in the pinned manifest slot without staging a table.
    pub async fn publish_create_view(
        &self,
        intent: &WriteIntent,
        change: &CatalogChange,
    ) -> Result<u64> {
        if change.scoped_view_path().is_none()
            || !self.is_catalog_intent(intent)
            || self.version != intent.read_version
        {
            return Err(invalid(
                "Expected a view creation for this catalog snapshot",
            ));
        }
        super::write::publish_scoped_creation(
            &self.catalog,
            intent,
            change,
            None,
            WriteOptions::default(),
        )
        .await
    }

    /// Delete only the original owned view from this pinned manifest slot.
    /// No dataset is staged or removed, even if the name is later reused.
    pub async fn publish_drop_view(
        &self,
        intent: &WriteIntent,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<u64> {
        let change = self.owned_relation_drop(RelationKind::View, path, expected)?;
        self.publish_owned_change(intent, &change, expected).await
    }

    /// Unregister only this exact owned table in the pinned manifest slot.
    /// The table dataset and all of its files remain untouched.
    pub async fn publish_drop_table(
        &self,
        intent: &WriteIntent,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<u64> {
        let change = self.owned_relation_drop(RelationKind::Table, path, expected)?;
        self.publish_owned_change(intent, &change, expected).await
    }

    /// Remove only the original empty, owned namespace from the pinned manifest.
    /// The snapshot and the publication slot both prevent deleting replacements.
    pub async fn publish_drop_namespace(
        &self,
        intent: &WriteIntent,
        path: &[String],
        expected: NamespaceIdentity,
    ) -> Result<u64> {
        let change = self.owned_namespace_drop(path, expected)?;
        self.publish_owned_change(intent, &change, expected).await
    }

    /// Change only the table's owner, preserving its resource ID and dataset.
    /// A stale intent can only return its own previously committed outcome.
    pub async fn publish_table_owner_transfer(
        &self,
        intent: &WriteIntent,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
    ) -> Result<u64> {
        self.publish_owner_transfer(intent, OwnedObjectKind::Table, path, original, recipient)
            .await
    }

    /// Publish a metadata-only handoff, preserving native resource and data identities.
    pub async fn publish_owner_transfer(
        &self,
        intent: &WriteIntent,
        kind: OwnedObjectKind,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
    ) -> Result<u64> {
        let change = self.owner_transfer(kind, path, original, recipient)?;
        self.publish_owned_change(intent, &change, original).await
    }

    async fn publish_owned_change(
        &self,
        intent: &WriteIntent,
        change: &CatalogChange,
        expected: NamespaceIdentity,
    ) -> Result<u64> {
        if !self.is_catalog_intent(intent) || self.version != intent.read_version {
            return Err(invalid(
                "Expected an owned change for this catalog snapshot",
            ));
        }
        super::write::publish_scoped_owned_change(&self.catalog, intent, change, expected).await
    }

    /// Read-only recovery of an exact tagged catalog overwrite. Never opens
    /// an untrusted journal URI or writes a fence to an unresolved slot.
    pub async fn committed_table_creation(
        &self,
        table: &[String],
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        self.committed_catalog_change(ScopedCatalogOperation::TableCreation, table, intent)
            .await
    }

    /// Read-only proof for a namespace creation, never a table creation or fence.
    pub async fn committed_namespace_creation(
        &self,
        namespace: &[String],
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        self.committed_catalog_change(ScopedCatalogOperation::NamespaceCreation, namespace, intent)
            .await
    }

    /// Read-only proof for an owned view creation, never a table or namespace creation.
    pub async fn committed_view_creation(
        &self,
        view: &[String],
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if view.len() < 2 {
            return Ok(None);
        }
        self.committed_catalog_change(ScopedCatalogOperation::ViewCreation, view, intent)
            .await
    }

    /// Read-only proof of the original view drop, not evidence inferred from
    /// absence or the identity currently published under the same name.
    pub async fn committed_view_drop(
        &self,
        view: &[String],
        original: NamespaceIdentity,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if view.len() < 2 {
            return Ok(None);
        }
        self.committed_catalog_change(ScopedCatalogOperation::ViewDrop(original), view, intent)
            .await
    }

    /// Read-only proof of the original table drop, never inferred from table
    /// absence, the replacement's identity, or the presence of old files.
    pub async fn committed_table_drop(
        &self,
        table: &[String],
        original: NamespaceIdentity,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if table.len() < 2 {
            return Ok(None);
        }
        self.committed_catalog_change(ScopedCatalogOperation::TableDrop(original), table, intent)
            .await
    }

    /// Read-only proof of the original namespace drop, never inferred from
    /// absence or from the identity currently published under the same name.
    pub async fn committed_namespace_drop(
        &self,
        namespace: &[String],
        original: NamespaceIdentity,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        super::path::validate_namespace_path(namespace)?;
        self.committed_catalog_change(
            ScopedCatalogOperation::NamespaceDrop(original),
            namespace,
            intent,
        )
        .await
    }

    /// Read-only proof for one original table and exact destination user.
    /// The current owner or a reused name is never proof of an earlier write.
    pub async fn committed_table_owner_transfer(
        &self,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        self.committed_owner_transfer(OwnedObjectKind::Table, path, original, recipient, intent)
            .await
    }

    /// Check kind-specific evidence in the original slot, not the currently visible owner or name.
    pub async fn committed_owner_transfer(
        &self,
        kind: OwnedObjectKind,
        path: &[String],
        original: NamespaceIdentity,
        recipient: uuid::Uuid,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if path.is_empty()
            || (kind.relation().is_some() && path.len() < 2)
            || recipient.is_nil()
            || original.owner == NamespaceOwner::User(recipient)
        {
            return Ok(None);
        }
        self.committed_catalog_change(
            ScopedCatalogOperation::OwnerTransfer {
                kind,
                original,
                recipient,
            },
            path,
            intent,
        )
        .await
    }

    async fn committed_catalog_change(
        &self,
        operation: ScopedCatalogOperation,
        path: &[String],
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if !self.is_catalog_intent(intent) {
            return Ok(None);
        }
        let storage = self
            .catalog
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        let ds = self
            .catalog
            .load_scoped_dataset(&self.manifest_uri(), storage)
            .await?;
        resolve_scoped_catalog(&ds, intent, operation, path).await
    }

    fn is_catalog_intent(&self, intent: &WriteIntent) -> bool {
        intent.kind == WriteKind::Catalog
            && !intent.mutation_id.is_empty()
            && intent.uri == self.manifest_uri()
            && intent.creation_transaction == self.generation
    }

    /// Prepare an append against this snapshot's registered table location using
    /// explicit credentials. The provider and intent share the same commit ID
    /// and table creation identity; neither contains storage secrets.
    pub async fn prepare_append(&self, table: &[String]) -> Result<(LanceTable, WriteIntent)> {
        let dataset = self.load_registered_table(table).await?;
        let (mut provider, intent) = self.prepare_table_write(&dataset, WriteKind::Dml).await?;
        provider.snapshot.append_creation = Some(intent.creation_transaction.clone());
        Ok((provider, intent))
    }

    /// Prepare a filtered DELETE against a registered table with explicit
    /// storage. The caller must authorize the table and predicate before using
    /// this plan; the executor must separately authorize delete storage.
    pub async fn prepare_delete(
        &self,
        table: &[String],
        predicate: &str,
    ) -> Result<(LogicalPlan, WriteIntent)> {
        let dataset = self.load_registered_table(table).await?;
        let (mut provider, intent) = self
            .prepare_table_write(&dataset, WriteKind::ScopedDelete)
            .await?;
        let delete = ScopedDelete {
            creation: intent.creation_transaction.clone(),
            predicate: predicate.to_owned(),
        };
        delete.validate(&provider.snapshot)?;
        // Validate with the same Lance planner the worker will use, before
        // recording any intent or opening a scheduler job.
        delete
            .filter(&dataset)
            .map_err(|_| invalid("Invalid scoped DELETE predicate"))?;
        provider.scoped_delete = Some(delete);
        let name = super::table_reference(table);
        // DML has a required relational child, but scoped DELETE takes its
        // predicate and schema solely from the pinned target provider.
        let empty = Arc::new(EmptyTable::new(Arc::new(provider.snapshot.schema.clone())));
        let source =
            LogicalPlanBuilder::scan(name.clone(), provider_as_source(empty), None)?.build()?;
        let plan = LogicalPlan::Dml(DmlStatement::new(
            name,
            provider_as_source(Arc::new(provider)),
            WriteOp::Delete,
            Arc::new(source),
        ));
        Ok((plan, intent))
    }

    /// Prepare a named inverted index on one text column of a registered table.
    /// The caller must authorize table ownership; executors must independently
    /// resolve storage for index creation. No credentials enter the provider.
    pub async fn prepare_create_fts_index(
        &self,
        table: &[String],
        column: &str,
        name: &str,
    ) -> Result<(FtsTable, WriteIntent)> {
        let dataset = self.load_registered_table(table).await?;
        let (provider, intent) = self
            .prepare_table_write(&dataset, WriteKind::ScopedFtsIndex)
            .await?;
        let index = FtsTable::create_scoped(
            provider,
            column.to_owned(),
            name.to_owned(),
            intent.creation_transaction.clone(),
        )?;
        crate::fts::require_new_index(&dataset, name).await?;
        Ok((index, intent))
    }

    /// Prepare optimization of an existing named inverted index. The host
    /// authorizes table ownership and the worker independently resolves storage.
    pub async fn prepare_optimize_fts_index(
        &self,
        table: &[String],
        name: &str,
    ) -> Result<(FtsTable, WriteIntent)> {
        let dataset = self.load_registered_table(table).await?;
        let (provider, intent) = self
            .prepare_table_write(&dataset, WriteKind::ScopedFtsOptimize)
            .await?;
        let index = FtsTable::optimize_scoped(
            provider,
            name.to_owned(),
            intent.creation_transaction.clone(),
        )?;
        crate::fts::scoped_optimize::preflight(&dataset, name).await?;
        Ok((index, intent))
    }

    /// Prepare metadata-only removal of a named inverted index. The host
    /// authorizes table ownership; the worker separately authorizes index drop.
    pub async fn prepare_drop_fts_index(
        &self,
        table: &[String],
        name: &str,
    ) -> Result<(FtsTable, WriteIntent)> {
        let dataset = self.load_registered_table(table).await?;
        let (provider, intent) = self
            .prepare_table_write(&dataset, WriteKind::ScopedFtsDrop)
            .await?;
        let index = FtsTable::drop_scoped(
            provider,
            name.to_owned(),
            intent.creation_transaction.clone(),
        )?;
        crate::fts::scoped_drop::preflight(&dataset, name).await?;
        Ok((index, intent))
    }

    /// Bind a typed worker operation to this registered table and version. The host
    /// checks ownership; the worker must separately admit the specific operation.
    pub async fn prepare_table_maintenance(
        &self,
        table: &[String],
        action: &crate::TableMaintenance,
    ) -> Result<(FtsTable, WriteIntent)> {
        let ds = self.load_registered_table(table).await?;
        let (provider, intent) = self
            .prepare_table_write(&ds, WriteKind::ScopedMaintenance)
            .await?;
        let op = FtsTable::scoped_index(
            provider,
            crate::fts::Operation::MaintenanceScoped(action.clone()),
            intent.creation_transaction.clone(),
        )?;
        action.preflight(&ds).await?;
        Ok((op, intent))
    }

    /// Positive evidence in the exact original manifest slot; never replay the operation.
    pub async fn committed_table_maintenance(
        &self,
        table: &[String],
        action: &crate::TableMaintenance,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if intent.kind != WriteKind::ScopedMaintenance {
            return Ok(None);
        }
        let Some(ds) = self.load_commit_target(table, intent).await? else {
            return Ok(None);
        };
        action.committed(&ds, intent).await
    }

    async fn prepare_table_write(
        &self,
        dataset: &lance_sdk::Dataset,
        kind: WriteKind,
    ) -> Result<(LanceTable, WriteIntent)> {
        let scope = self
            .catalog
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?
            .scope
            .clone();
        let mut provider =
            LanceTable::from_open_dataset(dataset)?.with_scan_storage_scope(scope)?;
        provider.snapshot.fixed_mutation_id = true;
        let intent = WriteIntent {
            kind,
            uri: provider.snapshot.uri.clone(),
            read_version: provider.snapshot.version,
            mutation_id: provider.snapshot.mutation_id.clone(),
            creation_transaction: crate::recovery::creation_transaction(dataset).await?,
        };
        Ok((provider, intent))
    }

    async fn load_registered_table(&self, table: &[String]) -> Result<lance_sdk::Dataset> {
        let relative = self
            .locations
            .get(table)
            .ok_or_else(|| invalid("Table not registered in scoped catalog"))?;
        let location = self.catalog.resolve_relative_location(relative)?;
        let storage = self
            .catalog
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        self.catalog.load_scoped_dataset(&location, storage).await
    }

    /// Read-only offline check of the catalog and its currently registered native tables.
    /// Refuse alternate branches, external base paths, aliased table locations, or unverifiable
    /// versions. It does not establish a storage fence or prove that unregistered files are unused.
    pub async fn validate_local_history(&self) -> Result<()> {
        async fn validate(ds: &lance_sdk::Dataset) -> Result<()> {
            if ds.manifest().branch.is_some()
                || !ds.list_branches().await.map_err(external)?.is_empty()
            {
                return Err(invalid(
                    "Alternate branches are not supported by scoped cold verification",
                ));
            }
            let versions = ds.versions().await.map_err(external)?;
            if versions.len() > 16384 || versions.is_empty() {
                return Err(invalid("Unsupported scoped history size"));
            }
            for v in versions {
                let pinned = ds.checkout_version(v.version).await.map_err(external)?;
                if pinned.manifest().branch.is_some() || !pinned.manifest().base_paths.is_empty() {
                    return Err(invalid(
                        "Historical external base paths or branches are not supported",
                    ));
                }
                pinned.validate().await.map_err(external)?;
            }
            Ok(())
        }
        let storage = self
            .catalog
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        let manifest = self
            .catalog
            .load_scoped_dataset(&self.manifest_uri(), storage)
            .await?;
        if manifest.version_id() != self.version {
            return Err(invalid("Catalog changed during cold verification"));
        }
        validate(&manifest).await?;
        let mut seen = std::collections::HashSet::new();
        for (path, (kind, identity)) in &self.ownership.relations {
            if identity.is_none() {
                return Err(invalid("Missing scoped relation identity"));
            }
            if *kind == crate::RelationKind::Table {
                let ds = self.load_registered_table(path).await?;
                if !seen.insert(ds.uri().to_string()) {
                    return Err(invalid("Aliased scoped table location"));
                }
                validate(&ds).await?;
            }
        }
        Ok(())
    }

    /// Prepare a read-only cleanup preview for a registered native table using
    /// this catalog's explicit storage configuration. This does not establish
    /// offline ownership or authorize deletion; scoped execution is disabled.
    pub async fn prepare_cleanup(&self, table: &[String]) -> Result<crate::CleanupTarget> {
        let dataset = self.load_registered_table(table).await?;
        let storage = self
            .catalog
            .storage
            .as_ref()
            .ok_or_else(|| invalid("Expected scoped catalog"))?;
        crate::maintenance::prepare_cleanup_dataset(
            &dataset,
            Some((self.catalog.root().to_owned(), storage.clone())),
        )
        .await
    }

    /// Read commit evidence for a fixed-slot append to a registered table.
    /// The recorded intent must point to this snapshot's location for `table`.
    /// Neither an unproven outcome nor a fence allows replay as committed.
    pub async fn committed_append(
        &self,
        table: &[String],
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if intent.kind != WriteKind::Dml || intent.mutation_id.is_empty() {
            return Ok(None);
        }
        let Some(dataset) = self.load_commit_target(table, intent).await? else {
            return Ok(None);
        };
        resolve_scoped_append(&dataset, intent).await
    }

    /// Read positive evidence for this exact scoped delete and predicate.
    pub async fn committed_delete(
        &self,
        table: &[String],
        predicate: &str,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if intent.kind != WriteKind::ScopedDelete || intent.mutation_id.is_empty() {
            return Ok(None);
        }
        let Some(dataset) = self.load_commit_target(table, intent).await? else {
            return Ok(None);
        };
        resolve_scoped_delete(&dataset, intent, predicate).await
    }

    /// Read positive evidence of an exact scoped inverted index creation.
    pub async fn committed_fts_index(
        &self,
        table: &[String],
        column: &str,
        name: &str,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if intent.kind != WriteKind::ScopedFtsIndex || intent.mutation_id.is_empty() {
            return Ok(None);
        }
        let Some(dataset) = self.load_commit_target(table, intent).await? else {
            return Ok(None);
        };
        resolve_scoped_fts_index(&dataset, intent, column, name).await
    }

    /// Read proof of exactly this index optimization (or a covered-index receipt).
    pub async fn committed_fts_optimization(
        &self,
        table: &[String],
        name: &str,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if intent.kind != WriteKind::ScopedFtsOptimize || intent.mutation_id.is_empty() {
            return Ok(None);
        }
        let Some(dataset) = self.load_commit_target(table, intent).await? else {
            return Ok(None);
        };
        resolve_scoped_fts_optimization(&dataset, intent, name).await
    }

    /// Read positive evidence of this exact removal, not just index absence.
    pub async fn committed_fts_drop(
        &self,
        table: &[String],
        name: &str,
        intent: &WriteIntent,
    ) -> Result<Option<u64>> {
        if intent.kind != WriteKind::ScopedFtsDrop || intent.mutation_id.is_empty() {
            return Ok(None);
        }
        let Some(dataset) = self.load_commit_target(table, intent).await? else {
            return Ok(None);
        };
        resolve_scoped_fts_drop(&dataset, intent, name).await
    }

    /// Settle a table write whose writer is gone, without replaying it. Its
    /// commit could only ever publish `read_version + 1` (fixed slot, no
    /// retries). Claim that slot with an empty tagged Append, then read it
    /// back: our fence or another transaction there means `Fenced`. The
    /// write's own commit, a replaced table, a catalog change or unreadable
    /// history stays `Unresolved`; check commit evidence again after that.
    pub async fn fence_table_write(
        &self,
        table: &[String],
        intent: &WriteIntent,
    ) -> Result<WriteResolution> {
        if matches!(
            intent.kind,
            WriteKind::Catalog | WriteKind::ScopedAbsentDrop
        ) || uuid::Uuid::parse_str(&intent.mutation_id).is_err()
        {
            return Ok(WriteResolution::Unresolved);
        }
        let Some(location) = self.commit_location(table, intent)? else {
            return Ok(WriteResolution::Unresolved);
        };
        let latest = self.load_registered_table(table).await?;
        if crate::recovery::creation_transaction(&latest).await? != intent.creation_transaction {
            return Ok(WriteResolution::Unresolved);
        }
        if latest.version_id() == intent.read_version {
            let storage = self
                .catalog
                .storage
                .as_ref()
                .ok_or_else(|| invalid("Expected scoped catalog"))?;
            let builder = storage.configure(DatasetBuilder::from_uri(&location));
            // Losing the race is fine; the slot read below is the outcome.
            let _ = crate::recovery::claim_slot(builder, &location, intent).await;
        }
        let latest = self.load_registered_table(table).await?;
        crate::recovery::closed_slot(&latest, intent).await
    }

    fn commit_location(&self, table: &[String], intent: &WriteIntent) -> Result<Option<String>> {
        let Some(relative) = self.locations.get(table) else {
            return Ok(None);
        };
        let location = self.catalog.resolve_relative_location(relative)?;
        // Local table snapshots can use either path spelling. This compares
        // strings only; do not try opening or resolving the journal's URI.
        Ok((strip_file_scheme(&location) == strip_file_scheme(&intent.uri)).then_some(location))
    }

    async fn load_commit_target(
        &self,
        table: &[String],
        intent: &WriteIntent,
    ) -> Result<Option<lance_sdk::Dataset>> {
        if self.commit_location(table, intent)?.is_none() {
            return Ok(None);
        }
        Ok(Some(self.load_registered_table(table).await?))
    }

    /// Register only admitted names; lazy opens use this snapshot's locations,
    /// never a fresh path lookup that could point at a replacement table.
    pub async fn register(
        &self,
        ctx: &SessionContext,
        namespaces: impl IntoIterator<Item = ObjectPath>,
        tables: &BTreeSet<ObjectPath>,
    ) -> Result<()> {
        self.catalog
            .register_tables(ctx, namespaces, Some(tables), Some(self.locations.clone()))
            .await
    }
}

fn strip_file_scheme(uri: &str) -> &str {
    uri.strip_prefix("file://")
        .filter(|path| path.starts_with('/'))
        .unwrap_or(uri)
}
