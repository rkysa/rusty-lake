//! Admission of catalog mutations against the pinned manifest. Absence or
//! existence in the manifest is never recovery evidence; only the validated
//! rows and keep set produced here are published.
use crate::{external, invalid, recovery::ScopedCatalogOperation, WriteIntent, WriteKind};
use datafusion::{
    arrow::{
        array::{Array, StringArray},
        record_batch::RecordBatch,
    },
    common::Result,
};
use lance_sdk::dataset::builder::DatasetBuilder;
use std::collections::BTreeMap;

use super::{
    ownership::{self, RelationKind, ViewRows},
    views::{self, ViewDefinition},
    NamespaceIdentity, NamespaceOwner,
};

/// The validated rows that a catalog change publishes.
pub(super) struct ChangedRows {
    pub batch: RecordBatch,
    /// New `object_id`, `object_type`, `location` and `metadata` values.
    pub additions: Vec<[Option<String>; 4]>,
    /// Rows of `batch` to retain.
    pub keep: Vec<u32>,
    /// The first addition is a table whose data must be written first.
    pub stage: bool,
    /// New metadata for retained rows.
    pub updates: BTreeMap<usize, Option<String>>,
    /// New value of the root's view property, which has no row.
    pub root_update: Option<Option<String>>,
}

#[derive(Debug, Clone)]
pub enum CatalogChange {
    CreateNamespace {
        path: Vec<String>,
        if_not_exists: bool,
        database: bool,
    },
    /// Create with identity already bound by the controller.
    CreateOwnedNamespace {
        path: Vec<String>,
        if_not_exists: bool,
        identity: NamespaceIdentity,
    },
    /// Explicit adoption of a legacy namespace, or transfer of an owned one.
    SetNamespaceOwner {
        path: Vec<String>,
        expected: Option<NamespaceIdentity>,
        identity: NamespaceIdentity,
    },
    DropNamespace {
        path: Vec<String>,
        if_exists: bool,
        database: bool,
    },
    CreateTable {
        path: Vec<String>,
        if_not_exists: bool,
    },
    CreateOwnedTable {
        path: Vec<String>,
        if_not_exists: bool,
        identity: NamespaceIdentity,
    },
    SetRelationOwner {
        path: Vec<String>,
        kind: RelationKind,
        expected: Option<NamespaceIdentity>,
        identity: NamespaceIdentity,
    },
    DropTable {
        path: Vec<String>,
        if_exists: bool,
    },
    /// Publish a definition already validated by the SQL planner. Low-level
    /// callers must supply the complete resolved base-table dependency set;
    /// the catalog verifies existence but does not interpret SQL.
    CreateView {
        path: Vec<String>,
        definition: ViewDefinition,
    },
    DropView {
        path: Vec<String>,
        if_exists: bool,
    },
}

impl CatalogChange {
    pub(super) fn scoped_view_path(&self) -> Option<&[String]> {
        match self {
            Self::CreateView { path, definition }
                if path.len() > 1
                    && definition.root_resolution
                    && definition.identity.is_some() =>
            {
                Some(path)
            }
            _ => None,
        }
    }

    pub(super) fn scoped_owned_change(
        &self,
        expected: NamespaceIdentity,
    ) -> Option<(ScopedCatalogOperation, &[String])> {
        let transfer = match self {
            Self::SetRelationOwner {
                path,
                kind,
                expected: Some(old),
                identity,
            } if path.len() > 1 => Some((path, (*kind).into(), old, identity)),
            Self::SetNamespaceOwner {
                path,
                expected: Some(old),
                identity,
            } if !path.is_empty() => Some((path, crate::OwnedObjectKind::Namespace, old, identity)),
            _ => None,
        };
        if let Some((path, kind, old, identity)) = transfer {
            if let NamespaceOwner::User(recipient) = identity.owner {
                if *old == expected
                    && identity.id == expected.id
                    && !recipient.is_nil()
                    && identity.owner != expected.owner
                {
                    return Some((
                        ScopedCatalogOperation::OwnerTransfer {
                            kind,
                            original: expected,
                            recipient,
                        },
                        path,
                    ));
                }
            }
            return None;
        }
        match self {
            Self::DropView {
                path,
                if_exists: false,
            } if path.len() > 1 => Some((ScopedCatalogOperation::ViewDrop(expected), path)),
            Self::DropTable {
                path,
                if_exists: false,
            } if path.len() > 1 => Some((ScopedCatalogOperation::TableDrop(expected), path)),
            Self::DropNamespace {
                path,
                if_exists: false,
                database: false,
            } if !path.is_empty() => Some((ScopedCatalogOperation::NamespaceDrop(expected), path)),
            _ => None,
        }
    }
}

/// Validate against the pinned manifest before admitting effects. Returns the
/// rows to retain and new entries; absence/existence is never recovery evidence.
pub(super) async fn change_rows(
    intent: &WriteIntent,
    change: &CatalogChange,
    storage: Option<&super::options::ScopedStorage>,
    expected_owner: Option<NamespaceIdentity>,
) -> Result<ChangedRows> {
    check_scope(change, storage.is_some(), expected_owner)?;
    if intent.kind != WriteKind::Catalog {
        return Err(invalid("Expected catalog write intent"));
    }
    let manifest = Manifest::load(intent, storage).await?;
    match change {
        CatalogChange::CreateNamespace {
            path,
            if_not_exists,
            database,
        } => manifest.create_namespace(path, *if_not_exists, *database, None),
        CatalogChange::CreateOwnedNamespace {
            path,
            if_not_exists,
            identity,
        } => manifest.create_namespace(path, *if_not_exists, false, Some(*identity)),
        CatalogChange::SetNamespaceOwner {
            path,
            expected,
            identity,
        } => manifest.set_namespace_owner(path, *expected, *identity),
        CatalogChange::DropNamespace {
            path,
            if_exists,
            database,
        } => manifest.drop_namespace(path, *if_exists, *database, expected_owner),
        CatalogChange::CreateTable {
            path,
            if_not_exists,
        } => manifest.create_table(path, *if_not_exists, None),
        CatalogChange::CreateOwnedTable {
            path,
            if_not_exists,
            identity,
        } => manifest.create_table(path, *if_not_exists, Some(*identity)),
        CatalogChange::SetRelationOwner {
            path,
            kind,
            expected,
            identity,
        } => manifest.set_relation_owner(path, *kind, *expected, *identity),
        CatalogChange::DropTable { path, if_exists } => {
            manifest.drop_table(path, *if_exists, expected_owner)
        }
        CatalogChange::CreateView { path, definition } => manifest.create_view(path, definition),
        CatalogChange::DropView { path, if_exists } => {
            manifest.drop_view(path, *if_exists, expected_owner)
        }
    }
}

/// An expected owner is only for scoped changes to owned objects, and those
/// changes always need one.
fn check_scope(
    change: &CatalogChange,
    scoped: bool,
    expected_owner: Option<NamespaceIdentity>,
) -> Result<()> {
    let supported = match expected_owner {
        Some(expected) => scoped && change.scoped_owned_change(expected).is_some(),
        None => {
            !scoped
                || !matches!(
                    change,
                    CatalogChange::DropView { .. }
                        | CatalogChange::DropTable { .. }
                        | CatalogChange::DropNamespace { .. }
                        | CatalogChange::SetRelationOwner { .. }
                        | CatalogChange::SetNamespaceOwner { .. }
                )
        }
    };
    if !supported {
        return Err(invalid(
            "Expected a supported scoped change to an owned object",
        ));
    }
    Ok(())
}

/// The pinned catalog manifest that a change is validated against.
struct Manifest {
    batch: RecordBatch,
    ids: StringArray,
    kinds: StringArray,
    metadata: StringArray,
    /// Views by namespace, with the namespace's row; the root has none.
    views: ViewRows,
}

impl Manifest {
    async fn load(
        intent: &WriteIntent,
        storage: Option<&super::options::ScopedStorage>,
    ) -> Result<Self> {
        let builder = DatasetBuilder::from_uri(&intent.uri).with_version(intent.read_version);
        let builder = match storage {
            Some(storage) => storage.configure(builder),
            None => builder.with_storage_options(crate::storage_options()),
        };
        let ds = builder.load().await.map_err(external)?;
        if storage.is_some()
            && (!ds.manifest().base_paths.is_empty()
                || crate::recovery::creation_transaction(&ds).await? != intent.creation_transaction)
        {
            return Err(invalid("Scoped catalog manifest changed"));
        }
        check_feature_flags(&ds)?;
        let batch = ownership::read_batch(&ds).await?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .cloned()
                .ok_or_else(|| invalid(format!("Unsupported catalog {name}")))
        };
        let (ids, kinds, metadata) = (
            column("object_id")?,
            column("object_type")?,
            column("metadata")?,
        );
        let views = ownership::read_view_rows(&ds, &batch)?;
        Ok(Self {
            batch,
            ids,
            kinds,
            metadata,
            views,
        })
    }

    fn create_namespace(
        self,
        path: &[String],
        if_not_exists: bool,
        database: bool,
        identity: Option<NamespaceIdentity>,
    ) -> Result<ChangedRows> {
        self.require_unused(identity)?;
        validate_namespace(path, database)?;
        let mut additions = Vec::new();
        if self.is_missing(path, "namespace", if_not_exists)? {
            let metadata = identity
                .map(|identity| ownership::write(None, identity))
                .transpose()?;
            additions.push(new_row(path.join("$"), "namespace", metadata));
        }
        // Database and its public schema are one atomic catalog transaction.
        if database {
            let public = format!("{}$public", path.join("$"));
            if self.find(&public).is_none() {
                additions.push(new_row(public, "namespace", None));
            }
        }
        Ok(ChangedRows {
            additions,
            ..self.unchanged()
        })
    }

    fn create_table(
        self,
        path: &[String],
        if_not_exists: bool,
        identity: Option<NamespaceIdentity>,
    ) -> Result<ChangedRows> {
        self.require_unused(identity)?;
        super::validate_path(path)?;
        if !self.is_missing(path, "table", if_not_exists)? {
            return Ok(self.unchanged());
        }
        let metadata = identity
            .map(|identity| ownership::write_table(None, identity))
            .transpose()?;
        Ok(ChangedRows {
            additions: vec![new_row(path.join("$"), "table", metadata)],
            stage: true,
            ..self.unchanged()
        })
    }

    fn create_view(self, path: &[String], definition: &ViewDefinition) -> Result<ChangedRows> {
        self.require_unused(definition.identity)?;
        super::validate_path(path)?;
        self.require_no_object(path)?;
        let (name, parent) = path.split_last().unwrap();
        let Some((_, views)) = self.views.get(parent) else {
            return Err(invalid("View namespace does not exist"));
        };
        if views.contains_key(name) {
            return Err(invalid("View already exists"));
        }
        if definition.query.is_empty() || definition.query.len() > 65536 {
            return Err(invalid("Invalid view query size"));
        }
        for dependency in &definition.dependencies {
            super::validate_path(dependency)?;
            if self.find_kind(&dependency.join("$"), "table").is_none() {
                return Err(invalid("View dependency must be an existing base table"));
            }
        }
        self.edit_views(parent, |views| {
            views.insert(name.clone(), definition.clone());
        })
    }

    fn drop_namespace(
        self,
        path: &[String],
        if_exists: bool,
        database: bool,
        expected_owner: Option<NamespaceIdentity>,
    ) -> Result<ChangedRows> {
        validate_namespace(path, database)?;
        let existing = self.object(path, "namespace")?;
        self.require_owner(existing, expected_owner, ownership::read_namespace)?;
        if self
            .views
            .iter()
            .any(|(namespace, (_, views))| namespace.starts_with(path) && !views.is_empty())
        {
            return Err(invalid("Namespace contains views; drop the views first"));
        }
        if existing.is_none() && !if_exists {
            return Err(invalid("Catalog object does not exist"));
        }
        let mut removed = Vec::from_iter(existing);
        let prefix = format!("{}$", path.join("$"));
        let public = format!("{prefix}public");
        for row in (0..self.ids.len()).filter(|&row| self.ids.value(row).starts_with(&prefix)) {
            if !database || self.ids.value(row) != public || self.kinds.value(row) != "namespace" {
                return Err(invalid("Namespace is not empty"));
            }
            removed.push(row);
        }
        Ok(self.without(&removed))
    }

    fn drop_table(
        self,
        path: &[String],
        if_exists: bool,
        expected_owner: Option<NamespaceIdentity>,
    ) -> Result<ChangedRows> {
        super::validate_path(path)?;
        let existing = self.object(path, "table")?;
        self.require_owner(existing, expected_owner, ownership::read_table)?;
        let Some(row) = existing else {
            if !if_exists {
                return Err(invalid("Catalog object does not exist"));
            }
            return Ok(self.unchanged());
        };
        if self
            .views
            .values()
            .flat_map(|(_, views)| views.values())
            .any(|view| view.dependencies.contains(path))
        {
            return Err(invalid(
                "Table is referenced by a view; drop the view first",
            ));
        }
        Ok(self.without(&[row]))
    }

    fn drop_view(
        self,
        path: &[String],
        if_exists: bool,
        expected_owner: Option<NamespaceIdentity>,
    ) -> Result<ChangedRows> {
        super::validate_path(path)?;
        self.require_no_object(path)?;
        let (name, parent) = path.split_last().unwrap();
        let Some((_, views)) = self.views.get(parent) else {
            if !if_exists {
                return Err(invalid("View namespace does not exist"));
            }
            return Ok(self.unchanged());
        };
        let view = views.get(name);
        if expected_owner.is_some() && view.and_then(|view| view.identity) != expected_owner {
            return Err(invalid("Owned view identity changed"));
        }
        if view.is_none() && !if_exists {
            return Err(invalid("View does not exist"));
        }
        self.edit_views(parent, |views| {
            views.remove(name);
        })
    }

    fn set_namespace_owner(
        self,
        path: &[String],
        expected: Option<NamespaceIdentity>,
        identity: NamespaceIdentity,
    ) -> Result<ChangedRows> {
        super::path::validate_namespace_path(path)?;
        let existing = ownership::identities(&self.batch, &self.views)?;
        if existing.namespaces.get(path) != Some(&expected)
            || expected.is_some_and(|previous| previous.id != identity.id)
            || identity_used(&existing, identity.id, Some(path))
        {
            return Err(invalid("Namespace missing or identity changed"));
        }
        let row = self
            .find_kind(&path.join("$"), "namespace")
            .ok_or_else(|| invalid("Namespace does not exist"))?;
        self.check_size()?;
        let value = ownership::write(views::text(&self.metadata, row), identity)?;
        Ok(self.with_metadata(row, Some(value)))
    }

    fn set_relation_owner(
        self,
        path: &[String],
        kind: RelationKind,
        expected: Option<NamespaceIdentity>,
        identity: NamespaceIdentity,
    ) -> Result<ChangedRows> {
        super::validate_path(path)?;
        if expected.is_some_and(|old| old.id != identity.id) || self.check_size().is_err() {
            return Err(invalid("Relation identity changed"));
        }
        let existing = ownership::identities(&self.batch, &self.views)?;
        if existing.relations.get(path) != Some(&(kind, expected))
            || identity_used(&existing, identity.id, Some(path))
        {
            return Err(invalid("Relation does not exist or identity changed"));
        }
        match kind {
            RelationKind::Table => {
                let row = self
                    .find_kind(&path.join("$"), "table")
                    .ok_or_else(|| invalid("Table does not exist"))?;
                let value = ownership::write_table(views::text(&self.metadata, row), identity)?;
                Ok(self.with_metadata(row, Some(value)))
            }
            RelationKind::View => {
                let (name, parent) = path.split_last().unwrap();
                self.edit_views(parent, |views| {
                    views
                        .get_mut(name)
                        .expect("validated view definition")
                        .identity = Some(identity);
                })
            }
        }
    }

    fn check_size(&self) -> Result<()> {
        if self.ids.len() > u32::MAX as usize {
            return Err(invalid("Catalog too large"));
        }
        Ok(())
    }

    fn find(&self, id: &str) -> Option<usize> {
        (0..self.ids.len()).find(|&row| self.ids.value(row) == id)
    }

    fn find_kind(&self, id: &str, kind: &str) -> Option<usize> {
        (0..self.ids.len()).find(|&row| self.ids.value(row) == id && self.kinds.value(row) == kind)
    }

    /// The row of a namespace or table, if its name is not held by something else.
    fn object(&self, path: &[String], kind: &str) -> Result<Option<usize>> {
        self.check_size()?;
        let (name, parent) = path.split_last().unwrap();
        if self
            .views
            .get(parent)
            .is_some_and(|(_, views)| views.contains_key(name))
        {
            return Err(invalid("Catalog name held by a view"));
        }
        let existing = self.find(&path.join("$"));
        if existing.is_some_and(|row| self.kinds.value(row) != kind) {
            return Err(invalid("Catalog name held by another object type"));
        }
        Ok(existing)
    }

    fn require_no_object(&self, path: &[String]) -> Result<()> {
        self.check_size()?;
        if self.find(&path.join("$")).is_some() {
            return Err(invalid("Catalog name held by a table"));
        }
        Ok(())
    }

    fn require_unused(&self, identity: Option<NamespaceIdentity>) -> Result<()> {
        let Some(identity) = identity else {
            return Ok(());
        };
        let existing = ownership::identities(&self.batch, &self.views)?;
        if identity_used(&existing, identity.id, None) {
            return Err(invalid("Duplicate protected resource identity"));
        }
        Ok(())
    }

    fn require_owner(
        &self,
        existing: Option<usize>,
        expected: Option<NamespaceIdentity>,
        read: fn(Option<&str>) -> Result<Option<NamespaceIdentity>>,
    ) -> Result<()> {
        if expected.is_none() {
            return Ok(());
        }
        let row = existing.ok_or_else(|| invalid("Owned object identity changed"))?;
        if read(views::text(&self.metadata, row))? != expected {
            return Err(invalid("Owned object identity changed"));
        }
        Ok(())
    }

    /// Whether a namespace or table must be created, after checking its parent.
    fn is_missing(&self, path: &[String], kind: &str, if_not_exists: bool) -> Result<bool> {
        if self.object(path, kind)?.is_some() {
            if !if_not_exists {
                return Err(invalid("Catalog object already exists"));
            }
            return Ok(false);
        }
        let parent = &path[..path.len() - 1];
        if !parent.is_empty() && self.find_kind(&parent.join("$"), "namespace").is_none() {
            return Err(invalid("Parent namespace does not exist"));
        }
        Ok(true)
    }

    fn unchanged(self) -> ChangedRows {
        self.without(&[])
    }

    fn without(self, removed: &[usize]) -> ChangedRows {
        let keep = (0..self.ids.len())
            .filter(|row| !removed.contains(row))
            .map(|row| row as u32)
            .collect();
        ChangedRows {
            batch: self.batch,
            additions: Vec::new(),
            keep,
            stage: false,
            updates: BTreeMap::new(),
            root_update: None,
        }
    }

    fn with_metadata(self, row: usize, value: Option<String>) -> ChangedRows {
        ChangedRows {
            updates: BTreeMap::from([(row, value)]),
            ..self.unchanged()
        }
    }

    fn edit_views(
        mut self,
        namespace: &[String],
        edit: impl FnOnce(&mut views::Views),
    ) -> Result<ChangedRows> {
        let (row, views) = self
            .views
            .get_mut(namespace)
            .expect("validated view namespace");
        edit(views);
        if let Some(row) = *row {
            let value = views::encode(views::text(&self.metadata, row), views)?;
            return Ok(self.with_metadata(row, value));
        }
        let value = views::encode_views(views)?;
        Ok(ChangedRows {
            root_update: Some(value),
            ..self.unchanged()
        })
    }
}

/// Match the pinned Directory Catalog's forward-compatibility contract:
/// no catalog feature bits are understood by this build. Never silently
/// overwrite a newer manifest, even if its Arrow columns look familiar.
fn check_feature_flags(ds: &lance_sdk::Dataset) -> Result<()> {
    for key in [
        "lance.namespace.manifest.reader_feature_flags",
        "lance.namespace.manifest.writer_feature_flags",
    ] {
        if let Some(raw) = ds.metadata().get(key) {
            if raw.parse::<u64>().map_err(external)? != 0 {
                return Err(invalid(
                    "Unsupported catalog feature flags; upgrade before writing",
                ));
            }
        }
    }
    Ok(())
}

fn validate_namespace(path: &[String], database: bool) -> Result<()> {
    super::path::validate_namespace_path(path)?;
    if database && path.len() != 1 {
        return Err(invalid("Invalid catalog path"));
    }
    Ok(())
}

fn new_row(id: String, kind: &str, metadata: Option<String>) -> [Option<String>; 4] {
    [Some(id), Some(kind.into()), None, metadata]
}

fn identity_used(
    existing: &ownership::CatalogOwnership,
    id: uuid::Uuid,
    except: Option<&[String]>,
) -> bool {
    existing
        .namespaces
        .iter()
        .chain(
            existing
                .relations
                .iter()
                .map(|(path, (_, identity))| (path, identity)),
        )
        .any(|(path, identity)| {
            Some(path.as_slice()) != except && identity.is_some_and(|v| v.id == id)
        })
}

#[cfg(test)]
#[path = "change_tests.rs"]
mod tests;
