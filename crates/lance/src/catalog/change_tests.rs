use super::*;
use crate::{prepare_catalog_write, publish_catalog_change, LanceCatalog, WriteOptions};
use datafusion::arrow::{
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatchIterator,
};
use std::sync::Arc;
use uuid::Uuid;

fn path(id: &str) -> Vec<String> {
    id.split('.').map(str::to_owned).collect()
}

fn owned(id: u128, user: u128) -> NamespaceIdentity {
    NamespaceIdentity {
        id: Uuid::from_u128(id),
        owner: NamespaceOwner::User(Uuid::from_u128(user)),
    }
}

fn definition(dependencies: &[&str], identity: Option<NamespaceIdentity>) -> ViewDefinition {
    ViewDefinition {
        query: "SELECT 1".into(),
        dependencies: dependencies.iter().map(|d| path(d)).collect(),
        root_resolution: true,
        identity,
    }
}

fn create_namespace(id: &str, if_not_exists: bool, database: bool) -> CatalogChange {
    CatalogChange::CreateNamespace {
        path: path(id),
        if_not_exists,
        database,
    }
}

fn create_owned_namespace(id: &str, identity: NamespaceIdentity) -> CatalogChange {
    CatalogChange::CreateOwnedNamespace {
        path: path(id),
        if_not_exists: false,
        identity,
    }
}

fn create_table(id: &str, if_not_exists: bool) -> CatalogChange {
    CatalogChange::CreateTable {
        path: path(id),
        if_not_exists,
    }
}

fn create_owned_table(id: &str, identity: NamespaceIdentity) -> CatalogChange {
    CatalogChange::CreateOwnedTable {
        path: path(id),
        if_not_exists: false,
        identity,
    }
}

fn create_view(id: &str, definition: ViewDefinition) -> CatalogChange {
    CatalogChange::CreateView {
        path: path(id),
        definition,
    }
}

fn drop_namespace(id: &str, if_exists: bool, database: bool) -> CatalogChange {
    CatalogChange::DropNamespace {
        path: path(id),
        if_exists,
        database,
    }
}

fn drop_table(id: &str, if_exists: bool) -> CatalogChange {
    CatalogChange::DropTable {
        path: path(id),
        if_exists,
    }
}

fn drop_view(id: &str, if_exists: bool) -> CatalogChange {
    CatalogChange::DropView {
        path: path(id),
        if_exists,
    }
}

fn set_namespace_owner(
    id: &str,
    expected: Option<NamespaceIdentity>,
    identity: NamespaceIdentity,
) -> CatalogChange {
    CatalogChange::SetNamespaceOwner {
        path: path(id),
        expected,
        identity,
    }
}

fn set_relation_owner(
    id: &str,
    kind: RelationKind,
    expected: Option<NamespaceIdentity>,
    identity: NamespaceIdentity,
) -> CatalogChange {
    CatalogChange::SetRelationOwner {
        path: path(id),
        kind,
        expected,
        identity,
    }
}

/// `db` is a database. `ns` is owned and holds a namespace, a table and a
/// view; `legacy` has no owner and holds a view. The root holds two tables,
/// one of them used by a view.
async fn fixture() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("catalog").to_str().unwrap().to_owned();
    LanceCatalog::open(&root).await.unwrap();
    for change in [
        create_namespace("db", false, true),
        create_owned_namespace("ns", owned(1, 9)),
        create_owned_namespace("ns.empty", owned(2, 9)),
        create_namespace("legacy", false, false),
        create_table("plain", false),
        create_owned_table("mine", owned(3, 9)),
        create_owned_table("ns.t", owned(4, 9)),
        create_view("v", definition(&["plain"], Some(owned(5, 9)))),
        create_view("ns.v", definition(&[], Some(owned(6, 9)))),
        create_view("legacy.v", definition(&[], None)),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let reader = Box::new(RecordBatchIterator::new(std::iter::empty(), schema)) as _;
        let table = matches!(
            change,
            CatalogChange::CreateTable { .. } | CatalogChange::CreateOwnedTable { .. }
        );
        let intent = prepare_catalog_write(&root).await.unwrap();
        publish_catalog_change(
            &intent,
            &change,
            table.then_some(reader),
            WriteOptions::default(),
        )
        .await
        .unwrap();
    }
    (dir, root)
}

fn describe_views(views: &views::Views) -> String {
    let mut text = String::new();
    for (name, view) in views {
        let dependencies: Vec<_> = view.dependencies.iter().map(|d| d.join(".")).collect();
        text += &format!(
            " view {name}{} on [{}]",
            describe_owner(view.identity),
            dependencies.join(", ")
        );
    }
    text
}

fn describe_owner(identity: Option<NamespaceIdentity>) -> String {
    match identity {
        Some(NamespaceIdentity {
            id,
            owner: NamespaceOwner::User(user),
        }) => format!(" {}/{}", id.as_u128(), user.as_u128()),
        Some(_) => panic!("unexpected role"),
        None => String::new(),
    }
}

fn describe_metadata(kind: &str, raw: Option<&str>) -> String {
    let Some(raw) = raw else {
        return " without metadata".into();
    };
    let owner = match kind {
        "table" => ownership::read_table(Some(raw)),
        _ => ownership::read_namespace(Some(raw)),
    };
    describe_owner(owner.unwrap()) + &describe_views(&views::decode(Some(raw)).unwrap())
}

/// One line with everything the change would publish, or its error. Owners are
/// written as `identity/user`.
fn summary(result: Result<ChangedRows>) -> String {
    let rows = match result {
        Ok(rows) => rows,
        Err(error) => {
            let message = error.strip_backtrace();
            return message.replace("Error during planning", "error");
        }
    };
    assert!(
        rows.keep.is_sorted_by(|a, b| a < b),
        "retained rows must stay in order, once each"
    );
    let ids = ownership::strings(&rows.batch, "object_id").unwrap();
    let kinds = ownership::strings(&rows.batch, "object_type").unwrap();
    let mut parts = vec![];
    for row in (0..ids.len()).filter(|&row| !rows.keep.contains(&(row as u32))) {
        parts.push(format!("remove {}", ids.value(row)));
    }
    for [id, kind, location, metadata] in rows.additions {
        assert_eq!(location, None);
        let (id, kind) = (id.unwrap(), kind.unwrap());
        let metadata = describe_metadata(&kind, metadata.as_deref());
        parts.push(format!("add {kind} {id}{metadata}"));
    }
    if rows.stage {
        parts.push("write table data".into());
    }
    for (row, value) in rows.updates {
        let metadata = describe_metadata(kinds.value(row), value.as_deref());
        parts.push(format!("set {}{metadata}", ids.value(row)));
    }
    if let Some(value) = rows.root_update {
        let views = views::decode_views(value.as_deref()).unwrap();
        parts.push(format!("set root{}", describe_views(&views)));
    }
    if parts.is_empty() {
        parts.push("no change".into());
    }
    parts.join("; ")
}

fn long_query(length: usize) -> ViewDefinition {
    ViewDefinition {
        query: "x".repeat(length),
        ..definition(&[], None)
    }
}

async fn check(cases: impl IntoIterator<Item = (CatalogChange, &'static str)>) {
    let (_dir, root) = fixture().await;
    let intent = prepare_catalog_write(&root).await.unwrap();
    for (change, expected) in cases {
        let result = change_rows(&intent, &change, None, None).await;
        assert_eq!(summary(result), expected, "{change:?}");
    }
}

#[tokio::test]
async fn namespaces_keep_their_rows_and_messages() {
    check([
        (
            create_namespace("new", false, false),
            "add namespace new without metadata",
        ),
        (
            create_namespace("new", false, true),
            "add namespace new without metadata; add namespace new$public without metadata",
        ),
        (
            create_namespace("db.new", false, false),
            "add namespace db$new without metadata",
        ),
        (
            create_owned_namespace("ns.new", owned(7, 9)),
            "add namespace ns$new 7/9",
        ),
        (create_namespace("ns", true, false), "no change"),
        (
            create_namespace("ns", true, true),
            "add namespace ns$public without metadata",
        ),
        (create_namespace("db", true, true), "no change"),
        (
            create_namespace("ns", false, false),
            "error: Catalog object already exists",
        ),
        (
            create_namespace("missing.new", false, false),
            "error: Parent namespace does not exist",
        ),
        (
            create_namespace("a.b", false, true),
            "error: Invalid catalog path",
        ),
        (
            create_namespace("plain", true, false),
            "error: Catalog name held by another object type",
        ),
        (
            create_namespace("v", true, false),
            "error: Catalog name held by a view",
        ),
        (
            create_namespace("", false, false),
            "error: Names must contain only letters, digits, and underscores",
        ),
        (
            create_owned_namespace("new", owned(5, 9)),
            "error: Duplicate protected resource identity",
        ),
        (
            create_owned_namespace("ns", owned(1, 9)),
            "error: Duplicate protected resource identity",
        ),
        (drop_namespace("ns.empty", false, false), "remove ns$empty"),
        (
            drop_namespace("db", false, true),
            "remove db; remove db$public",
        ),
        (drop_namespace("missing", true, false), "no change"),
        (
            drop_namespace("missing", false, false),
            "error: Catalog object does not exist",
        ),
        (
            drop_namespace("db", false, false),
            "error: Namespace is not empty",
        ),
        (
            drop_namespace("ns", false, false),
            "error: Namespace contains views; drop the views first",
        ),
        (
            drop_namespace("legacy", false, false),
            "error: Namespace contains views; drop the views first",
        ),
        (
            drop_namespace("plain", true, false),
            "error: Catalog name held by another object type",
        ),
        (
            drop_namespace("v", true, false),
            "error: Catalog name held by a view",
        ),
        (
            drop_namespace("a.b", true, true),
            "error: Invalid catalog path",
        ),
    ])
    .await;
}

#[tokio::test]
async fn tables_keep_their_rows_and_messages() {
    check([
        (
            create_table("new", false),
            "add table new without metadata; write table data",
        ),
        (
            create_table("ns.new", false),
            "add table ns$new without metadata; write table data",
        ),
        (
            create_owned_table("ns.new", owned(7, 9)),
            "add table ns$new 7/9; write table data",
        ),
        (create_table("plain", true), "no change"),
        (
            create_table("plain", false),
            "error: Catalog object already exists",
        ),
        (
            create_table("missing.new", false),
            "error: Parent namespace does not exist",
        ),
        (
            create_table("plain.new", false),
            "error: Parent namespace does not exist",
        ),
        (
            create_table("ns", true),
            "error: Catalog name held by another object type",
        ),
        (
            create_table("ns.v", true),
            "error: Catalog name held by a view",
        ),
        (
            create_table("", false),
            "error: Names must contain only letters, digits, and underscores",
        ),
        (
            create_owned_table("new", owned(1, 9)),
            "error: Duplicate protected resource identity",
        ),
        (drop_table("mine", false), "remove mine"),
        (drop_table("ns.t", false), "remove ns$t"),
        (drop_table("missing", true), "no change"),
        (
            drop_table("missing", false),
            "error: Catalog object does not exist",
        ),
        (
            drop_table("plain", false),
            "error: Table is referenced by a view; drop the view first",
        ),
        (
            drop_table("ns", true),
            "error: Catalog name held by another object type",
        ),
        (drop_table("v", true), "error: Catalog name held by a view"),
    ])
    .await;
}

#[tokio::test]
async fn views_keep_their_rows_and_messages() {
    check([
        (
            create_view("new", definition(&["plain", "ns.t"], Some(owned(7, 9)))),
            "set root view new 7/9 on [ns.t, plain] view v 5/9 on [plain]",
        ),
        (
            create_view("ns.new", definition(&["mine"], None)),
            "set ns 1/9 view new on [mine] view v 6/9 on []",
        ),
        (
            create_view("db.new", definition(&[], None)),
            "set db view new on []",
        ),
        (
            create_view("v", definition(&[], None)),
            "error: View already exists",
        ),
        (
            create_view("plain", definition(&[], None)),
            "error: Catalog name held by a table",
        ),
        (
            create_view("ns", definition(&[], None)),
            "error: Catalog name held by a table",
        ),
        (
            create_view("missing.new", definition(&[], None)),
            "error: View namespace does not exist",
        ),
        (
            create_view("new", definition(&["v"], None)),
            "error: View dependency must be an existing base table",
        ),
        (
            create_view("new", definition(&["ns"], None)),
            "error: View dependency must be an existing base table",
        ),
        (
            create_view("new", definition(&[""], None)),
            "error: Names must contain only letters, digits, and underscores",
        ),
        (
            create_view("new", definition(&[], Some(owned(4, 9)))),
            "error: Duplicate protected resource identity",
        ),
        (
            create_view("new", long_query(0)),
            "error: Invalid view query size",
        ),
        (
            create_view("new", long_query(65_537)),
            "error: Invalid view query size",
        ),
        (drop_view("v", false), "set root"),
        (drop_view("ns.v", false), "set ns 1/9"),
        (drop_view("legacy.v", false), "set legacy without metadata"),
        (drop_view("missing", true), "set root view v 5/9 on [plain]"),
        (drop_view("ns.missing", true), "set ns 1/9 view v 6/9 on []"),
        (drop_view("missing.v", true), "no change"),
        (drop_view("missing", false), "error: View does not exist"),
        (
            drop_view("missing.v", false),
            "error: View namespace does not exist",
        ),
        (
            drop_view("plain", true),
            "error: Catalog name held by a table",
        ),
    ])
    .await;
}

#[tokio::test]
async fn owners_keep_their_rows_and_messages() {
    check([
        (
            set_namespace_owner("ns", Some(owned(1, 9)), owned(1, 8)),
            "set ns 1/8 view v 6/9 on []",
        ),
        (
            set_namespace_owner("legacy", None, owned(7, 8)),
            "set legacy 7/8 view v on []",
        ),
        (
            set_namespace_owner("ns", None, owned(1, 8)),
            "error: Namespace missing or identity changed",
        ),
        (
            set_namespace_owner("ns", Some(owned(1, 9)), owned(7, 8)),
            "error: Namespace missing or identity changed",
        ),
        (
            set_namespace_owner("legacy", None, owned(4, 8)),
            "error: Namespace missing or identity changed",
        ),
        (
            set_namespace_owner("missing", None, owned(7, 8)),
            "error: Namespace missing or identity changed",
        ),
        (
            set_namespace_owner("", None, owned(7, 8)),
            "error: Names must contain only letters, digits, and underscores",
        ),
        (
            set_relation_owner("ns.t", RelationKind::Table, Some(owned(4, 9)), owned(4, 8)),
            "set ns$t 4/8",
        ),
        (
            set_relation_owner("plain", RelationKind::Table, None, owned(7, 8)),
            "set plain 7/8",
        ),
        (
            set_relation_owner("ns.v", RelationKind::View, Some(owned(6, 9)), owned(6, 8)),
            "set ns 1/9 view v 6/8 on []",
        ),
        (
            set_relation_owner("v", RelationKind::View, Some(owned(5, 9)), owned(5, 8)),
            "set root view v 5/8 on [plain]",
        ),
        (
            set_relation_owner("ns.t", RelationKind::Table, Some(owned(4, 9)), owned(7, 8)),
            "error: Relation identity changed",
        ),
        (
            set_relation_owner("ns.t", RelationKind::View, Some(owned(4, 9)), owned(4, 8)),
            "error: Relation does not exist or identity changed",
        ),
        (
            set_relation_owner("plain", RelationKind::Table, None, owned(1, 8)),
            "error: Relation does not exist or identity changed",
        ),
        (
            set_relation_owner("missing", RelationKind::Table, None, owned(7, 8)),
            "error: Relation does not exist or identity changed",
        ),
        (
            set_relation_owner("", RelationKind::Table, None, owned(7, 8)),
            "error: Names must contain only letters, digits, and underscores",
        ),
    ])
    .await;
}

#[tokio::test]
async fn scoped_changes_require_the_expected_owner() {
    let (_dir, root) = fixture().await;
    let storage =
        super::super::options::ScopedStorage::new(&root, "test", Default::default()).unwrap();
    let intent = prepare_catalog_write(&root).await.unwrap();
    for (change, owner, expected) in [
        (drop_table("ns.t", false), Some(owned(4, 9)), "remove ns$t"),
        (
            drop_table("ns.t", false),
            Some(owned(7, 9)),
            "error: Owned object identity changed",
        ),
        (
            drop_table("ns.missing", false),
            Some(owned(7, 9)),
            "error: Owned object identity changed",
        ),
        (drop_view("ns.v", false), Some(owned(6, 9)), "set ns 1/9"),
        (
            drop_view("ns.v", false),
            Some(owned(7, 9)),
            "error: Owned view identity changed",
        ),
        (
            drop_view("ns.missing", false),
            Some(owned(7, 9)),
            "error: Owned view identity changed",
        ),
        (
            drop_namespace("ns.empty", false, false),
            Some(owned(2, 9)),
            "remove ns$empty",
        ),
        (
            drop_namespace("ns.empty", false, false),
            Some(owned(7, 9)),
            "error: Owned object identity changed",
        ),
        (
            drop_namespace("ns", false, false),
            Some(owned(1, 9)),
            "error: Namespace contains views; drop the views first",
        ),
        (
            set_relation_owner("ns.t", RelationKind::Table, Some(owned(4, 9)), owned(4, 8)),
            Some(owned(4, 9)),
            "set ns$t 4/8",
        ),
        (
            create_owned_namespace("new", owned(7, 9)),
            None,
            "add namespace new 7/9",
        ),
        (
            drop_table("ns.t", false),
            None,
            "error: Expected a supported scoped change to an owned object",
        ),
        (
            drop_table("mine", false),
            Some(owned(3, 9)),
            "error: Expected a supported scoped change to an owned object",
        ),
        (
            drop_table("ns.t", true),
            Some(owned(4, 9)),
            "error: Expected a supported scoped change to an owned object",
        ),
        (
            create_table("new", false),
            Some(owned(7, 9)),
            "error: Expected a supported scoped change to an owned object",
        ),
        (
            set_namespace_owner("ns", Some(owned(1, 9)), owned(1, 8)),
            None,
            "error: Expected a supported scoped change to an owned object",
        ),
    ] {
        let result = change_rows(&intent, &change, Some(&storage), owner).await;
        assert_eq!(summary(result), expected, "{change:?}");
    }
    let replaced = WriteIntent {
        creation_transaction: "other".into(),
        ..intent.clone()
    };
    let change = create_owned_namespace("new", owned(7, 9));
    let result = change_rows(&replaced, &change, Some(&storage), None).await;
    assert_eq!(summary(result), "error: Scoped catalog manifest changed");
    let other = WriteIntent {
        kind: WriteKind::Dml,
        ..intent
    };
    let result = change_rows(&other, &change, None, None).await;
    assert_eq!(summary(result), "error: Expected catalog write intent");
}
