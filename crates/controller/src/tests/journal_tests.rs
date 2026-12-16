use crate::control::Journal;
use datafusion::{
    arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatchIterator,
    },
    datasource::source_as_provider,
    logical_expr::LogicalPlan,
    prelude::{SessionConfig, SessionContext},
};
use std::sync::Arc;

#[path = "scoped_fts_index.rs"]
mod scoped_fts_index;
#[path = "scoped_postgres.rs"]
mod scoped_postgres;

async fn fixture() -> (tempfile::TempDir, Arc<lance::LanceCatalog>) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        lance::LanceCatalog::open(dir.path().join("catalog").to_str().unwrap())
            .await
            .unwrap(),
    );
    catalog.create_database("erica", true).await.unwrap();
    for name in ["docs", "other"] {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        catalog
            .create_from_reader(
                name,
                RecordBatchIterator::new(std::iter::empty(), schema),
                Default::default(),
            )
            .await
            .unwrap();
    }
    (dir, catalog)
}
async fn session(catalog: &Arc<lance::LanceCatalog>) -> SessionContext {
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_default_catalog_and_schema("erica", "public"),
    );
    catalog.register(&ctx).await.unwrap();
    ctx
}
async fn prepared(
    catalog: &Arc<lance::LanceCatalog>,
    sql: &str,
) -> (LogicalPlan, lance::WriteIntent) {
    let ctx = session(catalog).await;
    let plan = crate::catalog::management::mutation_plan(&ctx, sql)
        .await
        .unwrap();
    let (plan, intent) = lance::prepare_write(plan).await.unwrap();
    (plan, intent.unwrap())
}
fn codec_roundtrip(plan: LogicalPlan) -> LogicalPlan {
    let LogicalPlan::Dml(mut dml) = plan else {
        panic!("DML")
    };
    let provider = source_as_provider(&dml.target).unwrap();
    let codec = lance::logical_codec();
    let mut bytes = vec![];
    codec
        .try_encode_table_provider(&dml.table_name, provider.clone(), &mut bytes)
        .unwrap();
    let decoded = codec
        .try_decode_table_provider(
            &bytes,
            &dml.table_name,
            provider.schema(),
            &datafusion::execution::TaskContext::default(),
        )
        .unwrap();
    dml.target = datafusion::datasource::provider_as_source(decoded);
    LogicalPlan::Dml(dml)
}

#[tokio::test]
async fn restart_reconciles_committed_insert_delete_without_resubmitting() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let root = dir.path().join("catalog").display().to_string();
    let key = ["erica".into(), "public".into(), "docs".into()];
    for (sql, expected_rows) in [
        ("INSERT INTO docs VALUES (1),(2)", 2),
        ("DELETE FROM docs WHERE id=1", 1),
    ] {
        let journal = Journal::open(&path, &root).unwrap();
        journal.admit(&key).await.unwrap();
        let (plan, intent) = prepared(&catalog, sql).await;
        let op = journal.begin(key.clone(), sql, intent.clone()).unwrap();
        assert!(
            journal.admit(&key).await.is_err(),
            "absence cannot release the barrier"
        );
        // Serialize the bound identity exactly as the scheduler receives it.
        let ctx = session(&catalog).await;
        ctx.execute_logical_plan(codec_roundtrip(plan.clone()))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            lance::committed_rows(&intent).await.unwrap(),
            Some(expected_rows)
        );
        let version = catalog.table("docs").await.unwrap().version();
        // Simulate frontend loss after worker publication and before journaling success.
        drop(journal);
        let journal = Journal::open(&path, &root).unwrap();
        journal.reconcile(None).await.unwrap();
        let record = journal
            .operations()
            .unwrap()
            .into_iter()
            .find(|item| item.id == op.id)
            .unwrap();
        assert_eq!(record.state, "committed");
        assert_eq!(record.rows, Some(expected_rows as i64));
        journal.admit(&key).await.unwrap();
        assert_eq!(
            catalog.table("docs").await.unwrap().version(),
            version,
            "reconciliation performs no table write"
        );
        // Rephysicalizing the same bound logical plan also retains task replay identity.
        ctx.execute_logical_plan(codec_roundtrip(plan))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(catalog.table("docs").await.unwrap().version(), version);
    }
}

#[tokio::test]
async fn scoped_restart_recognizes_only_the_bound_tables_real_append() -> anyhow::Result<()> {
    let (dir, publisher) = fixture().await;
    let (_other_dir, other) = fixture().await;
    let root = publisher.root();
    let path = dir.path().join("scoped-state");
    let beta_path = dir.path().join("beta-state");
    let catalog =
        Arc::new(lance::LanceCatalog::open_scoped(root, "acme", Default::default()).await?);
    let beta =
        Arc::new(lance::LanceCatalog::open_scoped(other.root(), "beta", Default::default()).await?);
    let generation = catalog.scoped_snapshot().await?.generation().to_owned();
    let beta_generation = beta.scoped_snapshot().await?.generation().to_owned();
    let open = || Journal::open_scoped(&path, catalog.clone(), "acme".into(), generation.clone());
    let open_beta = || {
        Journal::open_scoped(
            &beta_path,
            beta.clone(),
            "beta".into(),
            beta_generation.clone(),
        )
    };
    let key = ["erica".into(), "public".into(), "docs".into()];
    let other_key = ["erica".into(), "public".into(), "other".into()];
    let sql = "INSERT INTO docs VALUES (1),(2)";
    let request_id = uuid::Uuid::new_v4().to_string();
    let owner = uuid::Uuid::new_v4().to_string();
    let (plan, intent) = prepared(&publisher, sql).await;
    let journal = open()?;
    let accepted = journal.begin_request(
        key.clone(),
        sql,
        intent.clone(),
        Some(request_id.clone()),
        Some(owner.clone()),
    )?;
    let wrong_table = journal.begin(other_key.clone(), sql, intent.clone())?;
    let other_journal = open_beta()?;
    let wrong_warehouse = other_journal.begin(key.clone(), sql, intent)?;
    assert!(journal.admit(&key).await.is_err(), "no commit yet");
    session(&publisher)
        .await
        .execute_logical_plan(codec_roundtrip(plan))
        .await?
        .collect()
        .await?;
    let version = publisher.table("docs").await?.version();
    drop(journal);
    drop(other_journal);

    let journal = open()?;
    let beta_journal = open_beta()?;
    journal.reconcile(None).await?;
    beta_journal.reconcile(None).await?;
    assert_eq!(
        journal
            .operations()?
            .iter()
            .find(|op| op.id == accepted.id)
            .unwrap()
            .rows,
        Some(2)
    );
    let control = crate::control::Control::from(journal);
    assert_eq!(
        control
            .request_result(&request_id, sql, Some(&key), Some(&owner))
            .await?,
        Some(2)
    );
    assert!(control.admit(&key).await.is_ok());
    assert!(control.admit(&other_key).await.is_err());
    assert!(control.recover(&wrong_table.id).await.is_err());
    assert!(beta_journal.recover(&wrong_warehouse.id).await.is_err());
    assert_eq!(
        publisher.table("docs").await?.version(),
        version,
        "recovery must not write"
    );
    assert_eq!(beta.table("docs").await?.version(), 1);
    Ok(())
}

#[tokio::test]
async fn scoped_delete_requires_its_own_worker_permission_and_recovers_exact_commit(
) -> anyhow::Result<()> {
    use datafusion::{arrow::array::UInt64Array, physical_plan::collect};
    use lance::{ScanStorage, ScanStorageResolver};
    use tonic::Code;

    struct Worker {
        scope: &'static str,
        uri: String,
        allow_delete: bool,
    }
    #[tonic::async_trait]
    impl ScanStorageResolver for Worker {
        async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
            (self.scope == scope && self.uri == uri).then_some(ScanStorage::Local)
        }
        async fn resolve_append(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
            self.resolve(scope, uri).await
        }
        async fn resolve_delete(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
            if self.allow_delete {
                self.resolve(scope, uri).await
            } else {
                None
            }
        }
    }
    let (dir, publisher) = fixture().await;
    let ctx = session(&publisher).await;
    let (seed, _) = prepared(&publisher, "INSERT INTO docs VALUES (1),(2)").await;
    ctx.execute_logical_plan(seed).await?.collect().await?;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let journal_path = dir.path().join("delete-state");
    let open = || {
        Journal::open_scoped(
            &journal_path,
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let docs = ["erica", "public", "docs"].map(String::from);
    let other = ["erica", "public", "other"].map(String::from);
    let (plan, intent) = snapshot.prepare_delete(&docs, "id = 1").await?;
    let (_, mut unrelated_intent) = snapshot.prepare_delete(&other, "id = 1").await?;
    let (other_append, append_intent) = prepared(&publisher, "INSERT INTO other VALUES (1)").await;
    // An ordinary append at the exact slot with this ID is not DELETE evidence.
    unrelated_intent
        .mutation_id
        .clone_from(&append_intent.mutation_id);
    let owner = uuid::Uuid::new_v4().to_string();
    let request = || Some(uuid::Uuid::new_v4().to_string());
    let journal = open()?;
    let admitted = journal.begin_request(
        lance::ledger_key(&docs),
        "DELETE FROM erica.public.docs WHERE id = 1",
        intent.clone(),
        request(),
        Some(owner.clone()),
    )?;
    let unrelated = journal.begin_request(
        lance::ledger_key(&other),
        "DELETE FROM erica.public.other WHERE id = 1",
        unrelated_intent,
        request(),
        Some(owner),
    )?;
    assert_eq!(
        journal.recover(&admitted.id).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert!(
        lance::fence_write(&intent).await.is_err(),
        "ambient fencing accepted scoped DELETE"
    );
    let LogicalPlan::Dml(plan) = codec_roundtrip(plan) else {
        anyhow::bail!("expected a DELETE plan");
    };
    let physical = source_as_provider(&plan.target)?
        .delete_from(&ctx.state(), Vec::new())
        .await?;
    let mut payload = Vec::new();
    lance::physical_codec().try_encode(physical, &mut payload)?;
    let codec = |scope, allow_delete| {
        lance::physical_codec_for_executor(
            None,
            Some(Arc::new(Worker {
                scope,
                uri: intent.uri.clone(),
                allow_delete,
            })),
        )
    };
    for denied in [
        lance::physical_codec(),
        codec("scoped", false),
        codec("foreign", true),
    ] {
        let task = ctx.task_ctx();
        let error = collect(denied.try_decode(&payload, &[], &task)?, task)
            .await
            .expect_err(
                "DELETE storage authorization fell back to read, append, or ambient storage",
            );
        assert!(
            error.to_string().contains("Lance delete storage denied"),
            "{error}"
        );
    }
    assert_eq!(
        snapshot.prepare_append(&docs).await?.1.read_version,
        intent.read_version
    );
    let task = ctx.task_ctx();
    let worker = codec("scoped", true);
    for _ in 0..2 {
        let rows = collect(worker.try_decode(&payload, &[], &task)?, task.clone()).await?;
        let count = rows[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 1);
    }
    ctx.execute_logical_plan(other_append)
        .await?
        .collect()
        .await?;
    let version = snapshot.prepare_append(&docs).await?.1.read_version;
    assert_eq!(version, intent.read_version + 1);
    assert_eq!(
        snapshot.committed_delete(&docs, "id = 1", &intent).await?,
        Some(1)
    );
    assert_eq!(
        snapshot.committed_delete(&docs, "id = 2", &intent).await?,
        None
    );
    assert_eq!(snapshot.committed_append(&docs, &intent).await?, None);
    drop(journal);
    let reopened = open()?;
    reopened.reconcile(None).await?;
    assert_eq!(reopened.recover(&admitted.id).await?.rows, Some(1));
    assert_eq!(
        reopened.recover(&unrelated.id).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        snapshot.prepare_append(&docs).await?.1.read_version,
        version
    );

    // Same location, schema, and read version, but a different creation UUID.
    // A stale worker plan must not adopt the new dataset or its result history.
    let original = intent.uri.strip_prefix("file://").unwrap_or(&intent.uri);
    let replacement = append_intent
        .uri
        .strip_prefix("file://")
        .unwrap_or(&append_intent.uri);
    std::fs::rename(original, dir.path().join("old-docs"))?;
    std::fs::rename(replacement, original)?;
    assert_eq!(
        snapshot.prepare_append(&docs).await?.1.read_version,
        intent.read_version
    );
    let error = collect(worker.try_decode(&payload, &[], &task)?, task)
        .await
        .expect_err("scoped DELETE accepted a replacement dataset");
    assert!(
        error
            .to_string()
            .contains("Scoped delete target was replaced"),
        "{error}"
    );
    assert_eq!(
        snapshot.committed_delete(&docs, "id = 1", &intent).await?,
        None
    );
    assert_eq!(
        snapshot.prepare_append(&docs).await?.1.read_version,
        intent.read_version
    );
    Ok(())
}

#[tokio::test]
async fn scoped_manual_proof_only_records_the_requested_commit() -> anyhow::Result<()> {
    let (dir, publisher) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let generation = catalog.scoped_snapshot().await?.generation().to_owned();
    let state = dir.path().join("warehouse-journal");
    let open =
        || Journal::open_scoped(&state, catalog.clone(), "scoped".into(), generation.clone());
    let journal = Arc::new(open()?);
    let mut writes = Vec::new();
    for (name, sql) in [
        ("docs", "INSERT INTO docs VALUES (1),(2)"),
        ("other", "INSERT INTO other VALUES (3)"),
    ] {
        let (plan, intent) = prepared(&publisher, sql).await;
        let op = journal.begin(["erica".into(), "public".into(), name.into()], sql, intent)?;
        writes.push((op.id, plan));
    }
    let ctx = session(&publisher).await;
    for (_, plan) in &writes {
        ctx.execute_logical_plan(codec_roundtrip(plan.clone()))
            .await?
            .collect()
            .await?;
    }
    let [(a, _), (b, _)] = writes.as_slice() else {
        unreachable!("two pending appends to independent tables")
    };
    let ledger_file = state.join("operations.json");
    let initial = std::fs::read(&ledger_file)?;
    let manifest = std::path::Path::new(catalog.root()).join("__manifest");
    let hidden = dir.path().join("hidden-manifest");
    std::fs::rename(&manifest, &hidden)?;
    let unavailable = journal.verify_scoped_commit(a).await;
    std::fs::rename(&hidden, &manifest)?;
    assert_eq!(
        unavailable.err().unwrap().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(std::fs::read(&ledger_file)?, initial);

    let proof = journal.verify_scoped_commit(a).await?.unwrap();
    assert_eq!(
        std::fs::read(&ledger_file)?,
        initial,
        "checking alone is read only"
    );
    proof.record()?;
    assert_eq!(journal.pending_scoped_operations()?.entries[0].id, *b);
    let bytes = std::fs::read(&ledger_file)?;
    drop(journal);
    let journal = Arc::new(open()?);
    let operations = journal.operations()?;
    assert_eq!(
        operations.iter().find(|op| op.id == *a).unwrap().rows,
        Some(2)
    );
    assert_eq!(
        operations.iter().find(|op| op.id == *b).unwrap().state,
        "pending"
    );
    assert!(journal.verify_scoped_commit(a).await?.is_none());
    assert_eq!(std::fs::read(&ledger_file)?, bytes);
    assert_eq!(publisher.table("docs").await?.version(), 2);
    assert_eq!(publisher.table("other").await?.version(), 2);
    Ok(())
}

#[tokio::test]
async fn scoped_restart_recovers_only_exact_table_creation() -> anyhow::Result<()> {
    use datafusion::arrow::{
        array::Int64Array,
        record_batch::{RecordBatch, RecordBatchIterator},
    };
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner};

    let (dir, publisher) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let open = || {
        Journal::open_scoped(
            &dir.path().join("scoped-state"),
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let path = lance::resolved_path("erica", "public", "new_table");
    let key = lance::ledger_key(&path);
    let sql = "Arrow ingest new_table";
    let change = CatalogChange::CreateOwnedTable {
        path,
        if_not_exists: false,
        identity: NamespaceIdentity::new(NamespaceOwner::User(uuid::Uuid::new_v4())),
    };
    let intent = snapshot.prepare_create_table(&change).await?;
    let journal = open()?;
    let op = journal.begin(key, sql, intent.clone())?;
    assert!(journal.recover(&op.id).await.is_err());
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![7, 8])) as _)])?;
    let schema = batch.schema();
    let reader = RecordBatchIterator::new([Ok(batch)], schema);
    assert_eq!(
        snapshot
            .publish_create_from_reader(&intent, &change, Box::new(reader), Default::default())
            .await?,
        2
    );
    drop(journal); // Intentionally omit the normal ledger completion.

    let journal = open()?;
    let got = journal.recover(&op.id).await?;
    assert_eq!(got.rows, Some(2));
    let published = catalog.scoped_snapshot().await?;
    let wrong = lance::resolved_path("erica", "public", "other");
    assert_eq!(
        published.committed_table_creation(&wrong, &intent).await?,
        None
    );
    let mut foreign = intent;
    foreign.uri.push_str("-foreign");
    let actual = lance::resolved_path("erica", "public", "new_table");
    assert_eq!(
        published
            .committed_table_creation(&actual, &foreign)
            .await?,
        None
    );
    assert_eq!(published.version(), snapshot.version() + 1);
    assert!(journal.admit_namespace_change().is_ok());
    Ok(())
}

#[tokio::test]
async fn scoped_restart_recovers_only_exact_namespace_creation() -> anyhow::Result<()> {
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner};

    let (dir, publisher) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let open = |state: &str| {
        Journal::open_scoped(
            &dir.path().join(state),
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let path = vec!["erica".into(), "public".into(), "Pantry".into()];
    let key = lance::ledger_key(&path);
    let sql = "CREATE NAMESPACE erica.public.\"Pantry\"";
    let change = CatalogChange::CreateOwnedNamespace {
        path: path.clone(),
        if_not_exists: false,
        identity: NamespaceIdentity::new(NamespaceOwner::User(uuid::Uuid::new_v4())),
    };
    let intent = snapshot.prepare_create_namespace(&change).await?;
    let journal = open("scoped-state")?;
    let operation = journal.begin(key.clone(), sql, intent.clone())?;
    assert!(journal.recover(&operation.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    let entries = || {
        std::fs::read_dir(catalog.root())?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<std::io::Result<std::collections::BTreeSet<_>>>()
    };
    let before = entries()?;
    assert_eq!(
        snapshot.publish_create_namespace(&intent, &change).await?,
        0
    );
    assert_eq!(
        entries()?,
        before,
        "namespace creation must not stage a dataset"
    );
    drop(journal); // Intentionally omit the normal ledger completion.

    let journal = open("scoped-state")?;
    assert_eq!(journal.recover(&operation.id).await?.rows, Some(0));
    journal.admit_namespace_change()?;
    drop(journal);
    let other = lance::ledger_key(&["other".into()]);
    for (directory, key, identity) in [
        (
            "wrong-kind",
            key,
            "CREATE TABLE erica.public.\"Pantry\" (id BIGINT)",
        ),
        ("wrong-path", other.clone(), "CREATE NAMESPACE other"),
        ("wrong-key", other, sql),
    ] {
        // Check unrelated pending records in their own sequentially opened
        // journals; a real pending catalog write blocks every new write.
        let journal = open(directory)?;
        let operation = journal.begin(key, identity, intent.clone())?;
        assert!(journal.recover(&operation.id).await.is_err());
        assert!(journal.admit_namespace_change().is_err());
    }
    let published = catalog.scoped_snapshot().await?;
    assert_eq!(published.version(), snapshot.version() + 1);
    assert_eq!(
        published.committed_table_creation(&path, &intent).await?,
        None
    );
    let mut wrong_generation = intent;
    wrong_generation.creation_transaction = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        published
            .committed_namespace_creation(&path, &wrong_generation)
            .await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn scoped_restart_recovers_only_exact_view_creation() -> anyhow::Result<()> {
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner, ViewDefinition};

    let (dir, publisher) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let snapshot = catalog.scoped_snapshot().await?;
    let open = |state: &str| {
        Journal::open_scoped(
            &dir.path().join(state),
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let path = lance::resolved_path("erica", "public", "Summary");
    let source = lance::resolved_path("erica", "public", "docs");
    let key = lance::ledger_key(&path);
    let query = "SELECT id FROM erica.public.docs";
    let sql = format!("CREATE VIEW erica.public.\"Summary\" AS {query}");
    let definition = ViewDefinition {
        query: query.into(),
        dependencies: [source.clone()].into(),
        root_resolution: true,
        identity: Some(NamespaceIdentity::new(NamespaceOwner::User(
            uuid::Uuid::new_v4(),
        ))),
    };
    let change = CatalogChange::CreateView {
        path: path.clone(),
        definition: definition.clone(),
    };
    let intent = snapshot.prepare_create_view(&change).await?;
    let journal = open("scoped-state")?;
    let op = journal.begin(key.clone(), &sql, intent.clone())?;
    assert!(journal.recover(&op.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    let entries = || {
        std::fs::read_dir(catalog.root())?
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<std::io::Result<std::collections::BTreeSet<_>>>()
    };
    let before = entries()?;
    assert_eq!(snapshot.publish_create_view(&intent, &change).await?, 0);
    assert_eq!(entries()?, before, "view creation must not stage a dataset");
    drop(journal); // Simulate frontend loss after publication but before recording it.

    let journal = open("scoped-state")?;
    assert_eq!(journal.recover(&op.id).await?.rows, Some(0));
    journal.admit_namespace_change()?;
    drop(journal);
    let other = lance::resolved_path("erica", "public", "Other");
    let other_key = lance::ledger_key(&other);
    for (directory, key, identity) in [
        (
            "wrong-kind",
            key.clone(),
            "CREATE NAMESPACE erica.public.\"Summary\"",
        ),
        (
            "wrong-path",
            other_key.clone(),
            "CREATE VIEW erica.public.\"Other\" AS SELECT 1",
        ),
        ("wrong-key", other_key, &sql),
        (
            "unsupported",
            key.clone(),
            "CREATE OR REPLACE VIEW erica.public.\"Summary\" AS SELECT 1",
        ),
    ] {
        let journal = open(directory)?;
        let op = journal.begin(key, identity, intent.clone())?;
        assert!(journal.recover(&op.id).await.is_err());
        assert!(journal.admit_namespace_change().is_err());
    }
    let published = catalog.scoped_snapshot().await?;
    assert_eq!(published.version(), snapshot.version() + 1);
    let stored = &published.views()[&path];
    assert_eq!(stored.query, definition.query);
    assert_eq!(stored.dependencies, definition.dependencies);
    assert_eq!(stored.identity, definition.identity);
    assert!(stored.root_resolution);
    assert_eq!(
        published
            .committed_namespace_creation(&path, &intent)
            .await?,
        None
    );
    assert_eq!(
        published.committed_table_creation(&path, &intent).await?,
        None
    );
    let mut wrong_slot = intent.clone();
    wrong_slot.read_version += 1;
    assert_eq!(
        published
            .committed_view_creation(&path, &wrong_slot)
            .await?,
        None
    );
    let mut wrong_mutation = intent.clone();
    wrong_mutation.mutation_id = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        published
            .committed_view_creation(&path, &wrong_mutation)
            .await?,
        None
    );
    let mut wrong_generation = intent;
    wrong_generation.creation_transaction = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        published
            .committed_view_creation(&path, &wrong_generation)
            .await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn scoped_restart_recovers_only_the_original_view_drop() -> anyhow::Result<()> {
    use crate::control::journal::DroppedObject;
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner, ViewDefinition};
    use uuid::Uuid;

    let (dir, publisher) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let path = lance::resolved_path("erica", "public", "Summary");
    let key = lance::ledger_key(&path);
    let sql = "DROP VIEW erica.public.\"Summary\"";
    let owner = Uuid::new_v4();
    let original = NamespaceIdentity::new(NamespaceOwner::User(owner));
    let replacement = NamespaceIdentity::new(original.owner);
    let create = |identity| CatalogChange::CreateView {
        path: path.clone(),
        definition: ViewDefinition {
            query: "SELECT id FROM erica.public.docs".into(),
            dependencies: [lance::resolved_path("erica", "public", "docs")].into(),
            root_resolution: true,
            identity: Some(identity),
        },
    };
    let empty = catalog.scoped_snapshot().await?;
    let creation = empty.prepare_create_view(&create(original)).await?;
    empty
        .publish_create_view(&creation, &create(original))
        .await?;
    let snapshot = catalog.scoped_snapshot().await?;
    let open = |state: &str| {
        Journal::open_scoped(
            &dir.path().join(state),
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let entries = || {
        std::fs::read_dir(catalog.root())?
            .map(|e| e.map(|e| e.file_name()))
            .collect::<std::io::Result<std::collections::BTreeSet<_>>>()
    };
    let before = entries()?;
    let intent = snapshot.prepare_drop_view(&path, original).await?;
    let owner = owner.to_string();
    let request = Uuid::new_v4().to_string();
    let journal = open("scoped-state")?;
    let operation = journal.begin_object_drop(
        key.clone(),
        sql,
        intent.clone(),
        &request,
        &owner,
        DroppedObject::View(original),
    )?;
    assert!(journal.recover(&operation.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    assert!(snapshot
        .prepare_drop_view(&path, replacement)
        .await
        .is_err());
    assert!(snapshot
        .publish_drop_view(&intent, &path, replacement)
        .await
        .is_err());
    assert_eq!(
        snapshot.publish_drop_view(&intent, &path, original).await?,
        0
    );
    assert_eq!(
        entries()?,
        before,
        "DROP VIEW must not touch source datasets"
    );
    drop(journal); // Simulate loss of the frontend after publishing before recording completion.
    let dropped = catalog.scoped_snapshot().await?;
    assert!(!dropped.views().contains_key(&path));
    assert_eq!(dropped.version(), snapshot.version() + 1);
    let new_creation = dropped.prepare_create_view(&create(replacement)).await?;
    dropped
        .publish_create_view(&new_creation, &create(replacement))
        .await?;
    let replaced = catalog.scoped_snapshot().await?;
    assert_eq!(replaced.views()[&path].identity, Some(replacement));
    // Even the low-level publisher can only replay that exact old commit,
    // never target a same-name replacement from a stale manifest snapshot.
    assert_eq!(
        snapshot.publish_drop_view(&intent, &path, original).await?,
        0
    );
    let mut stale = intent.clone();
    stale.mutation_id = Uuid::new_v4().to_string();
    assert!(snapshot
        .publish_drop_view(&stale, &path, original)
        .await
        .is_err());
    assert_eq!(
        replaced
            .committed_view_drop(&path, original, &intent)
            .await?,
        Some(0)
    );
    assert_eq!(
        replaced
            .committed_view_drop(&path, replacement, &intent)
            .await?,
        None
    );
    assert_eq!(
        replaced.committed_view_creation(&path, &intent).await?,
        None
    );
    assert_eq!(
        replaced
            .committed_view_drop(&path, original, &creation)
            .await?,
        None
    );
    let journal = open("scoped-state")?;
    let recovered = journal.recover(&operation.id).await?;
    assert_eq!(recovered.rows, Some(0));
    assert_eq!(recovered.dropped_view, Some(original));
    journal.admit_namespace_change()?;
    drop(journal);
    // Bindings with the wrong original identity cannot clear the pending barrier.
    let journal = open("wrong-original")?;
    let wrong = journal.begin_object_drop(
        key,
        sql,
        intent,
        &request,
        &owner,
        DroppedObject::View(replacement),
    )?;
    assert!(journal.recover(&wrong.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    let end = catalog.scoped_snapshot().await?;
    assert_eq!(end.version(), replaced.version());
    assert_eq!(end.views()[&path].identity, Some(replacement));
    assert_eq!(entries()?, before);
    Ok(())
}

#[tokio::test]
async fn scoped_restart_recovers_only_the_original_table_drop() -> anyhow::Result<()> {
    use crate::control::journal::DroppedObject;
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner, RelationKind};
    use std::{
        collections::BTreeMap,
        fs,
        path::{Path, PathBuf},
    };
    use uuid::Uuid;

    fn data_files(path: &Path) -> std::io::Result<BTreeMap<PathBuf, Vec<u8>>> {
        let mut files = BTreeMap::new();
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                files.extend(data_files(&entry.path())?);
            } else {
                files.insert(entry.path(), fs::read(entry.path())?);
            }
        }
        Ok(files)
    }

    let (dir, publisher) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "scoped", Default::default()).await?,
    );
    let path = lance::resolved_path("erica", "public", "Archived");
    let key = lance::ledger_key(&path);
    let sql = "DROP TABLE erica.public.\"Archived\"";
    let owner = Uuid::new_v4();
    let original = NamespaceIdentity::new(NamespaceOwner::User(owner));
    let replacement = NamespaceIdentity::new(original.owner);
    let create = |identity| CatalogChange::CreateOwnedTable {
        path: path.clone(),
        if_not_exists: false,
        identity,
    };
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let empty = catalog.scoped_snapshot().await?;
    let creation = empty.prepare_create_table(&create(original)).await?;
    empty
        .publish_create_table(&creation, &create(original), schema.clone())
        .await?;
    let snapshot = catalog.scoped_snapshot().await?;
    let (_, dataset) = snapshot.prepare_append(&path).await?;
    let dataset_path = Path::new(dataset.uri.strip_prefix("file://").unwrap_or(&dataset.uri));
    let before = data_files(dataset_path)?;
    assert!(!before.is_empty());
    let open = |state: &str| {
        Journal::open_scoped(
            &dir.path().join(state),
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let intent = snapshot.prepare_drop_table(&path, original).await?;
    let request = Uuid::new_v4().to_string();
    let owner = owner.to_string();
    let journal = open("table-drop-state")?;
    let operation = journal.begin_object_drop(
        key.clone(),
        sql,
        intent.clone(),
        &request,
        &owner,
        DroppedObject::Table(original),
    )?;
    assert!(journal.recover(&operation.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    assert!(snapshot
        .prepare_drop_table(&path, replacement)
        .await
        .is_err());
    assert!(snapshot
        .publish_drop_table(&intent, &path, replacement)
        .await
        .is_err());
    assert_eq!(
        snapshot
            .publish_drop_table(&intent, &path, original)
            .await?,
        0
    );
    assert_eq!(
        data_files(dataset_path)?,
        before,
        "DROP TABLE must not change the original dataset"
    );
    drop(journal);

    let dropped = catalog.scoped_snapshot().await?;
    assert!(!dropped.ownership().relations.contains_key(&path));
    assert_eq!(dropped.version(), snapshot.version() + 1);
    let new_creation = dropped.prepare_create_table(&create(replacement)).await?;
    dropped
        .publish_create_table(&new_creation, &create(replacement), schema)
        .await?;
    let replaced = catalog.scoped_snapshot().await?;
    assert_eq!(
        snapshot
            .publish_drop_table(&intent, &path, original)
            .await?,
        0
    );
    let mut stale = intent.clone();
    stale.mutation_id = Uuid::new_v4().to_string();
    assert!(snapshot
        .publish_drop_table(&stale, &path, original)
        .await
        .is_err());
    assert_eq!(
        replaced
            .committed_table_drop(&path, original, &intent)
            .await?,
        Some(0)
    );
    assert_eq!(
        replaced
            .committed_table_drop(&path, replacement, &intent)
            .await?,
        None
    );
    assert_eq!(
        replaced
            .committed_table_drop(&path, original, &creation)
            .await?,
        None
    );
    assert_eq!(
        replaced
            .committed_view_drop(&path, original, &intent)
            .await?,
        None
    );
    let journal = open("table-drop-state")?;
    let recovered = journal.recover(&operation.id).await?;
    assert_eq!(recovered.rows, Some(0));
    assert_eq!(recovered.dropped_table, Some(original));
    journal.admit_namespace_change()?;
    drop(journal);

    let journal = open("wrong-original-table")?;
    let wrong = journal.begin_object_drop(
        key,
        sql,
        intent,
        &request,
        &owner,
        DroppedObject::Table(replacement),
    )?;
    assert!(journal.recover(&wrong.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    let end = catalog.scoped_snapshot().await?;
    assert_eq!(end.version(), replaced.version());
    assert_eq!(
        end.ownership().relations[&path],
        (RelationKind::Table, Some(replacement))
    );
    assert_eq!(data_files(dataset_path)?, before);
    Ok(())
}

#[tokio::test]
async fn scoped_restart_requires_exact_table_owner_transfer_evidence() -> anyhow::Result<()> {
    use crate::control::journal::TableOwnerTransfer;
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner, RelationKind};
    use uuid::Uuid;

    let (dir, seeded) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(seeded.root(), "scoped", Default::default()).await?,
    );
    let path = lance::resolved_path("erica", "public", "handoff");
    let key = lance::ledger_key(&path);
    let sql = "ALTER TABLE erica.public.handoff OWNER TO USER bob";
    let owner = Uuid::new_v4();
    let original = NamespaceIdentity::new(NamespaceOwner::User(owner));
    let recipient = Uuid::new_v4();
    let transfer = TableOwnerTransfer {
        original,
        recipient,
    };
    let new_owner = NamespaceIdentity {
        owner: NamespaceOwner::User(recipient),
        ..original
    };
    let create = CatalogChange::CreateOwnedTable {
        path: path.clone(),
        if_not_exists: false,
        identity: original,
    };
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let empty = catalog.scoped_snapshot().await?;
    let creation = empty.prepare_create_table(&create).await?;
    empty
        .publish_create_table(&creation, &create, schema)
        .await?;
    let before = catalog.scoped_snapshot().await?;
    let (_, data_before) = before.prepare_append(&path).await?;
    let intent = before
        .prepare_table_owner_transfer(&path, original, recipient)
        .await?;
    let open = |state: &str| {
        Journal::open_scoped(
            &dir.path().join(state),
            catalog.clone(),
            "scoped".into(),
            before.generation().into(),
        )
    };
    let request = Uuid::new_v4().to_string();
    let journal = open("transfer-state")?;
    let operation = journal.begin_table_owner_transfer(
        key.clone(),
        sql,
        intent.clone(),
        &request,
        &owner.to_string(),
        transfer,
    )?;
    assert!(journal.recover(&operation.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    assert!(before
        .prepare_table_owner_transfer(&path, new_owner, recipient)
        .await
        .is_err());
    assert_eq!(
        before
            .publish_table_owner_transfer(&intent, &path, original, recipient)
            .await?,
        0
    );
    drop(journal);

    let after = catalog.scoped_snapshot().await?;
    assert_eq!(after.version(), before.version() + 1);
    assert_eq!(
        after.ownership().relations[&path],
        (RelationKind::Table, Some(new_owner))
    );
    let (_, data_after) = after.prepare_append(&path).await?;
    assert_eq!(data_before.uri, data_after.uri);
    assert_eq!(data_before.read_version, data_after.read_version);
    assert_eq!(
        data_before.creation_transaction,
        data_after.creation_transaction
    );
    let wrong = Uuid::new_v4();
    assert_eq!(
        after
            .committed_table_owner_transfer(&path, original, wrong, &intent)
            .await?,
        None
    );
    assert_eq!(
        after
            .committed_table_owner_transfer(&path, original, recipient, &creation)
            .await?,
        None
    );
    assert_eq!(
        after.committed_table_drop(&path, original, &intent).await?,
        None
    );

    // Later ownership changes cannot be undone by a stale writer or journal recovery.
    let later = after
        .prepare_table_owner_transfer(&path, new_owner, owner)
        .await?;
    after
        .publish_table_owner_transfer(&later, &path, new_owner, owner)
        .await?;
    assert_eq!(
        before
            .publish_table_owner_transfer(&intent, &path, original, recipient)
            .await?,
        0
    );
    let mut stale = intent.clone();
    stale.mutation_id = Uuid::new_v4().to_string();
    assert!(before
        .publish_table_owner_transfer(&stale, &path, original, wrong)
        .await
        .is_err());
    let journal = open("transfer-state")?;
    let recovered = journal.recover(&operation.id).await?;
    assert_eq!(recovered.rows, Some(0));
    assert_eq!(recovered.table_owner_transfer, Some(transfer));
    journal.admit_namespace_change()?;
    let wrong_journal = open("wrong-recipient")?;
    let wrong_op = wrong_journal.begin_table_owner_transfer(
        key,
        sql,
        intent,
        &request,
        &owner.to_string(),
        TableOwnerTransfer {
            recipient: wrong,
            ..transfer
        },
    )?;
    assert!(wrong_journal.recover(&wrong_op.id).await.is_err());
    assert!(wrong_journal.admit_namespace_change().is_err());
    let end = catalog.scoped_snapshot().await?;
    assert_eq!(end.version(), after.version() + 1);
    assert_eq!(
        end.ownership().relations[&path],
        (RelationKind::Table, Some(original))
    );
    Ok(())
}

#[tokio::test]
async fn scoped_restart_recovers_only_the_original_namespace_drop() -> anyhow::Result<()> {
    use crate::control::journal::DroppedObject;
    use lance::{CatalogChange, NamespaceIdentity, NamespaceOwner};
    use uuid::Uuid;

    let (dir, seeded) = fixture().await;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(seeded.root(), "scoped", Default::default()).await?,
    );
    let path = vec!["erica".into(), "public".into(), "Archive".into()];
    let key = lance::ledger_key(&path);
    let sql = "DROP NAMESPACE erica.public.\"Archive\"";
    let owner = Uuid::new_v4();
    let original = NamespaceIdentity::new(NamespaceOwner::User(owner));
    let replacement = NamespaceIdentity::new(original.owner);
    let create = |identity| CatalogChange::CreateOwnedNamespace {
        path: path.clone(),
        if_not_exists: false,
        identity,
    };
    let empty = catalog.scoped_snapshot().await?;
    let creation_intent = empty.prepare_create_namespace(&create(original)).await?;
    empty
        .publish_create_namespace(&creation_intent, &create(original))
        .await?;
    let snapshot = catalog.scoped_snapshot().await?;
    let open = |state: &str| {
        Journal::open_scoped(
            &dir.path().join(state),
            catalog.clone(),
            "scoped".into(),
            snapshot.generation().into(),
        )
    };
    let intent = snapshot.prepare_drop_namespace(&path, original).await?;
    let request = Uuid::new_v4().to_string();
    let owner = owner.to_string();
    let journal = open("namespace-drop-state")?;
    let operation = journal.begin_object_drop(
        key.clone(),
        sql,
        intent.clone(),
        &request,
        &owner,
        DroppedObject::Namespace(original),
    )?;
    assert!(journal.recover(&operation.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    assert!(snapshot
        .prepare_drop_namespace(&path, replacement)
        .await
        .is_err());
    assert!(snapshot
        .publish_drop_namespace(&intent, &path, replacement)
        .await
        .is_err());
    assert_eq!(
        snapshot
            .publish_drop_namespace(&intent, &path, original)
            .await?,
        0
    );
    drop(journal); // Lance committed, but the frontend did not record completion.
    let dropped = catalog.scoped_snapshot().await?;
    assert_eq!(dropped.version(), snapshot.version() + 1);
    assert!(!dropped.ownership().namespaces.contains_key(&path));
    let next = dropped
        .prepare_create_namespace(&create(replacement))
        .await?;
    dropped
        .publish_create_namespace(&next, &create(replacement))
        .await?;
    let replaced = catalog.scoped_snapshot().await?;
    assert_eq!(
        snapshot
            .publish_drop_namespace(&intent, &path, original)
            .await?,
        0
    );
    let mut stale = intent.clone();
    stale.mutation_id = Uuid::new_v4().to_string();
    assert!(snapshot
        .publish_drop_namespace(&stale, &path, original)
        .await
        .is_err());
    assert!(replaced
        .prepare_drop_namespace(&path, original)
        .await
        .is_err());
    assert_eq!(
        replaced
            .committed_namespace_drop(&path, original, &intent)
            .await?,
        Some(0)
    );
    assert_eq!(
        replaced
            .committed_namespace_drop(&path, replacement, &intent)
            .await?,
        None
    );
    assert_eq!(
        replaced
            .committed_namespace_drop(&path, original, &creation_intent)
            .await?,
        None
    );
    assert_eq!(
        replaced
            .committed_namespace_creation(&path, &intent)
            .await?,
        None
    );
    let journal = open("namespace-drop-state")?;
    let recovered = journal.recover(&operation.id).await?;
    assert_eq!(recovered.rows, Some(0));
    assert_eq!(recovered.dropped_namespace, Some(original));
    journal.admit_namespace_change()?;
    drop(journal);
    let journal = open("wrong-original-namespace")?;
    let wrong = journal.begin_object_drop(
        key,
        sql,
        intent,
        &request,
        &owner,
        DroppedObject::Namespace(replacement),
    )?;
    assert!(journal.recover(&wrong.id).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
    let end = catalog.scoped_snapshot().await?;
    assert_eq!(end.version(), replaced.version());
    assert_eq!(end.ownership().namespaces[&path], Some(replacement));
    Ok(())
}

#[tokio::test]
async fn scoped_pending_inspection_is_bounded_and_rebuilt_on_open() -> anyhow::Result<()> {
    use crate::control::journal::MAX_INSPECTED_OPERATIONS;
    use lance::{WriteIntent, WriteKind};

    let dir = tempfile::tempdir()?;
    let root = dir.path().join("catalog");
    std::fs::create_dir(&root)?;
    let catalog = Arc::new(
        lance::LanceCatalog::open_scoped(root.to_str().unwrap(), "warehouse", Default::default())
            .await?,
    );
    let generation = catalog.scoped_snapshot().await?.generation().to_owned();
    let path = dir.path().join("scoped-journal");
    let open = || {
        Journal::open_scoped(
            &path,
            catalog.clone(),
            "warehouse".into(),
            generation.clone(),
        )
    };
    let journal = open()?;
    assert!(journal.pending_scoped_operations()?.entries.is_empty());
    let mut operations = Vec::new();
    // The ledger permits simultaneous appends to independent destinations.
    for i in 0..=MAX_INSPECTED_OPERATIONS {
        let key = ["inventory".into(), "sales".into(), format!("table_{i}")];
        let intent = WriteIntent {
            kind: WriteKind::Dml,
            uri: format!("local-dataset-{i}"),
            read_version: 1,
            creation_transaction: uuid::Uuid::new_v4().to_string(),
            mutation_id: uuid::Uuid::new_v4().to_string(),
        };
        let op = journal.begin(key, "INSERT INTO inventory.sales.t VALUES (42)", intent)?;
        operations.push(op.id);
    }
    let before = std::fs::read(path.join("operations.json"))?;
    let pending = journal.pending_scoped_operations()?;
    assert!(pending.truncated);
    assert_eq!(pending.entries.len(), MAX_INSPECTED_OPERATIONS);
    assert!(pending.entries.iter().all(|op| !op.blocks_all_writes));
    assert_eq!(std::fs::read(path.join("operations.json"))?, before);
    assert!(journal.admit_namespace_change().is_err());

    operations.sort_unstable();
    assert_eq!(
        pending.entries.iter().map(|op| &op.id).collect::<Vec<_>>(),
        operations[..MAX_INSPECTED_OPERATIONS]
            .iter()
            .collect::<Vec<_>>()
    );
    let assert_committed_hidden = |journal: &Journal| -> anyhow::Result<()> {
        let pending = journal.pending_scoped_operations()?;
        assert!(!pending.truncated);
        assert_eq!(
            pending
                .entries
                .into_iter()
                .map(|op| op.id)
                .collect::<Vec<_>>(),
            operations[1..]
        );
        Ok(())
    };
    journal.committed(&operations[0], 1)?;
    assert_committed_hidden(&journal)?;
    drop(journal);
    let reopened = open()?;
    assert_committed_hidden(&reopened)?;
    assert!(reopened.admit_namespace_change().is_err());

    let stock = Journal::open(&dir.path().join("fixed-journal"), catalog.root())?;
    assert!(
        matches!(stock.pending_scoped_operations(), Err(e) if e.code() == tonic::Code::PermissionDenied)
    );
    Ok(())
}

#[tokio::test]
async fn unresolved_operations_survive_restart_and_isolate_the_destination() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let key = ["erica".into(), "public".into(), "docs".into()];
    let other = ["erica".into(), "public".into(), "other".into()];
    let journal = Journal::open(&path, "root").unwrap();
    let (plan, intent) = prepared(&catalog, "INSERT INTO docs VALUES (1)").await;
    let op = journal
        .begin(key.clone(), "INSERT INTO docs VALUES (1)", intent)
        .unwrap();
    assert!(journal.admit_namespace_change().is_err());
    drop(journal);
    let journal = Journal::open(&path, "root").unwrap();
    journal.reconcile(None).await.unwrap();
    let error = journal.admit(&key).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains(&op.id));
    journal.admit(&other).await.unwrap();
    // Reads remain independent of the write gate.
    session(&catalog)
        .await
        .sql("SELECT * FROM docs")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(journal.admit_namespace_change().is_err());
    // A worker from before the restart can still publish later. Absence was
    // never permission to release the barrier; now positive proof resolves it.
    session(&catalog)
        .await
        .execute_logical_plan(codec_roundtrip(plan))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    journal.admit(&key).await.unwrap();
    assert_eq!(journal.operations().unwrap()[0].rows, Some(1));
}

#[tokio::test]
async fn foreign_commits_replaced_tables_and_missing_storage_never_unlock() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let key = ["erica".into(), "public".into(), "docs".into()];
    let journal = Journal::open(&path, "root").unwrap();
    let (_plan, intent) = prepared(&catalog, "INSERT INTO docs VALUES (1)").await;
    journal
        .begin(key.clone(), "INSERT INTO docs VALUES (1)", intent.clone())
        .unwrap();
    session(&catalog)
        .await
        .sql("INSERT INTO docs VALUES (99)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(lance::committed_rows(&intent).await.unwrap(), None);
    assert!(
        journal.admit(&key).await.is_err(),
        "another commit is not evidence ours stopped"
    );
    let mut wrong_generation = intent.clone();
    wrong_generation.creation_transaction = "another-generation".into();
    assert_eq!(
        lance::committed_rows(&wrong_generation).await.unwrap(),
        None
    );
    std::fs::remove_dir_all(intent.uri.strip_prefix("file://").unwrap_or(&intent.uri)).unwrap();
    assert!(
        journal.admit(&key).await.is_err(),
        "missing dataset stays blocked"
    );
    drop(journal);
    let journal = Journal::open(&path, "root").unwrap();
    assert!(journal.admit(&key).await.is_err());
}

#[tokio::test]
async fn index_intents_are_pinned_and_require_positive_evidence() {
    let (_dir, catalog) = fixture().await;
    let ctx = session(&catalog).await;
    let plan = crate::catalog::indexes::plan(&ctx, "CALL optimize_fts_index('docs','idx')")
        .await
        .unwrap();
    let (_, intent) = lance::prepare_write(plan).await.unwrap();
    let intent = intent.unwrap();
    assert_eq!(intent.kind, lance::WriteKind::Index);
    assert!(!intent.mutation_id.is_empty());
    assert_eq!(lance::committed_rows(&intent).await.unwrap(), None);
}

#[test]
fn journal_ownership_corruption_and_catalog_mismatch_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Journal::open(dir.path(), "root").unwrap();
    assert!(
        Journal::open(dir.path(), "root").is_err(),
        "one local journal owner"
    );
    drop(journal);
    std::fs::write(dir.path().join("operations.json"), b"truncated").unwrap();
    assert!(Journal::open(dir.path(), "root").is_err());
    std::fs::write(
        dir.path().join("operations.json"),
        br#"{"format":1,"root":"other","operations":{}}"#,
    )
    .unwrap();
    assert!(Journal::open(dir.path(), "root").is_err());
}

#[tokio::test]
async fn lost_terminal_record_is_recovered_from_the_durable_pending_intent() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let backup = dir.path().join("durable-state");
    let journal = Journal::open(&path, "root").unwrap();
    let (plan, intent) = prepared(&catalog, "INSERT INTO docs VALUES (7)").await;
    let op = journal
        .begin(
            ["erica".into(), "public".into(), "docs".into()],
            "INSERT INTO docs VALUES (7)",
            intent,
        )
        .unwrap();
    session(&catalog)
        .await
        .execute_logical_plan(codec_roundtrip(plan))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    // Make terminal persistence fail, preserving the original durable pending
    // image. No success can be acknowledged from this poisoned instance.
    std::fs::rename(&path, &backup).unwrap();
    std::fs::create_dir_all(path.join("operations.json")).unwrap();
    assert!(journal.committed(&op.id, 1).is_err());
    assert!(journal.operations().is_err());
    drop(journal);
    std::fs::remove_dir_all(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    let journal = Journal::open(&path, "root").unwrap();
    assert_eq!(journal.operations().unwrap()[0].state, "pending");
    journal.reconcile(None).await.unwrap();
    assert_eq!(journal.operations().unwrap()[0].rows, Some(1));
    assert_eq!(catalog.table("docs").await.unwrap().version(), 2);
}

#[tokio::test]
async fn offline_fence_survives_restart_and_stops_old_insert_and_delete_plans() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let key = ["erica".into(), "public".into(), "docs".into()];
    for sql in ["INSERT INTO docs VALUES (42)", "DELETE FROM docs"] {
        let journal = Journal::open(&path, "root").unwrap();
        let (old_plan, intent) = prepared(&catalog, sql).await;
        let op = journal.begin(key.clone(), sql, intent.clone()).unwrap();
        // Simulate the frontend dying after fence publication but BEFORE saving
        // the terminal journal record. Restart must discover that exact fence.
        assert_eq!(
            lance::fence_write(&intent).await.unwrap(),
            lance::WriteResolution::Fenced
        );
        drop(journal);
        let journal = Journal::open(&path, "root").unwrap();
        journal.reconcile(None).await.unwrap();
        let record = journal.recover(&op.id).await.unwrap();
        assert_eq!(record.state, "fenced");
        assert_eq!(
            record.rows, None,
            "fencing is not a successful zero-row mutation"
        );
        journal.admit(&key).await.unwrap();
        journal.admit_namespace_change().unwrap();
        let ctx = session(&catalog).await;
        ctx.sql("INSERT INTO docs VALUES (99)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let before = catalog.table("docs").await.unwrap().version();
        assert!(ctx
            .execute_logical_plan(codec_roundtrip(old_plan))
            .await
            .unwrap()
            .collect()
            .await
            .is_err());
        assert_eq!(
            catalog.table("docs").await.unwrap().version(),
            before,
            "old plan cannot rebase past its fenced slot"
        );
        drop(journal);
        let journal = Journal::open(&path, "root").unwrap();
        assert_eq!(journal.recover(&op.id).await.unwrap().state, "fenced");
    }
}

#[tokio::test]
async fn offline_recovery_recovers_success_or_fences_without_resubmission() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let key = ["erica".into(), "public".into(), "docs".into()];
    let journal = Journal::open(&path, "root").unwrap();
    let (plan, intent) = prepared(&catalog, "INSERT INTO docs VALUES (7)").await;
    let committed = journal
        .begin(key.clone(), "INSERT INTO docs VALUES (7)", intent)
        .unwrap();
    session(&catalog)
        .await
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(journal.recover(&committed.id).await.unwrap().rows, Some(1));
    let (_, intent) = prepared(&catalog, "DELETE FROM docs").await;
    let pending = journal
        .begin(key.clone(), "DELETE FROM docs", intent)
        .unwrap();
    assert_eq!(journal.recover(&pending.id).await.unwrap().state, "fenced");
    journal.admit(&key).await.unwrap();
    let batches = session(&catalog)
        .await
        .sql("SELECT * FROM docs")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        1,
        "DELETE was never resubmitted"
    );
    assert_eq!(
        journal
            .recover(&uuid::Uuid::new_v4().to_string())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}

#[tokio::test]
async fn offline_recovery_rejects_legacy_index_and_foreign_evidence_without_unlocking() {
    let (dir, catalog) = fixture().await;
    let journal = Journal::open(&dir.path().join("state"), "root").unwrap();
    let key = ["erica".into(), "public".into(), "docs".into()];
    let (_, mut intent) = prepared(&catalog, "INSERT INTO docs VALUES (1)").await;
    intent.mutation_id.clear();
    let index = journal
        .begin(key.clone(), "CALL optimize_fts_index('docs','idx')", intent)
        .unwrap();
    assert_eq!(
        journal.recover(&index.id).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    assert!(journal.admit(&key).await.is_err());
    let other = ["erica".into(), "public".into(), "other".into()];
    let (_, intent) = prepared(&catalog, "INSERT INTO other VALUES (1)").await;
    let op = journal
        .begin(other.clone(), "INSERT INTO other VALUES (1)", intent)
        .unwrap();
    session(&catalog)
        .await
        .sql("INSERT INTO other VALUES (2)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(journal.recover(&op.id).await.is_err());
    assert!(journal.admit(&other).await.is_err());
    assert!(journal.admit_namespace_change().is_err());
}

#[tokio::test]
async fn failed_fence_terminal_persistence_keeps_barrier_and_recovers_on_restart() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let backup = dir.path().join("durable-state");
    let key = ["erica".into(), "public".into(), "docs".into()];
    let journal = Journal::open(&path, "root").unwrap();
    let (_, intent) = prepared(&catalog, "DELETE FROM docs").await;
    let op = journal
        .begin(key.clone(), "DELETE FROM docs", intent)
        .unwrap();
    std::fs::rename(&path, &backup).unwrap();
    std::fs::create_dir_all(path.join("operations.json")).unwrap();
    assert!(journal.recover(&op.id).await.is_err());
    assert!(
        journal.operations().is_err(),
        "failed terminal fsync cannot acknowledge recovery"
    );
    drop(journal);
    std::fs::remove_dir_all(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    let journal = Journal::open(&path, "root").unwrap();
    assert_eq!(journal.operations().unwrap()[0].state, "pending");
    journal.reconcile(None).await.unwrap();
    assert_eq!(journal.operations().unwrap()[0].state, "fenced");
    journal.admit(&key).await.unwrap();
}

#[tokio::test]
async fn failed_journal_persistence_prevents_submission_and_poisoned_writes() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("state");
    let journal = Journal::open(&path, "root").unwrap();
    // Force atomic replacement failure, before any executor can be submitted.
    std::fs::create_dir(path.join("operations.json")).unwrap();
    let (_, intent) = prepared(&catalog, "INSERT INTO docs VALUES (1)").await;
    assert!(journal
        .begin(
            ["erica".into(), "public".into(), "docs".into()],
            "INSERT INTO docs VALUES (1)",
            intent
        )
        .is_err());
    assert!(journal.operations().is_err());
    assert_eq!(catalog.table("docs").await.unwrap().version(), 1);
}

#[tokio::test]
async fn journal_reopens_index_commits_and_fences_without_resubmitting_sql() {
    for action in ["create", "drop", "optimize", "noop"] {
        for committed in [false, true] {
            let (dir, catalog) = fixture().await;
            let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, false)]));
            catalog
                .create_from_reader(
                    "texts",
                    RecordBatchIterator::new(std::iter::empty(), schema),
                    Default::default(),
                )
                .await
                .unwrap();
            let ctx = session(&catalog).await;
            ctx.sql("INSERT INTO texts VALUES ('rust search'), ('lance search')")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            if action != "create" {
                let ctx = session(&catalog).await;
                let plan = crate::catalog::indexes::plan(
                    &ctx,
                    "CREATE INDEX idx ON texts USING INVERTED(body)",
                )
                .await
                .unwrap();
                ctx.execute_logical_plan(plan)
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
            }
            if action == "optimize" {
                session(&catalog)
                    .await
                    .sql("INSERT INTO texts VALUES ('rust appended')")
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
            }
            let sql = match action {
                "create" => "CREATE INDEX idx ON texts USING INVERTED(body)",
                "drop" => "CALL drop_fts_index('texts','idx')",
                _ => "CALL optimize_fts_index('texts','idx')",
            };
            let ctx = session(&catalog).await;
            let (plan, intent) =
                lance::prepare_write(crate::catalog::indexes::plan(&ctx, sql).await.unwrap())
                    .await
                    .unwrap();
            let path = dir.path().join("index-state");
            let key = ["erica".into(), "public".into(), "texts".into()];
            let journal = Journal::open(&path, "root").unwrap();
            let op = journal.begin(key.clone(), sql, intent.unwrap()).unwrap();
            assert!(journal.admit(&key).await.is_err());
            if committed {
                ctx.execute_logical_plan(plan.clone())
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
            }
            // Pending record is all the replacement frontend has. No terminal
            // record, SQL resubmission or edited journal is used to resolve it.
            drop(journal);
            let journal = Journal::open(&path, "root").unwrap();
            let resolved = journal.recover(&op.id).await.unwrap();
            assert_eq!(
                resolved.state,
                if committed { "committed" } else { "fenced" }
            );
            assert_eq!(resolved.rows, if committed { Some(0) } else { None });
            journal.admit(&key).await.unwrap();
            journal.admit_namespace_change().unwrap();
            let version = catalog.table("texts").await.unwrap().version();
            let replay = ctx
                .execute_logical_plan(plan)
                .await
                .unwrap()
                .collect()
                .await;
            assert_eq!(replay.is_ok(), committed);
            assert_eq!(catalog.table("texts").await.unwrap().version(), version);
            drop(journal);
            let journal = Journal::open(&path, "root").unwrap();
            assert_eq!(journal.recover(&op.id).await.unwrap().state, resolved.state);
            assert_eq!(catalog.table("texts").await.unwrap().version(), version);
        }
    }
}

#[test]
fn legacy_journal_intent_without_kind_remains_unidentified() {
    let intent: lance::WriteIntent = serde_json::from_value(serde_json::json!({
        "uri":"/legacy/table.lance", "read_version":1, "mutation_id":"", "creation_transaction":"legacy"
    })).unwrap();
    assert_eq!(intent.kind, lance::WriteKind::Dml);
    assert!(intent.mutation_id.is_empty());
}

#[tokio::test]
async fn index_fence_terminal_persistence_failure_is_reconciled_after_reopen() {
    let (dir, catalog) = fixture().await;
    let ctx = session(&catalog).await;
    // A planned missing-index failure is sufficient here: explicit recovery
    // must fence its still-live slot, not infer quiescence from validation.
    let plan = crate::catalog::indexes::plan(&ctx, "CALL optimize_fts_index('docs','idx')")
        .await
        .unwrap();
    let (_, intent) = lance::prepare_write(plan).await.unwrap();
    let path = dir.path().join("index-state");
    let backup = dir.path().join("durable-index-state");
    let key = ["erica".into(), "public".into(), "docs".into()];
    let journal = Journal::open(&path, "root").unwrap();
    let op = journal
        .begin(
            key.clone(),
            "CALL optimize_fts_index('docs','idx')",
            intent.unwrap(),
        )
        .unwrap();
    std::fs::rename(&path, &backup).unwrap();
    std::fs::create_dir_all(path.join("operations.json")).unwrap();
    assert!(journal.recover(&op.id).await.is_err());
    assert!(
        journal.operations().is_err(),
        "cannot acknowledge recovery without durable terminal state"
    );
    drop(journal);
    std::fs::remove_dir_all(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    let journal = Journal::open(&path, "root").unwrap();
    assert_eq!(journal.operations().unwrap()[0].state, "pending");
    journal.reconcile(None).await.unwrap();
    assert_eq!(journal.operations().unwrap()[0].state, "fenced");
    journal.admit(&key).await.unwrap();
}

#[tokio::test]
async fn client_request_identity_survives_restart_and_rejects_changed_sql() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("dedup");
    let root = catalog.root().to_string();
    let sql = "INSERT INTO docs VALUES (42)";
    let id = uuid::Uuid::new_v4().to_string();
    let journal = Journal::open(&path, &root).unwrap();
    let (plan, intent) = prepared(&catalog, sql).await;
    let op = journal
        .begin_request(
            ["erica".into(), "public".into(), "docs".into()],
            sql,
            intent,
            Some(id.clone()),
            Some("alice".into()),
        )
        .unwrap();
    session(&catalog)
        .await
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    drop(journal); // Lost frontend reply and terminal record.
    let control: crate::control::Control = Journal::open(&path, &root).unwrap().into();
    assert_eq!(
        control
            .request_result(&id, sql, None, Some("alice"))
            .await
            .unwrap(),
        Some(1)
    );
    for owner in [Some("bob"), None] {
        assert_eq!(
            control
                .request_result(&id, sql, None, owner)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
    }
    assert!(control
        .request_result(&id, "INSERT INTO docs VALUES (43)", None, Some("alice"))
        .await
        .is_err());
    assert_eq!(
        control
            .operations()
            .await
            .unwrap()
            .iter()
            .find(|o| o.id == op.id)
            .unwrap()
            .state,
        "committed"
    );
    let batches = session(&catalog)
        .await
        .sql("SELECT COUNT(*) FROM docs")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        1
    );
}

#[tokio::test]
async fn catalog_pending_reconciles_or_fences_without_repeating_ddl() {
    let (dir, catalog) = fixture().await;
    let path = dir.path().join("catalog_recovery");
    let root = catalog.root().to_string();
    let key = ["erica".into(), "system".into(), "namespace_ddl".into()];
    let change = lance::CatalogChange::CreateNamespace {
        path: vec!["recovered".into()],
        if_not_exists: false,
        database: true,
    };
    let journal = Journal::open(&path, &root).unwrap();
    let intent = lance::prepare_catalog_write(&root).await.unwrap();
    let op = journal
        .begin(key.clone(), "CREATE DATABASE recovered", intent.clone())
        .unwrap();
    assert!(journal
        .admit(&["erica".into(), "public".into(), "other".into()])
        .await
        .is_err());
    lance::publish_catalog_change(&intent, &change, None, Default::default())
        .await
        .unwrap();
    drop(journal);
    let journal = Journal::open(&path, &root).unwrap();
    journal.reconcile(None).await.unwrap();
    assert_eq!(
        journal
            .operations()
            .unwrap()
            .iter()
            .find(|o| o.id == op.id)
            .unwrap()
            .state,
        "committed"
    );
    let intent = lance::prepare_catalog_write(&root).await.unwrap();
    let op = journal
        .begin(key, "DROP DATABASE recovered", intent.clone())
        .unwrap();
    drop(journal);
    let journal = Journal::open(&path, &root).unwrap();
    assert_eq!(journal.recover(&op.id).await.unwrap().state, "fenced");
    let drop = lance::CatalogChange::DropNamespace {
        path: vec!["recovered".into()],
        if_exists: false,
        database: true,
    };
    assert!(
        lance::publish_catalog_change(&intent, &drop, None, Default::default())
            .await
            .is_err()
    );
    assert!(catalog
        .database_names()
        .await
        .unwrap()
        .contains(&"recovered".into()));
}
