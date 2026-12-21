use super::*;
use datafusion::arrow::{
    array::Int64Array,
    record_batch::{RecordBatch, RecordBatchIterator},
};
use lance_sdk::{dataset::WriteMode, Dataset};
use std::collections::HashMap;

#[tokio::test]
async fn scoped_cleanup_preview_is_registered_and_execution_is_disabled() {
    let temp = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open_scoped(temp.path().to_str().unwrap(), "a", HashMap::new())
            .await
            .unwrap(),
    );
    catalog.create_database("example", false).await.unwrap();
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![1])) as _)]).unwrap();
    catalog
        .for_database("example")
        .await
        .unwrap()
        .create_from_reader(
            "orders",
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            Default::default(),
        )
        .await
        .unwrap();
    let snapshot = catalog.scoped_snapshot().await.unwrap();
    let path = ["example", "public", "orders"].map(str::to_owned);
    let missing = ["example", "public", "missing"].map(str::to_owned);
    assert!(snapshot.prepare_cleanup(&missing).await.is_err());
    let target = snapshot.prepare_cleanup(&path).await.unwrap();
    assert!(target.same_revision(&snapshot.prepare_cleanup(&path).await.unwrap()));
    assert!(crate::cleanup_table(&target, 6, false, false)
        .await
        .is_err());
    let report = crate::cleanup_table(&target, 7, false, false)
        .await
        .unwrap();
    assert_eq!(report.read_version, 1);
    assert!(crate::cleanup_table(&target, 7, false, true).await.is_err());
    let mut dataset = snapshot.load_registered_table(&path).await.unwrap();
    dataset
        .append(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            None,
        )
        .await
        .unwrap();
    assert!(!target.same_revision(&snapshot.prepare_cleanup(&path).await.unwrap()));
    assert!(crate::cleanup_table(&target, 7, false, false)
        .await
        .is_err());
    assert_eq!(
        snapshot
            .load_registered_table(&path)
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
#[ignore = "requires disposable loopback MinIO; run query-runtime/tests/run_minio_scoped_scan.py"]
async fn scoped_publication_and_append_recovery_use_the_catalog_key() {
    let endpoint = std::env::var("RUSTY_LAKE_TEST_MINIO_ENDPOINT").unwrap();
    assert!(endpoint
        .strip_prefix("http://127.0.0.1:")
        .and_then(|port| port.parse::<u16>().ok())
        .is_some_and(|port| port != 0));
    let root = "s3://scope-scan-b/catalog/recovery";
    let options = |key: &str| {
        let read =
            |field: &str| std::env::var(format!("RUSTY_LAKE_TEST_MINIO_{field}_{key}")).unwrap();
        HashMap::from([
            ("aws_endpoint_url_s3".to_owned(), endpoint.clone()),
            ("aws_region".into(), "us-east-1".into()),
            ("allow_http".into(), "true".into()),
            ("virtual_hosted_style_request".into(), "false".into()),
            ("aws_access_key_id".into(), read("ACCESS_KEY")),
            ("aws_secret_access_key".into(), read("SECRET_KEY")),
        ])
    };
    let catalog = Arc::new(
        LanceCatalog::open_scoped(root, "b", options("B"))
            .await
            .unwrap(),
    );
    catalog.create_database("erica", false).await.unwrap();
    let reader = |value| {
        let batch =
            RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![value])) as _)])
                .unwrap();
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema())
    };
    catalog
        .for_database("erica")
        .await
        .unwrap()
        .create_from_reader("orders", reader(1), Default::default())
        .await
        .unwrap();
    let snapshot = catalog.scoped_snapshot().await.unwrap();
    let created = ["erica", "public", "created"].map(str::to_owned);
    let change = CatalogChange::CreateOwnedTable {
        path: created.to_vec(),
        if_not_exists: false,
        identity: super::super::NamespaceIdentity::new(super::super::NamespaceOwner::User(
            uuid::Uuid::new_v4(),
        )),
    };
    let create_intent = snapshot.prepare_create_table(&change).await.unwrap();
    assert_eq!(
        snapshot
            .committed_table_creation(&created, &create_intent)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        snapshot
            .publish_create_from_reader(
                &create_intent,
                &change,
                Box::new(reader(91)),
                Default::default()
            )
            .await
            .unwrap(),
        1
    );
    let snapshot = catalog.scoped_snapshot().await.unwrap();
    assert_eq!(
        snapshot
            .committed_table_creation(&created, &create_intent)
            .await
            .unwrap(),
        Some(1)
    );
    let created_uri = catalog
        .resolve_relative_location(&snapshot.locations[created.as_slice()])
        .unwrap();
    let storage = catalog.storage.as_ref().unwrap();
    assert_eq!(
        catalog
            .load_scoped_dataset(&created_uri, storage)
            .await
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        1
    );
    let table = ["erica", "public", "orders"].map(str::to_owned);
    let uri = catalog
        .resolve_relative_location(&snapshot.locations[table.as_slice()])
        .unwrap();
    let original = catalog.load_scoped_dataset(&uri, storage).await.unwrap();
    let mut intent = WriteIntent {
        kind: WriteKind::Dml,
        uri: uri.clone(),
        read_version: original.version_id(),
        mutation_id: uuid::Uuid::new_v4().to_string(),
        creation_transaction: original
            .read_transaction_by_version(1)
            .await
            .unwrap()
            .unwrap()
            .uuid,
    };
    assert_eq!(
        snapshot.committed_append(&table, &intent).await.unwrap(),
        None
    );
    let mut params = crate::WriteOptions::default()
        .params_with_storage(storage.options())
        .unwrap();
    params.mode = WriteMode::Append;
    let params = params.with_transaction_properties(HashMap::from([
        ("erica.mutation_id".into(), intent.mutation_id.clone()),
        ("erica.rows".into(), "1".into()),
    ]));
    Dataset::write(reader(2), &uri, Some(params)).await.unwrap();
    assert_eq!(
        snapshot.committed_append(&table, &intent).await.unwrap(),
        Some(1)
    );
    intent.creation_transaction = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        snapshot.committed_append(&table, &intent).await.unwrap(),
        None
    );
    assert_eq!(
        catalog
            .load_scoped_dataset(&uri, storage)
            .await
            .unwrap()
            .version_id(),
        2
    );
}

/// A pending scoped table write whose writer is gone can be settled only from
/// its single manifest slot: a fence there, or another transaction there,
/// proves it can never publish. Its own publication is never fenced.
#[tokio::test]
async fn scoped_fence_settles_only_unpublishable_writes() {
    let temp = tempfile::tempdir().unwrap();
    let catalog = Arc::new(
        LanceCatalog::open_scoped(temp.path().to_str().unwrap(), "a", HashMap::new())
            .await
            .unwrap(),
    );
    catalog.create_database("example", false).await.unwrap();
    let reader = |value| {
        let batch =
            RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![value])) as _)])
                .unwrap();
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema())
    };
    catalog
        .for_database("example")
        .await
        .unwrap()
        .create_from_reader("orders", reader(1), Default::default())
        .await
        .unwrap();
    let snapshot = catalog.scoped_snapshot().await.unwrap();
    let path = ["example", "public", "orders"].map(str::to_owned);
    let storage = catalog.storage.as_ref().unwrap();
    let uri = catalog
        .resolve_relative_location(&snapshot.locations[path.as_slice()])
        .unwrap();
    let version = || async {
        catalog
            .load_scoped_dataset(&uri, storage)
            .await
            .unwrap()
            .version_id()
    };
    let (snapshot_ref, path_ref) = (&snapshot, &path);
    let intent = |read_version| async move {
        let (_, mut intent) = snapshot_ref.prepare_append(path_ref).await.unwrap();
        intent.read_version = read_version;
        intent.mutation_id = uuid::Uuid::new_v4().to_string();
        intent
    };
    let publish = |mutation: Option<&str>| {
        let mut params = crate::WriteOptions::default()
            .params_with_storage(storage.options())
            .unwrap();
        params.mode = WriteMode::Append;
        let properties = match mutation {
            Some(id) => HashMap::from([
                ("erica.mutation_id".into(), id.to_owned()),
                ("erica.rows".into(), "1".into()),
            ]),
            None => HashMap::new(),
        };
        let params = params.with_transaction_properties(properties);
        let uri = uri.clone();
        async move { Dataset::write(reader(2), &uri, Some(params)).await.unwrap() }
    };

    // Never published: the fence claims the slot and the write is fenced.
    let lost = intent(1).await;
    assert_eq!(
        snapshot.fence_table_write(&path, &lost).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(version().await, 2);
    // Repeating it reads the fence; it does not add another version.
    assert_eq!(
        snapshot.fence_table_write(&path, &lost).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(version().await, 2);
    assert_eq!(snapshot.committed_append(&path, &lost).await.unwrap(), None);

    // Published: its own commit is never fenced.
    let published = intent(2).await;
    publish(Some(&published.mutation_id)).await;
    assert_eq!(
        snapshot.fence_table_write(&path, &published).await.unwrap(),
        WriteResolution::Unresolved
    );
    assert_eq!(
        snapshot.committed_append(&path, &published).await.unwrap(),
        Some(1)
    );
    assert_eq!(version().await, 3);

    // Another transaction holds the only slot this write could use.
    let displaced = intent(3).await;
    publish(None).await;
    assert_eq!(
        snapshot.fence_table_write(&path, &displaced).await.unwrap(),
        WriteResolution::Fenced
    );
    assert_eq!(version().await, 4);

    // A replaced table or a non-table write is never settled.
    let mut replaced = intent(4).await;
    replaced.creation_transaction = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        snapshot.fence_table_write(&path, &replaced).await.unwrap(),
        WriteResolution::Unresolved
    );
    let mut catalog_write = intent(4).await;
    catalog_write.kind = WriteKind::Catalog;
    assert_eq!(
        snapshot
            .fence_table_write(&path, &catalog_write)
            .await
            .unwrap(),
        WriteResolution::Unresolved
    );
    assert_eq!(version().await, 4);
}
