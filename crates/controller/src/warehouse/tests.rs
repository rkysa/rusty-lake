use std::{future, sync::Arc};

use lance::{LanceCatalog, WriteIntent, WriteKind};
use tonic::{metadata::MetadataMap, Code};
use uuid::Uuid;

use super::{journals::ScopedJournals, ScopedWarehouses, WAREHOUSE_HEADER};
use crate::control::Journal;

#[tokio::test]
async fn scoped_journals_isolate_request_replay_and_survive_restart() -> anyhow::Result<()> {
    check_scoped_journal_replay(false).await
}

#[tokio::test]
async fn late_journals_isolate_request_replay_and_survive_restart() -> anyhow::Result<()> {
    check_scoped_journal_replay(true).await
}

async fn check_scoped_journal_replay(late: bool) -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let state = temp.path().join("state");
    let id = Uuid::new_v4();
    let mut roots = Vec::new();
    for warehouse in ["acme", "beta"] {
        let root = temp.path().join(warehouse);
        std::fs::create_dir(&root)?;
        roots.push(Arc::new(
            LanceCatalog::open_scoped(root.to_str().unwrap(), warehouse, Default::default())
                .await?,
        ));
    }
    let mut requested = MetadataMap::new();
    let principal: Arc<str> = "alice".into();
    let setup = || {
        let [acme, beta] = [roots[0].clone(), roots[1].clone()];
        let state = &state;
        async move {
            let journals = if late {
                let state = state.to_owned();
                ScopedJournals::open(Vec::new())
                    .await?
                    .with_directory_resolver(Some(Box::new(move |id, _| {
                        Ok(matches!(id, "acme" | "beta").then(|| state.join(id)))
                    })))
            } else {
                ScopedJournals::open(vec![
                    ("acme".into(), acme.clone(), state.join("acme")),
                    ("beta".into(), beta.clone(), state.join("beta")),
                ])
                .await?
            };
            Ok::<_, anyhow::Error>(ScopedWarehouses::new(
                move |_, name| {
                    let catalog = match name.as_str() {
                        "acme" => acme.clone(),
                        "beta" | "unregistered" => beta.clone(),
                        _ => return future::ready(Ok(None)),
                    };
                    future::ready(Ok(Some((catalog, id))))
                },
                |_, _| future::ready(Ok(None)),
                journals,
            ))
        }
    };
    let key = ["erica".into(), "public".into(), "orders".into()];
    let sql = "INSERT INTO erica.public.orders VALUES (7)";
    let request_id = "24bfe5ae-40b3-4a44-a3ff-987a42640bd7";
    let owner = id.to_string();
    let intent = |catalog: &LanceCatalog| WriteIntent {
        kind: WriteKind::Dml,
        uri: format!("{}/orders.lance", catalog.root()),
        read_version: 1,
        mutation_id: Uuid::new_v4().to_string(),
        creation_transaction: Uuid::new_v4().to_string(),
    };
    let mut operations = Vec::new();
    for restart in [false, true] {
        let warehouses = setup().await?;
        for (index, (name, affected)) in [("acme", 41), ("beta", 73)].into_iter().enumerate() {
            requested.insert(WAREHOUSE_HEADER, name.parse()?);
            let binding = warehouses
                .select(&requested, principal.clone(), None)
                .await?;
            let journal = &binding.write_state.as_ref().unwrap().journal;
            if !restart {
                assert!(journal.operations().await?.is_empty());
                assert_eq!(
                    journal
                        .request_result(request_id, sql, Some(&key), Some(&owner))
                        .await?,
                    None
                );
                let op = journal
                    .begin_request(
                        key.clone(),
                        sql,
                        intent(&binding.catalog),
                        Some(request_id.into()),
                        Some(owner.clone()),
                    )
                    .await?;
                journal.committed(&op.id, affected).await?;
                operations.push(op.id);
            }
            assert_eq!(
                journal
                    .request_result(request_id, sql, Some(&key), Some(&owner))
                    .await?,
                Some(affected)
            );
            assert_eq!(
                journal
                    .operations()
                    .await?
                    .iter()
                    .map(|op| op.id.as_str())
                    .collect::<Vec<_>>(),
                [operations[index].as_str()]
            );
        }
        requested.insert(WAREHOUSE_HEADER, "unregistered".parse()?);
        assert!(warehouses
            .select(&requested, principal.clone(), None)
            .await?
            .write_state
            .is_none());
        for (index, name) in ["acme", "beta"].into_iter().enumerate() {
            requested.insert(WAREHOUSE_HEADER, name.parse()?);
            let binding = warehouses
                .select(&requested, principal.clone(), None)
                .await?;
            let journal = &binding.write_state.as_ref().unwrap().journal;
            assert_eq!(
                journal
                    .recover(&operations[1 - index])
                    .await
                    .unwrap_err()
                    .code(),
                Code::NotFound
            );
        }
    }
    assert!(
        ScopedJournals::open(vec![("beta".into(), roots[1].clone(), state.join("acme"))])
            .await
            .is_err()
    );
    assert!(ScopedJournals::open(vec![(
        "renamed".into(),
        roots[0].clone(),
        state.join("acme")
    )])
    .await
    .is_err());
    assert!(Journal::open(&state.join("acme"), roots[0].root()).is_err());
    let root = roots[0].root();
    std::fs::rename(root, temp.path().join("previous-acme"))?;
    std::fs::create_dir(root)?;
    let replacement = Arc::new(LanceCatalog::open_scoped(root, "acme", Default::default()).await?);
    assert!(
        ScopedJournals::open(vec![("acme".into(), replacement, state.join("acme"))])
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn late_journal_is_shared_but_cannot_be_rebound() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let a_root = temp.path().join("a");
    let b_root = temp.path().join("b");
    for root in [&a_root, &b_root] {
        std::fs::create_dir(root)?;
    }
    let make_catalog = |root, id| async move {
        LanceCatalog::open_scoped(root, id, Default::default())
            .await
            .map(Arc::new)
    };
    let a = make_catalog(a_root.to_str().unwrap(), "a").await?;
    let b = make_catalog(b_root.to_str().unwrap(), "b").await?;
    let same_root = make_catalog(a_root.to_str().unwrap(), "renamed").await?;
    let state = temp.path().join("state");
    let directory = state.clone();
    let journals = ScopedJournals::open(vec![])
        .await?
        .with_directory_resolver(Some(Box::new(move |id, _| {
            Ok(Some(directory.join(if id == "occupied" {
                "a"
            } else {
                id
            })))
        })));
    let (first, concurrent) = tokio::join!(journals.select("a", &a), journals.select("a", &a));
    assert!(Arc::ptr_eq(&first?.unwrap(), &concurrent?.unwrap()));
    assert!(journals.select("a", &same_root).await.is_err());
    assert!(journals.select("a", &b).await.is_err());
    assert!(journals.select("renamed", &same_root).await.is_err());
    assert!(!state.join("renamed").exists());
    assert!(journals.select("occupied", &b).await.is_err());
    assert!(journals.select("b", &b).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn selected_catalog_cannot_inherit_another_catalogs_journal() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let mut roots = Vec::new();
    for scope in ["a", "b"] {
        let root = temp.path().join(scope);
        std::fs::create_dir(&root)?;
        roots.push(Arc::new(
            LanceCatalog::open_scoped(root.to_str().unwrap(), scope, Default::default()).await?,
        ));
    }
    let journals = ScopedJournals::open(vec![(
        "acme".into(),
        roots[0].clone(),
        temp.path().join("journal"),
    )])
    .await?;
    let other = roots[1].clone();
    let warehouses = ScopedWarehouses::new(
        move |_, _| future::ready(Ok(Some((other.clone(), Uuid::nil())))),
        |_, _| future::ready(Ok(None)),
        journals,
    );
    let mut metadata = MetadataMap::new();
    metadata.insert(WAREHOUSE_HEADER, "acme".parse()?);
    let error = warehouses
        .select(&metadata, "alice".into(), None)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), Code::Unavailable);
    Ok(())
}

#[tokio::test]
async fn scoped_pending_operation_stays_blocked_after_restart() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("warehouse");
    std::fs::create_dir(&root)?;
    let catalog = Arc::new(
        LanceCatalog::open_scoped(root.to_str().unwrap(), "acme", Default::default()).await?,
    );
    let generation = catalog.scoped_snapshot().await?.generation().to_owned();
    let open = || {
        Journal::open_scoped(
            &temp.path().join("journal"),
            catalog.clone(),
            "acme".into(),
            generation.clone(),
        )
    };
    let key = ["erica".into(), "public".into(), "orders".into()];
    let first = open()?;
    let pending = first.begin(
        key.clone(),
        "INSERT INTO erica.public.orders VALUES (7)",
        WriteIntent {
            kind: WriteKind::Dml,
            uri: "/warehouse/orders.lance".into(),
            read_version: 1,
            mutation_id: Uuid::new_v4().to_string(),
            creation_transaction: Uuid::new_v4().to_string(),
        },
    )?;
    drop(first);
    let restarted = open()?;
    let error = restarted.recover(&pending.id).await.unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    assert_eq!(
        error.message(),
        "Recovery has no conclusive evidence; barrier retained"
    );
    assert_eq!(
        restarted.admit(&key).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(restarted.operations()?[0].state, "pending");
    Ok(())
}
