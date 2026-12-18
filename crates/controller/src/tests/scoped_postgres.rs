//! Use a fresh, disposable database. No pre-existing schema may be reused.
use super::*;
use crate::{control::scoped_postgres::Owner, tests::postgres_tests::admin};
use anyhow::Context;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database named scoped_journal_test_..."]
async fn scoped_postgres_owner_loss_isolation_and_exact_recovery() -> anyhow::Result<()> {
    assert!(crate::tests::postgres_tests::database().starts_with("scoped_journal_test_"));
    let supervisor = admin().await;
    supervisor.batch_execute(crate::SCOPED_JOURNAL_SQL).await?;
    let client = admin().await;
    let pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let first = Owner::claim(client).await?;
    assert!(Owner::claim(admin().await).await.is_err());

    let (_a, publisher) = fixture().await;
    let (_b, second) = fixture().await;
    let a = Arc::new(
        lance::LanceCatalog::open_scoped(publisher.root(), "a", Default::default()).await?,
    );
    let b =
        Arc::new(lance::LanceCatalog::open_scoped(second.root(), "b", Default::default()).await?);
    let ga = a.scoped_snapshot().await?.generation().to_owned();
    let gb = b.scoped_snapshot().await?.generation().to_owned();
    let (aid, bid) = (Uuid::new_v4(), Uuid::new_v4());
    let ja = first.bind(aid, "a", a.clone(), ga.clone()).await?;
    let jb = first.bind(bid, "b", b.clone(), gb.clone()).await?;
    let key = ["erica".into(), "public".into(), "docs".into()];
    let sql = "INSERT INTO docs VALUES (1),(2)";
    let request = Uuid::new_v4().to_string();
    let actor = Uuid::new_v4().to_string();
    let (plan, ia) = prepared(&publisher, sql).await;
    let (_, ib) = prepared(&second, sql).await;
    assert!(ia
        .uri
        .trim_start_matches("file://")
        .starts_with(a.root().trim_start_matches("file://")));
    let op = ja
        .begin_request(
            key.clone(),
            sql,
            ia.clone(),
            Some(request.clone()),
            Some(actor.clone()),
        )
        .await
        .context("first intent")?;
    let pending = jb
        .begin_request(
            key.clone(),
            sql,
            ib,
            Some(request.clone()),
            Some(actor.clone()),
        )
        .await
        .context("second intent")?;
    assert!(ja.admit(&key).await.is_err());
    assert!(ja.admit_namespace_change().await.is_err());
    assert_eq!(ja.operation(&op.id).await?.state, "pending");
    assert_eq!(
        jb.operation(&op.id).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    assert!(jb.recover(&op.id).await.is_err());
    assert_eq!(
        jb.pending_scoped_operations().await?.entries[0].id,
        pending.id
    );
    // Simulate publication followed by loss of the frontend before it records the receipt.
    session(&publisher)
        .await
        .execute_logical_plan(codec_roundtrip(plan))
        .await?
        .collect()
        .await?;
    let version = publisher.table("docs").await?.version();
    supervisor
        .query_one("SELECT pg_terminate_backend($1, 5000)", &[&pid])
        .await?;
    assert!(ja.committed(&op.id, 2).await.is_err());
    assert!(ja.pending_scoped_operations().await.is_err());
    let next = Owner::claim_with_timeout(admin().await, std::time::Duration::from_secs(1)).await?;
    assert!(next.bind(aid, "a", b.clone(), gb.clone()).await.is_err());
    assert!(next
        .bind(aid, "a", a.clone(), Uuid::new_v4().to_string())
        .await
        .is_err());
    assert!(next
        .bind(aid, "other", a.clone(), ga.clone())
        .await
        .is_err());
    assert!(next
        .bind(Uuid::new_v4(), "a", a.clone(), ga.clone())
        .await
        .is_err());
    let ja = next.bind(aid, "a", a, ga).await?;
    let jb = next.bind(bid, "b", b, gb).await?;
    ja.reconcile(None).await.context("find published commit")?;
    jb.reconcile(None).await?;
    let receipt = ja.operation(&op.id).await?;
    assert_eq!(receipt.state, "committed");
    assert_eq!(receipt.rows, Some(2));
    assert_eq!(
        ja.request_result(&request, sql, Some(&key), Some(&actor))
            .await?,
        Some(2)
    );
    assert!(ja
        .request_result(&request, sql, Some(&key), Some("wrong"))
        .await
        .is_err());
    assert!(ja
        .request_result(&request, "other", Some(&key), Some(&actor))
        .await
        .is_err());
    assert!(ja
        .begin_request(
            key.clone(),
            sql,
            ia,
            Some(request.clone()),
            Some(actor.clone())
        )
        .await
        .is_err());
    assert!(ja.committed(&op.id, 1).await.is_err());
    // A grant to write a receipt must never allow editing a terminal outcome or its original SQL.
    for field in ["rows", "sql"] {
        assert!(supervisor.execute("UPDATE warehouse_journal.operations SET payload=jsonb_set(payload, ARRAY[$1::text], '0'::jsonb) WHERE warehouse_uuid=$2", &[&field, &aid]).await.is_err());
    }
    assert!(supervisor.execute("UPDATE warehouse_journal.operations SET payload=jsonb_set(payload, '{sql}', '\"different\"') WHERE warehouse_uuid=$1", &[&bid]).await.is_err());
    assert!(ja.pending_scoped_operations().await?.entries.is_empty());
    assert!(jb
        .request_result(&request, sql, Some(&key), Some(&actor))
        .await
        .is_err());
    assert!(jb.recover(&pending.id).await.is_err());
    assert!(jb.admit(&key).await.is_err());
    assert_eq!(publisher.table("docs").await?.version(), version);
    assert_eq!(second.table("docs").await?.version(), 1);

    // Block a COMMIT after the INSERT. A transport deadline, shorter than the
    // database timeout, must retire this session for every warehouse. A late
    // commit can leave an intent but must never authorize execution.
    supervisor
        .batch_execute(
            "
        SELECT pg_advisory_lock(424242);
        CREATE FUNCTION warehouse_journal.stall() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(424242); RETURN NEW; END $$;
        CREATE CONSTRAINT TRIGGER stall AFTER INSERT ON warehouse_journal.operations
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION warehouse_journal.stall();",
        )
        .await?;
    let (_, intent) = prepared(&publisher, sql).await;
    let request = Uuid::new_v4().to_string();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        ja.begin_request(key, sql, intent, Some(request.clone()), Some(actor)),
    )
    .await?;
    assert_eq!(result.unwrap_err().code(), tonic::Code::Unavailable);
    supervisor
        .batch_execute(
            "SELECT pg_advisory_unlock(424242); DROP TRIGGER stall ON warehouse_journal.operations",
        )
        .await?;
    assert!(jb.pending_scoped_operations().await.is_err());
    let state: String = supervisor.query_one("SELECT state FROM warehouse_journal.operations WHERE warehouse_uuid=$1 AND request_id=$2", &[&aid, &request]).await?.get(0);
    assert_eq!(state, "pending");
    assert_eq!(publisher.table("docs").await?.version(), version);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database named scoped_journal_test_..."]
async fn standby_waits_points_to_the_owner_and_takes_over() -> anyhow::Result<()> {
    use crate::control::scoped_postgres::{Ownership, Writer};
    assert!(crate::tests::postgres_tests::database().starts_with("scoped_journal_test_"));
    let supervisor = admin().await;
    supervisor.batch_execute(crate::SCOPED_JOURNAL_SQL).await?;
    let epoch = async || -> anyhow::Result<(i64, Option<String>)> {
        let row = supervisor
            .query_one("SELECT epoch, address FROM warehouse_journal.owner", &[])
            .await?;
        Ok((row.get(0), row.get(1)))
    };

    // An installation from before forwarding upgrades by adding the column.
    supervisor
        .batch_execute("ALTER TABLE warehouse_journal.owner DROP COLUMN address")
        .await?;
    assert!(Ownership::standby(admin().await, "https://a:1".into())
        .await
        .is_err());
    let single = Ownership::claim(admin().await).await?;
    let row = supervisor
        .query_one("SELECT epoch FROM warehouse_journal.owner", &[])
        .await?;
    assert_eq!(row.get::<_, i64>(0), 1);
    drop(single);
    // The released session ends asynchronously.
    tokio::time::timeout(Duration::from_secs(10), async {
        while supervisor
            .query_one(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND objid = 1)",
                &[],
            )
            .await
            .is_ok_and(|row| row.get(0))
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    supervisor
        .batch_execute("ALTER TABLE warehouse_journal.owner ADD COLUMN address text")
        .await?;

    let client = admin().await;
    let pid: i32 = client
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    let first = Ownership::standby(client, "https://a:1".into()).await?;
    assert!(first.owner().is_some());
    assert!(matches!(first.writer().await?, Writer::Local));
    assert_eq!(epoch().await?, (2, Some("https://a:1".into())));
    let second = Ownership::standby(admin().await, "https://b:2".into()).await?;
    assert!(second.owner().is_none());
    assert!(matches!(second.writer().await?, Writer::Remote(a) if a == "https://a:1"));
    assert!(Ownership::claim(admin().await).await.is_err());

    // When the owner's session ends, it stops and the standby takes over.
    supervisor
        .execute("SELECT pg_terminate_backend($1)", &[&pid])
        .await?;
    assert!(tokio::time::timeout(Duration::from_secs(10), first.run())
        .await?
        .is_err());
    let standby = second.clone();
    let running = tokio::spawn(async move { standby.run().await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while second.owner().is_none() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    assert!(matches!(second.writer().await?, Writer::Local));
    assert_eq!(epoch().await?, (3, Some("https://b:2".into())));
    assert!(!running.is_finished());
    running.abort();
    Ok(())
}
