//! A started write finishes or is settled when its client, the forwarding
//! frontend or the journal owner goes away, and a retry with the same request
//! ID gets the recorded answer. Namespace changes keep working afterwards.
use super::{
    shared_sessions::SharedSessions,
    write_forwarding::{free_port, postgres, Frontend},
    *,
};
use controller::SessionStore;

const READ: &str = "SELECT value FROM erica.public.orders ORDER BY value";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires OpenSSL, Ballista services, a fresh PostgreSQL database scoped_journal_test_..., \
            the recovery-test-hooks feature and ERICA_INDEX_TEST_CONTROL set to an empty directory"]
async fn writes_finish_or_settle_when_clients_and_owners_go_away() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(180), check()).await?
}

/// Holds the next executor commit to one table before it publishes.
struct Gate {
    dir: PathBuf,
    uri: String,
}

impl Gate {
    fn arm(&self) -> Result<()> {
        for file in ["release", "arrived-0"] {
            let _ = std::fs::remove_file(self.dir.join(file));
        }
        let arm = serde_json::json!([{ "uri": self.uri, "mode": "before" }]);
        std::fs::write(self.dir.join("arm.json"), serde_json::to_vec(&arm)?)?;
        Ok(())
    }

    /// Wait until a commit is held; later commits and fences pass freely.
    async fn held(&self) -> Result<()> {
        while !self.dir.join("arrived-0").exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        std::fs::remove_file(self.dir.join("arm.json"))?;
        Ok(())
    }

    fn release(&self) -> Result<()> {
        Ok(std::fs::write(self.dir.join("release"), b"")?)
    }
}

fn insert(value: i64) -> String {
    format!("INSERT INTO erica.public.orders VALUES ({value})")
}

fn insert_through(
    mut client: Client,
    value: i64,
) -> tokio::task::JoinHandle<Result<i64, FlightError>> {
    tokio::spawn(async move { client.execute_update(insert(value), None).await })
}

async fn check() -> Result<()> {
    let dir = PathBuf::from(
        std::env::var("ERICA_INDEX_TEST_CONTROL").context("set ERICA_INDEX_TEST_CONTROL")?,
    );
    let supervisor = postgres().await?;
    supervisor
        .batch_execute(controller::SCOPED_JOURNAL_SQL)
        .await?;
    supervisor
        .batch_execute(controller::SCOPED_JOURNAL_FENCING_SQL)
        .await?;
    let root = tempfile::tempdir()?;
    let path = root.path().join("a");
    let (catalog, ..) = seed_orders(&path, "a", 41, ALICE_ID).await?;
    let execution = ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([
        ("a", path),
        ("unused", root.path().join("unused")),
    ]));
    let (mut services, scheduler_port) = cluster(root.path(), execution.clone()).await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let store: Arc<dyn SessionStore> = Arc::new(SharedSessions::default());
    let frontend = Frontend {
        tls: &tls,
        ca: &ca,
        scheduler_port,
        execution: &execution,
        store: &store,
        warehouse: Uuid::new_v4(),
        catalog: &catalog,
    };
    let (mut endpoints, mut addresses, mut stops) = (Vec::new(), Vec::new(), Vec::new());
    let mut serving = Vec::new();
    for _ in 0..4 {
        let port = free_port()?;
        let server = frontend.start(postgres().await?, port).await?;
        endpoints.push(endpoint(&server, ca.clone())?);
        addresses.push(format!("https://localhost:{port}"));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        stops.push(Some(stop));
        serving.push(services.spawn(server.serve(async {
            let _ = stopped.await;
        })));
    }
    let owner = async || -> Result<usize> {
        let address: Option<String> = supervisor
            .query_one("SELECT address FROM warehouse_journal.owner", &[])
            .await?
            .get(0);
        addresses
            .iter()
            .position(|a| Some(a) == address.as_ref())
            .context("journal owner")
    };
    let pending = async || -> Result<i64> {
        Ok(supervisor
            .query_one(
                "SELECT count(*) FROM warehouse_journal.operations WHERE state = 'pending'",
                &[],
            )
            .await?
            .get(0))
    };
    assert_eq!(owner().await?, 0);

    let mut alice = Client::new(endpoints[1].connect().await?);
    alice.set_header(WAREHOUSE_HEADER, "a");
    alice.handshake("alias", "accepted").await?;
    let token = alice.token().context("missing token")?.clone();
    let client = async |frontend: usize, request: &str| -> Result<Client> {
        let mut client = Client::new(endpoints[frontend].connect().await?);
        client.set_token(token.clone());
        client.set_header("erica-request-id", request.to_owned());
        Ok(client)
    };
    assert_eq!(alice.execute_update(insert(42), None).await?, 1);
    let uri: String = supervisor
        .query_one(
            "SELECT payload->'intent'->>'uri' FROM warehouse_journal.operations LIMIT 1",
            &[],
        )
        .await?
        .get(0);
    let gate = Gate { dir, uri };

    // 1. The client disconnects mid-write; the forwarded write still finishes.
    // A retry elsewhere waits for it and returns its recorded result.
    gate.arm()?;
    let request = Uuid::new_v4().to_string();
    let mut writer = client(1, &request).await?;
    let write = tokio::spawn(async move { writer.execute_update(insert(43), None).await });
    gate.held().await?;
    write.abort();
    let _ = write.await;
    let mut retry = client(2, &request).await?;
    let retried = tokio::spawn(async move { retry.execute_update(insert(43), None).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !retried.is_finished(),
        "the retry waits for the running write"
    );
    gate.release()?;
    assert_eq!(retried.await??, 1);
    assert_eq!(values_for_sql(&mut alice, READ).await?, [41, 42, 43]);
    assert_eq!(pending().await?, 0);

    // 2. The owner gets SIGTERM during a forwarded write, while another write
    // still waits for the table. It refuses new writes, finishes both, then
    // hands over ownership. Writes sent to the standbys meanwhile wait for the
    // next owner, also on the standby that becomes it. No client has to retry.
    gate.arm()?;
    let request = Uuid::new_v4().to_string();
    let mut accepted = vec![insert_through(client(1, &request).await?, 44)];
    gate.held().await?;
    let id = || Uuid::new_v4().to_string();
    accepted.push(insert_through(client(0, &id()).await?, 45));
    // Nothing outside the owner shows a queued write; give it ample time.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let _ = stops[0].take().context("stop")?.send(());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut late = client(0, &id()).await?;
    expect_code(
        late.execute_update(insert(0), None).await,
        Code::Unavailable,
    )?;
    for standby in 1..4 {
        accepted.push(insert_through(
            client(standby, &id()).await?,
            45 + standby as i64,
        ));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(owner().await?, 0, "ownership is held while draining");
    gate.release()?;
    for write in accepted {
        assert_eq!(write.await??, 1);
    }
    let next = owner().await?;
    assert_ne!(next, 0, "another frontend took over");
    let mut standbys = (1..4).filter(|frontend| *frontend != next);
    let (forwarder, other) = (standbys.next().unwrap(), standbys.next().unwrap());
    let mut retry = client(other, &request).await?;
    assert_eq!(retry.execute_update(insert(44), None).await?, 1);
    let written: Vec<i64> = (41..=48).collect();
    assert_eq!(values_for_sql(&mut alice, READ).await?, written);
    assert_eq!(pending().await?, 0);
    // Only `other` survives the steps below.
    let mut alice = client(other, &id()).await?;

    // 3. A standby gets SIGTERM while it forwards a write. It keeps serving
    // until its client has the answer, longer than it waits for connections.
    gate.arm()?;
    let write = insert_through(client(forwarder, &id()).await?, 49);
    gate.held().await?;
    let _ = stops[forwarder].take().context("stop")?.send(());
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(
        !serving[forwarder].is_finished(),
        "a stopping standby waits for the write it forwards"
    );
    gate.release()?;
    assert_eq!(write.await??, 1);

    // 4. The owner dies during a forwarded write: its database session ends
    // while the commit is held. The next owner fences the unpublished write.
    gate.arm()?;
    let request = Uuid::new_v4().to_string();
    let mut writer = client(other, &request).await?;
    let write = tokio::spawn(async move { writer.execute_update(insert(50), None).await });
    gate.held().await?;
    let pid: i32 = supervisor
        .query_one(
            "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND objid = 1 AND granted",
            &[],
        )
        .await?
        .get(0);
    supervisor
        .execute("SELECT pg_terminate_backend($1)", &[&pid])
        .await?;
    let mut retry = client(other, &request).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let answer = loop {
        match retry.execute_update(insert(50), None).await {
            Err(FlightError::Tonic(status))
                if status.code() == Code::Unavailable && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(500)).await
            }
            answer => break answer,
        }
    };
    expect_code(answer, Code::Aborted)?;
    assert_eq!(owner().await?, other);
    assert_eq!(pending().await?, 0);
    // The held commit can no longer publish.
    gate.release()?;
    assert!(write.await?.is_err());
    expect_code(retry.execute_update(insert(50), None).await, Code::Aborted)?;
    assert_eq!(
        values_for_sql(&mut alice, READ).await?,
        (41..=49).collect::<Vec<_>>()
    );

    // Writes and namespace changes work again.
    let mut writer = client(other, &Uuid::new_v4().to_string()).await?;
    assert_eq!(writer.execute_update(insert(51), None).await?, 1);
    let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![1])) as _)])?;
    let ingest = CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_not_exist: TableNotExistOption::Create as i32,
            if_exists: TableExistsOption::Fail as i32,
        }),
        table: "after_failover".into(),
        catalog: Some("erica".into()),
        schema: Some("public".into()),
        ..Default::default()
    };
    assert_eq!(
        alice
            .execute_ingest(ingest, stream::iter([Ok(batch)]))
            .await?,
        1
    );
    assert_eq!(
        values_for_sql(&mut alice, READ).await?,
        (41..=49).chain([51]).collect::<Vec<_>>()
    );
    services.abort_all();
    Ok(())
}
