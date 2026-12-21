//! Two frontends share PostgreSQL journals: the standby forwards writes to
//! the owner and takes over when the owner's database session ends.
use super::{shared_sessions::SharedSessions, *};
use controller::SessionStore;

const READ: &str = "SELECT value FROM erica.public.orders ORDER BY value";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires OpenSSL, Ballista services and a fresh PostgreSQL database scoped_journal_test_..."]
async fn standby_forwards_writes_and_takes_over() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(90), check()).await?
}

pub(super) async fn postgres() -> Result<tokio_postgres::Client> {
    let database = std::env::var("ERICA_TEST_CONTROL_DATABASE")?;
    ensure!(database.starts_with("scoped_journal_test_"));
    let mut config = tokio_postgres::Config::new();
    config
        .host(std::env::var("PG_HOST")?)
        .port(std::env::var("PG_PORT")?.parse()?)
        .user(std::env::var("PG_USER")?)
        .password(std::env::var("PG_PASSWORD")?)
        .dbname(database);
    let (client, connection) = config.connect(tokio_postgres::NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// One of several frontends sharing PostgreSQL journals, sessions and a catalog.
pub(super) struct Frontend<'a> {
    pub tls: &'a FrontendTls,
    pub ca: &'a [u8],
    pub scheduler_port: u16,
    pub execution: &'a ExecutionExtensions,
    pub store: &'a Arc<dyn SessionStore>,
    pub warehouse: Uuid,
    pub catalog: &'a Arc<LanceCatalog>,
}

impl Frontend<'_> {
    /// Start a frontend with its own journal session, forwarding to the owner.
    pub async fn start(&self, client: tokio_postgres::Client, port: u16) -> Result<FrontendServer> {
        let warehouse = self.warehouse;
        let mut config = ScopedReadConfig::new_with_identity_provider(
            FrontendTls {
                cert: self.tls.cert.clone(),
                key: self.tls.key.clone(),
            },
            TestIdentity,
        )
        .with_shared_sessions(self.store.clone())
        .with_postgres_write_journals(client, move |_, _| Ok(warehouse))
        .with_insert_values()
        .with_prepared_updates()
        .with_create_ingest(64 * 1024)
        .with_write_forwarding(format!("https://localhost:{port}"), self.ca.to_vec());
        config.scheduler = format!("df://127.0.0.1:{}", self.scheduler_port);
        config.flight_bind = ([127, 0, 0, 1], port).into();
        let catalog = self.catalog.clone();
        FrontendServer::start_scoped_reads(
            config,
            self.execution.clone(),
            move |caller: ExtensionCaller, requested: String| {
                let id = match caller.principal() {
                    Some(p) if p == format!("account:{ALICE_ID}") => Some(ALICE_ID),
                    Some(p) if p == format!("account:{BOB_ID}") => Some(BOB_ID),
                    _ => None,
                };
                let result = id
                    .filter(|_| requested == "a")
                    .map(|id| (catalog.clone(), id));
                async move { Ok(result) }
            },
            |caller: ExtensionCaller, _| {
                let id = if caller.principal() == Some(&format!("account:{BOB_ID}")) {
                    BOB_ID
                } else {
                    ALICE_ID
                };
                async move { Ok(Some(ScopedReadAccess::new(id))) }
            },
        )
        .await
    }
}

pub(super) fn free_port() -> Result<u16> {
    Ok(TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port())
}

async fn check() -> Result<()> {
    let supervisor = postgres().await?;
    supervisor
        .batch_execute(controller::SCOPED_JOURNAL_SQL)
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
    // Forwarding needs sessions that every frontend can resolve.
    let mut config = ScopedReadConfig::new_with_identity_provider(
        FrontendTls {
            cert: tls.cert.clone(),
            key: tls.key.clone(),
        },
        TestIdentity,
    )
    .with_postgres_write_journals(postgres().await?, |_, _| Ok(Uuid::new_v4()))
    .with_write_forwarding("https://localhost:1", ca.clone());
    config.scheduler = format!("df://127.0.0.1:{scheduler_port}");
    let error = FrontendServer::start_scoped_reads(
        config,
        execution.clone(),
        |_, _| async { Ok(None) },
        |_, _| async { Ok(None) },
    )
    .await
    .err()
    .context("forwarding without shared sessions must fail")?;
    assert!(error.to_string().contains("shared sessions"));
    let store: Arc<dyn SessionStore> = Arc::new(SharedSessions::default());
    let warehouse = Uuid::new_v4();
    let mut endpoints = Vec::new();
    let mut owner_pid = 0;
    let mut addresses = Vec::new();
    for i in 0..2 {
        let client = postgres().await?;
        if i == 0 {
            owner_pid = client
                .query_one("SELECT pg_backend_pid()", &[])
                .await?
                .get(0);
        }
        let port = free_port()?;
        let address = format!("https://localhost:{port}");
        addresses.push(address.clone());
        let frontend = Frontend {
            tls: &tls,
            ca: &ca,
            scheduler_port,
            execution: &execution,
            store: &store,
            warehouse,
            catalog: &catalog,
        }
        .start(client, port)
        .await?;
        endpoints.push(endpoint(&frontend, ca.clone())?);
        services.spawn(frontend.serve(std::future::pending()));
    }
    let recorded: Option<String> = supervisor
        .query_one("SELECT address FROM warehouse_journal.owner", &[])
        .await?
        .get(0);
    assert_eq!(recorded.as_deref(), Some(addresses[0].as_str()));

    // Sign in on the standby. Writes run on the owner; reads stay local.
    let mut standby = Client::new(endpoints[1].connect().await?);
    standby.set_header(WAREHOUSE_HEADER, "a");
    standby.handshake("alias", "accepted").await?;
    assert_eq!(
        standby
            .execute_update("INSERT INTO erica.public.orders VALUES (42)".into(), None)
            .await?,
        1
    );
    assert_eq!(values_for_sql(&mut standby, READ).await?, [41, 42]);

    // An exact retry with the same request ID runs once.
    let mut retried = Client::new(endpoints[1].connect().await?);
    retried.set_token(standby.token().context("missing token")?.clone());
    retried.set_header("erica-request-id", Uuid::new_v4().to_string());
    for _ in 0..2 {
        let sql = "INSERT INTO erica.public.orders VALUES (43)";
        assert_eq!(retried.execute_update(sql.into(), None).await?, 1);
    }
    let mut prepared = standby
        .prepare("INSERT INTO erica.public.orders VALUES (44)".into(), None)
        .await?;
    assert_eq!(prepared.execute_update().await?, 1);
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![45, 46])) as _)])?;
    let ingest = CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_not_exist: TableNotExistOption::Create as i32,
            if_exists: TableExistsOption::Fail as i32,
        }),
        table: "incoming".into(),
        catalog: Some("erica".into()),
        schema: Some("public".into()),
        ..Default::default()
    };
    assert_eq!(
        standby
            .execute_ingest(ingest, stream::iter([Ok(batch)]))
            .await?,
        2
    );
    assert_eq!(values_for_sql(&mut standby, READ).await?, [41, 42, 43, 44]);
    assert_eq!(
        values_for_sql(
            &mut standby,
            "SELECT value FROM erica.public.incoming ORDER BY value"
        )
        .await?,
        [45, 46]
    );

    // The owner still applies the caller's own permissions.
    let mut bob = Client::new(endpoints[1].connect().await?);
    bob.set_header(WAREHOUSE_HEADER, "a");
    bob.handshake("operator", "accepted").await?;
    expect_code(
        bob.execute_update("INSERT INTO erica.public.orders VALUES (0)".into(), None)
            .await,
        Code::PermissionDenied,
    )?;
    // A standby never forwards a forwarded request again.
    let mut looped = Client::new(endpoints[1].connect().await?);
    looped.set_token(standby.token().context("missing token")?.clone());
    looped.set_header("x-rusty-lake-forwarded", "1");
    expect_code(
        looped
            .execute_update("INSERT INTO erica.public.orders VALUES (0)".into(), None)
            .await,
        Code::Unavailable,
    )?;

    // End the owner's database session. The owner stops serving and the
    // standby takes over; the existing session can write locally.
    supervisor
        .execute("SELECT pg_terminate_backend($1)", &[&owner_pid])
        .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let sql = "INSERT INTO erica.public.orders VALUES (47)";
        match standby.execute_update(sql.into(), None).await {
            Ok(count) => {
                assert_eq!(count, 1);
                break;
            }
            Err(FlightError::Tonic(status))
                if status.code() == Code::Unavailable && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(500)).await
            }
            Err(error) => return Err(error.into()),
        }
    }
    assert_eq!(
        values_for_sql(&mut standby, READ).await?,
        [41, 42, 43, 44, 47]
    );
    let recorded: Option<String> = supervisor
        .query_one("SELECT address FROM warehouse_journal.owner", &[])
        .await?
        .get(0);
    assert_eq!(recorded.as_deref(), Some(addresses[1].as_str()));
    let reached = match endpoints[0].connect().await {
        Ok(channel) => {
            let mut old_owner = Client::new(channel);
            old_owner.set_header(WAREHOUSE_HEADER, "a");
            old_owner.handshake("alias", "accepted").await.is_ok()
        }
        Err(_) => false,
    };
    assert!(!reached, "the old owner must stop serving");
    services.abort_all();
    Ok(())
}
