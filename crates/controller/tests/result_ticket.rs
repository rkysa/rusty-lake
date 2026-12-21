//! Authenticated Flight SQL result delivery over a disposable Ballista cluster.
//!
//! To include the real CLI in the stock and scoped TLS cases, build `client-cli`
//! and set `RUSTY_LAKE_TEST_CLIENT_CLI` to the absolute path of its binary.
use std::{
    collections::BTreeMap,
    net::TcpListener,
    num::NonZeroU64,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
        Arc, RwLock,
    },
    time::Duration,
};

use anyhow::{ensure, Context, Result};
use arrow_flight::{
    error::FlightError,
    flight_service_client::FlightServiceClient,
    sql::{
        client::FlightSqlServiceClient, CommandGetDbSchemas, CommandGetTables,
        CommandStatementIngest, CommandStatementUpdate, ProstMessageExt, TableDefinitionOptions,
        TableExistsOption, TableNotExistOption,
    },
    FlightData, FlightDescriptor, HandshakeRequest, Ticket,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use controller::{
    users::password_verifier, CatalogFreeSql, ExtensionCaller, FrontendAuth, FrontendConfig,
    FrontendServer, FrontendTls, IdentityProvider, ScopedReadAccess, ScopedReadConfig,
    VerifiedIdentity, VersionedIdentityProvider, WarehouseAccessAdmin, WarehouseAccessCommand,
    WarehouseAccessContext, SESSION_HEADER, WAREHOUSE_HEADER,
};
use datafusion::{
    arrow::{
        array::{Array, FixedSizeListArray, Int64Array, StringArray},
        datatypes::{DataType, Field, Float32Type, Schema},
        record_batch::{RecordBatch, RecordBatchIterator},
    },
    prelude::SessionContext,
};
use futures::{stream, StreamExt, TryStreamExt};
use lance::{CatalogChange, LanceCatalog, NamespaceIdentity, NamespaceOwner};
use prost::Message;
use query_runtime::{
    start_executor, start_scheduler, ExecutionExtensions, ExecutorProcessConfig, ScanStorage,
    ScanStorageResolver, SchedulerConfig,
};
use tokio::sync::{mpsc, Notify};
use tonic::{
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
    Code,
};
use uuid::Uuid;

type Client = FlightSqlServiceClient<Channel>;

#[path = "result_ticket/namespace_drop.rs"]
mod namespace_drop;
#[path = "result_ticket/scoped_delete.rs"]
mod scoped_delete;
#[path = "result_ticket/scoped_delete_grants.rs"]
mod scoped_delete_grants;
#[path = "result_ticket/scoped_fts_drop.rs"]
mod scoped_fts_drop;
#[path = "result_ticket/scoped_fts_index.rs"]
mod scoped_fts_index;
#[path = "result_ticket/scoped_fts_optimize.rs"]
mod scoped_fts_optimize;
#[path = "result_ticket/scoped_insert_grants.rs"]
mod scoped_insert_grants;
#[path = "result_ticket/shared_sessions.rs"]
mod shared_sessions;
#[path = "result_ticket/table_owner_transfer.rs"]
mod table_owner_transfer;
#[path = "result_ticket/write_drain.rs"]
mod write_drain;
#[path = "result_ticket/write_forwarding.rs"]
mod write_forwarding;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires openssl to generate a disposable TLS identity"]
async fn distributed_statement_ticket_belongs_to_the_issuing_session() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_result_ownership()).await?
}

async fn check_result_ownership() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (mut services, scheduler_port) = cluster(root.path(), ExecutionExtensions::new()).await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let auth = passwords(root.path())?;
    let warehouse = root.path().join("warehouse");
    std::fs::create_dir(&warehouse)?;
    let mut config = FrontendConfig::new(warehouse.to_str().unwrap());
    config.scheduler = format!("df://127.0.0.1:{scheduler_port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    config.state_dir = root.path().join("control");
    config.tls = Some(tls);
    config.auth = FrontendAuth::PasswordFile(auth);
    config.execution_timeout = Duration::from_secs(15);
    let frontend = FrontendServer::start(config).await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let mut alice = login(&endpoint, "alice", ALICE_PASSWORD).await?;
    let mut second_alice = login(&endpoint, "alice", ALICE_PASSWORD).await?;
    let mut bob = login(&endpoint, "bob", BOB_PASSWORD).await?;
    let mut anonymous = Client::new(endpoint.connect().await?);

    alice
        .execute_update("CREATE TABLE results (value BIGINT)".into(), None)
        .await?;
    assert_eq!(
        alice
            .execute_update("INSERT INTO results VALUES (41), (73)".into(), None)
            .await?,
        2
    );
    let ticket = issue(&mut alice, "SELECT value FROM results WHERE value = 41").await?;
    let bob_ticket = issue(&mut bob, "SELECT value FROM results WHERE value = 73").await?;

    rejected(&mut anonymous, &ticket, Code::Unauthenticated).await?;
    rejected(&mut bob, &ticket, Code::NotFound).await?;
    rejected(&mut second_alice, &ticket, Code::NotFound).await?;
    rejected(&mut alice, &bob_ticket, Code::NotFound).await?;

    let (alice_values, bob_values) =
        tokio::try_join!(values(&mut alice, &ticket), values(&mut bob, &bob_ticket))?;
    assert_eq!(alice_values, [41]);
    assert_eq!(bob_values, [73]);
    rejected(&mut alice, &ticket, Code::NotFound).await?;
    rejected(&mut bob, &bob_ticket, Code::NotFound).await?;

    if let Some(binary) = std::env::var_os("RUSTY_LAKE_TEST_CLIENT_CLI") {
        let output = run_fixture_cli(
            Path::new(&binary),
            &endpoint,
            root.path(),
            "alice",
            ALICE_PASSWORD,
            &["SELECT value FROM results WHERE value = 73"],
        )
        .await?;
        assert_cli_row(output, "73")?;
    }
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires openssl to generate a disposable TLS identity"]
async fn scoped_flight_sessions_use_only_the_bound_catalog() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_sessions()).await?
}

struct TestIdentity;

#[tonic::async_trait]
impl IdentityProvider for TestIdentity {
    async fn authenticate(&self, login: &str, token: &str) -> Result<Option<Uuid>> {
        match (login, token) {
            ("alias", "accepted") => Ok(Some(ALICE_ID)),
            ("operator", "accepted") => Ok(Some(BOB_ID)),
            ("alias", "outage") => anyhow::bail!("private provider detail"),
            _ => Ok(None),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_delegated_login_binds_the_verified_identity() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_delegated_login()).await?
}

async fn check_scoped_delegated_login() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("a");
    let (catalog, _) = seed(&path, "a", "only_a", 41, ALICE_ID).await?;
    let execution = ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([
        ("a", path),
        ("unused", root.path().join("unused")),
    ]));
    let (mut services, scheduler_port) = cluster(root.path(), execution.clone()).await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let mut config = ScopedReadConfig::new_with_identity_provider(tls, TestIdentity);
    config.scheduler = format!("df://127.0.0.1:{scheduler_port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let verified_principal = format!("account:{ALICE_ID}");
    let selected_principal = verified_principal.clone();
    let allowed = Arc::new(AtomicBool::new(true));
    let membership = allowed.clone();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        execution,
        move |caller, requested| {
            assert_eq!(caller.principal(), Some(selected_principal.as_str()));
            let result = match requested.as_str() {
                "a" => Some((catalog.clone(), ALICE_ID)),
                "mismatched" => Some((catalog.clone(), BOB_ID)),
                _ => None,
            };
            async move { Ok(result) }
        },
        move |caller, bound| {
            assert_eq!(caller.principal(), Some(verified_principal.as_str()));
            assert_eq!(bound, "a");
            let allow = membership.load(Ordering::SeqCst);
            async move { Ok(allow.then(|| ScopedReadAccess::new(ALICE_ID))) }
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let mut flight = FlightServiceClient::new(endpoint.connect().await?);
    for (token, warehouse, code) in [
        ("rejected", "a", Code::Unauthenticated),
        ("outage", "a", Code::Unavailable),
        ("accepted", "missing", Code::PermissionDenied),
        ("accepted", "mismatched", Code::PermissionDenied),
    ] {
        let mut request = tonic::Request::new(stream::empty::<HandshakeRequest>());
        let basic = STANDARD.encode(format!("alias:{token}"));
        request
            .metadata_mut()
            .insert("authorization", format!("Basic {basic}").parse()?);
        request
            .metadata_mut()
            .insert(WAREHOUSE_HEADER, warehouse.parse()?);
        let status = flight.handshake(request).await.unwrap_err();
        assert_eq!(status.code(), code);
        assert!(!status.message().contains("private provider detail"));
    }
    let mut client = Client::new(endpoint.connect().await?);
    client.set_header(WAREHOUSE_HEADER, "a");
    client.handshake("alias", "accepted").await?;
    let sql = "SELECT value FROM erica.public.orders";
    assert_eq!(values_for_sql(&mut client, sql).await?, [41]);
    let ticket = issue(&mut client, sql).await?;
    allowed.store(false, Ordering::SeqCst);
    rejected(&mut client, &ticket, Code::PermissionDenied).await?;
    allowed.store(true, Ordering::SeqCst);
    expect_code(client.get_catalogs().await, Code::Unauthenticated)?;
    services.shutdown().await;
    Ok(())
}

struct VersionedCredentials {
    revision: AtomicU8,
    unavailable: AtomicBool,
    pause_verified: Notify,
    resume_verification: Notify,
    observe_check: AtomicBool,
    checked: Notify,
}

struct TestVersionedIdentity(Arc<VersionedCredentials>);

#[tonic::async_trait]
impl VersionedIdentityProvider for TestVersionedIdentity {
    async fn authenticate(
        &self,
        login: &str,
        credential: &str,
    ) -> Result<Option<VerifiedIdentity>> {
        let revision = self.0.revision.load(Ordering::SeqCst);
        let (principal_id, revision) = match (login, credential, revision) {
            ("alice" | "paused-alice", "first", 1) => (ALICE_ID, 1),
            ("alice", "replacement", 2) => (ALICE_ID, 2),
            ("bob", "unchanged", _) => (BOB_ID, 1),
            _ => return Ok(None),
        };
        let identity = VerifiedIdentity {
            principal_id,
            credential_revision: NonZeroU64::new(revision).unwrap(),
        };
        if login == "paused-alice" {
            self.0.pause_verified.notify_one();
            self.0.resume_verification.notified().await;
        }
        Ok(Some(identity))
    }

    async fn is_current(&self, identity: VerifiedIdentity) -> Result<bool> {
        if self.0.unavailable.load(Ordering::SeqCst) {
            anyhow::bail!("private revision provider detail");
        }
        let current = match identity.principal_id {
            ALICE_ID => u64::from(self.0.revision.load(Ordering::SeqCst)),
            BOB_ID => 1,
            _ => 0,
        } == identity.credential_revision.get();
        if self.0.observe_check.swap(false, Ordering::SeqCst) {
            self.0.checked.notify_one();
        }
        Ok(current)
    }
}

struct VersionedTestCommands(Arc<AtomicU8>);

#[tonic::async_trait]
impl CatalogFreeSql for VersionedTestCommands {
    async fn authorize(&self, principal: Uuid) -> Result<bool> {
        Ok(principal == ALICE_ID)
    }

    async fn execute_update(
        &self,
        principal: Uuid,
        sql: &str,
        request_id: Option<&str>,
    ) -> Result<i64, tonic::Status> {
        assert_eq!(
            (principal, sql, request_id),
            (ALICE_ID, "TEST UPDATE", None)
        );
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(0)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_credential_revision_rejects_old_sessions_and_racing_logins() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_versioned_identity()).await?
}

async fn check_versioned_identity() -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, _) = seed(&a, "a", "only_a", 41, ALICE_ID).await?;
    let (catalog_b, [database_b, public_b, orders_b, ..]) =
        seed(&b, "b", "only_b", 73, BOB_ID).await?;
    let execution =
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)]));
    let (mut services, port) = cluster(root.path(), execution.clone()).await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let credentials = Arc::new(VersionedCredentials {
        revision: AtomicU8::new(1),
        unavailable: AtomicBool::new(false),
        pause_verified: Notify::new(),
        resume_verification: Notify::new(),
        observe_check: AtomicBool::new(false),
        checked: Notify::new(),
    });
    let updates = Arc::new(AtomicU8::new(0));
    let mut config = ScopedReadConfig::new_with_versioned_identity_provider(
        tls,
        TestVersionedIdentity(credentials.clone()),
    )
    .with_catalog_free_sql(VersionedTestCommands(updates.clone()));
    config.scheduler = format!("df://127.0.0.1:{port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let principal = |caller: ExtensionCaller| -> Option<Uuid> {
        caller.principal()?.strip_prefix("account:")?.parse().ok()
    };
    let frontend = FrontendServer::start_scoped_reads(
        config,
        execution,
        move |caller, requested| {
            let binding = match (principal(caller), requested.as_str()) {
                (Some(ALICE_ID), "a") => Some((catalog_a.clone(), ALICE_ID)),
                (Some(id @ (ALICE_ID | BOB_ID)), "b") => Some((catalog_b.clone(), id)),
                _ => None,
            };
            async move { Ok(binding) }
        },
        move |caller, bound| async move {
            Ok(match (principal(caller), bound.as_str()) {
                (Some(ALICE_ID), "a") => Some(ScopedReadAccess::new(ALICE_ID)),
                (Some(ALICE_ID), "b") => Some(
                    ScopedReadAccess::new(ALICE_ID)
                        .with_usage(database_b)
                        .with_usage(public_b)
                        .with_select(orders_b),
                ),
                (Some(BOB_ID), "b") => Some(ScopedReadAccess::new(BOB_ID)),
                _ => None,
            })
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));

    let mut alice_a = Client::new(endpoint.connect().await?);
    alice_a.set_header(WAREHOUSE_HEADER, "a");
    alice_a.handshake("alice", "first").await?;
    let mut alice_b = Client::new(endpoint.connect().await?);
    alice_b.set_header(WAREHOUSE_HEADER, "b");
    alice_b.handshake("alice", "first").await?;
    let mut platform = Client::new(endpoint.connect().await?);
    platform.set_header(SESSION_HEADER, "catalog-free");
    platform.handshake("alice", "first").await?;
    let mut streaming_platform = Client::new(endpoint.connect().await?);
    streaming_platform.set_header(SESSION_HEADER, "catalog-free");
    streaming_platform.handshake("alice", "first").await?;
    let mut bob = Client::new(endpoint.connect().await?);
    bob.set_header(WAREHOUSE_HEADER, "b");
    bob.handshake("bob", "unchanged").await?;
    let sql = "SELECT value FROM erica.public.orders";
    let ticket = issue(&mut alice_a, sql).await?;
    let mut prepared_b = alice_b.prepare(sql.into(), None).await?;
    assert_eq!(values_for_sql(&mut alice_b, sql).await?, [73]);
    assert_eq!(
        platform.execute_update("TEST UPDATE".into(), None).await?,
        0
    );

    let basic_request = |name: &str, password: &str| -> Result<_> {
        let mut request = tonic::Request::new(stream::empty::<HandshakeRequest>());
        let basic = STANDARD.encode(format!("{name}:{password}"));
        request
            .metadata_mut()
            .insert("authorization", format!("Basic {basic}").parse()?);
        request
            .metadata_mut()
            .insert(WAREHOUSE_HEADER, "a".parse()?);
        Ok(request)
    };
    let mut flight = FlightServiceClient::new(endpoint.connect().await?);
    credentials.unavailable.store(true, Ordering::SeqCst);
    let error = flight
        .handshake(basic_request("alice", "first")?)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(!error.message().contains("private revision provider detail"));
    expect_code(bob.get_catalogs().await, Code::Unavailable)?;
    credentials.unavailable.store(false, Ordering::SeqCst);
    assert_eq!(values_for_sql(&mut bob, sql).await?, [73]);

    let mut racing_login = flight.clone();
    let request = basic_request("paused-alice", "first")?;
    let racing_login = tokio::spawn(async move { racing_login.handshake(request).await });
    credentials.pause_verified.notified().await;

    // Admit a platform RPC at revision 1 but don't finish sending its input.
    let command = CommandStatementUpdate {
        query: "TEST UPDATE".into(),
        transaction_id: None,
    };
    let (input, receiver) = mpsc::channel(1);
    input
        .send(FlightData {
            flight_descriptor: Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec())),
            ..Default::default()
        })
        .await?;
    let mut blocked_put = tonic::Request::new(stream::unfold(receiver, |mut receiver| async {
        receiver.recv().await.map(|message| (message, receiver))
    }));
    blocked_put.metadata_mut().insert(
        "authorization",
        format!(
            "Bearer {}",
            streaming_platform
                .token()
                .context("missing platform token")?
        )
        .parse()?,
    );
    credentials.observe_check.store(true, Ordering::SeqCst);
    let mut stream_client = flight.clone();
    let blocked_put = tokio::spawn(async move { stream_client.do_put(blocked_put).await });
    credentials.checked.notified().await;

    credentials.revision.store(2, Ordering::SeqCst);
    credentials.resume_verification.notify_one();
    drop(input);
    assert_eq!(
        racing_login.await?.unwrap_err().code(),
        Code::Unauthenticated
    );
    assert_eq!(
        blocked_put.await?.unwrap_err().code(),
        Code::Unauthenticated
    );
    assert_eq!(
        flight
            .handshake(basic_request("alice", "first")?)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let mut replacement = Client::new(endpoint.connect().await?);
    replacement.set_header(WAREHOUSE_HEADER, "a");
    replacement.handshake("alice", "replacement").await?;
    rejected(&mut replacement, &ticket, Code::NotFound).await?;
    rejected(&mut alice_a, &ticket, Code::Unauthenticated).await?;
    expect_code(prepared_b.execute().await, Code::Unauthenticated)?;
    expect_code(
        platform.execute_update("TEST UPDATE".into(), None).await,
        Code::Unauthenticated,
    )?;
    assert_eq!(updates.load(Ordering::SeqCst), 1);
    assert_eq!(values_for_sql(&mut replacement, sql).await?, [41]);
    assert_eq!(values_for_sql(&mut bob, sql).await?, [73]);
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_frontend_opens_journals_on_authorized_login() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_late_journals()).await?
}

async fn check_late_journals() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let journals = root.join("journals");
    let tls = test_tls(root)?;
    let ca = std::fs::read(&tls.cert)?;
    let (mut services, scheduler) = cluster(root, ExecutionExtensions::new()).await?;
    let mut original_ledgers = BTreeMap::new();
    for restart in [false, true] {
        let directory = journals.clone();
        let catalog_map = Arc::new(RwLock::new(BTreeMap::<String, Arc<LanceCatalog>>::new()));
        let by_id = catalog_map.clone();
        let mut config = ScopedReadConfig::new_with_identity_provider(
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
            TestIdentity,
        )
        .with_local_write_journal_resolver(move |id, _catalog| Ok(Some(directory.join(id))));
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        let verified = format!("account:{ALICE_ID}");
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller, id| {
                let selection = (caller.principal() == Some(verified.as_str()))
                    .then(|| by_id.read().unwrap().get(&id).cloned())
                    .flatten()
                    .map(|catalog| (catalog, ALICE_ID));
                std::future::ready(Ok(selection))
            },
            |_, _| std::future::ready(Ok(Some(ScopedReadAccess::new(ALICE_ID)))),
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (shutdown, closed) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        if !restart {
            assert!(!journals.exists());
        }
        for id in ["a", "b"] {
            let directory = root.join(id);
            if !restart {
                std::fs::create_dir(&directory)?;
            }
            let catalog = Arc::new(
                LanceCatalog::open_scoped(directory.to_str().unwrap(), id, Default::default())
                    .await?,
            );
            catalog_map.write().unwrap().insert(id.to_owned(), catalog);
        }
        let mut denied = Client::new(endpoint.connect().await?);
        denied.set_header(WAREHOUSE_HEADER, "a");
        assert!(denied.handshake("operator", "accepted").await.is_err());
        if !restart {
            assert!(!journals.exists());
        }
        for id in ["a", "b"] {
            let mut client = Client::new(endpoint.connect().await?);
            client.set_header(WAREHOUSE_HEADER, id);
            client.handshake("alias", "accepted").await?;
            client.get_catalogs().await?;
            expect_code(
                client
                    .execute_update("INSERT INTO orders VALUES (42)".into(), None)
                    .await,
                Code::PermissionDenied,
            )?;
            let ledger = std::fs::read(journals.join(id).join("operations.json"))?;
            let meta: serde_json::Value = serde_json::from_slice(&ledger)?;
            assert_eq!(meta["scoped"]["warehouse_id"], id);
            assert_eq!(meta["root"], root.join(id).to_str().unwrap());
            assert_eq!(meta["operations"], serde_json::json!({}));
            if restart {
                assert_eq!(original_ledgers[id], ledger);
            } else {
                original_ledgers.insert(id, ledger);
            }
        }
        assert_ne!(original_ledgers["a"], original_ledgers["b"]);
        drop(denied);
        shutdown.send(()).ok();
        task.await??;
    }
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_write_inspection_is_read_only_and_warehouse_bound() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_write_inspection()).await?
}

async fn check_scoped_write_inspection() -> Result<()> {
    const SHOW: &str = "SHOW WRITE OPERATIONS";
    const A: &str = "9e99993a-94b7-42a4-a0c1-40566c665bcf";
    const B: &str = "9e99993a-94b7-42a4-a0c1-40566c665bce";
    const COMMITTED: &str = "c11e7983-9ca0-4852-8e53-45c71a97cf24";
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let tls = test_tls(root)?;
    let ca = std::fs::read(&tls.cert)?;
    let (mut services, scheduler) = cluster(root, ExecutionExtensions::new()).await?;
    let catalog_a = inspection_catalog(root, "a").await?;
    let catalog_b = inspection_catalog(root, "b").await?;
    let a = catalog_a.scoped_snapshot().await?;
    let change = CatalogChange::CreateOwnedNamespace {
        path: vec!["private_a".into()],
        if_not_exists: false,
        identity: NamespaceIdentity::new(NamespaceOwner::User(ALICE_ID)),
    };
    let intent = a.prepare_create_namespace(&change).await?;
    let journal_a = root.join("journal-a");
    let journal_b = root.join("journal-b");
    for (catalog, id, directory, operation) in [
        (&catalog_a, "a", &journal_a, A),
        (&catalog_b, "b", &journal_b, B),
    ] {
        let snapshot = catalog.scoped_snapshot().await?;
        let pending = if id == "a" {
            intent.clone()
        } else {
            snapshot.prepare_create_namespace(&change).await?
        };
        let mut entry = serde_json::json!({
            "id": operation,
            "owner": ALICE_ID.to_string(),
            "request_id": "never-disclose-request-identity",
            "key": lance::ledger_key(&["private_a".into()]),
            "sql": "CREATE NAMESPACE private_a",
            "intent": pending,
            "state": "pending",
            "rows": null,
        });
        let mut operations = serde_json::Map::new();
        operations.insert(operation.into(), entry.clone());
        if id == "a" {
            entry["id"] = COMMITTED.into();
            entry["state"] = "committed".into();
            entry["rows"] = 0.into();
            operations.insert(COMMITTED.into(), entry);
        }
        std::fs::create_dir(directory)?;
        std::fs::write(
            directory.join("operations.json"),
            serde_json::to_vec(&serde_json::json!({
                "format": 2,
                "root": catalog.root(),
                "scoped": {"warehouse_id": id, "catalog_generation": snapshot.generation()},
                "operations": operations,
            }))?,
        )?;
    }
    let files = || -> Result<_> {
        Ok((
            std::fs::read(journal_a.join("operations.json"))?,
            std::fs::read(journal_b.join("operations.json"))?,
        ))
    };
    let ledgers = files()?;
    let allow_a = Arc::new(AtomicBool::new(true));
    for enabled in [false, true] {
        let mut config = ScopedReadConfig::new_with_identity_provider(
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
            TestIdentity,
        )
        .with_local_write_journal("a", catalog_a.clone(), journal_a.clone())
        .with_local_write_journal("b", catalog_b.clone(), journal_b.clone())
        .with_catalog_free_sql(TestCatalogFreeSql {
            allowed: Arc::new(AtomicBool::new(true)),
            updates: Arc::new(AtomicU8::new(0)),
        });
        if enabled {
            config = config.with_write_operation_inspection();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        let a_catalog = catalog_a.clone();
        let b_catalog = catalog_b.clone();
        let allowed = allow_a.clone();
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, bound| {
                let principal = inspection_principal(&caller);
                let catalog = match bound.as_str() {
                    "a" | "without_journal" => Some(a_catalog.clone()),
                    "b" => Some(b_catalog.clone()),
                    _ => None,
                };
                std::future::ready(Ok(catalog.zip(principal)))
            },
            move |caller: ExtensionCaller, bound| {
                let permitted = bound != "a" || allowed.load(Ordering::SeqCst);
                std::future::ready(Ok(inspection_principal(&caller).map(|id| {
                    let access = ScopedReadAccess::new(id);
                    if permitted && id == ALICE_ID {
                        access.with_inspect_write_operations()
                    } else {
                        access
                    }
                })))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let login = |warehouse: &'static str, name: &'static str| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(name, "accepted").await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut alice_a = login("a", "alias").await?;
        if !enabled {
            expect_code(
                alice_a.execute(SHOW.into(), None).await,
                Code::PermissionDenied,
            )?;
            expect_code(
                alice_a
                    .execute_update(format!("RECOVER WRITE OPERATION '{A}'"), None)
                    .await,
                Code::PermissionDenied,
            )?;
        } else {
            assert_eq!(
                namespace_sql_info(&mut alice_a).await?,
                [true, false, false]
            );
            let mut alice_b = login("b", "alias").await?;
            let mut bob = login("a", "operator").await?;
            let mut no_journal = login("without_journal", "alias").await?;
            let mut platform = Client::new(endpoint.connect().await?);
            platform.set_header(SESSION_HEADER, "catalog-free");
            platform.handshake("operator", "accepted").await?;
            for denied in [&mut bob, &mut no_journal, &mut platform] {
                expect_code(
                    denied.execute(SHOW.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            alice_a.set_header(WAREHOUSE_HEADER, "b");
            expect_code(
                alice_a
                    .execute("SHOW WRITE OPERATIONS IN b".into(), None)
                    .await,
                Code::InvalidArgument,
            )?;
            expect_code(
                alice_a
                    .execute("SHOW WRITE OPERATIONS; SELECT 1".into(), None)
                    .await,
                Code::InvalidArgument,
            )?;
            // A previously admitted writer can publish after the frontend opens
            // its journal. Inspection must not reconcile even positive evidence.
            a.publish_create_namespace(&intent, &change).await?;
            let published = catalog_a.scoped_snapshot().await?;
            assert_eq!(
                published
                    .committed_namespace_creation(&["private_a".into()], &intent)
                    .await?,
                Some(0)
            );
            let a_ticket = issue(&mut alice_a, "/* status */ ShOw WRITE OPERATIONS;").await?;
            rejected(&mut alice_b, &a_ticket, Code::NotFound).await?;
            assert_inspection(&mut alice_a, a_ticket, A).await?;
            let b_ticket = issue(&mut alice_b, SHOW).await?;
            assert_inspection(&mut alice_b, b_ticket, B).await?;
            if let Some(binary) = std::env::var_os("RUSTY_LAKE_TEST_CLIENT_CLI") {
                let output = run_fixture_cli(
                    Path::new(&binary),
                    &endpoint,
                    root,
                    "alias",
                    "accepted",
                    &["--handshake-header", "x-rusty-lake-warehouse=a", SHOW],
                )
                .await?;
                assert!(!String::from_utf8_lossy(&output.stdout).contains(B));
                assert_cli_row(output, A)?;
            }
            let mut prepared = alice_a.prepare(SHOW.into(), None).await?;
            let prepared_ticket = prepared.execute().await?.endpoint[0]
                .ticket
                .clone()
                .unwrap();
            assert_inspection(&mut alice_a, prepared_ticket, A).await?;
            let revoked = issue(&mut alice_a, SHOW).await?;
            allow_a.store(false, Ordering::SeqCst);
            expect_code(
                alice_a.execute(SHOW.into(), None).await,
                Code::PermissionDenied,
            )?;
            expect_code(prepared.execute().await, Code::PermissionDenied)?;
            rejected(&mut alice_a, &revoked, Code::PermissionDenied).await?;
            allow_a.store(true, Ordering::SeqCst);
            rejected(&mut alice_a, &revoked, Code::NotFound).await?;
            let b_ticket = issue(&mut alice_b, SHOW).await?;
            assert_inspection(&mut alice_b, b_ticket, B).await?;
            expect_code(
                alice_b
                    .execute_update("CREATE NAMESPACE non_mutating".into(), None)
                    .await,
                Code::PermissionDenied,
            )?;
        }
        assert_eq!(files()?, ledgers);
        drop(alice_a);
        stop.send(()).ok();
        task.await??;
    }
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires openssl to generate a disposable TLS identity"]
async fn scoped_write_recovery_requires_exact_evidence_in_the_bound_warehouse() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_write_recovery()).await?
}

async fn check_scoped_write_recovery() -> Result<()> {
    const A: &str = "2a421147-e335-46ca-a74f-b47654f9c5de";
    const B: &str = "1d280a87-3d01-43f0-864f-d507524d4f49";
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let tls = test_tls(root)?;
    let ca = std::fs::read(&tls.cert)?;
    let (mut services, scheduler) = cluster(root, ExecutionExtensions::new()).await?;
    let catalog_a = inspection_catalog(root, "a").await?;
    let catalog_b = inspection_catalog(root, "b").await?;
    let change = CatalogChange::CreateOwnedNamespace {
        path: vec!["sales".into()],
        if_not_exists: false,
        identity: NamespaceIdentity::new(NamespaceOwner::User(ALICE_ID)),
    };
    let snapshot_a = catalog_a.scoped_snapshot().await?;
    let snapshot_b = catalog_b.scoped_snapshot().await?;
    let intent_a = snapshot_a.prepare_create_namespace(&change).await?;
    let journal_a = root.join("journal-a");
    let journal_b = root.join("journal-b");
    for (directory, warehouse, operation, catalog, snapshot, intent) in [
        (
            &journal_a,
            "a",
            A,
            &catalog_a,
            &snapshot_a,
            intent_a.clone(),
        ),
        (
            &journal_b,
            "b",
            B,
            &catalog_b,
            &snapshot_b,
            snapshot_b.prepare_create_namespace(&change).await?,
        ),
    ] {
        std::fs::create_dir(directory)?;
        std::fs::write(
            directory.join("operations.json"),
            serde_json::to_vec(&serde_json::json!({
                "format": 2,
                "root": catalog.root(),
                "scoped": {"warehouse_id": warehouse, "catalog_generation": snapshot.generation()},
                "operations": {(operation): {
                    "id": operation,
                    "owner": BOB_ID.to_string(),
                    "key": lance::ledger_key(&["sales".into()]),
                    "sql": "CREATE NAMESPACE sales",
                    "intent": intent,
                    "state": "pending",
                    "rows": null,
                }},
            }))?,
        )?;
    }
    let a_file = journal_a.join("operations.json");
    let b_file = journal_b.join("operations.json");
    let initial = (std::fs::read(&a_file)?, std::fs::read(&b_file)?);
    // Unlimited by default. A finite number allows simulating revocation at
    // the final recheck, after admission and evidence I/O but before recording.
    let allowance_a = Arc::new(RwLock::new(None::<u8>));
    let a_catalog = catalog_a.clone();
    let b_catalog = catalog_b.clone();
    let allowance = allowance_a.clone();
    let mut config = ScopedReadConfig::new_with_identity_provider(tls, TestIdentity)
        .with_local_write_journal("a", catalog_a.clone(), journal_a)
        .with_local_write_journal("b", catalog_b.clone(), journal_b)
        .with_write_operation_inspection()
        .with_write_operation_recovery()
        .with_catalog_free_sql(TestCatalogFreeSql {
            allowed: Arc::new(AtomicBool::new(true)),
            updates: Arc::new(AtomicU8::new(0)),
        });
    config.scheduler = format!("df://127.0.0.1:{scheduler}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |caller: ExtensionCaller, bound| {
            let catalog = match bound.as_str() {
                "a" | "without_journal" => Some(a_catalog.clone()),
                "b" => Some(b_catalog.clone()),
                _ => None,
            };
            std::future::ready(Ok(catalog.zip(inspection_principal(&caller))))
        },
        move |caller: ExtensionCaller, bound| {
            std::future::ready(Ok(inspection_principal(&caller).map(|id| {
                let access = ScopedReadAccess::new(id);
                if id == BOB_ID {
                    return access.with_inspect_write_operations();
                }
                let allowed = bound != "a"
                    || allowance.write().unwrap().as_mut().is_none_or(|remaining| {
                        let allowed = *remaining > 0;
                        *remaining = remaining.saturating_sub(1);
                        allowed
                    });
                if allowed {
                    access.with_recover_write_operations()
                } else {
                    access
                }
            })))
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let login = |warehouse: &'static str, user: &'static str| {
        let endpoint = endpoint.clone();
        async move {
            let mut client = Client::new(endpoint.connect().await?);
            client.set_header(WAREHOUSE_HEADER, warehouse);
            client.handshake(user, "accepted").await?;
            Ok::<_, anyhow::Error>(client)
        }
    };
    let mut alice_a = login("a", "alias").await?;
    let mut alice_b = login("b", "alias").await?;
    let mut bob_a = login("a", "operator").await?;
    let mut no_journal = login("without_journal", "alias").await?;
    let mut platform = Client::new(endpoint.connect().await?);
    platform.set_header(SESSION_HEADER, "catalog-free");
    platform.handshake("operator", "accepted").await?;
    let recover = |id: &str| format!("RECOVER WRITE OPERATION '{id}'");

    assert_eq!(
        namespace_sql_info(&mut alice_a).await?,
        [false, false, false]
    );
    assert_eq!(namespace_sql_info(&mut bob_a).await?, [true, false, false]);
    assert_eq!(
        namespace_sql_info(&mut no_journal).await?,
        [true, false, false]
    );
    let ticket = issue(&mut bob_a, "SHOW WRITE OPERATIONS").await?;
    assert_inspection(&mut bob_a, ticket, A).await?;
    expect_code(
        alice_a.execute("SHOW WRITE OPERATIONS".into(), None).await,
        Code::PermissionDenied,
    )?;
    for denied in [&mut bob_a, &mut no_journal] {
        expect_code(
            denied.execute_update(recover(A), None).await,
            Code::PermissionDenied,
        )?;
    }
    expect_code(
        platform.execute_update(recover(A), None).await,
        Code::InvalidArgument,
    )?;
    for invalid in [
        format!("{} IN b", recover(A)),
        format!("{}; SELECT 1", recover(A)),
        "RECOVER WRITE OPERATION 'invalid-id'".into(),
    ] {
        expect_code(
            alice_a.execute_update(invalid, None).await,
            Code::InvalidArgument,
        )?;
    }
    let mut with_request_id = alice_a.clone();
    with_request_id.set_header("erica-request-id", Uuid::new_v4().to_string());
    expect_code(
        with_request_id.execute_update(recover(A), None).await,
        Code::InvalidArgument,
    )?;
    // The same authenticated principal has recovery rights in both warehouses.
    // A late selector or an ID from the other warehouse never redirects it.
    alice_a.set_header(WAREHOUSE_HEADER, "b");
    expect_code(
        alice_a.execute_update(recover(B), None).await,
        Code::NotFound,
    )?;
    expect_code(
        alice_b.execute_update(recover(A), None).await,
        Code::NotFound,
    )?;
    expect_code(
        alice_a.execute_update(recover(A), None).await,
        Code::FailedPrecondition,
    )?;
    expect_code(
        alice_b.execute_update(recover(B), None).await,
        Code::FailedPrecondition,
    )?;
    *allowance_a.write().unwrap() = Some(2);
    expect_code(
        alice_a.execute_update(recover(A), None).await,
        Code::PermissionDenied,
    )?;
    *allowance_a.write().unwrap() = None;
    assert_eq!(std::fs::read(&a_file)?, initial.0);
    assert_eq!(std::fs::read(&b_file)?, initial.1);

    // Publish only A, simulating a worker that recorded its commit after the
    // journal was opened. Recovery itself must not change either catalog.
    snapshot_a
        .publish_create_namespace(&intent_a, &change)
        .await?;
    let published = catalog_a.scoped_snapshot().await?.version();
    *allowance_a.write().unwrap() = Some(2);
    expect_code(
        alice_a.execute_update(recover(A), None).await,
        Code::PermissionDenied,
    )?;
    assert_eq!(std::fs::read(&a_file)?, initial.0);
    *allowance_a.write().unwrap() = None;
    assert_eq!(alice_a.execute_update(recover(A), None).await?, 0);
    let committed = std::fs::read(&a_file)?;
    let ledger: serde_json::Value = serde_json::from_slice(&committed)?;
    assert_eq!(ledger["operations"][A]["state"], "committed");
    assert_eq!(ledger["operations"][A]["rows"], 0);
    assert_eq!(alice_a.execute_update(recover(A), None).await?, 0);
    assert_eq!(std::fs::read(&a_file)?, committed);
    assert_eq!(std::fs::read(&b_file)?, initial.1);
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), published);
    assert_eq!(
        catalog_b.scoped_snapshot().await?.version(),
        snapshot_b.version()
    );
    services.shutdown().await;
    Ok(())
}

fn inspection_principal(caller: &ExtensionCaller) -> Option<Uuid> {
    caller.principal()?.strip_prefix("account:")?.parse().ok()
}

async fn inspection_catalog(root: &Path, id: &str) -> Result<Arc<LanceCatalog>> {
    let directory = root.join(id);
    std::fs::create_dir(&directory)?;
    Ok(Arc::new(
        LanceCatalog::open_scoped(directory.to_str().unwrap(), id, Default::default()).await?,
    ))
}

async fn assert_inspection(client: &mut Client, ticket: Ticket, operation: &str) -> Result<()> {
    let batches: Vec<_> = client.do_get(ticket).await?.try_collect().await?;
    let [batch] = batches.as_slice() else {
        anyhow::bail!("expected one inspection batch")
    };
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["operation_id", "state", "write_scope", "more_pending"]
    );
    let text = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
    };
    assert_eq!(text(0), operation);
    assert_eq!(text(1), "pending");
    assert_eq!(text(2), "warehouse");
    assert!(!batch
        .column(3)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
        .unwrap()
        .value(0));
    Ok(())
}

struct TestCatalogFreeSql {
    allowed: Arc<AtomicBool>,
    updates: Arc<AtomicU8>,
}

#[tonic::async_trait]
impl CatalogFreeSql for TestCatalogFreeSql {
    async fn authorize(&self, principal: Uuid) -> Result<bool> {
        Ok(principal == BOB_ID && self.allowed.load(Ordering::SeqCst))
    }

    async fn execute_update(
        &self,
        principal: Uuid,
        sql: &str,
        request_id: Option<&str>,
    ) -> Result<i64, tonic::Status> {
        assert_eq!(principal, BOB_ID);
        match sql {
            "RESET FIXTURE" => {
                assert_eq!(request_id, Some("24bfe5ae-40b3-4a44-a3ff-987a42640be7"));
            }
            "CHECK FIXTURE" => assert_eq!(request_id, None),
            _ => return Err(tonic::Status::invalid_argument("Unsupported test command")),
        }
        self.updates.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }
}

struct TestWarehouseAccess(Arc<AtomicU8>);

#[tonic::async_trait]
impl WarehouseAccessAdmin for TestWarehouseAccess {
    async fn apply(
        &self,
        context: WarehouseAccessContext,
        command: WarehouseAccessCommand,
    ) -> Result<(), tonic::Status> {
        assert_eq!(context.principal_id(), ALICE_ID);
        assert_eq!(context.warehouse_id(), "a");
        assert!(matches!(command, WarehouseAccessCommand::CreateRole(role) if role == "readers"));
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn catalog_free_sql_shares_listener_without_warehouse_access() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_catalog_free_sql()).await?
}

async fn check_catalog_free_sql() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("a");
    let (catalog, _) = seed(&path, "a", "only_a", 41, ALICE_ID).await?;
    let execution = ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([
        ("a", path),
        ("unused", root.path().join("unused")),
    ]));
    let (mut services, port) = cluster(root.path(), execution.clone()).await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let allowed = Arc::new(AtomicBool::new(true));
    let updates = Arc::new(AtomicU8::new(0));
    let role_updates = Arc::new(AtomicU8::new(0));
    let mut config = ScopedReadConfig::new_with_identity_provider(tls, TestIdentity)
        .with_catalog_free_sql(TestCatalogFreeSql {
            allowed: allowed.clone(),
            updates: updates.clone(),
        })
        .with_warehouse_access_admin(TestWarehouseAccess(role_updates.clone()));
    config.scheduler = format!("df://127.0.0.1:{port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let selected_principal = format!("account:{ALICE_ID}");
    let frontend = FrontendServer::start_scoped_reads(
        config,
        execution,
        move |caller, requested| {
            let binding = (caller.principal() == Some(selected_principal.as_str())
                && requested == "a")
                .then(|| (catalog.clone(), ALICE_ID));
            async move { Ok(binding) }
        },
        |_, _| async { Ok(Some(ScopedReadAccess::new(ALICE_ID))) },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let mut flight = FlightServiceClient::new(endpoint.connect().await?);
    for (login, password, warehouse, modes, code) in [
        (
            "operator",
            "accepted",
            Some("a"),
            &[][..],
            Code::PermissionDenied,
        ),
        ("operator", "accepted", None, &[][..], Code::InvalidArgument),
        (
            "operator",
            "accepted",
            Some("a"),
            &["catalog-free"][..],
            Code::InvalidArgument,
        ),
        (
            "operator",
            "accepted",
            None,
            &["catalog-free", "catalog-free"][..],
            Code::InvalidArgument,
        ),
        (
            "operator",
            "accepted",
            None,
            &["unknown"][..],
            Code::InvalidArgument,
        ),
        (
            "operator",
            "rejected",
            None,
            &["catalog-free"][..],
            Code::Unauthenticated,
        ),
        (
            "alias",
            "accepted",
            None,
            &["catalog-free"][..],
            Code::PermissionDenied,
        ),
    ] {
        let mut request = tonic::Request::new(stream::empty::<HandshakeRequest>());
        let basic = STANDARD.encode(format!("{login}:{password}"));
        request
            .metadata_mut()
            .insert("authorization", format!("Basic {basic}").parse()?);
        if let Some(warehouse) = warehouse {
            request
                .metadata_mut()
                .insert(WAREHOUSE_HEADER, warehouse.parse()?);
        }
        for mode in modes {
            request.metadata_mut().append(SESSION_HEADER, mode.parse()?);
        }
        assert_eq!(flight.handshake(request).await.unwrap_err().code(), code);
    }
    let mut operator = Client::new(endpoint.connect().await?);
    operator.set_header(SESSION_HEADER, "catalog-free");
    operator.handshake("operator", "accepted").await?;
    let mut warehouse = Client::new(endpoint.connect().await?);
    warehouse.set_header(WAREHOUSE_HEADER, "a");
    warehouse.handshake("alias", "accepted").await?;
    let sql = "SELECT value FROM erica.public.orders";
    let ticket = issue(&mut warehouse, sql).await?;
    operator.set_header(WAREHOUSE_HEADER, "a"); // RPC headers do not change the session.
    expect_code(
        operator.execute(sql.into(), None).await,
        Code::PermissionDenied,
    )?;
    expect_code(operator.get_catalogs().await, Code::PermissionDenied)?;
    expect_code(
        operator.prepare(sql.into(), None).await,
        Code::PermissionDenied,
    )?;
    rejected(&mut operator, &ticket, Code::PermissionDenied).await?;
    assert_eq!(values(&mut warehouse, &ticket).await?, [41]);
    warehouse.set_header(SESSION_HEADER, "catalog-free");
    assert!(warehouse
        .execute_update("RESET FIXTURE".into(), None)
        .await
        .is_err());
    assert_eq!(updates.load(Ordering::SeqCst), 0);
    let create_role = "CREATE ROLE readers";
    expect_code(
        operator.execute_update(create_role.into(), None).await,
        Code::InvalidArgument,
    )?;
    assert_eq!(role_updates.load(Ordering::SeqCst), 0);
    warehouse.set_header(WAREHOUSE_HEADER, "other");
    assert_eq!(warehouse.execute_update(create_role.into(), None).await?, 0);
    expect_code(
        warehouse
            .execute_update(
                "GRANT INSERT ON TABLE erica.public.orders TO ROLE readers".into(),
                None,
            )
            .await,
        Code::Unimplemented,
    )?;
    expect_code(
        warehouse
            .execute_update("INSERT INTO orders VALUES (42)".into(), None)
            .await,
        Code::PermissionDenied,
    )?;
    warehouse.set_header("erica-request-id", "24bfe5ae-40b3-4a44-a3ff-987a42640be7");
    expect_code(
        warehouse.execute_update(create_role.into(), None).await,
        Code::InvalidArgument,
    )?;
    assert_eq!(role_updates.load(Ordering::SeqCst), 1);
    operator.set_header("erica-request-id", "24bfe5ae-40b3-4a44-a3ff-987a42640be7");
    expect_code(
        operator.execute_update(sql.into(), None).await,
        Code::InvalidArgument,
    )?;
    assert_eq!(
        operator
            .execute_update("RESET FIXTURE".into(), None)
            .await?,
        1
    );
    allowed.store(false, Ordering::SeqCst);
    expect_code(
        operator.execute_update("RESET FIXTURE".into(), None).await,
        Code::PermissionDenied,
    )?;
    allowed.store(true, Ordering::SeqCst);
    expect_code(
        operator.execute_update("RESET FIXTURE".into(), None).await,
        Code::Unauthenticated,
    )?;
    assert_eq!(updates.load(Ordering::SeqCst), 1);
    assert_eq!(values_for_sql(&mut warehouse, sql).await?, [41]);
    if let Some(binary) = std::env::var_os("RUSTY_LAKE_TEST_CLIENT_CLI") {
        check_cli_session_modes(Path::new(&binary), &endpoint, root.path(), sql).await?;
        assert_eq!(updates.load(Ordering::SeqCst), 2);
    }
    services.shutdown().await;
    Ok(())
}

async fn check_cli_session_modes(
    binary: &Path,
    endpoint: &Endpoint,
    root: &Path,
    query: &str,
) -> Result<()> {
    let warehouse = format!("{WAREHOUSE_HEADER}=a");
    let catalog_free = format!("{SESSION_HEADER}=catalog-free");
    let read = run_fixture_cli(
        binary,
        endpoint,
        root,
        "alias",
        "accepted",
        &["--handshake-header", &warehouse, query],
    )
    .await?;
    assert_cli_row(read, "41")?;
    let update = run_fixture_cli(
        binary,
        endpoint,
        root,
        "operator",
        "accepted",
        &[
            "--handshake-header",
            &catalog_free,
            "--update",
            "CHECK FIXTURE",
        ],
    )
    .await?;
    ensure!(
        update.status.success()
            && String::from_utf8_lossy(&update.stdout).contains("Affected rows: 1"),
        "catalog-free CLI update failed: {}",
        String::from_utf8_lossy(&update.stderr)
    );
    for (login, arguments) in [
        ("operator", vec!["--handshake-header", &catalog_free, query]),
        (
            "alias",
            vec![
                "--handshake-header",
                &warehouse,
                "--update",
                "CHECK FIXTURE",
            ],
        ),
        (
            "operator",
            vec![
                "--handshake-header",
                &catalog_free,
                "--handshake-header",
                &warehouse,
                query,
            ],
        ),
    ] {
        let rejected =
            run_fixture_cli(binary, endpoint, root, login, "accepted", &arguments).await?;
        assert!(
            !rejected.status.success(),
            "invalid CLI session use succeeded"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires openssl to generate a disposable TLS identity"]
async fn scoped_insert_values_uses_only_the_bound_warehouse() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_inserts(false)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_arrow_upload_creates_only_in_the_bound_catalog() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_upload()).await?
}

async fn check_scoped_upload() -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, database, schema, _) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    let (mut services, port) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let mut config = ScopedReadConfig::new(passwords(root.path())?, tls)
        .with_local_write_journal("a", catalog_a.clone(), root.path().join("journal-a"))
        .with_local_write_journal("b", catalog_b.clone(), root.path().join("journal-b"))
        .with_create_ingest(64 * 1024);
    config.scheduler = format!("df://127.0.0.1:{port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let grant = Arc::new(AtomicBool::new(true));
    let policy = grant.clone();
    let selected_a = catalog_a.clone();
    let selected_b = catalog_b.clone();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |caller: ExtensionCaller, warehouse: String| {
            let binding = match (caller.principal(), warehouse.as_str()) {
                (Some("alice"), "a" | "a-read") => Some((selected_a.clone(), ALICE_ID)),
                (Some("bob"), "a") => Some((selected_a.clone(), BOB_ID)),
                (Some("bob"), "b") => Some((selected_b.clone(), BOB_ID)),
                _ => None,
            };
            async move { Ok(binding) }
        },
        move |caller: ExtensionCaller, warehouse: String| {
            let access = if caller.principal() == Some("alice") {
                ScopedReadAccess::new(ALICE_ID)
            } else if warehouse == "a" {
                let access = ScopedReadAccess::new(BOB_ID)
                    .with_usage(database)
                    .with_usage(schema);
                if policy.load(Ordering::SeqCst) {
                    access.with_create(schema)
                } else {
                    access
                }
            } else {
                ScopedReadAccess::new(BOB_ID)
            };
            async move { Ok(Some(access)) }
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let mut alice = Client::new(endpoint.connect().await?);
    alice.set_header(WAREHOUSE_HEADER, "a");
    alice.handshake("alice", ALICE_PASSWORD).await?;
    alice.set_header(WAREHOUSE_HEADER, "b");
    let mut bob = Client::new(endpoint.connect().await?);
    bob.set_header(WAREHOUSE_HEADER, "a");
    bob.handshake("bob", BOB_PASSWORD).await?;
    let mut bob_b = Client::new(endpoint.connect().await?);
    bob_b.set_header(WAREHOUSE_HEADER, "b");
    bob_b.handshake("bob", BOB_PASSWORD).await?;
    let mut no_journal = Client::new(endpoint.connect().await?);
    no_journal.set_header(WAREHOUSE_HEADER, "a-read");
    no_journal.handshake("alice", ALICE_PASSWORD).await?;

    let upload = |table: &str| CommandStatementIngest {
        table_definition_options: Some(TableDefinitionOptions {
            if_not_exist: TableNotExistOption::Create as i32,
            if_exists: TableExistsOption::Fail as i32,
        }),
        table: table.into(),
        catalog: Some("erica".into()),
        schema: Some("public".into()),
        ..Default::default()
    };
    let batch = |values: Vec<i64>| {
        RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(values)) as _)]).unwrap()
    };
    let payload = move |values| stream::iter([Ok(batch(values))]);
    let a_before = catalog_a.scoped_snapshot().await?.version();
    let b_before = catalog_b.scoped_snapshot().await?.version();
    expect_code(
        no_journal
            .execute_ingest(upload("incoming"), payload(vec![1]))
            .await,
        Code::PermissionDenied,
    )?;
    expect_code(
        alice
            .execute_ingest(upload("oversized"), payload(vec![7; 16_384]))
            .await,
        Code::ResourceExhausted,
    )?;

    // Revoke CREATE while a client is still sending; admission must use current grants.
    let (started, receiving) = tokio::sync::oneshot::channel();
    let (finish, end) = tokio::sync::oneshot::channel();
    let mut pending = tokio::spawn(async move {
        bob.execute_ingest(
            upload("revoked"),
            payload(vec![7]).chain(stream::once(async move {
                let _ = started.send(());
                let _ = end.await;
                Ok(batch(vec![8]))
            })),
        )
        .await
    });
    tokio::select! {
        ready = receiving => ready?,
        result = &mut pending => anyhow::bail!("Upload ended early: {result:?}"),
    }
    grant.store(false, Ordering::SeqCst);
    finish.send(()).unwrap();
    expect_code(pending.await?, Code::PermissionDenied)?;

    let mut interrupted = Client::new(endpoint.connect().await?);
    interrupted.set_header(WAREHOUSE_HEADER, "a");
    interrupted.handshake("alice", ALICE_PASSWORD).await?;
    let (started, receiving) = tokio::sync::oneshot::channel();
    let mut pending = tokio::spawn(async move {
        interrupted
            .execute_ingest(
                upload("incoming"),
                payload(vec![999]).chain(stream::once(async move {
                    let _ = started.send(());
                    std::future::pending().await
                })),
            )
            .await
    });
    tokio::select! {
        ready = receiving => ready?,
        result = &mut pending => anyhow::bail!("Upload ended early: {result:?}"),
    }
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before);
    assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);

    let mut append = upload("orders");
    append.table_definition_options.as_mut().unwrap().if_exists = TableExistsOption::Append as i32;
    expect_code(
        alice.execute_ingest(append, payload(vec![0])).await,
        Code::Unimplemented,
    )?;
    expect_code(
        alice
            .execute_ingest(upload("orders"), payload(vec![0]))
            .await,
        Code::FailedPrecondition,
    )?;
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before);
    let id = "24bfe5ae-40b3-4a44-a3ff-987a42640be7";
    alice.set_header("erica-request-id", id);
    bob_b.set_header("erica-request-id", id);
    for _ in 0..2 {
        assert_eq!(
            alice
                .execute_ingest(upload("incoming"), payload(vec![11, 12]))
                .await
                .context("upload or replay in warehouse a")?,
            2
        );
    }
    expect_code(
        alice
            .execute_ingest(upload("incoming"), payload(vec![11, 13]))
            .await,
        Code::InvalidArgument,
    )?;
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before + 1);
    assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);
    assert_eq!(
        bob_b
            .execute_ingest(upload("incoming"), payload(vec![77]))
            .await
            .context("independent upload in warehouse b")?,
        1
    );
    assert_eq!(
        values_for_sql(
            &mut alice,
            "SELECT value FROM erica.public.incoming ORDER BY value"
        )
        .await?,
        [11, 12]
    );
    assert_eq!(
        values_for_sql(&mut bob_b, "SELECT value FROM erica.public.incoming").await?,
        [77]
    );
    assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before + 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_create_namespace_requires_current_permission_and_stays_in_warehouse() -> Result<()>
{
    tokio::time::timeout(Duration::from_secs(60), check_create_namespace()).await?
}

async fn check_create_namespace() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let tls = test_tls(root)?;
    let ca = std::fs::read(&tls.cert)?;
    let auth = passwords(root)?;
    let (mut services, scheduler) = cluster(root, ExecutionExtensions::new()).await?;
    for id in ["a", "b"] {
        std::fs::create_dir(root.join(id))?;
    }
    let allow_root = Arc::new(AtomicBool::new(true));
    const CREATE: &str = "CREATE NAMESPACE inventory";
    const REQUEST: &str = "c0ba95d2-3255-448b-a753-0f49865453ff";
    let mut initial_versions = None;
    let mut ownership = None;
    for phase in 0..3 {
        let catalog_a = Arc::new(
            LanceCatalog::open_scoped(root.join("a").to_str().unwrap(), "a", Default::default())
                .await?,
        );
        let catalog_b = Arc::new(
            LanceCatalog::open_scoped(root.join("b").to_str().unwrap(), "b", Default::default())
                .await?,
        );
        let a = catalog_a.scoped_snapshot().await?.version();
        let b = catalog_b.scoped_snapshot().await?.version();
        let (initial_a, initial_b) = *initial_versions.get_or_insert((a, b));
        let mut config = ScopedReadConfig::new(
            auth.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
        .with_local_write_journal("a", catalog_a.clone(), root.join("journal-a"))
        .with_local_write_journal("b", catalog_b.clone(), root.join("journal-b"));
        if phase != 0 {
            config = config.with_create_namespace();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        let a_catalog = catalog_a.clone();
        let b_catalog = catalog_b.clone();
        let policy = allow_root.clone();
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                let id = match caller.principal() {
                    Some("alice") => Some(ALICE_ID),
                    Some("bob") => Some(BOB_ID),
                    _ => None,
                };
                let binding = id.and_then(|id| match warehouse.as_str() {
                    "a" => Some((a_catalog.clone(), id)),
                    "b" | "b-read" => Some((b_catalog.clone(), id)),
                    _ => None,
                });
                std::future::ready(Ok(binding))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let access = match caller.principal() {
                    Some("alice") if warehouse == "a" && policy.load(Ordering::SeqCst) => {
                        ScopedReadAccess::new(ALICE_ID).with_create_root_namespace()
                    }
                    Some("alice") if warehouse == "b-read" => {
                        ScopedReadAccess::new(ALICE_ID).with_create_root_namespace()
                    }
                    Some("alice") => ScopedReadAccess::new(ALICE_ID),
                    _ => ScopedReadAccess::new(BOB_ID),
                };
                std::future::ready(Ok(Some(access)))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let mut serving = tokio::task::JoinSet::new();
        let (stop, closed) = tokio::sync::oneshot::channel();
        serving.spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let login = |warehouse: &'static str, user: &'static str, password: &'static str| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut alice = login("a", "alice", ALICE_PASSWORD).await?;
        alice.set_header(WAREHOUSE_HEADER, "b"); // Only login selects a warehouse.
        assert_eq!(
            namespace_sql_info(&mut alice).await?,
            [phase == 0, false, false]
        );
        if phase == 0 {
            expect_code(
                alice.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), initial_a);
        } else if phase == 1 {
            for (warehouse, user, password) in [
                ("a", "bob", BOB_PASSWORD),
                ("b", "alice", ALICE_PASSWORD),
                ("b-read", "alice", ALICE_PASSWORD),
            ] {
                let mut client = login(warehouse, user, password).await?;
                if warehouse == "b-read" {
                    assert_eq!(namespace_sql_info(&mut client).await?, [true, false, false]);
                }
                expect_code(
                    client.execute_update(CREATE.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), initial_a);
            assert_eq!(catalog_b.scoped_snapshot().await?.version(), initial_b);
            alice.set_header("erica-request-id", REQUEST);
            assert_eq!(alice.execute_update(CREATE.into(), None).await?, 0);
            assert_eq!(alice.execute_update(CREATE.into(), None).await?, 0);
            let snapshot = catalog_a.scoped_snapshot().await?;
            assert_eq!(snapshot.version(), initial_a + 1);
            let path = vec!["inventory".to_owned()];
            let owned = snapshot.ownership().namespaces[&path].unwrap();
            assert_eq!(owned.owner, NamespaceOwner::User(ALICE_ID));
            ownership = Some(owned);

            allow_root.store(false, Ordering::SeqCst);
            expect_code(
                alice.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            let mut bob = login("a", "bob", BOB_PASSWORD).await?;
            let child = "CREATE NAMESPACE inventory.analytics";
            expect_code(
                bob.execute_update(child.into(), None).await,
                Code::PermissionDenied,
            )?;
            // The parent owner can create a child without the independent root grant.
            alice.set_header("erica-request-id", "88534d13-adfe-44a3-be53-8849a1eec211");
            assert_eq!(alice.execute_update(child.into(), None).await?, 0);
            allow_root.store(true, Ordering::SeqCst);
        } else {
            alice.set_header("erica-request-id", REQUEST);
            assert_eq!(alice.execute_update(CREATE.into(), None).await?, 0);
            let info = alice
                .get_db_schemas(CommandGetDbSchemas {
                    catalog: Some(lance::ROOT_CATALOG.into()),
                    ..Default::default()
                })
                .await?;
            let names =
                text_column(&mut alice, info.endpoint[0].ticket.clone().unwrap(), 1).await?;
            assert!(names.iter().any(|name| name == "inventory"));
            let snapshot = catalog_a.scoped_snapshot().await?;
            let identities = snapshot.ownership();
            assert_eq!(identities.namespaces[&vec!["inventory".into()]], ownership);
            assert_eq!(
                identities.namespaces[&vec!["inventory".into(), "analytics".into()]]
                    .unwrap()
                    .owner,
                NamespaceOwner::User(ALICE_ID),
            );
            for sql in [
                "DROP NAMESPACE inventory.analytics",
                "CREATE TABLE inventory.orders (value INTEGER)",
                "CREATE SCHEMA inventory.stock",
            ] {
                expect_code(
                    alice.execute_update(sql.into(), None).await,
                    Code::Unimplemented,
                )?;
            }
            expect_code(
                alice
                    .execute_update(
                        "CREATE NAMESPACE extra; CREATE NAMESPACE hidden".into(),
                        None,
                    )
                    .await,
                Code::InvalidArgument,
            )?;
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), initial_a + 2);
        }
        assert_eq!(catalog_b.scoped_snapshot().await?.version(), initial_b);
        drop(alice);
        stop.send(()).ok();
        serving.join_next().await.unwrap()??;
    }
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS"]
async fn maintenance_only_sql_info_depends_on_the_bound_journal() -> Result<()> {
    let root = tempfile::tempdir()?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let directory = root.path().join("catalog");
    std::fs::create_dir(&directory)?;
    let catalog = Arc::new(
        LanceCatalog::open_scoped(directory.to_str().unwrap(), "a", Default::default()).await?,
    );
    let (mut services, port) = cluster(root.path(), ExecutionExtensions::new()).await?;
    let mut config = ScopedReadConfig::new(passwords(root.path())?, tls)
        .with_local_write_journal("a", catalog.clone(), root.path().join("journal"))
        .with_table_maintenance(lance::MaintenanceKind::Compact);
    config.scheduler = format!("df://127.0.0.1:{port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |_, id| {
            std::future::ready(Ok(
                matches!(id.as_str(), "a" | "without-journal").then(|| (catalog.clone(), ALICE_ID))
            ))
        },
        |_, _| std::future::ready(Ok(Some(ScopedReadAccess::new(ALICE_ID)))),
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    let (stop, closed) = tokio::sync::oneshot::channel();
    let serving = tokio::spawn(frontend.serve(async {
        let _ = closed.await;
    }));
    for (id, read_only) in [("without-journal", true), ("a", false)] {
        let mut client = Client::new(endpoint.connect().await?);
        client.set_header(WAREHOUSE_HEADER, id);
        client.handshake("alice", ALICE_PASSWORD).await?;
        assert_eq!(
            namespace_sql_info(&mut client).await?,
            [read_only, false, false]
        );
    }
    stop.send(()).ok();
    serving.await??;
    services.shutdown().await;
    Ok(())
}

async fn namespace_sql_info(client: &mut Client) -> Result<[bool; 3]> {
    use arrow_flight::sql::SqlInfo;
    use datafusion::arrow::array::{BooleanArray, UInt32Array, UnionArray};
    let requested = [
        SqlInfo::FlightSqlServerReadOnly,
        SqlInfo::SqlDdlSchema,
        SqlInfo::SqlDdlTable,
    ];
    let info = client.get_sql_info(requested.to_vec()).await?;
    let ticket = info.endpoint[0]
        .ticket
        .clone()
        .context("No SQL info ticket")?;
    let batches: Vec<_> = client.do_get(ticket).await?.try_collect().await?;
    let mut results = [None; 3];
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<UnionArray>()
            .unwrap();
        for (i, id) in ids.values().iter().enumerate() {
            let slot = requested
                .iter()
                .position(|info| *info as u32 == *id)
                .unwrap();
            results[slot] = Some(
                values
                    .value(i)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(0),
            );
        }
    }
    Ok(results.map(|result| result.expect("Missing SQL info capability")))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires openssl to generate a disposable TLS identity"]
async fn scoped_create_table_uses_only_the_bound_catalog() -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, database, schema, _) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    let (mut services, port) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let mut config = ScopedReadConfig::new(passwords(root.path())?, tls)
        .with_local_write_journal("a", catalog_a.clone(), root.path().join("journal-a"))
        .with_local_write_journal("b", catalog_b.clone(), root.path().join("journal-b"))
        .with_create_table();
    config.scheduler = format!("df://127.0.0.1:{port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    let grant = Arc::new(AtomicU8::new(0));
    let policy = grant.clone();
    let selected_a = catalog_a.clone();
    let selected_b = catalog_b.clone();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |caller: ExtensionCaller, warehouse: String| {
            let binding = match (caller.principal(), warehouse.as_str()) {
                (Some("alice"), "a") => Some((selected_a.clone(), ALICE_ID)),
                (Some("bob"), "a") => Some((selected_a.clone(), BOB_ID)),
                (Some("bob"), "b" | "b-read") => Some((selected_b.clone(), BOB_ID)),
                _ => None,
            };
            async move { Ok(binding) }
        },
        move |caller: ExtensionCaller, warehouse: String| {
            let access = if caller.principal() == Some("alice") {
                ScopedReadAccess::new(ALICE_ID)
            } else if warehouse == "a" {
                match policy.load(Ordering::SeqCst) {
                    1 => ScopedReadAccess::new(BOB_ID).with_create(schema),
                    2 => ScopedReadAccess::new(BOB_ID)
                        .with_usage(database)
                        .with_usage(schema)
                        .with_create(schema),
                    _ => ScopedReadAccess::new(BOB_ID)
                        .with_usage(database)
                        .with_usage(schema),
                }
            } else {
                ScopedReadAccess::new(BOB_ID)
            };
            async move { Ok(Some(access)) }
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));
    let mut alice = Client::new(endpoint.connect().await?);
    alice.set_header(WAREHOUSE_HEADER, "a");
    alice.handshake("alice", ALICE_PASSWORD).await?;
    alice.set_header(WAREHOUSE_HEADER, "b");
    let mut bob = Client::new(endpoint.connect().await?);
    bob.set_header(WAREHOUSE_HEADER, "a");
    bob.handshake("bob", BOB_PASSWORD).await?;
    let mut bob_b = Client::new(endpoint.connect().await?);
    bob_b.set_header(WAREHOUSE_HEADER, "b");
    bob_b.handshake("bob", BOB_PASSWORD).await?;
    let mut no_journal = Client::new(endpoint.connect().await?);
    no_journal.set_header(WAREHOUSE_HEADER, "b-read");
    no_journal.handshake("bob", BOB_PASSWORD).await?;

    let create = "CREATE TABLE erica.public.new_orders (value INTEGER)";
    let a_before = catalog_a.scoped_snapshot().await?.version();
    let b_before = catalog_b.scoped_snapshot().await?.version();
    expect_code(
        no_journal.execute_update(create.into(), None).await,
        Code::PermissionDenied,
    )?;
    for state in [0, 1] {
        grant.store(state, Ordering::SeqCst);
        expect_code(
            bob.execute_update(create.into(), None).await,
            Code::PermissionDenied,
        )?;
    }
    expect_code(
        alice
            .execute_update(
                "CREATE TABLE erica.public.new_orders AS SELECT 1 AS value".into(),
                None,
            )
            .await,
        Code::Unimplemented,
    )?;
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before);
    assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);

    let key = "24bfe5ae-40b3-4a44-a3ff-987a42640bd7";
    alice.set_header("erica-request-id", key);
    bob_b.set_header("erica-request-id", key);
    assert_eq!(alice.execute_update(create.into(), None).await?, 0);
    assert_eq!(alice.execute_update(create.into(), None).await?, 0);
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before + 1);
    assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);
    assert!(
        values_for_sql(&mut alice, "SELECT value FROM erica.public.new_orders")
            .await?
            .is_empty()
    );
    assert!(bob
        .execute("SELECT value FROM erica.public.new_orders".into(), None)
        .await
        .is_err());
    assert!(bob_b
        .execute("SELECT value FROM erica.public.new_orders".into(), None)
        .await
        .is_err());
    assert_eq!(bob_b.execute_update(create.into(), None).await?, 0);

    grant.store(2, Ordering::SeqCst);
    let granted = "CREATE TABLE erica.public.bob_orders (value INTEGER)";
    bob.set_header("erica-request-id", "24bfe5ae-40b3-4a44-a3ff-987a42640bd8");
    assert_eq!(bob.execute_update(granted.into(), None).await?, 0);
    assert!(
        values_for_sql(&mut bob, "SELECT value FROM erica.public.bob_orders")
            .await?
            .is_empty()
    );
    grant.store(0, Ordering::SeqCst);
    expect_code(
        bob.execute_update(granted.into(), None).await,
        Code::PermissionDenied,
    )?;
    assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before + 2);
    assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before + 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_create_view_uses_only_the_bound_catalog_and_current_grants() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), check_scoped_create_view()).await?
}

async fn check_scoped_create_view() -> Result<()> {
    const CREATE: &str =
        "CREATE VIEW erica.public.orders_summary AS SELECT value FROM erica.public.orders";
    const READ: &str = "SELECT value FROM erica.public.orders_summary";
    const REQUEST: &str = "c1131d21-d527-439b-9dbc-ea5353dbdf11";
    const USAGE: u8 = 1;
    const CREATE_GRANT: u8 = 2;
    const SELECT: u8 = 4;
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, database, schema, orders) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    seed_int_table(&a, "payroll", 111, ALICE_ID).await?;
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(LocalScopes([("a", a.clone()), ("b", b.clone())])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let auth = passwords(root.path())?;
    let a_before = catalog_a.scoped_snapshot().await?.version();
    let b_before = catalog_b.scoped_snapshot().await?.version();
    let policy = Arc::new(AtomicU8::new(0));
    let mut initial_identity = None;

    for phase in 0..3 {
        let mut config = ScopedReadConfig::new(
            auth.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
        .with_local_write_journal("a", catalog_a.clone(), root.path().join("journal-a"))
        .with_local_write_journal("b", catalog_b.clone(), root.path().join("journal-b"));
        if phase != 0 {
            config = config.with_create_view();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(10);
        let selected_a = catalog_a.clone();
        let selected_b = catalog_b.clone();
        let grants = policy.clone();
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                let binding = match (caller.principal(), warehouse.as_str()) {
                    (Some("alice"), "a") => Some((selected_a.clone(), ALICE_ID)),
                    (Some("bob"), "a") => Some((selected_a.clone(), BOB_ID)),
                    (Some("bob"), "b" | "b-read") => Some((selected_b.clone(), BOB_ID)),
                    _ => None,
                };
                std::future::ready(Ok(binding))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let access = match (caller.principal(), warehouse.as_str()) {
                    (Some("alice"), "a") => ScopedReadAccess::new(ALICE_ID),
                    (Some("bob"), "a") => {
                        let bits = grants.load(Ordering::SeqCst);
                        let mut access = ScopedReadAccess::new(BOB_ID);
                        if bits & USAGE != 0 {
                            access = access.with_usage(database).with_usage(schema);
                        }
                        if bits & CREATE_GRANT != 0 {
                            access = access.with_create(schema);
                        }
                        if bits & SELECT != 0 {
                            access = access.with_select(orders);
                        }
                        access
                    }
                    _ => ScopedReadAccess::new(BOB_ID),
                };
                std::future::ready(Ok(Some(access)))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let mut serving = tokio::task::JoinSet::new();
        serving.spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let login = |warehouse, user, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut bob_a = login("a", "bob", BOB_PASSWORD).await?;
        let mut bob_b = login("b", "bob", BOB_PASSWORD).await?;
        bob_a.set_header(WAREHOUSE_HEADER, "b");
        let path = lance::resolved_path("erica", "public", "orders_summary");
        assert_eq!(
            namespace_sql_info(&mut bob_a).await?,
            [phase == 0, false, false]
        );
        if phase == 0 {
            let mut alice = login("a", "alice", ALICE_PASSWORD).await?;
            expect_code(
                alice.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before);
        } else if phase == 1 {
            let mut unbound = login("b-read", "bob", BOB_PASSWORD).await?;
            expect_code(
                unbound.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            for (bits, code) in [
                (USAGE | SELECT, Code::PermissionDenied),
                (CREATE_GRANT | SELECT, Code::PermissionDenied),
                (USAGE | CREATE_GRANT, Code::InvalidArgument),
            ] {
                policy.store(bits, Ordering::SeqCst);
                expect_code(bob_a.execute_update(CREATE.into(), None).await, code)?;
            }
            policy.store(USAGE | CREATE_GRANT | SELECT, Ordering::SeqCst);
            for body in [
                "SELECT value FROM erica.public.orders WHERE EXISTS (SELECT 1 FROM erica.public.payroll)",
                "SELECT value FROM fts_search('erica.public.orders', 'word')",
            ] {
                expect_code(
                    bob_a.execute_update(format!("CREATE VIEW erica.public.blocked AS {body}"), None).await,
                    Code::InvalidArgument,
                )?;
            }
            for sql in [
                "CREATE OR REPLACE VIEW erica.public.orders_summary AS SELECT 1",
                "CREATE VIEW IF NOT EXISTS erica.public.orders_summary AS SELECT 1",
                "DROP VIEW erica.public.orders_summary",
                "CREATE TABLE erica.public.unrelated (id INT)",
            ] {
                expect_code(
                    bob_a.execute_update(sql.into(), None).await,
                    Code::Unimplemented,
                )?;
            }
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before);
            assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);
            bob_a.set_header("erica-request-id", REQUEST);
            assert_eq!(bob_a.execute_update(CREATE.into(), None).await?, 0);
            let snapshot = catalog_a.scoped_snapshot().await?;
            let view = &snapshot.views()[&path];
            let owned = view.identity.context("Expected an owned view")?;
            assert_eq!(owned.owner, NamespaceOwner::User(BOB_ID));
            assert_eq!(
                view.dependencies,
                [lance::resolved_path("erica", "public", "orders")].into()
            );
            initial_identity = Some(owned);
            assert_eq!(values_for_sql(&mut bob_a, READ).await?, [41]);
            assert!(bob_b.execute(READ.into(), None).await.is_err());
            assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);
            let mut alice = login("a", "alice", ALICE_PASSWORD).await?;
            expect_code(
                alice.execute_update("CREATE VIEW erica.public.chained AS SELECT value FROM erica.public.orders_summary".into(), None).await,
                Code::InvalidArgument,
            )?;

            bob_b.set_header("erica-request-id", REQUEST);
            assert_eq!(bob_b.execute_update(CREATE.into(), None).await?, 0);
            assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
            let ticket = issue(&mut bob_a, READ).await?;
            policy.store(USAGE | CREATE_GRANT, Ordering::SeqCst);
            expect_code(
                bob_a.execute_update(CREATE.into(), None).await,
                Code::InvalidArgument,
            )?;
            rejected(&mut bob_a, &ticket, Code::PermissionDenied).await?;
            assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
            policy.store(USAGE | SELECT, Ordering::SeqCst);
            expect_code(
                bob_a.execute_update(CREATE.into(), None).await,
                Code::PermissionDenied,
            )?;
            policy.store(USAGE | CREATE_GRANT | SELECT, Ordering::SeqCst);
        } else {
            for client in [&mut bob_a, &mut bob_b] {
                client.set_header("erica-request-id", REQUEST);
                assert_eq!(client.execute_update(CREATE.into(), None).await?, 0);
            }
            assert_eq!(values_for_sql(&mut bob_a, READ).await?, [41]);
            assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
            let snapshot = catalog_a.scoped_snapshot().await?;
            assert_eq!(snapshot.views()[&path].identity, initial_identity);
        }
        assert_eq!(
            catalog_a.scoped_snapshot().await?.version(),
            a_before + u64::from(phase != 0)
        );
        assert_eq!(
            catalog_b.scoped_snapshot().await?.version(),
            b_before + u64::from(phase != 0)
        );
        drop((bob_a, bob_b));
        stop.send(()).ok();
        serving.join_next().await.unwrap()??;
    }
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_drop_view_isolated_and_replay_never_drops_replacement() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), check_scoped_view_drop()).await?
}

async fn check_scoped_view_drop() -> Result<()> {
    const DROP: &str = "DROP VIEW erica.public.orders_summary";
    const READ: &str = "SELECT value FROM erica.public.orders_summary";
    const SOURCE: &str = "SELECT value FROM erica.public.orders";
    const REQUEST: &str = "132152a9-8824-482f-8ae7-166738f18238";
    const USAGE: u8 = 1;
    const ROLE: u8 = 2;
    const SELECT: u8 = 4;
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, database, schema, orders) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    let view = lance::resolved_path("erica", "public", "orders_summary");
    let role = Uuid::new_v4();
    let seed_view = |catalog: Arc<LanceCatalog>, owner| {
        let path = view.clone();
        async move {
            let identity = NamespaceIdentity::new(owner);
            let change = CatalogChange::CreateView {
                path,
                definition: lance::ViewDefinition {
                    query: SOURCE.into(),
                    dependencies: [lance::resolved_path("erica", "public", "orders")].into(),
                    root_resolution: true,
                    identity: Some(identity),
                },
            };
            let snapshot = catalog.scoped_snapshot().await?;
            let intent = snapshot.prepare_create_view(&change).await?;
            snapshot.publish_create_view(&intent, &change).await?;
            Ok::<_, anyhow::Error>(identity)
        }
    };
    let original = seed_view(catalog_a.clone(), NamespaceOwner::Role(role)).await?;
    let foreign = seed_view(catalog_b.clone(), NamespaceOwner::User(BOB_ID)).await?;
    let a_before = catalog_a.scoped_snapshot().await?.version();
    let b_before = catalog_b.scoped_snapshot().await?.version();
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let passwords = passwords(root.path())?;
    let grants = Arc::new(AtomicU8::new(USAGE | ROLE | SELECT));

    for phase in 0..3 {
        let mut config = ScopedReadConfig::new(
            passwords.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
        .with_local_write_journal("a", catalog_a.clone(), root.path().join("drop-journal-a"))
        .with_local_write_journal(
            "b",
            catalog_b.clone(),
            root.path().join("drop-journal-b"),
        );
        if phase > 0 {
            config = config.with_drop_view();
        }
        // Seed a new same-owner view between the first deletion and the replay.
        let replacement = if phase == 2 {
            Some(seed_view(catalog_a.clone(), NamespaceOwner::Role(role)).await?)
        } else {
            None
        };
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(10);
        let (selected_a, selected_b, policy) =
            (catalog_a.clone(), catalog_b.clone(), grants.clone());
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(match (caller.principal(), warehouse.as_str()) {
                    (Some("alice"), "a") => Some((selected_a.clone(), ALICE_ID)),
                    (Some("bob"), "a") => Some((selected_a.clone(), BOB_ID)),
                    (Some("bob"), "b" | "b-read") => Some((selected_b.clone(), BOB_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let mut access = match caller.principal() {
                    Some("alice") => ScopedReadAccess::new(ALICE_ID),
                    _ => ScopedReadAccess::new(BOB_ID),
                };
                if caller.principal() == Some("bob") && warehouse == "a" {
                    let bits = policy.load(Ordering::SeqCst);
                    if bits & USAGE != 0 {
                        access = access.with_usage(database).with_usage(schema);
                    }
                    if bits & ROLE != 0 {
                        access = access.with_role(role);
                    }
                    if bits & SELECT != 0 {
                        access = access.with_select(orders);
                    }
                }
                std::future::ready(Ok(Some(access)))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let mut serving = tokio::task::JoinSet::new();
        serving.spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let connect = |warehouse, user, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut bob_a = connect("a", "bob", BOB_PASSWORD).await?;
        let mut bob_b = connect("b", "bob", BOB_PASSWORD).await?;
        bob_a.set_header(WAREHOUSE_HEADER, "b");
        assert_eq!(
            namespace_sql_info(&mut bob_a).await?,
            [phase == 0, false, false]
        );
        if phase == 0 {
            bob_a.set_header("erica-request-id", REQUEST);
            expect_code(
                bob_a.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(
                catalog_a.scoped_snapshot().await?.views()[&view].identity,
                Some(original)
            );
        } else if phase == 1 {
            expect_code(
                bob_a.execute_update(DROP.into(), None).await,
                Code::InvalidArgument,
            )?;
            bob_a.set_header("erica-request-id", REQUEST);
            let mut unbound = connect("b-read", "bob", BOB_PASSWORD).await?;
            unbound.set_header("erica-request-id", REQUEST);
            expect_code(
                unbound.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            let mut alice = connect("a", "alice", ALICE_PASSWORD).await?;
            alice.set_header("erica-request-id", REQUEST);
            expect_code(
                alice.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            for sql in [
                "DROP VIEW IF EXISTS erica.public.orders_summary",
                "DROP VIEW erica.public.orders_summary CASCADE",
                "DROP VIEW erica.public.orders_summary RESTRICT",
                "DROP VIEW erica.public.orders_summary, erica.public.other",
                "DROP VIEW erica.public.orders_summary; SELECT 1",
                "DROP VIEW erica.public.orders",
            ] {
                assert!(
                    bob_a.execute_update(sql.into(), None).await.is_err(),
                    "{sql}"
                );
            }
            for bits in [USAGE | SELECT, ROLE | SELECT] {
                grants.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_a.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            grants.store(USAGE | ROLE | SELECT, Ordering::SeqCst);
            assert_eq!(values_for_sql(&mut bob_a, READ).await?, [41]);
            let ticket = issue(&mut bob_a, READ).await?;
            // Ownership and ancestor USAGE suffice. Base-table SELECT isn't needed to drop.
            grants.store(USAGE | ROLE, Ordering::SeqCst);
            assert_eq!(bob_a.execute_update(DROP.into(), None).await?, 0);
            grants.store(USAGE | ROLE | SELECT, Ordering::SeqCst);
            rejected(&mut bob_a, &ticket, Code::PermissionDenied).await?;
            assert!(bob_a.execute(READ.into(), None).await.is_err());
            assert_eq!(values_for_sql(&mut bob_a, SOURCE).await?, [41]);
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before + 1);
            assert_eq!(bob_a.execute_update(DROP.into(), None).await?, 0);
        } else {
            assert_ne!(replacement, Some(original));
            bob_a.set_header("erica-request-id", REQUEST);
            for bits in [USAGE | SELECT, ROLE | SELECT] {
                grants.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_a.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            grants.store(USAGE | ROLE | SELECT, Ordering::SeqCst);
            expect_code(
                bob_a.execute_update(format!("{DROP};"), None).await,
                Code::InvalidArgument,
            )?;
            assert_eq!(bob_a.execute_update(DROP.into(), None).await?, 0);
            let snapshot = catalog_a.scoped_snapshot().await?;
            assert_eq!(snapshot.version(), a_before + 2);
            assert_eq!(snapshot.views()[&view].identity, replacement);
            assert_eq!(values_for_sql(&mut bob_a, READ).await?, [41]);
        }
        let snapshot_b = catalog_b.scoped_snapshot().await?;
        assert_eq!(snapshot_b.version(), b_before);
        assert_eq!(snapshot_b.views()[&view].identity, Some(foreign));
        assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
        assert_eq!(values_for_sql(&mut bob_b, SOURCE).await?, [73]);
        drop((bob_a, bob_b));
        stop.send(()).ok();
        serving.join_next().await.unwrap()??;
    }
    services.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_drop_table_isolated_and_replay_never_drops_replacement() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), check_scoped_table_drop()).await?
}

async fn check_scoped_table_drop() -> Result<()> {
    const DROP: &str = "DROP TABLE erica.public.orders";
    const READ: &str = "SELECT value FROM erica.public.orders";
    const REQUEST: &str = "617be204-d8ce-4afd-bf85-18e1b92d5868";
    const USAGE: u8 = 1;
    const ROLE: u8 = 2;
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, database, schema, orders) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    let table = lance::resolved_path("erica", "public", "orders");
    let protected = lance::resolved_path("erica", "public", "protected_orders");
    let role = Uuid::new_v4();
    let owning_role = NamespaceOwner::Role(role);
    let original = NamespaceIdentity {
        id: orders,
        owner: owning_role,
    };
    publish_catalog_fixture(
        &catalog_a,
        &CatalogChange::SetRelationOwner {
            path: table.clone(),
            kind: lance::RelationKind::Table,
            expected: Some(NamespaceIdentity {
                id: orders,
                owner: NamespaceOwner::User(ALICE_ID),
            }),
            identity: original,
        },
    )
    .await?;
    seed_int_table_owned(&a, "protected_orders", 52, owning_role).await?;
    let a_snapshot = catalog_a.scoped_snapshot().await?;
    let hidden_view = CatalogChange::CreateView {
        path: lance::resolved_path("erica", "public", "private_summary"),
        definition: lance::ViewDefinition {
            query: "SELECT value FROM erica.public.protected_orders".into(),
            dependencies: [protected].into(),
            root_resolution: true,
            identity: Some(NamespaceIdentity::new(NamespaceOwner::User(ALICE_ID))),
        },
    };
    let intent = a_snapshot.prepare_create_view(&hidden_view).await?;
    a_snapshot
        .publish_create_view(&intent, &hidden_view)
        .await?;
    let a_before = catalog_a.scoped_snapshot().await?.version();
    let b_before = catalog_b.scoped_snapshot().await?.version();
    let (mut services, scheduler) = cluster(
        root.path(),
        ExecutionExtensions::new()
            .with_scan_storage_resolver(LocalScopes([("a", a.clone()), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let passwords = passwords(root.path())?;
    let grants = Arc::new(AtomicU8::new(USAGE | ROLE));
    let journal_a = root.path().join("table-drop-a");
    let journal_b = root.path().join("table-drop-b");

    for phase in 0..3 {
        let mut config = ScopedReadConfig::new(
            passwords.clone(),
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
        )
        .with_local_write_journal("a", catalog_a.clone(), &journal_a)
        .with_local_write_journal("b", catalog_b.clone(), &journal_b);
        let replacement = if phase == 2 {
            Some(seed_int_table_owned(&a, "orders", 99, owning_role).await?)
        } else {
            None
        };
        if phase > 0 {
            config = config.with_drop_table();
        }
        if phase == 2 {
            config = config.with_conditional_drops();
        }
        config.scheduler = format!("df://127.0.0.1:{scheduler}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        config.execution_timeout = Duration::from_secs(10);
        let (selected_a, selected_b, policy) =
            (catalog_a.clone(), catalog_b.clone(), grants.clone());
        let frontend = FrontendServer::start_scoped_reads(
            config,
            ExecutionExtensions::new(),
            move |caller: ExtensionCaller, warehouse: String| {
                std::future::ready(Ok(match (caller.principal(), warehouse.as_str()) {
                    (Some("alice"), "a") => Some((selected_a.clone(), ALICE_ID)),
                    (Some("bob"), "a") => Some((selected_a.clone(), BOB_ID)),
                    (Some("bob"), "b" | "b-read") => Some((selected_b.clone(), BOB_ID)),
                    _ => None,
                }))
            },
            move |caller: ExtensionCaller, warehouse: String| {
                let mut access = match caller.principal() {
                    Some("alice") => ScopedReadAccess::new(ALICE_ID).with_select(orders),
                    _ => ScopedReadAccess::new(BOB_ID),
                };
                if caller.principal() == Some("bob") && warehouse == "a" {
                    let bits = policy.load(Ordering::SeqCst);
                    access = access.with_select(orders);
                    if bits & USAGE != 0 {
                        access = access.with_usage(database).with_usage(schema);
                    }
                    if bits & ROLE != 0 {
                        access = access.with_role(role);
                    }
                }
                std::future::ready(Ok(Some(access)))
            },
        )
        .await?;
        let endpoint = endpoint(&frontend, ca.clone())?;
        let (stop, closed) = tokio::sync::oneshot::channel();
        let mut serving = tokio::task::JoinSet::new();
        serving.spawn(frontend.serve(async {
            let _ = closed.await;
        }));
        let connect = |warehouse, user, password| {
            let endpoint = endpoint.clone();
            async move {
                let mut client = Client::new(endpoint.connect().await?);
                client.set_header(WAREHOUSE_HEADER, warehouse);
                client.handshake(user, password).await?;
                Ok::<_, anyhow::Error>(client)
            }
        };
        let mut alice = connect("a", "alice", ALICE_PASSWORD).await?;
        let mut bob_a = connect("a", "bob", BOB_PASSWORD).await?;
        let mut bob_b = connect("b", "bob", BOB_PASSWORD).await?;
        bob_a.set_header(WAREHOUSE_HEADER, "b");
        assert_eq!(
            namespace_sql_info(&mut bob_a).await?,
            [phase == 0, false, false]
        );
        if phase == 0 {
            bob_a.set_header("erica-request-id", REQUEST);
            expect_code(
                bob_a.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            assert_eq!(values_for_sql(&mut bob_a, READ).await?, [41]);
        } else if phase == 1 {
            expect_code(
                bob_a.execute_update(DROP.into(), None).await,
                Code::InvalidArgument,
            )?;
            bob_a.set_header("erica-request-id", REQUEST);
            let mut unbound = connect("b-read", "bob", BOB_PASSWORD).await?;
            unbound.set_header("erica-request-id", REQUEST);
            expect_code(
                unbound.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            alice.set_header("erica-request-id", REQUEST);
            assert_eq!(values_for_sql(&mut alice, READ).await?, [41]);
            expect_code(
                alice.execute_update(DROP.into(), None).await,
                Code::PermissionDenied,
            )?;
            for sql in [
                "DROP TABLE IF EXISTS erica.public.orders",
                "DROP TABLE erica.public.orders CASCADE",
                "DROP TABLE erica.public.orders RESTRICT",
                "DROP TABLE erica.public.orders, erica.public.protected_orders",
                "DROP TABLE erica.public.orders; SELECT 1",
                "DROP TABLE erica.public.private_summary",
                "CREATE TABLE erica.public.new_table (value BIGINT)",
            ] {
                assert!(
                    bob_a.execute_update(sql.into(), None).await.is_err(),
                    "{sql}"
                );
            }
            for bits in [USAGE, ROLE] {
                grants.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_a.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            grants.store(USAGE | ROLE, Ordering::SeqCst);
            assert!(bob_a
                .execute(
                    "SELECT value FROM erica.public.private_summary".into(),
                    None
                )
                .await
                .is_err());
            let before = std::fs::read(journal_a.join("operations.json"))?;
            expect_code(
                bob_a
                    .execute_update("DROP TABLE erica.public.protected_orders".into(), None)
                    .await,
                Code::FailedPrecondition,
            )?;
            assert_eq!(std::fs::read(journal_a.join("operations.json"))?, before);
            assert_eq!(catalog_a.scoped_snapshot().await?.version(), a_before);
            assert_eq!(
                values_for_sql(
                    &mut bob_a,
                    "SELECT value FROM erica.public.protected_orders"
                )
                .await?,
                [52]
            );

            let ticket = issue(&mut bob_a, READ).await?;
            assert_eq!(bob_a.execute_update(DROP.into(), None).await?, 0);
            rejected(&mut bob_a, &ticket, Code::PermissionDenied).await?;
            assert!(bob_a.execute(READ.into(), None).await.is_err());
            let dropped = catalog_a.scoped_snapshot().await?;
            assert!(!dropped.ownership().relations.contains_key(&table));
            assert_eq!(dropped.version(), a_before + 1);
            assert_eq!(bob_a.execute_update(DROP.into(), None).await?, 0);
        } else {
            assert_ne!(replacement, Some(original.id));
            bob_a.set_header("erica-request-id", REQUEST);
            for bits in [USAGE, ROLE] {
                grants.store(bits, Ordering::SeqCst);
                expect_code(
                    bob_a.execute_update(DROP.into(), None).await,
                    Code::PermissionDenied,
                )?;
            }
            grants.store(USAGE | ROLE, Ordering::SeqCst);
            let before = std::fs::read(journal_a.join("operations.json"))?;
            expect_code(
                bob_a.execute_update(format!("{DROP};"), None).await,
                Code::InvalidArgument,
            )?;
            assert_eq!(bob_a.execute_update(DROP.into(), None).await?, 0);
            assert_eq!(std::fs::read(journal_a.join("operations.json"))?, before);
            let snapshot = catalog_a.scoped_snapshot().await?;
            assert_eq!(snapshot.version(), a_before + 2);
            assert_eq!(
                snapshot.ownership().relations[&table].1.unwrap().id,
                replacement.unwrap()
            );
            assert_eq!(values_for_sql(&mut bob_a, READ).await?, [99]);
            let missing = "DROP TABLE IF EXISTS erica.public.later";
            bob_a.set_header("erica-request-id", Uuid::new_v4().to_string());
            expect_code(
                bob_a.execute_update(missing.into(), None).await,
                Code::PermissionDenied,
            )?;
            bob_b.set_header("erica-request-id", Uuid::new_v4().to_string());
            assert_eq!(bob_b.execute_update(missing.into(), None).await?, 0);
            assert_eq!(catalog_b.scoped_snapshot().await?.version(), b_before);
            let new_id = seed_int_table(&root.path().join("b"), "later", 91, BOB_ID).await?;
            let bound = catalog_b.scoped_snapshot().await?;
            assert_eq!(bob_b.execute_update(missing.into(), None).await?, 0);
            let after = catalog_b.scoped_snapshot().await?;
            assert_eq!(after.version(), bound.version());
            assert_eq!(
                after.ownership().relations[&lance::resolved_path("erica", "public", "later")]
                    .1
                    .unwrap()
                    .id,
                new_id
            );
            bob_b.set_header("erica-request-id", Uuid::new_v4().to_string());
            assert_eq!(bob_b.execute_update(missing.into(), None).await?, 0);
            assert!(!catalog_b
                .scoped_snapshot()
                .await?
                .ownership()
                .relations
                .contains_key(&lance::resolved_path("erica", "public", "later")));
        }
        assert_eq!(
            catalog_b.scoped_snapshot().await?.version(),
            b_before + if phase == 2 { 2 } else { 0 }
        );
        assert_eq!(values_for_sql(&mut bob_b, READ).await?, [73]);
        drop((alice, bob_a, bob_b));
        stop.send(()).ok();
        serving.join_next().await.unwrap()??;
    }
    services.shutdown().await;
    Ok(())
}

async fn publish_catalog_fixture(catalog: &LanceCatalog, change: &CatalogChange) -> Result<()> {
    lance::publish_catalog_change(
        &lance::prepare_catalog_write(catalog.root()).await?,
        change,
        None,
        Default::default(),
    )
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn scoped_insert_select_checks_every_source_in_the_bound_warehouse() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), check_scoped_inserts(true)).await?
}

async fn check_scoped_inserts(insert_select: bool) -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, database, schema, table) = seed_orders(&a, "a", 41, ALICE_ID).await?;
    let (catalog_b, ..) = seed_orders(&b, "b", 73, BOB_ID).await?;
    let source_a = seed_int_table(&a, "staging_orders", 111, ALICE_ID).await?;
    seed_int_table(&b, "staging_orders", 222, BOB_ID).await?;
    if insert_select {
        lance::publish_catalog_change(
            &lance::prepare_catalog_write(a.to_str().unwrap()).await?,
            &CatalogChange::CreateView {
                path: ["erica", "public", "staging_view"]
                    .map(String::from)
                    .to_vec(),
                definition: lance::ViewDefinition {
                    query: "SELECT value FROM erica.public.staging_orders".into(),
                    dependencies: [["erica", "public", "staging_orders"]
                        .map(String::from)
                        .to_vec()]
                    .into(),
                    root_resolution: true,
                    identity: Some(NamespaceIdentity::new(NamespaceOwner::User(ALICE_ID))),
                },
            },
            None,
            Default::default(),
        )
        .await?;
    }
    let (mut services, scheduler_port) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let journal_a = root.path().join("journal-a");
    let journal_b = root.path().join("journal-b");
    let mut config = ScopedReadConfig::new(passwords(root.path())?, tls)
        .with_local_write_journal("a", catalog_a.clone(), &journal_a)
        .with_local_write_journal("b", catalog_b.clone(), &journal_b)
        .with_insert_values();
    if insert_select {
        config = config.with_insert_select();
    }
    config.scheduler = format!("df://127.0.0.1:{scheduler_port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    config.execution_timeout = Duration::from_secs(10);
    let grant = Arc::new(AtomicU8::new(0));
    let policy = grant.clone();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |caller: ExtensionCaller, warehouse: String| {
            let binding = match (caller.principal(), warehouse.as_str()) {
                (Some("alice"), "a") => Some((catalog_a.clone(), ALICE_ID)),
                (Some("bob"), "a") => Some((catalog_a.clone(), BOB_ID)),
                (Some("bob"), "b") => Some((catalog_b.clone(), BOB_ID)),
                // A readable alias with no journal must not pick up another warehouse's journal.
                (Some("bob"), "b-read") => Some((catalog_b.clone(), BOB_ID)),
                _ => None,
            };
            async move { Ok(binding) }
        },
        move |caller: ExtensionCaller, warehouse: String| {
            let access = match (caller.principal(), warehouse.as_str()) {
                (Some("alice"), "a") => ScopedReadAccess::new(ALICE_ID),
                (Some("bob"), "a") => match policy.load(Ordering::SeqCst) {
                    0 => ScopedReadAccess::new(BOB_ID)
                        .with_usage(database)
                        .with_usage(schema)
                        .with_select(table),
                    1 => ScopedReadAccess::new(BOB_ID).with_insert(table),
                    3 => ScopedReadAccess::new(BOB_ID)
                        .with_usage(database)
                        .with_usage(schema)
                        .with_insert(table)
                        .with_select(source_a),
                    _ => ScopedReadAccess::new(BOB_ID)
                        .with_usage(database)
                        .with_usage(schema)
                        .with_insert(table),
                },
                _ => ScopedReadAccess::new(BOB_ID),
            };
            async move { Ok(Some(access)) }
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    services.spawn(frontend.serve(std::future::pending()));

    let mut alice = Client::new(endpoint.connect().await?);
    alice.set_header(WAREHOUSE_HEADER, "a");
    alice.handshake("alice", ALICE_PASSWORD).await?;
    alice.set_header(WAREHOUSE_HEADER, "b");
    let mut bob_a = Client::new(endpoint.connect().await?);
    bob_a.set_header(WAREHOUSE_HEADER, "a");
    bob_a.handshake("bob", BOB_PASSWORD).await?;
    let mut bob_b = Client::new(endpoint.connect().await?);
    bob_b.set_header(WAREHOUSE_HEADER, "b");
    bob_b.handshake("bob", BOB_PASSWORD).await?;
    let mut no_journal = Client::new(endpoint.connect().await?);
    no_journal.set_header(WAREHOUSE_HEADER, "b-read");
    no_journal.handshake("bob", BOB_PASSWORD).await?;

    let select = "SELECT value FROM erica.public.orders ORDER BY value";
    let insert = "INSERT INTO erica.public.orders (value) VALUES (99), (100)";
    let request_id = "24bfe5ae-40b3-4a44-a3ff-987a42640bd7";
    alice.set_header("erica-request-id", request_id);
    bob_b.set_header("erica-request-id", request_id);
    expect_code(
        no_journal.execute_update(insert.into(), None).await,
        Code::PermissionDenied,
    )?;
    assert_eq!(values_for_sql(&mut bob_a, select).await?, [41]);
    expect_code(
        bob_a.execute_update(insert.into(), None).await,
        Code::PermissionDenied,
    )?;
    grant.store(1, Ordering::SeqCst);
    expect_code(
        bob_a.execute_update(insert.into(), None).await,
        Code::PermissionDenied,
    )?;
    assert_eq!(alice.execute_update(insert.into(), None).await?, 2);
    assert_eq!(alice.execute_update(insert.into(), None).await?, 2);
    assert_eq!(values_for_sql(&mut alice, select).await?, [41, 99, 100]);
    assert_eq!(values_for_sql(&mut bob_b, select).await?, [73]);
    assert_eq!(bob_b.execute_update(insert.into(), None).await?, 2);
    assert_eq!(values_for_sql(&mut bob_b, select).await?, [73, 99, 100]);

    grant.store(2, Ordering::SeqCst);
    // A grant does not let another principal replay our request ID.
    bob_a.set_header("erica-request-id", request_id);
    expect_code(
        bob_a.execute_update(insert.into(), None).await,
        Code::PermissionDenied,
    )?;
    bob_a.set_header("erica-request-id", "e90de95b-469d-4766-ae3a-8ff4f3754b54");
    let bob_insert = "INSERT INTO erica.public.orders VALUES (+101)";
    assert_eq!(bob_a.execute_update(bob_insert.into(), None).await?, 1);
    expect_code(
        bob_a.execute(select.into(), None).await,
        Code::InvalidArgument,
    )?;
    grant.store(0, Ordering::SeqCst);
    expect_code(
        bob_a.execute_update(bob_insert.into(), None).await,
        Code::PermissionDenied,
    )?;
    for sql in [
        "INSERT INTO erica.public.orders SELECT 102",
        "INSERT INTO erica.public.orders VALUES ((SELECT MAX(value) FROM erica.public.orders))",
        "INSERT INTO erica.public.orders VALUES (abs(-42))",
        "DROP TABLE erica.public.orders",
        "DELETE FROM orders WHERE value = 41",
    ] {
        expect_code(
            alice.execute_update(sql.into(), None).await,
            Code::Unimplemented,
        )?;
    }
    assert_eq!(
        values_for_sql(&mut alice, select).await?,
        [41, 99, 100, 101]
    );
    let copy = "INSERT INTO erica.public.orders SELECT value FROM erica.public.staging_orders";
    if insert_select {
        let id = "c42725bb-e049-4a28-8468-1dc6ef30ad8f";
        for client in [&mut bob_a, &mut bob_b, &mut alice] {
            client.set_header("erica-request-id", id);
        }
        expect_code(
            no_journal.execute_update(copy.into(), None).await,
            Code::PermissionDenied,
        )?;
        expect_code(
            bob_a.execute_update(copy.into(), None).await,
            Code::PermissionDenied,
        )?;
        grant.store(2, Ordering::SeqCst);
        expect_code(
            bob_a.execute_update(copy.into(), None).await,
            Code::InvalidArgument,
        )?;
        assert_eq!(
            values_for_sql(&mut alice, select).await?,
            [41, 99, 100, 101]
        );
        assert_eq!(alice.execute_update(copy.into(), None).await?, 1);
        assert_eq!(alice.execute_update(copy.into(), None).await?, 1);
        assert_eq!(
            values_for_sql(&mut alice, select).await?,
            [41, 99, 100, 101, 111]
        );
        assert_eq!(bob_b.execute_update(copy.into(), None).await?, 1);
        assert_eq!(
            values_for_sql(&mut bob_b, select).await?,
            [73, 99, 100, 222]
        );

        let bob_request = "c077575d-241f-4c2c-b1fc-31fa53c1ef17";
        bob_a.set_header("erica-request-id", bob_request);
        grant.store(3, Ordering::SeqCst); // Destination INSERT, not SELECT.
        let hidden_source = "INSERT INTO erica.public.orders SELECT value FROM erica.public.staging_orders WHERE EXISTS (SELECT 1 FROM erica.public.orders)";
        expect_code(
            bob_a.execute_update(hidden_source.into(), None).await,
            Code::InvalidArgument,
        )?;
        let search = "INSERT INTO erica.public.orders SELECT value FROM fts_search('erica.public.staging_orders', 'x')";
        expect_code(
            bob_a.execute_update(search.into(), None).await,
            Code::Unimplemented,
        )?;
        let view = "SELECT value FROM erica.public.staging_view";
        assert_eq!(values_for_sql(&mut alice, view).await?, [111]);
        expect_code(
            alice
                .execute_update(format!("INSERT INTO erica.public.orders {view}"), None)
                .await,
            Code::InvalidArgument,
        )?;
        let system =
            "INSERT INTO erica.public.orders SELECT count(*) FROM information_schema.tables";
        expect_code(
            alice.execute_update(system.into(), None).await,
            Code::Unimplemented,
        )?;
        let cte_copy = "INSERT INTO erica.public.orders WITH batch_rows AS (SELECT value FROM erica.public.staging_orders) SELECT value FROM batch_rows";
        assert_eq!(bob_a.execute_update(cte_copy.into(), None).await?, 1);
        grant.store(2, Ordering::SeqCst);
        expect_code(
            bob_a.execute_update(cte_copy.into(), None).await,
            Code::InvalidArgument,
        )?;
        assert_eq!(
            values_for_sql(&mut alice, select).await?,
            [41, 99, 100, 101, 111, 111]
        );
    } else {
        expect_code(
            alice.execute_update(copy.into(), None).await,
            Code::Unimplemented,
        )?;
    }
    for (dir, count) in [
        (journal_a, if insert_select { 4 } else { 2 }),
        (journal_b, if insert_select { 2 } else { 1 }),
    ] {
        let ledger: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("operations.json"))?)?;
        let operations = ledger["operations"].as_object().unwrap();
        assert_eq!(operations.len(), count);
        assert!(operations.values().all(|op| op["state"] == "committed"));
    }
    services.shutdown().await;
    Ok(())
}

async fn seed_orders(
    root: &Path,
    scope: &str,
    value: i64,
    owner: Uuid,
) -> Result<(Arc<LanceCatalog>, Uuid, Uuid, Uuid)> {
    seed_orders_values(root, scope, vec![value], owner).await
}

async fn seed_orders_values(
    root: &Path,
    scope: &str,
    values: Vec<i64>,
    owner: Uuid,
) -> Result<(Arc<LanceCatalog>, Uuid, Uuid, Uuid)> {
    std::fs::create_dir(root)?;
    let root = root.to_str().unwrap();
    let catalog = Arc::new(LanceCatalog::open_scoped(root, scope, Default::default()).await?);
    let owned = || NamespaceIdentity::new(NamespaceOwner::User(owner));
    let (database, schema) = (owned(), owned());
    for (path, identity) in [(vec!["erica"], database), (vec!["erica", "public"], schema)] {
        lance::publish_catalog_change(
            &lance::prepare_catalog_write(root).await?,
            &CatalogChange::CreateOwnedNamespace {
                path: path.into_iter().map(String::from).collect(),
                if_not_exists: false,
                identity,
            },
            None,
            Default::default(),
        )
        .await?;
    }
    let table = seed_int_table_owned_values(
        Path::new(root),
        "orders",
        values,
        NamespaceOwner::User(owner),
    )
    .await?;
    Ok((catalog, database.id, schema.id, table))
}

async fn seed_int_table(root: &Path, name: &str, value: i64, owner: Uuid) -> Result<Uuid> {
    seed_int_table_owned(root, name, value, NamespaceOwner::User(owner)).await
}

async fn seed_int_table_owned(
    root: &Path,
    name: &str,
    value: i64,
    owner: NamespaceOwner,
) -> Result<Uuid> {
    seed_int_table_owned_values(root, name, vec![value], owner).await
}

async fn seed_int_table_owned_values(
    root: &Path,
    name: &str,
    values: Vec<i64>,
    owner: NamespaceOwner,
) -> Result<Uuid> {
    let root = root.to_str().unwrap();
    let table = NamespaceIdentity::new(owner);
    let batch = RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(values)) as _)])?;
    let batch_schema = batch.schema();
    lance::publish_catalog_change(
        &lance::prepare_catalog_write(root).await?,
        &CatalogChange::CreateOwnedTable {
            path: ["erica", "public", name].map(String::from).to_vec(),
            if_not_exists: false,
            identity: table,
        },
        Some(Box::new(RecordBatchIterator::new(
            [Ok(batch)],
            batch_schema,
        ))),
        Default::default(),
    )
    .await?;
    Ok(table.id)
}

struct LocalScopes([(&'static str, PathBuf); 2]);

#[tonic::async_trait]
impl ScanStorageResolver for LocalScopes {
    async fn resolve(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        let path = Path::new(uri.strip_prefix("file://").unwrap_or(uri));
        self.0
            .iter()
            .any(|(name, root)| *name == scope && path.starts_with(root))
            .then_some(ScanStorage::Local)
    }

    async fn resolve_append(&self, scope: &str, uri: &str) -> Option<ScanStorage> {
        self.resolve(scope, uri).await
    }
}

async fn check_scoped_sessions() -> Result<()> {
    let root = tempfile::tempdir()?;
    let a = root.path().join("a");
    let b = root.path().join("b");
    let (catalog_a, [database_a, public_a, orders_a, payroll_a, summary_a]) =
        seed(&a, "a", "payroll", 41, ALICE_ID).await?;
    let (catalog_b, _) = seed(&b, "b", "only_b", 73, BOB_ID).await?;
    let (mut services, scheduler_port) = cluster(
        root.path(),
        ExecutionExtensions::new().with_scan_storage_resolver(LocalScopes([("a", a), ("b", b)])),
    )
    .await?;
    let tls = test_tls(root.path())?;
    let ca = std::fs::read(&tls.cert)?;
    let journal_a = root.path().join("journal-a");
    let journal_b = root.path().join("journal-b");
    let mut config = ScopedReadConfig::new(passwords(root.path())?, tls)
        .with_local_write_journal("a", catalog_a.clone(), &journal_a)
        .with_local_write_journal("b", catalog_b.clone(), &journal_b);
    config.scheduler = format!("df://127.0.0.1:{scheduler_port}");
    config.flight_bind = ([127, 0, 0, 1], 0).into();
    config.execution_timeout = Duration::from_secs(15);
    let revoked = Arc::new(AtomicBool::new(false));
    let unavailable = Arc::new(AtomicBool::new(false));
    let bob_access = Arc::new(AtomicU8::new(0));
    let policy_bob = bob_access.clone();
    let payroll_grant = Arc::new(AtomicBool::new(false));
    let check_payroll = payroll_grant.clone();
    let summary_grant = Arc::new(AtomicBool::new(false));
    let check_summary = summary_grant.clone();
    let select_revoked = revoked.clone();
    let check_revoked = revoked.clone();
    let check_unavailable = unavailable.clone();
    let frontend = FrontendServer::start_scoped_reads(
        config,
        ExecutionExtensions::new(),
        move |caller: ExtensionCaller, requested: String| {
            let catalog = match (caller.principal(), requested.as_str()) {
                (Some("alice"), "a") if !select_revoked.load(Ordering::SeqCst) => {
                    Some((catalog_a.clone(), ALICE_ID))
                }
                (Some("bob"), "a") => Some((catalog_a.clone(), BOB_ID)),
                (Some("bob"), "b") => Some((catalog_b.clone(), BOB_ID)),
                _ => None,
            };
            async move { Ok(catalog) }
        },
        move |caller: ExtensionCaller, bound: String| {
            let decision = match (caller.principal(), bound.as_str()) {
                (Some("alice"), "a") if check_unavailable.load(Ordering::SeqCst) => {
                    Err(anyhow::anyhow!("private host error"))
                }
                (Some("alice"), "a") => Ok((!check_revoked.load(Ordering::SeqCst))
                    .then_some(ScopedReadAccess::new(ALICE_ID))),
                (Some("bob"), "b") => Ok(Some(ScopedReadAccess::new(BOB_ID))),
                (Some("bob"), "a") => {
                    let access = ScopedReadAccess::new(BOB_ID);
                    let access = match policy_bob.load(Ordering::SeqCst) {
                        0 => access.with_usage(database_a).with_usage(public_a),
                        1 => access
                            .with_usage(database_a)
                            .with_usage(public_a)
                            .with_select(orders_a),
                        2 => access.with_select(orders_a),
                        // Simulate the host remapping Bob's login after he logged in.
                        _ => ScopedReadAccess::new(ALICE_ID),
                    };
                    let access = if check_payroll.load(Ordering::SeqCst) {
                        access.with_select(payroll_a)
                    } else {
                        access
                    };
                    let access = if check_summary.load(Ordering::SeqCst) {
                        access.with_select(summary_a)
                    } else {
                        access
                    };
                    Ok(Some(access))
                }
                _ => Ok(None),
            };
            async move { decision }
        },
    )
    .await?;
    let endpoint = endpoint(&frontend, ca)?;
    assert!(journal_a.join("operations.json").is_file());
    assert!(journal_b.join("operations.json").is_file());
    services.spawn(frontend.serve(std::future::pending()));

    let mut flight = FlightServiceClient::new(endpoint.connect().await?);
    for (password, headers, code) in [
        (ALICE_PASSWORD, &[][..], Code::InvalidArgument),
        (ALICE_PASSWORD, &["a", "b"][..], Code::InvalidArgument),
        (ALICE_PASSWORD, &["b"][..], Code::PermissionDenied),
        ("wrong-password", &["a"][..], Code::Unauthenticated),
    ] {
        let mut request = tonic::Request::new(futures::stream::empty::<HandshakeRequest>());
        let basic = STANDARD.encode(format!("alice:{password}"));
        request
            .metadata_mut()
            .insert("authorization", format!("Basic {basic}").parse()?);
        for header in headers {
            request
                .metadata_mut()
                .append(WAREHOUSE_HEADER, header.parse()?);
        }
        expect_code(
            flight.handshake(request).await.map_err(FlightError::from),
            code,
        )?;
    }
    let mut alice = Client::new(endpoint.connect().await?);
    alice.set_header(WAREHOUSE_HEADER, "a");
    alice.handshake("alice", ALICE_PASSWORD).await?;
    let mut bob = Client::new(endpoint.connect().await?);
    bob.set_header(WAREHOUSE_HEADER, "b");
    bob.handshake("bob", BOB_PASSWORD).await?;

    // A later request may carry any header, but the session cannot switch catalogs.
    alice.set_header(WAREHOUSE_HEADER, "b");
    let (a_ticket, b_ticket) = tokio::try_join!(
        issue(&mut alice, "SELECT value FROM erica.public.orders"),
        issue(&mut bob, "SELECT value FROM erica.public.orders"),
    )?;
    rejected(&mut bob, &a_ticket, Code::NotFound).await?;
    rejected(&mut alice, &b_ticket, Code::NotFound).await?;
    let (a_values, b_values) =
        tokio::try_join!(values(&mut alice, &a_ticket), values(&mut bob, &b_ticket))?;
    assert_eq!(a_values, [41]);
    assert_eq!(b_values, [73]);

    for (client, own, other) in [
        (&mut alice, "payroll", "only_b"),
        (&mut bob, "only_b", "payroll"),
    ] {
        expect_code(
            client
                .execute(format!("SELECT value FROM erica.public.{other}"), None)
                .await,
            Code::InvalidArgument,
        )?;
        assert_eq!(
            values_for_sql(client, &format!("SELECT value FROM erica.public.{own}"))
                .await?
                .len(),
            1
        );
        let schemas = client
            .get_db_schemas(CommandGetDbSchemas {
                catalog: Some("erica".into()),
                ..Default::default()
            })
            .await?;
        let all_schemas =
            text_column(client, schemas.endpoint[0].ticket.clone().unwrap(), 1).await?;
        assert!(
            all_schemas.iter().any(|name| name == own),
            "{all_schemas:?}"
        );
        assert!(
            !all_schemas.iter().any(|name| name == other),
            "{all_schemas:?}"
        );
        let tables = client
            .get_tables(CommandGetTables {
                catalog: Some("erica".into()),
                table_types: vec!["TABLE".into()],
                ..Default::default()
            })
            .await?;
        let names = text_column(client, tables.endpoint[0].ticket.clone().unwrap(), 2).await?;
        let mut expected = [own, "orders"];
        expected.sort();
        assert_eq!(names, expected);
        let info = issue(client, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'BASE TABLE' ORDER BY table_name").await?;
        assert_eq!(text_column(client, info, 0).await?, expected);
    }

    // Same warehouse, same database/schema USAGE, but no table privilege.
    let mut bob_a = Client::new(endpoint.connect().await?);
    bob_a.set_header(WAREHOUSE_HEADER, "a");
    bob_a.handshake("bob", BOB_PASSWORD).await?;
    let payroll = "SELECT value FROM erica.public.payroll";
    let orders = "SELECT value FROM erica.public.orders";
    assert_eq!(values_for_sql(&mut alice, payroll).await?, [41]);
    expect_code(
        bob_a.execute(payroll.into(), None).await,
        Code::InvalidArgument,
    )?;
    expect_code(
        bob_a.prepare(payroll.into(), None).await,
        Code::InvalidArgument,
    )?;
    assert!(public_tables(&mut bob_a).await?.is_empty());
    assert!(sql_public_tables(&mut bob_a).await?.is_empty());
    check_scoped_fts(&mut alice, &mut bob_a, &mut bob, &payroll_grant).await?;
    check_scoped_vector(&mut alice, &mut bob_a, &mut bob, &payroll_grant).await?;
    check_scoped_views(
        &mut alice,
        &mut bob_a,
        &mut bob,
        &payroll_grant,
        &summary_grant,
    )
    .await?;

    bob_access.store(1, Ordering::SeqCst);
    assert_eq!(public_tables(&mut bob_a).await?, ["orders"]);
    assert_eq!(sql_public_tables(&mut bob_a).await?, ["orders"]);
    assert_eq!(values_for_sql(&mut bob_a, orders).await?, [41]);
    expect_code(
        bob_a.execute(payroll.into(), None).await,
        Code::InvalidArgument,
    )?;
    let statement_ticket = issue(&mut bob_a, orders).await?;
    let metadata = bob_a
        .get_tables(CommandGetTables {
            catalog: Some("erica".into()),
            ..Default::default()
        })
        .await?
        .endpoint[0]
        .ticket
        .clone()
        .unwrap();
    let mut bob_prepared = bob_a.prepare(orders.into(), None).await?;
    bob_access.store(0, Ordering::SeqCst);
    rejected(&mut bob_a, &statement_ticket, Code::PermissionDenied).await?;
    rejected(&mut bob_a, &metadata, Code::PermissionDenied).await?;
    expect_code(bob_prepared.execute().await, Code::PermissionDenied)?;
    // A table SELECT grant alone is insufficient without ancestor USAGE.
    bob_access.store(2, Ordering::SeqCst);
    expect_code(
        bob_a.execute(orders.into(), None).await,
        Code::InvalidArgument,
    )?;
    expect_code(
        bob_a
            .execute(
                "SELECT * FROM vector_indexes('erica.public.orders')".into(),
                None,
            )
            .await,
        Code::InvalidArgument,
    )?;
    assert!(public_tables(&mut bob_a).await?.is_empty());
    bob_access.store(3, Ordering::SeqCst);
    expect_code(
        bob_a.execute(payroll.into(), None).await,
        Code::PermissionDenied,
    )?;
    expect_code(bob_a.get_catalogs().await, Code::Unauthenticated)?;
    assert_eq!(values_for_sql(&mut bob, orders).await?, [73]);

    let mut prepared = alice
        .prepare("SELECT value FROM erica.public.orders".into(), None)
        .await?;
    let result = prepared.execute().await?;
    assert_eq!(
        values(&mut alice, result.endpoint[0].ticket.as_ref().unwrap()).await?,
        [41]
    );
    alice.set_header("erica-request-id", "24bfe5ae-40b3-4a44-a3ff-987a42640bd7");
    expect_code(
        alice
            .execute_update("INSERT INTO erica.public.orders VALUES (99)".into(), None)
            .await,
        Code::PermissionDenied,
    )?;
    expect_code(
        alice
            .execute("SELECT * FROM system.write_operations".into(), None)
            .await,
        Code::InvalidArgument,
    )?;
    for directory in [journal_a, journal_b] {
        let ledger: serde_json::Value =
            serde_json::from_slice(&std::fs::read(directory.join("operations.json"))?)?;
        assert_eq!(ledger["operations"], serde_json::json!({}));
    }
    expect_code(
        alice
            .prepare("DROP TABLE erica.public.orders".into(), None)
            .await,
        Code::InvalidArgument,
    )?;
    assert_eq!(
        values_for_sql(&mut alice, "SELECT value FROM erica.public.orders").await?,
        [41]
    );

    let sql = "SELECT value FROM erica.public.orders";
    let retryable_ticket = issue(&mut alice, sql).await?;
    let revoked_ticket = issue(&mut alice, sql).await?;
    unavailable.store(true, Ordering::SeqCst);
    match alice.do_get(retryable_ticket.clone()).await {
        Err(FlightError::Tonic(status)) => {
            assert_eq!(status.code(), Code::Unavailable);
            assert!(!status.message().contains("private host error"));
        }
        Err(error) => return Err(error.into()),
        Ok(_) => anyhow::bail!("ticket was admitted while the access check was unavailable"),
    }
    unavailable.store(false, Ordering::SeqCst);
    assert_eq!(values(&mut alice, &retryable_ticket).await?, [41]);

    revoked.store(true, Ordering::SeqCst);
    // The first request to observe denial cannot use a previously issued ticket.
    rejected(&mut alice, &revoked_ticket, Code::PermissionDenied).await?;
    expect_code(alice.execute(sql.into(), None).await, Code::Unauthenticated)?;
    expect_code(alice.get_catalogs().await, Code::Unauthenticated)?;
    expect_code(prepared.execute().await, Code::Unauthenticated)?;
    assert_eq!(values_for_sql(&mut bob, sql).await?, [73]);

    // Regrant allows a fresh login, not reuse of the revoked token or ticket.
    revoked.store(false, Ordering::SeqCst);
    rejected(&mut alice, &revoked_ticket, Code::Unauthenticated).await?;
    let mut new_alice = Client::new(endpoint.connect().await?);
    new_alice.set_header(WAREHOUSE_HEADER, "a");
    new_alice.handshake("alice", ALICE_PASSWORD).await?;
    rejected(&mut new_alice, &revoked_ticket, Code::NotFound).await?;
    assert_eq!(values_for_sql(&mut new_alice, sql).await?, [41]);
    services.shutdown().await;
    Ok(())
}

async fn check_scoped_fts(
    alice: &mut Client,
    bob_a: &mut Client,
    bob_b: &mut Client,
    payroll_grant: &AtomicBool,
) -> Result<()> {
    let payroll = "SELECT value FROM fts_search('erica.public.payroll','body','salary')";
    let list = "SELECT index_name FROM fts_indexes('erica.public.payroll')";
    assert_eq!(values_for_sql(alice, payroll).await?, [41]);
    let nested = format!("WITH hits AS ({payroll}) SELECT value FROM hits");
    assert_eq!(values_for_sql(alice, &nested).await?, [41]);
    expect_code(
        bob_a.execute(payroll.into(), None).await,
        Code::InvalidArgument,
    )?;
    expect_code(
        bob_b.execute(payroll.into(), None).await,
        Code::InvalidArgument,
    )?;
    let list_ticket = issue(alice, list).await?;
    // Payroll has an existing vector index, but no inverted index.
    assert!(text_column(alice, list_ticket, 0).await?.is_empty());
    for denied in [&mut *bob_a, &mut *bob_b] {
        expect_code(
            denied.execute(list.into(), None).await,
            Code::InvalidArgument,
        )?;
    }

    let orders = "SELECT value FROM fts_search('erica.public.orders','body','salary')";
    assert_eq!(values_for_sql(alice, orders).await?, [41]);
    assert_eq!(values_for_sql(bob_b, orders).await?, [73]);

    payroll_grant.store(true, Ordering::SeqCst);
    assert_eq!(values_for_sql(bob_a, payroll).await?, [41]);
    let granted_list = issue(bob_a, list).await?;
    assert!(text_column(bob_a, granted_list, 0).await?.is_empty());
    let unused_list = issue(bob_a, list).await?;
    rejected(bob_b, &unused_list, Code::NotFound).await?;
    let mut prepared_list = bob_a.prepare(list.into(), None).await?;
    assert!(prepared_list.execute().await.is_ok());
    let ticket = issue(bob_a, payroll).await?;
    let mut prepared = bob_a.prepare(payroll.into(), None).await?;
    let info = prepared.execute().await?;
    assert_eq!(
        values(bob_a, info.endpoint[0].ticket.as_ref().unwrap()).await?,
        [41]
    );
    payroll_grant.store(false, Ordering::SeqCst);
    rejected(bob_a, &ticket, Code::PermissionDenied).await?;
    rejected(bob_a, &unused_list, Code::PermissionDenied).await?;
    expect_code(prepared_list.execute().await, Code::PermissionDenied)?;
    expect_code(prepared.execute().await, Code::PermissionDenied)?;
    expect_code(
        bob_a.execute(list.into(), None).await,
        Code::InvalidArgument,
    )?;
    assert_eq!(values_for_sql(alice, payroll).await?, [41]);
    Ok(())
}

async fn check_scoped_vector(
    alice: &mut Client,
    bob_a: &mut Client,
    bob_b: &mut Client,
    payroll_grant: &AtomicBool,
) -> Result<()> {
    for search in ["vector_search", "vector_search_ann"] {
        let options = if search == "vector_search_ann" {
            ",'l2',1"
        } else {
            ""
        };
        let query = |table| {
            format!(
            "SELECT value FROM {search}('erica.public.{table}','embedding',[1,0]{options}) ORDER BY _distance LIMIT 1"
        )
        };
        let payroll = query("payroll");
        let orders = query("orders");
        assert_eq!(values_for_sql(alice, &payroll).await?, [41]);
        assert_eq!(values_for_sql(alice, &orders).await?, [41]);
        assert_eq!(values_for_sql(bob_b, &orders).await?, [73]);
        expect_code(
            bob_a.execute(payroll.clone(), None).await,
            Code::InvalidArgument,
        )?;
        expect_code(
            bob_b.execute(payroll.clone(), None).await,
            Code::InvalidArgument,
        )?;

        payroll_grant.store(true, Ordering::SeqCst);
        let mut prepared = bob_a.prepare(payroll.clone(), None).await?;
        let info = prepared.execute().await?;
        assert_eq!(
            values(bob_a, info.endpoint[0].ticket.as_ref().unwrap()).await?,
            [41]
        );
        let ticket = issue(bob_a, &payroll).await?;
        payroll_grant.store(false, Ordering::SeqCst);
        rejected(bob_a, &ticket, Code::PermissionDenied).await?;
        expect_code(prepared.execute().await, Code::PermissionDenied)?;
        expect_code(bob_a.execute(payroll, None).await, Code::InvalidArgument)?;
    }
    let list = "SELECT index_name FROM vector_indexes('erica.public.payroll')";
    let own = issue(alice, list).await?;
    assert_eq!(text_column(alice, own, 0).await?.len(), 1);
    for denied in [&mut *bob_a, &mut *bob_b] {
        expect_code(
            denied.execute(list.into(), None).await,
            Code::InvalidArgument,
        )?;
    }
    payroll_grant.store(true, Ordering::SeqCst);
    let ticket = issue(bob_a, list).await?;
    let mut prepared = bob_a.prepare(list.into(), None).await?;
    assert!(prepared.execute().await.is_ok());
    rejected(bob_b, &ticket, Code::NotFound).await?;
    payroll_grant.store(false, Ordering::SeqCst);
    rejected(bob_a, &ticket, Code::PermissionDenied).await?;
    expect_code(prepared.execute().await, Code::PermissionDenied)?;
    let mixed = "SELECT f.value FROM fts_search('erica.public.orders','body','salary') f \
        JOIN vector_search('erica.public.orders','embedding',[1,0]) v ON f.value = v.value";
    assert_eq!(values_for_sql(alice, mixed).await?, [41]);
    assert_eq!(values_for_sql(bob_b, mixed).await?, [73]);
    Ok(())
}

async fn check_scoped_views(
    alice: &mut Client,
    bob_a: &mut Client,
    bob_b: &mut Client,
    payroll_grant: &AtomicBool,
    summary_grant: &AtomicBool,
) -> Result<()> {
    let payroll = "SELECT value FROM erica.public.payroll_summary";
    let orders = "SELECT value FROM erica.public.orders_summary";
    assert_eq!(values_for_sql(alice, payroll).await?, [41]);
    assert_eq!(values_for_sql(alice, orders).await?, [41]);
    assert_eq!(values_for_sql(bob_b, orders).await?, [73]);
    expect_code(
        alice
            .execute(
                "SELECT value FROM erica.public.mismatched_summary".into(),
                None,
            )
            .await,
        Code::InvalidArgument,
    )?;
    expect_code(
        bob_b.execute(payroll.into(), None).await,
        Code::InvalidArgument,
    )?;
    let types = alice.get_table_types().await?;
    assert!(
        text_column(alice, types.endpoint[0].ticket.clone().unwrap(), 0)
            .await?
            .contains(&"VIEW".into())
    );
    assert_eq!(
        visible_views(alice).await?,
        ["orders_summary", "payroll_summary"]
    );
    assert_eq!(
        visible_views(bob_b).await?,
        ["only_b_summary", "orders_summary"]
    );

    assert_eq!(values_for_sql(alice,
        "SELECT COUNT(*) FROM information_schema.views WHERE table_name = 'payroll_summary' AND definition IS NULL"
    ).await?, [1]);
    expect_code(
        alice
            .execute_update("DROP VIEW erica.public.payroll_summary".into(), None)
            .await,
        Code::PermissionDenied,
    )?;

    // Either grant alone is insufficient.
    for (has_view, has_table) in [(true, false), (false, true)] {
        summary_grant.store(has_view, Ordering::SeqCst);
        payroll_grant.store(has_table, Ordering::SeqCst);
        expect_code(
            bob_a.execute(payroll.into(), None).await,
            Code::InvalidArgument,
        )?;
        assert!(visible_views(bob_a).await?.is_empty());
    }
    summary_grant.store(true, Ordering::SeqCst);
    let mut prepared = bob_a.prepare(payroll.into(), None).await?;
    let info = prepared.execute().await?;
    assert_eq!(
        values(bob_a, info.endpoint[0].ticket.as_ref().unwrap()).await?,
        [41]
    );
    let ticket = issue(bob_a, payroll).await?;
    let metadata = view_ticket(bob_a).await?;
    assert_eq!(visible_views(bob_a).await?, ["payroll_summary"]);

    payroll_grant.store(false, Ordering::SeqCst);
    rejected(bob_a, &ticket, Code::PermissionDenied).await?;
    rejected(bob_a, &metadata, Code::PermissionDenied).await?;
    expect_code(prepared.execute().await, Code::PermissionDenied)?;
    assert!(visible_views(bob_a).await?.is_empty());
    summary_grant.store(false, Ordering::SeqCst);
    Ok(())
}

async fn view_ticket(client: &mut Client) -> Result<Ticket> {
    let info = client
        .get_tables(CommandGetTables {
            catalog: Some("erica".into()),
            db_schema_filter_pattern: Some("public".into()),
            table_types: vec!["VIEW".into()],
            ..Default::default()
        })
        .await?;
    Ok(info.endpoint[0].ticket.clone().unwrap())
}

async fn visible_views(client: &mut Client) -> Result<Vec<String>> {
    let flight = view_ticket(client).await?;
    let flight = text_column(client, flight, 2).await?;
    let sql = issue(client, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_type = 'VIEW' ORDER BY table_name").await?;
    assert_eq!(text_column(client, sql, 0).await?, flight);
    Ok(flight)
}

fn expect_code<T>(result: Result<T, FlightError>, expected: Code) -> Result<()> {
    match result {
        Err(FlightError::Tonic(status)) if status.code() == expected => Ok(()),
        Err(error) => Err(error).context(format!("expected Flight SQL {expected:?}")),
        Ok(_) => anyhow::bail!("unexpected Flight SQL success; expected {expected:?}"),
    }
}

async fn public_tables(client: &mut Client) -> Result<Vec<String>> {
    let info = client
        .get_tables(CommandGetTables {
            catalog: Some("erica".into()),
            db_schema_filter_pattern: Some("public".into()),
            ..Default::default()
        })
        .await?;
    text_column(client, info.endpoint[0].ticket.clone().unwrap(), 2).await
}

async fn sql_public_tables(client: &mut Client) -> Result<Vec<String>> {
    let ticket = issue(client, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY table_name").await?;
    text_column(client, ticket, 0).await
}

const ALICE_ID: Uuid = Uuid::from_u128(1);
const BOB_ID: Uuid = Uuid::from_u128(2);

async fn seed(
    root: &Path,
    scope: &str,
    exclusive: &str,
    value: i64,
    owner: Uuid,
) -> Result<(Arc<LanceCatalog>, [Uuid; 5])> {
    seed_with_text(root, scope, exclusive, value, owner, "salary statement").await
}

async fn seed_with_text(
    root: &Path,
    scope: &str,
    exclusive: &str,
    value: i64,
    owner: Uuid,
    body: &str,
) -> Result<(Arc<LanceCatalog>, [Uuid; 5])> {
    std::fs::create_dir(root)?;
    let root = root.to_str().unwrap();
    let catalog = Arc::new(LanceCatalog::open_scoped(root, scope, Default::default()).await?);
    let owned = || NamespaceIdentity::new(NamespaceOwner::User(owner));
    let database = owned();
    let public = owned();
    let orders = owned();
    for (path, identity) in [
        (vec!["erica"], database),
        (vec!["erica", "public"], public),
        (vec!["erica", exclusive], owned()),
    ] {
        let intent = lance::prepare_catalog_write(root).await?;
        lance::publish_catalog_change(
            &intent,
            &CatalogChange::CreateOwnedNamespace {
                path: path.into_iter().map(String::from).collect(),
                if_not_exists: false,
                identity,
            },
            None,
            Default::default(),
        )
        .await?;
    }
    let exclusive_table = owned();
    for (name, identity) in [("orders", orders), (exclusive, exclusive_table)] {
        let embedding = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            [Some([Some(1.0), Some(0.0)])],
            2,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("value", DataType::Int64, false),
            Field::new("body", DataType::Utf8, false),
            Field::new("embedding", embedding.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![value])),
                Arc::new(StringArray::from(vec![body])),
                Arc::new(embedding),
            ],
        )?;
        let intent = lance::prepare_catalog_write(root).await?;
        lance::publish_catalog_change(
            &intent,
            &CatalogChange::CreateOwnedTable {
                path: ["erica", "public", name].map(String::from).to_vec(),
                if_not_exists: false,
                identity,
            },
            Some(Box::new(RecordBatchIterator::new([Ok(batch)], schema))),
            Default::default(),
        )
        .await?;
    }
    // Provision indexes outside the read-only frontend, on disposable local data.
    let fixture = LanceCatalog::open(root).await?;
    let ctx = SessionContext::new();
    for name in ["orders", exclusive] {
        let table = fixture.table(name).await?;
        let index = lance::FtsTable::create_vector(
            &table,
            "embedding".into(),
            "fixture_vector".into(),
            1,
            "l2".into(),
        )?;
        ctx.read_table(Arc::new(index))?.collect().await?;
    }
    let exclusive_view = owned();
    for (name, base, dependency, identity) in [
        ("orders_summary".to_owned(), "orders", "orders", owned()),
        (
            format!("{exclusive}_summary"),
            exclusive,
            exclusive,
            exclusive_view,
        ),
        (
            "mismatched_summary".to_owned(),
            exclusive,
            "orders",
            owned(),
        ),
    ] {
        let intent = lance::prepare_catalog_write(root).await?;
        lance::publish_catalog_change(
            &intent,
            &CatalogChange::CreateView {
                path: vec!["erica".into(), "public".into(), name],
                definition: lance::ViewDefinition {
                    query: format!("SELECT value FROM erica.public.{base}"),
                    dependencies: [["erica", "public", dependency].map(String::from).to_vec()]
                        .into(),
                    root_resolution: true,
                    identity: Some(identity),
                },
            },
            None,
            Default::default(),
        )
        .await?;
    }
    Ok((
        catalog,
        [
            database.id,
            public.id,
            orders.id,
            exclusive_table.id,
            exclusive_view.id,
        ],
    ))
}

async fn cluster(
    root: &Path,
    worker_extensions: ExecutionExtensions,
) -> Result<(tokio::task::JoinSet<Result<()>>, u16)> {
    let [scheduler_port, port, grpc_port] = reserve_ports()?;
    // A JoinSet aborts all services even if an assertion fails or we time out.
    let mut services = tokio::task::JoinSet::new();
    services.spawn(start_scheduler(
        SchedulerConfig {
            bind_port: scheduler_port,
            ..Default::default()
        },
        ExecutionExtensions::new(),
    ));
    while tokio::net::TcpStream::connect(("127.0.0.1", scheduler_port))
        .await
        .is_err()
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let shuffle = root.join("shuffle");
    std::fs::create_dir(&shuffle)?;
    services.spawn(start_executor(
        ExecutorProcessConfig {
            scheduler_host: "127.0.0.1".into(),
            scheduler_port,
            port,
            grpc_port,
            external_host: Some("127.0.0.1".into()),
            concurrent_tasks: 2,
            work_dir: Some(shuffle.to_str().unwrap().into()),
            ..Default::default()
        },
        worker_extensions,
    ));
    Ok((services, scheduler_port))
}

const ALICE_PASSWORD: &str = "fixture-password-for-alice";
const BOB_PASSWORD: &str = "fixture-password-for-bob";

fn passwords(root: &Path) -> Result<PathBuf> {
    let auth = root.join("passwords");
    // NamedTempFile is private by default, as the password-file loader requires.
    let file = tempfile::NamedTempFile::new_in(root)?;
    std::fs::write(
        file.path(),
        format!(
            "alice {}\nbob {}\n",
            password_verifier(ALICE_PASSWORD.as_bytes())?,
            password_verifier(BOB_PASSWORD.as_bytes())?,
        ),
    )?;
    file.persist(&auth)?;
    Ok(auth)
}

fn endpoint(frontend: &FrontendServer, ca: Vec<u8>) -> Result<Endpoint> {
    Ok(
        Endpoint::from_shared(format!("https://{}", frontend.local_addr()?))?.tls_config(
            ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(Certificate::from_pem(ca)),
        )?,
    )
}

fn reserve_ports() -> Result<[u16; 3]> {
    let listeners = [
        TcpListener::bind(("127.0.0.1", 0))?,
        TcpListener::bind(("127.0.0.1", 0))?,
        TcpListener::bind(("127.0.0.1", 0))?,
    ];
    let [scheduler, flight, grpc] = listeners;
    Ok([
        scheduler.local_addr()?.port(),
        flight.local_addr()?.port(),
        grpc.local_addr()?.port(),
    ])
}

fn test_tls(root: &Path) -> Result<FrontendTls> {
    let cert = root.join("localhost.pem");
    let key = root.join("localhost-key.pem");
    let output = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
        ])
        .arg(&key)
        .arg("-out")
        .arg(&cert)
        .output()
        .context("invoke openssl for the TLS fixture")?;
    ensure!(
        output.status.success(),
        "openssl failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(FrontendTls { cert, key })
}

async fn run_fixture_cli(
    binary: &Path,
    endpoint: &Endpoint,
    root: &Path,
    user: &str,
    password: &str,
    arguments: &[&str],
) -> Result<std::process::Output> {
    ensure!(
        binary.is_absolute(),
        "use an absolute RUSTY_LAKE_TEST_CLIENT_CLI path"
    );
    let port = endpoint
        .uri()
        .port_u16()
        .context("missing fixture TLS port")?;
    let password_file = root.join("cli-password");
    std::fs::write(&password_file, password)?;
    Ok(tokio::process::Command::new(binary)
        .current_dir(root)
        .env_clear()
        .kill_on_drop(true)
        .args([
            "--uri",
            &format!("https://localhost:{port}"),
            "--user",
            user,
            "--ca-cert",
        ])
        .arg(root.join("localhost.pem"))
        .arg("--password-file")
        .arg(password_file)
        .args(arguments)
        .output()
        .await?)
}

fn assert_cli_row(output: std::process::Output, value: &str) -> Result<()> {
    ensure!(
        output.status.success(),
        "CLI query failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    ensure!(
        String::from_utf8_lossy(&output.stdout)
            .split('|')
            .any(|cell| cell.trim() == value),
        "missing query value {value} in CLI output"
    );
    Ok(())
}

async fn login(endpoint: &Endpoint, user: &str, password: &str) -> Result<Client> {
    let mut client = Client::new(endpoint.connect().await?);
    client.handshake(user, password).await?;
    Ok(client)
}

async fn issue(client: &mut Client, sql: &str) -> Result<Ticket> {
    let info = client.execute(sql.into(), None).await?;
    let [endpoint] = info.endpoint.as_slice() else {
        anyhow::bail!("expected one frontend result endpoint")
    };
    assert!(
        endpoint.location.is_empty(),
        "Flight SQL advertised a backend address"
    );
    endpoint
        .ticket
        .clone()
        .context("missing Flight SQL query ticket")
}

async fn rejected(client: &mut Client, ticket: &Ticket, expected: Code) -> Result<()> {
    match client.do_get(ticket.clone()).await {
        Err(FlightError::Tonic(status)) if status.code() == expected => Ok(()),
        Err(error) => Err(error).context(format!("expected Flight SQL {expected:?}")),
        Ok(_) => anyhow::bail!("unexpectedly accepted a result ticket; expected {expected:?}"),
    }
}

async fn values_for_sql(client: &mut Client, sql: &str) -> Result<Vec<i64>> {
    let ticket = issue(client, sql).await?;
    values(client, &ticket).await
}

async fn text_column(client: &mut Client, ticket: Ticket, column: usize) -> Result<Vec<String>> {
    let batches: Vec<_> = client.do_get(ticket).await?.try_collect().await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(column)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .flatten()
                .map(str::to_owned)
        })
        .collect())
}

async fn values(client: &mut Client, ticket: &Ticket) -> Result<Vec<i64>> {
    let batches: Vec<_> = client.do_get(ticket.clone()).await?.try_collect().await?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect())
}
