use std::{collections::HashMap, sync::Mutex, time::SystemTime};

use arrow_flight::Action;
use controller::SessionStore;

use super::*;

#[derive(Default)]
pub(super) struct SharedSessions(Mutex<HashMap<[u8; 32], Vec<u8>>>);

#[tonic::async_trait]
impl SessionStore for SharedSessions {
    async fn insert(&self, key: [u8; 32], record: Vec<u8>, _: SystemTime) -> Result<bool> {
        let mut records = self.0.lock().unwrap();
        if records.contains_key(&key) {
            return Ok(false);
        }
        records.insert(key, record);
        Ok(true)
    }

    async fn get(&self, key: [u8; 32]) -> Result<Option<Vec<u8>>> {
        Ok(self.0.lock().unwrap().get(&key).cloned())
    }

    async fn remove(&self, key: [u8; 32]) -> Result<()> {
        self.0.lock().unwrap().remove(&key);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires OpenSSL and disposable loopback TLS and Ballista services"]
async fn one_token_works_on_every_frontend_until_logout() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), check_shared_sessions()).await?
}

async fn check_shared_sessions() -> Result<()> {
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
    let store: Arc<dyn SessionStore> = Arc::new(SharedSessions::default());
    let mut endpoints = Vec::new();
    for _ in 0..2 {
        let mut config = ScopedReadConfig::new_with_identity_provider(
            FrontendTls {
                cert: tls.cert.clone(),
                key: tls.key.clone(),
            },
            TestIdentity,
        )
        .with_shared_sessions(store.clone());
        config.scheduler = format!("df://127.0.0.1:{scheduler_port}");
        config.flight_bind = ([127, 0, 0, 1], 0).into();
        let catalog = catalog.clone();
        let frontend = FrontendServer::start_scoped_reads(
            config,
            execution.clone(),
            move |_, requested| {
                let result = (requested == "a").then(|| (catalog.clone(), ALICE_ID));
                async move { Ok(result) }
            },
            |_, _| async { Ok(Some(ScopedReadAccess::new(ALICE_ID))) },
        )
        .await?;
        endpoints.push(endpoint(&frontend, ca.clone())?);
        services.spawn(frontend.serve(std::future::pending()));
    }
    let sql = "SELECT value FROM erica.public.orders";
    let mut on_a = Client::new(endpoints[0].connect().await?);
    on_a.set_header(WAREHOUSE_HEADER, "a");
    on_a.handshake("alias", "accepted").await?;
    let token = on_a.token().context("missing token")?.clone();

    // The same token reaches the second frontend without signing in again.
    let mut on_b = Client::new(endpoints[1].connect().await?);
    on_b.set_token(token.clone());
    assert_eq!(values_for_sql(&mut on_b, sql).await?, [41]);
    assert_eq!(values_for_sql(&mut on_a, sql).await?, [41]);

    // Logging out on the second frontend ends the session on both.
    let mut close = tonic::Request::new(Action {
        r#type: "CloseSession".into(),
        // An empty CloseSessionRequest message.
        body: Default::default(),
    });
    close
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse()?);
    FlightServiceClient::new(endpoints[1].connect().await?)
        .do_action(close)
        .await?;
    expect_code(on_a.get_catalogs().await, Code::Unauthenticated)?;
    expect_code(on_b.get_catalogs().await, Code::Unauthenticated)?;
    services.shutdown().await;
    Ok(())
}
