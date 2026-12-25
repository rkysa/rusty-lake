use super::*;

#[tokio::test]
async fn expired_sessions_do_not_authenticate() {
    let token = "x".repeat(43);
    let key = Sha256::digest(token.as_bytes()).into();
    let auth = Auth::new(
        Users::File(HashMap::new()),
        SessionLimits {
            ttl: Duration::from_secs(900),
            max_sessions: 2,
            max_password_checks: 2,
        },
    )
    .unwrap();
    auth.sessions.lock().unwrap().insert(
        key,
        Session {
            principal: "alice".into(),
            credential: SessionCredential::Unversioned,
            scope: SessionScope::Fixed,
            expires: Instant::now(),
        },
    );
    assert_eq!(
        auth.authenticate(&token).await.err().unwrap().code(),
        tonic::Code::Unauthenticated
    );
    auth.sessions.lock().unwrap().get_mut(&key).unwrap().expires = Instant::now() + auth.limits.ttl;
    assert_eq!(
        auth.authenticate(&token)
            .await
            .unwrap()
            .principal
            .as_deref(),
        Some("alice")
    );
    auth.close(&key).await.unwrap();
    assert_eq!(
        auth.authenticate(&token).await.err().unwrap().code(),
        tonic::Code::Unauthenticated
    );
}

struct CurrentIdentity(VerifiedIdentity);

#[tonic::async_trait]
impl VersionedIdentityProvider for CurrentIdentity {
    async fn authenticate(&self, _: &str, _: &str) -> anyhow::Result<Option<VerifiedIdentity>> {
        Ok(Some(self.0))
    }

    async fn is_current(&self, stamp: VerifiedIdentity) -> anyhow::Result<bool> {
        Ok(stamp == self.0)
    }
}

#[tokio::test]
async fn versioned_login_at_capacity_reclaims_only_older_sessions_for_that_principal() {
    fn identity(principal: u128, revision: u64) -> VerifiedIdentity {
        VerifiedIdentity {
            principal_id: uuid::Uuid::from_u128(principal),
            credential_revision: std::num::NonZeroU64::new(revision).unwrap(),
        }
    }
    let current = identity(1, 2);
    let auth = Auth::new(
        Users::ScopedIdentity {
            provider: ScopedIdentityProvider::Versioned(Arc::new(CurrentIdentity(current))),
            catalog_free: None,
        },
        SessionLimits {
            ttl: Duration::from_secs(900),
            max_sessions: 4,
            max_password_checks: 2,
        },
    )
    .unwrap();
    for (key, stamp) in [
        ([1; 32], identity(1, 1)),
        ([2; 32], current),
        ([3; 32], identity(1, 3)),
        ([4; 32], identity(2, 1)),
    ] {
        auth.sessions.lock().unwrap().insert(
            key,
            Session {
                principal: identity_principal(stamp.principal_id),
                credential: SessionCredential::Versioned(stamp),
                scope: SessionScope::CatalogFree(stamp.principal_id),
                expires: Instant::now() + auth.limits.ttl,
            },
        );
    }
    let login = |stamp: VerifiedIdentity| {
        auth.finish_login(
            identity_principal(stamp.principal_id),
            SessionCredential::Versioned(stamp),
            SessionScope::CatalogFree(stamp.principal_id),
        )
    };
    assert_eq!(
        login(identity(1, 4)).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(auth.sessions.lock().unwrap().len(), 4);
    assert!(auth.local_session(&[1; 32]).is_ok());

    login(current).await.unwrap();
    assert_eq!(auth.sessions.lock().unwrap().len(), 4);
    assert!(auth.local_session(&[1; 32]).is_err());
    for key in [2, 3, 4] {
        assert!(auth.local_session(&[key; 32]).is_ok());
    }
    assert_eq!(
        login(current).await.unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
}

mod shared {
    use std::{
        future,
        sync::atomic::{AtomicBool, Ordering},
        time::SystemTime,
    };

    use lance::LanceCatalog;
    use tonic::Code;

    use super::*;
    use crate::{
        warehouse::{journals::ScopedJournals, ScopedWarehouses, WAREHOUSE_HEADER},
        ScopedReadAccess, SessionStore,
    };

    #[derive(Default)]
    struct Memory {
        records: Mutex<HashMap<[u8; 32], Vec<u8>>>,
        down: AtomicBool,
    }

    impl Memory {
        fn check(&self) -> anyhow::Result<()> {
            anyhow::ensure!(!self.down.load(Ordering::SeqCst), "store down");
            Ok(())
        }
    }

    #[tonic::async_trait]
    impl SessionStore for Memory {
        async fn insert(
            &self,
            key: [u8; 32],
            record: Vec<u8>,
            _: SystemTime,
        ) -> anyhow::Result<bool> {
            self.check()?;
            let mut records = self.records.lock().unwrap();
            Ok(match records.entry(key) {
                std::collections::hash_map::Entry::Occupied(_) => false,
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(record);
                    true
                }
            })
        }

        async fn get(&self, key: [u8; 32]) -> anyhow::Result<Option<Vec<u8>>> {
            self.check()?;
            Ok(self.records.lock().unwrap().get(&key).cloned())
        }

        async fn remove(&self, key: [u8; 32]) -> anyhow::Result<()> {
            self.check()?;
            self.records.lock().unwrap().remove(&key);
            Ok(())
        }
    }

    fn limits(ttl: Duration) -> SessionLimits {
        SessionLimits {
            ttl,
            max_sessions: 4,
            max_password_checks: 2,
        }
    }

    fn frontend(store: &Arc<Memory>, ttl: Duration) -> Arc<Auth> {
        Auth::configured(
            Users::File(HashMap::new()),
            limits(ttl),
            None,
            Some(store.clone()),
        )
        .unwrap()
    }

    async fn login(auth: &Auth, scope: SessionScope) -> Result<(String, [u8; 32]), Status> {
        let header = auth
            .finish_login("alice".into(), SessionCredential::Unversioned, scope)
            .await?;
        let token = header.to_str().unwrap().strip_prefix("Bearer ").unwrap();
        Ok((token.to_owned(), Sha256::digest(token.as_bytes()).into()))
    }

    #[tokio::test]
    async fn login_and_logout_apply_on_every_frontend() {
        let store = Arc::new(Memory::default());
        let (a, b) = (
            frontend(&store, Duration::from_secs(900)),
            frontend(&store, Duration::from_secs(900)),
        );
        let (token, key) = login(&a, SessionScope::Fixed).await.unwrap();
        for auth in [&a, &b] {
            let caller = auth.authenticate(&token).await.unwrap();
            assert_eq!(caller.principal.as_deref(), Some("alice"));
            assert_eq!(caller.session, Some(key));
        }
        a.close(&key).await.unwrap();
        for auth in [&a, &b] {
            assert_eq!(
                auth.authenticate(&token).await.err().unwrap().code(),
                Code::Unauthenticated
            );
        }
    }

    #[tokio::test]
    async fn logout_on_another_frontend_ends_a_cached_session() {
        let store = Arc::new(Memory::default());
        let (a, b) = (
            frontend(&store, Duration::from_secs(900)),
            frontend(&store, Duration::from_secs(900)),
        );
        let (token, key) = login(&a, SessionScope::Fixed).await.unwrap();
        b.authenticate(&token).await.unwrap();
        b.close(&key).await.unwrap();
        assert_eq!(
            a.authenticate(&token).await.err().unwrap().code(),
            Code::Unauthenticated
        );
    }

    #[tokio::test]
    async fn expired_shared_sessions_are_rejected() {
        let store = Arc::new(Memory::default());
        let a = frontend(&store, Duration::ZERO);
        let b = frontend(&store, Duration::from_secs(900));
        let (token, _) = login(&a, SessionScope::Fixed).await.unwrap();
        assert_eq!(
            b.authenticate(&token).await.err().unwrap().code(),
            Code::Unauthenticated
        );
    }

    #[tokio::test]
    async fn an_unavailable_store_fails_closed() {
        let store = Arc::new(Memory::default());
        let a = frontend(&store, Duration::from_secs(900));
        let (token, _) = login(&a, SessionScope::Fixed).await.unwrap();
        store.down.store(true, Ordering::SeqCst);
        assert_eq!(
            a.authenticate(&token).await.err().unwrap().code(),
            Code::Unavailable
        );
        assert_eq!(
            login(&a, SessionScope::Fixed).await.err().unwrap().code(),
            Code::Unavailable
        );
        assert_eq!(a.sessions.lock().unwrap().len(), 1);
    }

    async fn warehouses(catalog: Arc<LanceCatalog>, principal: uuid::Uuid) -> ScopedWarehouses {
        ScopedWarehouses::new(
            move |_, name| {
                future::ready(Ok((name == "acme").then(|| (catalog.clone(), principal))))
            },
            move |_, _| future::ready(Ok(Some(ScopedReadAccess::new(principal)))),
            ScopedJournals::open(Vec::new()).await.unwrap(),
        )
    }

    #[tokio::test]
    async fn warehouse_sessions_rebind_on_another_frontend() {
        let temp = tempfile::tempdir().unwrap();
        let catalog = Arc::new(
            LanceCatalog::open_scoped(temp.path().to_str().unwrap(), "acme", Default::default())
                .await
                .unwrap(),
        );
        let alice = uuid::Uuid::from_u128(1);
        let store = Arc::new(Memory::default());
        let frontend = |principal| {
            let (catalog, store) = (catalog.clone(), store.clone());
            async move {
                Auth::configured(
                    Users::File(HashMap::new()),
                    limits(Duration::from_secs(900)),
                    Some(warehouses(catalog, principal).await),
                    Some(store),
                )
                .unwrap()
            }
        };
        let (a, b) = (frontend(alice).await, frontend(alice).await);
        let mut metadata = MetadataMap::new();
        metadata.insert(WAREHOUSE_HEADER, "acme".parse().unwrap());
        let binding = a
            .warehouses
            .as_ref()
            .unwrap()
            .select(&metadata, "alice".into(), None)
            .await
            .unwrap();
        let (token, _) = login(&a, SessionScope::Warehouse(binding)).await.unwrap();
        let caller = b.authenticate(&token).await.unwrap();
        assert_eq!(caller.warehouse.unwrap().id.as_ref(), "acme");

        // Another account now answers for the name: the session must not move.
        let other = frontend(uuid::Uuid::from_u128(2)).await;
        assert_eq!(
            other.authenticate(&token).await.err().unwrap().code(),
            Code::PermissionDenied
        );
    }
}

#[tokio::test]
async fn login_waits_briefly_for_a_password_check_slot() -> anyhow::Result<()> {
    let users = HashMap::from([(
        "alice".to_owned(),
        Arc::new(password::Verifier::derive(b"correct")?),
    )]);
    let auth = Auth::new(
        Users::File(users),
        SessionLimits {
            ttl: Duration::from_secs(900),
            max_sessions: 2,
            max_password_checks: 2,
        },
    )?;
    let mut headers = MetadataMap::new();
    let basic = format!("Basic {}", STANDARD.encode("alice:correct"));
    headers.insert("authorization", basic.parse()?);

    let taken = auth.password_checks.clone().acquire_many_owned(2).await?;
    let waiting = {
        let (auth, headers) = (auth.clone(), headers.clone());
        tokio::spawn(async move { auth.login(&headers).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished());
    drop(taken);
    waiting.await??;

    let _taken = auth.password_checks.clone().acquire_many_owned(2).await?;
    let refused = tokio::time::timeout(
        LOGIN_SLOT_WAIT + Duration::from_secs(2),
        auth.login(&headers),
    )
    .await?;
    assert_eq!(refused.unwrap_err().code(), tonic::Code::ResourceExhausted);
    Ok(())
}
