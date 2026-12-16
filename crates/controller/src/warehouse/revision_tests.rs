use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

#[tokio::test]
async fn changing_only_the_ownership_subject_never_reuses_a_session() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let catalog = Arc::new(
        LanceCatalog::open_scoped(tmp.path().to_str().unwrap(), "local", Default::default())
            .await?,
    );
    let account = Uuid::new_v4();
    let epoch = Uuid::new_v4();
    let live = Arc::new(AtomicU64::new(11));
    let lookup = live.clone();
    let warehouses = ScopedWarehouses::new(
        move |_, _| std::future::ready(Ok(Some((catalog.clone(), account)))),
        move |_, _| {
            std::future::ready(Ok(Some(
                ScopedReadAccess::new(account)
                    .with_ownership_subject(Uuid::from_u128(lookup.load(Ordering::Relaxed).into()))
                    .with_admission_revision(epoch),
            )))
        },
        ScopedJournals::open(vec![]).await?,
    )
    .with_admission_revisions(true);
    let mut m = MetadataMap::new();
    m.insert(WAREHOUSE_HEADER, "bound".parse()?);
    let login: Arc<str> = "alice".into();
    let old = warehouses.select(&m, login.clone(), Some(account)).await?;
    live.store(12, Ordering::Relaxed);
    assert!(warehouses.recheck(login.clone(), &old).await?.is_none());
    let new = warehouses.select(&m, login.clone(), Some(account)).await?;
    let reader = warehouses
        .recheck(login, &new)
        .await?
        .expect("new admission");
    assert_eq!(reader.access.principal.id, account);
    assert_eq!(
        reader.access.principal.ownership_subject,
        Uuid::from_u128(12)
    );
    Ok(())
}

#[tokio::test]
async fn admission_revision_never_revives_a_dormant_session() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let catalog = Arc::new(
        LanceCatalog::open_scoped(tmp.path().to_str().unwrap(), "local", Default::default())
            .await?,
    );
    let id = Uuid::new_v4();
    let live = Arc::new(AtomicU64::new(1));
    let observed = live.clone();
    let warehouses = ScopedWarehouses::new(
        move |_, _| std::future::ready(Ok(Some((catalog.clone(), id)))),
        move |_, bound| {
            let rev = if bound == "unchanged" {
                1
            } else {
                observed.load(Ordering::Relaxed)
            };
            std::future::ready(Ok(Some(
                ScopedReadAccess::new(id).with_admission_revision(Uuid::from_u128(rev.into())),
            )))
        },
        ScopedJournals::open(vec![]).await?,
    )
    .with_admission_revisions(true);
    let user: Arc<str> = "alice".into();
    let mut m = MetadataMap::new();
    m.insert(WAREHOUSE_HEADER, "changed".parse()?);
    let stale = warehouses.select(&m, user.clone(), Some(id)).await?;
    m.insert(WAREHOUSE_HEADER, "unchanged".parse()?);
    let other = warehouses.select(&m, user.clone(), Some(id)).await?;
    live.store(3, Ordering::Relaxed); // Access was removed and restored without an intervening RPC.
    assert!(warehouses.recheck(user.clone(), &stale).await?.is_none());
    assert!(warehouses.recheck(user.clone(), &other).await?.is_some());
    m.insert(WAREHOUSE_HEADER, "changed".parse()?);
    let fresh = warehouses.select(&m, user.clone(), Some(id)).await?;
    assert!(warehouses.recheck(user, &fresh).await?.is_some());
    Ok(())
}
