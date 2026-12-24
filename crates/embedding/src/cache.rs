use crate::provider::{validate_vectors, EmbeddingProfile, EmbeddingProvider};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use tokio::sync::OnceCell;
use tokio_postgres::NoTls;

/// Set once this process has created or upgraded the cache schema.
static INITIALIZED: OnceCell<()> = OnceCell::const_new();

pub fn key(profile: &EmbeddingProfile, text: &str) -> String {
    let mut digest = Sha256::new();
    // JSON tuple provides unambiguous component boundaries.
    digest.update(serde_json::to_vec(&(profile, text)).expect("serializable profile"));
    format!("{:x}", digest.finalize())
}
/// The advisory lock that serializes work on one cache key.
pub(crate) fn lock_id(key: &str) -> i64 {
    i64::from_be_bytes(Sha256::digest(key.as_bytes())[..8].try_into().unwrap())
}
fn setting(suffix: &str) -> Option<String> {
    std::env::var(format!("EMBEDDING_CACHE_PG_{suffix}"))
        .ok()
        .or_else(|| std::env::var(format!("PG_{suffix}")).ok())
}
pub(crate) async fn connect() -> anyhow::Result<(tokio_postgres::Client, ConnectionTask)> {
    let mut config = tokio_postgres::Config::new();
    config.host(setting("HOST").unwrap_or_else(|| "localhost".into()));
    config.port(setting("PORT").unwrap_or_else(|| "5432".into()).parse()?);
    config.user(setting("USER").unwrap_or_else(|| "postgres".into()));
    if let Some(password) = setting("PASSWORD") {
        config.password(password);
    }
    let database = std::env::var("EMBEDDING_CACHE_DATABASE")
        .or_else(|_| std::env::var("ERICA_CONTROL_DATABASE"))
        .unwrap_or_else(|_| "erica_control".into());
    config.dbname(&database);
    config.connect_timeout(std::time::Duration::from_secs(5));
    config.options("-c statement_timeout=45000 -c lock_timeout=10000 -c idle_in_transaction_session_timeout=120000");
    let (client, connection) = config.connect(NoTls).await?;
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok((client, ConnectionTask(task)))
}
#[cfg(test)]
pub(crate) async fn delete_test_profile(profile: &EmbeddingProfile) -> anyhow::Result<()> {
    assert!(profile.scope.starts_with("test-"));
    let (client, _connection) = connect().await?;
    client
        .execute(
            "DELETE FROM erica_embedding.cache WHERE profile=$1",
            &[&serde_json::to_string(profile)?],
        )
        .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) async fn age_test_profile(profile: &EmbeddingProfile) -> anyhow::Result<()> {
    assert!(profile.scope.starts_with("test-"));
    let (client, _connection) = connect().await?;
    client.execute(
        "UPDATE erica_embedding.cache SET created_at=TIMESTAMPTZ '2000-01-01', updated_at=TIMESTAMPTZ '2000-01-02' WHERE profile=$1",
        &[&serde_json::to_string(profile)?],
    ).await?;
    Ok(())
}

#[cfg(test)]
pub(crate) async fn assert_test_timestamps_unchanged(
    profile: &EmbeddingProfile,
) -> anyhow::Result<()> {
    assert!(profile.scope.starts_with("test-"));
    let (client, _connection) = connect().await?;
    let row = client.query_one(
        "SELECT COUNT(*)=70 AND bool_and(created_at=TIMESTAMPTZ '2000-01-01' AND updated_at=TIMESTAMPTZ '2000-01-02') FROM erica_embedding.cache WHERE profile=$1",
        &[&serde_json::to_string(profile)?],
    ).await?;
    assert!(row.get::<_, bool>(0));
    Ok(())
}

pub(crate) struct ConnectionTask(tokio::task::JoinHandle<()>);
impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// No silent paid bypass on database errors. No database-side retention worker.
pub async fn embed(
    profile: &EmbeddingProfile,
    texts: &[String],
    provider: &dyn EmbeddingProvider,
) -> anyhow::Result<Vec<Vec<f32>>> {
    if texts.is_empty() {
        return Ok(vec![]);
    }
    let (mut client, _connection) = connect()
        .await
        .map_err(|_| anyhow::anyhow!("embedding cache connection failed"))?;
    let result = async {
        INITIALIZED.get_or_try_init(|| async {
            // Serialize only initialization, separately from per-key work.
            let init = client.transaction().await?;
            init.query_one("SELECT pg_advisory_xact_lock(1162691137, 1)", &[]).await?;
            init.batch_execute(include_str!("cache.sql")).await?;
            init.commit().await
        }).await?;
        let tx = client.transaction().await?;
        let unique: BTreeMap<String, &String> = texts.iter().map(|text| (key(profile, text), text)).collect();
        let identity = serde_json::to_string(profile)?;
        let mut values = BTreeMap::new();
        let mut misses = Vec::new();
        // Sort lock IDs, not just hashes, to avoid advisory-lock deadlocks.
        let mut locks: Vec<i64> = unique.keys().map(|k| lock_id(k)).collect();
        locks.sort_unstable(); locks.dedup();
        // One message, but a statement per lock: they run in order, each with its own timeout.
        let acquire: String = locks.iter().map(|id| format!("SELECT pg_advisory_xact_lock({id});")).collect();
        tx.batch_execute(&acquire).await?;
        let keys: Vec<&String> = unique.keys().collect();
        let rows = tx.query("SELECT cache_key, input_text, vector FROM erica_embedding.cache WHERE cache_key=ANY($1) AND profile=$2", &[&keys, &identity]).await?;
        let mut stored: HashMap<String, (String, Vec<f32>)> = rows.iter().map(|row| (row.get(0), (row.get(1), row.get(2)))).collect();
        for (key, text) in &unique {
            match stored.remove(key) {
                Some((input, vector)) if input == **text => {
                    validate_vectors(profile, 1, std::slice::from_ref(&vector))?;
                    values.insert(key.clone(), vector);
                }
                _ => misses.push((key.clone(), (*text).clone())),
            }
        }
        for batch in misses.chunks(64) {
            let insert = tx.prepare("INSERT INTO erica_embedding.cache(cache_key,profile,input_text,vector,created_at,updated_at) VALUES($1,$2,$3,$4,clock_timestamp(),clock_timestamp()) ON CONFLICT(cache_key) DO UPDATE SET profile=excluded.profile,input_text=excluded.input_text,vector=excluded.vector,updated_at=excluded.updated_at").await?;
            let inputs: Vec<String> = batch.iter().map(|(_, text)| text.clone()).collect();
            let vectors = provider.embed_batch(profile, &inputs).await?;
            validate_vectors(profile, batch.len(), &vectors)?;
            // Sent together, without waiting for each reply.
            futures::future::try_join_all(batch.iter().zip(&vectors).map(|((key, text), vector)| {
                let (tx, insert, identity) = (&tx, &insert, &identity);
                async move { tx.execute(insert, &[key, identity, text, vector]).await }
            })).await?;
            values.extend(batch.iter().map(|(key, _)| key.clone()).zip(vectors));
        }
        tx.commit().await?;
        Ok::<_, anyhow::Error>(texts.iter().map(|text| values[&key(profile, text)].clone()).collect())
    }.await;
    // Do not surface database diagnostics: they may contain input text or credentials.
    result.map_err(|_| anyhow::anyhow!("embedding cache/provider operation failed; a paid request may have completed; no automatic retry"))
}
