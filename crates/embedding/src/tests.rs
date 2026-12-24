use super::*;
use crate::{
    cache,
    codec::MAGIC,
    provider::*,
    udf::{output_type, udf},
};
use arrow::{array::Array, datatypes::DataType};
use async_trait::async_trait;
use datafusion::prelude::SessionContext;
use provider::{validate_vectors, EmbeddingProvider};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn profile_and_cache_identity_are_complete() {
    let profile = configured_profile().unwrap();
    let base = cache::key(&profile, "hello");
    assert_ne!(base, cache::key(&profile, "Hello"));
    for field in 0..6 {
        let mut changed = profile.clone();
        match field {
            0 => changed.provider.push('x'),
            1 => changed.model.push('x'),
            2 => changed.dimensions += 1,
            3 => changed.version.push('x'),
            4 => changed.mode.push('x'),
            _ => changed.scope.push('x'),
        }
        assert_ne!(base, cache::key(&changed, "hello"));
    }
    assert!(validate_vectors(&profile, 1, &[vec![f32::NAN; profile.dimensions]]).is_err());
    assert!(validate_vectors(&profile, 1, &[vec![1.0]]).is_err());
}

#[tokio::test]
async fn codec_and_async_plan_preserve_profile_without_inference() {
    let profile = configured_profile().unwrap();
    let func = udf(profile.clone(), None).unwrap();
    assert!(func.as_async().is_some());
    let mut bytes = Vec::new();
    encode_udf(&func, &mut bytes).unwrap();
    let decoded = decode_udf("embed", &bytes).unwrap().unwrap();
    assert_eq!(decoded.as_ref(), &func);
    // Actual SQL planning must not leak codec-only metadata into result fields.
    let literal = datafusion::common::ScalarValue::Utf8(Some("default".into()));
    let fields = [
        Arc::new(arrow::datatypes::Field::new(
            "profile",
            DataType::Utf8,
            false,
        )),
        Arc::new(arrow::datatypes::Field::new("text", DataType::Utf8, true)),
    ];
    let result_field = func
        .return_field_from_args(datafusion::logical_expr::ReturnFieldArgs {
            arg_fields: &fields,
            scalar_arguments: &[Some(&literal), None],
        })
        .unwrap();
    assert!(result_field.metadata().is_empty());
    assert_eq!(result_field.data_type(), &output_type(&profile));
    assert!(!String::from_utf8_lossy(&bytes).contains("API_KEY"));
    assert!(decode_udf("embed", b"invalid").is_err());
    let ctx = SessionContext::new();
    ctx.register_udf(decoded.as_ref().clone());
    let df = ctx
        .sql("SELECT embed('default', CAST(NULL AS VARCHAR)) AS v FROM (VALUES (1),(2),(3)) t(x)")
        .await
        .unwrap();
    let physical = df.create_physical_plan().await.unwrap();
    assert!(datafusion::physical_plan::displayable(physical.as_ref())
        .indent(false)
        .to_string()
        .contains("AsyncFuncExec"));
    // NULL-only execution does not initialize a provider or a database.
    let batches = datafusion::physical_plan::collect(physical, ctx.task_ctx())
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    assert_eq!(batches[0].column(0).null_count(), 3);
    assert_eq!(batches[0].column(0).data_type(), &output_type(&profile));
}

#[test]
fn codec_probe_preserves_bound_profile_not_current_environment() {
    let mut profile = configured_profile().unwrap();
    profile.dimensions = 32;
    profile.version = "bound-profile-version".into();
    profile.scope = "codec-only-scope".into();
    let original = udf(profile.clone(), None).unwrap();
    let mut bytes = vec![];
    assert!(encode_udf(&original, &mut bytes).unwrap());
    let recovered: EmbeddingProfile =
        serde_json::from_slice(bytes.strip_prefix(MAGIC).unwrap()).unwrap();
    assert_eq!(recovered, profile);
    let decoded = decode_udf("embed", &bytes).unwrap().unwrap();
    assert_eq!(decoded.as_ref(), &original);
    let mut reencoded = vec![];
    encode_udf(&decoded, &mut reencoded).unwrap();
    assert_eq!(bytes, reencoded);
}

struct MockProvider {
    calls: AtomicUsize,
    inputs: AtomicUsize,
}
#[async_trait]
impl EmbeddingProvider for MockProvider {
    async fn embed_batch(
        &self,
        profile: &EmbeddingProfile,
        inputs: &[String],
    ) -> anyhow::Result<Vec<Vec<f32>>> {
        assert!(inputs.len() <= 64);
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inputs.fetch_add(inputs.len(), Ordering::SeqCst);
        Ok(inputs
            .iter()
            .map(|s| vec![s.len() as f32; profile.dimensions])
            .collect())
    }
}

#[tokio::test]
async fn worker_binding_does_not_change_wire_identity_and_rejects_mismatch() {
    let mut profile = configured_profile().unwrap();
    profile.provider = "test-local".into();
    let provider = MockProvider {
        calls: AtomicUsize::new(0),
        inputs: AtomicUsize::new(0),
    };
    let runtime = EmbeddingRuntime::new(profile.clone(), provider).unwrap();
    let logical = udf(profile.clone(), None).unwrap();
    let mut bytes = vec![];
    assert!(encode_udf(&logical, &mut bytes).unwrap());
    let worker = decode_udf_with_runtime("embed", &bytes, Some(runtime.clone()))
        .unwrap()
        .unwrap();
    assert_eq!(worker.as_ref(), &logical);
    let mut reencoded = vec![];
    assert!(encode_udf(&worker, &mut reencoded).unwrap());
    assert_eq!(bytes, reencoded);
    let mut mismatched = profile.clone();
    mismatched.version.push('x');
    let error = runtime
        .embed(&mismatched, &["hello".into()])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("differs from planned profile"));
    assert!(runtime.embed(&profile, &[]).await.unwrap().is_empty());
}

fn isolated_cache() -> (EmbeddingProfile, MockProvider) {
    let mut profile = configured_profile().unwrap();
    profile.dimensions = 2;
    profile.scope = format!(
        "test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let mock = MockProvider {
        calls: AtomicUsize::new(0),
        inputs: AtomicUsize::new(0),
    };
    (profile, mock)
}

#[tokio::test]
#[ignore = "requires authorized development PostgreSQL; mock provider, no paid API requests"]
async fn postgres_cache_old_rows_and_concurrent_miss() {
    let (profile, mock) = isolated_cache();
    let texts: Vec<String> = (0..70)
        .map(|i| format!("input {i}"))
        .chain(std::iter::once("input 0".into()))
        .collect();
    let first = cache::embed(&profile, &texts, &mock).await.unwrap();
    assert_eq!(first.len(), 71);
    assert_eq!(first[0], first[70]);
    assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
    assert_eq!(mock.inputs.load(Ordering::SeqCst), 70);
    assert_eq!(cache::embed(&profile, &texts, &mock).await.unwrap(), first);
    assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
    // Old stored vectors remain hits. Reading them must not reset retention age.
    cache::age_test_profile(&profile).await.unwrap();
    let (a, b) = tokio::join!(
        cache::embed(&profile, &texts, &mock),
        cache::embed(&profile, &texts, &mock)
    );
    assert_eq!(a.unwrap(), first);
    assert_eq!(b.unwrap(), first);
    assert_eq!(mock.calls.load(Ordering::SeqCst), 2);
    cache::assert_test_timestamps_unchanged(&profile)
        .await
        .unwrap();
    // A real miss after physical deletion is coordinated across callers.
    cache::delete_test_profile(&profile).await.unwrap();
    let (a, b) = tokio::join!(
        cache::embed(&profile, &texts, &mock),
        cache::embed(&profile, &texts, &mock)
    );
    assert_eq!(a.unwrap(), first);
    assert_eq!(b.unwrap(), first);
    assert_eq!(mock.calls.load(Ordering::SeqCst), 4);
    assert_eq!(mock.inputs.load(Ordering::SeqCst), 140);
    // Remove only rows belonging to this isolated test scope. Not a retention cleaner.
    cache::delete_test_profile(&profile).await.unwrap();
}

#[tokio::test]
#[ignore = "requires authorized development PostgreSQL; mock provider, no paid API requests"]
async fn postgres_cache_initializes_once_and_replaces_other_text() {
    let (profile, mock) = isolated_cache();
    let texts = ["one".to_string(), "three".to_string()];
    let first = cache::embed(&profile, &texts, &mock).await.unwrap();
    let (mut client, _connection) = cache::connect().await.unwrap();
    // Later calls neither wait for another process's initialization nor repeat it.
    let init = client.transaction().await.unwrap();
    init.query_one("SELECT pg_advisory_xact_lock(1162691137, 1)", &[])
        .await
        .unwrap();
    let cached = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        cache::embed(&profile, &texts, &mock),
    )
    .await
    .expect("a cached call waited for initialization");
    assert_eq!(cached.unwrap(), first);
    init.rollback().await.unwrap();
    assert_eq!(mock.inputs.load(Ordering::SeqCst), 2);
    // A stored row counts as a hit only for exactly the same text.
    let key = cache::key(&profile, "one");
    let changed = client
        .execute(
            "UPDATE erica_embedding.cache SET input_text='other', vector='{9,9}' WHERE cache_key=$1",
            &[&key],
        )
        .await
        .unwrap();
    assert_eq!(changed, 1);
    for _ in 0..2 {
        assert_eq!(cache::embed(&profile, &texts, &mock).await.unwrap(), first);
        assert_eq!(mock.inputs.load(Ordering::SeqCst), 3);
    }
    cache::delete_test_profile(&profile).await.unwrap();
}

#[tokio::test]
#[ignore = "requires authorized development PostgreSQL; mock provider, no paid API requests"]
async fn postgres_cache_takes_locks_in_ascending_order() {
    let (profile, mock) = isolated_cache();
    let texts: Vec<String> = (0..70).map(|i| format!("input {i}")).collect();
    let mut locks: Vec<i64> = texts
        .iter()
        .map(|text| cache::lock_id(&cache::key(&profile, text)))
        .collect();
    locks.sort_unstable();
    let (mut client, _connection) = cache::connect().await.unwrap();
    let (observer, _observer_connection) = cache::connect().await.unwrap();
    // While one key is held elsewhere, a caller must hold exactly the keys before it.
    for blocked in [0, 35, 69] {
        let holder = client.transaction().await.unwrap();
        holder
            .query_one("SELECT pg_advisory_xact_lock($1)", &[&locks[blocked]])
            .await
            .unwrap();
        let observe = async {
            loop {
                let waiting = observer
                    .query_opt(
                        "SELECT ARRAY(SELECT (classid::bigint << 32) | objid::bigint FROM pg_locks held WHERE locktype='advisory' AND granted AND held.pid=waiter.pid ORDER BY 1) \
                         FROM pg_locks waiter WHERE locktype='advisory' AND NOT granted AND (classid::bigint << 32) | objid::bigint = $1",
                        &[&locks[blocked]],
                    )
                    .await
                    .unwrap();
                if let Some(row) = waiting {
                    return row.get::<_, Vec<i64>>(0);
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        };
        let release = async {
            let held = tokio::time::timeout(std::time::Duration::from_secs(5), observe).await;
            holder.rollback().await.unwrap();
            held.expect("no caller waited for the held key")
        };
        let (embedded, held) = tokio::join!(cache::embed(&profile, &texts, &mock), release);
        assert_eq!(embedded.unwrap().len(), 70);
        assert_eq!(held, locks[..blocked]);
    }
    cache::delete_test_profile(&profile).await.unwrap();
}
