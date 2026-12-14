//! Shared Ballista startup. OSS starts with empty extensions; downstream
//! binaries supply the same execution bundle to their frontend and workers.
mod codec;
mod extensions;
mod file_scan;
mod stock_files;
mod storage_path;

pub use ballista_executor::{
    config::Config as ExecutorArgs, executor_process::ExecutorProcessConfig,
};
pub use ballista_scheduler::config::{Config as SchedulerArgs, SchedulerConfig};
pub use extensions::{ConnectorCodec, ExecutionExtensions};
pub use file_scan::{
    with_file_scans, FileFormat, FileScan, FileScanAdmission, FileScanResolver, S3FileStore,
};
pub use lance::{
    MaintenanceKind, ScanOperation, ScanScopeEncoder, ScanStorage, ScanStorageResolver,
};
pub use rusty_lake_embedding::{
    provider::{EmbeddingProfile, EmbeddingProvider},
    EmbeddingRuntime,
};
pub use stock_files::{stock_execution_from_env, stock_file_reads_from_env};
pub use storage_path::{InvalidStoragePath, StorageObject, StoragePrefix};

use std::sync::Arc;

use anyhow::ensure;
use ballista_core::registry::BallistaFunctionRegistry;
use ballista_executor::executor_process::start_executor_process;
use ballista_scheduler::{cluster::BallistaCluster, scheduler_process::start_server};
use datafusion::{
    execution::runtime_env::RuntimeEnvBuilder, logical_expr::registry::FunctionRegistry,
};

pub async fn start_scheduler(
    mut config: SchedulerConfig,
    extensions: ExecutionExtensions,
) -> anyhow::Result<()> {
    ensure!(
        config.override_session_builder.is_none()
            && config.override_logical_codec.is_none()
            && config.override_physical_codec.is_none(),
        "Use ExecutionExtensions instead of replacing the shared scheduler hooks"
    );
    config.override_logical_codec = Some(extensions.logical_codec());
    config.override_physical_codec = Some(extensions.physical_codec());
    config.override_session_builder = Some(Arc::new(move |config| {
        let mut state = lance::scheduler_session_state(config)?;
        for udf in extensions.scalar_functions() {
            state.register_udf(udf.clone())?;
        }
        for udaf in extensions.aggregate_functions() {
            state.register_udaf(udaf.clone())?;
        }
        for udwf in extensions.window_functions() {
            state.register_udwf(udwf.clone())?;
        }
        extensions.register_stores(state.runtime_env())?;
        Ok(state)
    }));
    let addr = format!("{}:{}", config.bind_host, config.bind_port).parse()?;
    let cluster = BallistaCluster::new_from_config(&config).await?;
    start_server(cluster, addr, Arc::new(config)).await?;
    Ok(())
}

pub async fn start_executor(
    config: ExecutorProcessConfig,
    extensions: ExecutionExtensions,
) -> anyhow::Result<()> {
    run_executor(config, extensions, None).await
}

/// Start a worker with a process-local embedding provider. Install the same
/// profile and provider on every worker that may receive these queries.
pub async fn start_executor_with_embeddings(
    config: ExecutorProcessConfig,
    extensions: ExecutionExtensions,
    embedding: EmbeddingRuntime,
) -> anyhow::Result<()> {
    run_executor(config, extensions, Some(embedding)).await
}

async fn run_executor(
    mut config: ExecutorProcessConfig,
    extensions: ExecutionExtensions,
    embedding: Option<EmbeddingRuntime>,
) -> anyhow::Result<()> {
    ensure!(
        config.override_logical_codec.is_none()
            && config.override_physical_codec.is_none()
            && config.override_function_registry.is_none()
            && config.override_runtime_producer.is_none(),
        "Use ExecutionExtensions instead of replacing the shared executor hooks"
    );
    config.override_logical_codec = Some(extensions.logical_codec());
    config.override_physical_codec = Some(extensions.executor_physical_codec(embedding));
    if extensions.scalar_functions().next().is_some()
        || extensions.aggregate_functions().next().is_some()
        || extensions.window_functions().next().is_some()
    {
        let mut registry = BallistaFunctionRegistry::default();
        for udf in extensions.scalar_functions() {
            for name in std::iter::once(udf.name()).chain(udf.aliases().iter().map(String::as_str))
            {
                registry
                    .scalar_functions
                    .insert(name.to_owned(), udf.clone());
            }
        }
        for udaf in extensions.aggregate_functions() {
            for name in
                std::iter::once(udaf.name()).chain(udaf.aliases().iter().map(String::as_str))
            {
                registry
                    .aggregate_functions
                    .insert(name.to_owned(), udaf.clone());
            }
        }
        for udwf in extensions.window_functions() {
            for name in
                std::iter::once(udwf.name()).chain(udwf.aliases().iter().map(String::as_str))
            {
                registry
                    .window_functions
                    .insert(name.to_owned(), udwf.clone());
            }
        }
        config.override_function_registry = Some(Arc::new(registry));
    }
    if extensions.has_stores() {
        // Match Ballista's default spill location. An override in Ballista
        // 54.1 disables its session runtime cache, but not its memory policy.
        let work_dir = config.work_dir.clone().ok_or_else(|| {
            anyhow::anyhow!("Set an executor work directory when registering object stores")
        })?;
        config.override_runtime_producer = Some(Arc::new(move |_| {
            let runtime = RuntimeEnvBuilder::new()
                .with_temp_file_path(work_dir.clone())
                .build()?;
            extensions.register_stores(&runtime)?;
            Ok(Arc::new(runtime))
        }));
    }
    start_executor_process(Arc::new(config)).await?;
    Ok(())
}
