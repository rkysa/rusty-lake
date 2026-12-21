//! OSS command-line composition. Programmatic hosts use `FrontendServer` instead.
use std::time::Duration;

use clap::Parser;

use crate::{args::Args, users};
use controller::{
    load_environment, maintenance, FrontendAuth, FrontendConfig, FrontendServer, FrontendTls,
    QueryExtensions,
};

/// Run the OSS command line, including offline operator commands. Unlike the
/// server API, this interprets process arguments and initializes process tracing.
pub(crate) async fn run_oss_cli() -> anyhow::Result<()> {
    load_environment()?;
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    if let Some(command) = args.command {
        return command.run(args.control_database.as_deref()).await;
    }
    if args.password_verifier {
        return users::print_verifier();
    }
    let root = args
        .catalog_root
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("Catalog root required"))?;
    if args.access_inventory {
        let database = args
            .control_database
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("Inventory requires PostgreSQL"))?;
        let inventory = maintenance::access_inventory(root, database).await?;
        println!("{}", serde_json::to_string_pretty(&inventory)?);
        return Ok(());
    }
    if args.import_local_state || args.cleanup_table.is_some() || args.recover_write.is_some() {
        return run_offline(&args, root).await;
    }
    let auth = if args.auth_managed_users {
        FrontendAuth::Managed
    } else if let Some(path) = args.auth_users {
        FrontendAuth::PasswordFile(path)
    } else {
        FrontendAuth::None
    };
    let tls = args
        .tls_cert
        .zip(args.tls_key)
        .map(|(cert, key)| FrontendTls { cert, key });
    let scheme = if tls.is_some() { "grpc+tls" } else { "grpc" };
    let mut extensions = QueryExtensions::default();
    if let Some(resolver) = query_runtime::stock_file_reads_from_env()? {
        extensions = extensions.with_file_reads(resolver);
    }
    let server = FrontendServer::start_with_extensions(
        FrontendConfig {
            catalog_root: root.to_owned(),
            scheduler: args.scheduler,
            flight_bind: args.flight_bind,
            state_dir: args.state_dir,
            control_database: args.control_database,
            max_upload_bytes: args.max_upload_bytes,
            execution_timeout: Duration::from_secs(args.execution_timeout_seconds),
            auth,
            namespace_authorization_preview: args.namespace_authorization_preview,
            tls,
            auth_session_ttl_seconds: args.auth_session_ttl_seconds,
            auth_max_sessions: args.auth_max_sessions,
            auth_max_password_checks: args.auth_max_password_checks,
        },
        extensions,
    )
    .await?;
    eprintln!(
        "Arrow Flight SQL available at {scheme}://{}",
        server.local_addr()?
    );
    server.serve(shutdown_signal()?).await
}

/// Ctrl-C, or SIGTERM from a process supervisor such as Kubernetes.
fn shutdown_signal() -> anyhow::Result<impl std::future::Future<Output = ()>> {
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    Ok(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
}

async fn run_offline(args: &Args, root: &str) -> anyhow::Result<()> {
    let database = args.control_database.as_deref();
    if args.import_local_state {
        let database = database.ok_or_else(|| anyhow::anyhow!("Import requires PostgreSQL"))?;
        maintenance::import_local_state(root, database, &args.state_dir).await?;
        println!("Local operation ledger imported; keep the original state backup. Run only PostgreSQL-backed frontends for this root.");
        return Ok(());
    }
    if let Some(target) = &args.cleanup_table {
        maintenance::cleanup_table(
            root,
            database,
            &args.state_dir,
            maintenance::CleanupOptions {
                target,
                retain_days: args.retain_days,
                orphans_only: args.orphans_only,
                execute: args.execute_cleanup,
                confirm_quiescent: args.confirm_quiescent,
            },
            |report| {
                println!("{}", serde_json::to_string_pretty(report)?);
                Ok(())
            },
        )
        .await?;
    } else if let Some(id) = args.recover_write {
        let operation = maintenance::recover_write(root, database, &args.state_dir, id).await?;
        println!(
            "operation={} state={} affected_rows={:?}",
            operation.id, operation.state, operation.rows
        );
    }
    Ok(())
}
