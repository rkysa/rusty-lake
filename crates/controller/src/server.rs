use std::{future::Future, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use anyhow::{anyhow, ensure};
use arrow_flight::flight_service_server::FlightServiceServer;
use lance::LanceCatalog;
use query_runtime::ExecutionExtensions;
use tokio::net::TcpListener;
use tonic::transport::{Identity, Server, ServerTlsConfig};

use crate::{
    auth::{Auth, AuthLayer, ScopedIdentityProvider, SessionLimits},
    authorization::warehouse_sql::WarehouseGrantOptions,
    configuration::{App, FixedWarehouse},
    control::{scoped_postgres::Ownership, Control, Journal, Postgres},
    flight::SqlService,
    warehouse::{
        journals::{JournalConfig, JournalDirectory, PostgresJournals, ScopedJournals},
        ScopedWarehouses, TableOwnerResolver,
    },
    ExtensionCaller, IdentityProvider, QueryExtensions, ScopedReadAccess,
    VersionedIdentityProvider,
};

/// Configuration for a single warehouse. Construction doesn't open storage or
/// a socket; [`FrontendServer::start`] does that.
pub struct FrontendConfig {
    pub catalog_root: String,
    pub scheduler: String,
    pub flight_bind: SocketAddr,
    pub state_dir: PathBuf,
    pub control_database: Option<String>,
    pub max_upload_bytes: u64,
    pub execution_timeout: Duration,
    pub auth: FrontendAuth,
    /// Isolated authorization preview for namespaces, tables, and views.
    pub namespace_authorization_preview: bool,
    pub tls: Option<FrontendTls>,
    pub auth_session_ttl_seconds: u32,
    pub auth_max_sessions: u32,
    pub auth_max_password_checks: u32,
}

impl FrontendConfig {
    /// Local defaults matching the OSS executable. Supply a separate journal
    /// directory when running multiple independent warehouses on one host.
    pub fn new(catalog_root: impl Into<String>) -> Self {
        Self {
            catalog_root: catalog_root.into(),
            scheduler: "df://127.0.0.1:51050".into(),
            flight_bind: ([127, 0, 0, 1], 50060).into(),
            state_dir: ".erica-state".into(),
            control_database: None,
            max_upload_bytes: 4 * 1024 * 1024 * 1024,
            execution_timeout: Duration::from_secs(60),
            auth: FrontendAuth::None,
            namespace_authorization_preview: false,
            tls: None,
            auth_session_ttl_seconds: 900,
            auth_max_sessions: 1024,
            auth_max_password_checks: 2,
        }
    }

    fn validate(&self) -> anyhow::Result<()> {
        if matches!(self.auth, FrontendAuth::None) {
            ensure!(self.flight_bind.ip().is_loopback(), "An unauthenticated Flight SQL frontend may bind only to loopback; configure password authentication and TLS");
        } else {
            ensure!(self.tls.is_some(), "Password authentication requires TLS");
        }
        ensure!(
            !self.namespace_authorization_preview || matches!(self.auth, FrontendAuth::Managed),
            "Namespace authorization preview requires managed accounts and TLS"
        );
        if matches!(self.auth, FrontendAuth::Managed) {
            ensure!(
                self.control_database.is_some(),
                "Managed accounts require PostgreSQL"
            );
        }
        session_limits(
            self.auth_session_ttl_seconds,
            self.auth_max_sessions,
            self.auth_max_password_checks,
        )?;
        Ok(())
    }
}

/// The same authentication modes offered by the OSS binary.
pub enum FrontendAuth {
    None,
    PasswordFile(PathBuf),
    /// Use accounts in the configured PostgreSQL control database.
    Managed,
}

/// PEM server identity files, as used by the OSS binary.
pub struct FrontendTls {
    pub cert: PathBuf,
    pub key: PathBuf,
}

enum ScopedLogin {
    PasswordFile(PathBuf),
    Delegated(ScopedIdentityProvider),
}

/// TLS configuration for catalog-bound, read-only-by-default sessions.
pub struct ScopedReadConfig {
    local_journals: Vec<JournalConfig>,
    journal_directory: Option<Box<JournalDirectory>>,
    postgres_journals: Option<PostgresJournals>,
    admission_revisions: bool,
    inspect_write_operations: bool,
    recover_write_operations: bool,
    prepared_updates: bool,
    maintenance: std::collections::BTreeSet<lance::MaintenanceKind>,
    insert_values: bool,
    insert_select: bool,
    delete: bool,
    create_fts_index: bool,
    optimize_fts_index: bool,
    drop_fts_index: bool,
    create_namespace: bool,
    drop_namespace: bool,
    create_table: bool,
    create_view: bool,
    drop_view: bool,
    drop_table: bool,
    conditional_drops: bool,
    table_owner_resolver: Option<Arc<TableOwnerResolver>>,
    owner_kinds: std::collections::BTreeSet<lance::OwnedObjectKind>,
    create_ingest_max_bytes: Option<u64>,
    catalog_free_sql: Option<Arc<dyn crate::CatalogFreeSql>>,
    warehouse_access_admin: Option<Arc<dyn crate::WarehouseAccessAdmin>>,
    warehouse_grants: WarehouseGrantOptions,
    file_reads: Option<Arc<dyn query_runtime::FileScanResolver>>,
    shared_sessions: Option<Arc<dyn crate::SessionStore>>,
    write_forwarding: Option<WriteForwarding>,
    login: ScopedLogin,
    pub tls: FrontendTls,
    pub scheduler: String,
    pub flight_bind: SocketAddr,
    pub execution_timeout: Duration,
    pub auth_session_ttl_seconds: u32,
    pub auth_max_sessions: u32,
    pub auth_max_password_checks: u32,
}

impl ScopedReadConfig {
    /// Verify Basic credentials against a local password file.
    pub fn new(passwords: PathBuf, tls: FrontendTls) -> Self {
        Self::with_login(tls, ScopedLogin::PasswordFile(passwords))
    }

    /// Verify Basic credentials through a host-owned provider, without a local
    /// password file or managed accounts. The provider returns a stable account
    /// UUID. A rejection or outage never falls back to another verifier.
    pub fn new_with_identity_provider(tls: FrontendTls, identity: impl IdentityProvider) -> Self {
        Self::with_login(
            tls,
            ScopedLogin::Delegated(ScopedIdentityProvider::LoginOnly(Arc::new(identity))),
        )
    }

    /// Delegate both Basic credential verification and currentness checks for
    /// the verified credential revision. The stable UUID still goes through
    /// the same scope authorization as other delegated sessions.
    pub fn new_with_versioned_identity_provider(
        tls: FrontendTls,
        identity: impl VersionedIdentityProvider,
    ) -> Self {
        Self::with_login(
            tls,
            ScopedLogin::Delegated(ScopedIdentityProvider::Versioned(Arc::new(identity))),
        )
    }

    fn with_login(tls: FrontendTls, login: ScopedLogin) -> Self {
        let defaults = FrontendConfig::new("");
        Self {
            local_journals: Vec::new(),
            journal_directory: None,
            postgres_journals: None,
            admission_revisions: false,
            inspect_write_operations: false,
            recover_write_operations: false,
            prepared_updates: false,
            maintenance: Default::default(),
            insert_values: false,
            insert_select: false,
            delete: false,
            create_fts_index: false,
            optimize_fts_index: false,
            drop_fts_index: false,
            create_namespace: false,
            drop_namespace: false,
            create_table: false,
            create_view: false,
            drop_view: false,
            drop_table: false,
            conditional_drops: false,
            table_owner_resolver: None,
            owner_kinds: Default::default(),
            create_ingest_max_bytes: None,
            catalog_free_sql: None,
            warehouse_access_admin: None,
            warehouse_grants: WarehouseGrantOptions::default(),
            file_reads: None,
            shared_sessions: None,
            write_forwarding: None,
            login,
            tls,
            scheduler: defaults.scheduler,
            flight_bind: defaults.flight_bind,
            execution_timeout: defaults.execution_timeout,
            auth_session_ttl_seconds: defaults.auth_session_ttl_seconds,
            auth_max_sessions: defaults.auth_max_sessions,
            auth_max_password_checks: defaults.auth_max_password_checks,
        }
    }

    /// Require the host's `recheck` callback to return a warehouse admission revision both
    /// at login and on each subsequent use. A changed or missing revision rejects the
    /// original session even when its principal has since been admitted again.
    pub fn with_admission_revisions(mut self) -> Self {
        self.admission_revisions = true;
        self
    }

    /// Prepare a local write journal for this warehouse ID and catalog before
    /// serving. The login callback must return a clone of this catalog's `Arc`
    /// for this ID. A journal alone does not enable writes or recovery RPCs.
    pub fn with_local_write_journal(
        mut self,
        warehouse_id: impl Into<String>,
        catalog: Arc<LanceCatalog>,
        directory: impl Into<PathBuf>,
    ) -> Self {
        self.local_journals
            .push((warehouse_id.into(), catalog, directory.into()));
        self
    }

    /// Choose an absolute local journal directory on the first authorized login
    /// for an ID not registered at startup. Return `Ok(None)` to stay read-only.
    /// The resolver is synchronous; return promptly and use a stable private
    /// directory per warehouse. Subsequent logins for an enrolled ID must
    /// return the same catalog `Arc` from the selection callback. An error or an
    /// incompatible journal fails login instead of falling back. This does not
    /// enable writes or recovery RPCs by itself.
    pub fn with_local_write_journal_resolver(
        mut self,
        resolve: impl Fn(&str, &LanceCatalog) -> anyhow::Result<Option<PathBuf>> + Send + Sync + 'static,
    ) -> Self {
        self.journal_directory = Some(Box::new(resolve));
        self
    }

    /// Use a dedicated, non-pooled PostgreSQL session for all scoped journals.
    /// The host supplies the connected client, drives its connection and resolves
    /// each authorized catalog to its stable warehouse UUID. Install
    /// [`crate::SCOPED_JOURNAL_SQL`] before starting the single frontend. Do not
    /// mix with local journals or switch existing warehouses between backends.
    /// A lost session fails closed until restart. This does not enable writes.
    pub fn with_postgres_write_journals(
        mut self,
        client: tokio_postgres::Client,
        resolve: impl Fn(&str, &LanceCatalog) -> anyhow::Result<uuid::Uuid> + Send + Sync + 'static,
    ) -> Self {
        self.postgres_journals = Some((client, Box::new(resolve)));
        self
    }

    /// Enable `SHOW WRITE OPERATIONS` for explicitly authorized sessions with
    /// a bound journal. This does not enable writes or recovery.
    pub fn with_write_operation_inspection(mut self) -> Self {
        self.inspect_write_operations = true;
        self
    }

    /// Enable `RECOVER WRITE OPERATION '<uuid>'` for explicitly authorized
    /// sessions with a bound journal. It records exact commit evidence
    /// only; it never fences, replays SQL, or enables data writes or inspection.
    pub fn with_write_operation_recovery(mut self) -> Self {
        self.recover_write_operations = true;
        self
    }

    /// Enable one journaled owner-only table operation. Each kind needs a separate
    /// worker storage grant. No file cleanup or prepared DDL is implied.
    pub fn with_table_maintenance(mut self, kind: lance::MaintenanceKind) -> Self {
        self.maintenance.insert(kind);
        self
    }

    /// Allow parameter-free prepared INSERT and filtered DELETE statements. No write
    /// capability is enabled by this switch. Admission and execution independently
    /// check the warehouse, destination and each native source. Only the SQL is retained.
    pub fn with_prepared_updates(mut self) -> Self {
        self.prepared_updates = true;
        self
    }

    /// Allow `INSERT … VALUES` into existing tables. Only sessions with a
    /// bound journal may write, subject to native warehouse privileges
    /// and a worker storage resolver that independently authorizes append.
    pub fn with_insert_values(mut self) -> Self {
        self.insert_values = true;
        self
    }

    /// Allow `INSERT … SELECT` from admitted native tables in the same
    /// warehouse. Requires a bound journal, SELECT on all sources and INSERT
    /// on the destination (or ownership), and a worker resolver for both.
    pub fn with_insert_select(mut self) -> Self {
        self.insert_select = true;
        self
    }

    /// Allow filtered DELETE against one native table in the bound warehouse.
    /// Requires a bound journal, current DELETE rights or ownership (and
    /// ancestor USAGE), a request UUID, and separate worker delete storage.
    pub fn with_delete(mut self) -> Self {
        self.delete = true;
        self
    }

    /// Allow plain `CREATE INDEX … USING INVERTED` on one text column.
    /// Requires current table ownership and ancestor USAGE, a bound
    /// journal, an `erica-request-id` UUID and separate worker storage approval.
    /// Does not enable vector index creation or any other index operation.
    pub fn with_create_fts_index(mut self) -> Self {
        self.create_fts_index = true;
        self
    }

    /// Enable owner-only `CALL optimize_fts_index('table', 'index')` in a scoped
    /// warehouse. Requires its journal, a request UUID and separate worker
    /// storage authorization. Does not enable creation, dropping or vector maintenance.
    pub fn with_optimize_fts_index(mut self) -> Self {
        self.optimize_fts_index = true;
        self
    }

    /// Enable owner-only `CALL drop_fts_index('table', 'index')`. Requires a
    /// bound journal, request UUID, and independent worker drop authorization.
    /// Removes index metadata only; other maintenance remains disabled.
    pub fn with_drop_fts_index(mut self) -> Self {
        self.drop_fts_index = true;
        self
    }

    /// Allow native CREATE NAMESPACE in the bound warehouse. Requires a
    /// bound journal, plus an explicit root grant or the native permission
    /// to create within the parent namespace. Does not enable any other DDL.
    pub fn with_create_namespace(mut self) -> Self {
        self.create_namespace = true;
        self
    }

    /// Allow plain DROP NAMESPACE of one empty, owned namespace. Requires a
    /// bound journal, ancestor USAGE, and an `erica-request-id` UUID. Hidden
    /// occupants also block the drop; it never cascades or deletes files.
    pub fn with_drop_namespace(mut self) -> Self {
        self.drop_namespace = true;
        self
    }

    /// Allow schema-only CREATE TABLE in an existing namespace. Requires a
    /// bound journal and native namespace ownership or USAGE and CREATE grants.
    pub fn with_create_table(mut self) -> Self {
        self.create_table = true;
        self
    }

    /// Allow plain CREATE VIEW in an existing namespace. Requires a bound
    /// journal, native namespace creation rights and SELECT on each base table.
    /// This does not enable view replacement, deletion or other DDL.
    pub fn with_create_view(mut self) -> Self {
        self.create_view = true;
        self
    }

    /// Allow metadata-only DROP VIEW of one owned view inside an existing
    /// namespace. Requires a bound journal, ancestor USAGE, and a stable
    /// `erica-request-id` UUID. Replays never drop a replacement view.
    pub fn with_drop_view(mut self) -> Self {
        self.drop_view = true;
        self
    }

    /// Allow metadata-only DROP TABLE of one owned table in an existing
    /// namespace. Requires a bound journal, ancestor USAGE, and a stable
    /// `erica-request-id` UUID. Saved view dependencies block the drop; the
    /// underlying dataset stays intact. Replays never drop a replacement.
    pub fn with_drop_table(mut self) -> Self {
        self.drop_table = true;
        self
    }

    /// Admit IF EXISTS only for explicitly enabled drop kinds. An absent target gets a durable
    /// no-op receipt; a later retry never acts on a new object at the same name.
    pub fn with_conditional_drops(mut self) -> Self {
        self.conditional_drops = true;
        self
    }

    /// Allow `ALTER TABLE … OWNER TO USER …` for a current table owner with
    /// ancestor USAGE, a bound journal and a request UUID. After the ownership
    /// check, the host resolves `(bound warehouse ID, login)` to the stable ID
    /// of an active member of that warehouse, or returns `None` to deny. This
    /// changes neither table data nor grants and enables no other DDL.
    pub fn with_table_owner_transfer<F, Fut>(self, resolve: F) -> Self
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Option<uuid::Uuid>>> + Send + 'static,
    {
        self.with_owner_transfers([lance::OwnedObjectKind::Table], resolve)
    }

    /// Set the exact object kinds whose current owners may transfer ownership to a verified user.
    /// The callback resolves that user in the already bound warehouse, never via a global fallback.
    pub fn with_owner_transfers<F, Fut>(
        mut self,
        kinds: impl IntoIterator<Item = lance::OwnedObjectKind>,
        resolve: F,
    ) -> Self
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Option<uuid::Uuid>>> + Send + 'static,
    {
        self.owner_kinds = kinds.into_iter().collect();
        self.table_owner_resolver = Some(Arc::new(move |warehouse, login| {
            Box::pin(resolve(warehouse, login))
        }));
        self
    }

    /// Allow Flight SQL Arrow ingestion that creates a new table. Requires a
    /// bound journal, namespace CREATE access, and a positive per-upload byte limit.
    pub fn with_create_ingest(mut self, max_upload_bytes: u64) -> Self {
        self.create_ingest_max_bytes = Some(max_upload_bytes);
        self
    }

    /// Keep login sessions in a store shared by several frontends, so a client
    /// can reach any of them with the same token. Without a store, sessions
    /// stay in this frontend's memory.
    pub fn with_shared_sessions(mut self, store: Arc<dyn crate::SessionStore>) -> Self {
        self.shared_sessions = Some(store);
        self
    }

    /// Let several frontends share PostgreSQL journals. One owns them and
    /// runs writes; the others serve reads, forward warehouse writes to the
    /// owner over TLS, and take over when the owner's database session ends.
    /// `address` is this frontend's `https://` Flight endpoint as other
    /// frontends reach it; `ca_pem` verifies their certificates. Requires
    /// PostgreSQL journals with the owner `address` column and shared sessions.
    pub fn with_write_forwarding(mut self, address: impl Into<String>, ca_pem: Vec<u8>) -> Self {
        self.write_forwarding = Some(WriteForwarding {
            address: address.into(),
            ca_pem,
        });
        self
    }

    /// Allow explicitly selected catalog-free SQL updates on the same listener.
    /// Requires delegated identity; a password-file configuration fails startup.
    pub fn with_catalog_free_sql(mut self, handler: impl crate::CatalogFreeSql) -> Self {
        self.catalog_free_sql = Some(Arc::new(handler));
        self
    }

    /// Allow native role and read-grant SQL on catalog-bound sessions only.
    /// The host owns registry writes; this does not enable warehouse data writes.
    pub fn with_warehouse_access_admin(
        mut self,
        handler: impl crate::WarehouseAccessAdmin,
    ) -> Self {
        self.warehouse_access_admin = Some(Arc::new(handler));
        self
    }

    /// Enable exact-file reads for sessions with a host-bound storage scope
    /// and explicit current role grants. Without an access administration
    /// handler, the host must manage grants outside this interface.
    pub fn with_file_reads(mut self, resolver: Arc<dyn query_runtime::FileScanResolver>) -> Self {
        self.file_reads = Some(resolver);
        self
    }

    /// Also dispatch GRANT and REVOKE INSERT on one native table to or from
    /// an ordinary role. Requires a warehouse access admin that implements
    /// `WarehouseAccessAdmin::apply_insert_grant`. Does not enable data writes.
    pub fn with_warehouse_insert_grants(mut self) -> Self {
        self.warehouse_grants.insert = true;
        self
    }

    /// Also dispatch GRANT and REVOKE DELETE on one native table to or from
    /// an ordinary role. Requires a warehouse access admin that implements
    /// `WarehouseAccessAdmin::apply_delete_grant`. Does not enable data writes.
    pub fn with_warehouse_delete_grants(mut self) -> Self {
        self.warehouse_grants.delete = true;
        self
    }
}

struct WriteForwarding {
    address: String,
    ca_pem: Vec<u8>,
}

/// A bound Flight SQL server. A fixed warehouse holds a write-control owner.
/// Dropping the server before serving releases its listener and state.
pub struct FrontendServer {
    server: Server,
    service: SqlService,
    auth: Option<Arc<Auth>>,
    listener: TcpListener,
    journal_ownership: Option<Arc<Ownership>>,
}

impl FrontendServer {
    /// Open and reconcile the control state, check the catalog and scheduler,
    /// and bind the listener. This does not parse arguments, install a tracing
    /// subscriber, or register signal handlers. Storage and PostgreSQL use the
    /// same environment-based configuration as the OSS server.
    pub async fn start(config: FrontendConfig) -> anyhow::Result<Self> {
        Self::start_with_extensions(config, QueryExtensions::default()).await
    }

    /// Start the same warehouse server with extra SQL read capabilities.
    /// Deploy the matching execution bundle on the scheduler and executors.
    pub async fn start_with_extensions(
        config: FrontendConfig,
        extensions: QueryExtensions,
    ) -> anyhow::Result<Self> {
        Self::start_configured(config, extensions, None).await
    }

    /// Replace Basic credential verification, not managed accounts or local
    /// permissions. The provider must link to an existing enabled account.
    /// In this mode, a rejected or unavailable provider never falls back to
    /// the account's stored password.
    pub async fn start_with_identity_provider(
        config: FrontendConfig,
        extensions: QueryExtensions,
        identity: impl IdentityProvider,
    ) -> anyhow::Result<Self> {
        ensure!(
            matches!(config.auth, FrontendAuth::Managed) && config.namespace_authorization_preview,
            "Identity providers require managed accounts and protected warehouse authorization"
        );
        Self::start_configured(config, extensions, Some(Arc::new(identity))).await
    }

    /// Start a read-only-by-default frontend with no ambient warehouse. After successful
    /// credential verification, `select` authorizes the requested [`crate::WAREHOUSE_HEADER`]
    /// for the caller and returns a catalog opened with [`LanceCatalog::open_scoped`].
    /// Return the catalog and stable principal ID, or `Ok(None)` to deny login.
    /// With an identity provider, both callbacks receive `account:<uuid>` and
    /// the selection must return that same UUID.
    /// Before each authenticated RPC, `recheck` receives the same caller and
    /// warehouse ID, regardless of request headers. Return current grants
    /// for the bound principal. No access or a changed principal ID revokes the
    /// session; an error or timeout rejects only that RPC.
    /// Neither callback runs on workers, which must resolve storage for the bound
    /// catalog. Keep the scheduler and workers trusted and private.
    pub async fn start_scoped_reads<F, Fut, C, Check>(
        config: ScopedReadConfig,
        execution: ExecutionExtensions,
        select: F,
        recheck: C,
    ) -> anyhow::Result<Self>
    where
        F: Fn(ExtensionCaller, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<Option<(Arc<LanceCatalog>, uuid::Uuid)>>>
            + Send
            + 'static,
        C: Fn(ExtensionCaller, String) -> Check + Send + Sync + 'static,
        Check: Future<Output = anyhow::Result<Option<ScopedReadAccess>>> + Send + 'static,
    {
        let limits = session_limits(
            config.auth_session_ttl_seconds,
            config.auth_max_sessions,
            config.auth_max_password_checks,
        )?;
        let server = server_builder(Some(config.tls))?;
        ensure!(
            config.catalog_free_sql.is_none() || matches!(&config.login, ScopedLogin::Delegated(_)),
            "Catalog-free SQL requires a delegated identity provider"
        );
        ensure!(
            !config.warehouse_grants.insert || config.warehouse_access_admin.is_some(),
            "Warehouse INSERT grants require an access administration handler"
        );
        ensure!(
            !config.warehouse_grants.delete || config.warehouse_access_admin.is_some(),
            "Warehouse DELETE grants require an access administration handler"
        );
        let local = !config.local_journals.is_empty() || config.journal_directory.is_some();
        ensure!(
            !local || config.postgres_journals.is_none(),
            "Choose one scoped write journal backend"
        );
        let has_journal_source = local || config.postgres_journals.is_some();
        ensure!(
            !config.inspect_write_operations || has_journal_source,
            "Write operation inspection requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.recover_write_operations || has_journal_source,
            "Write operation recovery requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !(config.insert_values || config.insert_select) || has_journal_source,
            "Scoped inserts require a local write journal or PostgreSQL journals"
        );
        ensure!(
            config.maintenance.is_empty() || has_journal_source,
            "Scoped table maintenance requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.delete || has_journal_source,
            "Scoped DELETE requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.create_fts_index || has_journal_source,
            "Scoped FTS index creation requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.optimize_fts_index || has_journal_source,
            "Scoped FTS index optimization requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.drop_fts_index || has_journal_source,
            "Scoped FTS index drop requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.create_namespace || has_journal_source,
            "Scoped namespace creation requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.drop_namespace || has_journal_source,
            "Scoped namespace deletion requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.create_view || has_journal_source,
            "Scoped view creation requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.drop_view || has_journal_source,
            "Scoped view deletion requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            !config.conditional_drops
                || (config.drop_namespace || config.drop_view || config.drop_table),
            "Conditional drops require an enabled drop kind"
        );
        ensure!(
            !config.drop_table || has_journal_source,
            "Scoped table deletion requires a local write journal or PostgreSQL journals"
        );
        ensure!(
            config.table_owner_resolver.is_none() || has_journal_source,
            "Table ownership transfer requires a local write journal or PostgreSQL journals"
        );
        if let Some(limit) = config.create_ingest_max_bytes {
            ensure!(
                limit > 0,
                "Scoped ingestion requires a positive upload byte limit"
            );
            ensure!(
                has_journal_source,
                "Scoped ingestion requires a local write journal or PostgreSQL journals"
            );
        }
        let forwarding = match config.write_forwarding {
            Some(forwarding) => {
                ensure!(
                    config.postgres_journals.is_some() && config.shared_sessions.is_some(),
                    "Write forwarding requires PostgreSQL journals and shared sessions"
                );
                let uri: tonic::transport::Uri = forwarding
                    .address
                    .parse()
                    .map_err(|_| anyhow::anyhow!("Invalid write forwarding address"))?;
                ensure!(
                    uri.scheme_str() == Some("https") && uri.host().is_some(),
                    "Write forwarding address must be an https:// URI"
                );
                let tls = tonic::transport::ClientTlsConfig::new()
                    .ca_certificate(tonic::transport::Certificate::from_pem(forwarding.ca_pem));
                Some((forwarding.address, tls))
            }
            None => None,
        };
        let standby_address = forwarding.as_ref().map(|(address, _)| address.clone());
        let journals = match config.postgres_journals {
            Some(postgres) => ScopedJournals::postgres(postgres, standby_address).await?,
            None => ScopedJournals::open(config.local_journals)
                .await?
                .with_directory_resolver(config.journal_directory),
        };
        let journal_ownership = journals.postgres_ownership();
        let warehouses = ScopedWarehouses::new(select, recheck, journals)
            .with_admission_revisions(config.admission_revisions);
        let auth = Some(match config.login {
            ScopedLogin::PasswordFile(path) => {
                Auth::load_scoped(&path, limits, warehouses, config.shared_sessions)?
            }
            ScopedLogin::Delegated(provider) => Auth::scoped_with_identity(
                limits,
                provider,
                warehouses,
                config.catalog_free_sql,
                config.shared_sessions,
            )?,
        });
        let mut extensions = QueryExtensions::default().with_execution(execution);
        if let Some(resolver) = config.file_reads {
            extensions = extensions.with_file_reads(resolver);
        }
        let app = App {
            fixed: None,
            scheduler: config.scheduler,
            max_upload_bytes: config.create_ingest_max_bytes.unwrap_or(0),
            execution_timeout: config.execution_timeout.max(Duration::from_secs(1)),
            extensions,
        };
        app.remote_session().await?;
        let mut frontend = Self::bind(server, app, auth, false, config.flight_bind).await?;
        if let (Some((_, tls)), Some(ownership)) = (forwarding, &journal_ownership) {
            frontend.service.forwarding = Some(Arc::new(crate::flight::Forwarding::new(
                ownership.clone(),
                tls,
            )));
        }
        frontend.service.live_writes = journal_ownership.as_ref().map(|o| o.live_writes());
        frontend.journal_ownership = journal_ownership;
        frontend.service.scoped_inspect_write_operations = config.inspect_write_operations;
        frontend.service.scoped_recover_write_operations = config.recover_write_operations;
        frontend.service.scoped_prepared_updates = config.prepared_updates;
        frontend.service.scoped_maintenance = config.maintenance;
        frontend.service.scoped_insert_values = config.insert_values;
        frontend.service.scoped_insert_select = config.insert_select;
        frontend.service.scoped_delete = config.delete;
        frontend.service.scoped_create_fts_index = config.create_fts_index;
        frontend.service.scoped_optimize_fts_index = config.optimize_fts_index;
        frontend.service.scoped_drop_fts_index = config.drop_fts_index;
        frontend.service.scoped_create_namespace = config.create_namespace;
        frontend.service.scoped_conditional_drops = config.conditional_drops;
        frontend.service.scoped_drop_namespace = config.drop_namespace;
        frontend.service.scoped_create_table = config.create_table;
        frontend.service.scoped_create_view = config.create_view;
        frontend.service.scoped_drop_view = config.drop_view;
        frontend.service.scoped_drop_table = config.drop_table;
        frontend.service.table_owner_resolver = config.table_owner_resolver;
        frontend.service.owner_kinds = config.owner_kinds;
        frontend.service.warehouse_access_admin = config.warehouse_access_admin;
        frontend.service.warehouse_grants = config.warehouse_grants;
        Ok(frontend)
    }

    async fn start_configured(
        config: FrontendConfig,
        extensions: QueryExtensions,
        identity: Option<Arc<dyn IdentityProvider>>,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        ensure!(
            extensions.warehouse_read_policy().is_none() || config.namespace_authorization_preview,
            "Warehouse read policies require protected warehouse authorization"
        );
        ensure!(
            extensions.file_reads().is_none() || config.namespace_authorization_preview,
            "File reads require protected warehouse authorization"
        );
        extensions.validate_file_reads()?;
        let server = server_builder(config.tls)?;
        let limits = session_limits(
            config.auth_session_ttl_seconds,
            config.auth_max_sessions,
            config.auth_max_password_checks,
        )?;
        let auth = match config.auth {
            FrontendAuth::None => None,
            FrontendAuth::PasswordFile(path) => Some(Auth::load(&path, limits)?),
            FrontendAuth::Managed => {
                let database = config
                    .control_database
                    .as_deref()
                    .ok_or_else(|| anyhow!("Managed accounts require PostgreSQL"))?;
                Some(match identity {
                    Some(provider) => {
                        Auth::managed_with_identity(database, limits, provider).await?
                    }
                    None => Auth::managed(database, limits).await?,
                })
            }
        };
        let journal = match config.control_database.as_deref() {
            Some(database) => Control::Postgres(
                Postgres::open_for_serving(
                    database,
                    &config.catalog_root,
                    config.namespace_authorization_preview,
                )
                .await?,
            ),
            None => Journal::open(&config.state_dir, &config.catalog_root)?.into(),
        };
        journal.reconcile(None).await?;
        let catalog = Arc::new(LanceCatalog::open(&config.catalog_root).await?);
        extensions.check_catalog_names(&catalog).await?;
        let app = App {
            fixed: Some(FixedWarehouse {
                catalog,
                journal: Arc::new(journal),
            }),
            scheduler: config.scheduler,
            max_upload_bytes: config.max_upload_bytes,
            execution_timeout: config.execution_timeout.max(Duration::from_secs(1)),
            extensions,
        };
        if !config.namespace_authorization_preview {
            app.session().await?;
        }
        Self::bind(
            server,
            app,
            auth,
            config.namespace_authorization_preview,
            config.flight_bind,
        )
        .await
    }

    async fn bind(
        server: Server,
        app: App,
        auth: Option<Arc<Auth>>,
        namespace_preview: bool,
        flight_bind: SocketAddr,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            server,
            service: SqlService::new(app)
                .with_auth(auth.clone())
                .with_namespace_preview(namespace_preview),
            auth,
            listener: TcpListener::bind(flight_bind).await?,
            journal_ownership: None,
        })
    }

    /// The actual listener address, including the assigned port if configured as `0`.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Serve until shutdown. A scoped PostgreSQL journal owner that can no
    /// longer prove ownership stops the listener and returns an error. A
    /// standby takes over when the lock is free.
    ///
    /// On shutdown a frontend with PostgreSQL journals, owner or standby, first
    /// refuses new writes (they get a retryable UNAVAILABLE) and waits, at most
    /// the execution timeout plus [`WRITE_DRAIN_MARGIN`], for every write it
    /// accepted: still being prepared, running, or forwarded to the owner.
    /// Then it stops serving, waiting at most [`CONNECTION_DRAIN`] for open
    /// requests, and returns, which releases journal ownership. Allow
    /// `execution timeout + 30 s` for termination.
    pub async fn serve(self, shutdown: impl Future<Output = ()>) -> anyhow::Result<()> {
        let incoming = futures::stream::unfold(self.listener, |listener| async {
            Some((listener.accept().await.map(|(socket, _)| socket), listener))
        });
        let drain_limit = self.service.app.execution_timeout + WRITE_DRAIN_MARGIN;
        let writes = self.service.live_writes.clone();
        let (drained, stopping) = tokio::sync::oneshot::channel();
        let graceful = async move {
            shutdown.await;
            if let Some(writes) = &writes {
                if !writes.drain(drain_limit).await {
                    eprintln!("Shutdown: running writes did not finish; the next journal owner settles them");
                }
            }
            let _ = drained.send(());
        };
        let serving = self
            .server
            .layer(AuthLayer(self.auth))
            .add_service(
                FlightServiceServer::new(self.service).max_decoding_message_size(64 * 1024 * 1024),
            )
            .serve_with_incoming_shutdown(incoming, graceful);
        // Open connections may outlive the drain; stop waiting for them.
        let serving = async {
            tokio::pin!(serving);
            tokio::select! {
                result = &mut serving => return result,
                Ok(()) = stopping => {}
            }
            tokio::time::timeout(CONNECTION_DRAIN, serving)
                .await
                .unwrap_or(Ok(()))
        };
        if let Some(ownership) = self.journal_ownership {
            tokio::select! {
                result = serving => result?,
                lost = ownership.run() => return lost,
            }
        } else {
            serving.await?;
        }
        Ok(())
    }
}

/// Time beyond the execution timeout for a running write to record its outcome.
pub const WRITE_DRAIN_MARGIN: Duration = Duration::from_secs(20);
/// Longest wait for open requests after writes have drained.
pub const CONNECTION_DRAIN: Duration = Duration::from_secs(5);

fn session_limits(
    ttl_seconds: u32,
    max_sessions: u32,
    max_password_checks: u32,
) -> anyhow::Result<SessionLimits> {
    ensure!(
        ttl_seconds > 0 && max_sessions > 0 && (1..=1024).contains(&max_password_checks),
        "Invalid authentication session limits"
    );
    Ok(SessionLimits {
        ttl: Duration::from_secs(ttl_seconds.into()),
        max_sessions: max_sessions as usize,
        max_password_checks: max_password_checks as usize,
    })
}

fn server_builder(tls: Option<FrontendTls>) -> anyhow::Result<Server> {
    let server = Server::builder();
    let Some(FrontendTls { cert, key }) = tls else {
        return Ok(server);
    };
    // AWS storage also enables AWS-LC. Select ring only if the host hasn't
    // already selected a rustls provider.
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
    let identity = Identity::from_pem(std::fs::read(cert)?, std::fs::read(key)?);
    Ok(server.tls_config(ServerTlsConfig::new().identity(identity))?)
}

pub(crate) async fn open_control(
    root: &str,
    database: Option<&str>,
    state_dir: &std::path::Path,
) -> anyhow::Result<Control> {
    Ok(match database {
        Some(database) => Control::Postgres(Postgres::open(database, root).await?),
        None => Journal::open(state_dir, root)?.into(),
    })
}
