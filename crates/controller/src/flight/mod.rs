//! Flight SQL transport using Apache Arrow's official server trait and encoder.
//! Query tickets pin a planned DataFrame, not SQL text that could resolve to a
//! different snapshot later. Tickets are random, bounded, expiring and single-use.
//!
//! The trait implementation lives here; handler bodies are grouped into child
//! modules by concern (`handles`, `write`, `ingest`, `metadata`).
mod extension_access;
mod forward;
pub(crate) use forward::nothing_ran;
pub(crate) use forward::Forwarding;
mod file_reads;
mod handles;
mod ingest;
mod insert_sources;
mod metadata;
mod namespace_preview;
mod object_drop;
mod prepared_scoped;
#[cfg(test)]
mod prepared_scoped_tests;
#[cfg(test)]
mod protected_recovery_tests;
mod relation_access;
mod scoped_delete;
mod scoped_fts_index;
mod scoped_write;
mod session;
mod status;
mod table_owner;
mod user_admin;
mod warehouse_access;
mod write;
mod write_inspection;
mod write_recovery;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use arrow_flight::{
    flight_service_server::FlightService,
    sql::{server::FlightSqlService, *},
    FlightDescriptor, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket,
};
use tonic::{Request, Response, Status};

use crate::{
    auth::{Auth, Caller},
    authorization::warehouse_sql::WarehouseGrantOptions,
    configuration::App,
    control::live_writes::{AcceptedWrite, LiveWrites},
    warehouse::TableOwnerResolver,
};
use handles::Handle;

type Output = Response<<SqlService as FlightService>::DoGetStream>;

/// Served Flight SQL state. Handles are per-process and expire; every write is
/// serialized per destination lane before any catalog snapshot is loaded.
#[derive(Clone)]
pub(crate) struct SqlService {
    pub(super) app: App,
    pub(crate) scoped_inspect_write_operations: bool,
    pub(crate) scoped_recover_write_operations: bool,
    pub(crate) scoped_prepared_updates: bool,
    pub(crate) scoped_maintenance: std::collections::BTreeSet<lance::MaintenanceKind>,
    pub(crate) scoped_insert_values: bool,
    pub(crate) scoped_insert_select: bool,
    pub(crate) scoped_delete: bool,
    pub(crate) scoped_create_fts_index: bool,
    pub(crate) scoped_optimize_fts_index: bool,
    pub(crate) scoped_drop_fts_index: bool,
    pub(crate) scoped_create_namespace: bool,
    pub(crate) scoped_drop_namespace: bool,
    pub(crate) scoped_create_table: bool,
    pub(crate) scoped_create_view: bool,
    pub(crate) scoped_drop_view: bool,
    pub(crate) scoped_drop_table: bool,
    pub(crate) scoped_conditional_drops: bool,
    pub(crate) table_owner_resolver: Option<Arc<TableOwnerResolver>>,
    pub(crate) owner_kinds: std::collections::BTreeSet<lance::OwnedObjectKind>,
    pub(crate) warehouse_access_admin: Option<Arc<dyn crate::WarehouseAccessAdmin>>,
    pub(crate) warehouse_grants: WarehouseGrantOptions,
    pub(crate) forwarding: Option<Arc<forward::Forwarding>>,
    /// Set with PostgreSQL journals, where shutdown hands over ownership.
    pub(crate) live_writes: Option<Arc<LiveWrites>>,
    auth: Option<Arc<Auth>>,
    namespace_preview: bool,
    pub(super) tickets: Arc<Mutex<HashMap<String, Handle>>>,
    pub(super) prepared: Arc<Mutex<HashMap<String, Handle>>>,
    pub(super) writes: crate::control::writes::WriteLanes,
    pub(super) namespace_gate: Arc<tokio::sync::RwLock<()>>,
}

impl SqlService {
    pub(crate) fn new(app: App) -> Self {
        Self {
            app,
            scoped_inspect_write_operations: false,
            scoped_recover_write_operations: false,
            scoped_prepared_updates: false,
            scoped_maintenance: Default::default(),
            scoped_insert_values: false,
            scoped_insert_select: false,
            scoped_delete: false,
            scoped_create_fts_index: false,
            scoped_optimize_fts_index: false,
            scoped_drop_fts_index: false,
            scoped_create_namespace: false,
            scoped_drop_namespace: false,
            scoped_create_table: false,
            scoped_create_view: false,
            scoped_drop_view: false,
            scoped_drop_table: false,
            scoped_conditional_drops: false,
            table_owner_resolver: None,
            owner_kinds: Default::default(),
            warehouse_access_admin: None,
            warehouse_grants: WarehouseGrantOptions::default(),
            forwarding: None,
            live_writes: None,
            auth: None,
            namespace_preview: false,
            tickets: Default::default(),
            prepared: Default::default(),
            writes: Default::default(),
            namespace_gate: Default::default(),
        }
    }

    /// Shutdown waits for this write request until the result is dropped.
    fn accept_write(&self) -> Result<Option<AcceptedWrite>, Status> {
        self.live_writes
            .as_ref()
            .map(|writes| writes.accept())
            .transpose()
    }

    pub(crate) fn with_auth(mut self, auth: Option<Arc<Auth>>) -> Self {
        self.auth = auth;
        self
    }

    pub(crate) fn with_namespace_preview(mut self, enabled: bool) -> Self {
        self.namespace_preview = enabled;
        self
    }

    fn catalog<'a>(&'a self, caller: &'a Caller) -> Result<&'a Arc<lance::LanceCatalog>, Status> {
        if self.app.is_scoped() {
            Ok(&Self::warehouse_reader(caller)?.catalog)
        } else {
            Ok(&self.app.fixed()?.catalog)
        }
    }

    fn warehouse_reader(caller: &Caller) -> Result<&crate::warehouse::WarehouseReader, Status> {
        caller
            .warehouse
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("Missing authenticated warehouse binding"))
    }
}

type HandshakeStream =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<HandshakeResponse, Status>> + Send>>;

#[tonic::async_trait]
impl FlightSqlService for SqlService {
    type FlightService = Self;

    async fn do_handshake(
        &self,
        request: Request<tonic::Streaming<HandshakeRequest>>,
    ) -> Result<Response<HandshakeStream>, Status> {
        let auth = self
            .auth
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Password login is not enabled"))?;
        // Standard Basic-token clients supply the credentials in gRPC metadata,
        // not in a Flight message body. Do not wait for a client-stream payload.
        let authorization = auth.login(request.metadata()).await?;
        let mut response: Response<HandshakeStream> =
            Response::new(Box::pin(futures::stream::once(async {
                Ok(HandshakeResponse {
                    protocol_version: 0,
                    payload: Default::default(),
                })
            })));
        response
            .metadata_mut()
            .insert("authorization", authorization);
        Ok(response)
    }

    async fn list_custom_actions(&self) -> Option<Vec<Result<arrow_flight::ActionType, Status>>> {
        self.close_session_action()
    }

    async fn do_action_fallback(
        &self,
        request: Request<arrow_flight::Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        if request.get_ref().r#type == session::CLOSE_SESSION {
            return self.close_session(request).await;
        }
        Caller::of(&request).reject_catalog_free()?;
        Err(Status::invalid_argument(format!(
            "do_action: The defined request is invalid: {:?}",
            request.get_ref().r#type
        )))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}

    async fn do_put_statement_update(
        &self,
        command: CommandStatementUpdate,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let _accepted = self.accept_write()?;
        self.update_statement(command, request).await
    }

    async fn do_put_statement_ingest(
        &self,
        command: CommandStatementIngest,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        Caller::of(&request).reject_catalog_free()?;
        let _accepted = self.accept_write()?;
        self.ingest_statement(command, request).await
    }

    async fn do_put_prepared_statement_update(
        &self,
        command: CommandPreparedStatementUpdate,
        request: Request<arrow_flight::sql::server::PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        Caller::of(&request).reject_catalog_free()?;
        let _accepted = self.accept_write()?;
        self.prepared_update(command, request).await
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        let caller = Caller::of(&request);
        let plan = if self.app.is_scoped() {
            self.plan(&query.query, &caller).await?
        } else if let Some(command) = user_admin::parse(&query.query)? {
            self.plan_user_admin(command, &caller).await?
        } else {
            self.plan(&query.query, &caller).await?
        };
        self.info(plan, caller.session, request.into_inner())
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.ticket_output(&ticket.statement_handle, Caller::of(&request))
            .await
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        request: Request<arrow_flight::Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let caller = Caller::of(&request);
        caller.reject_catalog_free()?;
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        self.create_prepared(query, caller).await
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let caller = Caller::of(&request);
        let plan = self
            .prepared_query(&query.prepared_statement_handle, &caller)
            .await?;
        if matches!(plan, handles::ResultPlan::ShowUsers) {
            self.plan_user_admin(user_admin::Command::Show, &caller)
                .await?;
        }
        self.info(plan, caller.session, request.into_inner())
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        request: Request<arrow_flight::Action>,
    ) -> Result<(), Status> {
        let caller = Caller::of(&request);
        caller.reject_catalog_free()?;
        self.close_prepared(&query.prepared_statement_handle, caller.session)
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(
            self.catalogs(query, &Caller::of(&request)).await?,
            Caller::of(&request).session,
            request.into_inner(),
        )
    }
    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.catalogs(query, &Caller::of(&request)).await?)
            .await
    }
    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(
            self.schemas(query, &Caller::of(&request)).await?,
            Caller::of(&request).session,
            request.into_inner(),
        )
    }
    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.schemas(query, &Caller::of(&request)).await?)
            .await
    }
    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(
            self.tables(query, &Caller::of(&request)).await?,
            Caller::of(&request).session,
            request.into_inner(),
        )
    }
    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.tables(query, &Caller::of(&request)).await?)
            .await
    }
    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        self.info(
            self.table_types(query).await?,
            Caller::of(&request).session,
            request.into_inner(),
        )
    }
    async fn do_get_table_types(
        &self,
        query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.table_types(query).await?).await
    }
    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let caller = Caller::of(&request);
        self.info(
            self.sql_info(query, &caller).await?,
            caller.session,
            request.into_inner(),
        )
    }
    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<Ticket>,
    ) -> Result<Output, Status> {
        self.output(self.sql_info(query, &Caller::of(&request)).await?)
            .await
    }
}
