//! Write-path Flight SQL handlers: statement updates, bulk ingest and prepared
//! updates. Every effect acquires its destination lane and records a durable
//! pending operation before any remote execution.
use arrow_flight::sql::{server::PeekableFlightDataStream, *};
use datafusion::{logical_expr::LogicalPlan, prelude::SessionContext};
use futures::StreamExt;
use tonic::{Request, Status};

use crate::{authorization::Resource, catalog::management};

use super::{
    handles::ResultPlan,
    status::{client_request_id, internal, mutation_rows, operation_error, write_status},
    user_admin, write_inspection, write_recovery, SqlService,
};

pub(super) struct JournaledMutation {
    pub(super) ctx: SessionContext,
    pub(super) plan: LogicalPlan,
    pub(super) intent: lance::WriteIntent,
    pub(super) key: [String; 3],
}

fn reject_admin_request_id(request_id: Option<&str>) -> Result<(), Status> {
    if request_id.is_some() {
        return Err(Status::invalid_argument(
            "User administration does not accept warehouse write request IDs",
        ));
    }
    Ok(())
}

impl SqlService {
    pub(super) async fn plan(
        &self,
        sql: &str,
        caller: &crate::auth::Caller,
    ) -> Result<ResultPlan, Status> {
        if self.app.is_scoped() {
            if write_inspection::parse(sql)? {
                self.require_write_operation_inspection(caller)?;
                return Ok(ResultPlan::ShowWriteOperations);
            }
            let (ctx, snapshot, scope) = self.warehouse_session(caller, true).await?;
            let mut statement = crate::catalog::names::statement(&ctx, sql)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            self.register_warehouse_views(&ctx, &snapshot, &scope, Some(&statement))
                .await?;
            self.register_warehouse_search(&ctx, &scope, &statement)
                .await?;
            let files = self
                .register_file_reads(&ctx, caller, &mut statement)
                .await?;
            return Ok(ResultPlan::Query(Box::new(
                crate::configuration::read_statement(&ctx, statement)
                    .await
                    .map_err(|e| Status::invalid_argument(e.to_string()))?,
            ))
            .protect(self.query_read_admission(
                Some(scope),
                false,
                Default::default(),
                files,
            )));
        }
        let _catalog = self.namespace_gate.read().await;
        let (ctx, scope) = if self.namespace_preview {
            let scope = self.read_scope(caller).await?;
            (self.scoped_session(&scope, true, true).await?, Some(scope))
        } else {
            let ctx = self.app.session().await.map_err(internal)?;
            crate::catalog::views::register_referenced(&ctx, self.app.fixed()?.catalog.root(), sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            (ctx, None)
        };
        let revisions = self
            .extension_sources(caller, true)
            .await?
            .register(&ctx, self.app.extensions.execution())
            .map_err(internal)?;
        self.app
            .extensions
            .register_read_embedding(&ctx)
            .map_err(internal)?;
        self.app.extensions.configure_read_optimizer(&ctx);
        let (query, files) = if self.app.extensions.file_reads().is_some() {
            let mut statement = crate::catalog::names::statement(&ctx, sql)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            let files = self
                .register_file_reads(&ctx, caller, &mut statement)
                .await?;
            (
                crate::configuration::read_statement(&ctx, statement).await,
                files,
            )
        } else {
            (crate::configuration::read_query(&ctx, sql).await, None)
        };
        Ok(ResultPlan::Query(Box::new(
            query.map_err(|e| Status::invalid_argument(e.to_string()))?,
        ))
        .protect(self.query_read_admission(scope, true, revisions, files)))
    }

    pub(super) async fn update_plan(&self, sql: &str) -> Result<(), Status> {
        self.require_warehouse_data()?;
        let catalog = &self.app.fixed()?.catalog;
        let _catalog = self.namespace_gate.read().await;
        if crate::catalog::management::is_catalog_ddl(sql) {
            return crate::catalog::management::ddl_plan(catalog, sql)
                .await
                .map(|_| ());
        }
        let ctx = self.app.session().await.map_err(internal)?;
        if crate::catalog::indexes::is_index_statement(sql) {
            return crate::catalog::indexes::plan(&ctx, sql).await.map(|_| ());
        }
        crate::catalog::views::register_referenced(&ctx, catalog.root(), sql)
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        crate::catalog::management::mutation_plan(&ctx, sql)
            .await
            .map(|_| ())
    }

    /// Standard `CommandStatementUpdate`: consume the whole command stream
    /// before any mutation and honor a client-supplied idempotency key.
    pub(super) async fn update_statement(
        &self,
        command: CommandStatementUpdate,
        mut request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let mut caller = crate::auth::Caller::of(&request);
        if command.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        let drain = async {
            while let Some(message) = request.get_mut().next().await {
                let message = message?;
                if !message.data_body.is_empty() || !message.data_header.is_empty() {
                    return Err(Status::invalid_argument(
                        "StatementUpdate does not accept Arrow batches",
                    ));
                }
            }
            Ok(())
        };
        if self.app.is_scoped()
            || self.namespace_preview
            || user_admin::parse(&command.query)?.is_some()
        {
            tokio::time::timeout(self.app.execution_timeout, drain)
                .await
                .map_err(|_| Status::deadline_exceeded("Statement update input timed out"))??;
        } else {
            drain.await?;
        }
        let request_id = client_request_id(request.metadata())?;
        if self.forwards(&caller) {
            let forwarded = self.forward_update(&command.query, request.metadata());
            if let Some(rows) = forwarded.await? {
                return Ok(rows);
            }
            caller = self.after_takeover(&caller).await?;
        }
        self.dispatch_update(&command.query, request_id, caller)
            .await
    }

    async fn dispatch_update(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: crate::auth::Caller,
    ) -> Result<i64, Status> {
        let command = CommandStatementUpdate {
            query: sql.to_owned(),
            transaction_id: None,
        };
        let scoped = self.app.is_scoped();
        if caller.catalog_free.is_none() && self.app.extensions.file_reads().is_some() {
            if let Some(grant) = crate::authorization::storage::parse(sql)? {
                return self
                    .update_storage_read(caller, grant, request_id.as_deref())
                    .await;
            }
        }
        let recovery = if scoped && caller.catalog_free.is_none() {
            write_recovery::parse(&command.query)?
        } else {
            None
        };
        let table_owner =
            if scoped && caller.catalog_free.is_none() && self.table_owner_resolver.is_some() {
                crate::authorization::owner_statement(&command.query, |r| {
                    self.owner_kinds.contains(&r.native())
                })?
            } else {
                None
            };
        let warehouse_access = if scoped
            && caller.catalog_free.is_none()
            && table_owner.is_none()
            && self.warehouse_access_admin.is_some()
        {
            crate::authorization::warehouse_sql::parse(&command.query, self.warehouse_grants)?
        } else {
            None
        };
        if caller.catalog_free.is_none()
            && (!scoped
                || !(self.scoped_insert_values
                    || self.scoped_insert_select
                    || self.scoped_delete
                    || self.scoped_create_fts_index
                    || self.scoped_optimize_fts_index
                    || self.scoped_drop_fts_index
                    || !self.scoped_maintenance.is_empty()
                    || self.scoped_create_namespace
                    || self.scoped_drop_namespace
                    || self.scoped_create_table
                    || self.scoped_create_view
                    || self.scoped_drop_view
                    || self.scoped_drop_table
                    || table_owner.is_some()
                    || warehouse_access.is_some()
                    || recovery.is_some()))
        {
            self.app.fixed()?;
        }
        let admin = if scoped {
            None
        } else {
            user_admin::parse(&command.query)?
        };
        if let Some(principal) = caller.catalog_free {
            let denied = crate::catalog_free::denied;
            let auth = self.auth.as_ref().ok_or_else(denied)?;
            // Login or capability may have been revoked during client I/O.
            let current = auth
                .recheck_session(caller.session.ok_or_else(denied)?)
                .await?;
            if current.catalog_free != Some(principal) {
                return Err(denied());
            }
            return auth
                .catalog_free_handler()?
                .execute_update(principal, &command.query, request_id.as_deref())
                .await;
        }
        if scoped {
            if let Some((resource, path, login)) = table_owner {
                return self
                    .transfer_owner(&command.query, request_id, caller, resource, path, login)
                    .await;
            }
            if let Some(operation) = recovery {
                return self
                    .recover_write_operation(&caller, operation, request_id.as_deref())
                    .await;
            }
            if let Some(command) = warehouse_access {
                return self
                    .update_warehouse_access(caller, command, request_id.as_deref())
                    .await;
            }
            if self.scoped_delete {
                if let Some(delete) = management::scoped_delete_statement(&command.query)? {
                    return self
                        .execute_scoped_delete(&command.query, request_id, caller, delete)
                        .await;
                }
            }
            if !self.scoped_maintenance.is_empty() {
                if let Some(index) =
                    crate::catalog::indexes::scoped_maintenance_statement(&command.query)?
                {
                    if !matches!(&index.action,crate::catalog::indexes::ScopedFtsIndexAction::Maintenance(action) if self.scoped_maintenance.contains(&action.kind()))
                    {
                        return Err(Status::unimplemented(
                            "Scoped table maintenance operation not enabled",
                        ));
                    }
                    return self
                        .execute_scoped_fts_index(&command.query, request_id, caller, index)
                        .await;
                }
            }
            if self.scoped_create_fts_index {
                if let Some(index) =
                    crate::catalog::indexes::scoped_fts_index_statement(&command.query)?
                {
                    return self
                        .execute_scoped_fts_index(&command.query, request_id, caller, index)
                        .await;
                }
            }
            if self.scoped_optimize_fts_index {
                if let Some(index) =
                    crate::catalog::indexes::scoped_fts_optimize_statement(&command.query)?
                {
                    return self
                        .execute_scoped_fts_index(&command.query, request_id, caller, index)
                        .await;
                }
            }
            if self.scoped_drop_fts_index {
                if let Some(index) =
                    crate::catalog::indexes::scoped_fts_drop_statement(&command.query)?
                {
                    return self
                        .execute_scoped_fts_index(&command.query, request_id, caller, index)
                        .await;
                }
            }
            if let Some(change) = management::namespace_change(&command.query)? {
                if matches!(
                    change,
                    lance::CatalogChange::CreateNamespace {
                        database: false,
                        ..
                    }
                ) {
                    return self
                        .execute_scoped_create_namespace(&command.query, request_id, caller, change)
                        .await;
                }
                if !self.scoped_drop_namespace {
                    return Err(Status::unimplemented(
                        "Scoped DROP NAMESPACE is not enabled",
                    ));
                }
                let (path, conditional) = management::drop_namespace_path(change)?;
                return self
                    .execute_scoped_object_drop(
                        &command.query,
                        request_id,
                        caller,
                        Resource::Namespace,
                        path,
                        conditional,
                    )
                    .await;
            }
            if self.scoped_create_view {
                if let Some((path, query)) =
                    crate::catalog::management::create_view_statement(&command.query)?
                {
                    return self
                        .execute_scoped_create_view(&command.query, request_id, caller, path, query)
                        .await;
                }
            }
            if self.scoped_drop_view || self.scoped_drop_table {
                let target =
                    management::drop_relation_statement(&command.query, |kind| match kind {
                        lance::RelationKind::View => self.scoped_drop_view,
                        lance::RelationKind::Table => self.scoped_drop_table,
                    })?;
                if let Some((kind, path, conditional)) = target {
                    return self
                        .execute_scoped_object_drop(
                            &command.query,
                            request_id,
                            caller,
                            Resource::Relation(kind),
                            path,
                            conditional,
                        )
                        .await;
                }
            }
            if crate::catalog::management::is_create_table(&command.query) {
                return self
                    .execute_scoped_create_table(&command.query, request_id, caller)
                    .await;
            }
            return self
                .execute_scoped_insert(&command.query, request_id, caller)
                .await;
        }
        if let Some(command) = admin {
            reject_admin_request_id(request_id.as_deref())?;
            return self.execute_plain_user_admin(command, &caller).await;
        }
        self.execute_update(&command.query, request_id, caller)
            .await
    }

    /// Standard `CommandPreparedStatementUpdate`. Only user administration
    /// accepts parameters, which never pass into the warehouse write path.
    pub(super) async fn prepared_update(
        &self,
        command: CommandPreparedStatementUpdate,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        let request_id = client_request_id(request.metadata())?;
        let mut caller = crate::auth::Caller::of(&request);
        let sql = match self.prepared(&command.prepared_statement_handle, caller.session)? {
            ResultPlan::UserUpdate(change) => {
                reject_admin_request_id(request_id.as_deref())?;
                return self
                    .execute_user_admin(&caller, change, request.into_inner())
                    .await;
            }
            ResultPlan::Update(sql) => sql,
            _ => {
                return Err(Status::invalid_argument(
                    "Prepared statement is not an update statement",
                ))
            }
        };
        let metadata = request.metadata().clone();
        // The Rust Flight SQL client sends a descriptor-only first frame; ADBC
        // may attach an empty parameter schema instead. Only the former has no
        // IPC message to decode. Do not drop a payload or swallow a stream error.
        let frames = request
            .into_inner()
            .enumerate()
            .filter_map(|(i, message)| async move {
                if i == 0
                    && message.as_ref().is_ok_and(|m| {
                        m.flight_descriptor.is_some()
                            && m.data_header.is_empty()
                            && m.data_body.is_empty()
                            && m.app_metadata.is_empty()
                    })
                {
                    None
                } else {
                    Some(message.map_err(arrow_flight::error::FlightError::from))
                }
            });
        let mut parameters =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(frames);
        let drain = async {
            while let Some(batch) = parameters.next().await {
                let batch = batch.map_err(|e| Status::invalid_argument(e.to_string()))?;
                if batch.num_columns() != 0 || batch.num_rows() != 0 {
                    return Err(Status::unimplemented("Bound parameters are not supported"));
                }
            }
            if parameters
                .schema()
                .is_some_and(|schema| !schema.fields().is_empty())
            {
                return Err(Status::unimplemented("Bound parameters are not supported"));
            }
            Ok(())
        };
        tokio::time::timeout(self.app.execution_timeout, drain)
            .await
            .map_err(|_| Status::deadline_exceeded("Prepared update input timed out"))??;
        if self.forwards(&caller) {
            // The owner runs the saved SQL as a statement update.
            if let Some(rows) = self.forward_update(&sql, &metadata).await? {
                return Ok(rows);
            }
            caller = self.after_takeover(&caller).await?;
        }
        self.dispatch_update(&sql, request_id, caller).await
    }

    async fn execute_update(
        &self,
        sql: &str,
        request_id: Option<String>,
        caller: crate::auth::Caller,
    ) -> Result<i64, Status> {
        let journal = &self.app.fixed()?.journal;
        if self.namespace_preview {
            return self.preview_update(sql, request_id, caller).await;
        }
        let owner = caller.principal.as_deref().map(str::to_owned);
        let key = crate::control::writes::target(sql)?;
        if let Some(id) = request_id.as_deref() {
            if let Some(rows) = journal
                .request_result(id, sql, key.as_ref(), owner.as_deref())
                .await?
            {
                return Ok(rows);
            }
        }
        // No session/catalog snapshot until the destination lane is held.
        let ddl = crate::catalog::management::is_catalog_ddl(sql);
        let (shared, exclusive) = if key.is_some() && !ddl {
            (Some(self.namespace_gate.clone().read_owned().await), None)
        } else {
            (None, Some(self.namespace_gate.clone().write_owned().await))
        };
        let guard = match key.as_ref() {
            Some(key) => {
                let guard = self.writes.acquire(key.clone()).await?;
                journal.admit(key).await?;
                Some(guard)
            }
            None => {
                journal.admit_namespace_change().await?;
                None
            }
        };
        let service = self.clone();
        let sql = sql.to_owned();
        // Once submitted, disconnecting the caller must not release its lane
        // while Ballista is still working. Dropping a JoinHandle detaches it.
        tokio::spawn(async move {
            let (_guard, _shared, _exclusive) = (guard, shared, exclusive);
            if let Some(id) = request_id.as_deref() {
                if let Some(rows) = service
                    .app
                    .fixed()?
                    .journal
                    .request_result(id, &sql, key.as_ref(), owner.as_deref())
                    .await?
                {
                    return Ok(rows);
                }
            }
            service.execute_update_inner(&sql, request_id, owner).await
        })
        .await
        .map_err(write_status)?
    }

    async fn execute_update_inner(
        &self,
        sql: &str,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        let fixed = self.app.fixed()?;
        if crate::catalog::management::is_catalog_ddl(sql) {
            fixed.journal.admit_namespace_change().await?;
            let (change, reader) =
                crate::catalog::management::catalog_change(&fixed.catalog, sql).await?;
            let intent = lance::prepare_catalog_write(fixed.catalog.root())
                .await
                .map_err(internal)?;
            return self
                .publish_catalog_update(sql, change, reader, intent, request_id, owner)
                .await;
        }
        let ctx = self.app.session().await.map_err(internal)?;
        let plan = if crate::catalog::indexes::is_index_statement(sql) {
            crate::catalog::indexes::plan(&ctx, sql).await?
        } else {
            crate::catalog::views::register_referenced(&ctx, fixed.catalog.root(), sql)
                .await
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            crate::catalog::management::mutation_plan(&ctx, sql).await?
        };
        self.execute_mutation_plan(ctx, plan, sql, request_id, owner)
            .await
    }

    pub(super) async fn execute_mutation_plan(
        &self,
        ctx: datafusion::prelude::SessionContext,
        plan: datafusion::logical_expr::LogicalPlan,
        sql: &str,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        let journal = &self.app.fixed()?.journal;
        let (plan, intent) = lance::prepare_write(plan).await.map_err(internal)?;
        let intent = intent.ok_or_else(|| Status::internal("Cannot track write target"))?;
        let key = crate::control::writes::target(sql)?
            .ok_or_else(|| Status::internal("Missing destination"))?;
        if self.namespace_preview {
            journal.admit(&key).await?;
        }
        self.execute_journaled_mutation(
            journal,
            JournaledMutation {
                ctx,
                plan,
                intent,
                key,
            },
            sql,
            request_id,
            owner,
        )
        .await
    }

    pub(super) async fn execute_journaled_mutation(
        &self,
        journal: &crate::control::Control,
        mutation: JournaledMutation,
        sql: &str,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        let JournaledMutation {
            ctx,
            plan,
            intent,
            key,
        } = mutation;
        let operation = journal
            .begin_request(key, sql, intent, request_id, owner)
            .await?;
        let scoped = self.app.is_scoped();
        // The durable pending record exists before any remote execution.
        let result = tokio::time::timeout(self.app.execution_timeout, async {
            let batches = ctx
                .execute_logical_plan(plan)
                .await
                .map_err(write_status)?
                .collect()
                .await
                .map_err(write_status)?;
            mutation_rows(batches)
        })
        .await
        .unwrap_or_else(|_| {
            let action = if scoped {
                "outcome remains unknown; never retry with a different request ID"
            } else {
                "reconcile or fence the recorded write, never blindly resubmit"
            };
            Err(Status::deadline_exceeded(format!(
                "Scheduler/execution deadline exceeded; {action}"
            )))
        });
        let scoped_evidence = if scoped {
            match operation.intent.kind {
                lance::WriteKind::ScopedDelete => {
                    Some("Warehouse DELETE publication could not be confirmed")
                }
                lance::WriteKind::ScopedFtsIndex => {
                    Some("Warehouse FTS index publication could not be confirmed")
                }
                lance::WriteKind::ScopedFtsOptimize => {
                    Some("Warehouse FTS optimization could not be confirmed")
                }
                lance::WriteKind::ScopedFtsDrop => {
                    Some("Warehouse FTS index drop could not be confirmed")
                }
                lance::WriteKind::ScopedMaintenance => {
                    Some("Warehouse table maintenance could not be confirmed")
                }
                _ => None,
            }
        } else {
            None
        };
        if let Some(unconfirmed) = scoped_evidence {
            // The exact commit is the authority even if the worker reply is lost
            // or incomplete. A worker result alone does not lift the barrier.
            let verified =
                tokio::time::timeout(self.app.execution_timeout, journal.recover(&operation.id))
                    .await;
            return match verified {
                Ok(Ok(record)) if record.state == "committed" => {
                    Ok(record.rows.expect("committed result"))
                }
                _ => Err(operation_error(&operation.id, unconfirmed)),
            };
        }
        match result {
            Ok(rows) => {
                journal
                    .committed(&operation.id, rows)
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                Ok(rows)
            }
            Err(error) => {
                // A matching durable transaction can resolve a lost reply.
                // A conflict/absence cannot prove all old attempts stopped.
                journal
                    .reconcile(Some(&operation.key))
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                let resolved = journal
                    .operation(&operation.id)
                    .await
                    .map_err(|e| operation_error(&operation.id, e))?;
                if resolved.state == "committed" {
                    return Ok(resolved.rows.expect("committed result"));
                }
                // Scoped reconciliation only reads commit evidence. Without it,
                // keep the barrier instead of taking the stock fencing path.
                if scoped {
                    return Err(operation_error(&operation.id, error));
                }
                // Scheduler job graphs are volatile. Recover the WRITE outcome
                // through its immutable Lance slot, not by resubmitting the job.
                if let Ok(resolved) = journal.recover(&operation.id).await {
                    if resolved.state == "committed" {
                        return Ok(resolved.rows.expect("committed"));
                    }
                    if resolved.state == "fenced" {
                        let mut status = Status::aborted(format!("Operation {} was fenced without publication after execution failure; the old task cannot commit", operation.id));
                        status
                            .metadata_mut()
                            .insert("erica-operation-id", operation.id.parse().expect("UUID"));
                        return Err(status);
                    }
                }
                Err(operation_error(&operation.id, error))
            }
        }
    }

    pub(super) async fn publish_catalog_update(
        &self,
        sql: &str,
        change: lance::CatalogChange,
        reader: Option<Box<dyn datafusion::arrow::record_batch::RecordBatchReader + Send>>,
        intent: lance::WriteIntent,
        request_id: Option<String>,
        owner: Option<String>,
    ) -> Result<i64, Status> {
        let journal = &self.app.fixed()?.journal;
        if let lance::CatalogChange::CreateNamespace { path, .. }
        | lance::CatalogChange::CreateOwnedNamespace { path, .. } = &change
        {
            if path
                .first()
                .is_some_and(|name| self.app.extensions.reserves_catalog(name))
            {
                return Err(Status::already_exists(
                    "Namespace name is reserved by an extension catalog",
                ));
            }
        }
        lance::validate_catalog_change(&intent, &change)
            .await
            .map_err(internal)?;
        let key = if self.namespace_preview {
            ["erica".into(), "system".into(), "namespace_ddl".into()]
        } else {
            crate::control::writes::target(sql)?
                .unwrap_or_else(|| ["erica".into(), "system".into(), "namespace_ddl".into()])
        };
        let op = journal
            .begin_request(key, sql, intent.clone(), request_id, owner)
            .await?;
        let rows =
            lance::publish_catalog_change(&intent, &change, reader, lance::WriteOptions::default())
                .await
                .map_err(|e| operation_error(&op.id, e))?;
        let rows = i64::try_from(rows).map_err(|e| operation_error(&op.id, e))?;
        journal
            .committed(&op.id, rows)
            .await
            .map_err(|e| operation_error(&op.id, e))?;
        Ok(rows)
    }
}
