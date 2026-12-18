//! Flight SQL catalog/metadata reads. Storage details have no standard Flight
//! SQL metadata fields, so these only expose SQL-standard catalogs, schemas,
//! tables, table types and server SQL info.
use arrow_flight::sql::{metadata::SqlInfoDataBuilder, *};
use tonic::Status;

use super::{handles::ResultPlan, relation_access::ReadScope, status::internal, SqlService};
use crate::auth::Caller;

impl SqlService {
    async fn metadata_scope(&self, caller: &Caller) -> Result<Option<ReadScope>, Status> {
        if self.namespace_preview || self.app.is_scoped() {
            Ok(Some(self.read_scope(caller).await?))
        } else {
            Ok(None)
        }
    }

    async fn metadata_paths(
        &self,
        scope: Option<&ReadScope>,
        caller: &Caller,
    ) -> Result<Vec<lance::ObjectPath>, Status> {
        if let Some(scope) = scope {
            Ok(scope.namespaces.iter().cloned().collect())
        } else {
            self.catalog(caller)?
                .namespace_paths()
                .await
                .map_err(internal)
        }
    }

    pub(super) async fn catalogs(
        &self,
        query: CommandGetCatalogs,
        caller: &Caller,
    ) -> Result<ResultPlan, Status> {
        let _catalog = self.namespace_gate.read().await;
        let scope = self.metadata_scope(caller).await?;
        let mut builder = query.into_builder();
        let paths = self.metadata_paths(scope.as_ref(), caller).await?;
        for catalog in paths
            .iter()
            .map(|path| lance::sql_namespace(path).0)
            .collect::<std::collections::BTreeSet<_>>()
        {
            builder.append(catalog);
        }
        let sources = self.extension_sources(caller, false).await?;
        for catalog in sources.catalogs.keys() {
            builder.append(catalog);
        }
        Ok(
            ResultPlan::Metadata(builder.build().map_err(internal)?).protect(self.read_admission(
                scope,
                false,
                sources.revisions,
            )),
        )
    }

    pub(super) async fn schemas(
        &self,
        query: CommandGetDbSchemas,
        caller: &Caller,
    ) -> Result<ResultPlan, Status> {
        let _catalog = self.namespace_gate.read().await;
        let scope = self.metadata_scope(caller).await?;
        let mut builder = query.into_builder();
        for path in self.metadata_paths(scope.as_ref(), caller).await? {
            let (catalog, schema) = lance::sql_namespace(&path);
            builder.append(catalog, schema);
        }
        let sources = self.extension_sources(caller, false).await?;
        for (catalog, provider) in &sources.catalogs {
            for schema in provider.schema_names() {
                builder.append(catalog, schema);
            }
        }
        Ok(
            ResultPlan::Metadata(builder.build().map_err(internal)?).protect(self.read_admission(
                scope,
                false,
                sources.revisions,
            )),
        )
    }

    pub(super) async fn tables(
        &self,
        query: CommandGetTables,
        caller: &Caller,
    ) -> Result<ResultPlan, Status> {
        use datafusion::logical_expr::TableType;
        let _catalog = self.namespace_gate.read().await;
        let (ctx, scope) = if self.app.is_scoped() {
            let (ctx, snapshot, scope) = self.warehouse_session(caller, false).await?;
            self.register_warehouse_views(&ctx, &snapshot, &scope, None)
                .await?;
            (ctx, Some(scope))
        } else {
            let scope = self.metadata_scope(caller).await?;
            let ctx = if let Some(scope) = &scope {
                self.scoped_session(scope, false, true).await?
            } else {
                crate::catalog::views::metadata_context(self.catalog(caller)?)
                    .await
                    .map_err(internal)?
            };
            (ctx, scope)
        };
        let revisions = self
            .extension_sources(caller, false)
            .await?
            .register(&ctx, &query_runtime::ExecutionExtensions::default())
            .map_err(internal)?;
        let mut builder = query.into_builder();
        for database in ctx.catalog_names() {
            let catalog = ctx
                .catalog(&database)
                .ok_or_else(|| Status::internal("Missing SQL catalog"))?;
            for schema in catalog.schema_names() {
                let display_schema = if self.app.extensions.reserves_catalog(&database) {
                    schema.clone()
                } else {
                    lance::display_schema(&schema)
                };
                let provider = catalog
                    .schema(&schema)
                    .ok_or_else(|| Status::internal("Missing SQL schema"))?;
                for name in provider.table_names() {
                    let table =
                        provider
                            .table(&name)
                            .await
                            .map_err(internal)?
                            .ok_or_else(|| {
                                Status::internal("Relation changed during metadata discovery")
                            })?;
                    let kind = if table.table_type() == TableType::View {
                        "VIEW"
                    } else {
                        "TABLE"
                    };
                    builder
                        .append(&database, &display_schema, name, kind, &table.schema())
                        .map_err(internal)?;
                }
            }
        }
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?)
            .protect(self.read_admission(scope, false, revisions)))
    }

    pub(super) async fn table_types(
        &self,
        query: CommandGetTableTypes,
    ) -> Result<ResultPlan, Status> {
        let mut builder = query.into_builder();
        builder.append("TABLE");
        builder.append("VIEW");
        Ok(ResultPlan::Metadata(builder.build().map_err(internal)?))
    }

    pub(super) async fn sql_info(
        &self,
        query: CommandGetSqlInfo,
        caller: &crate::auth::Caller,
    ) -> Result<ResultPlan, Status> {
        let mut builder = SqlInfoDataBuilder::new();
        builder.append(SqlInfo::FlightSqlServerName, "rusty-lake");
        builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
        builder.append(SqlInfo::FlightSqlServerArrowVersion, "1.3");
        let scoped = self.app.is_scoped();
        let has_journal = self.forwards(caller)
            || caller
                .warehouse
                .as_ref()
                .is_some_and(|reader| reader.write_state.is_some());
        let can_insert = has_journal && (self.scoped_insert_values || self.scoped_insert_select);
        let can_delete = has_journal && self.scoped_delete;
        let can_maintain_tables = has_journal && !self.scoped_maintenance.is_empty();
        let can_manage_fts = has_journal
            && (self.scoped_create_fts_index
                || self.scoped_optimize_fts_index
                || self.scoped_drop_fts_index);
        let can_create_table = has_journal && self.scoped_create_table;
        let can_drop_table = has_journal && self.scoped_drop_table;
        let can_transfer_owner =
            has_journal && self.table_owner_resolver.is_some() && !self.owner_kinds.is_empty();
        let can_manage_namespaces =
            has_journal && (self.scoped_create_namespace || self.scoped_drop_namespace);
        let can_manage_views = has_journal && (self.scoped_create_view || self.scoped_drop_view);
        let can_ingest = has_journal && self.app.max_upload_bytes > 0;
        let can_manage_access = caller.warehouse.is_some() && self.warehouse_access_admin.is_some();
        let can_recover = self.write_recovery_state(caller).is_some();
        builder.append(
            SqlInfo::FlightSqlServerReadOnly,
            scoped
                && !(can_insert
                    || can_delete
                    || can_manage_fts
                    || can_maintain_tables
                    || can_create_table
                    || can_drop_table
                    || can_transfer_owner
                    || can_manage_namespaces
                    || can_manage_views
                    || can_ingest
                    || can_manage_access
                    || can_recover),
        );
        builder.append(SqlInfo::FlightSqlServerBulkIngestion, !scoped || can_ingest);
        builder.append(SqlInfo::FlightSqlServerIngestTransactionsSupported, false);
        builder.append(SqlInfo::SqlDdlTable, !scoped || can_create_table);
        builder.append(SqlInfo::SqlDdlSchema, !scoped && !self.namespace_preview);
        builder.append(SqlInfo::SqlDdlCatalog, !scoped && !self.namespace_preview);
        builder.append(SqlInfo::FlightSqlServerSql, true);
        builder.append(SqlInfo::FlightSqlServerSubstrait, false);
        builder.append(SqlInfo::FlightSqlServerTransaction, 0i32);
        let data = builder.build().map_err(internal)?;
        Ok(ResultPlan::Metadata(
            query.into_builder(&data).build().map_err(internal)?,
        ))
    }
}
