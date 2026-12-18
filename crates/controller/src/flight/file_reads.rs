//! Admit exact object reads before any schema inference, then install only the
//! already-admitted providers in this query's session.
use std::{collections::HashMap, ops::ControlFlow, sync::Arc};

use datafusion::{
    catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{plan_err, Result as DfResult, ScalarValue},
    logical_expr::Expr,
    prelude::SessionContext,
    sql::{
        parser::Statement,
        sqlparser::ast::{
            Expr as AstExpr, FunctionArg, FunctionArgExpr, ObjectNamePart, Statement as Ast,
            TableFactor, Value, VisitMut, VisitorMut,
        },
    },
};
use query_runtime::{FileFormat, FileScan, FileScanAdmission, StorageObject};
use tonic::Status;
use uuid::Uuid;

use super::SqlService;
use crate::{
    auth::Caller,
    authorization::{storage, warehouse_sql::WarehouseAccessUpdate},
    StorageReadGrant,
};

pub(crate) const PARQUET: &str = "read_parquet";
pub(crate) const CSV: &str = "read_csv";

#[derive(Clone)]
pub(super) struct FileAdmission(Vec<FileScan>);

impl FileAdmission {
    pub(super) async fn begin(
        &self,
        resolver: &dyn FileScanAdmission,
    ) -> Result<Box<dyn Send>, Status> {
        resolver
            .admit(&self.0)
            .await
            .map_err(|_| Status::unavailable("Cannot admit exact-file execution"))
    }
}

impl SqlService {
    pub(super) async fn update_storage_read(
        &self,
        caller: Caller,
        grant: StorageReadGrant,
        request_id: Option<&str>,
    ) -> Result<i64, Status> {
        if request_id.is_some() {
            return Err(Status::invalid_argument(
                "Storage grants do not accept data write request IDs",
            ));
        }
        if managed_bucket(self.catalog(&caller)?.root(), grant.prefix.bucket()) {
            return Err(Status::permission_denied(
                "Storage grants do not cover the managed warehouse bucket",
            ));
        }
        if self.app.is_scoped() {
            if self.warehouse_access_admin.is_none() {
                return Err(Status::unimplemented(
                    "Storage grant administration is not enabled",
                ));
            }
            return self
                .update_warehouse_access(
                    caller,
                    WarehouseAccessUpdate::StorageReadGrant(grant),
                    request_id,
                )
                .await;
        }
        tokio::time::timeout(self.app.execution_timeout, async {
            let _gate = self.namespace_gate.write().await;
            storage::change(self.namespace_pg()?, self.stamp(&caller)?, grant).await
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Storage grant administration timed out"))?
    }

    pub(super) fn file_scan_admission(&self) -> Option<&dyn FileScanAdmission> {
        self.app.extensions.file_reads()?.execution_admission()
    }

    pub(super) async fn register_file_reads(
        &self,
        ctx: &SessionContext,
        caller: &Caller,
        statement: &mut Statement,
    ) -> Result<Option<FileAdmission>, Status> {
        let Some(resolver) = self.app.extensions.file_reads() else {
            return Ok(None);
        };
        let requested = collect(statement)?;
        if requested.is_empty() {
            return Ok(None);
        }
        let objects = requested
            .iter()
            .map(|(_, object)| object.clone())
            .collect::<Vec<_>>();
        let scope = self.authorize_file_reads(caller, &objects).await?;

        tokio::time::timeout(self.app.execution_timeout, async {
            let mut scans = Vec::with_capacity(requested.len());
            let mut csv = AdmittedFiles::default();
            let mut parquet = AdmittedFiles::default();
            for (format, object) in requested {
                let providers = match format {
                    FileFormat::Csv => &mut csv,
                    FileFormat::Parquet => &mut parquet,
                };
                let scan = new_scan(self.file_scan_admission(), scope, object.clone())?;
                let provider = scan
                    .table(ctx, format, resolver.clone())
                    .await
                    .map_err(|_| Status::unavailable("Cannot open admitted file for reading"))?;
                scans.push(scan);
                providers.0.insert(object, provider);
            }
            if !csv.0.is_empty() {
                ctx.register_udtf(CSV, Arc::new(csv));
            }
            if !parquet.0.is_empty() {
                ctx.register_udtf(PARQUET, Arc::new(parquet));
            }
            Ok(Some(FileAdmission(scans)))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("File schema discovery timed out"))?
    }

    async fn authorize_file_reads(
        &self,
        caller: &Caller,
        objects: &[StorageObject],
    ) -> Result<Uuid, Status> {
        let catalog = self.catalog(caller)?;
        if objects
            .iter()
            .any(|object| managed_bucket(catalog.root(), object.bucket()))
        {
            return Err(denied());
        }
        if self.app.is_scoped() {
            let access = &Self::warehouse_reader(caller)?.access;
            let scope = access
                .file_scope
                .filter(|scope| !scope.is_nil())
                .ok_or_else(denied)?;
            if objects.iter().all(|object| {
                access
                    .storage_reads
                    .iter()
                    .any(|grant| grant.contains(object))
            }) {
                Ok(scope)
            } else {
                Err(denied())
            }
        } else if storage::allows(self.namespace_pg()?, self.stamp(caller)?, objects).await? {
            Ok(Uuid::nil())
        } else {
            Err(denied())
        }
    }

    pub(super) async fn recheck_file_reads(
        &self,
        caller: &Caller,
        admitted: &FileAdmission,
    ) -> Result<(), Status> {
        let fresh;
        let caller = if self.app.is_scoped() {
            fresh = self
                .auth
                .as_ref()
                .ok_or_else(denied)?
                .recheck_session(caller.session.ok_or_else(denied)?)
                .await?;
            &fresh
        } else {
            caller
        };
        let objects: Vec<_> = admitted
            .0
            .iter()
            .map(|scan| scan.object().clone())
            .collect();
        let scope = self.authorize_file_reads(caller, &objects).await?;
        if admitted.0.iter().any(|scan| scan.scope() != scope) {
            return Err(denied());
        }
        Ok(())
    }
}

/// The distributed admission, when present, chooses the ID so it can route the
/// scan's storage requests.
fn new_scan(
    admission: Option<&dyn FileScanAdmission>,
    scope: Uuid,
    object: StorageObject,
) -> Result<FileScan, Status> {
    let id = admission.map_or_else(Uuid::new_v4, |admission| admission.scan_id());
    FileScan::with_id(scope, id, object).map_err(|_| Status::internal("Invalid exact-file scan ID"))
}

pub(super) fn managed_bucket(root: &str, bucket: &str) -> bool {
    // Use the host of the configured catalog root (including any S3-compatible
    // scheme supported by Lance). Deny the whole bucket, not just its prefix.
    url::Url::parse(root).ok().is_some_and(|url| {
        url.host_str()
            .is_some_and(|host| bucket.eq_ignore_ascii_case(host))
    })
}

fn denied() -> Status {
    Status::permission_denied("Storage read is not granted")
}

fn invalid() -> Status {
    Status::invalid_argument(
        "File readers require one literal canonical s3://bucket/key in a SELECT",
    )
}

#[derive(Default)]
struct AdmittedFiles(HashMap<StorageObject, Arc<dyn TableProvider>>);

impl std::fmt::Debug for AdmittedFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdmittedFiles")
    }
}

impl TableFunctionImpl for AdmittedFiles {
    fn call_with_args(&self, args: TableFunctionArgs<'_, '_>) -> DfResult<Arc<dyn TableProvider>> {
        let [Expr::Literal(
            ScalarValue::Utf8(Some(uri))
            | ScalarValue::Utf8View(Some(uri))
            | ScalarValue::LargeUtf8(Some(uri)),
            _,
        )] = args.exprs()
        else {
            return plan_err!("File readers require one literal path");
        };
        let provider = uri
            .parse::<StorageObject>()
            .ok()
            .and_then(|object| self.0.get(&object));
        match provider {
            Some(provider) => Ok(provider.clone()),
            None => plan_err!("File was not admitted for this query"),
        }
    }
}

fn collect(statement: &mut Statement) -> Result<Vec<(FileFormat, StorageObject)>, Status> {
    let query = match statement {
        Statement::Explain(explain) => return collect(&mut explain.statement),
        Statement::Statement(ast) => match ast.as_mut() {
            Ast::Query(query) => query,
            _ => return Ok(Vec::new()),
        },
        _ => return Ok(Vec::new()),
    };
    let mut scan = FindFiles(Vec::new());
    if let ControlFlow::Break(err) = query.visit(&mut scan) {
        return Err(err);
    }
    Ok(scan.0)
}

struct FindFiles(Vec<(FileFormat, StorageObject)>);

impl VisitorMut for FindFiles {
    type Break = Status;

    fn pre_visit_statement(&mut self, ast: &mut Ast) -> ControlFlow<Status> {
        if matches!(ast, Ast::Query(_)) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(invalid())
        }
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Status> {
        let (name, args, unsupported_options) = match factor {
            TableFactor::Table {
                name,
                args: Some(args),
                ..
            } => (name, &args.args, args.settings.is_some()),
            TableFactor::Function {
                name,
                args,
                with_ordinality,
                ..
            } => (name, &*args, *with_ordinality),
            _ => return ControlFlow::Continue(()),
        };
        let Some(ident) = name.0.first().and_then(ObjectNamePart::as_ident) else {
            return ControlFlow::Continue(());
        };
        let is_name = |value: &str| {
            ident.value == value
                || (ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case(value))
        };
        let (function, format) = if is_name(PARQUET) {
            (PARQUET, FileFormat::Parquet)
        } else if is_name(CSV) {
            (CSV, FileFormat::Csv)
        } else {
            return ControlFlow::Continue(());
        };
        if name.0.len() != 1 || unsupported_options {
            return ControlFlow::Break(invalid());
        }
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(AstExpr::Value(value)))] = args.as_slice()
        else {
            return ControlFlow::Break(invalid());
        };
        let Value::SingleQuotedString(uri) = &value.value else {
            return ControlFlow::Break(invalid());
        };
        let Ok(object) = uri.parse() else {
            return ControlFlow::Break(invalid());
        };
        let item = (format, object);
        if !self.0.contains(&item) {
            self.0.push(item);
        }
        // DataFusion looks up plain table-function names verbatim in some AST
        // forms. Normalize only our reserved, matched names.
        name.0[0] =
            ObjectNamePart::Identifier(datafusion::sql::sqlparser::ast::Ident::new(function));
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::parser::DFParser;

    fn requested(sql: &str) -> Result<Vec<(FileFormat, StorageObject)>, Status> {
        collect(&mut DFParser::parse_sql(sql).unwrap().pop_front().unwrap())
    }

    #[test]
    fn preflights_both_formats_in_nested_queries() {
        let found = requested("EXPLAIN WITH x AS (SELECT * FROM READ_CSV('s3://sales-raw/2026/ids.csv')) SELECT * FROM x JOIN read_parquet('s3://sales-raw/orders.parquet') AS p ON x.id = p.id").unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].0, FileFormat::Csv);
        assert_eq!(found[1].0, FileFormat::Parquet);
        assert!(
            requested("SELECT 'read_csv(' /* FROM read_parquet('file:///tmp/a') */")
                .unwrap()
                .is_empty()
        );
        assert!(
            requested("CREATE VIEW x AS SELECT * FROM read_csv('s3://sales-raw/ids.csv')")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn rejects_non_literal_and_noncanonical_paths_without_inferencing_a_schema() {
        for sql in [
            "SELECT * FROM read_csv('s3://sales-raw/' || 'ids.csv')",
            "SELECT * FROM read_csv($1)",
            "SELECT * FROM read_csv('file:///tmp/ids.csv')",
            "SELECT * FROM read_csv('s3://sales-raw/../ids.csv')",
            "SELECT * FROM read_parquet('s3://sales-raw/*.parquet')",
            "SELECT * FROM read_parquet('s3://sales-raw/orders.parquet', 's3://sales-raw/other.parquet')",
        ] {
            assert!(requested(sql).is_err(), "{sql}");
        }
    }

    struct Ids(Uuid);

    #[tonic::async_trait]
    impl FileScanAdmission for Ids {
        async fn admit(&self, _: &[FileScan]) -> anyhow::Result<Box<dyn Send>> {
            Ok(Box::new(()))
        }
        fn scan_id(&self) -> Uuid {
            self.0
        }
    }

    #[test]
    fn the_admission_chooses_new_scan_ids() {
        let object: StorageObject = "s3://sales-raw/ids.csv".parse().unwrap();
        let scope = Uuid::new_v4();
        let chosen = Uuid::new_v4();
        let scan = new_scan(Some(&Ids(chosen)), scope, object.clone()).unwrap();
        assert_eq!((scan.scope(), scan.id()), (scope, chosen));
        assert!(new_scan(Some(&Ids(Uuid::nil())), scope, object.clone()).is_err());
        let first = new_scan(None, scope, object.clone()).unwrap();
        assert_ne!(first.id(), new_scan(None, scope, object).unwrap().id());
    }
}
