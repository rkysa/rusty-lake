//! SQL binding for index and table maintenance. Planning binds the target and
//! validates the operation; Ballista executors handle publication.
use datafusion::{
    logical_expr::LogicalPlan,
    prelude::SessionContext,
    sql::{
        parser::{DFParser, Statement},
        sqlparser::{
            ast::{
                BinaryOperator, CreateIndex, Expr, Function, FunctionArg, FunctionArgExpr,
                FunctionArguments, Ident, IndexColumn, SelectItem, SetExpr, Statement as Ast,
                Value,
            },
            dialect::GenericDialect,
            parser::Parser,
        },
    },
};
use std::sync::Arc;
use tonic::Status;

const DEFAULT_TARGET_ROWS: u64 = 1_000_000;
const TARGET_ROWS: std::ops::RangeInclusive<u64> = 1..=100_000_000;

fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}
fn ident(value: &Ident) -> String {
    if value.quote_style.is_some() {
        value.value.clone()
    } else {
        value.value.to_lowercase()
    }
}
pub fn is_index_statement(sql: &str) -> bool {
    DFParser::parse_sql(sql).ok().is_some_and(|statements| statements.iter().any(|s| matches!(s, Statement::Statement(ast) if matches!(ast.as_ref(), Ast::CreateIndex(_) | Ast::Call(_)))))
}
#[derive(Clone, Copy)]
enum Action {
    Create,
    Drop,
    Optimize,
    DropVector,
    OptimizeVector,
    Compact,
    Rewrite,
}

pub(crate) struct IndexStatement {
    table_name: String,
    action: Action,
    column: Option<String>,
    name: String,
    vector: Option<(usize, String)>,
    target_rows: Option<u64>,
}
pub(crate) fn target(sql: &str) -> Result<String, Status> {
    Ok(parse(sql)?.table_name)
}
/// Explicit allow-list of recoverable, owner-only table operations.
pub(crate) fn protected(sql: &str) -> Result<Option<IndexStatement>, Status> {
    if !is_index_statement(sql) {
        return Ok(None);
    }
    let statement = parse(sql)?;
    match statement.action {
        Action::Create
        | Action::Drop
        | Action::Optimize
        | Action::DropVector
        | Action::OptimizeVector
        | Action::Compact
        | Action::Rewrite => Ok(Some(statement)),
    }
}

pub(crate) struct ScopedFtsIndex {
    pub path: lance::ObjectPath,
    pub name: String,
    pub action: ScopedFtsIndexAction,
}

pub(crate) enum ScopedFtsIndexAction {
    Create { column: String },
    Optimize,
    Drop,
    Maintenance(lance::TableMaintenance),
}

/// Recognize stock table maintenance forms, but never route ordinary SQL or
/// an inverted-index operation to a maintenance capability.
pub(crate) fn scoped_maintenance_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    if !is_index_statement(sql) {
        return Ok(None);
    }
    let index = parse(sql)?;
    let path = index.path()?;
    let action = match index.action {
        Action::Create => {
            let Some((partitions, metric)) = index.vector else {
                return Ok(None);
            };
            lance::TableMaintenance::CreateVectorIndex {
                column: index
                    .column
                    .ok_or_else(|| invalid("Missing index column"))?,
                name: index.name.clone(),
                partitions,
                metric,
            }
        }
        Action::OptimizeVector => lance::TableMaintenance::OptimizeVectorIndex {
            name: index.name.clone(),
        },
        Action::DropVector => lance::TableMaintenance::DropVectorIndex {
            name: index.name.clone(),
        },
        Action::Compact => lance::TableMaintenance::Compact {
            target_rows: index
                .target_rows
                .ok_or_else(|| invalid("Missing target rows"))?,
        },
        Action::Rewrite => lance::TableMaintenance::Rewrite {
            column: index
                .column
                .ok_or_else(|| invalid("Missing rewrite column"))?,
            target_rows: index
                .target_rows
                .ok_or_else(|| invalid("Missing target rows"))?,
        },
        _ => return Ok(None),
    };
    Ok(Some(ScopedFtsIndex {
        path,
        name: index.name,
        action: ScopedFtsIndexAction::Maintenance(action),
    }))
}

/// Scoped mode accepts only the stock plain INVERTED creation form.
pub(crate) fn scoped_fts_index_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    let Ok(mut parsed) = DFParser::parse_sql(sql) else {
        return Ok(None);
    };
    if !parsed.iter().any(
        |s| matches!(s, Statement::Statement(ast) if matches!(ast.as_ref(), Ast::CreateIndex(_))),
    ) {
        return Ok(None);
    }
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    let index = parse_statement(parsed.pop_front().unwrap())?;
    if index.vector.is_some() {
        return Err(invalid(
            "Scoped mode supports only CREATE INDEX … USING INVERTED",
        ));
    }
    Ok(Some(ScopedFtsIndex {
        path: lance::parse_path(&index.table_name).map_err(invalid)?,
        action: ScopedFtsIndexAction::Create {
            column: index
                .column
                .ok_or_else(|| invalid("Index requires one column name"))?,
        },
        name: index.name,
    }))
}

pub(crate) fn scoped_fts_optimize_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    scoped_fts_call(sql, "optimize_fts_index", ScopedFtsIndexAction::Optimize)
}

pub(crate) fn scoped_fts_drop_statement(sql: &str) -> Result<Option<ScopedFtsIndex>, Status> {
    scoped_fts_call(sql, "drop_fts_index", ScopedFtsIndexAction::Drop)
}

/// Accept only the specified stock call with two string literals, not generic
/// CALL or the vector/compaction variants of index maintenance.
fn scoped_fts_call(
    sql: &str,
    procedure: &str,
    action: ScopedFtsIndexAction,
) -> Result<Option<ScopedFtsIndex>, Status> {
    let Ok(mut parsed) = DFParser::parse_sql(sql) else {
        return Ok(None);
    };
    if !parsed.iter().any(|s| {
        matches!(s, Statement::Statement(ast)
        if matches!(ast.as_ref(), Ast::Call(function) if function.name.to_string() == procedure))
    }) {
        return Ok(None);
    }
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    let index = parse_statement(parsed.pop_front().unwrap())?;
    Ok(Some(ScopedFtsIndex {
        path: index.path()?,
        action,
        name: index.name,
    }))
}

fn parse(sql: &str) -> Result<IndexStatement, Status> {
    let mut parsed = DFParser::parse_sql(sql).map_err(invalid)?;
    if parsed.len() != 1 {
        return Err(invalid("Exactly one statement is required"));
    }
    parse_statement(parsed.pop_front().unwrap())
}

fn parse_statement(statement: Statement) -> Result<IndexStatement, Status> {
    let Statement::Statement(ast) = &statement else {
        return Err(invalid("Unsupported index statement"));
    };
    let (index, canonical) = match ast.as_ref() {
        Ast::CreateIndex(index) => parse_create(index)?,
        Ast::Call(function) => match function.name.to_string().as_str() {
            "rewrite_table" => parse_rewrite(function)?,
            "compact_table" => parse_compact(function)?,
            _ => parse_index_call(function)?,
        },
        _ => return Err(invalid("Unsupported index statement")),
    };
    // Canonical AST comparison rejects expressions, ordering, unique,
    // predicates, IF NOT EXISTS, and all other unsupported modifiers.
    if DFParser::parse_sql(&canonical).map_err(invalid)?.front() != Some(&statement) {
        return Err(invalid("Unsupported index options"));
    }
    Ok(index)
}

/// Like the other statement parsers, also returns the canonical SQL that the
/// original statement must match.
fn parse_create(index: &CreateIndex) -> Result<(IndexStatement, String), Status> {
    let index_name = index
        .name
        .as_ref()
        .ok_or_else(|| invalid("Index name required"))?;
    let method = index
        .using
        .as_ref()
        .map(|v| v.to_string().to_lowercase())
        .unwrap_or_default();
    let mut vector = None;
    let mut suffix = String::new();
    if method == "ivf_flat" {
        vector = Some(parse_ivf_options(&index.with)?);
        suffix = format!(
            " WITH ({})",
            index
                .with
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    if index_name.0.len() != 1
        || index.columns.len() != 1
        || !matches!(method.as_str(), "inverted" | "ivf_flat")
    {
        return Err(invalid(
            "Use CREATE INDEX name ON table USING INVERTED (column)",
        ));
    }
    let name = ident(
        index_name.0[0]
            .as_ident()
            .ok_or_else(|| invalid("Invalid index name"))?,
    );
    let column = parse_column(&index.columns[0])?;
    let canonical = format!(
        "CREATE INDEX {index_name} ON {} USING {} ({column}){suffix}",
        index.table_name,
        index.using.as_ref().unwrap()
    );
    let statement = IndexStatement {
        table_name: index.table_name.to_string(),
        action: Action::Create,
        column: Some(ident(&column)),
        name,
        vector,
        target_rows: None,
    };
    Ok((statement, canonical))
}

fn parse_column(column: &IndexColumn) -> Result<Ident, Status> {
    let parsed =
        Parser::parse_sql(&GenericDialect {}, &format!("SELECT {column}")).map_err(invalid)?;
    let Ast::Query(query) = &parsed[0] else {
        return Err(invalid("Invalid column"));
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(invalid("Invalid column"));
    };
    let [SelectItem::UnnamedExpr(Expr::Identifier(column))] = select.projection.as_slice() else {
        return Err(invalid("Index requires one column name"));
    };
    Ok(column.clone())
}

/// Returns the partition count and the metric, which defaults to `l2`.
fn parse_ivf_options(options: &[Expr]) -> Result<(usize, String), Status> {
    let mut partitions = None;
    let mut metric = None;
    for option in options {
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = option
        else {
            return Err(invalid("Use WITH (num_partitions = N, metric = 'l2')"));
        };
        match (left.as_ref(), right.as_ref()) {
            (Expr::Identifier(key), Expr::Value(value))
                if ident(key) == "num_partitions" && partitions.is_none() =>
            {
                partitions = Some(parse_partitions(&value.value)?);
            }
            (Expr::Identifier(key), Expr::Value(value))
                if ident(key) == "metric" && metric.is_none() =>
            {
                metric = Some(parse_metric(&value.value)?);
            }
            _ => return Err(invalid("Unsupported or duplicate IVF_FLAT option")),
        }
    }
    Ok((
        partitions.ok_or_else(|| invalid("IVF_FLAT requires num_partitions"))?,
        metric.unwrap_or_else(|| "l2".into()),
    ))
}

fn parse_partitions(value: &Value) -> Result<usize, Status> {
    let Value::Number(n, _) = value else {
        return Err(invalid("num_partitions must be an integer"));
    };
    let n = n.parse::<usize>().map_err(invalid)?;
    if !(1..=65_536).contains(&n) {
        return Err(invalid("num_partitions must be from 1 to 65536"));
    }
    Ok(n)
}

fn parse_metric(value: &Value) -> Result<String, Status> {
    let Value::SingleQuotedString(s) = value else {
        return Err(invalid("metric must be a string"));
    };
    if !matches!(s.as_str(), "l2" | "cosine" | "dot") {
        return Err(invalid("metric must be l2, cosine or dot"));
    }
    Ok(s.clone())
}

fn parse_rewrite(function: &Function) -> Result<(IndexStatement, String), Status> {
    let usage = || invalid("Use CALL rewrite_table('table','column'[, target_rows])");
    let FunctionArguments::List(list) = &function.args else {
        return Err(usage());
    };
    let args = list
        .args
        .iter()
        .map(|arg| literal(arg).ok_or_else(|| invalid("Rewrite arguments must be literals")))
        .collect::<Result<Vec<_>, _>>()?;
    let (table, column, rows) = match args.as_slice() {
        [Value::SingleQuotedString(t), Value::SingleQuotedString(c)] => (t, c, None),
        [Value::SingleQuotedString(t), Value::SingleQuotedString(c), Value::Number(n, false)] => {
            (t, c, Some(n.parse::<u64>().map_err(invalid)?))
        }
        _ => return Err(usage()),
    };
    let target_rows = rows.unwrap_or(DEFAULT_TARGET_ROWS);
    if !TARGET_ROWS.contains(&target_rows) {
        return Err(invalid("Invalid rewrite target rows"));
    }
    let canonical = format!(
        "CALL rewrite_table({}, {}{})",
        quoted(table),
        quoted(column),
        rows_argument(rows)
    );
    let statement = IndexStatement {
        table_name: table.clone(),
        action: Action::Rewrite,
        column: Some(column.clone()),
        name: String::new(),
        vector: None,
        target_rows: Some(target_rows),
    };
    Ok((statement, canonical))
}

fn parse_compact(function: &Function) -> Result<(IndexStatement, String), Status> {
    let usage = || invalid("Use CALL compact_table('table'[, target_rows])");
    let FunctionArguments::List(list) = &function.args else {
        return Err(usage());
    };
    let [first, rest @ ..] = list.args.as_slice() else {
        return Err(invalid("Compaction requires a table name"));
    };
    let Some(Value::SingleQuotedString(table)) = literal(first) else {
        return Err(invalid("Compaction table must be a string literal"));
    };
    let rows = match rest {
        [] => None,
        [arg] => match literal(arg).ok_or_else(usage)? {
            Value::Number(n, _) => Some(n.parse::<u64>().map_err(invalid)?),
            _ => return Err(invalid("Compaction target must be an integer literal")),
        },
        _ => return Err(usage()),
    };
    let target_rows = rows.unwrap_or(DEFAULT_TARGET_ROWS);
    if !TARGET_ROWS.contains(&target_rows) {
        return Err(invalid(
            "Compaction target rows must be from 1 to 100000000",
        ));
    }
    let canonical = format!(
        "CALL compact_table({}{})",
        quoted(table),
        rows_argument(rows)
    );
    let statement = IndexStatement {
        table_name: table.clone(),
        action: Action::Compact,
        column: None,
        name: String::new(),
        vector: None,
        target_rows: Some(target_rows),
    };
    Ok((statement, canonical))
}

fn parse_index_call(function: &Function) -> Result<(IndexStatement, String), Status> {
    let action = match function.name.to_string().as_str() {
        "drop_fts_index" => Action::Drop,
        "optimize_fts_index" => Action::Optimize,
        "drop_vector_index" => Action::DropVector,
        "optimize_vector_index" => Action::OptimizeVector,
        _ => return Err(invalid("Unknown index operation")),
    };
    let FunctionArguments::List(list) = &function.args else {
        return Err(invalid("Index operation requires two string literals"));
    };
    let args = list
        .args
        .iter()
        .map(|arg| match literal(arg) {
            Some(Value::SingleQuotedString(s)) => Ok(s),
            _ => Err(invalid("Use string literals")),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let [table, name] = args.as_slice() else {
        return Err(invalid("Use CALL operation('table','index')"));
    };
    let canonical = format!(
        "CALL {}({}, {})",
        function.name,
        quoted(table),
        quoted(name)
    );
    let statement = IndexStatement {
        table_name: table.to_string(),
        action,
        column: None,
        name: name.to_string(),
        vector: None,
        target_rows: None,
    };
    Ok((statement, canonical))
}

fn literal(arg: &FunctionArg) -> Option<&Value> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))) => Some(&value.value),
        _ => None,
    }
}

fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// The optional last argument, written only if the statement had it.
fn rows_argument(rows: Option<u64>) -> String {
    rows.map(|rows| format!(", {rows}")).unwrap_or_default()
}

pub async fn plan(ctx: &SessionContext, sql: &str) -> Result<LogicalPlan, Status> {
    let statement = parse(sql)?;
    let path = statement.path()?;
    let config = ctx.state();
    let defaults = &config.config_options().catalog;
    let reference = if defaults.default_catalog != lance::ROOT_CATALOG && path.len() < 3 {
        datafusion::common::TableReference::parse_str(&statement.table_name)
    } else {
        lance::table_reference(&path)
    };
    let provider = ctx.table_provider(reference).await.map_err(invalid)?;
    let table = provider
        .downcast_ref::<lance::LanceProvider>()
        .and_then(lance::LanceProvider::as_table)
        .or_else(|| provider.downcast_ref::<lance::LanceTable>())
        .ok_or_else(|| invalid("Index target must be a Lance table"))?;
    statement.plan_on(ctx, table).await
}

impl IndexStatement {
    pub(crate) fn path(&self) -> Result<lance::ObjectPath, Status> {
        lance::parse_path(&self.table_name).map_err(invalid)
    }

    pub(crate) async fn plan_on(
        self,
        ctx: &SessionContext,
        table: &lance::LanceTable,
    ) -> Result<LogicalPlan, Status> {
        let Self {
            action,
            column,
            name,
            vector,
            target_rows,
            ..
        } = self;
        let provider = match action {
            Action::Create => {
                if let Some((partitions, metric)) = vector {
                    lance::FtsTable::create_vector(table, column.unwrap(), name, partitions, metric)
                } else {
                    lance::FtsTable::create(table, column.unwrap(), name)
                }
            }
            Action::Rewrite => {
                lance::FtsTable::check_compaction(table)
                    .await
                    .map_err(invalid)?;
                lance::FtsTable::rewrite(table, column.unwrap(), target_rows.unwrap())
            }
            Action::Compact => {
                lance::FtsTable::check_compaction(table)
                    .await
                    .map_err(invalid)?;
                lance::FtsTable::compact(table, target_rows.unwrap())
            }
            Action::Drop => lance::FtsTable::drop_index(table, name),
            Action::DropVector => lance::FtsTable::drop_vector_index(table, name),
            Action::OptimizeVector => lance::FtsTable::optimize_vector_index(table, name),
            Action::Optimize => lance::FtsTable::optimize(table, name),
        }
        .map_err(invalid)?;
        Ok(ctx
            .read_table(Arc::new(provider))
            .map_err(invalid)?
            .into_unoptimized_plan())
    }
}

#[cfg(test)]
#[path = "indexes_tests.rs"]
mod tests;
