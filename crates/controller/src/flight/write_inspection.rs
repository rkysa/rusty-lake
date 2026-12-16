//! Frontend-only inspection. The query never enters the catalog planner,
//! accesses storage credentials, or attempts to reconcile write evidence.
use std::sync::Arc;

use datafusion::{
    arrow::{
        array::{BooleanArray, StringArray},
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    sql::sqlparser::{
        dialect::GenericDialect,
        parser::Parser,
        tokenizer::{Token, Tokenizer},
    },
};
use tonic::Status;

use super::{handles::ResultPlan, status::internal, SqlService};
use crate::{auth::Caller, control::Control};

pub(super) fn parse(sql: &str) -> Result<bool, Status> {
    fn word(token: &Token, expected: &str) -> bool {
        matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(expected))
    }
    let dialect = GenericDialect {};
    let mut tokens = Vec::new();
    let result = Tokenizer::new(&dialect, sql).tokenize_with_location_into_buf(&mut tokens);
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    let [first, second] = parser.peek_tokens_ref::<2>();
    if !word(&first.token, "SHOW") || !word(&second.token, "WRITE") {
        return Ok(false);
    }
    let invalid = || Status::invalid_argument("Expected SHOW WRITE OPERATIONS");
    result.map_err(|_| invalid())?;
    parser.next_token();
    parser.next_token();
    if !word(&parser.next_token().token, "OPERATIONS") {
        return Err(invalid());
    }
    let _ = parser.consume_token(&Token::SemiColon);
    if parser.peek_token().token != Token::EOF {
        return Err(invalid());
    }
    Ok(true)
}

pub(super) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("operation_id", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("write_scope", DataType::Utf8, false),
        Field::new("more_pending", DataType::Boolean, false),
    ]))
}

impl SqlService {
    pub(super) fn require_write_operation_inspection<'a>(
        &self,
        caller: &'a Caller,
    ) -> Result<&'a Control, Status> {
        let denied = || Status::permission_denied("Write operation inspection is not authorized");
        if !self.scoped_inspect_write_operations || caller.session.is_none() {
            return Err(denied());
        }
        let warehouse = caller.warehouse.as_ref().ok_or_else(denied)?;
        if !warehouse.access.inspect_write_operations {
            return Err(denied());
        }
        Ok(&warehouse.write_state.as_ref().ok_or_else(denied)?.journal)
    }

    pub(super) async fn write_operations(&self, caller: &Caller) -> Result<ResultPlan, Status> {
        let pending = self
            .require_write_operation_inspection(caller)?
            .pending_scoped_operations()
            .await?;
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    pending.entries.iter().map(|op| &op.id),
                )),
                Arc::new(StringArray::from_iter_values(
                    pending.entries.iter().map(|_| "pending"),
                )),
                Arc::new(StringArray::from_iter_values(pending.entries.iter().map(
                    |op| {
                        if op.blocks_all_writes {
                            "warehouse"
                        } else {
                            "destination"
                        }
                    },
                ))),
                Arc::new(BooleanArray::from_iter(
                    pending.entries.iter().map(|_| Some(pending.truncated)),
                )),
            ],
        )
        .map_err(internal)?;
        Ok(ResultPlan::Metadata(batch))
    }
}
