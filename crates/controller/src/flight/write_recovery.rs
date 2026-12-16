//! Exact commit recovery for a single operation in the caller's bound journal.
use std::sync::Arc;

use datafusion::sql::sqlparser::{
    dialect::GenericDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};
use tonic::Status;
use uuid::Uuid;

use super::SqlService;
use crate::{auth::Caller, warehouse::journals::WarehouseWrite};

pub(super) fn parse(sql: &str) -> Result<Option<Uuid>, Status> {
    fn word(token: &Token, expected: &str) -> bool {
        matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(expected))
    }
    let dialect = GenericDialect {};
    let mut tokens = Vec::new();
    let result = Tokenizer::new(&dialect, sql).tokenize_with_location_into_buf(&mut tokens);
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    let [first, second] = parser.peek_tokens_ref::<2>();
    if !word(&first.token, "RECOVER") || !word(&second.token, "WRITE") {
        return Ok(None);
    }
    let invalid = || Status::invalid_argument("Expected RECOVER WRITE OPERATION '<uuid>'");
    result.map_err(|_| invalid())?;
    parser.next_token();
    parser.next_token();
    if !word(&parser.next_token().token, "OPERATION") {
        return Err(invalid());
    }
    let Token::SingleQuotedString(id) = parser.next_token().token else {
        return Err(invalid());
    };
    let id = Uuid::parse_str(&id).map_err(|_| invalid())?;
    let _ = parser.consume_token(&Token::SemiColon);
    if parser.peek_token().token != Token::EOF {
        return Err(invalid());
    }
    Ok(Some(id))
}

fn denied() -> Status {
    Status::permission_denied("Write operation recovery is not authorized")
}

impl SqlService {
    pub(super) fn write_recovery_state<'a>(
        &self,
        caller: &'a Caller,
    ) -> Option<&'a Arc<WarehouseWrite>> {
        if !self.scoped_recover_write_operations || caller.session.is_none() {
            return None;
        }
        let warehouse = caller.warehouse.as_ref()?;
        if !warehouse.access.recover_write_operations {
            return None;
        }
        warehouse.write_state.as_ref()
    }

    pub(super) async fn recover_write_operation(
        &self,
        caller: &Caller,
        operation: Uuid,
        request_id: Option<&str>,
    ) -> Result<i64, Status> {
        let write = self.write_recovery_state(caller).ok_or_else(denied)?;
        if request_id.is_some() {
            return Err(Status::invalid_argument(
                "Write recovery does not accept data write request IDs",
            ));
        }
        let auth = self.auth.as_ref().ok_or_else(denied)?;
        let session = caller.session.ok_or_else(denied)?;
        let authorize = || async {
            let current = auth.recheck_session(session).await?;
            if !Arc::ptr_eq(
                write,
                self.write_recovery_state(&current).ok_or_else(denied)?,
            ) {
                return Err(denied());
            }
            Ok(())
        };
        let (gate, proof) = tokio::time::timeout(self.app.execution_timeout, async {
            // Do not race local data writes or catalog publication in this
            // warehouse. This does not acquire any other warehouse's gate.
            let gate = write.namespace_gate.clone().write_owned().await;
            authorize().await?;
            let proof = write
                .journal
                .verify_scoped_commit(&operation.to_string())
                .await;
            // Storage I/O may take time. Reauthorize before recording or
            // returning any evidence result, including an unresolved outcome.
            authorize().await?;
            Ok::<_, Status>((gate, proof?))
        })
        .await
        .map_err(|_| Status::deadline_exceeded("Write operation recovery timed out"))??;
        if let Some(proof) = proof {
            // Hold the journal and gate through durable completion even if the
            // client disconnects after final admission.
            tokio::spawn(async move {
                let _gate = gate;
                proof.record().await
            })
            .await
            .map_err(|_| Status::unavailable("Write operation recovery unavailable"))??;
        }
        // No data rows were affected. The proof's original row count is
        // retained for native replay, not returned to this operator.
        Ok(0)
    }
}
