//! Arrow Flight CloseSession. Arrow Rust 58 has no typed server hook for this
//! action, so use its documented DoAction fallback and the standard protobuf
//! messages (Flight.proto, not Flight SQL's Any-wrapped action messages).
use arrow_flight::{flight_service_server::FlightService, Action, ActionType};
use prost::Message;
use tonic::{Request, Response, Status};

use super::SqlService;
use crate::auth::Caller;

pub(super) const CLOSE_SESSION: &str = "CloseSession";

#[derive(Clone, PartialEq, Message)]
struct CloseSessionRequest {}

#[derive(Clone, PartialEq, Message)]
struct CloseSessionResult {
    // Flight.proto: CLOSED = 1.
    #[prost(enumeration = "CloseStatus", tag = "1")]
    status: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
enum CloseStatus {
    Unspecified = 0,
    Closed = 1,
}

impl SqlService {
    pub(super) fn close_session_action(&self) -> Option<Vec<Result<ActionType, Status>>> {
        self.auth.as_ref().map(|_| {
            vec![Ok(ActionType {
                r#type: CLOSE_SESSION.into(),
                description: "Close this login session and release its unused handles".into(),
            })]
        })
    }

    pub(super) async fn close_session(
        &self,
        request: Request<Action>,
    ) -> Result<Response<<Self as FlightService>::DoActionStream>, Status> {
        let auth = self
            .auth
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Password login is not enabled"))?;
        CloseSessionRequest::decode(request.get_ref().body.clone())
            .map_err(|_| Status::invalid_argument("Invalid CloseSession request"))?;
        let owner = Caller::of(&request)
            .session
            .ok_or_else(|| Status::unauthenticated("No Flight SQL session to close"))?;
        auth.close(&owner).await?;
        self.purge_session_handles(owner)?;
        let result = arrow_flight::Result {
            body: CloseSessionResult {
                status: CloseStatus::Closed as i32,
            }
            .encode_to_vec()
            .into(),
        };
        Ok(Response::new(Box::pin(futures::stream::iter([Ok(result)]))))
    }
}
