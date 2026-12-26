//! Write forwarding from a standby frontend to the PostgreSQL journal owner.
//! The owner authenticates the same session token from the shared store and
//! applies its usual authorization, journal and request-identity rules.
use super::SqlService;
use crate::{
    auth::Caller,
    control::scoped_postgres::{Ownership, Writer},
};
use arrow_flight::{
    flight_service_client::FlightServiceClient,
    sql::{CommandStatementUpdate, DoPutUpdateResult, ProstMessageExt},
    FlightData, FlightDescriptor,
};
use futures::{Stream, StreamExt};
use prost::Message;
use std::{sync::Arc, time::Duration};
use tonic::{
    metadata::MetadataMap,
    transport::{Channel, ClientTlsConfig, Endpoint},
    Request, Status,
};

/// Marks a request that a standby already forwarded once.
const FORWARDED: &str = "x-rusty-lake-forwarded";
/// Tells the forwarding frontend that nothing ran and it may retry.
const NOT_OWNER: &str = "x-rusty-lake-not-owner";
/// Copied to the owner. Other client metadata stays on the standby.
const COPIED: [&str; 2] = ["authorization", "erica-request-id"];
const OWNER_WAIT: Duration = Duration::from_secs(30);
const RETRY_INTERVAL: Duration = Duration::from_millis(250);

pub(crate) struct Forwarding {
    ownership: Arc<Ownership>,
    tls: ClientTlsConfig,
}

impl Forwarding {
    pub(crate) fn new(ownership: Arc<Ownership>, tls: ClientTlsConfig) -> Self {
        Self { ownership, tls }
    }

    /// Connect before sending anything, so a failure here is safe to retry.
    async fn connect(&self, address: &str) -> Result<Channel, Status> {
        Endpoint::from_shared(address.to_owned())
            .and_then(|e| e.tls_config(self.tls.clone()))
            .map_err(|_| Status::unavailable("Invalid write owner address"))?
            .connect_timeout(Duration::from_secs(5))
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_timeout(Duration::from_secs(10))
            .connect()
            .await
            .map_err(|_| Status::unavailable("Write owner unreachable"))
    }

    /// Wait briefly for an owner during takeover. `None` means that this
    /// frontend is the owner now.
    async fn owner_address(&self) -> Result<Option<String>, Status> {
        let deadline = tokio::time::Instant::now() + OWNER_WAIT;
        loop {
            match self.ownership.writer().await? {
                Writer::Remote(address) => return Ok(Some(address)),
                Writer::Local => return Ok(None),
                Writer::Vacant if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(RETRY_INTERVAL).await
                }
                Writer::Vacant => {
                    return Err(Status::unavailable("No frontend currently accepts writes"))
                }
            }
        }
    }

    async fn put(
        &self,
        channel: Channel,
        metadata: &MetadataMap,
        frames: impl Stream<Item = FlightData> + Send + 'static,
    ) -> Result<i64, Status> {
        let mut request = Request::new(frames);
        for key in COPIED {
            if let Some(value) = metadata.get(key) {
                request.metadata_mut().insert(key, value.clone());
            }
        }
        request
            .metadata_mut()
            .insert(FORWARDED, tonic::metadata::MetadataValue::from_static("1"));
        let mut client =
            FlightServiceClient::new(channel).max_decoding_message_size(64 * 1024 * 1024);
        let mut results = client.do_put(request).await?.into_inner();
        let result = results
            .message()
            .await?
            .ok_or_else(|| Status::internal("Write owner returned no result"))?;
        DoPutUpdateResult::decode(&*result.app_metadata)
            .map(|r| r.record_count)
            .map_err(|_| Status::internal("Invalid write owner result"))
    }
}

/// Nothing executed: the forwarded request reached another standby.
fn not_owner(status: &Status) -> bool {
    status.metadata().get(NOT_OWNER).is_some()
}

fn not_owner_status() -> Status {
    nothing_ran("Write reached a standby frontend; retry")
}

/// Retryable: nothing ran here. A forwarding frontend retries on its own.
pub(crate) fn nothing_ran(message: &str) -> Status {
    let mut status = Status::unavailable(message);
    status
        .metadata_mut()
        .insert(NOT_OWNER, tonic::metadata::MetadataValue::from_static("1"));
    status
}

impl SqlService {
    /// The journal owner runs this caller's warehouse writes.
    pub(super) fn forwards(&self, caller: &Caller) -> bool {
        self.forwarding.is_some()
            && caller.catalog_free.is_none()
            && caller
                .warehouse
                .as_ref()
                .is_some_and(|reader| reader.write_state.is_none())
    }

    /// Never forward twice: tell the sender that this frontend is not the owner.
    fn reject_forwarded(metadata: &MetadataMap) -> Result<(), Status> {
        if metadata.get(FORWARDED).is_none() {
            return Ok(());
        }
        Err(not_owner_status())
    }

    /// The same session once this frontend has taken over. It is now bound to
    /// the journal, with current grants, and can run the write here.
    pub(super) async fn after_takeover(&self, caller: &Caller) -> Result<Caller, Status> {
        let caller = self.recheck_caller(caller).await?;
        if self.forwards(&caller) {
            return Err(nothing_ran(
                "This frontend just took over writes; retry the request",
            ));
        }
        Ok(caller)
    }

    /// Run a SQL update on the journal owner. Retries only when nothing ran.
    /// Returns `None`, with nothing run, once this frontend has taken over.
    pub(super) async fn forward_update(
        &self,
        sql: &str,
        metadata: &MetadataMap,
    ) -> Result<Option<i64>, Status> {
        Self::reject_forwarded(metadata)?;
        let forwarding = self.forwarding.as_ref().expect("forwarding");
        let deadline = tokio::time::Instant::now() + OWNER_WAIT;
        let command = CommandStatementUpdate {
            query: sql.to_owned(),
            transaction_id: None,
        };
        let frame = FlightData {
            flight_descriptor: Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec())),
            ..Default::default()
        };
        loop {
            let Some(address) = forwarding.owner_address().await? else {
                return Ok(None);
            };
            let result = match forwarding.connect(&address).await {
                Ok(channel) => {
                    let frames = futures::stream::iter([frame.clone()]);
                    forwarding.put(channel, metadata, frames).await
                }
                Err(_) => Err(not_owner_status()),
            };
            match result {
                Err(status) if not_owner(&status) && tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
                Err(status) if not_owner(&status) => {
                    return Err(Status::unavailable(
                        "Write owner unavailable; retry the request",
                    ))
                }
                result => return result.map(Some),
            }
        }
    }

    /// Where to send an upload, or `None` once this frontend has taken over.
    pub(super) async fn ingest_owner(
        &self,
        metadata: &MetadataMap,
    ) -> Result<Option<String>, Status> {
        Self::reject_forwarded(metadata)?;
        let forwarding = self.forwarding.as_ref().expect("forwarding");
        forwarding.owner_address().await
    }

    /// Stream an ingest upload, including its descriptor frame, to the owner.
    /// A client stream error cancels the call so the owner never sees a
    /// truncated upload end normally. The upload cannot be replayed.
    pub(super) async fn forward_ingest(
        &self,
        address: &str,
        metadata: &MetadataMap,
        stream: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
    ) -> Result<i64, Status> {
        let forwarding = self.forwarding.as_ref().expect("forwarding");
        let channel = forwarding.connect(address).await?;
        let (failed, failure) = tokio::sync::oneshot::channel();
        let frames = futures::stream::unfold(
            (Box::pin(stream), Some(failed)),
            |(mut stream, mut failed)| async move {
                match stream.next().await {
                    Some(Ok(frame)) => Some((frame, (stream, failed))),
                    Some(Err(status)) => {
                        if let Some(failed) = failed.take() {
                            let _ = failed.send(status);
                        }
                        futures::future::pending().await
                    }
                    None => None,
                }
            },
        );
        tokio::select! {
            result = forwarding.put(channel, metadata, frames) => result,
            Ok(status) = failure => Err(status),
        }
    }
}
