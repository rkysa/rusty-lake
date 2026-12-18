//! Optional login sessions shared by several frontends.
use std::time::SystemTime;

/// Stores login sessions so that any frontend behind a load balancer can serve
/// a client that signed in on another one. Without a store, each frontend
/// keeps its sessions in memory.
///
/// Keys are SHA-256 hashes of bearer tokens, never the tokens themselves.
/// Records are opaque and contain no secrets: the frontend writes them and
/// checks their expiry and access again on every request. A store may delete
/// a record once `expires_at` has passed. Errors mean the store is
/// unavailable; the frontend then rejects the request instead of using a
/// local copy.
#[tonic::async_trait]
pub trait SessionStore: Send + Sync + 'static {
    /// Save a new session. Return `false` if the key already exists.
    async fn insert(
        &self,
        key: [u8; 32],
        record: Vec<u8>,
        expires_at: SystemTime,
    ) -> anyhow::Result<bool>;

    /// Return the record saved under `key`, or `None` after logout.
    async fn get(&self, key: [u8; 32]) -> anyhow::Result<Option<Vec<u8>>>;

    /// Remove a session. Removing a missing key succeeds.
    async fn remove(&self, key: [u8; 32]) -> anyhow::Result<()>;
}
