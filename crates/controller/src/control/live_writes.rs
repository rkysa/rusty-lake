//! Journaled writes that this journal owner is still running. A pending
//! operation without a lease here has no live writer, so it may be settled.
//! Shutdown closes admission and waits for the running writes to finish.
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use tokio::sync::{watch, Notify};
use tonic::Status;

#[derive(Default)]
pub(crate) struct LiveWrites {
    state: Mutex<State>,
    released: Notify,
}

#[derive(Default)]
struct State {
    closed: bool,
    running: HashMap<String, watch::Receiver<()>>,
}

/// Held from before the pending record is inserted until the write ends.
pub(crate) struct WriteLease {
    writes: Arc<LiveWrites>,
    id: String,
    _done: watch::Sender<()>,
}

impl std::fmt::Debug for WriteLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteLease").field("id", &self.id).finish()
    }
}

impl Drop for WriteLease {
    fn drop(&mut self) {
        self.writes.state().running.remove(&self.id);
        self.writes.released.notify_waiters();
    }
}

impl LiveWrites {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Register a write before its pending record exists. Fails once
    /// shutdown has begun, before anything was recorded or executed.
    pub(crate) fn lease(self: &Arc<Self>, id: &str) -> Result<WriteLease, Status> {
        let mut state = self.state();
        if state.closed {
            return Err(shutting_down());
        }
        let (done, running) = watch::channel(());
        state.running.insert(id.to_owned(), running);
        Ok(WriteLease {
            writes: self.clone(),
            id: id.to_owned(),
            _done: done,
        })
    }

    /// Refuse a new write early once shutdown has begun.
    pub(crate) fn admitting(&self) -> Result<(), Status> {
        match self.state().closed {
            true => Err(shutting_down()),
            false => Ok(()),
        }
    }

    pub(crate) fn is_live(&self, id: &str) -> bool {
        self.state().running.contains_key(id)
    }

    /// Resolves when the live write `id` ends; `None` if it is not running.
    pub(crate) fn finished(&self, id: &str) -> Option<impl Future<Output = ()> + use<>> {
        let mut running = self.state().running.get(id)?.clone();
        Some(async move {
            // Changes only when the lease's sender is dropped.
            let _ = running.changed().await;
        })
    }

    /// Stop admitting writes, then wait up to `limit` for running ones.
    /// Returns whether every running write finished.
    pub(crate) async fn drain(&self, limit: Duration) -> bool {
        self.state().closed = true;
        tokio::time::timeout(limit, async {
            loop {
                let released = self.released.notified();
                tokio::pin!(released);
                released.as_mut().enable();
                if self.state().running.is_empty() {
                    return;
                }
                released.await;
            }
        })
        .await
        .is_ok()
    }
}

fn shutting_down() -> Status {
    crate::flight::nothing_ran(
        "Frontend is shutting down; the write was not started. Retry with the same request ID",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_waits_for_running_writes_and_refuses_new_ones() {
        let writes = Arc::new(LiveWrites::default());
        let lease = writes.lease("a").unwrap();
        assert!(writes.is_live("a"));
        let finished = writes.finished("a").unwrap();
        let drained = tokio::spawn({
            let writes = writes.clone();
            async move { writes.drain(Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!drained.is_finished());
        assert_eq!(
            writes.lease("b").unwrap_err().code(),
            tonic::Code::Unavailable
        );
        assert!(writes.admitting().is_err());
        drop(lease);
        finished.await;
        assert!(drained.await.unwrap());
        assert!(!writes.is_live("a"));
        assert!(writes.finished("a").is_none());
    }

    #[tokio::test]
    async fn drain_gives_up_at_the_limit() {
        let writes = Arc::new(LiveWrites::default());
        let _lease = writes.lease("a").unwrap();
        assert!(!writes.drain(Duration::from_millis(20)).await);
    }
}
