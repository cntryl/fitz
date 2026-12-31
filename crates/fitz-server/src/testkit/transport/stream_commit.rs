//! One-shot gate for a real Stream COMMIT on a transport session.

use super::TestServer;
use crate::testkit::CommitProbe;
use parking_lot::Mutex;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::oneshot;

const COMMIT_GATE_TIMEOUT: Duration = Duration::from_secs(30);

/// Releases a blocked COMMIT when explicitly released or dropped during unwinding.
#[doc(hidden)]
#[must_use = "dropping this handle releases the Stream COMMIT gate"]
pub struct BlockedStreamCommit {
    _probe: CommitProbe,
    transactions: Arc<AtomicUsize>,
    entered: Option<oneshot::Receiver<()>>,
    release: crossbeam_channel::Sender<()>,
}

impl BlockedStreamCommit {
    /// Wait until the next real Stream COMMIT reaches the storage acknowledgement gate.
    ///
    /// # Errors
    /// Returns an error if this wait was already consumed, the gate disappears,
    /// or no COMMIT arrives within the supplied timeout.
    pub async fn wait_until_blocked(&mut self, timeout: Duration) -> Result<(), String> {
        let entered = self
            .entered
            .take()
            .ok_or_else(|| "Stream COMMIT gate wait already consumed".to_string())?;
        tokio::time::timeout(timeout, entered)
            .await
            .map_err(|_| "Timed out waiting for Stream COMMIT gate".to_string())?
            .map_err(|_| "Stream COMMIT gate disappeared before entry".to_string())
    }

    /// Continue recording storage transactions after opening the gate.
    pub fn open(&self) {
        let _ = self.release.try_send(());
    }

    #[must_use]
    pub fn transactions(&self) -> usize {
        self.transactions.load(Ordering::Acquire)
    }

    /// Allow the intercepted COMMIT to return from storage.
    pub fn release(self) {
        drop(self);
    }
}

impl Drop for BlockedStreamCommit {
    fn drop(&mut self) {
        // The channel holds one release, so teardown never waits for the sink.
        let _ = self.release.try_send(());
    }
}

impl TestServer {
    /// Call `observer` with the storage time of each Stream commit of this server.
    #[doc(hidden)]
    pub fn observe_stream_commits(
        &self,
        observer: impl Fn(Duration) + Send + Sync + 'static,
    ) -> CommitProbe {
        CommitProbe::install(&self.store, observer)
    }

    /// Gate one COMMIT while forwarding every request to the real Stream domain.
    ///
    /// # Errors
    /// Returns an error when this server has no registered Stream sink.
    #[doc(hidden)]
    pub fn block_next_stream_commit(&self) -> Result<BlockedStreamCommit, String> {
        self.runtime
            .router()
            .resolve_domain_sink_for_tests("stream")
            .ok_or_else(|| "Stream sink is not registered".to_string())?;
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        let entered = Mutex::new(Some(entered_tx));
        let transactions = Arc::new(AtomicUsize::new(0));
        let seen = transactions.clone();
        let probe = self.observe_stream_commits(move |_| {
            seen.fetch_add(1, Ordering::Release);
            let gate = entered.lock().take();
            if let Some(sender) = gate {
                let _ = sender.send(());
                let _ = release_rx.recv_timeout(COMMIT_GATE_TIMEOUT);
            }
        });
        Ok(BlockedStreamCommit {
            _probe: probe,
            transactions,
            entered: Some(entered_rx),
            release: release_tx,
        })
    }
}
