//! Ends a connection whose peer takes nothing of what waits for it.
//!
//! A write that waits says little: a slow reader can need minutes for a large
//! message, and a socket only reports room when a good part of its send buffer is
//! free. The kernel knows how many bytes the peer has acknowledged. A peer that
//! stops reading, also one whose process is frozen, acknowledges until its receive
//! buffer is full, and then no more until it reads again.

use std::future::Future;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::Instant;

/// How often a blocked write looks for progress within the time limit.
const CHECKS_PER_LIMIT: u32 = 12;

const WRITE_TIMEOUT: &str = "write timeout";

/// Whether a session ended because its client took nothing.
pub(super) fn is_write_timeout(reason: &str) -> bool {
    reason.starts_with(WRITE_TIMEOUT)
}

/// The socket below a connection. It is only asked for counters, and only by the
/// task that writes to the connection and so keeps the socket open.
#[derive(Debug, Clone, Copy)]
pub(super) struct PeerSocket {
    #[cfg(target_os = "linux")]
    descriptor: std::os::fd::RawFd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SocketCounters {
    /// Bytes that the peer has acknowledged since the connection began.
    taken: u64,
    /// Whether bytes wait here because the peer has no room for them.
    waiting: bool,
}

impl PeerSocket {
    #[cfg(target_os = "linux")]
    pub(super) fn of(stream: &TcpStream) -> Self {
        Self {
            descriptor: std::os::fd::AsRawFd::as_raw_fd(stream),
        }
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn of(_stream: &TcpStream) -> Self {
        Self {}
    }

    #[cfg(target_os = "linux")]
    fn counters(self) -> Option<SocketCounters> {
        // SAFETY: `tcp_info` holds only integers, for which zero is valid.
        let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
        let size = size_of_val(&info);
        let mut length = libc::socklen_t::try_from(size).ok()?;
        // SAFETY: the kernel writes at most `length` bytes into `info`, and both
        // outlive the call. It rejects a descriptor that is no TCP socket.
        let result = unsafe {
            libc::getsockopt(
                self.descriptor,
                libc::IPPROTO_TCP,
                libc::TCP_INFO,
                std::ptr::from_mut(&mut info).cast(),
                &raw mut length,
            )
        };
        // Kernels before 4.6 know fewer counters.
        let needed = std::mem::offset_of!(libc::tcp_info, tcpi_notsent_bytes) + size_of::<u32>();
        (result == 0 && usize::try_from(length).is_ok_and(|length| length >= needed)).then_some(
            SocketCounters {
                taken: info.tcpi_bytes_acked,
                waiting: info.tcpi_notsent_bytes > 0,
            },
        )
    }

    #[cfg(not(target_os = "linux"))]
    #[allow(clippy::unused_self)]
    fn counters(self) -> Option<SocketCounters> {
        None
    }
}

/// What a writer knows about the peer of its connection.
pub(super) struct PeerProgress {
    socket: Option<PeerSocket>,
    limit: Duration,
    timeout_metric: &'static str,
    session_id: u64,
    last_seen: Option<SocketCounters>,
    last_progress: Option<Instant>,
}

impl PeerProgress {
    pub(super) fn new(
        socket: Option<PeerSocket>,
        limit: Duration,
        timeout_metric: &'static str,
        session_id: u64,
    ) -> Self {
        Self {
            socket,
            limit,
            timeout_metric,
            session_id,
            last_seen: None,
            last_progress: None,
        }
    }

    /// Finishes a write, or fails when it waits and the peer has not taken a single
    /// byte for the time limit. Where the system has no counters, the whole write
    /// has to finish within that time.
    pub(super) async fn finish<T>(
        &mut self,
        write: impl Future<Output = Result<T, String>>,
    ) -> Result<T, String> {
        let mut write = pin!(write);
        // Most writes fit into the socket buffer and need neither timer nor counters.
        if let Poll::Ready(result) = futures_util::poll!(write.as_mut()) {
            return result;
        }
        self.last_seen = self.counters();
        let mut idle_since = Instant::now();
        loop {
            let check = tokio::time::timeout(self.limit / CHECKS_PER_LIMIT, write.as_mut());
            if let Ok(result) = check.await {
                self.last_progress = Some(Instant::now());
                return result;
            }
            if self.has_taken_bytes() {
                idle_since = Instant::now();
                self.last_progress = Some(idle_since);
            } else if idle_since.elapsed() >= self.limit {
                crate::observability::counter_inc(self.timeout_metric);
                tracing::warn!(
                    session_id = self.session_id,
                    limit = ?self.limit,
                    "closing a connection whose client takes nothing of what waits for it"
                );
                return Err(format!(
                    "{WRITE_TIMEOUT}: the client took no byte for {:?}",
                    self.limit
                ));
            }
        }
    }

    /// When the peer last took bytes that had to wait for it. Called at intervals:
    /// a peer that still works through a backlog has not reached the latest bytes,
    /// so it cannot answer them yet.
    pub(super) fn last_progress(&mut self) -> Option<Instant> {
        let waited = self.last_seen.is_some_and(|counters| counters.waiting);
        if self.has_taken_bytes() && waited {
            self.last_progress = Some(Instant::now());
        }
        self.last_progress
    }

    fn has_taken_bytes(&mut self) -> bool {
        let now = self.counters();
        match (std::mem::replace(&mut self.last_seen, now), now) {
            (Some(before), Some(now)) => before.taken != now.taken,
            _ => false,
        }
    }

    fn counters(&self) -> Option<SocketCounters> {
        self.socket.and_then(PeerSocket::counters)
    }
}

#[cfg(test)]
mod tests;
