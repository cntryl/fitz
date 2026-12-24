//! Whether one connection takes what the broker writes to it.
//!
//! A peer that stops reading leaves a write pending: its socket accepts no more
//! bytes. A peer that reads, however slowly, lets some through again and again,
//! also in the middle of a large frame.

use parking_lot::Mutex;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Default)]
pub(crate) struct WriteProgress {
    stalled_since: Mutex<Option<Instant>>,
}

impl WriteProgress {
    /// Since when a write is pending without one byte getting through.
    pub(super) fn stalled_since(&self) -> Option<Instant> {
        *self.stalled_since.lock()
    }

    fn wrote<T>(&self, result: &Poll<T>) {
        let mut stalled_since = self.stalled_since.lock();
        match result {
            Poll::Pending => {
                stalled_since.get_or_insert_with(Instant::now);
            }
            Poll::Ready(_) => *stalled_since = None,
        }
    }
}

/// A connection that notes how its writes get on.
pub(crate) struct ObservedWrites<S> {
    connection: S,
    progress: Arc<WriteProgress>,
}

impl<S> ObservedWrites<S> {
    pub(super) fn new(connection: S, progress: Arc<WriteProgress>) -> Self {
        Self {
            connection,
            progress,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ObservedWrites<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.connection).poll_write(cx, bytes);
        self.progress.wrote(&result);
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.connection).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.connection).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ObservedWrites<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.connection).poll_read(cx, buffer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Writes 4 bytes to a connection that takes 2, and lets the peer read
    /// `reads` bytes. Returns when the write stalled first, and after that.
    async fn stalls(reads: usize) -> (Option<Instant>, Option<Instant>) {
        let (broker, mut peer) = tokio::io::duplex(2);
        let progress = Arc::new(WriteProgress::default());
        let mut connection = ObservedWrites::new(broker, progress.clone());
        let writer = tokio::spawn(async move {
            connection.write_all(b"call").await.expect("write");
            connection
        });
        while progress.stalled_since().is_none() {
            tokio::task::yield_now().await;
        }
        let first = progress.stalled_since();
        for _ in 0..reads {
            peer.read_u8().await.expect("read");
            tokio::task::yield_now().await;
        }
        let then = progress.stalled_since();
        writer.abort();
        (first, then)
    }

    #[tokio::test]
    async fn should_report_one_stall_while_the_peer_reads_nothing() {
        // Arrange
        let reads = 0;

        // Act
        let (first, then) = stalls(reads).await;

        // Assert
        assert!(first.is_some());
        assert_eq!(then, first);
    }

    #[tokio::test]
    async fn should_start_over_when_the_peer_takes_part_of_a_frame() {
        // Arrange
        let reads = 1;

        // Act
        let (first, then) = stalls(reads).await;

        // Assert
        assert!(then > first);
    }

    #[tokio::test]
    async fn should_report_no_stall_once_everything_is_written() {
        // Arrange
        let reads = 2;

        // Act
        let (_, then) = stalls(reads).await;

        // Assert
        assert_eq!(then, None);
    }
}
