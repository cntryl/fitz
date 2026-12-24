// LAYER: API
//! Ingress transport configuration and utilities
//!
//! This module provides shared types and configuration for transport adapters
//! (WebSocket, TCP) to normalize connections and frames into a consistent interface.

use super::buffer_budget::{BrokerBudget, BufferBudget, TransportLimits};
use std::sync::Arc;
use std::time::Duration;

/// Maximum time an accepted transport may remain unauthenticated.
pub const CONNECT_DEADLINE: Duration = Duration::from_secs(10);

/// WebSocket liveness cadence and pong grace period.
pub const WEBSOCKET_PING_INTERVAL: Duration = Duration::from_secs(5);
pub const WEBSOCKET_PONG_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a write may wait while the client takes no byte of it. Twice the longest
/// time that an RPC call can run, so that a worker may handle one call at a time
/// and not read meanwhile.
pub const WRITE_TIMEOUT: Duration = Duration::from_mins(1);

/// Kernel-assisted TCP dead-peer detection interval.
pub const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Maximum time allowed to receive one HTTP request header block.
pub const HTTP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Maximum lifetime for a non-upgraded HTTP connection.
pub const HTTP_CONNECTION_MAX_LIFETIME: Duration = Duration::from_mins(1);

pub(crate) struct PendingConnectPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
}

pub(crate) async fn within_connect_deadline<T>(
    future: impl std::future::Future<Output = T>,
    authenticated: bool,
    deadline: tokio::time::Instant,
    timeout_metric: &'static str,
) -> Result<T, String> {
    if authenticated {
        return Ok(future.await);
    }
    let result = if tokio::time::Instant::now() >= deadline {
        Err(())
    } else {
        tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| ())
    };
    match result {
        Ok(value) if tokio::time::Instant::now() < deadline => Ok(value),
        Ok(_) | Err(()) => {
            crate::observability::counter_inc(timeout_metric);
            Err("CONNECT deadline exceeded".to_string())
        }
    }
}

impl Drop for PendingConnectPermit {
    fn drop(&mut self) {
        crate::observability::gauge_dec("fitz_pending_handshakes");
    }
}

/// Configuration for ingress transports
#[derive(Debug, Clone)]
pub struct IngressConfig {
    /// Maximum frame size in bytes
    pub max_frame_size: usize,
    /// Maximum number of concurrent connections
    pub max_connections: usize,
    /// Maximum concurrent connection handshakes across transports.
    pub max_pending_connects: usize,
    /// Bounded channel capacity between transport and runtime
    pub channel_capacity: usize,
    /// Timeout for backpressure retry
    pub backpressure_timeout: Duration,
    /// How long a write may wait while the client takes no byte of it
    pub write_timeout: Duration,
    connection_limiter: Arc<tokio::sync::Semaphore>,
    pending_connect_limiter: Arc<tokio::sync::Semaphore>,
    buffers: Arc<BrokerBudget>,
}

impl Default for IngressConfig {
    fn default() -> Self {
        Self {
            max_frame_size: 1024 * 1024, // 1 MB
            max_connections: 10_000,
            max_pending_connects: 256,
            channel_capacity: 10_000,
            backpressure_timeout: Duration::from_millis(1),
            write_timeout: WRITE_TIMEOUT,
            connection_limiter: Arc::new(tokio::sync::Semaphore::new(10_000)),
            pending_connect_limiter: Arc::new(tokio::sync::Semaphore::new(256)),
            buffers: Arc::new(BrokerBudget::new(TransportLimits::for_message_limit(
                1024 * 1024,
            ))),
        }
    }
}

impl IngressConfig {
    /// Create a config with custom frame size
    #[must_use]
    pub fn with_frame_size(mut self, size: usize) -> Self {
        self.max_frame_size = size;
        self.with_transport_limits(TransportLimits::for_message_limit(size))
    }

    pub(crate) fn with_transport_limits(mut self, limits: TransportLimits) -> Self {
        self.buffers = Arc::new(BrokerBudget::new(limits));
        self
    }

    pub(crate) fn session_buffer_budget(&self) -> BufferBudget {
        BufferBudget::new(self.buffers.clone())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn broker_budget(&self) -> Arc<BrokerBudget> {
        self.buffers.clone()
    }

    /// Create a config with custom connection limit
    #[must_use]
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.max_connections = max;
        self.connection_limiter = Arc::new(tokio::sync::Semaphore::new(max));
        self.max_pending_connects = self.max_pending_connects.min(max);
        self.pending_connect_limiter =
            Arc::new(tokio::sync::Semaphore::new(self.max_pending_connects));
        self
    }

    /// Set the shared pending-handshake limit.
    #[must_use]
    pub fn with_max_pending_connects(mut self, max: usize) -> Self {
        self.max_pending_connects = max;
        self.pending_connect_limiter = Arc::new(tokio::sync::Semaphore::new(max));
        self
    }

    pub(crate) fn try_pending_connect(&self) -> Option<PendingConnectPermit> {
        let permit = self
            .pending_connect_limiter
            .clone()
            .try_acquire_owned()
            .ok()?;
        crate::observability::gauge_inc("fitz_pending_handshakes");
        Some(PendingConnectPermit { _permit: permit })
    }

    #[must_use]
    pub(crate) fn connection_limiter(&self) -> Arc<tokio::sync::Semaphore> {
        self.connection_limiter.clone()
    }

    /// Create a config with custom channel capacity
    #[must_use]
    pub fn with_channel_capacity(mut self, capacity: usize) -> Self {
        self.channel_capacity = capacity;
        self
    }

    /// Create a config with custom backpressure timeout
    #[must_use]
    pub fn with_backpressure_timeout(mut self, timeout: Duration) -> Self {
        self.backpressure_timeout = timeout;
        self
    }

    /// Create a config with custom write timeout
    #[must_use]
    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }
}

/// Error type for ingress operations
#[derive(Debug, Clone)]
pub enum IngressError {
    /// Frame exceeded maximum size
    FrameTooLarge { size: usize, max: usize },
    /// Connection limit reached
    TooManyConnections,
    /// Channel capacity exceeded
    BackpressureFull,
    /// Session not found
    SessionNotFound(u64),
    /// Invalid frame format
    InvalidFrame(String),
    /// Transport-specific error
    TransportError(String),
}

impl std::fmt::Display for IngressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FrameTooLarge { size, max } => {
                write!(f, "frame too large: {size} > {max}")
            }
            Self::TooManyConnections => write!(f, "too many connections"),
            Self::BackpressureFull => write!(f, "backpressure: channel full"),
            Self::SessionNotFound(id) => write!(f, "session not found: {id}"),
            Self::InvalidFrame(msg) => write!(f, "invalid frame: {msg}"),
            Self::TransportError(msg) => write!(f, "transport error: {msg}"),
        }
    }
}

impl std::error::Error for IngressError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn should_cancel_unfinished_handshake_work_at_deadline() {
        // Arrange
        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(20);

        // Act
        let result = within_connect_deadline(
            receiver,
            false,
            deadline,
            "fitz_test_handshake_timeout_total",
        )
        .await;

        // Assert
        assert!(result.is_err());
        assert!(sender.send(()).is_err());
    }

    #[test]
    fn should_create_default_ingress_config() {
        // Arrange

        // Act
        let config = IngressConfig::default();

        // Assert
        assert_eq!(config.max_frame_size, 1024 * 1024);
        assert_eq!(config.max_connections, 10_000);
        assert_eq!(config.channel_capacity, 10_000);
    }

    #[test]
    fn should_configure_with_builder_methods() {
        // Arrange

        // Act
        let config = IngressConfig::default()
            .with_frame_size(512 * 1024)
            .with_max_connections(5_000)
            .with_channel_capacity(500);

        // Assert
        assert_eq!(config.max_frame_size, 512 * 1024);
        assert_eq!(config.max_connections, 5_000);
        assert_eq!(config.channel_capacity, 500);
    }

    #[test]
    fn should_share_connection_limit_across_config_clones() {
        // Arrange
        let config = IngressConfig::default().with_max_connections(1);
        let cloned = config.clone();

        // Act
        let first = config
            .connection_limiter()
            .try_acquire_owned()
            .expect("first connection permit");
        let second = cloned.connection_limiter().try_acquire_owned();
        drop(first);
        let after_release = cloned.connection_limiter().try_acquire_owned();

        // Assert
        assert!(second.is_err());
        assert!(after_release.is_ok());
    }

    #[test]
    fn should_recover_shared_pending_capacity_when_permit_is_dropped() {
        // Arrange
        let config = IngressConfig::default().with_max_connections(1);
        let clone = config.clone();
        let permit = config.try_pending_connect().expect("pending permit");

        // Act
        let full = clone.try_pending_connect().is_none();
        drop(permit);
        let recovered = clone.try_pending_connect().is_some();

        // Assert
        assert!(full);
        assert!(recovered);
    }

    #[test]
    fn should_keep_an_explicit_pending_limit_when_connections_are_set_later() {
        // Arrange
        let config = IngressConfig::default().with_max_pending_connects(5);

        // Act
        let config = config.with_max_connections(100);

        // Assert
        assert_eq!(config.max_pending_connects, 5);
    }

    #[test]
    fn should_display_ingress_errors() {
        // Arrange
        let errors = [
            IngressError::FrameTooLarge {
                size: 2048,
                max: 1024,
            },
            IngressError::SessionNotFound(123),
            IngressError::InvalidFrame("missing length prefix".to_string()),
            IngressError::TransportError("connection reset".to_string()),
            IngressError::TooManyConnections,
            IngressError::BackpressureFull,
        ];

        // Act
        let messages = errors.map(|error| error.to_string());

        // Assert
        assert!(messages[0].contains("2048"));
        assert!(messages[0].contains("1024"));
        assert!(messages[1].contains("123"));
        assert!(messages[2].contains("missing length prefix"));
        assert!(messages[3].contains("connection reset"));
        assert_ne!(messages[4], "");
        assert_ne!(messages[5], "");
        assert_ne!(messages[4], messages[5]);
    }
}
