//! Queue protocol message types and responses
//!
//! Defines the message types for queue operations:
//! - **Send**: Add message to queue
//! - **Receive**: Reserve one or more messages for processing
//! - **Extend**: Extend inflight expiration for a reserved message
//! - **Ack**: Acknowledge and delete message
//!
//! # Queue Identity
//!
//! Queues are uniquely identified by (`RouteFamily`, realm, area, resource):
//! - `RouteFamily`: Routing isolation boundary (opaque u64)
//! - realm/area/resource: Logical identity within the family
//!
//! # Inflight Semantics
//!
//! - Messages are received with an inflight duration
//! - While inflight, messages are invisible to other consumers
//! - Inflight reservations expire automatically, returning messages to the ready queue
//! - Redelivered messages have incremented attempt counters
//!
//! # Token Protocol
//!
//! - Each received message gets a random u64 token
//! - Tokens must be provided for extend/ack operations
//! - Invalid tokens are rejected (prevents accidental duplicate operations)
//! - Tokens are ephemeral (not persisted, regenerated on actor restart)
//!
//! # Queue Watches
//!
//! Queue availability is surfaced through explicit watch notifications:
//! - `QueueActor` always returns immediately (never blocks)
//! - `QueueDomain` owns ephemeral watch state for the current broker process
//! - Watches target exact or wildcard `queue://{realm}/{area}/{resource}` routes
//! - Notifications are readiness signals only; they never carry queue message bodies

use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::ClientFrameMeta;
use serde::{Deserialize, Serialize};

pub use super::core::{MessageId, QueueKey, ReservedMessage, RoutedReservedMessage};

/// Maximum number of messages a client may reserve in one request.
pub const MAX_RESERVE_BATCH_SIZE: usize = 1024;

pub(crate) const MAX_QUEUE_RESPONSE_PAYLOAD_BYTES: usize =
    crate::wire::wire2::DEFAULT_MAX_MESSAGE_BYTES as usize - crate::wire::wire2::header::HEADER_LEN;
pub(crate) const RECEIVED_RESPONSE_HEADER_BYTES: usize = 1 + 4;
pub(crate) const RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES: usize = 8 + 8 + 4;
pub(crate) const ROUTED_MESSAGE_WIRE_OVERHEAD_BYTES: usize = 4;

/// Largest message body that every RESERVE shape can still return for a queue
/// reached by `route_len` bytes of route.
///
/// The inbound SEND ceiling and the outbound RESERVE ceiling are the same
/// payload limit, but the response spends part of it on a header, a
/// per-message envelope, and - for a wildcard reserve - a routing envelope
/// plus the route string. A body accepted above this budget can never be
/// handed back, so it is refused at SEND instead of being accepted and
/// dead-lettered later, after the producer was told it was stored.
///
/// The strictest (wildcard) shape is used so that whether a message is
/// deliverable never depends on which reserve form a consumer happens to use.
#[must_use]
pub(crate) fn max_deliverable_body_bytes(route_len: usize, response_payload_limit: usize) -> usize {
    response_payload_limit
        .saturating_sub(RECEIVED_RESPONSE_HEADER_BYTES)
        .saturating_sub(RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES)
        .saturating_sub(ROUTED_MESSAGE_WIRE_OVERHEAD_BYTES)
        .saturating_sub(route_len)
}

/// Queue domain messages
///
/// All queue operations are asynchronous and return responses via
/// the actor messaging system.
#[derive(Debug, Clone)]
pub enum QueueMessage {
    /// Send a message to the queue
    ///
    /// Route format: `queue://{realm}/{area}/{resource}`
    ///
    /// Writes the message body with best-effort persistence and
    /// adds it to the ready queue.
    /// If `delay_seconds` is provided, message won't be visible until delay elapses.
    /// Returns the `MessageId` for tracking.
    Send {
        family_id: RouteFamily,
        route: Route,
        body: Bytes,
        delay_seconds: Option<u64>,
        ttl_hours: Option<std::num::NonZeroU32>,
    },

    /// Receive messages for processing
    ///
    /// Route format: `queue://{realm}/{area}/{resource}`
    ///
    /// Pops up to `batch_size` messages from the ready queue, creates inflight reservations,
    /// and returns them with bodies loaded from storage.
    ///
    /// If `batch_size` is None, defaults to 1.
    ///
    Receive {
        family_id: RouteFamily,
        route: Route,
        inflight_seconds: u64,
        batch_size: Option<usize>,
        wait_seconds: Option<u64>,
    },

    /// Extend inflight reservation
    ///
    /// Route format: `queue://{realm}/{area}/{resource}`
    ///
    /// Extends the expiration time for a reserved message.
    /// Requires valid token. Fails if token mismatches or inflight reservation expired.
    Extend {
        family_id: RouteFamily,
        route: Route,
        id: MessageId,
        token: u64,
        inflight_seconds: u64,
    },

    /// Acknowledge message processing
    ///
    /// Route format: `queue://{realm}/{area}/{resource}`
    ///
    /// Marks message as successfully processed and acknowledges delivery.
    /// Removes inflight entry and deletes the queue record with best-effort
    /// persistence. A lost ACK may allow redelivery after a crash.
    /// Requires valid token. Fails if token mismatches or inflight entry expired.
    Ack {
        family_id: RouteFamily,
        route: Route,
        id: MessageId,
        token: u64,
    },

    /// Relinquish the current reservation, optionally delaying the next worker.
    Nack {
        family_id: RouteFamily,
        route: Route,
        id: MessageId,
        token: u64,
        visibility_seconds: u64,
    },

    /// Internal timer expiration event
    ///
    /// Not exposed via external routes.
    /// Sent by the actor's timer system when an inflight reservation expires.
    /// Causes message to be re-enqueued to the ready queue.
    InflightExpired { id: MessageId },
}

/// Queue watch messages handled by `QueueDomain` before actor dispatch.
#[derive(Debug, Clone)]
pub enum QueueSubscriptionMessage {
    Watch {
        family_id: RouteFamily,
        pattern: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
    Unwatch {
        family_id: RouteFamily,
        pattern: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
}

/// Parsed client request delivered to the Queue domain sink.
#[derive(Debug, Clone)]
pub struct QueueClientRequest {
    pub meta: ClientFrameMeta,
    pub frame: Result<QueueClientFrame, String>,
}

impl QueueClientRequest {
    pub fn new(meta: ClientFrameMeta, frame: Result<QueueClientFrame, String>) -> Self {
        Self { meta, frame }
    }
}

/// Queue request classified after wire parsing.
#[derive(Debug, Clone)]
pub enum QueueClientFrame {
    Op(QueueMessage),
    Sub(QueueSubscriptionMessage),
}

/// Typed Queue response to be encoded at the transport edge.
#[derive(Debug, Clone)]
pub struct QueueClientResponse {
    pub meta: ClientFrameMeta,
    pub response: QueueResponse,
    /// Encoded `trace_contexts` field of a RESERVE answer. The transport edge
    /// leaves it out for a session that did not negotiate it.
    pub trace_contexts: Option<Bytes>,
}

impl QueueClientResponse {
    #[must_use]
    pub fn new(meta: ClientFrameMeta, response: QueueResponse) -> Self {
        Self {
            meta,
            response,
            trace_contexts: None,
        }
    }

    #[must_use]
    pub fn with_trace_contexts(mut self, trace_contexts: Option<Bytes>) -> Self {
        self.trace_contexts = trace_contexts;
        self
    }
}

/// Typed Queue watch notification to be encoded at the transport edge.
#[derive(Debug, Clone)]
pub struct QueueClientNotification {
    pub session_id: u64,
    pub route_family: RouteFamily,
    pub subscription_id: u64,
    pub route: Route,
    pub notification: QueueNotification,
}

impl QueueClientNotification {
    #[must_use]
    pub fn new(
        session_id: u64,
        route_family: RouteFamily,
        subscription_id: u64,
        route: Route,
        notification: QueueNotification,
    ) -> Self {
        Self {
            session_id,
            route_family,
            subscription_id,
            route,
            notification,
        }
    }
}

/// Lightweight readiness notification payload for queue watchers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueNotification {
    pub ready_messages: u64,
    pub delayed_messages: u64,
    pub inflight_messages: u64,
}

/// Why a request was refused with [`QueueResponse::Unsettled`].
pub(crate) const UNSETTLED_WRITE: &str = "storage has not settled an earlier write to this queue";

/// Queue operation responses
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueueResponse {
    /// Message successfully sent
    Sent {
        id: MessageId,
    },

    /// Queue watch successfully registered.
    WatchOk {
        subscription_id: u64,
    },

    /// Queue watch successfully removed.
    UnwatchOk,

    /// Multiple messages successfully sent in one batch (same semantics as N×Sent)
    SentBatch {
        ids: Vec<MessageId>,
    },

    /// Messages successfully received
    Received {
        messages: Vec<ReservedMessage>,
    },

    /// Reserved messages paired with their concrete queue routes.
    ReceivedRouted {
        messages: Vec<RoutedReservedMessage>,
    },

    /// Inflight entry successfully extended
    Extended,

    /// Message successfully acknowledged
    Acked,
    Nacked,

    /// Invalid token (mismatch with expected value)
    InvalidToken,

    /// Inflight reservation already expired before operation
    InflightExpired,

    /// Message not found (completed or never existed)
    NotFound,

    /// Bad request (malformed parameters)
    BadRequest {
        reason: String,
    },

    /// Invalid exact or wildcard Queue subscription pattern.
    InvalidSubscriptionPattern {
        reason: String,
    },

    /// Per-session registration limit reached.
    SubscriptionLimit,

    /// Queue does not exist
    QueueNotFound,

    /// Capacity was exhausted before this request could be retained.
    Busy,

    /// Refused, because storage may still apply an earlier write to the queue.
    Unsettled,

    /// An accepted queue operation exceeded its deadline.
    Timeout {
        message: String,
    },

    /// Internal error
    Error {
        message: String,
    },
}
