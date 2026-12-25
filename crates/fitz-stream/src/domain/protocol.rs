//! Stream protocol messages and types

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use fitz_core::protocol::payload_codec::{PayloadDecoder, PayloadEncoder};
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::ClientFrameMeta;

// ═══════════════════════════════════════════════════════════════════════════
// CONSTANTS
// ═══════════════════════════════════════════════════════════════════════════

/// Conservative fixed envelope/cursor reserve for a Stream READ response.
pub(crate) const STREAM_READ_RESPONSE_ENVELOPE_OVERHEAD_BYTES: usize = 128;

/// Conservative fixed wire overhead for one event in a Stream READ response.
pub(crate) const STREAM_READ_ITEM_FIXED_WIRE_OVERHEAD_BYTES: usize = 64;

/// Maximum combined body and metadata size for one event.
///
/// The 400 KiB payload ceiling is independent of the configured message
/// budget. The broker's minimum message size reserves enough additional room
/// for the largest valid route, record fields, and replay cursor.
pub const MAX_EVENT_SIZE: usize = 400 * 1024;

// ═══════════════════════════════════════════════════════════════════════════
// CORE DATA TYPES
// ═══════════════════════════════════════════════════════════════════════════

/// A durable event record in a stream
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamRecord {
    /// Fully resolved concrete route for this record.
    pub route: Route,

    /// Strict order within resource stream (server-assigned by `StreamActor`, strictly increasing)
    pub resource_offset: u64,

    /// Global order within area (server-assigned via leased offsets on commit).
    ///
    /// `Some` when the record was read via the resource index (i.e., area/realm offsets
    /// were committed alongside the resource offset). `None` for records read via the
    /// area index when the area offset wasn't stored on the individual resource record.
    pub area_offset: Option<u64>,

    /// Global order within realm (server-assigned via leased offsets on commit).
    ///
    /// `Some` only for realm-scope reads where the realm offset is available in the
    /// realm index. `None` for resource-scope and area-scope reads where the realm
    /// index is not consulted.
    ///
    /// Note: changing this to `u64` would require a storage migration because the
    /// on-disk `ResourceValue` encodes this as `Option<u64>`.
    pub realm_offset: Option<u64>,

    /// Family-wide order, present for records read from the global plane.
    pub global_offset: Option<u64>,

    /// Event payload
    pub body: Bytes,

    /// Optional metadata
    pub metadata: Option<Bytes>,

    /// Server timestamp (milliseconds since epoch)
    pub created_at: u64,
}

/// Server-visible immutable discriminator attached to a committed event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct StreamDiscriminator(pub String);

impl StreamDiscriminator {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for StreamDiscriminator {
    fn from(value: &str) -> Self {
        Self(value.to_string())
    }
}

impl From<String> for StreamDiscriminator {
    fn from(value: String) -> Self {
        Self(value)
    }
}

/// Simple discriminator predicate supported by the stream broker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum StreamFilterClause {
    Equals(String),
    NotEquals(String),
    StartsWith(String),
    AnyOf(Vec<String>),
}

impl StreamFilterClause {
    fn encode_into(&self, enc: &mut PayloadEncoder) {
        match self {
            Self::Equals(value) => {
                enc.put_u8(0);
                enc.put_string(value);
            }
            Self::NotEquals(value) => {
                enc.put_u8(1);
                enc.put_string(value);
            }
            Self::StartsWith(prefix) => {
                enc.put_u8(2);
                enc.put_string(prefix);
            }
            Self::AnyOf(values) => {
                enc.put_u8(3);
                enc.put_u32(u32::try_from(values.len()).unwrap_or(u32::MAX));
                for value in values {
                    enc.put_string(value);
                }
            }
        }
    }

    fn try_decode(dec: &mut PayloadDecoder) -> Result<Self, String> {
        match dec.get_u8()? {
            0 => Ok(Self::Equals(dec.get_string()?)),
            1 => Ok(Self::NotEquals(dec.get_string()?)),
            2 => Ok(Self::StartsWith(dec.get_string()?)),
            3 => {
                let count = usize::try_from(dec.get_u32()?)
                    .map_err(|_| "decode stream filter clause: invalid AnyOf count".to_string())?;
                if count > dec.remaining() / 4 {
                    return Err("decode stream filter clause: impossible AnyOf count".to_string());
                }
                let mut values = Vec::with_capacity(count);
                for _ in 0..count {
                    values.push(dec.get_string()?);
                }
                Ok(Self::AnyOf(values))
            }
            other => Err(format!("Unknown stream filter clause {other}")),
        }
    }

    fn matches(&self, discriminator: &str) -> bool {
        match self {
            Self::Equals(value) => discriminator == value,
            Self::NotEquals(value) => discriminator != value,
            Self::StartsWith(prefix) => discriminator.starts_with(prefix),
            Self::AnyOf(values) => values.iter().any(|value| value == discriminator),
        }
    }
}

/// Conjunctive set of discriminator clauses.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct StreamFilterSet {
    pub clauses: Vec<StreamFilterClause>,
}

impl StreamFilterSet {
    const VERSION_MARKER: [u8; 2] = [0, 0xF1];

    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut enc = PayloadEncoder::with_capacity(2 + 4 + self.clauses.len() * 8);
        enc.put_u8(Self::VERSION_MARKER[0]);
        enc.put_u8(Self::VERSION_MARKER[1]);
        enc.put_u32(u32::try_from(self.clauses.len()).unwrap_or(u32::MAX));
        for clause in &self.clauses {
            clause.encode_into(&mut enc);
        }
        enc.finish()
    }

    /// # Errors
    ///
    /// Returns an error when the byte payload is missing the version marker,
    /// contains malformed clauses, or has trailing bytes.
    pub fn try_decode(bytes: &[u8]) -> Result<Self, String> {
        let mut dec = PayloadDecoder::new(bytes);
        let marker0 = dec.get_u8()?;
        let marker1 = dec.get_u8()?;
        if [marker0, marker1] != Self::VERSION_MARKER {
            return Err("decode stream filter set: missing marker".to_string());
        }

        let clause_count = usize::try_from(dec.get_u32()?)
            .map_err(|_| "decode stream filter set: invalid clause count".to_string())?;
        if clause_count > dec.remaining() {
            return Err("decode stream filter set: impossible clause count".to_string());
        }
        let mut clauses = Vec::with_capacity(clause_count);
        for _ in 0..clause_count {
            clauses.push(StreamFilterClause::try_decode(&mut dec)?);
        }

        if !dec.is_complete() {
            return Err("decode stream filter set: trailing bytes".to_string());
        }

        Ok(Self { clauses })
    }

    #[must_use]
    pub fn matches(&self, discriminator: Option<&str>) -> bool {
        let discriminator = discriminator.unwrap_or("");
        self.clauses
            .iter()
            .all(|clause| clause.matches(discriminator))
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.clauses.is_empty()
    }
}

/// Optional metadata attached to an ingest batch
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestMetadata {
    pub opaque: Bytes,
}

/// Reason a committed offset was emitted as a synthetic delivery marker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamFilteredReason {
    ServerFilter,
    Permission,
    Projection,
}

/// A delivery item returned from a stream read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StreamReadItem {
    Event(StreamRecord),
    Filtered {
        route: Route,
        offset: u64,
        reason: Option<StreamFilteredReason>,
    },
    FilteredRange {
        route: Route,
        from_offset: u64,
        to_offset: u64,
        reason: Option<StreamFilteredReason>,
    },
}

impl StreamReadItem {
    #[must_use]
    pub fn route(&self) -> &str {
        match self {
            Self::Event(record) => record.route.as_str(),
            Self::Filtered { route, .. } | Self::FilteredRange { route, .. } => route.as_str(),
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// EXTERNAL API (Client-facing messages)
// ═══════════════════════════════════════════════════════════════════════════

/// Messages for stream operations
#[derive(Debug, Clone)]
pub enum StreamMessage {
    /// Begin streaming append session
    /// Client provides: resource path, optional metadata
    /// NO client-supplied area/realm offsets
    Begin {
        family_id: RouteFamily,
        route: Route,
        ingest_metadata: Option<IngestMetadata>,
    },

    /// Append event to active session
    /// Client provides: `session_id`, `expected_offset`, body, optional metadata,
    /// and an optional immutable discriminator sidecar.
    Append {
        session_id: u64,
        expected_offset: u64,
        body: Bytes,
        metadata: Option<Bytes>,
        discriminator: Option<StreamDiscriminator>,
    },

    /// Commit session (atomic write)
    /// Requires the caller to specify a write mode: Buffered or Sync.
    Commit {
        session_id: u64,
        mode: StreamWriteMode,
    }, // caller must specify StreamWriteMode (Buffered|Sync)

    /// Rollback session (discard)
    Rollback { session_id: u64 },

    /// Read events from stream
    Read {
        family_id: RouteFamily,
        route: Route,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<StreamFilterSet>,
        /// Echoes the prior page's integrity token when continuing a read.
        /// The token binds the family, selector, filter, snapshot watermark,
        /// and exact next offset.
        cursor_fingerprint: Option<u64>,
        /// Governing visibility frontier captured by the first page.
        captured_watermark: Option<u64>,
    },

    /// Get the last visible entry in the stream (tail operation)
    Last {
        family_id: RouteFamily,
        route: Route,
    },

    /// Get stream metadata and current state
    GetMetadata {
        family_id: RouteFamily,
        route: Route,
    },
}

/// Subscription management messages handled by the sink before actor dispatch.
///
/// These are never forwarded to `StreamActor`. The sink owns subscription state
/// and handles these directly.
#[derive(Debug, Clone)]
pub enum StreamSubscriptionMessage {
    /// Subscribe to stream change notifications (client -> server)
    Subscribe {
        family_id: RouteFamily,
        pattern: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
    /// Unsubscribe from a specific stream pattern (client -> server)
    Unsubscribe {
        family_id: RouteFamily,
        pattern: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamSubscriptionFailure {
    InvalidPattern(String),
    Limit,
}

impl std::fmt::Display for StreamSubscriptionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPattern(message) => write!(f, "{message}"),
            Self::Limit => write!(f, "subscription limit exceeded"),
        }
    }
}

/// Parsed client request delivered to the Stream domain sink.
#[derive(Debug, Clone)]
pub struct StreamClientRequest {
    pub meta: ClientFrameMeta,
    pub frame: Result<StreamClientFrame, String>,
    pub(crate) include_next_seq: bool,
    pub(crate) expected_write_count: Option<u64>,
}

impl StreamClientRequest {
    pub fn new(meta: ClientFrameMeta, frame: Result<StreamClientFrame, String>) -> Self {
        Self {
            meta,
            frame,
            include_next_seq: false,
            expected_write_count: None,
        }
    }

    pub(crate) fn with_expected_write_count(mut self, count: Option<u64>) -> Self {
        self.expected_write_count = count;
        self
    }

    pub(crate) fn with_next_seq(mut self, include_next_seq: bool) -> Self {
        self.include_next_seq = include_next_seq;
        self
    }
}

/// Stream request classified after wire parsing.
#[derive(Debug, Clone)]
pub enum StreamClientFrame {
    Op(StreamMessage),
    Sub(StreamSubscriptionMessage),
    Drop(StreamDropRequest),
}

pub use super::drop_scope::{StreamDropScope, StreamDropTarget};

/// Standalone destructive deletion; independent of an append session.
#[derive(Debug, Clone)]
pub struct StreamDropRequest {
    pub scope: StreamDropScope,
    pub mode: StreamWriteMode,
}

/// Client-facing stream response body before transport encoding.
#[derive(Debug, Clone)]
pub enum StreamClientResponseBody {
    Ok {
        session_id: Option<u64>,
        data: Vec<u8>,
    },
    Error(StreamClientError),
    SubscriptionError(StreamSubscriptionFailure),
}

/// Stream response routed from the domain sink back to a client session.
#[derive(Debug, Clone)]
pub struct StreamClientResponse {
    pub meta: ClientFrameMeta,
    pub response: StreamClientResponseBody,
    /// The `trace_contexts` extension field of an answer to READ.
    pub trace_contexts: Option<Bytes>,
}

impl StreamClientResponse {
    #[must_use]
    pub fn new(meta: ClientFrameMeta, response: StreamClientResponseBody) -> Self {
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

/// Stream notification routed from the domain sink back to a subscribed session.
#[derive(Debug, Clone)]
pub struct StreamClientNotification {
    pub session_id: u64,
    pub route_family: RouteFamily,
    pub subscription_id: u64,
    pub route: Route,
    pub payload: Bytes,
    /// The `trace_context` extension field.
    pub trace_context: Option<Bytes>,
}

impl StreamClientNotification {
    pub fn new(
        session_id: u64,
        route_family: RouteFamily,
        subscription_id: u64,
        route: Route,
        payload: Bytes,
    ) -> Self {
        Self {
            session_id,
            route_family,
            subscription_id,
            route,
            payload,
            trace_context: None,
        }
    }

    #[must_use]
    pub fn with_trace_context(mut self, trace_context: Option<Bytes>) -> Self {
        self.trace_context = trace_context;
        self
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// INTERNAL MESSAGES (Actor-to-actor communication)
// ═══════════════════════════════════════════════════════════════════════════

/// Messages exchanged between `StreamActor` and the `AreaActor`/`RealmActor`
/// watermark trackers.
///
/// These are internal to the stream module and must never appear on the
/// client-facing `StreamMessage` enum or be routed through the public sink.
#[derive(Debug, Clone)]
pub enum StreamCoordinationMessage {
    /// Batch committed notification from `StreamActor` to `AreaActor`
    BatchCommitted(BatchCommitted),
}

/// Explicit persistence choice on Stream COMMIT, shared with KV.
pub use fitz_storage::domains::CommitPersistence as StreamWriteMode;

/// Batch committed notification from `StreamActor` to `AreaActor`
#[derive(Debug, Clone)]
pub struct BatchCommitted {
    pub first_area_offset: u64,
    pub last_area_offset: u64,
    pub first_realm_offset: u64,
    pub last_realm_offset: u64,
    pub first_global_offset: u64,
    pub last_global_offset: u64,
}

// ═══════════════════════════════════════════════════════════════════════════
// RESPONSES
// ═══════════════════════════════════════════════════════════════════════════

/// Response for begin session
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeginSessionResponse {
    pub session_id: u64,
}

/// Response for append to session
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendResponse {
    pub success: bool,
}

/// Response for commit session
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitSessionResponse {
    pub first_resource_offset: u64,
    pub last_resource_offset: u64,
    pub first_area_offset: u64,
    pub last_area_offset: u64,
    pub first_realm_offset: u64,
    pub last_realm_offset: u64,
    pub first_global_offset: u64,
    pub last_global_offset: u64,
    pub batch_size: usize,
    pub ingest_metadata: Option<IngestMetadata>,
    /// The trace context of the first event in the batch that has one.
    #[serde(skip)]
    pub trace_context: Option<Bytes>,
}

/// Cursor for resumable streaming reads
#[derive(Debug, Clone)]
pub struct ReadCursor {
    pub last_resource_offset: u64,
    pub last_area_offset: Option<u64>,
    pub last_realm_offset: Option<u64>,
    pub last_global_offset: Option<u64>,
    pub has_more: bool,
    /// Binds this cursor to the route family, canonical selector, and filter
    /// that produced it (routing-design.md §11.2). A client resuming a
    /// paginated read must echo this back on `Read::cursor_fingerprint`; a
    /// value that does not match the current request's
    /// family/selector/filter is rejected rather than silently read from the
    /// wrong offset space. A response has it only while `has_more` is set.
    pub cursor_fingerprint: Option<u64>,
    /// Exclusive snapshot boundary retained across every continuation. A
    /// response has it only while `has_more` is set.
    pub captured_watermark: Option<u64>,
}

/// Response for read operation (streaming batch)
#[derive(Debug, Clone)]
pub struct ReadResponse {
    pub items: Vec<StreamReadItem>,
    pub cursor: ReadCursor,
}

/// Response for peek operation (last committed record)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeekResponse {
    /// The last committed record, or None if stream is empty
    pub record: Option<StreamRecord>,
}

/// Stream metadata and current state
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamMetadata {
    /// Maximum events per batch
    pub max_batch_events: usize,

    /// Maximum bytes per batch
    pub max_batch_bytes: usize,

    /// TTL in seconds (None = no expiration)
    pub ttl_seconds: Option<u64>,

    /// First currently readable resource offset (None if stream empty)
    pub first_resource_offset: Option<u64>,

    /// Last committed resource offset (None if stream empty)
    pub last_resource_offset: Option<u64>,

    /// Number of currently readable resource records
    pub resource_count: u64,

    /// Area watermark (highest contiguous area offset)
    pub area_watermark: u64,

    /// Realm watermark: the highest visible realm offset, from the realm counter
    pub realm_watermark: u64,
}

/// Response for get metadata operation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GetMetadataResponse {
    pub metadata: StreamMetadata,
}

// ═══════════════════════════════════════════════════════════════════════════
// ERRORS
// ═══════════════════════════════════════════════════════════════════════════

/// Message prefixes that the store and codec layers put on free-text errors
/// so the client error kind can be recovered without a wire dependency.
pub const ERR_STREAM_FILTER_UNSUPPORTED_VERSION: &str = "ERR_STREAM_FILTER_UNSUPPORTED_VERSION";
pub const ERR_STREAM_FILTER_INVALID_PAYLOAD: &str = "ERR_STREAM_FILTER_INVALID_PAYLOAD";
pub const ERR_READ_RESPONSE_TOO_LARGE: &str = "ERR_READ_RESPONSE_TOO_LARGE";
pub const ERR_STREAM_TIMEOUT: &str = "ERR_STREAM_TIMEOUT:";
/// COMMIT on an append session without events.
pub const ERR_EMPTY_BATCH: &str = "empty batch";
/// An APPEND that would take its session over the batch limits.
pub const ERR_BATCH_TOO_LARGE: &str = "batch too large";
/// BEGIN names one resource. LAST has no answer for `*/{area}/{resource}`.
pub const ERR_CONCRETE_ROUTE: &str = "stream append routes require concrete realm/area/resource";
/// Ends the message for a route that uses one of the broker's own names.
pub const ERR_RESERVED_NAME_SUFFIX: &str = " is reserved for internal broker use";
/// Starts the error of a DROP whose route is not a deletion scope.
pub(crate) const ERR_DROP_ROUTE: &str = "invalid DROP route: ";
/// Starts every error of a READ continuation that this broker did not issue
/// for the request.
const ERR_CURSOR_PREFIX: &str = "ERR_CURSOR_";
/// `GET_METADATA` accepts a concrete route or an area/realm pattern only.
pub const ERR_METADATA_ROUTE_SHAPE: &str =
    "stream metadata route must be concrete, {realm}/{area}/*, or {realm}/*/* (or {realm}/**)";

/// The client-visible condition behind a Stream error. The wire codec maps
/// each kind to its numeric code; the domain never deals in numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamClientErrorKind {
    /// Route shape, scheme, or route family mismatch.
    InvalidRoute,
    ConcurrencyConflict,
    SessionAlreadyActive,
    SessionNotFound,
    InvalidReadBound,
    ResourceNotFound,
    FilterUnsupportedVersion,
    FilterInvalidPayload,
    InvalidSubscriptionPattern,
    ReadResponseTooLarge,
    WriteCountMismatch,
    BadRequest,
    /// Any failure the domain cannot attribute to a client condition. It is
    /// fatal for the request and says nothing about whether it took effect.
    Backend,
    /// Accepted storage operation reached its deadline with an indeterminate effect.
    Timeout,
}

/// A Stream error as the client will see it: a typed kind plus the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamClientError {
    pub kind: StreamClientErrorKind,
    pub message: String,
}

impl StreamClientError {
    pub fn new(kind: StreamClientErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn backend(message: impl Into<String>) -> Self {
        Self::new(StreamClientErrorKind::Backend, message)
    }

    /// The error for a request that could not be read. It never reached
    /// storage, so it is a bad request unless its message says more.
    #[must_use]
    pub fn unreadable_request(message: String) -> Self {
        let mut error = Self::from_message(message);
        if error.kind == StreamClientErrorKind::Backend {
            error.kind = StreamClientErrorKind::BadRequest;
        }
        error
    }

    /// Recover the kind from a free-text domain error. Stream internals still
    /// report some conditions as strings; this is the one place that reads
    /// them, and `should_classify_every_known_stream_error_message` pins each
    /// wording so a reword fails a test instead of silently becoming
    /// `Backend`.
    #[must_use]
    pub fn from_message(message: String) -> Self {
        let kind = classify_stream_error_message(&message);
        Self { kind, message }
    }
}

fn classify_stream_error_message(message: &str) -> StreamClientErrorKind {
    use StreamClientErrorKind as Kind;

    if message.starts_with(ERR_STREAM_FILTER_UNSUPPORTED_VERSION) {
        return Kind::FilterUnsupportedVersion;
    }
    if message.starts_with(ERR_STREAM_FILTER_INVALID_PAYLOAD) {
        return Kind::FilterInvalidPayload;
    }
    if message.starts_with(ERR_READ_RESPONSE_TOO_LARGE) {
        return Kind::ReadResponseTooLarge;
    }
    if message.starts_with(ERR_STREAM_TIMEOUT) {
        return Kind::Timeout;
    }

    if let Some(error) = super::store::StreamStoreError::from_store_message(message) {
        return error.client_kind();
    }

    match message {
        "session already active" => Kind::SessionAlreadyActive,
        "session not found" => Kind::SessionNotFound,
        "concurrency conflict" => Kind::ConcurrencyConflict,
        "resource not found" => Kind::ResourceNotFound,
        "route family mismatch" | ERR_METADATA_ROUTE_SHAPE | ERR_CONCRETE_ROUTE => {
            Kind::InvalidRoute
        }
        message if message.ends_with(ERR_RESERVED_NAME_SUFFIX) => Kind::InvalidRoute,
        message if message.starts_with(ERR_DROP_ROUTE) => Kind::InvalidRoute,
        "empty pattern" | super::route_grammar::STREAM_ROUTE_SHAPE_ERROR => {
            Kind::InvalidSubscriptionPattern
        }
        "event too large" | ERR_EMPTY_BATCH | ERR_BATCH_TOO_LARGE => Kind::BadRequest,
        message if message.starts_with(ERR_CURSOR_PREFIX) => Kind::BadRequest,
        message if message.starts_with("invalid read ") || message.starts_with("read bound ") => {
            Kind::InvalidReadBound
        }
        message if message.starts_with("subscription pattern ") => Kind::InvalidSubscriptionPattern,
        _ => Kind::Backend,
    }
}

impl From<String> for StreamClientError {
    fn from(message: String) -> Self {
        Self::from_message(message)
    }
}

impl From<&str> for StreamClientError {
    fn from(message: &str) -> Self {
        Self::from_message(message.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_match_discriminator_when_all_clauses_match() {
        // Arrange
        let filter = StreamFilterSet {
            clauses: vec![
                StreamFilterClause::StartsWith("proj.".to_string()),
                StreamFilterClause::NotEquals("proj.skip".to_string()),
                StreamFilterClause::AnyOf(vec!["proj.alpha".to_string(), "proj.beta".to_string()]),
            ],
        };

        // Act
        let result = filter.matches(Some("proj.alpha"));

        // Assert
        assert!(result);
    }

    #[test]
    fn should_reject_discriminator_when_any_clause_fails() {
        // Arrange
        let filter = StreamFilterSet {
            clauses: vec![StreamFilterClause::StartsWith("proj.".to_string())],
        };

        // Act
        let result = filter.matches(Some("audit.alpha"));

        // Assert
        assert!(!result);
    }

    #[test]
    fn should_roundtrip_stream_filter_set_codec() {
        // Arrange
        let filter = StreamFilterSet {
            clauses: vec![
                StreamFilterClause::Equals("alpha".to_string()),
                StreamFilterClause::NotEquals("beta".to_string()),
                StreamFilterClause::StartsWith("proj.".to_string()),
                StreamFilterClause::AnyOf(vec!["one".to_string(), "two".to_string()]),
            ],
        };

        // Act
        let encoded = filter.encode();
        let decoded = StreamFilterSet::try_decode(&encoded).expect("decode stream filter");

        // Assert
        assert_eq!(decoded, filter);
    }

    #[test]
    fn should_reject_stream_filter_set_with_wrong_marker() {
        // Arrange
        let encoded = vec![0, 0, 0, 0];

        // Act
        let result = StreamFilterSet::try_decode(&encoded);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn should_reject_stream_filter_set_given_impossible_clause_count() {
        // Arrange
        let mut payload_encoder = PayloadEncoder::new();
        payload_encoder.put_u8(StreamFilterSet::VERSION_MARKER[0]);
        payload_encoder.put_u8(StreamFilterSet::VERSION_MARKER[1]);
        payload_encoder.put_u32(u32::MAX);
        let encoded_payload = payload_encoder.finish();

        // Act
        let result = StreamFilterSet::try_decode(&encoded_payload);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn should_reject_stream_filter_any_of_given_impossible_value_count() {
        // Arrange
        let mut payload_encoder = PayloadEncoder::new();
        payload_encoder.put_u8(StreamFilterSet::VERSION_MARKER[0]);
        payload_encoder.put_u8(StreamFilterSet::VERSION_MARKER[1]);
        payload_encoder.put_u32(1);
        payload_encoder.put_u8(3);
        payload_encoder.put_u32(u32::MAX);
        let encoded_payload = payload_encoder.finish();

        // Act
        let result = StreamFilterSet::try_decode(&encoded_payload);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn should_classify_every_known_stream_error_message() {
        // Arrange
        use StreamClientErrorKind as Kind;
        let cases = [
            ("session already active", Kind::SessionAlreadyActive),
            ("session not found", Kind::SessionNotFound),
            ("concurrency conflict", Kind::ConcurrencyConflict),
            ("ERR_CONCURRENCY_CONFLICT", Kind::ConcurrencyConflict),
            ("ERR_STREAM_DROPPED", Kind::ConcurrencyConflict),
            ("resource not found", Kind::ResourceNotFound),
            ("empty pattern", Kind::InvalidSubscriptionPattern),
            ("event too large", Kind::BadRequest),
            (ERR_EMPTY_BATCH, Kind::BadRequest),
            (ERR_BATCH_TOO_LARGE, Kind::BadRequest),
            ("ERR_CURSOR_UNSUPPORTED: any detail", Kind::BadRequest),
            ("ERR_CURSOR_WATERMARK_INVALID: any detail", Kind::BadRequest),
            ("ERR_CURSOR_SELECTOR_MISMATCH: any detail", Kind::BadRequest),
            ("invalid DROP route: any detail", Kind::InvalidRoute),
            ("write stall while flushing batch too large", Kind::Backend),
            (ERR_CONCRETE_ROUTE, Kind::InvalidRoute),
            (
                crate::domain::route_grammar::STREAM_ROUTE_SHAPE_ERROR,
                Kind::InvalidSubscriptionPattern,
            ),
            (
                "area '$fitz' is reserved for internal broker use",
                Kind::InvalidRoute,
            ),
            (ERR_METADATA_ROUTE_SHAPE, Kind::InvalidRoute),
            ("invalid read limit 0", Kind::InvalidReadBound),
            ("read bound exceeds watermark", Kind::InvalidReadBound),
            (
                "subscription pattern must use stream://",
                Kind::InvalidSubscriptionPattern,
            ),
            (
                "ERR_STREAM_FILTER_UNSUPPORTED_VERSION: missing marker",
                Kind::FilterUnsupportedVersion,
            ),
            (
                "ERR_STREAM_FILTER_INVALID_PAYLOAD: truncated",
                Kind::FilterInvalidPayload,
            ),
            (
                "ERR_READ_RESPONSE_TOO_LARGE: record at offset 0",
                Kind::ReadResponseTooLarge,
            ),
            ("ERR_STREAM_TIMEOUT: midge commit timed out", Kind::Timeout),
            (
                "backend concurrency conflict diagnostic unavailable",
                Kind::Backend,
            ),
            (
                "backend ERR_STREAM_DROPPED diagnostic unavailable",
                Kind::Backend,
            ),
            ("route family mismatch", Kind::InvalidRoute),
        ];

        // Act
        let kinds = cases
            .iter()
            .map(|(message, _)| StreamClientError::from((*message).to_owned()).kind)
            .collect::<Vec<_>>();

        // Assert
        let expected = cases.iter().map(|(_, kind)| *kind).collect::<Vec<_>>();
        assert_eq!(kinds, expected);
    }

    #[test]
    fn should_keep_message_verbatim_when_classifying() {
        // Arrange
        let message = "ERR_READ_RESPONSE_TOO_LARGE: record at offset 7 is 70000 bytes";

        // Act
        let error = StreamClientError::from(message);

        // Assert
        assert_eq!(error.message, message);
        assert_eq!(error.kind, StreamClientErrorKind::ReadResponseTooLarge);
    }
}
