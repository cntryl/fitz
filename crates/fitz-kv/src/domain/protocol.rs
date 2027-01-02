//! KV domain protocol: messages, responses, and error types
//!
//! The KV domain is a thin wrapper over Midge transactions, providing:
//! - Transaction-scoped KV operations
//! - Resource (table) isolation
//! - Explicit `RouteFamily` → `ColumnFamily` mapping

use super::KvDropScope;
use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::ClientFrameMeta;
use fitz_storage::domains::CommitPersistence;
use serde::{Deserialize, Serialize};

pub(crate) const MAX_GET_BATCH_ITEMS: usize = 1_024;

/// Complete namespace and storage scope for one KV resource.
///
/// `route_family` is broker-internal isolation. `realm`, `area`, and `resource`
/// are the independently supplied application-visible route components.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KvResourceScope {
    pub route_family: RouteFamily,
    pub realm: String,
    pub area: String,
    pub resource: String,
}

impl KvResourceScope {
    #[must_use]
    pub fn new(
        route_family: RouteFamily,
        realm: impl Into<String>,
        area: impl Into<String>,
        resource: impl Into<String>,
    ) -> Self {
        Self {
            route_family,
            realm: realm.into(),
            area: area.into(),
            resource: resource.into(),
        }
    }
}

/// A standalone family-coordinated namespace deletion.
#[derive(Debug, Clone)]
pub struct KvDropRequest {
    pub scope: KvDropScope,
    pub persistence: CommitPersistence,
}

/// Resource-scoped transaction operations handled by the session actor.
#[derive(Debug, Clone)]
pub enum KvMessage {
    /// Read multiple resource keys from one family snapshot.
    GetBatch {
        route_family: RouteFamily,
        items: Vec<KvGetBatchRequestItem>,
    },
    /// Begin a transaction bound to a resource (table)
    Begin {
        scope: KvResourceScope,
        mode: TxMode,
    },

    /// Commit using an explicit Buffered or Sync persistence choice.
    Commit {
        tx_id: u64,
        scope: KvResourceScope,
        persistence: CommitPersistence,
    },

    /// Rollback a transaction by ID
    Rollback { tx_id: u64, scope: KvResourceScope },

    /// Get a value by key (requires active tx)
    Get {
        tx_id: u64,
        scope: KvResourceScope,
        key: Bytes,
    },

    /// Put (upsert) a key-value pair (requires active tx)
    Put {
        tx_id: u64,
        scope: KvResourceScope,
        key: Bytes,
        value: Bytes,
    },

    /// Insert a key-value pair, failing if key exists (requires active tx)
    Insert {
        tx_id: u64,
        scope: KvResourceScope,
        key: Bytes,
        value: Bytes,
    },

    /// Delete a key (requires active tx)
    Delete {
        tx_id: u64,
        scope: KvResourceScope,
        key: Bytes,
    },

    /// Delete a range of keys [start, end) (requires active tx)
    DeleteRange {
        tx_id: u64,
        scope: KvResourceScope,
        start: Bytes,
        end: Bytes,
    },

    /// Scan a range of keys (requires active tx)
    Scan {
        tx_id: u64,
        scope: KvResourceScope,
        query: ScanQuery,
    },
}

impl KvMessage {
    /// The transaction this request continues. `BEGIN` and `GET_BATCH` have none.
    #[must_use]
    pub(crate) const fn tx_id(&self) -> Option<u64> {
        match self {
            Self::Begin { .. } | Self::GetBatch { .. } => None,
            Self::Commit { tx_id, .. }
            | Self::Rollback { tx_id, .. }
            | Self::Get { tx_id, .. }
            | Self::Put { tx_id, .. }
            | Self::Insert { tx_id, .. }
            | Self::Delete { tx_id, .. }
            | Self::DeleteRange { tx_id, .. }
            | Self::Scan { tx_id, .. } => Some(*tx_id),
        }
    }

    #[must_use]
    pub fn scope(&self) -> &KvResourceScope {
        match self {
            Self::Begin { scope, .. }
            | Self::Commit { scope, .. }
            | Self::Rollback { scope, .. }
            | Self::Get { scope, .. }
            | Self::Put { scope, .. }
            | Self::Insert { scope, .. }
            | Self::Delete { scope, .. }
            | Self::DeleteRange { scope, .. }
            | Self::Scan { scope, .. } => scope,
            Self::GetBatch { items, .. } => &items[0].scope,
        }
    }

    #[must_use]
    pub const fn route_family(&self) -> RouteFamily {
        match self {
            Self::GetBatch { route_family, .. } => *route_family,
            Self::Begin { scope, .. }
            | Self::Commit { scope, .. }
            | Self::Rollback { scope, .. }
            | Self::Get { scope, .. }
            | Self::Put { scope, .. }
            | Self::Insert { scope, .. }
            | Self::Delete { scope, .. }
            | Self::DeleteRange { scope, .. }
            | Self::Scan { scope, .. } => scope.route_family,
        }
    }
}

/// One resource key in a family-scoped batch read.
#[derive(Debug, Clone)]
pub struct KvGetBatchRequestItem {
    pub scope: KvResourceScope,
    pub key: Bytes,
}

/// One ordered result from a batch read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvGetBatchResultItem {
    pub found: bool,
    pub value: Option<Bytes>,
}

#[cfg(test)]
#[path = "tests/protocol.rs"]
mod tests;

/// KV watch messages handled by `KvDomain` before actor dispatch.
#[derive(Debug, Clone)]
pub enum KvSubscriptionMessage {
    Subscribe {
        family_id: RouteFamily,
        pattern: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
    Unsubscribe {
        family_id: RouteFamily,
        pattern: Route,
        session_id: u64,
        subscriber: RouteAddress,
    },
}

/// Parsed client request delivered to the KV domain sink.
#[derive(Debug, Clone)]
pub struct KvClientRequest {
    pub meta: ClientFrameMeta,
    pub frame: Result<KvClientFrame, KvError>,
    /// When the broker received the request. Time that it then waits in the
    /// broker does not make its transaction idle.
    pub received_at: std::time::Instant,
    pub(crate) expected_write_count: Option<u64>,
}

impl KvClientRequest {
    #[must_use]
    pub fn new(
        meta: ClientFrameMeta,
        frame: Result<KvClientFrame, KvError>,
        received_at: std::time::Instant,
    ) -> Self {
        Self {
            meta,
            frame,
            received_at,
            expected_write_count: None,
        }
    }

    pub(crate) fn with_expected_write_count(mut self, count: Option<u64>) -> Self {
        self.expected_write_count = count;
        self
    }
}

/// KV request classified after wire parsing.
#[derive(Debug, Clone)]
pub enum KvClientFrame {
    Op(KvMessage),
    Sub(KvSubscriptionMessage),
    Drop(KvDropRequest),
}

impl KvClientFrame {
    #[must_use]
    pub const fn route_family(&self) -> RouteFamily {
        match self {
            Self::Op(message) => message.route_family(),
            Self::Sub(
                KvSubscriptionMessage::Subscribe { family_id, .. }
                | KvSubscriptionMessage::Unsubscribe { family_id, .. },
            ) => *family_id,
            Self::Drop(request) => request.scope.route_family,
        }
    }
}

/// Typed KV response to be encoded at the transport edge.
#[derive(Debug, Clone)]
pub struct KvClientResponse {
    pub meta: ClientFrameMeta,
    pub response: KvResponse,
}

impl KvClientResponse {
    #[must_use]
    pub fn new(meta: ClientFrameMeta, response: KvResponse) -> Self {
        Self { meta, response }
    }
}

/// Typed KV watch notification to be encoded at the transport edge.
#[derive(Debug, Clone)]
pub struct KvClientNotification {
    pub session_id: u64,
    pub route_family: RouteFamily,
    pub subscription_id: u64,
    pub route: Route,
    pub notification: KvNotification,
}

impl KvClientNotification {
    #[must_use]
    pub fn new(
        session_id: u64,
        route_family: RouteFamily,
        subscription_id: u64,
        route: Route,
        notification: KvNotification,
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

/// Lightweight change notification for committed KV mutations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvNotification {
    pub mutation_count: u64,
}

/// Transaction mode
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxMode {
    /// Read-only transaction
    ReadOnly,
    /// Read-write transaction
    ReadWrite,
}

/// Scan query parameters
#[derive(Debug, Clone)]
pub struct ScanQuery {
    /// Start key (inclusive), None = from beginning
    pub start: Option<Bytes>,
    /// End key (exclusive), None = to end
    pub end: Option<Bytes>,
    /// Maximum number of items to return
    pub limit: Option<usize>,
    /// Reverse scan order
    pub reverse: bool,
    /// Treat `start` as exclusive rather than inclusive.
    ///
    /// Continuation needs this. A page bounded by the response byte budget can
    /// hold a single pair, and resuming from an inclusive `start` then returns
    /// that same pair forever - the scan never advances and later keys are
    /// unreachable. Resuming exclusively guarantees progress in both
    /// directions. Bit 1 of the SCAN options byte on the wire.
    pub start_exclusive: bool,
}

/// KV operation response
#[derive(Debug, Clone)]
pub enum KvResponse {
    /// Standalone scoped deletion committed successfully.
    DropOk,
    /// Transaction began successfully with server-assigned ID
    BeginOk { tx_id: u64 },

    /// KV watch registered successfully.
    SubscribeOk { subscription_id: u64 },

    /// KV watch removed successfully.
    UnsubscribeOk,

    /// Transaction committed successfully
    CommitOk,

    /// Transaction rolled back successfully
    RollbackOk,

    /// Get result
    GetResult { found: bool, value: Option<Bytes> },

    /// Put succeeded
    PutOk,

    /// Insert succeeded
    InsertOk,

    /// Delete succeeded
    DeleteOk,

    /// Delete range succeeded
    DeleteRangeOk,

    /// Scan results
    ScanResult { items: Vec<KvPair>, has_more: bool },

    /// Results returned in request order from a single family snapshot.
    GetBatchResult { items: Vec<KvGetBatchResultItem> },

    /// Error occurred
    Error { error: KvError },
}

/// Key-value pair
#[derive(Debug, Clone)]
pub struct KvPair {
    pub key: Bytes,
    pub value: Bytes,
}

/// KV domain errors
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvError {
    /// Invalid route format or missing required fields
    InvalidRoute(String),

    /// Invalid request parameters
    InvalidRequest(String),

    /// Invalid exact or wildcard KV subscription pattern.
    InvalidSubscriptionPattern(String),

    /// Per-session wildcard subscription limit reached.
    SubscriptionLimit,

    /// Realm validation failed
    InvalidRealm,

    /// `RouteFamily` is invalid (for example, `id=0` maps to the default CF)
    InvalidRouteFamily,

    /// Realm mismatch (transaction bound to different realm)
    RealmMismatch,

    /// Resource (table) not found or CF mapping failed
    UnknownResource(String),

    /// Invalid or unknown transaction ID
    InvalidTxId,

    /// Operation requires an active transaction
    NoActiveTx,

    /// Operation targets different resource than the active transaction
    TxScopeViolation { expected: String, actual: String },

    /// Key not found (if applicable for operation)
    NotFound,

    /// Key already exists (insert conflict)
    AlreadyExists,

    /// A mutation was attempted in a read-only transaction.
    ReadOnlyWrite,

    /// COMMIT left the transaction open because the accepted write count differed.
    WriteCountMismatch { expected: u64, accepted: u64 },

    /// Transaction conflict or abort (retryable)
    Conflict(String),

    /// COMMIT ended the transaction before any of it was submitted. The client
    /// can repeat the whole transaction.
    Aborted(String),

    /// The broker cannot take this request yet. Nothing was applied.
    Busy(String),

    /// Backend storage unavailable
    BackendUnavailable(String),

    /// An accepted storage operation exceeded its deadline.
    Timeout(String),

    /// Backend storage error
    BackendError(String),

    /// A write reached storage and then failed like this. It may have been
    /// applied, or may still be applied later.
    OutcomeUnknown(Box<KvError>),

    /// One stored row alone cannot fit the negotiated message size.
    ReadResponseTooLarge,
}

impl std::fmt::Display for KvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KvError::InvalidRoute(msg) => write!(f, "Invalid route: {msg}"),
            KvError::InvalidRequest(msg) => write!(f, "Invalid request: {msg}"),
            KvError::InvalidSubscriptionPattern(msg) => {
                write!(f, "Invalid subscription pattern: {msg}")
            }
            KvError::SubscriptionLimit => write!(f, "Subscription registration limit exceeded"),
            KvError::InvalidRealm => write!(f, "Invalid realm"),
            KvError::InvalidRouteFamily => {
                write!(f, "Invalid route family (cannot be zero)")
            }
            KvError::RealmMismatch => write!(f, "Realm mismatch"),
            KvError::UnknownResource(res) => write!(f, "Unknown resource: {res}"),
            KvError::InvalidTxId => write!(f, "Invalid or unknown transaction ID"),
            KvError::NoActiveTx => write!(f, "No active transaction"),
            KvError::TxScopeViolation { expected, actual } => {
                write!(
                    f,
                    "Transaction scope violation: expected resource '{expected}', got '{actual}'"
                )
            }
            KvError::NotFound => write!(f, "Key not found"),
            KvError::AlreadyExists => write!(f, "Key already exists"),
            KvError::ReadOnlyWrite => write!(f, "Cannot write in read-only transaction"),
            KvError::Conflict(msg) => write!(f, "Transaction conflict: {msg}"),
            KvError::Aborted(msg) => write!(f, "Transaction not applied: {msg}"),
            KvError::Busy(msg) => write!(f, "Not applied, try again later: {msg}"),
            KvError::BackendUnavailable(msg) => write!(f, "Backend unavailable: {msg}"),
            KvError::Timeout(msg) => write!(f, "Backend operation timed out: {msg}"),
            KvError::BackendError(msg) => write!(f, "Backend error: {msg}"),
            KvError::OutcomeUnknown(error) => error.fmt(f),
            KvError::WriteCountMismatch { expected, accepted } => {
                write!(
                    f,
                    "COMMIT expected {expected} writes but accepted {accepted}"
                )
            }
            KvError::ReadResponseTooLarge => {
                write!(f, "KV row does not fit the negotiated message size")
            }
        }
    }
}

impl std::error::Error for KvError {}

impl KvError {
    /// This failure as the end of a transaction. [`Self::Busy`] would tell the
    /// client to repeat only the request.
    #[must_use]
    pub(crate) fn aborted(self) -> Self {
        match self {
            Self::Busy(reason) => Self::Aborted(reason),
            other => other,
        }
    }
}

/// A payload that does not decode is a malformed request, whatever its route.
impl From<String> for KvError {
    fn from(reason: String) -> Self {
        Self::InvalidRequest(reason)
    }
}
