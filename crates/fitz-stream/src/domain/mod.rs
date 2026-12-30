//! Stream domain: durable append-only event logs with store-authoritative
//! commit-time sequencing.
//!
//! # Architecture
//!
//! - **`StreamActor`** (`actor`): warm per-resource append-session owner for the
//!   current broker process
//! - **`StreamStore`** (`store`): durable authority for committed resource,
//!   area, and realm ordering
//! - **`StreamDomain`** (`sink`): enforces live session ownership before
//!   forwarding append-session operations to the stream runtime
//!
//! # Ordering
//!
//! 1. **Resource ordering**: strict sequential offsets within one resource stream
//! 2. **Area ordering**: global ordering across resources in an area
//! 3. **Realm ordering**: global ordering across areas in a realm
//!
//! Area and realm ordering follow commit order, not begin order.
//!
//! # Semantics
//!
//! - **Durable committed events**: committed events and offsets survive restart until explicit DROP
//! - **Ephemeral append sessions**: one active append session per resource,
//!   lost on disconnect cleanup or broker restart
//! - **Optimistic concurrency**: caller provides `expected_offset` on each append for conflict detection
//! - **Client-managed resume**: `ReadCursor` is response metadata only, not a durable broker cursor
//! - **Watermark-gated reads**: area and realm reads stop at committed watermarks
//!
//! # Route Format
//!
//! `stream://{realm}/{area}/{resource}`
//!
//! Examples:
//! - `stream://acme/orders/checkout`
//! - `stream://acme/orders/*` (reads and subscriptions)
//! - `stream://acme/*/*` (reads and subscriptions)

pub(crate) mod actor;
pub mod constants;
mod drop_scope;
mod filter_codec;
pub mod metrics;
pub(crate) mod prepared_filter;
pub mod protocol;
pub mod route_grammar;
mod sink;
pub use sink::StreamDomain;
pub use sink::StreamSinkInitError;
pub use sink::StreamStorageWriteOptions;

/// Admin read port: request types for operator Stream inspection.
pub mod admin {
    pub use super::sink::AdminStreamReadRequest;
    pub use super::store::{
        StreamCatalogPage, StreamCatalogPosition, StreamInventoryEntry, StreamInventoryPage,
        StreamInventoryScope,
    };

    /// Every committed Stream resource has a metadata row under these keys.
    pub const STORED_NAME_KEYS: fitz_storage::storage::name_scan::NameKeys =
        fitz_storage::storage::name_scan::NameKeys {
            domain: fitz_storage::utils::storage_key::DomainKeyspace::Stream,
            marker: Some(super::storage::KeyPrefix::ResourceMeta as u8),
        };
}
pub(crate) mod storage;
pub(crate) mod store;

mod area_actor;
mod realm_actor;
mod watermark_notification;

pub(crate) use actor::StreamActor;
pub use constants::{
    INTERNAL_AREA_SEGMENT, INTERNAL_REALM_SEGMENT, MAX_POSTING_ENTRIES_EXAMINED,
    MAX_POSTING_FRAGMENTS_FETCHED, MAX_READ_ITEMS, MAX_WATERMARK_COORDINATORS, NOTICE_DEBOUNCE_MS,
};
pub use drop_scope::{StreamDropScope, StreamDropTarget};
pub(crate) use metrics::StreamMetrics;
pub use protocol::StreamWriteMode;
pub use protocol::{
    AppendResponse, GetMetadataResponse, ReadResponse, StreamClientError, StreamClientErrorKind,
    StreamClientFrame, StreamClientNotification, StreamClientRequest, StreamClientResponse,
    StreamClientResponseBody, StreamDiscriminator, StreamDropRequest, StreamFilterClause,
    StreamFilterSet, StreamFilteredReason, StreamMessage, StreamMetadata, StreamReadItem,
    StreamRecord, StreamSubscriptionFailure,
};
pub use route_grammar::canonical_auth_route;
pub use store::StreamStorageLayout;
pub(crate) use store::StreamStore;

pub use sink::{StreamReadFilterLimits, StreamRuntimeLimits, StreamSubscriptionLimits};

#[doc(hidden)]
pub use store::StreamDomainStorage;
