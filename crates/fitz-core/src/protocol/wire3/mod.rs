//! Wire format 3 protocol surface.
//!
//! Wire 3 retains the released fixed header, message registry, correlation
//! rules, and core payload layouts. The new extension envelope is opt-in per
//! message through header flag bit 2.

pub mod extensions;
pub mod header;

/// The only wire generation accepted by this broker build.
pub const WIRE_VERSION: u16 = 3;

/// Per-publish queue TTL in hours, carried by the ENQUEUE extension.
pub const QUEUE_MESSAGE_TTL_CAPABILITY_ID: u32 = 1;
/// Relinquish a queue reservation, with an optional visibility delay.
pub const QUEUE_NACK_CAPABILITY_ID: u32 = 2;
/// Read a batch of KV keys across resources in the session's family.
pub const KV_GET_BATCH_CAPABILITY_ID: u32 = 3;
/// Include a selector's next notification sequence in the Stream SUBSCRIBE reply.
pub const STREAM_GAP_SEQUENCE_CAPABILITY_ID: u32 = 4;
/// Carry W3C trace context on requests and live deliveries.
pub const TRACE_CONTEXT_CAPABILITY_ID: u32 = 5;
/// Check the number of writes accepted by a KV or Stream COMMIT.
pub const COMMIT_WRITE_COUNT_CAPABILITY_ID: u32 = 6;
/// Register and reuse session-local Stream READ filters.
pub const STREAM_READ_FILTER_CAPABILITY_ID: u32 = 7;
pub const BROKER_CAPABILITY_IDS: &[u32] = &[
    QUEUE_MESSAGE_TTL_CAPABILITY_ID,
    QUEUE_NACK_CAPABILITY_ID,
    KV_GET_BATCH_CAPABILITY_ID,
    STREAM_GAP_SEQUENCE_CAPABILITY_ID,
    TRACE_CONTEXT_CAPABILITY_ID,
    COMMIT_WRITE_COUNT_CAPABILITY_ID,
    STREAM_READ_FILTER_CAPABILITY_ID,
];

/// Legacy capability bit fields remain zero; Wire 3 capabilities use stable
/// numeric IDs in the CONNECT and HELLO extension field registry.
pub const BROKER_CAPABILITIES: u32 = 0;

pub mod control {
    pub use crate::protocol::wire2::control::*;
}

pub mod catalog {
    pub use crate::protocol::wire2::catalog::*;
}

pub mod envelope {
    pub use crate::protocol::wire2::envelope::*;
}

pub mod handshake {
    pub use crate::protocol::wire2::handshake::*;
}
