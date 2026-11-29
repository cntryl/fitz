// LAYER: RUNTIME
//! Client frame metadata passed through the synchronous runtime.
//!
//! Protocol codecs at the transport edge map wire-specific frame structures
//! into this small runtime-owned shape before routing into domain sinks.

use crate::runtime::routing::RouteFamily;
use bytes::Bytes;
use std::num::NonZeroU64;

/// Logical client channel carried with a routed client frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientChannel {
    Control,
    Pub,
    Sub,
    Rpc,
    Lease,
    Internal,
}

/// Runtime-owned metadata for one client frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientFrameMeta {
    pub session_id: u64,
    pub channel: ClientChannel,
    pub message_type: u16,
    pub route_family: RouteFamily,
    /// Client-generated identifier labelling the request this metadata belongs
    /// to, when the client opted in. Copied onto the response by every domain,
    /// including deferred replies such as a parked Queue reserve, so a response
    /// stays attributable to its caller no matter how late it is emitted.
    pub correlation: Option<NonZeroU64>,
    /// The client set `ACK_REQUESTED` in the message header. Notice PUBLISH
    /// answers with the common envelope when this is set; every other verb
    /// answers regardless and ignores it.
    pub ack_requested: bool,
    /// Marks a terminal frame in a correlated response sequence.
    pub response_final: bool,
    /// The payload contains a Wire 3 core-length prefix and extension fields.
    pub extensions_present: bool,
    /// The client negotiated the next-sequence field in Stream SUBSCRIBE replies.
    pub stream_gap_seq: bool,
}

impl ClientFrameMeta {
    /// Uncorrelated by default; see [`Self::with_correlation`].
    #[must_use]
    pub fn new(
        session_id: u64,
        channel: ClientChannel,
        message_type: u16,
        route_family: RouteFamily,
    ) -> Self {
        Self {
            session_id,
            channel,
            message_type,
            route_family,
            correlation: None,
            ack_requested: false,
            response_final: true,
            extensions_present: false,
            stream_gap_seq: false,
        }
    }

    /// Label this frame with the client-generated correlation it answers.
    #[must_use]
    pub fn with_correlation(mut self, correlation: Option<NonZeroU64>) -> Self {
        self.correlation = correlation;
        self
    }

    /// Record whether the client asked for an acknowledgement.
    #[must_use]
    pub fn with_ack_requested(mut self, ack_requested: bool) -> Self {
        self.ack_requested = ack_requested;
        self
    }

    #[must_use]
    pub fn with_response_final(mut self, response_final: bool) -> Self {
        self.response_final = response_final;
        self
    }

    #[must_use]
    pub fn with_extensions_present(mut self, extensions_present: bool) -> Self {
        self.extensions_present = extensions_present;
        self
    }

    #[must_use]
    pub fn with_stream_gap_seq(mut self, stream_gap_seq: bool) -> Self {
        self.stream_gap_seq = stream_gap_seq;
        self
    }
}

/// Already-encoded payload plus runtime client frame metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedClientFrame {
    pub meta: ClientFrameMeta,
    pub payload: Bytes,
}

impl EncodedClientFrame {
    pub fn new(meta: ClientFrameMeta, payload: Bytes) -> Self {
        Self { meta, payload }
    }
}

/// Internal request to stop a session through its transport lifecycle.
///
/// This is an in-process control payload, never a client wire message.
#[derive(Debug, Clone, Copy)]
pub struct SessionCloseRequest {
    pub reason: &'static str,
}
