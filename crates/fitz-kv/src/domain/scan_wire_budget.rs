//! Wire-size budgets for KV read responses.
//!
//! One response must fit the negotiated message size. A SCAN page has a second
//! bound: the client continues by sending the last key back, so a page may only
//! promise more rows when that key fits a follow-up request.

use super::{KvResourceScope, ScanQuery};

/// A scan response's non-item bytes, exactly as `encode_response` writes them:
/// the status flag (1), the item count (4), and the `has_more` marker (1).
///
/// Exact rather than generous on purpose: over-charging refuses pairs that the
/// client could have received. Tests check these constants against the encoder.
const KV_SCAN_ENVELOPE_OVERHEAD_BYTES: usize = 6;

/// One encoded pair's fixed parts: the `u32` length prefixes on key and value.
const KV_SCAN_ITEM_FIXED_OVERHEAD_BYTES: usize = 8;

/// A continuing SCAN request's bytes besides its route, keys, and limit: the
/// transaction id (8), the route and start key lengths (4 each), the three
/// presence flags (1 each), and the options (1).
const KV_SCAN_REQUEST_FIXED_BYTES: usize = 20;

/// Largest payload that fits one message of the negotiated size.
#[must_use]
pub(crate) const fn payload_limit(max_message_bytes: usize) -> usize {
    max_message_bytes.saturating_sub(fitz_core::protocol::wire2::header::HEADER_LEN)
}

/// Wire sizes that bound one SCAN page.
pub(crate) struct KvScanBudget {
    /// Total encoded size of the page's pairs.
    pub(crate) pairs: usize,
    /// Longest key that a request for the next page can carry.
    pub(crate) resume_key: usize,
}

impl KvScanBudget {
    #[must_use]
    pub(crate) fn new(
        max_message_bytes: usize,
        scope: &KvResourceScope,
        query: &ScanQuery,
    ) -> Self {
        let payload = payload_limit(max_message_bytes);
        let route = "kv://".len()
            + scope.realm.len()
            + "/".len()
            + scope.area.len()
            + "/".len()
            + scope.resource.len();
        let end = query.end.as_ref().map_or(0, |end| 4 + end.len());
        let limit = query.limit.map_or(0, |_| 4);
        Self {
            pairs: payload.saturating_sub(KV_SCAN_ENVELOPE_OVERHEAD_BYTES),
            resume_key: payload.saturating_sub(KV_SCAN_REQUEST_FIXED_BYTES + route + end + limit),
        }
    }
}

/// Encoded size of one scan pair.
#[must_use]
pub(crate) fn kv_scan_item_wire_bytes(key_len: usize, value_len: usize) -> usize {
    KV_SCAN_ITEM_FIXED_OVERHEAD_BYTES
        .saturating_add(key_len)
        .saturating_add(value_len)
}

#[cfg(test)]
#[path = "tests/scan_wire_budget.rs"]
mod tests;
