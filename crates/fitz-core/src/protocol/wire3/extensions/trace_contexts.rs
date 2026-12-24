//! The `trace_contexts` field of an answer that holds stored messages or events.

use super::{CORE_LENGTH_LEN, EXTENSION_HEADER_LEN};
use bytes::Bytes;

/// `trace_contexts` on a Queue RESERVE and on a Stream READ response.
pub const TRACE_CONTEXTS_FIELD_ID: u16 = 1;

const COUNT_LEN: usize = 4;
const INDEX_LEN: usize = 4;

/// Builds `[u32 count]` and then `[u32 item index][trace_context]` for each
/// item that has one, in the space that the answer leaves free.
///
/// The answer itself never depends on this field: what does not fit is left
/// out.
#[derive(Debug)]
pub struct TraceContextList {
    value: Vec<u8>,
    count: u32,
    limit: usize,
}

impl TraceContextList {
    /// A list for an answer with `core_len` core bytes, whose complete payload
    /// may take `payload_limit` bytes.
    #[must_use]
    pub fn new(core_len: usize, payload_limit: usize) -> Self {
        let used = core_len.saturating_add(CORE_LENGTH_LEN + EXTENSION_HEADER_LEN);
        Self {
            value: vec![0; COUNT_LEN],
            count: 0,
            limit: payload_limit.saturating_sub(used),
        }
    }

    /// Add the `trace_context` value of the item at `index`. Call in ascending
    /// index order. Returns `false`, and adds nothing, when it does not fit.
    #[must_use]
    pub fn push(&mut self, index: usize, trace_context: &[u8]) -> bool {
        let Ok(index) = u32::try_from(index) else {
            return false;
        };
        let next_len = self
            .value
            .len()
            .saturating_add(INDEX_LEN)
            .saturating_add(trace_context.len());
        if next_len > self.limit {
            return false;
        }
        self.value.extend_from_slice(&index.to_be_bytes());
        self.value.extend_from_slice(trace_context);
        self.count += 1;
        true
    }

    /// The complete field value, or `None` when no item has a trace context.
    #[must_use]
    pub fn finish(mut self) -> Option<Bytes> {
        if self.count == 0 {
            return None;
        }
        self.value[..COUNT_LEN].copy_from_slice(&self.count.to_be_bytes());
        Some(Bytes::from(self.value))
    }
}
