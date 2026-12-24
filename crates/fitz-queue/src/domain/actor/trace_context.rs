//! The `trace_context` that a producer sent with a message.
//!
//! It has a row of its own beside the header and the body. A message without
//! one is stored as before, and a broker that does not know the row ignores
//! it. The value is optional telemetry: losing it never affects the message.

use super::recovery_store::{QueueStoreError, QueueTransaction, QueueTransactionMode};
use super::{Bytes, MessageId, QueueActor, QueueRecord};
use fitz_core::protocol::wire3::extensions::TraceContextList;

const VERSION: u8 = 1;
/// The version, then the time the message was first enqueued.
const PREFIX_LEN: usize = 1 + 8;

/// `[version][first_enqueued_at_ms: u64 LE][trace_context]`. The time ties the
/// row to its message, because a message ID can be used again after a crash.
fn encode(first_enqueued_at_ms: u64, trace_context: &[u8]) -> Vec<u8> {
    let mut row = Vec::with_capacity(PREFIX_LEN + trace_context.len());
    row.push(VERSION);
    row.extend_from_slice(&first_enqueued_at_ms.to_le_bytes());
    row.extend_from_slice(trace_context);
    row
}

fn decode(row: &Bytes, first_enqueued_at_ms: u64) -> Option<Bytes> {
    let prefix = row.get(..PREFIX_LEN)?;
    (prefix == encode(first_enqueued_at_ms, &[])).then(|| row.slice(PREFIX_LEN..))
}

impl QueueActor {
    fn trace_context_key(&self, id: MessageId) -> Vec<u8> {
        Self::cached_id_key(&self.persistence.trace_context_key_prefix, id)
    }

    /// Learn whether any stored message has a trace context. A queue without
    /// one neither reads nor deletes these rows.
    pub(super) fn learn_trace_contexts(&mut self) {
        let rows = self
            .persistence
            .store
            .begin(self.queue_key.family.id(), QueueTransactionMode::ReadOnly)
            .and_then(|txn| txn.has_rows(&self.persistence.trace_context_key_prefix));
        self.may_have_trace_contexts = rows.unwrap_or(true);
    }

    /// The value to store with a body of `body_len` bytes. No RESERVE could
    /// return a value that does not fit beside the body, so it is not stored.
    pub(super) fn storable_trace_context(
        &mut self,
        body_len: usize,
        trace_context: Option<Bytes>,
    ) -> Option<Bytes> {
        let limit = self.deliverable_body_limit();
        let stored =
            trace_context.filter(|value| TraceContextList::new(body_len, limit).push(0, value));
        self.may_have_trace_contexts |= stored.is_some();
        stored
    }

    /// Store the trace context of a new message, if it has one and `txn` has
    /// room for it.
    pub(super) fn write_trace_context(
        &self,
        txn: &mut QueueTransaction,
        id: MessageId,
        record: &QueueRecord,
        trace_context: Option<&Bytes>,
    ) -> Result<(), QueueStoreError> {
        let Some(value) = trace_context.filter(|_| !txn.leaves_out_trace_contexts()) else {
            return Ok(());
        };
        txn.put(
            self.trace_context_key(id),
            encode(record.first_enqueued_at_ms, value),
            self.record_ttl_seconds(record),
        )
    }

    /// Give a stored trace context the retention of a message whose body gets
    /// a new one. If `txn` has no room for it or it cannot be read, it keeps the
    /// one it has.
    pub(super) fn retain_trace_context(
        &self,
        txn: &mut QueueTransaction,
        id: MessageId,
        ttl: Option<u64>,
    ) -> Result<(), QueueStoreError> {
        if !self.may_have_trace_contexts || txn.leaves_out_trace_contexts() {
            return Ok(());
        }
        let key = self.trace_context_key(id);
        let Ok(Some(row)) = txn.get(&key) else {
            return Ok(());
        };
        txn.put(key, row.to_vec(), ttl)
    }

    /// Delete every row that holds a message. Its index rows are separate.
    pub(super) fn delete_record(
        &self,
        txn: &mut QueueTransaction,
        id: MessageId,
    ) -> Result<(), QueueStoreError> {
        txn.delete(self.cached_header_key(id))?;
        txn.delete(self.cached_body_key(id))?;
        if self.may_have_trace_contexts {
            txn.delete(self.trace_context_key(id))?;
        }
        Ok(())
    }

    /// Add the trace contexts of `messages` to the list of their answer, which
    /// gives each message an index. A row that cannot be read counts as none.
    /// Returns `false` when the answer is full.
    pub(crate) fn list_trace_contexts(
        &self,
        messages: impl IntoIterator<Item = (usize, MessageId)>,
        list: &mut TraceContextList,
    ) -> bool {
        if !self.may_have_trace_contexts {
            return true;
        }
        let family = self.queue_key.family.id();
        let Ok(txn) = self
            .persistence
            .store
            .begin(family, QueueTransactionMode::ReadOnly)
        else {
            return true;
        };
        messages.into_iter().all(|(index, id)| {
            self.stored_trace_context(&txn, id)
                .is_none_or(|value| list.push(index, &value))
        })
    }

    fn stored_trace_context(&self, txn: &QueueTransaction, id: MessageId) -> Option<Bytes> {
        let row = txn.get(&self.trace_context_key(id)).ok()??;
        let record = self.current_record(id).ok()??;
        decode(&row, record.first_enqueued_at_ms)
    }
}
