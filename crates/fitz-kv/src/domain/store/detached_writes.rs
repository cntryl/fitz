//! A transaction's writes without the transaction.
//!
//! An open transaction keeps memory that storage has already flushed, so one
//! that waits for memory could be waiting for its own.
//!
//! A parked COMMIT must store exactly what a direct COMMIT stores: the writes
//! that storage accepted, and nothing of those it refused.

use super::{KvError, KvStore, KvTransaction, TxMode};
use std::collections::BTreeMap;
use std::ops::Bound;

/// Most bytes that detached writes may keep in the broker's own memory. The
/// engine moves larger transactions to disk, and those must not come back.
pub(crate) const MAX_DETACHED_BYTES: usize = 64 * 1024 * 1024;

/// Most bytes of keys to remember for one open transaction. The engine does
/// not count them, and every open write transaction has its own.
const MAX_REMEMBERED_BYTES: usize = 4 * 1024 * 1024;

/// Roughly what the broker needs for one remembered key besides its bytes.
const KEY_OVERHEAD: usize = 64;

/// Which keys and ranges a transaction has written, without the writes that
/// storage refused. Values stay in the engine.
#[derive(Default)]
pub(super) struct WrittenKeys {
    /// Each key with the size of its last value.
    keys: BTreeMap<Vec<u8>, usize>,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    remembered_bytes: usize,
    value_bytes: usize,
}

impl WrittenKeys {
    pub(super) fn add_key(&mut self, key: Vec<u8>, value_len: usize) {
        if !self.are_remembered() {
            return;
        }
        self.value_bytes += value_len;
        let key_len = key.len();
        if let Some(last_len) = self.keys.insert(key, value_len) {
            self.value_bytes -= last_len;
        } else {
            self.add_remembered(key_len);
        }
    }

    pub(super) fn add_range(&mut self, (start, end): (Vec<u8>, Vec<u8>)) {
        if self.are_remembered() {
            self.forget_covered_keys(&start, &end);
            let bytes = start.len().saturating_add(end.len());
            self.ranges.push((start, end));
            self.add_remembered(bytes);
        }
    }

    /// Forget the keys in a range that is deleted. The range covers them.
    fn forget_covered_keys(&mut self, start: &[u8], end: &[u8]) {
        if start >= end {
            return;
        }
        let range = (Bound::Included(start), Bound::Excluded(end));
        let covered = self.keys.range::<[u8], _>(range);
        let covered: Vec<_> = covered.map(|(key, _)| key.clone()).collect();
        for key in covered {
            self.value_bytes -= self.keys.remove(&key).unwrap_or_default();
            self.remembered_bytes -= key.len() + KEY_OVERHEAD;
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.remembered_bytes == 0
    }

    fn add_remembered(&mut self, bytes: usize) {
        self.remembered_bytes = self.remembered_bytes.saturating_add(bytes + KEY_OVERHEAD);
        if !self.are_remembered() {
            self.keys = BTreeMap::new();
            self.ranges = Vec::new();
        }
    }

    const fn are_remembered(&self) -> bool {
        self.remembered_bytes <= MAX_REMEMBERED_BYTES
    }

    /// Most bytes that the detached writes can need, or `None` when they are
    /// no longer known.
    fn detached_bytes(&self) -> Option<usize> {
        self.are_remembered()
            .then(|| self.remembered_bytes.saturating_add(self.value_bytes))
    }
}

/// The final effect of a transaction's writes. It holds no storage memory.
pub(crate) struct DetachedWrites {
    family: u32,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    /// `None` deletes the key.
    rows: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    bytes: usize,
}

impl DetachedWrites {
    /// Upper bound of the memory these writes need.
    pub(crate) const fn bytes(&self) -> usize {
        self.bytes
    }
}

impl KvTransaction {
    pub(crate) const fn has_writes(&self) -> bool {
        !self.written.is_empty()
    }

    /// Close this transaction and keep only its writes, or return `None` when
    /// they could need more than `limit` bytes or are too many to remember. One
    /// that asserts values cannot be detached either, because only its own
    /// snapshot can prove them.
    ///
    /// Storage no longer protects what the transaction read, so the caller must
    /// keep other writers away until the writes are committed.
    ///
    /// # Errors
    ///
    /// Returns an error when a written value cannot be read back.
    pub(crate) fn detach(self, limit: usize) -> Result<Option<DetachedWrites>, KvError> {
        let Some(bytes) = self
            .written
            .detached_bytes()
            .filter(|bytes| *bytes <= limit && !self.asserts_values)
        else {
            return Ok(None);
        };
        // What the transaction reads for a key is the result of all its writes,
        // so replaying ranges first and keys last does not depend on their order.
        let rows = self
            .written
            .keys
            .keys()
            .map(|key| Ok((key.clone(), self.get(key)?.map(|value| value.to_vec()))))
            .collect::<Result<_, KvError>>()?;
        Ok(Some(DetachedWrites {
            family: self.family,
            ranges: self.written.ranges,
            rows,
            bytes,
        }))
    }
}

impl KvStore {
    /// Open a new transaction with the same writes.
    ///
    /// # Errors
    ///
    /// Returns a storage error, also when it refuses only one of the writes. The
    /// new transaction is then discarded, and nothing was submitted.
    pub(crate) fn reattach(&self, writes: &DetachedWrites) -> Result<KvTransaction, KvError> {
        let mut tx = self.begin(writes.family, TxMode::ReadWrite)?;
        for (start, end) in &writes.ranges {
            tx.delete_range(start.clone(), end.clone())?;
        }
        for (key, value) in &writes.rows {
            match value {
                Some(value) => tx.put(key.clone(), value.clone())?,
                None => tx.delete(key.clone())?,
            }
        }
        Ok(tx)
    }
}
