//! A transaction's writes without the transaction.
//!
//! An open transaction keeps memory that storage has already flushed, so one
//! that waits for memory could be waiting for its own.

use super::{KvError, KvStore, KvTransaction, TxMode};
use std::collections::BTreeSet;

/// Most key and value bytes to take out of one transaction. The engine moves
/// larger ones to disk, and those must not come back into memory.
const MAX_DETACHED_BYTES: usize = 64 * 1024 * 1024;

/// Which keys and ranges a transaction has written. Values stay in the engine.
#[derive(Default)]
pub(super) struct WrittenKeys {
    keys: BTreeSet<Vec<u8>>,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    written_bytes: usize,
}

impl WrittenKeys {
    pub(super) fn add_key(&mut self, key: &[u8], value_len: usize) {
        if self.add_bytes(key.len().saturating_add(value_len)) {
            self.keys.insert(key.to_vec());
        }
    }

    pub(super) fn add_range(&mut self, start: &[u8], end: &[u8]) {
        if self.add_bytes(start.len().saturating_add(end.len())) {
            self.ranges.push((start.to_vec(), end.to_vec()));
        }
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.written_bytes == 0
    }

    const fn can_detach(&self) -> bool {
        self.written_bytes <= MAX_DETACHED_BYTES
    }

    /// Returns whether the transaction can still be detached.
    fn add_bytes(&mut self, bytes: usize) -> bool {
        self.written_bytes = self.written_bytes.saturating_add(bytes);
        if !self.can_detach() {
            self.keys = BTreeSet::new();
            self.ranges = Vec::new();
        }
        self.can_detach()
    }
}

/// The final effect of a transaction's writes. It holds no storage memory.
pub(crate) struct DetachedWrites {
    family: u32,
    ranges: Vec<(Vec<u8>, Vec<u8>)>,
    /// `None` deletes the key.
    rows: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

impl KvTransaction {
    /// Close this transaction and keep only its writes, or return `None` when
    /// there are too many of them.
    ///
    /// Storage no longer protects what the transaction read, so the caller must
    /// keep other writers away until the writes are committed.
    ///
    /// # Errors
    ///
    /// Returns an error when a written value cannot be read back.
    pub(crate) fn detach(self) -> Result<Option<DetachedWrites>, KvError> {
        if !self.written.can_detach() {
            return Ok(None);
        }
        // What the transaction reads for a key is the result of all its writes,
        // so replaying ranges first and keys last does not depend on their order.
        let rows = self
            .written
            .keys
            .iter()
            .map(|key| Ok((key.clone(), self.get(key)?.map(|value| value.to_vec()))))
            .collect::<Result<_, KvError>>()?;
        Ok(Some(DetachedWrites {
            family: self.family,
            ranges: self.written.ranges,
            rows,
        }))
    }
}

impl KvStore {
    /// Open a new transaction with the same writes.
    ///
    /// # Errors
    ///
    /// Returns a storage error. Nothing was submitted.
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
