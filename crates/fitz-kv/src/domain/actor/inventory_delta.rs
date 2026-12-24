//! Transient inventory bookkeeping and post-commit estimate persistence.
//!
//! A successful `INSERT` proves that a key was absent and can be counted
//! exactly. `PUT`, `DELETE`, and `DELETE_RANGE` deliberately avoid hot-path
//! reads. Every write marks the estimate as outdated, and the admin inventory
//! path then counts the committed rows again.

use super::KvActor;
use crate::domain::inventory::{
    decode_estimate, encode_estimate, KvEstimateCoverage, KvInventoryEstimate,
};
use crate::domain::key_layout;
use crate::domain::store::{KvStore, KvTransaction};
use crate::domain::{KvError, KvResourceScope, TxMode};
use std::collections::HashMap;

#[cfg(test)]
std::thread_local! {
    static FAIL_NEXT_INVENTORY_UPDATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PANIC_AFTER_NEXT_DATA_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[derive(Default)]
pub(super) struct KvInventoryDelta {
    inserted_key_bytes: HashMap<Vec<u8>, usize>,
    estimate_incomplete: bool,
}

impl KvInventoryDelta {
    pub(super) fn is_empty(&self) -> bool {
        self.inserted_key_bytes.is_empty() && !self.estimate_incomplete
    }

    pub(super) fn mark_incomplete(&mut self) {
        self.estimate_incomplete = true;
    }

    pub(super) fn record_insert(&mut self, user_key: &[u8], stored_bytes: usize) {
        self.inserted_key_bytes
            .entry(user_key.to_vec())
            .or_insert(stored_bytes);
    }
}

impl KvActor {
    /// Stage the estimate of the written resource as outdated.
    pub(super) fn stage_outdated_estimate(
        tx: &mut KvTransaction,
        scope: &KvResourceScope,
    ) -> Result<(), KvError> {
        let key = key_layout::inventory_metadata_key(&scope.realm, &scope.area, &scope.resource);
        let stored = tx.get(&key)?;
        let estimate = stored.map_or(KvInventoryEstimate::UNKNOWN, |stored| {
            decode_estimate(&stored)
        });
        // Always stage the marker with the data. An earlier indeterminate
        // DROP can remove an already-outdated marker after this snapshot
        // but before this newer data transaction commits.
        tx.put(key, encode_estimate(estimate.outdated()))
    }

    pub(crate) fn inventory_write_policy(
        committed: fitz_storage::domains::WritePolicy,
    ) -> fitz_storage::domains::WritePolicy {
        // Inventory estimates are best-effort admin bookkeeping, so we avoid
        // imposing stronger durability than required for user data writes.
        committed.buffered_companion()
    }

    pub(super) fn apply_inventory_delta(
        store: &KvStore,
        column_family: u32,
        scope: &KvResourceScope,
        inventory_delta: &KvInventoryDelta,
        write_policy: fitz_storage::domains::WritePolicy,
    ) -> Result<(), KvError> {
        if inventory_delta.inserted_key_bytes.is_empty() {
            return Ok(());
        }
        Self::rewrite_estimate(store, column_family, scope, write_policy, |mut estimate| {
            // The data commit marked the estimate as outdated. If it no longer
            // is, the rows were counted since then, inserted ones included.
            if estimate.coverage != KvEstimateCoverage::Outdated {
                return estimate;
            }
            for stored_bytes in inventory_delta.inserted_key_bytes.values() {
                estimate.estimated_record_count = estimate.estimated_record_count.saturating_add(1);
                estimate.estimated_storage_bytes = estimate
                    .estimated_storage_bytes
                    .saturating_add(*stored_bytes as u64);
            }
            estimate
        })
    }

    /// Persist the estimate as outdated so the admin path counts the rows again.
    ///
    /// # Errors
    ///
    /// Returns an error when the estimate cannot be read or written.
    pub(crate) fn mark_inventory_outdated(
        store: &KvStore,
        column_family: u32,
        scope: &KvResourceScope,
        write_policy: fitz_storage::domains::WritePolicy,
    ) -> Result<(), KvError> {
        Self::rewrite_estimate(
            store,
            column_family,
            scope,
            write_policy,
            KvInventoryEstimate::outdated,
        )
    }

    fn rewrite_estimate(
        store: &KvStore,
        column_family: u32,
        scope: &KvResourceScope,
        write_policy: fitz_storage::domains::WritePolicy,
        change: impl FnOnce(KvInventoryEstimate) -> KvInventoryEstimate,
    ) -> Result<(), KvError> {
        let key = key_layout::inventory_metadata_key(&scope.realm, &scope.area, &scope.resource);
        let mut tx = store.begin(column_family, TxMode::ReadWrite)?;
        // Every mutating data commit creates its inventory marker atomically.
        // An absent marker means DROP has retired this companion update.
        let Some(existing) = tx.get(&key)? else {
            return Ok(());
        };
        let encoded = encode_estimate(change(decode_estimate(&existing)));
        if existing.as_ref() == encoded.as_slice() {
            return Ok(());
        }
        #[cfg(test)]
        if FAIL_NEXT_INVENTORY_UPDATE.with(|cell| cell.replace(false)) {
            return Err(KvError::BackendError(
                "Injected KV inventory update failure".to_string(),
            ));
        }

        // An admitted DROP may still apply after an indeterminate response.
        // A storage assertion protects this same read/write snapshot even
        // after the family coordination guard has been released.
        tx.assert_value(key.clone(), Some(&existing))?;
        tx.put(key, encoded)?;
        tx.commit(write_policy)
    }

    /// Hand over resources whose post-commit estimate update failed.
    pub(crate) fn take_inventory_repairs(&mut self) -> Vec<(u32, KvResourceScope)> {
        std::mem::take(&mut self.inventory_repairs)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_inventory_update_for_tests() {
        FAIL_NEXT_INVENTORY_UPDATE.with(|cell| cell.set(true));
    }

    #[cfg(test)]
    pub(crate) fn panic_after_next_data_commit_for_tests() {
        PANIC_AFTER_NEXT_DATA_COMMIT.with(|cell| cell.set(true));
    }

    #[cfg(test)]
    pub(crate) fn panic_after_data_commit_if_requested_for_tests() {
        PANIC_AFTER_NEXT_DATA_COMMIT.with(|cell| {
            assert!(!cell.replace(false), "injected KV crash after data commit");
        });
    }
}
