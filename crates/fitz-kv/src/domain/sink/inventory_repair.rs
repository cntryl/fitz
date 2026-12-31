//! Retry of inventory estimate repairs after a failed post-commit update.
//!
//! After a committed KV write whose estimate update failed, the family keeps the
//! resource until the persisted estimate is marked as outdated, which makes the
//! admin path count the rows again.

use super::locks::KvResourceLockKey;
use super::state::KvFamilyRuntime;
use crate::domain::KvActor;

/// Pause between repair attempts after one fails, so a failing store does not
/// add a storage write to every KV frame on the family.
const INVENTORY_REPAIR_RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);

impl KvFamilyRuntime<'_> {
    pub(super) fn repair_inventory_after_operation(&mut self, session_id: u64) {
        self.collect_inventory_repairs(session_id);
        self.retry_inventory_repairs();
    }

    /// Move a session actor's failed estimate updates into family state.
    pub(super) fn collect_inventory_repairs(&mut self, session_id: u64) {
        let repairs = self
            .core
            .actors
            .get_mut(&session_id)
            .map_or_default(KvActor::take_inventory_repairs);
        for (column_family, scope) in repairs {
            self.keep_inventory_repair(column_family, scope);
        }
    }

    pub(super) fn keep_inventory_repair(
        &mut self,
        column_family: u32,
        scope: crate::domain::KvResourceScope,
    ) {
        self.counter_inc(crate::domain::metrics::METRIC_INVENTORY_UPDATE_FAILURES_TOTAL);
        self.core.pending_inventory_repairs.insert(
            KvResourceLockKey::from_scope(&scope),
            (column_family, scope),
        );
    }

    /// Persist pending repairs; keep any that still fail and back off.
    pub(super) fn retry_inventory_repairs(&mut self) {
        if self.core.pending_inventory_repairs.is_empty() {
            return;
        }
        let now = std::time::Instant::now();
        if self
            .core
            .next_inventory_repair_at
            .is_some_and(|next| now < next)
        {
            return;
        }
        let store = self.core.store.clone();
        // Estimates are best-effort bookkeeping; use the same companion policy
        // as the post-commit update rather than a synchronous write.
        let write_policy = KvActor::inventory_write_policy(self.core.sync_write_policy);
        // One failure is enough to know. Every further attempt could wait for
        // storage again while the family's requests wait behind it.
        let mut failed = false;
        self.core
            .pending_inventory_repairs
            .retain(|_, (column_family, scope)| {
                if failed {
                    return true;
                }
                match KvActor::mark_inventory_outdated(&store, *column_family, scope, write_policy)
                {
                    Ok(()) => false,
                    Err(error) => {
                        tracing::warn!(
                            ?error,
                            realm = %scope.realm,
                            resource = %scope.resource,
                            "KV inventory estimate repair failed; will retry"
                        );
                        failed = true;
                        true
                    }
                }
            });
        self.core.next_inventory_repair_at = (!self.core.pending_inventory_repairs.is_empty())
            .then(|| now + INVENTORY_REPAIR_RETRY_BACKOFF);
    }
}
