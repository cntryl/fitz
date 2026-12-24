//! Atomic prefix deletion, independent of the number of stored rows.

use super::KvStore;
use crate::domain::key_layout;
use crate::domain::{KvDropScope, KvError, TxMode};
use fitz_storage::domains::WritePolicy;
use std::time::{Duration, Instant};

/// Longest a DROP waits for an admin estimate refresh and for storage memory
/// together. The other requests of its family wait behind it.
const DROP_ADMISSION_LIMIT: Duration = Duration::from_millis(500);

impl KvStore {
    pub(crate) fn drop_scope(
        &self,
        scope: &KvDropScope,
        write_policy: WritePolicy,
    ) -> Result<(), KvError> {
        self.drop_scope_until(scope, write_policy, Instant::now() + DROP_ADMISSION_LIMIT)
    }

    pub(super) fn drop_scope_until(
        &self,
        scope: &KvDropScope,
        write_policy: WritePolicy,
        deadline: Instant,
    ) -> Result<(), KvError> {
        scope.validate().map_err(KvError::InvalidRoute)?;
        let column_family = key_layout::resolve_column_family(scope.route_family)
            .map_err(|_| KvError::InvalidRouteFamily)?;
        let inventory_gate = self.inventory_gate_for(column_family, deadline)?;
        let _inventory_guard = inventory_gate.acquire_until(deadline)?;
        let mut tx = self.begin(column_family, TxMode::ReadWrite)?;
        for prefix in key_layout::drop_prefixes(scope) {
            let end = fitz_storage::utils::storage_key::prefix_range_end(&prefix);
            tx.delete_range(prefix, end)?;
        }
        let budget = deadline.saturating_duration_since(Instant::now());
        tx.commit_within(write_policy, budget)
    }
}
