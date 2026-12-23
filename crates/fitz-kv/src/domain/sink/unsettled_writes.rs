//! Writes that storage may still apply after it failed to answer in time.
//!
//! Storage keeps a write in its queue when its answer is late. Another writer
//! would read the resource without that write and then overwrite it unseen. The
//! resource therefore stays closed to writers until storage has either applied
//! or rejected the late write.

use super::state::{KvDomain, KvFamilyRuntime};
use crate::domain::{key_layout, KvDropScope, KvError};
use fitz_core::runtime::routing::RouteFamily;
use parking_lot::Mutex;

/// Shared by the family threads, which close scopes, and the maintenance
/// thread, which reopens them. No two scopes overlap, because an overlapping
/// write is refused while the first one is unsettled.
#[derive(Default)]
pub(super) struct KvUnsettledWrites(Mutex<Vec<KvDropScope>>);

impl KvUnsettledWrites {
    fn close(&self, scope: KvDropScope) {
        self.0.lock().push(scope);
    }

    fn reopen(&self, settled: &[KvDropScope]) {
        self.0.lock().retain(|scope| !settled.contains(scope));
    }

    fn in_family(&self, family: RouteFamily) -> Vec<KvDropScope> {
        let scopes = self.0.lock();
        let in_family = scopes.iter().filter(|scope| scope.route_family == family);
        in_family.cloned().collect()
    }

    fn overlaps(&self, scope: &KvDropScope) -> bool {
        self.0.lock().iter().any(|closed| closed.overlaps(scope))
    }
}

impl KvFamilyRuntime<'_> {
    /// Keep writers out of `scope` if the outcome of a write to it is unknown.
    pub(super) fn close_scope_if_unsettled(&self, error: &KvError, scope: KvDropScope) {
        if error.leaves_outcome_unknown() {
            tracing::warn!(
                domain = "kv",
                route_family = scope.route_family.id(),
                route = %scope.authorization_route(),
                error = %error,
                "KV write has an unknown outcome; its resources are closed to writers until storage settles it"
            );
            self.core.unsettled_writes.close(scope);
        }
    }

    pub(super) fn ensure_scope_settled(&self, scope: &KvDropScope) -> Result<(), KvError> {
        if self.core.unsettled_writes.overlaps(scope) {
            return Err(KvError::Busy(
                "storage has not settled an earlier write to this resource".to_string(),
            ));
        }
        Ok(())
    }
}

impl KvDomain {
    /// Reopen resources whose late writes storage has applied or rejected.
    ///
    /// This blocks while storage is stuck, so it must not run on a family's
    /// thread or together with other maintenance.
    pub fn settle_unknown_writes(&self) {
        for family in &self.route_families {
            let scopes = self.config.unsettled_writes.in_family(*family);
            if scopes.is_empty() {
                continue;
            }
            let settled = key_layout::resolve_column_family(*family)
                .map_err(KvError::BackendError)
                .and_then(|column_family| {
                    self.config
                        .store
                        .settle_writes(column_family, self.config.buffered_write_policy)
                });
            match settled {
                Ok(()) => {
                    self.config.unsettled_writes.reopen(&scopes);
                    tracing::info!(
                        domain = "kv",
                        route_family = family.id(),
                        scopes = scopes.len(),
                        "KV writes with an unknown outcome are settled; their resources accept writers again"
                    );
                }
                Err(error) if { eprintln!("DBG settle {error:?} {:?}", std::time::Instant::now()); false } => {}
                Err(error) => tracing::debug!(
                    domain = "kv",
                    route_family = family.id(),
                    error = %error,
                    "KV storage has not settled earlier writes yet"
                ),
            }
        }
    }
}
