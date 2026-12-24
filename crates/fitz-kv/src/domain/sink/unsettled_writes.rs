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
use std::collections::HashMap;

/// Most scopes that one family closes separately. Every write BEGIN and DROP
/// searches them. One more closes the whole family instead.
const MAX_CLOSED_SCOPES: usize = 64;

/// What is closed to writers in each family. Shared by the family threads,
/// which close scopes, and the maintenance thread, which reopens them.
#[derive(Default)]
pub(super) struct KvUnsettledWrites(Mutex<HashMap<RouteFamily, ClosedScopes>>);

/// The closed scopes of one family, each with its number in the order of
/// closing.
#[derive(Default)]
struct ClosedScopes {
    last: u64,
    scopes: Vec<(u64, KvDropScope)>,
    /// Closes everything. Set to the last closing it has to outlive.
    whole_family: Option<u64>,
}

impl ClosedScopes {
    fn close(&mut self, scope: KvDropScope) {
        self.last += 1;
        if self.whole_family.is_some() || self.scopes.len() == MAX_CLOSED_SCOPES {
            self.scopes.clear();
            self.whole_family = Some(self.last);
        } else {
            self.scopes.push((self.last, scope));
        }
    }

    /// Reopen everything up to this closing. Later ones, which can come while
    /// storage settles the earlier writes, stay.
    fn reopen(&mut self, settled: u64) {
        self.scopes.retain(|(closing, _)| *closing > settled);
        self.whole_family = self.whole_family.filter(|closing| *closing > settled);
    }

    fn is_open(&self) -> bool {
        self.scopes.is_empty() && self.whole_family.is_none()
    }

    fn overlaps(&self, scope: &KvDropScope) -> bool {
        self.whole_family.is_some() || self.scopes.iter().any(|(_, closed)| closed.overlaps(scope))
    }
}

impl KvUnsettledWrites {
    fn close(&self, scope: KvDropScope) {
        let mut families = self.0.lock();
        let closed = families.entry(scope.route_family).or_default();
        closed.close(scope);
    }

    fn reopen(&self, family: RouteFamily, settled: u64) {
        if let Some(closed) = self.0.lock().get_mut(&family) {
            closed.reopen(settled);
        }
    }

    /// The last closing of a family, or `None` when nothing in it is closed.
    fn last_closing(&self, family: RouteFamily) -> Option<u64> {
        let families = self.0.lock();
        let closed = families.get(&family)?;
        (!closed.is_open()).then_some(closed.last)
    }

    fn overlaps(&self, scope: &KvDropScope) -> bool {
        let families = self.0.lock();
        let closed = families.get(&scope.route_family);
        closed.is_some_and(|closed| closed.overlaps(scope))
    }
}

impl KvFamilyRuntime<'_> {
    /// Keep writers out of `scope` if the outcome of a write to it is unknown.
    pub(super) fn close_scope_if_unsettled(&self, error: &KvError, scope: KvDropScope) {
        if matches!(error, KvError::OutcomeUnknown(_)) {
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
            let Some(last_closing) = self.config.unsettled_writes.last_closing(*family) else {
                continue;
            };
            let settled = key_layout::resolve_column_family(*family)
                .map_err(KvError::BackendError)
                .and_then(|column_family| {
                    self.config
                        .store
                        .settle_writes(column_family, self.config.buffered_write_policy)
                });
            match settled {
                Ok(()) => {
                    self.config.unsettled_writes.reopen(*family, last_closing);
                    tracing::info!(
                        domain = "kv",
                        route_family = family.id(),
                        "KV writes with an unknown outcome are settled; their resources accept writers again"
                    );
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn family() -> RouteFamily {
        RouteFamily::new(1)
    }

    fn resource(name: usize) -> KvDropScope {
        KvDropScope::parse(family(), &format!("kv://acme/app/{name}")).unwrap()
    }

    fn unsettled(count: usize) -> KvUnsettledWrites {
        let writes = KvUnsettledWrites::default();
        (0..count).for_each(|name| writes.close(resource(name)));
        writes
    }

    #[test]
    fn should_close_the_whole_family_when_too_many_scopes_are_closed() {
        // Arrange
        let writes = unsettled(MAX_CLOSED_SCOPES);
        let other = resource(MAX_CLOSED_SCOPES + 1);

        // Act
        let before = writes.overlaps(&other);
        writes.close(resource(MAX_CLOSED_SCOPES));
        let after = writes.overlaps(&other);
        let remembered = writes.0.lock()[&family()].scopes.len();

        // Assert
        assert_eq!([before, after], [false, true]);
        assert_eq!(remembered, 0);
    }

    #[test]
    fn should_reopen_a_whole_family_once_its_writes_are_settled() {
        // Arrange
        let writes = unsettled(MAX_CLOSED_SCOPES + 1);

        // Act
        writes.reopen(family(), writes.last_closing(family()).unwrap());

        // Assert
        assert!(!writes.overlaps(&resource(0)));
        assert_eq!(writes.last_closing(family()), None);
    }

    #[test]
    fn should_keep_a_scope_closed_that_was_closed_while_storage_settled_others() {
        // Arrange
        let writes = unsettled(1);
        let settled = writes.last_closing(family()).unwrap();

        // Act
        writes.close(resource(1));
        writes.reopen(family(), settled);

        // Assert
        let closed = [0, 1].map(|name| writes.overlaps(&resource(name)));
        assert_eq!(closed, [false, true]);
    }

    #[test]
    fn should_keep_a_whole_family_closed_for_a_write_that_came_after_the_settled_ones() {
        // Arrange
        let writes = unsettled(MAX_CLOSED_SCOPES + 1);
        let settled = writes.last_closing(family()).unwrap();

        // Act
        writes.close(resource(0));
        writes.reopen(family(), settled);

        // Assert
        assert!(writes.overlaps(&resource(0)));
    }
}
