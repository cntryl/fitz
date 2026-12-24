//! Admin snapshot and metrics upkeep for the queue domain core.

use super::model::{QueueFamilyState, QueueLiveCounts};
use crate::domain::projection::{QueueProjectionEntry, QueueProjectionState};

/// The family waits while dead letters are read, so a large number of them is
/// read over several refreshes.
const DEAD_LETTERS_READ_PER_REFRESH: usize = 2_048;

impl QueueFamilyState {
    pub(super) fn mark_admin_snapshot_dirty(&mut self) {
        self.projection.mark_dirty(self.route_family);
        self.refresh_metrics_gauges();
    }

    pub(super) fn refresh_metrics_gauges(&mut self) {
        let counts = self.actor_registry.live_counts();
        if let Some(metrics) = &mut self.metrics {
            metrics.set_ready_messages(counts.ready);
            metrics.set_delayed_messages(counts.delayed);
            metrics.set_inflight_messages(counts.inflight);
        }
    }

    pub(super) fn observe_histogram_us(&mut self, name: &str, value_us: u64) {
        if let Some(metrics) = &mut self.metrics {
            metrics.histogram_observe_us(name, value_us);
        } else {
            fitz_core::observability::histogram_observe_us(name, value_us);
        }
    }

    pub(super) fn refresh_admin_snapshot_if_dirty(&mut self) {
        let projection = self.projection.clone();
        projection.refresh_if_dirty(self.route_family, || self.collect_projection_state());
    }

    /// Bring the dead letters in memory up to date. Returns whether the
    /// published ones have to be replaced.
    fn update_dead_letter_details(&mut self) -> bool {
        if !self.actor_registry.availability.take_dead_letters_changed() {
            return false;
        }
        let mut budget = DEAD_LETTERS_READ_PER_REFRESH;
        let mut unfinished = false;
        self.actor_registry.for_each_mut(|warm_actor| {
            unfinished |= warm_actor.actor.read_dead_letter_details(&mut budget);
        });
        if unfinished {
            self.actor_registry.availability.dead_letters_changed();
            self.projection.mark_dirty(self.route_family);
        }
        !unfinished
    }

    pub(super) fn collect_projection_state(&mut self) -> QueueProjectionState {
        let dead_letters_changed = self.update_dead_letter_details();
        let families = &self.families;
        let entries = self
            .actor_registry
            .iter()
            .map(|(key, warm_actor)| {
                let ready_route = super::wakeups::queue_route(key);
                let subscriptions_active = families.get(&key.family.as_u64()).map_or(0, |state| {
                    state.for_each_matching_route(key.family, ready_route.as_str(), |_| {})
                });
                QueueProjectionEntry {
                    key: key.clone(),
                    snapshot: warm_actor.actor.admin_snapshot(),
                    subscriptions_active,
                    inflight: warm_actor.actor.admin_inflight(),
                    dead_letters: if dead_letters_changed {
                        warm_actor.actor.known_dead_letters()
                    } else {
                        Vec::new()
                    },
                }
            })
            .collect();

        let state = QueueProjectionState::from_entries(entries);
        if dead_letters_changed {
            state
        } else {
            state.with_unchanged_dead_letters()
        }
    }

    pub(super) fn live_counts(&mut self) -> QueueLiveCounts {
        let counts = self.actor_registry.live_counts();
        let (oldest_stored_ready_at_ms, oldest_stored_waiting_at_ms) =
            self.actor_registry.oldest_stored_at_ms();
        QueueLiveCounts {
            pending: counts.ready.saturating_add(counts.delayed),
            ready: counts.ready,
            delayed: counts.delayed,
            inflight: counts.inflight,
            dead_letters: counts.dead_letters,
            oldest_stored_ready_at_ms,
            oldest_stored_waiting_at_ms,
        }
    }
}
