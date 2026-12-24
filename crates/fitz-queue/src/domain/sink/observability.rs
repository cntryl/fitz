//! Admin snapshot and metrics upkeep for the queue domain core.

use super::model::{QueueFamilyState, QueueLiveCounts, QUEUE_LOAD_RETRY_INTERVAL};
use crate::domain::projection::{QueueProjectionEntry, QueueProjectionState};
use std::time::Instant;

/// The family waits while dead letters are read, so a large number of them is
/// read over several refreshes.
const DEAD_LETTERS_READ_PER_REFRESH: usize = 2_048;

/// How far the published dead letters are behind the stored ones.
#[derive(Default)]
pub(super) struct DeadLetterView {
    /// Some were not read yet.
    unfinished: bool,
    /// When those that could not be read are tried again.
    retry_at: Option<Instant>,
    published: usize,
}

impl DeadLetterView {
    fn retry_is_due(&self) -> bool {
        self.retry_at.is_some_and(|at| at <= Instant::now())
    }
}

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
        self.publish_live_counts();
    }

    /// Show this family's counts to admin reads. Call it before an answer that
    /// the counts must already agree with.
    pub(super) fn publish_live_counts(&mut self) {
        let counts = self.live_counts();
        self.published_counts.publish(counts);
    }

    /// Take a failed family's messages and watches out of the gauges. The pool
    /// keeps its state, so nothing else would.
    pub(super) fn withdraw_failed_family(&mut self) {
        self.families.clear();
        drop(self.reservation_book.take_pending());
        if let Some(metrics) = &self.metrics {
            metrics.set_ready_messages(0);
            metrics.set_delayed_messages(0);
            metrics.set_inflight_messages(0);
        }
        self.published_counts.publish(QueueLiveCounts::default());
    }

    pub(super) fn observe_histogram_us(&mut self, name: &str, value_us: u64) {
        if let Some(metrics) = &mut self.metrics {
            metrics.histogram_observe_us(name, value_us);
        } else {
            fitz_core::observability::histogram_observe_us(name, value_us);
        }
    }

    pub(super) fn refresh_admin_snapshot_if_dirty(&mut self) {
        // Loading a queue changes the list too, although it changes no queue.
        let changed = self.actor_registry.availability.has_changed_dead_letters();
        if changed || self.dead_letter_view.retry_is_due() {
            self.projection.mark_dirty(self.route_family);
        }
        let projection = self.projection.clone();
        projection.refresh_if_dirty(self.route_family, || self.collect_projection_state());
    }

    /// Bring the dead letters in memory up to date. Returns whether the
    /// published ones have to be replaced.
    fn update_dead_letter_details(&mut self) -> bool {
        let view = &mut self.dead_letter_view;
        let changed = self.actor_registry.availability.take_dead_letters_changed();
        let retry = view.retry_is_due();
        if !(changed || retry || view.unfinished) {
            return false;
        }
        let mut budget = DEAD_LETTERS_READ_PER_REFRESH;
        let mut unreadable = false;
        let mut known = 0;
        view.unfinished = false;
        self.actor_registry.for_each_mut(|warm_actor| {
            let actor = &mut warm_actor.actor;
            if retry {
                actor.retry_unreadable_dead_letters();
            }
            view.unfinished |= actor.read_dead_letter_details(&mut budget);
            unreadable |= actor.has_unreadable_dead_letters();
            known += actor.known_dead_letter_count();
        });
        if retry || !unreadable {
            view.retry_at = None;
        }
        if unreadable && view.retry_at.is_none() {
            view.retry_at = Some(Instant::now() + QUEUE_LOAD_RETRY_INTERVAL);
        }
        if view.unfinished {
            self.projection.mark_dirty(self.route_family);
        }
        // Building all rows takes long. While many are read, a list that
        // doubles each time keeps the total work proportional to their number.
        let enough_read = if view.unfinished {
            known >= view.published.saturating_mul(2)
        } else {
            known != view.published
        };
        let publish = changed || enough_read;
        if publish {
            view.published = known;
        }
        publish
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
