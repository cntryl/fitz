//! Per-queue warm actor lifecycle: lookup, idle sweep, fast flush, dead-letter ops.

use super::actor_registry::QueueAccessError;
use super::model::{
    QueueFamilyState, StoredQueues, QUEUE_ACTOR_IDLE_TTL, QUEUE_DUE_BATCH_SIZE,
    QUEUE_IDLE_SWEEP_BATCH_SIZE, QUEUE_LOAD_STEP_TIME,
};
use super::QueueDeadLetterError;
use crate::domain::protocol::UNSETTLED_WRITE;
use crate::domain::{MessageId, QueueActor, QueueKey};
use std::time::Instant;

impl QueueFamilyState {
    pub(super) fn queue_key_for_route(
        family_id: fitz_core::runtime::routing::RouteFamily,
        route: &fitz_core::runtime::routing::Route,
    ) -> Result<crate::domain::QueueKey, crate::domain::QueueResponse> {
        crate::domain::QueueKey::from_route(family_id, route).ok_or_else(|| {
            crate::domain::QueueResponse::BadRequest {
                reason: format!("invalid queue route: {}", route.as_str()),
            }
        })
    }

    #[cfg(test)]
    pub(super) fn session_inbox_address(
        family_id: fitz_core::runtime::routing::RouteFamily,
        session_id: u64,
    ) -> fitz_core::runtime::routing::RouteAddress {
        fitz_core::runtime::routing::RouteAddress::new(
            family_id,
            fitz_core::runtime::routing::Route::new(format!("inbox://session/{session_id}")),
        )
    }

    /// Summarize every queue with stored messages, one header at a time.
    pub(super) fn inventory_stored_queues(
        store: &crate::domain::actor::recovery_store::QueueStore,
    ) -> Result<StoredQueues, String> {
        let families = store
            .family_ids()
            .map_err(|error| format!("list queue inventory families failed: {error:?}"))?;
        let now_ms =
            fitz_core::runtime::clock::Clock::now_epoch_ms(&fitz_core::runtime::clock::SystemClock);
        let mut stored = StoredQueues::new();

        for family in families {
            if family == 0 {
                continue;
            }
            let route_family = fitz_core::runtime::routing::RouteFamily::new(family);
            let txn = store
                .begin(
                    family,
                    crate::domain::actor::recovery_store::QueueTransactionMode::ReadOnly,
                )
                .map_err(|error| {
                    format!("queue inventory transaction failed: family={family} error={error:?}")
                })?;
            txn.visit_rows(
                &format!("queue inventory scan failed: family={family}"),
                |key, value| {
                    if let Some(queue_key) =
                        crate::domain::QueueActor::queue_key_from_authoritative_storage_key(
                            route_family,
                            key,
                        )
                    {
                        stored
                            .entry(queue_key.clone())
                            .or_default()
                            .add_header(value, now_ms)
                            .map_err(|error| {
                                format!("unreadable message header: family={family} queue={queue_key:?} error={error}")
                            })?;
                    }
                    Ok(())
                },
            )?;
        }

        // Expired messages leave nothing to deliver.
        stored.retain(|_, summary| summary.counts.total() > 0);
        Ok(stored)
    }

    pub(super) fn sweep_runtime_state_at(&mut self, now: Instant) {
        #[cfg(test)]
        if self
            .panic_next_runtime_sweep
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            panic!("test Queue runtime sweep panic");
        }
        self.sweep_pending_reserves_at(now);
        self.sweep_idle_actors_at(now);
        self.continue_all_initial_notifications();
        self.maybe_cleanup_dedup_at(now);
    }

    pub(super) fn maybe_cleanup_dedup_at(&mut self, now: Instant) {
        if self.maintenance_clock.dedup_sweep_due(now) {
            self.dedup_store.cleanup_family(self.route_family.as_u64());
        }
    }

    /// Run `operation` on a queue, loading it when it is not in memory. A queue
    /// that was loaded for this and has no message afterwards leaves memory
    /// again, because clients can name any number of queues that do not exist.
    pub(super) fn with_actor<R>(
        &mut self,
        key: &QueueKey,
        operation: impl FnOnce(&mut QueueActor) -> R,
    ) -> Result<R, QueueAccessError> {
        let response_payload_limit = self.response_payload_limit;
        let was_warm = self.actor_registry.is_warm(key);
        let result = self
            .actor_registry
            .with_actor(key, &self.store, &self.dedup_store, |actor| {
                actor.response_payload_limit = response_payload_limit;
                operation(actor)
            });
        if !was_warm && self.actor_registry.counts_of(key).total() == 0 {
            self.actor_registry.evict(key);
        }
        result
    }

    /// Whether it is certain, without a look into storage, that this queue has
    /// no message.
    ///
    /// The registry knows every queue with a message: the inventory at startup
    /// lists them, and a queue is only forgotten when it is empty. Not so if the
    /// inventory failed, or while an unconfirmed write can still land.
    pub(super) fn is_certainly_empty(&self, key: &QueueKey) -> bool {
        let registry = &self.actor_registry;
        !registry.is_known(key)
            && !registry.is_closed(key)
            && !registry.is_family_closed()
            && self.reservation_book.inventory_error().is_none()
    }

    /// Open the queues again whose unconfirmed writes storage has settled, and
    /// read those again that could not be read. The next sweep goes on when
    /// this takes too long.
    ///
    /// This is the only place where a closed family opens. What happened in
    /// its other queues meanwhile did not reach the workers that wait.
    fn read_queues_again(&mut self) {
        let family_was_closed = self.actor_registry.is_family_closed();
        let started = Instant::now();
        while started.elapsed() < QUEUE_LOAD_STEP_TIME {
            let settled = self.store.settled_writes();
            let Some(key) = self.actor_registry.next_to_read(Instant::now(), settled) else {
                break;
            };
            if !self.actor_registry.is_closed(&key) {
                self.run_due_work(&key);
            } else if self
                .actor_registry
                .open(&key, &self.store, &self.dedup_store)
            {
                // The late writes landed without being counted.
                self.mark_admin_snapshot_dirty();
            }
        }
        if family_was_closed && !self.actor_registry.is_family_closed() {
            self.reservation_book.restart_scans();
        }
    }

    pub(super) fn maybe_sweep_idle_actors(&mut self) {
        let now = Instant::now();

        if !self.maintenance_clock.idle_sweep_due(now) {
            return;
        }

        self.sweep_idle_actors_at(now);
    }

    pub(super) fn sweep_idle_actors_at(&mut self, now: Instant) {
        self.read_queues_again();
        self.run_due_queues(now, QUEUE_DUE_BATCH_SIZE);
        let sweep_keys = self
            .actor_registry
            .next_in_rotation(QUEUE_IDLE_SWEEP_BATCH_SIZE);
        for key in sweep_keys {
            if self.actor_registry.is_family_closed() {
                break;
            }
            if self.run_due_work(&key) {
                self.evict_if_idle(&key, now);
            }
        }
        self.settle_arrivals(now);
        self.unload_surplus_empty_actors();
    }

    /// Runs after each request and each sweep. There are therefore never more
    /// queues to unload than were emptied since the last time.
    pub(super) fn unload_surplus_empty_actors(&mut self) {
        for _ in self.max_empty_actors..self.actor_registry.availability.empty_count() {
            let Some(key) = self.actor_registry.availability.longest_unused_empty() else {
                return;
            };
            self.actor_registry.evict(&key);
            self.mark_admin_snapshot_dirty();
        }
    }

    /// Return due messages of the queues that waited longest, loading those
    /// that are only stored. The visit of one queue can close the family, take
    /// long, or show that storage does not work. The others stay due then.
    pub(super) fn run_due_queues(&mut self, now: Instant, limit: usize) {
        let started = Instant::now();
        let registry = &self.actor_registry;
        let due = registry.availability.due(now);
        let due = due.filter(|key| registry.may_do_due_work(key, started));
        let due: Vec<_> = due.take(limit).cloned().collect();
        for key in due {
            if self.actor_registry.is_family_closed() || started.elapsed() >= QUEUE_LOAD_STEP_TIME {
                return;
            }
            if self.actor_registry.may_do_due_work(&key, Instant::now()) {
                self.actor_registry.unlist_due(&key);
                self.run_due_work(&key);
            }
        }
    }

    /// Returns whether the queue could be loaded.
    fn run_due_work(&mut self, key: &QueueKey) -> bool {
        // This is no use of the queue, so it does not keep the actor warm.
        let warm = self
            .actor_registry
            .get_mut(key)
            .map(|mut warm_actor| warm_actor.actor.process_due_work());
        let started = Instant::now();
        let changed = match warm {
            Some(changed) => changed,
            None => match self.with_actor(key, QueueActor::process_due_work) {
                Ok(_) => true,
                Err(error) => {
                    tracing::error!(
                        queue = ?key,
                        error_reason = %error,
                        "Failed to load a queue with due messages"
                    );
                    self.actor_registry
                        .read_failed(key, &error, started.elapsed());
                    return false;
                }
            },
        };
        if changed {
            self.mark_admin_snapshot_dirty();
        }
        true
    }

    fn evict_if_idle(&mut self, key: &QueueKey, now: Instant) {
        let idle = self.actor_registry.get_mut(key).is_some_and(|warm_actor| {
            let counts = warm_actor.actor.live_counts();
            !warm_actor.actor.storage_outcome_is_unknown()
                && now.saturating_duration_since(warm_actor.last_used) >= QUEUE_ACTOR_IDLE_TTL
                && counts.delayed == 0
                && counts.inflight == 0
        });
        if idle {
            self.actor_registry.evict(key);
            self.mark_admin_snapshot_dirty();
        }
    }

    pub(super) fn inspect_dead_letter(
        &mut self,
        key: &QueueKey,
        id: MessageId,
    ) -> Result<Option<crate::domain::projection::QueueDeadLetterSnapshot>, String> {
        self.with_actor(key, |actor| actor.admin_dead_letter(id))
            .map_err(|error| error.to_string())?
    }

    /// Replays a dead-lettered message back into its queue.
    ///
    /// # Errors
    ///
    /// Returns an error when the warm queue actor cannot be recovered or the replay fails.
    pub(super) fn replay_dead_letter(
        &mut self,
        key: &QueueKey,
        id: MessageId,
    ) -> Result<bool, QueueDeadLetterError> {
        self.change_dead_letter(key, |actor| actor.replay_dead_letter(id))
    }

    /// Permanently removes a dead-lettered message from its queue.
    ///
    /// # Errors
    ///
    /// Returns an error when the warm queue actor cannot be recovered or the purge fails.
    pub(super) fn purge_dead_letter(
        &mut self,
        key: &QueueKey,
        id: MessageId,
    ) -> Result<bool, QueueDeadLetterError> {
        self.change_dead_letter(key, |actor| actor.purge_dead_letter(id))
    }

    fn change_dead_letter(
        &mut self,
        key: &QueueKey,
        change: impl FnOnce(&mut QueueActor) -> Result<bool, String>,
    ) -> Result<bool, QueueDeadLetterError> {
        let result = self
            .with_actor(key, |actor| {
                actor.process_due_work();
                if actor.storage_outcome_is_unknown() {
                    let reason = UNSETTLED_WRITE.to_string();
                    return Err(QueueDeadLetterError::NothingChanged(reason));
                }
                change(actor).map_err(|error| {
                    if !actor.storage_outcome_is_unknown() {
                        return QueueDeadLetterError::NothingChanged(error);
                    }
                    tracing::warn!(
                        queue = ?key,
                        error_reason = %error,
                        "Storage did not confirm a dead-letter change"
                    );
                    QueueDeadLetterError::OutcomeUnknown
                })
            })
            .unwrap_or_else(|error| Err(QueueDeadLetterError::NothingChanged(error.to_string())));
        self.mark_admin_snapshot_dirty();
        self.settle_arrivals(Instant::now());
        result
    }
}
