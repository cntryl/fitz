//! Queue actors in memory, summaries of queues that are only stored, and the
//! bounded idle-sweep rotation.

use super::availability::{Availability, Listing};
use super::load_retries::LoadRetries;
use super::model::{WarmQueueActor, QUEUE_LOAD_RETRY_INTERVAL};
use super::stored_ages::StoredAges;
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::actor::stored_summary::StoredQueueSummary;
use crate::domain::protocol::UNSETTLED_WRITE;
use crate::domain::{QueueActor, QueueActorLiveCounts, QueueKey};
use crate::utils::idempotency::DedupStore;
use std::collections::{HashMap, VecDeque};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct QueueActorRegistry {
    max_attempts: Option<std::num::NonZeroU32>,
    retention: crate::domain::retention::QueueRetention,
    actors: HashMap<Arc<QueueKey>, WarmQueueActor>,
    stored: HashMap<Arc<QueueKey>, StoredQueue>,
    stored_ages: StoredAges,
    pub(super) availability: Availability,
    idle_sweep_keys: VecDeque<Arc<QueueKey>>,
    pub(super) load_retries: LoadRetries,
}

/// Why a queue cannot be used.
#[derive(Debug)]
pub(super) enum QueueAccessError {
    /// Storage may still apply an earlier write. Nothing was done.
    Unsettled,
    NotLoaded(String),
}

impl std::fmt::Display for QueueAccessError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unsettled => UNSETTLED_WRITE,
            Self::NotLoaded(error) => error,
        })
    }
}

/// A queue whose messages are in storage while it has no actor.
struct StoredQueue {
    summary: StoredQueueSummary,
    /// Subscribers know that it has ready messages.
    announced: bool,
    listing: Listing,
}

impl QueueActorRegistry {
    pub(super) fn new(
        max_attempts: Option<std::num::NonZeroU32>,
        retention: crate::domain::retention::QueueRetention,
        stored: impl Iterator<Item = (QueueKey, StoredQueueSummary)>,
    ) -> Self {
        let mut registry = Self {
            max_attempts,
            retention,
            ..Self::default()
        };
        // The queue that has waited longest has the first turn.
        let mut stored: Vec<_> = stored.collect();
        stored.sort_by(|(left, left_summary), (right, right_summary)| {
            (left_summary.oldest_ready_at_ms, left).cmp(&(right_summary.oldest_ready_at_ms, right))
        });
        for (key, summary) in stored {
            // Nobody can have subscribed yet. SUBSCRIBE reports these queues.
            let announced = summary.counts.ready > 0;
            registry
                .availability
                .replace_counts(QueueActorLiveCounts::default(), summary.counts);
            registry.store_summary(Arc::new(key), summary, announced, Listing::default());
        }
        registry
    }

    /// Keep a summary for a queue without an actor. Its counts are part of the
    /// totals already.
    fn store_summary(
        &mut self,
        key: Arc<QueueKey>,
        summary: StoredQueueSummary,
        announced: bool,
        mut listing: Listing,
    ) {
        self.availability.list_stored(&key, &mut listing, &summary);
        self.stored_ages.add(&summary);
        self.stored.insert(
            key,
            StoredQueue {
                summary,
                announced,
                listing,
            },
        );
    }

    /// Run `operation` on a queue, loading it from storage when it has no
    /// actor. A closed queue that has one only uses its leases.
    pub(super) fn with_actor<R>(
        &mut self,
        key: &QueueKey,
        store: &QueueStore,
        dedup_store: &Arc<DedupStore>,
        operation: impl FnOnce(&mut QueueActor) -> R,
    ) -> Result<R, QueueAccessError> {
        if self.is_family_closed() || (self.is_closed(key) && !self.is_warm(key)) {
            return Err(QueueAccessError::Unsettled);
        }
        if let Some(mut actor) = self.get_mut(key) {
            actor.last_used = Instant::now();
            return Ok(operation(&mut actor.actor));
        }

        let actor = self.load(key, store, dedup_store).inspect_err(|_| {
            self.relist_due(key, Instant::now() + QUEUE_LOAD_RETRY_INTERVAL);
        })?;
        self.insert(key, actor);
        let mut actor = self
            .get_mut(key)
            .ok_or_else(|| QueueAccessError::NotLoaded("Queue actor was not registered".into()))?;
        Ok(operation(&mut actor.actor))
    }

    fn load(
        &mut self,
        key: &QueueKey,
        store: &QueueStore,
        dedup_store: &Arc<DedupStore>,
    ) -> Result<QueueActor, QueueAccessError> {
        let last_write = store.last_unsettled_write();
        QueueActor::try_new(
            key.family,
            key.clone(),
            store.clone(),
            self.max_attempts.map(std::num::NonZeroU32::get),
            dedup_store.clone(),
        )
        .map(|actor| actor.with_retention(self.retention))
        .map_err(|error| {
            let write = store.last_unsettled_write();
            if write == last_write {
                return QueueAccessError::NotLoaded(error);
            }
            // Loading can write the index again, and that was not confirmed.
            self.close_without_actor(key, write);
            QueueAccessError::Unsettled
        })
    }

    fn close_without_actor(&mut self, key: &QueueKey, write: u64) {
        if let Some((key, mut stored)) = self.stored.remove_entry(key) {
            self.availability.close(&key, &mut stored.listing, write);
            self.stored.insert(key, stored);
        } else {
            self.availability.closed.close(Arc::new(key.clone()), write);
        }
    }

    /// Read the closed queues again whose unconfirmed writes storage has
    /// settled, and open them. Returns whether there were any.
    ///
    /// Requests did not find these queues while they were closed. Their
    /// messages therefore count as new, for waiting workers and all subscribers.
    pub(super) fn open_settled(
        &mut self,
        now: Instant,
        store: &QueueStore,
        dedup_store: &Arc<DedupStore>,
    ) -> bool {
        let settled = self
            .availability
            .closed
            .settled(store.settled_writes(), now);
        for key in &settled {
            let started = Instant::now();
            if let Err(error) = self.open(key, store, dedup_store) {
                tracing::error!(
                    domain = "queue",
                    queue = ?key,
                    error_reason = %error,
                    "Failed to read a queue again after an unconfirmed write"
                );
                let retry_at = self
                    .load_retries
                    .schedule(Instant::now(), started.elapsed());
                self.availability.closed.retry_at(key, retry_at);
            }
        }
        !settled.is_empty()
    }

    fn open(
        &mut self,
        key: &QueueKey,
        store: &QueueStore,
        dedup_store: &Arc<DedupStore>,
    ) -> Result<(), QueueAccessError> {
        if self.is_warm(key) {
            let mut actor = self.load(key, store, dedup_store)?;
            self.availability.closed.open(key);
            if let Some(mut warm) = self.get_mut(key) {
                actor.adopt_leases(&warm.actor);
                warm.actor = actor;
                warm.announced = false;
            }
            return Ok(());
        }
        self.availability.closed.open(key);
        // Only its index was written, so the summary is still right.
        if let Some((key, mut stored)) = self.stored.remove_entry(key) {
            self.availability
                .list_stored(&key, &mut stored.listing, &stored.summary);
            stored.announced = false;
            let counts = stored.summary.counts;
            self.availability
                .arrive(&key, counts, &mut stored.announced);
            self.stored.insert(key, stored);
        }
        Ok(())
    }

    /// Replace the summary of a queue by its actor.
    fn insert(&mut self, key: &QueueKey, actor: QueueActor) {
        let (key, announced, listing, previous) = match self.stored.remove_entry(key) {
            Some((key, stored)) => {
                self.stored_ages.remove(&stored.summary);
                (key, stored.announced, stored.listing, stored.summary.counts)
            }
            None => (
                Arc::new(key.clone()),
                false,
                Listing::default(),
                QueueActorLiveCounts::default(),
            ),
        };
        self.availability
            .replace_counts(previous, actor.live_counts());
        self.idle_sweep_keys.push_back(key.clone());
        self.actors.insert(
            key.clone(),
            WarmQueueActor {
                key,
                actor,
                last_used: Instant::now(),
                announced,
                listing,
            },
        );
    }

    /// The due work of this queue could not be done, because reading it failed
    /// after `took`.
    pub(super) fn retry_due_work_later(&mut self, key: &QueueKey, took: Duration) {
        let retry_at = self.load_retries.schedule(Instant::now(), took);
        self.relist_due(key, retry_at);
    }

    fn relist_due(&mut self, key: &QueueKey, at: Instant) {
        let Some((key, mut stored)) = self.stored.remove_entry(key) else {
            return;
        };
        self.availability.unlist_due(&key, &mut stored.listing);
        if !self.availability.closed.contains(&key) {
            self.availability.list_due(&key, &mut stored.listing, at);
        }
        self.stored.insert(key, stored);
    }

    fn unload(&mut self, key: &QueueKey) {
        let Some((key, warm)) = self.actors.remove_entry(key) else {
            return;
        };
        let summary = warm.actor.stored_summary();
        self.availability
            .replace_counts(warm.actor.live_counts(), summary.counts);
        if summary.counts.dead_letters > 0 {
            self.availability.dead_letters_changed();
        }
        self.store_summary(key, summary, warm.announced, warm.listing);
    }

    /// Take a queue out of memory, and forget it when it holds no messages.
    /// The sweep took it from the rotation, or it was loaded just now.
    ///
    /// A closed queue stays, because its summary would not be certain.
    pub(super) fn evict(&mut self, key: &QueueKey) {
        if self.is_closed(key) {
            return;
        }
        self.unload(key);
        if self
            .idle_sweep_keys
            .back()
            .is_some_and(|last| last.as_ref() == key)
        {
            self.idle_sweep_keys.pop_back();
        }
        if self
            .stored
            .get(key)
            .is_some_and(|stored| stored.summary.counts.total() == 0)
        {
            self.forget(key);
        }
    }

    fn forget(&mut self, key: &QueueKey) {
        if let Some((key, mut stored)) = self.stored.remove_entry(key) {
            self.stored_ages.remove(&stored.summary);
            self.availability.unlist_due(&key, &mut stored.listing);
            self.availability
                .list_ready(&key, &mut stored.listing, false);
        }
    }

    pub(super) fn take_idle_sweep_batch(&mut self, limit: usize) -> Vec<Arc<QueueKey>> {
        let count = self.idle_sweep_keys.len().min(limit);
        self.idle_sweep_keys.drain(..count).collect()
    }

    pub(super) fn requeue_idle_key(&mut self, key: Arc<QueueKey>) {
        self.idle_sweep_keys.push_back(key);
    }

    /// Take a due queue off the list. Its visit lists it again if necessary.
    pub(super) fn unlist_due(&mut self, key: &Arc<QueueKey>) {
        if let Some(warm) = self.actors.get_mut(key) {
            self.availability.unlist_due(key, &mut warm.listing);
        } else if let Some(stored) = self.stored.get_mut(key) {
            self.availability.unlist_due(key, &mut stored.listing);
        }
    }

    #[cfg(test)]
    pub(super) fn get(&self, key: &QueueKey) -> Option<&WarmQueueActor> {
        self.actors.get(key)
    }

    pub(super) fn get_mut(&mut self, key: &QueueKey) -> Option<QueueActorMut<'_>> {
        let warm = self.actors.get_mut(key)?;
        Some(QueueActorMut::new(warm, &mut self.availability))
    }

    /// A worker that reserves after a NOTIFY got nothing, because the messages
    /// it was told about had expired or could not be read. Send another NOTIFY
    /// when the queue finds a live message.
    pub(super) fn announce_next_arrival(&mut self, key: &QueueKey) {
        if let Some(warm) = self.actors.get_mut(key) {
            warm.announced &= !warm.actor.is_rechecking_ready_head();
        }
    }

    pub(super) fn is_family_closed(&self) -> bool {
        self.availability.closed.is_whole_family()
    }

    pub(super) fn is_closed(&self, key: &QueueKey) -> bool {
        self.availability.closed.contains(key)
    }

    pub(super) fn is_warm(&self, key: &QueueKey) -> bool {
        self.actors.contains_key(key)
    }

    pub(super) fn counts_of(&self, key: &QueueKey) -> QueueActorLiveCounts {
        self.actors.get(key).map_or_else(
            || {
                self.stored
                    .get(key)
                    .map_or_else(QueueActorLiveCounts::default, |stored| {
                        stored.summary.counts
                    })
            },
            |warm| warm.actor.live_counts(),
        )
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&QueueKey, &WarmQueueActor)> {
        self.actors.iter().map(|(key, actor)| (&**key, actor))
    }

    pub(super) fn for_each_mut(&mut self, mut update: impl FnMut(&mut WarmQueueActor)) {
        for warm in self.actors.values_mut() {
            let mut actor = QueueActorMut::new(warm, &mut self.availability);
            update(&mut actor);
        }
    }

    pub(super) fn live_counts(&self) -> QueueActorLiveCounts {
        self.availability.counts
    }

    /// Enqueue times of the oldest ready and the oldest waiting message among
    /// queues that are only stored.
    pub(super) fn oldest_stored_at_ms(&self) -> (Option<u64>, Option<u64>) {
        self.stored_ages.oldest_at_ms()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.actors.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.actors.is_empty()
    }

    /// Queues that a wildcard RESERVE or SUBSCRIBE can find.
    #[cfg(test)]
    pub(super) fn known_count(&self) -> usize {
        self.actors.len() + self.stored.len()
    }

    pub(super) fn is_known(&self, key: &QueueKey) -> bool {
        self.actors.contains_key(key) || self.stored.contains_key(key)
    }

    #[cfg(test)]
    pub(super) fn insert_for_tests(&mut self, key: &QueueKey, actor: QueueActor) {
        self.unload(key);
        self.insert(key, actor);
        drop(self.get_mut(key));
    }

    #[cfg(test)]
    pub(super) fn age_all_for_tests(&mut self, last_used: Instant) {
        for actor in self.actors.values_mut() {
            actor.last_used = last_used;
        }
    }
}

/// All mutations of a warm actor are observed before returning.
pub(super) struct QueueActorMut<'a> {
    warm: &'a mut WarmQueueActor,
    availability: &'a mut Availability,
    previous: QueueActorLiveCounts,
}

impl<'a> QueueActorMut<'a> {
    fn new(warm: &'a mut WarmQueueActor, availability: &'a mut Availability) -> Self {
        let previous = warm.actor.live_counts();
        Self {
            warm,
            availability,
            previous,
        }
    }
}

impl Deref for QueueActorMut<'_> {
    type Target = WarmQueueActor;

    fn deref(&self) -> &Self::Target {
        self.warm
    }
}

impl DerefMut for QueueActorMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.warm
    }
}

impl Drop for QueueActorMut<'_> {
    fn drop(&mut self) {
        self.availability.observe(self.warm, self.previous);
    }
}
