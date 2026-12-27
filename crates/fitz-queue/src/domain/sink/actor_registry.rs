//! Queue actors in memory, summaries of queues that are only stored, and the
//! bounded idle-sweep rotation.

use super::availability::{Availability, Listing};
use super::load_retries::LoadRetries;
use super::model::WarmQueueActor;
use super::stored_ages::StoredAges;
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::actor::stored_summary::StoredQueueSummary;
use crate::domain::protocol::UNSETTLED_WRITE;
use crate::domain::{QueueActor, QueueActorLiveCounts, QueueKey};
use crate::utils::idempotency::DedupStore;
use std::collections::{BTreeMap, HashMap};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct QueueActorRegistry {
    pub(super) activity: Option<fitz_core::observability::activity::Writer>,
    max_attempts: Option<std::num::NonZeroU32>,
    retention: crate::domain::retention::QueueRetention,
    /// Boxed, because a map keeps the room for the most entries it ever had.
    actors: HashMap<Arc<QueueKey>, Box<WarmQueueActor>>,
    stored: HashMap<Arc<QueueKey>, StoredQueue>,
    stored_ages: StoredAges,
    pub(super) availability: Availability,
    /// The queues in memory. The sweep visits them in turn.
    rotation: BTreeMap<u64, Arc<QueueKey>>,
    last_place: u64,
    load_retries: LoadRetries,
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
        activity: fitz_core::observability::activity::Writer,
    ) -> Self {
        let mut registry = Self {
            activity: Some(activity),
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

        let actor = self
            .load(key, store, dedup_store)
            .inspect_err(|_| self.read_again_later(key))?;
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
        .inspect(|_| self.load_retries.succeeded(key))
        .map(|actor| actor.with_retention(self.retention))
        .map_err(|error| {
            let write = store.last_unsettled_write();
            if write == last_write {
                return QueueAccessError::NotLoaded(error);
            }
            // The queue could be read, but loading can write the index again,
            // and that was not confirmed.
            self.load_retries.succeeded(key);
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

    /// A closed queue whose unconfirmed writes storage has settled up to
    /// `settled`, or a queue that could not be read and has its turn.
    pub(super) fn next_to_read(&self, now: Instant, settled: u64) -> Option<Arc<QueueKey>> {
        let closed = &self.availability.closed;
        // Queues that are only stored cannot be used while the family is closed.
        let family_is_closed = self.is_family_closed();
        let can_be_read = |key: &QueueKey| {
            closed.is_settled(key, settled) || !(family_is_closed || closed.contains(key))
        };
        let new = if self.load_retries.may_read_new(now) {
            closed
                .keys()
                .find(|key| can_be_read(key) && !self.load_retries.contains(key))
        } else {
            None
        };
        new.or_else(|| self.load_retries.next(now, can_be_read))
            .cloned()
    }

    /// Read a closed queue again and open it. Returns whether that worked.
    ///
    /// Requests did not find the queue while it was closed. Its messages
    /// therefore count as new, for waiting workers and all subscribers.
    pub(super) fn open(
        &mut self,
        key: &QueueKey,
        store: &QueueStore,
        dedup_store: &Arc<DedupStore>,
    ) -> bool {
        let started = Instant::now();
        let Err(error) = self.try_open(key, store, dedup_store) else {
            return true;
        };
        tracing::error!(
            domain = "queue",
            queue = ?key,
            error_reason = %error,
            "Failed to read a queue again after an unconfirmed write"
        );
        self.read_failed(key, &error, started.elapsed());
        false
    }

    fn try_open(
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
    fn insert(&mut self, key: &QueueKey, mut actor: QueueActor) {
        actor.activity.clone_from(&self.activity);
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
        let place = self.join_rotation(key.clone());
        self.actors.insert(
            key.clone(),
            Box::new(WarmQueueActor {
                key,
                actor,
                last_used: Instant::now(),
                place,
                announced,
                listing,
            }),
        );
    }

    /// A sweep could not read this queue. A queue whose new index was not
    /// confirmed is another case: it is closed until storage has settled that.
    pub(super) fn read_failed(&mut self, key: &QueueKey, error: &QueueAccessError, took: Duration) {
        if matches!(error, QueueAccessError::NotLoaded(_)) {
            self.load_retries.failed(key, Instant::now(), took);
        }
    }

    /// A stored queue could not be read. Waiting requests may need its messages.
    fn read_again_later(&mut self, key: &QueueKey) {
        if self.is_closed(key) {
            return;
        }
        if let Some((key, mut stored)) = self.stored.remove_entry(key) {
            // It is read when it has its turn.
            self.availability.unlist_due(&key, &mut stored.listing);
            self.load_retries.add(&key);
            self.stored.insert(key, stored);
        }
    }

    /// Whether the due work of this queue may be done now. A queue in memory
    /// does not have to be read for that.
    pub(super) fn may_do_due_work(&self, key: &QueueKey, now: Instant) -> bool {
        self.is_warm(key) || self.load_retries.may_read_new(now)
    }

    fn unload(&mut self, key: &QueueKey) {
        let Some((key, mut warm)) = self.actors.remove_entry(key) else {
            return;
        };
        self.rotation.remove(&warm.place);
        self.availability.unlist_empty(&key, &mut warm.listing);
        let summary = warm.actor.stored_summary();
        self.availability
            .replace_counts(warm.actor.live_counts(), summary.counts);
        if summary.counts.dead_letters > 0 {
            self.availability.dead_letters_changed();
        }
        self.store_summary(key, summary, warm.announced, warm.listing);
    }

    /// Take a queue out of memory, and forget it when it holds no messages.
    ///
    /// A closed queue stays, because its summary would not be certain.
    pub(super) fn evict(&mut self, key: &QueueKey) {
        if self.is_closed(key) {
            return;
        }
        self.unload(key);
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

    /// The next queues in memory for the idle sweep. They go to the end of the
    /// rotation.
    pub(super) fn next_in_rotation(&mut self, limit: usize) -> Vec<Arc<QueueKey>> {
        let next: Vec<_> = self.rotation.values().take(limit).cloned().collect();
        for key in &next {
            let place = self.join_rotation(key.clone());
            if let Some(warm) = self.actors.get_mut(key) {
                let previous = std::mem::replace(&mut warm.place, place);
                self.rotation.remove(&previous);
            }
        }
        next
    }

    /// Returns the queue's place at the end of the rotation.
    fn join_rotation(&mut self, key: Arc<QueueKey>) -> u64 {
        self.last_place += 1;
        self.rotation.insert(self.last_place, key);
        self.last_place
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
        self.actors.get(key).map(|warm| &**warm)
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

    /// Storage failed a RESERVE of this queue, which will report its ready
    /// messages again.
    pub(super) fn is_rechecking(&self, key: &QueueKey) -> bool {
        self.actors
            .get(key)
            .is_some_and(|warm| warm.actor.is_rechecking_ready_head())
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
        self.actors.iter().map(|(key, actor)| (&**key, &**actor))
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

    /// Bytes that the lists of queues take, without what they point to.
    #[cfg(test)]
    pub(super) fn list_bytes_for_tests(&self) -> usize {
        fn bytes<K, V>(map: &HashMap<K, V>) -> usize {
            map.capacity() * std::mem::size_of::<(K, V)>()
        }
        bytes(&self.actors) + bytes(&self.stored)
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
