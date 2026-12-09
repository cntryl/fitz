//! Warm Queue actors and their bounded idle-sweep rotation.

use super::model::WarmQueueActor;
use crate::domain::{QueueActor, QueueActorLiveCounts, QueueKey};
use std::collections::{hash_map::Entry, HashMap, VecDeque};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Instant;

#[derive(Default)]
pub(super) struct QueueActorRegistry {
    max_attempts: Option<std::num::NonZeroU32>,
    retention: crate::domain::retention::QueueRetention,
    actors: HashMap<QueueKey, WarmQueueActor>,
    counts: QueueActorLiveCounts,
    idle_sweep_keys: VecDeque<QueueKey>,
}

impl QueueActorRegistry {
    pub(super) fn new(
        max_attempts: Option<std::num::NonZeroU32>,
        retention: crate::domain::retention::QueueRetention,
    ) -> Self {
        Self {
            max_attempts,
            retention,
            ..Self::default()
        }
    }

    pub(super) fn with_actor<R>(
        &mut self,
        key: &QueueKey,
        store: &crate::domain::actor::recovery_store::QueueStore,
        dedup_store: &Arc<crate::utils::idempotency::DedupStore>,
        operation: impl FnOnce(&mut QueueActor) -> R,
    ) -> Result<(R, bool), String> {
        let now = Instant::now();
        match self.actors.entry(key.clone()) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().last_used = now;
                let mut actor = QueueActorMut::new(entry.get_mut(), &mut self.counts);
                Ok((operation(&mut actor.actor), false))
            }
            Entry::Vacant(entry) => {
                let actor = QueueActor::try_new(
                    key.family,
                    key.clone(),
                    store.clone(),
                    self.max_attempts.map(std::num::NonZeroU32::get),
                    dedup_store.clone(),
                )?
                .with_retention(self.retention);
                let warm_actor = entry.insert(WarmQueueActor {
                    actor,
                    last_used: now,
                });
                self.idle_sweep_keys.push_back(key.clone());
                let mut actor = QueueActorMut {
                    warm: warm_actor,
                    counts: &mut self.counts,
                    previous: QueueActorLiveCounts::default(),
                };
                Ok((operation(&mut actor.actor), true))
            }
        }
    }

    pub(super) fn take_idle_sweep_batch(&mut self, limit: usize) -> Vec<QueueKey> {
        let count = self.idle_sweep_keys.len().min(limit);
        self.idle_sweep_keys.drain(..count).collect()
    }

    pub(super) fn requeue_idle_key(&mut self, key: QueueKey) {
        self.idle_sweep_keys.push_back(key);
    }

    pub(super) fn get(&self, key: &QueueKey) -> Option<&WarmQueueActor> {
        self.actors.get(key)
    }

    pub(super) fn get_mut(&mut self, key: &QueueKey) -> Option<QueueActorMut<'_>> {
        let actor = self.actors.get_mut(key)?;
        Some(QueueActorMut::new(actor, &mut self.counts))
    }

    pub(super) fn remove(&mut self, key: &QueueKey) -> Option<WarmQueueActor> {
        let removed = self.actors.remove(key);
        if let Some(actor) = &removed {
            self.idle_sweep_keys.retain(|candidate| candidate != key);
            replace_counts(
                &mut self.counts,
                actor.actor.live_counts(),
                QueueActorLiveCounts::default(),
            );
        }
        removed
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&QueueKey, &WarmQueueActor)> {
        self.actors.iter()
    }

    pub(super) fn for_each_mut(&mut self, mut update: impl FnMut(&QueueKey, &mut WarmQueueActor)) {
        for (key, actor) in &mut self.actors {
            let mut actor = QueueActorMut::new(actor, &mut self.counts);
            update(key, &mut actor);
        }
    }

    pub(super) fn live_counts(&self) -> QueueActorLiveCounts {
        self.counts
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.actors.len()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.actors.is_empty()
    }

    #[cfg(test)]
    pub(super) fn insert_for_tests(&mut self, key: QueueKey, actor: QueueActor) {
        let next = actor.live_counts();
        let previous = self
            .actors
            .insert(
                key.clone(),
                WarmQueueActor {
                    actor,
                    last_used: Instant::now(),
                },
            )
            .map_or_else(QueueActorLiveCounts::default, |old| old.actor.live_counts());
        replace_counts(&mut self.counts, previous, next);
        self.idle_sweep_keys.push_back(key);
    }

    #[cfg(test)]
    pub(super) fn age_all_for_tests(&mut self, last_used: Instant) {
        for actor in self.actors.values_mut() {
            actor.last_used = last_used;
        }
    }
}

/// All mutations of a warm actor update the family totals before returning.
pub(super) struct QueueActorMut<'a> {
    warm: &'a mut WarmQueueActor,
    counts: &'a mut QueueActorLiveCounts,
    previous: QueueActorLiveCounts,
}

impl<'a> QueueActorMut<'a> {
    fn new(warm: &'a mut WarmQueueActor, counts: &'a mut QueueActorLiveCounts) -> Self {
        let previous = warm.actor.live_counts();
        Self {
            warm,
            counts,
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
        replace_counts(self.counts, self.previous, self.warm.actor.live_counts());
    }
}

fn replace_counts(
    total: &mut QueueActorLiveCounts,
    previous: QueueActorLiveCounts,
    next: QueueActorLiveCounts,
) {
    total.ready = total.ready - previous.ready + next.ready;
    total.delayed = total.delayed - previous.delayed + next.delayed;
    total.inflight = total.inflight - previous.inflight + next.inflight;
    total.dead_letters = total.dead_letters - previous.dead_letters + next.dead_letters;
}
