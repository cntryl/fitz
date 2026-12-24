//! Which queues of a family have messages ready, which are due for work, and
//! which are in memory without a message.
//!
//! Every change to a queue in memory ends in `Availability::observe`, whatever
//! request, timer or cleanup caused it. That makes it the one place that sees
//! a message become available. `wakeups.rs` tells subscribers and waiting
//! workers about it.

use super::closed_queues::ClosedQueues;
use super::model::WarmQueueActor;
use crate::domain::actor::stored_summary::StoredQueueSummary;
use crate::domain::{QueueActorLiveCounts, QueueKey};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

/// A later due time than the listed one is not recorded: an early visit costs
/// little, and leases move their due time with every request.
const DUE_TOLERANCE: Duration = Duration::from_millis(1);

/// Messages became available in one queue.
pub(super) struct Arrival {
    pub(super) key: Arc<QueueKey>,
    pub(super) counts: QueueActorLiveCounts,
    /// The queue had nothing ready before, so subscribers get a NOTIFY.
    pub(super) announce: bool,
}

/// Where a queue is listed. Kept with the queue, so that a request that
/// changes no listing does not search the ordered sets.
#[derive(Default)]
pub(super) struct Listing {
    ready: bool,
    due_at: Option<Instant>,
    /// When it was last used, if it is empty.
    empty_since: Option<Instant>,
}

#[derive(Default)]
pub(super) struct Availability {
    pub(super) counts: QueueActorLiveCounts,
    ready: ReadyQueues,
    due: BTreeSet<(Instant, Arc<QueueKey>)>,
    /// Queues in memory without a message, by their last use.
    empty: BTreeSet<(Instant, Arc<QueueKey>)>,
    arrivals: Vec<Arrival>,
    dead_letters_changed: bool,
    pub(super) closed: ClosedQueues,
}

/// Queues with ready messages, in memory or only stored. The queue that was
/// served longest ago comes first, so that wildcard workers reach all of them.
#[derive(Default)]
struct ReadyQueues {
    turns: BTreeMap<Arc<QueueKey>, u64>,
    order: BTreeMap<u64, Arc<QueueKey>>,
    next_turn: u64,
}

impl ReadyQueues {
    fn move_to_end(&mut self, key: &Arc<QueueKey>) {
        self.next_turn += 1;
        if let Some(turn) = self.turns.insert(key.clone(), self.next_turn) {
            self.order.remove(&turn);
        }
        self.order.insert(self.next_turn, key.clone());
    }

    fn remove(&mut self, key: &QueueKey) {
        if let Some(turn) = self.turns.remove(key) {
            self.order.remove(&turn);
        }
    }
}

impl Availability {
    pub(super) fn observe(&mut self, warm: &mut WarmQueueActor, previous: QueueActorLiveCounts) {
        let WarmQueueActor {
            key,
            actor,
            last_used,
            announced,
            listing,
            ..
        } = warm;
        let counts = actor.live_counts();
        self.replace_counts(previous, counts);
        self.dead_letters_changed |= actor.take_dead_letters_changed();
        if let Some(write) = actor.unsettled_write() {
            // What this actor knows is no longer certain.
            self.close(key, listing, write);
            return;
        }
        self.list_ready(key, listing, counts.ready > 0);
        if counts.total() == 0 {
            if previous.total() > 0 {
                actor.release_room();
            }
            self.list_empty(key, listing, *last_used);
        } else {
            self.unlist_empty(key, listing);
        }
        if let Some(due_in) = actor.next_due_in() {
            self.list_due(key, listing, Instant::now() + due_in);
        }
        if actor.take_ready_arrival() || counts.ready == 0 {
            self.arrive(key, counts, announced);
        }
    }

    /// Messages may have become available in this queue.
    pub(super) fn arrive(
        &mut self,
        key: &Arc<QueueKey>,
        counts: QueueActorLiveCounts,
        announced: &mut bool,
    ) {
        let had_messages = std::mem::replace(announced, counts.ready > 0);
        if counts.ready > 0 {
            self.arrivals.push(Arrival {
                key: key.clone(),
                counts,
                announce: !had_messages,
            });
        }
    }

    /// Offer no message of this queue until storage has settled `write`.
    pub(super) fn close(&mut self, key: &Arc<QueueKey>, listing: &mut Listing, write: u64) {
        self.list_ready(key, listing, false);
        self.unlist_due(key, listing);
        self.unlist_empty(key, listing);
        self.closed.close(key.clone(), write);
    }

    pub(super) fn replace_counts(
        &mut self,
        previous: QueueActorLiveCounts,
        next: QueueActorLiveCounts,
    ) {
        let total = &mut self.counts;
        total.ready = total.ready - previous.ready + next.ready;
        total.delayed = total.delayed - previous.delayed + next.delayed;
        total.inflight = total.inflight - previous.inflight + next.inflight;
        total.dead_letters = total.dead_letters - previous.dead_letters + next.dead_letters;
    }

    pub(super) fn list_ready(&mut self, key: &Arc<QueueKey>, listing: &mut Listing, ready: bool) {
        if ready && !listing.ready {
            self.ready.move_to_end(key);
        } else if !ready && listing.ready {
            self.ready.remove(key);
        }
        listing.ready = ready;
    }

    pub(super) fn list_stored(
        &mut self,
        key: &Arc<QueueKey>,
        listing: &mut Listing,
        summary: &StoredQueueSummary,
    ) {
        self.list_ready(key, listing, summary.counts.ready > 0);
        self.unlist_due(key, listing);
        if let Some(due_at) = summary.due_at_ms.and_then(instant_at_epoch_ms) {
            self.list_due(key, listing, due_at);
        }
    }

    pub(super) fn list_due(&mut self, key: &Arc<QueueKey>, listing: &mut Listing, at: Instant) {
        if let Some(listed) = listing.due_at {
            if at + DUE_TOLERANCE >= listed {
                return;
            }
            self.due.remove(&(listed, key.clone()));
        }
        self.due.insert((at, key.clone()));
        listing.due_at = Some(at);
    }

    pub(super) fn unlist_due(&mut self, key: &Arc<QueueKey>, listing: &mut Listing) {
        if let Some(listed) = listing.due_at.take() {
            self.due.remove(&(listed, key.clone()));
        }
    }

    fn list_empty(&mut self, key: &Arc<QueueKey>, listing: &mut Listing, last_used: Instant) {
        if listing.empty_since != Some(last_used) {
            self.unlist_empty(key, listing);
            self.empty.insert((last_used, key.clone()));
            listing.empty_since = Some(last_used);
        }
    }

    pub(super) fn unlist_empty(&mut self, key: &Arc<QueueKey>, listing: &mut Listing) {
        if let Some(listed) = listing.empty_since.take() {
            self.empty.remove(&(listed, key.clone()));
        }
    }

    pub(super) fn empty_count(&self) -> usize {
        self.empty.len()
    }

    /// The empty queue in memory whose last use is the longest ago.
    pub(super) fn longest_unused_empty(&self) -> Option<Arc<QueueKey>> {
        self.empty.first().map(|(_, key)| key.clone())
    }

    /// Queues that are due at `now`, longest due first.
    pub(super) fn due(&self, now: Instant) -> impl Iterator<Item = &Arc<QueueKey>> {
        self.due
            .iter()
            .take_while(move |(due_at, _)| *due_at <= now)
            .map(|(_, key)| key)
    }

    pub(super) fn dead_letters_changed(&mut self) {
        self.dead_letters_changed = true;
    }

    pub(super) fn has_changed_dead_letters(&self) -> bool {
        self.dead_letters_changed
    }

    pub(super) fn take_dead_letters_changed(&mut self) -> bool {
        std::mem::take(&mut self.dead_letters_changed)
    }

    pub(super) fn take_arrivals(&mut self) -> Vec<Arrival> {
        std::mem::take(&mut self.arrivals)
    }

    pub(super) fn keep_arrivals(&mut self, arrivals: Vec<Arrival>) {
        self.arrivals = arrivals;
    }

    /// Put a queue behind all others for the next wildcard RESERVE.
    pub(super) fn end_turn(&mut self, key: &Arc<QueueKey>) {
        if self.ready.turns.contains_key(key) {
            self.ready.move_to_end(key);
        }
    }

    pub(super) fn last_turn(&self) -> u64 {
        self.ready.next_turn
    }

    pub(super) fn ready_count(&self) -> usize {
        self.ready.order.len()
    }

    /// Ready queues whose turn comes after `after`, up to `last`.
    pub(super) fn ready_in_turn(
        &self,
        after: u64,
        last: u64,
    ) -> impl Iterator<Item = (u64, &Arc<QueueKey>)> {
        let turns = (after < last).then(|| {
            self.ready
                .order
                .range((Bound::Excluded(after), Bound::Included(last)))
        });
        turns.into_iter().flatten().map(|(turn, key)| (*turn, key))
    }

    /// Ready queues in the order of their names, for a scan in several steps
    /// that visits each of them once.
    pub(super) fn ready_by_name<'a>(
        &'a self,
        after: Option<&'a QueueKey>,
    ) -> impl Iterator<Item = &'a Arc<QueueKey>> {
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        self.ready
            .turns
            .range::<QueueKey, _>((start, Bound::Unbounded))
            .map(|(key, _)| key)
    }
}

/// `None` when the time is too far away to be scheduled.
fn instant_at_epoch_ms(epoch_ms: u64) -> Option<Instant> {
    let since_epoch = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    Instant::now().checked_add(Duration::from_millis(epoch_ms).saturating_sub(since_epoch))
}
