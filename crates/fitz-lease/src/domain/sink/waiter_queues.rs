//! FIFO queues of the acquires waiting for held keys.

use super::deadlines::Deadlines;
use super::model::PendingAcquire;
use crate::domain::protocol::LeaseKey;
use std::collections::{HashMap, VecDeque};
use std::time::Instant;

/// Waiting acquires per key. A key with no waiters has no queue.
#[derive(Default)]
pub(super) struct WaiterQueues {
    queues: HashMap<LeaseKey, VecDeque<PendingAcquire>>,
    /// Waiters across all queues.
    total: usize,
    /// Each waiter's timeout, by key and queued token.
    deadlines: Deadlines<(LeaseKey, u64)>,
}

impl WaiterQueues {
    pub(super) fn total(&self) -> usize {
        self.total
    }

    pub(super) fn get(&self, key: &LeaseKey) -> Option<&VecDeque<PendingAcquire>> {
        self.queues.get(key)
    }

    pub(super) fn depth(&self, key: &LeaseKey) -> usize {
        self.get(key).map_or(0, VecDeque::len)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (&LeaseKey, &PendingAcquire)> {
        self.queues
            .iter()
            .flat_map(|(key, queue)| queue.iter().map(move |waiter| (key, waiter)))
    }

    pub(super) fn push(&mut self, key: LeaseKey, waiter: PendingAcquire) {
        self.deadlines
            .push(waiter.expires_at, (key.clone(), waiter.queued_token));
        self.queues.entry(key).or_default().push_back(waiter);
        self.total += 1;
    }

    /// Remove the waiter at the front of `key`'s queue.
    pub(super) fn hold_request(
        &mut self,
        key: &LeaseKey,
        token: u64,
        request: fitz_core::runtime::GuardedRequest,
    ) {
        // The family just pushed this waiter and cannot process another command
        // between sending Queued and assigning the final answer.
        let waiter = self
            .queues
            .get_mut(key)
            .and_then(VecDeque::back_mut)
            .filter(|waiter| waiter.queued_token == token)
            .expect("newly queued ACQUIRE");
        waiter.request = Some(request);
    }

    pub(super) fn pop(&mut self, key: &LeaseKey) -> Option<PendingAcquire> {
        self.update(key, VecDeque::pop_front).flatten()
    }

    /// Remove the waiter holding `queued_token`, wherever it is in the queue.
    pub(super) fn remove(&mut self, key: &LeaseKey, queued_token: u64) -> Option<PendingAcquire> {
        self.update(key, |queue| {
            let index = queue
                .iter()
                .position(|waiter| waiter.queued_token == queued_token)?;
            queue.remove(index)
        })
        .flatten()
    }

    /// Remove `key`'s waiters that have timed out by `now`, oldest first.
    pub(super) fn take_expired_for(
        &mut self,
        key: &LeaseKey,
        now: Instant,
    ) -> VecDeque<PendingAcquire> {
        self.update(key, |queue| drain_expired(queue, now))
            .unwrap_or_default()
    }

    /// Remove every waiter that has timed out by `now`, earliest first.
    pub(super) fn take_expired(&mut self, now: Instant) -> Vec<(LeaseKey, PendingAcquire)> {
        let mut expired = Vec::new();
        while let Some((_, (key, queued_token))) = self.deadlines.pop_due(now) {
            if let Some(waiter) = self.remove(&key, queued_token) {
                expired.push((key, waiter));
            }
        }
        expired
    }

    /// Change one queue, keeping the total and dropping the queue once empty.
    fn update<T>(
        &mut self,
        key: &LeaseKey,
        change: impl FnOnce(&mut VecDeque<PendingAcquire>) -> T,
    ) -> Option<T> {
        let queue = self.queues.get_mut(key)?;
        let before = queue.len();
        let result = change(queue);
        let after = queue.len();
        self.total -= before - after;
        if after == 0 {
            self.queues.remove(key);
        }
        if self.deadlines.is_crowded(self.total) {
            let waiters = self.queues.iter().flat_map(|(key, queue)| {
                queue
                    .iter()
                    .map(move |waiter| (waiter.expires_at, (key.clone(), waiter.queued_token)))
            });
            self.deadlines.reset(waiters);
        }
        Some(result)
    }
}

fn drain_expired(queue: &mut VecDeque<PendingAcquire>, now: Instant) -> VecDeque<PendingAcquire> {
    if queue.iter().all(|waiter| waiter.expires_at > now) {
        return VecDeque::new();
    }
    let (expired, waiting) = std::mem::take(queue)
        .into_iter()
        .partition(|waiter| waiter.expires_at <= now);
    *queue = waiting;
    expired
}

#[cfg(test)]
mod tests {
    use super::*;
    use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
    use fitz_core::runtime::ClientChannel;
    use std::time::Duration;

    fn key(resource: &str) -> LeaseKey {
        LeaseKey::from_parts(RouteFamily::new(1), "acme", "locks", resource)
    }

    fn waiter(queued_token: u64, expires_at: Instant) -> PendingAcquire {
        let family = RouteFamily::new(1);
        let address = RouteAddress::new(family, Route::new("inbox://session/7"));
        PendingAcquire {
            request: None,
            correlation: None,
            owner_session_id: 7,
            owner_id: format!("owner-{queued_token}"),
            reply_destination: address.clone(),
            reply_source: address,
            channel: ClientChannel::Lease,
            route_family: family,
            queued_token,
            ttl_secs: 30,
            expires_at,
        }
    }

    fn tokens(waiters: impl IntoIterator<Item = PendingAcquire>) -> Vec<u64> {
        waiters
            .into_iter()
            .map(|waiter| waiter.queued_token)
            .collect()
    }

    #[test]
    fn should_keep_the_total_when_waiters_leave_by_any_route() {
        // Arrange
        let start = Instant::now();
        let later = start + Duration::from_secs(30);
        let mut queues = WaiterQueues::default();
        for token in 1..=4 {
            queues.push(key("a"), waiter(token, later));
        }
        queues.push(key("b"), waiter(5, start));
        queues.push(key("c"), waiter(6, start));

        // Act
        let popped = tokens(queues.pop(&key("a")));
        let removed = tokens(queues.remove(&key("a"), 3));
        let missing = tokens(queues.remove(&key("a"), 3));
        let expired_for_key = tokens(queues.take_expired_for(&key("b"), start));
        let swept = queues.take_expired(start);

        // Assert
        assert_eq!((popped, removed, missing), (vec![1], vec![3], vec![]));
        assert_eq!(expired_for_key, [5]);
        assert_eq!(tokens(swept.into_iter().map(|(_, waiter)| waiter)), [6]);
        assert_eq!(queues.total(), 2);
        assert_eq!((queues.depth(&key("a")), queues.depth(&key("b"))), (2, 0));
    }

    #[test]
    fn should_time_out_only_waiters_whose_wait_has_passed() {
        // Arrange
        let start = Instant::now();
        let mut queues = WaiterQueues::default();
        for (token, wait) in [(1, 20), (2, 5), (3, 10), (4, 5)] {
            queues.push(key("a"), waiter(token, start + Duration::from_secs(wait)));
        }

        // Act
        let expired = [4, 5, 10, 19, 20].map(|elapsed| {
            let expired = queues.take_expired(start + Duration::from_secs(elapsed));
            tokens(expired.into_iter().map(|(_, waiter)| waiter))
        });

        // Assert
        assert_eq!(expired, [vec![], vec![2, 4], vec![3], vec![], vec![1]]);
        assert_eq!(queues.total(), 0);
    }

    #[test]
    fn should_not_pile_up_deadlines_when_waiters_leave_early() {
        // Arrange
        let later = Instant::now() + Duration::from_secs(300);
        let mut queues = WaiterQueues::default();

        // Act
        for token in 0..10_000 {
            queues.push(key("a"), waiter(token, later));
            queues.pop(&key("a"));
        }

        // Assert
        assert_eq!(queues.total(), 0);
        assert!(queues.deadlines.len() < 100);
    }

    #[test]
    fn should_still_time_out_every_waiter_when_leftover_deadlines_were_dropped() {
        // Arrange
        let start = Instant::now();
        let mut queues = WaiterQueues::default();
        for (token, wait) in [(1, 20), (2, 10)] {
            queues.push(key("a"), waiter(token, start + Duration::from_secs(wait)));
        }

        // Act
        for token in 3..103 {
            queues.push(key("b"), waiter(token, start + Duration::from_secs(30)));
            queues.pop(&key("b"));
        }
        let deadlines_kept = queues.deadlines.len();
        let expired = [10, 20].map(|elapsed| {
            let expired = queues.take_expired(start + Duration::from_secs(elapsed));
            tokens(expired.into_iter().map(|(_, waiter)| waiter))
        });

        // Assert
        assert!(deadlines_kept < 100, "leftovers were never dropped");
        assert_eq!(expired, [vec![2], vec![1]]);
        assert!(
            queues.queues.is_empty(),
            "a key with no waiters has no queue"
        );
    }

    #[test]
    fn should_leave_live_waiters_queued_when_others_on_the_key_time_out() {
        // Arrange
        let start = Instant::now();
        let mut queues = WaiterQueues::default();
        for (token, wait) in [(1, 20), (2, 5), (3, 20)] {
            queues.push(key("a"), waiter(token, start + Duration::from_secs(wait)));
        }

        // Act
        let expired = tokens(queues.take_expired_for(&key("a"), start + Duration::from_secs(5)));
        let left = [queues.pop(&key("a")), queues.pop(&key("a"))];

        // Assert
        assert_eq!(expired, [2]);
        assert_eq!(tokens(left.into_iter().flatten()), [1, 3]);
    }
}
