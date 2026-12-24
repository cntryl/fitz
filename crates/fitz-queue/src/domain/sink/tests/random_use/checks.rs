//! What has to hold when no operation is running, and at the end.

use super::super::client_bench::*;
use super::super::*;
use super::model::{Availability, State};
use super::world::{World, LEASE_SECONDS};
use crate::control::admin::QueueDeadLetter;
use crate::domain::sink::model::ReserveSelector;
use crate::domain::{MessageId, QueueActorLiveCounts};
use std::collections::HashSet;
use std::num::NonZeroU32;

const TIME_TO_ANSWER: Duration = Duration::from_secs(20);

impl World {
    pub(super) fn check_at_rest(&mut self) {
        self.operation += 1;
        self.note("compare");
        self.late_writes().recover();
        if let Err(problem) = self.compare() {
            self.fail(&problem);
        }
    }

    fn compare(&mut self) -> Result<(), String> {
        self.settle();
        let started = Instant::now();
        self.bench().sweep(12 + self.queues.len() / 16);
        self.collect();
        let keys = self.keys.clone();
        let bench = self.bench();
        bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                compare_listings(state, &keys)?;
                find_forgotten_worker(state, &keys)
            })?;
        self.find_needless_actor()?;
        self.compare_ready_counts(started)?;
        self.find_missing_notification()
    }

    fn compare_ready_counts(&self, started: Instant) -> Result<(), String> {
        // A RESERVE can move a message to the dead letters at the limit.
        if self.plan.max_attempts.is_some() {
            return Ok(());
        }
        let ended = Instant::now();
        let slack = self.slowest + Duration::from_millis(20);
        let mut ready = vec![0; self.queues.len()];
        let mut unclear: Vec<_> = self.queues.iter().map(|it| it.may_hold_expired).collect();
        for message in self.messages.values() {
            match message.availability(started, ended, slack) {
                Availability::Ready => ready[message.queue] += 1,
                Availability::Unclear => unclear[message.queue] = true,
                Availability::Unavailable => {}
            }
        }
        for ((queue, ready), unclear) in self.queues.iter().zip(ready).zip(unclear) {
            if queue.ready < ready || (!unclear && queue.ready > ready) {
                return Err(format!(
                    "{} counts {} ready messages instead of {ready}",
                    queue.route, queue.ready
                ));
            }
        }
        Ok(())
    }

    /// Requests on names without a message leave nothing in memory.
    fn find_needless_actor(&self) -> Result<(), String> {
        let expected: HashSet<_> = std::iter::zip(self.keys.iter(), &self.queues)
            .filter(|(_, queue)| queue.may_be_loaded)
            .map(|(key, _)| key.clone())
            .collect();
        let bench = self.bench();
        let needless = bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                let mut loaded = state.actor_registry.iter().map(|(key, _)| key);
                loaded.find(|key| !expected.contains(key)).cloned()
            });
        match needless {
            Some(key) => Err(format!("{key:?} is in memory, but it had no message")),
            None => Ok(()),
        }
    }

    fn find_missing_notification(&self) -> Result<(), String> {
        for watcher in &self.watchers {
            for (queue, notified_at) in self.queues.iter().zip(&watcher.notified_at) {
                let news_since = queue.empty_at.max(watcher.subscribed_at);
                if queue.ready > 0 && *notified_at < Some(news_since) {
                    return Err(format!(
                        "the subscriber of operation {} was not told about {} since operation {}",
                        watcher.subscribed_at, queue.route, queue.empty_at
                    ));
                }
            }
        }
        Ok(())
    }

    /// Take every message that is left, and compare them with the model.
    pub(super) fn finish(&mut self) {
        // Delays and shortened leases end.
        std::thread::sleep(Duration::from_millis(1_100));
        self.check_at_rest();
        while !self.workers.is_empty() {
            self.disconnect(0);
        }
        self.find_early_dead_letter();
        self.replay_dead_letters();
        if self.random.percent(30) {
            self.note("restart");
            self.restart();
        }
        let left = self.take_everything();
        for (number, message) in &self.messages {
            let problem = match message.state {
                _ if message.uncertain => continue,
                State::Gone if left.contains(number) => "came back",
                State::Ready { .. } | State::Leased(_) if !left.contains(number) => "is lost",
                _ => continue,
            };
            self.fail(&format!("message {number} {problem}: {message:?}"));
        }
    }

    /// Only messages that workers got as often as the limit says are dead.
    fn find_early_dead_letter(&self) {
        let limit = self.plan.max_attempts.map_or(0, NonZeroU32::get);
        for letter in self.dead_letters() {
            let queue = self.queue_of(&route_of(&letter));
            let mut candidates = self.messages.values().filter(|message| {
                message.queue == queue && message.id.is_none_or(|id| id == letter.message_id)
            });
            if !candidates.any(|message| message.may_count_more || message.deliveries >= limit) {
                self.fail(&format!("{letter:?} is dead before the limit"));
            }
        }
    }

    /// All dead letters that an operator can see.
    fn dead_letters(&self) -> Vec<QueueDeadLetter> {
        let bench = self.bench();
        for key in self.keys.iter() {
            // Only queues in memory are listed.
            let _ = bench.sink.inspect_dead_letter(key, MessageId::new(0));
        }
        bench.sink.refresh_admin_snapshot_if_dirty();
        let shown = bench.read_model.queue_dead_letters(None);
        let counted = bench.sink.counts().dead_letters;
        if shown.len() != counted {
            self.fail(&format!(
                "{} of {counted} dead letters are listed",
                shown.len()
            ));
        }
        shown
    }

    /// Replay all dead letters. Returns whether there were any.
    fn replay_dead_letters(&self) -> bool {
        let bench = self.bench();
        let shown = self.dead_letters();
        for letter in &shown {
            let route = route_of(letter);
            let key = &self.keys[self.queue_of(&route)];
            let id = MessageId::new(letter.message_id);
            if bench.sink.replay_dead_letter(key, id) != Ok(true) {
                self.fail(&format!("dead letter {id:?} of {route} was not replayed"));
            }
        }
        !shown.is_empty()
    }

    fn take_everything(&mut self) -> HashSet<u32> {
        let worker = self.new_client();
        let request = encode_queue_reserve("queue://acme/**", LEASE_SECONDS, 64);
        let mut taken = HashSet::new();
        let mut empty_answers = 0;
        while empty_answers < 2 {
            self.bench().send(&worker, RESERVE, request.clone());
            let mut answers = worker.frames();
            let asked = Instant::now();
            while answers.is_empty() {
                if asked.elapsed() > TIME_TO_ANSWER {
                    self.fail("RESERVE got no answer");
                }
                self.bench().sweep(1);
                answers = worker.frames();
            }
            if answers[0].payload[0] != 0 {
                self.fail("the last RESERVE requests got an error");
            }
            let bodies = super::super::actor_delivery::decode_routed_reserve_response(&answers[0]);
            if bodies.is_empty() && !self.replay_dead_letters() {
                empty_answers += 1;
                self.bench().sweep(1);
                continue;
            }
            empty_answers = 0;
            for (_, body) in bodies {
                let number = u32::from_be_bytes(*body.first_chunk().expect("number"));
                if !self.messages.contains_key(&number) || !taken.insert(number) {
                    self.fail(&format!("message {number} came unexpectedly"));
                }
            }
        }
        taken
    }
}

/// The sets that RESERVE uses and the totals agree with the queues.
fn compare_listings(state: &QueueFamilyState, keys: &[QueueKey]) -> Result<(), String> {
    let registry = &state.actor_registry;
    let availability = &registry.availability;
    let by_name: HashSet<_> = availability.ready_by_name(None).cloned().collect();
    let in_turn: HashSet<_> = availability
        .ready_in_turn(0, availability.last_turn())
        .map(|(_, key)| key.clone())
        .collect();
    if by_name != in_turn {
        return Err("the turns and the names list different queues".into());
    }
    let mut total = QueueActorLiveCounts::default();
    for key in keys {
        let counts = registry.counts_of(key);
        total.ready += counts.ready;
        total.delayed += counts.delayed;
        total.inflight += counts.inflight;
        total.dead_letters += counts.dead_letters;
        if (counts.ready > 0) != by_name.contains(key) {
            return Err(format!("{key:?} is listed wrongly with {counts:?}"));
        }
    }
    if total != registry.live_counts() {
        return Err(format!(
            "the totals are {:?}, the queues have {total:?}",
            registry.live_counts()
        ));
    }
    let empty = registry
        .iter()
        .filter(|(key, warm)| warm.actor.live_counts().total() == 0 && !registry.is_closed(key))
        .count();
    if empty != availability.empty_count() {
        return Err(format!(
            "{empty} queues in memory are empty, {} are listed",
            availability.empty_count()
        ));
    }
    Ok(())
}

fn route_of(letter: &QueueDeadLetter) -> String {
    format!(
        "queue://{}/{}/{}",
        letter.realm, letter.area, letter.resource
    )
}

/// No request waits for a queue that has a message.
fn find_forgotten_worker(state: &mut QueueFamilyState, keys: &[QueueKey]) -> Result<(), String> {
    let mut waiting = state.reservation_book.take_pending();
    let forgotten = waiting.iter().find_map(|pending| {
        let key = keys.iter().find(|key| {
            let matches = match &pending.request.selector {
                ReserveSelector::Queue(queue) => queue == *key,
                ReserveSelector::Pattern(pattern) => {
                    pattern.matches_str(crate::domain::sink::wakeups::queue_route(key).as_str())
                }
            };
            matches && state.actor_registry.counts_of(key).ready > 0
        })?;
        Some(format!(
            "session {} waits although {key:?} has a message",
            pending.request.session_id
        ))
    });
    state.reservation_book.restore_pending(&mut waiting);
    forgotten.map_or(Ok(()), Err)
}
