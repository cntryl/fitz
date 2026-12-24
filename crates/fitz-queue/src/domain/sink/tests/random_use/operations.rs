//! The operations that clients, time and the operator can cause.

use super::super::client_bench::*;
use super::super::*;
use super::model::{Answer, Lease, Message, State};
use super::world::{World, LEASE_SECONDS};
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::{QueueActor, QueueResponse};
use std::num::NonZeroU32;

const PATTERNS: [&str; 4] = [
    "queue://acme/a0/*",
    "queue://acme/a1/*",
    "queue://acme/**",
    "queue://acme/*/*",
];
/// The largest body that every RESERVE can return for the routes used here.
const LARGEST_BODY: usize = 1_900;

/// A leased message, and the worker that has it.
struct Held {
    number: u32,
    worker: usize,
    route: String,
    id: u64,
    lease: Lease,
}

impl World {
    pub(super) fn operate(&mut self) {
        self.operation += 1;
        let worker = self.random.below(self.workers.len());
        let queue = self.random.below(self.queues.len());
        if self.plan.unconfirmed_commits {
            self.disturb_storage();
        }
        let choice = if self.plan.overloaded && self.random.percent(50) {
            0
        } else {
            self.random.below(100)
        };
        match choice {
            0..30 => self.enqueue(worker, queue),
            30..60 => self.reserve(worker, queue),
            60..73 => self.complete(),
            73..81 => self.nack(),
            81..84 => self.shorten_lease(),
            84..88 => {
                self.note(format!("worker {worker} disconnects"));
                self.disconnect(worker);
                self.add_worker();
            }
            88..93 => self.unload_queues(),
            93..96 => {
                self.note("sweep");
                self.bench().sweep(1);
            }
            96..98 => self.store_expired_messages(queue),
            98 => {
                self.note("a new subscriber");
                self.add_watcher();
            }
            _ if self.random.percent(40) => {
                self.note("restart");
                self.restart();
            }
            _ if self.random.percent(50) => self.use_unknown_name(worker),
            _ => self.lose_indexes(),
        }
        self.collect();
    }

    /// Leave commits unconfirmed. They are applied now, later or never.
    fn disturb_storage(&mut self) {
        let writes = self.late_writes();
        let choice = if self.plan.long_closures && self.random.percent(96) {
            // Nothing but this happens to storage most of the time.
            if self.random.percent(3) {
                10
            } else {
                99
            }
        } else {
            self.random.below(100)
        };
        let what = match choice {
            0..4 => {
                writes.lose_next_answer();
                "the next commit is applied, but not confirmed"
            }
            4..10 => {
                writes.delay_next();
                "the next commit is late"
            }
            10 => {
                writes.get_stuck();
                "storage is stuck"
            }
            11..17 => {
                writes.recover();
                "storage works again"
            }
            17..23 => {
                writes.land();
                "the late commits land"
            }
            23..27 => {
                writes.reject();
                "the late commits never land"
            }
            27..40 => {
                self.settle();
                "storage was asked to settle"
            }
            _ => return,
        };
        self.note(what);
    }

    /// What the maintenance thread and the next sweep do.
    pub(super) fn settle(&self) {
        self.bench().settle();
    }

    /// Mostly small messages, some that fill much of an answer, and a few that
    /// leave no room for another one.
    fn random_length(&mut self) -> usize {
        match self.random.below(100) {
            0..70 => 4 + self.random.below(60),
            70..92 => 300 + self.random.below(400),
            _ => 1_400 + self.random.below(LARGEST_BODY - 1_400 + 1),
        }
    }

    fn next_body(&mut self) -> (u32, Bytes) {
        let number = u32::try_from(self.messages.len()).expect("number") + 1;
        let mut body = number.to_be_bytes().to_vec();
        body.resize(self.random_length(), 0);
        (number, Bytes::from(body))
    }

    fn enqueue(&mut self, worker: usize, queue: usize) {
        let route = self.queues[queue].route.clone();
        let (number, body) = self.next_body();
        let delay = u64::from(self.random.percent(12));
        self.note(format!(
            "enqueue {number} with {} bytes in {route} after {delay} s",
            body.len()
        ));
        let request = if delay == 0 {
            encode_queue_send(&route, &body)
        } else {
            encode_queue_send_with_delay(&route, &body, delay)
        };
        let from = Instant::now() + Duration::from_secs(delay);
        let answer = self.call(worker, ENQUEUE, request);
        let state = match answer {
            Answer::Accepted | Answer::Unknown => State::ready_at(from),
            Answer::Busy => State::Gone,
            Answer::Refused(code) => self.fail(&format!("ENQUEUE was refused with {code}")),
        };
        self.queues[queue].may_be_loaded |= answer != Answer::Busy;
        self.messages.insert(
            number,
            Message {
                queue,
                bytes: body.len(),
                id: None,
                state,
                uncertain: answer == Answer::Unknown,
                deliveries: 0,
                may_count_more: false,
            },
        );
    }

    fn reserve(&mut self, worker: usize, queue: usize) {
        let selector = if self.workers[worker].wildcard {
            PATTERNS[self.random.below(PATTERNS.len())].to_string()
        } else {
            self.queues[queue].route.clone()
        };
        self.reserve_from(worker, &selector);
    }

    fn reserve_from(&mut self, worker: usize, selector: &str) {
        self.collect();
        if self.workers[worker].one_at_a_time && self.workers[worker].unanswered > 0 {
            return;
        }
        let batch = 1 + u32::try_from(self.random.below(8)).expect("batch");
        let wait = match self.random.below(10) {
            0..4 => 0,
            4..6 => 1,
            _ => LEASE_SECONDS,
        };
        self.note(format!(
            "worker {worker} reserves up to {batch} from {selector}, waits {wait} s"
        ));
        let request = if wait > 0 {
            encode_queue_reserve_wait(selector, LEASE_SECONDS, batch, wait)
        } else {
            encode_queue_reserve(selector, LEASE_SECONDS, batch)
        };
        self.workers[worker].selector = selector.to_string();
        let first_request = self.workers[worker].unanswered == 0;
        self.workers[worker].unanswered += 1;
        self.bench()
            .send(&self.workers[worker].client, RESERVE, request);
        let answers = self.workers[worker].client.frames();
        for answer in &answers {
            let served = self.receive(worker, answer);
            if self.workers[worker].wildcard && first_request && !served.is_empty() {
                self.count_passed_over(selector);
            }
        }
    }

    /// Each answer to a wildcard sends at least one queue to the end of the
    /// order, so a queue comes first after as many answers as there are queues.
    fn count_passed_over(&mut self, selector: &str) {
        let pattern = fitz_core::runtime::matcher::Pattern::new(selector);
        let limit = self.queues.len() + 1;
        let steady = !self.plan.unconfirmed_commits && self.plan.max_attempts.is_none();
        // `ready` is still the count before this request.
        for queue in &mut self.queues {
            if queue.ready > 0 && !queue.may_hold_expired && pattern.matches_str(&queue.route) {
                queue.passed_over += 1;
            }
        }
        // `receive` set the queues that were served back to zero before.
        if let Some(queue) = self.queues.iter().find(|it| it.passed_over > limit) {
            if steady {
                self.fail(&format!("{} is passed over again and again", queue.route));
            }
        }
    }

    fn some_held(&mut self) -> Option<Held> {
        let held: Vec<_> = self
            .messages
            .iter()
            .filter_map(|(number, message)| {
                let lease = message.lease()?.clone();
                let worker = self
                    .workers
                    .iter()
                    .position(|it| it.client.session == lease.session)?;
                Some(Held {
                    number: *number,
                    worker,
                    route: self.queues[message.queue].route.clone(),
                    id: message.id?,
                    lease,
                })
            })
            .collect();
        let choice = (!held.is_empty()).then(|| self.random.below(held.len()))?;
        held.into_iter().nth(choice)
    }

    fn message_mut(&mut self, number: u32) -> &mut Message {
        self.messages.get_mut(&number).expect("known message")
    }

    /// Whether the message still has the lease that the test used. `call` can
    /// have collected a newer delivery first.
    fn still_leased(&mut self, held: &Held) -> bool {
        let token = held.lease.token;
        let message = self.message_mut(held.number);
        message.lease().is_some_and(|lease| lease.token == token)
    }

    fn complete(&mut self) {
        let Some(held) = self.some_held() else {
            return;
        };
        self.note(format!("worker {} completes {}", held.worker, held.number));
        let request = encode_queue_ack(&held.route, held.id, held.lease.token);
        let answer = self.call(held.worker, COMPLETE, request);
        let current = self.still_leased(&held);
        if answer == Answer::Accepted && !current {
            self.fail("COMPLETE with an old lease was accepted");
        }
        self.check_refusal(&held, answer);
        let message = self.message_mut(held.number);
        match answer {
            Answer::Accepted => {
                message.state = State::Gone;
                message.uncertain = false;
            }
            Answer::Unknown => message.uncertain = true,
            Answer::Busy | Answer::Refused(_) => {}
        }
    }

    /// Only the end of a lease, or an earlier COMPLETE without an answer, is a
    /// reason to refuse a request with it.
    fn check_refusal(&mut self, held: &Held, answer: Answer) {
        let answered = Instant::now();
        let current = self.still_leased(held);
        let Answer::Refused(code) = answer else {
            return;
        };
        let is_valid = held.lease.ends > answered;
        let message = self.message_mut(held.number);
        if message.uncertain && is_valid {
            message.state = State::Gone;
            message.uncertain = false;
        } else if is_valid {
            self.fail(&format!("a valid lease was refused with {code}"));
        } else if current {
            // This says nothing about an earlier COMPLETE without an answer.
            message.state = State::ready_at(held.lease.ends);
        }
    }

    fn nack(&mut self) {
        let Some(held) = self.some_held() else {
            return;
        };
        let delay = u64::from(self.random.percent(25));
        self.note(format!(
            "worker {} returns {} after {delay} s",
            held.worker, held.number
        ));
        let asked = Instant::now();
        let request = encode_queue_nack(&held.route, held.id, held.lease.token, delay);
        let answer = self.call(held.worker, NACK, request);
        self.check_refusal(&held, answer);
        if !self.still_leased(&held) {
            return;
        }
        let latest = asked + Duration::from_secs(delay);
        let from = match answer {
            Answer::Accepted => latest,
            // The lease ends, but nobody knows whether the delay applies.
            Answer::Unknown => asked,
            Answer::Busy | Answer::Refused(_) => return,
        };
        let message = self.message_mut(held.number);
        message.state = State::Ready { from, latest };
        message.uncertain &= answer != Answer::Accepted;
    }

    fn shorten_lease(&mut self) {
        let Some(held) = self.some_held() else {
            return;
        };
        self.note(format!(
            "worker {} keeps {} for one more second",
            held.worker, held.number
        ));
        let ends = Instant::now() + Duration::from_secs(1);
        let request = encode_queue_extend(&held.route, held.id, held.lease.token, 1);
        let answer = self.call(held.worker, EXTEND, request);
        // The queue can have left memory then, and be closed without the others.
        let has_ended = held.lease.ends <= Instant::now();
        self.check_refusal(&held, answer);
        let current = self.still_leased(&held);
        let family_is_closed = answer == Answer::Busy && self.family_is_closed();
        let message = self.message_mut(held.number);
        match answer {
            Answer::Accepted if current => {
                message.state = State::Leased(Lease { ends, ..held.lease });
            }
            Answer::Accepted | Answer::Refused(_) => {}
            // An earlier COMPLETE without confirmation can have removed it.
            Answer::Busy if message.uncertain || family_is_closed || has_ended => {}
            Answer::Busy | Answer::Unknown => self.fail("a closed queue refused EXTEND"),
        }
    }

    /// Queues that nobody used for a while leave memory.
    fn unload_queues(&mut self) {
        let mut keys = self.keys.to_vec();
        keys.retain(|_| self.random.percent(50));
        self.note(format!("{} queues are idle", keys.len()));
        for message in self.messages.values_mut() {
            message.may_count_more |= self.plan.unconfirmed_commits;
        }
        let sweeps = 1 + self.queues.len() / 32;
        let bench = self.bench();
        bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                let long_ago = Instant::now()
                    .checked_sub(QUEUE_ACTOR_IDLE_TTL + Duration::from_secs(1))
                    .expect("the machine runs longer than the idle time");
                for key in &keys {
                    if let Some(mut warm) = state.actor_registry.get_mut(key) {
                        warm.last_used = long_ago;
                    }
                }
                for _ in 0..sweeps {
                    state.sweep_idle_actors_at(Instant::now());
                }
            });
    }

    /// Nobody ever sends a message to this name.
    fn use_unknown_name(&mut self, worker: usize) {
        let route = format!("queue://acme/a0/unknown{}", self.operation);
        let session = self.workers[worker].client.session;
        let kind = self.random.below(5);
        self.note(format!("session {session} uses {route}, kind {kind}"));
        let request = match kind {
            0 => {
                if !self.workers[worker].wildcard {
                    self.reserve_from(worker, &route);
                }
                return;
            }
            1 => (COMPLETE, encode_queue_ack(&route, 1, 1)),
            2 => (NACK, encode_queue_nack(&route, 1, 1, 0)),
            3 => (EXTEND, encode_queue_extend(&route, 1, 1, 1)),
            _ => {
                let request = encode_queue_send_with_delay(&route, b"refused", u64::MAX);
                (ENQUEUE, request)
            }
        };
        let answer = self.call(worker, request.0, request.1);
        if !matches!(answer, Answer::Refused(_) | Answer::Busy) {
            self.fail(&format!("an unknown name got {answer:?}"));
        }
    }

    /// Loading these queues has to write their index again.
    fn lose_indexes(&mut self) {
        let mut keys = self.keys.to_vec();
        keys.retain(|_| self.random.percent(50));
        self.note(format!("{} queues lose their index", keys.len()));
        // Its commits are all confirmed.
        let store = QueueStore::new(self.store.clone());
        let bench = self.bench();
        bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                let registry = &state.actor_registry;
                keys.retain(|key| !registry.is_warm(key) && !registry.is_closed(key));
                for key in &keys {
                    store.remove_index_for_tests(key);
                }
            });
    }

    /// Put expired messages into an empty queue, and sometimes a live one
    /// behind them, as if the queue was unloaded while they expired.
    fn store_expired_messages(&mut self, queue: usize) {
        let expired = self.random.below(90);
        let live = self.random.percent(60).then(|| self.next_body());
        let forget_deadlines = self.random.percent(60);
        let key = self.keys[queue].clone();
        self.note(format!(
            "{expired} messages expired in {key:?}, live: {:?}",
            live.as_ref().map(|(number, _)| number)
        ));
        let body = live.as_ref().map(|(_, body)| body.clone());
        let bench = self.bench();
        // Its commits are all confirmed.
        let store = QueueStore::new(self.store.clone());
        let stored = bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                store_expired_messages(state, &store, &key, expired, body, forget_deadlines)
            });
        if !stored {
            return;
        }
        self.queues[queue].may_hold_expired = true;
        self.had_expired.insert(queue);
        self.queues[queue].may_be_loaded = true;
        if let Some((number, body)) = live {
            self.messages.insert(
                number,
                Message {
                    queue,
                    bytes: body.len(),
                    id: None,
                    state: State::ready_at(Instant::now()),
                    uncertain: false,
                    deliveries: 0,
                    may_count_more: false,
                },
            );
        }
    }
}

/// Returns `false` if the queue holds messages already, or may hold some.
fn store_expired_messages(
    state: &mut QueueFamilyState,
    store: &QueueStore,
    key: &QueueKey,
    expired: usize,
    live: Option<Bytes>,
    forget_deadlines: bool,
) -> bool {
    if state.actor_registry.is_closed(key) || state.actor_registry.counts_of(key).total() != 0 {
        return false;
    }
    state.actor_registry.evict(key);
    let build = || {
        QueueActor::with_clock(
            key.family,
            key.clone(),
            store.clone(),
            Box::new(LateClock(Duration::from_hours(2))),
            None,
            state.dedup_store.clone(),
        )
    };
    let mut actor = build();
    for _ in 0..expired {
        actor.handle_send_with_ttl(Bytes::from_static(&[0; 4]), None, NonZeroU32::new(1));
    }
    if let Some(body) = live {
        let answer = actor.handle_send_with_ttl(body, None, NonZeroU32::new(48));
        assert!(matches!(answer, QueueResponse::Sent { .. }));
    }
    if forget_deadlines {
        drop(actor);
        actor = build();
    }
    state.actor_registry.insert_for_tests(key, actor);
    state.actor_registry.evict(key);
    true
}
