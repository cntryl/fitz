//! The operations that clients, time and the operator can cause.

use super::super::client_bench::*;
use super::super::*;
use super::model::{Lease, Message, State};
use super::world::{World, LEASE_SECONDS};
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::{QueueActor, QueueResponse};
use std::num::NonZeroU32;

const NACK: u16 = 210;
const PATTERNS: [&str; 4] = [
    "queue://acme/a0/*",
    "queue://acme/a1/*",
    "queue://acme/**",
    "queue://acme/*/*",
];
/// The largest body that every RESERVE can return for the routes used here.
const LARGEST_BODY: usize = 1_900;

/// A clock that is two hours behind.
struct EarlierClock;

impl fitz_core::runtime::clock::Clock for EarlierClock {
    fn now_instant(&self) -> Instant {
        Instant::now()
    }

    fn now_epoch_ms(&self) -> u64 {
        fitz_core::runtime::clock::SystemClock.now_epoch_ms() - 2 * 60 * 60 * 1_000
    }
}

fn encode_nack(route: &str, id: u64, token: u64, delay_seconds: u64) -> Bytes {
    let mut payload = encode_queue_ack(route, id, token).to_vec();
    payload.put_u64(delay_seconds);
    Bytes::from(payload)
}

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
        if self.plan.unconfirmed_commits && self.random.percent(4) {
            self.lose_next_confirmation();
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
            96..99 => self.store_expired_messages(queue),
            _ => {
                if self.random.percent(40) {
                    self.note("restart");
                    self.restart();
                }
            }
        }
        self.collect();
    }

    fn lose_next_confirmation(&mut self) {
        self.note("the next commit is not confirmed");
        let bench = self.bench();
        bench.sink.inspect_family_for_tests(bench.family, |_| {
            QueueStore::fail_next_commit_after_apply_for_tests(
                cntryl_midge::MidgeError::OutcomeUnknown("lost".into()),
            );
        });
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
        let accepted = self.call(worker, ENQUEUE, request).payload[0] == 0;
        if !accepted && !self.plan.unconfirmed_commits {
            self.fail("ENQUEUE was refused");
        }
        self.messages.insert(
            number,
            Message {
                queue,
                bytes: body.len(),
                id: None,
                state: State::Ready { from },
                uncertain: !accepted,
            },
        );
    }

    fn reserve(&mut self, worker: usize, queue: usize) {
        let wildcard = self.workers[worker].wildcard;
        let selector = if wildcard {
            PATTERNS[self.random.below(PATTERNS.len())].to_string()
        } else {
            self.queues[queue].route.clone()
        };
        let batch = 1 + u32::try_from(self.random.below(8)).expect("batch");
        let waits = self.random.percent(60);
        self.note(format!(
            "worker {worker} reserves up to {batch} from {selector}, waits: {waits}"
        ));
        let request = if waits {
            encode_queue_reserve_wait(&selector, LEASE_SECONDS, batch, LEASE_SECONDS)
        } else {
            encode_queue_reserve(&selector, LEASE_SECONDS, batch)
        };
        self.collect();
        let first_request = self.workers[worker].unanswered == 0;
        self.workers[worker].unanswered += 1;
        self.bench()
            .send(&self.workers[worker].client, RESERVE, request);
        let answers = self.workers[worker].client.frames();
        for answer in &answers {
            let served = self.receive(worker, answer);
            if wildcard && first_request && !served.is_empty() {
                self.count_passed_over(&selector);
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
        let accepted = self.call(held.worker, COMPLETE, request).payload[0] == 0;
        let answered = Instant::now();
        let current = self.still_leased(&held);
        let unconfirmed_commits = self.plan.unconfirmed_commits;
        let message = self.message_mut(held.number);
        if accepted {
            message.state = State::Completed;
            message.uncertain = false;
            if !current {
                self.fail("COMPLETE with an old lease was accepted");
            }
        } else if unconfirmed_commits {
            message.uncertain = true;
        } else if held.lease.ends > answered {
            self.fail("COMPLETE with a valid lease was refused");
        } else if current {
            message.state = State::Ready {
                from: held.lease.ends,
            };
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
        let request = encode_nack(&held.route, held.id, held.lease.token, delay);
        let accepted = self.call(held.worker, NACK, request).payload[0] == 0;
        if self.still_leased(&held) {
            let delay = Duration::from_secs(if accepted { delay } else { 0 });
            self.message_mut(held.number).state = State::Ready {
                from: asked + delay,
            };
        }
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
        let accepted = self.call(held.worker, EXTEND, request).payload[0] == 0;
        if accepted && self.still_leased(&held) {
            let lease = Lease { ends, ..held.lease };
            self.message_mut(held.number).state = State::Leased(lease);
        }
    }

    /// Queues that nobody used for a while leave memory.
    fn unload_queues(&mut self) {
        let mut keys = self.keys.to_vec();
        keys.retain(|_| self.random.percent(50));
        self.note(format!("{} queues are idle", keys.len()));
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
        let stored = bench
            .sink
            .inspect_family_for_tests(bench.family, move |state| {
                store_expired_messages(state, &key, expired, body, forget_deadlines)
            });
        let Some(live_is_stored) = stored else {
            return;
        };
        self.queues[queue].may_hold_expired = true;
        if let Some((number, body)) = live {
            self.messages.insert(
                number,
                Message {
                    queue,
                    bytes: body.len(),
                    id: None,
                    state: State::Ready {
                        from: Instant::now(),
                    },
                    uncertain: !live_is_stored,
                },
            );
        }
    }
}

/// Returns whether the live message was stored, or `None` if the queue holds
/// messages already.
fn store_expired_messages(
    state: &mut QueueFamilyState,
    key: &QueueKey,
    expired: usize,
    live: Option<Bytes>,
    forget_deadlines: bool,
) -> Option<bool> {
    if state.actor_registry.counts_of(key).total() != 0 {
        return None;
    }
    state.actor_registry.evict(key);
    let build = || {
        QueueActor::with_clock(
            key.family,
            key.clone(),
            state.store.clone(),
            Box::new(EarlierClock),
            None,
            state.dedup_store.clone(),
        )
    };
    let mut actor = build();
    for _ in 0..expired {
        actor.handle_send_with_ttl(Bytes::from_static(&[0; 4]), None, NonZeroU32::new(1));
    }
    let stored = live.is_none_or(|body| {
        let answer = actor.handle_send_with_ttl(body, None, NonZeroU32::new(48));
        matches!(answer, QueueResponse::Sent { .. })
    });
    if forget_deadlines {
        drop(actor);
        actor = build();
    }
    state.actor_registry.insert_for_tests(key, actor);
    state.actor_registry.evict(key);
    Some(stored)
}
