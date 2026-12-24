//! The broker with its workers, and the messages the test knows about.

use super::super::client_bench::*;
use super::super::*;
use super::model::{Answer, Lease, Message, Random, State};
use super::Plan;
use crate::domain::actor::recovery_store::late_writes::LateWrites;
use crate::wire::error_codes;
use std::collections::{BTreeMap, HashSet, VecDeque};

/// Small enough that a few messages fill an answer.
const FRAME_LIMIT: usize = 2_000;
const WORKERS: usize = 5;
const LOG_LINES: usize = 60;
/// Longer than the test runs.
pub(super) const LEASE_SECONDS: u64 = 300;

pub(super) struct Worker {
    pub(super) client: Client,
    /// Whether it reserves with wildcards or with exact routes.
    pub(super) wildcard: bool,
    /// RESERVE requests without an answer yet.
    pub(super) unanswered: usize,
    /// Answers to RESERVE that arrived during another request.
    unread: Vec<FrameContext>,
}

/// What the test saw of one queue.
#[derive(Default, Clone)]
pub(super) struct QueueView {
    pub(super) route: String,
    pub(super) ready: usize,
    /// The last operation after which nothing was ready.
    pub(super) empty_at: usize,
    pub(super) notified_at: Option<usize>,
    /// Answers to wildcard requests that match, since the queue was served.
    pub(super) passed_over: usize,
    /// It can still count expired messages that nobody has read.
    pub(super) may_hold_expired: bool,
}

pub(super) struct World {
    pub(super) seed: u64,
    pub(super) plan: Plan,
    pub(super) random: Random,
    pub(super) store: Arc<cntryl_midge::Engine>,
    bench: Option<Bench>,
    pub(super) queues: Vec<QueueView>,
    pub(super) keys: Arc<[QueueKey]>,
    pub(super) workers: Vec<Worker>,
    watcher: Option<Client>,
    pub(super) messages: BTreeMap<u32, Message>,
    next_session: u64,
    pub(super) operation: usize,
    log: VecDeque<String>,
    pub(super) slowest: Duration,
    pub(super) delivered: usize,
}

struct Reserved {
    route: Option<String>,
    id: u64,
    token: u64,
    body: Vec<u8>,
}

fn decode_reserved(frame: &FrameContext, wildcard: bool) -> Vec<Reserved> {
    let mut decoder = crate::wire::payload_codec::PayloadDecoder::new(frame.payload.as_ref());
    assert_eq!(decoder.get_u8().expect("status"), 0);
    let count = decoder.get_u32().expect("count");
    (0..count)
        .map(|_| Reserved {
            route: wildcard.then(|| decoder.get_string().expect("route")),
            id: decoder.get_u64().expect("message ID"),
            token: decoder.get_u64().expect("token"),
            body: decoder.get_bytes().expect("body").to_vec(),
        })
        .collect()
}

impl World {
    pub(super) fn new(seed: u64, plan: Plan) -> Self {
        let queues: Vec<_> = (0..plan.queues)
            .map(|index| QueueView {
                route: format!("queue://acme/a{}/q{index}", index % 2),
                ..QueueView::default()
            })
            .collect();
        let family = RouteFamily::new(1);
        let keys = queues
            .iter()
            .map(|queue| QueueKey::from_route(family, &Route::new(&queue.route)).expect("key"))
            .collect();
        let mut world = Self {
            seed,
            plan,
            random: Random::new(seed),
            store: crate::testkit::create_test_engine_with_cfs(vec![1]),
            bench: None,
            queues,
            keys,
            workers: Vec::new(),
            watcher: None,
            messages: BTreeMap::new(),
            next_session: 1,
            operation: 0,
            log: VecDeque::new(),
            slowest: Duration::ZERO,
            delivered: 0,
        };
        world.start();
        world
    }

    /// Run all operations of the plan. Returns the number of deliveries.
    pub(super) fn run(mut self) -> usize {
        for operation in 1..=self.plan.operations {
            let started = Instant::now();
            self.operate();
            self.slowest = self.slowest.max(started.elapsed());
            if operation % 40 == 0 {
                self.check_at_rest();
            }
        }
        self.finish();
        self.delivered
    }

    pub(super) fn note(&mut self, line: impl std::fmt::Display) {
        if self.log.len() == LOG_LINES {
            self.log.pop_front();
        }
        self.log.push_back(format!("{}: {line}", self.operation));
    }

    pub(super) fn fail(&self, problem: &str) -> ! {
        let log = self.log.iter().map(String::as_str).collect::<Vec<_>>();
        panic!(
            "{problem}\nseed {}, operation {}, last operations:\n{}",
            self.seed,
            self.operation,
            log.join("\n")
        );
    }

    pub(super) fn bench(&self) -> &Bench {
        self.bench.as_ref().expect("the broker runs")
    }

    pub(super) fn new_client(&mut self) -> Client {
        self.next_session += 1;
        self.bench().client_with_inbox(self.next_session, 16_384)
    }

    fn start(&mut self) {
        let max_attempts = self.plan.max_attempts;
        self.bench = Some(Bench::configured(self.store.clone(), |sink| {
            sink.with_max_message_bytes(FRAME_LIMIT)
                .with_max_attempts(max_attempts)
        }));
        self.workers.clear();
        for _ in 0..WORKERS {
            self.add_worker();
        }
        let watcher = self.new_client();
        self.bench()
            .send(&watcher, SUBSCRIBE, encode_queue_watch("queue://acme/*/*"));
        self.watcher = Some(watcher);
        // Every queue with ready messages is news to the new subscriber, and
        // the turns start again.
        for queue in &mut self.queues {
            queue.empty_at = self.operation;
            queue.notified_at = None;
            queue.passed_over = 0;
        }
    }

    /// Stop the broker without a warning and start it on the same storage.
    pub(super) fn restart(&mut self) {
        self.collect();
        if self.random.percent(50) {
            self.late_writes().land();
        }
        // The late writes that did not land by now never do.
        self.bench = None;
        self.end_leases(|_| true);
        self.start();
    }

    pub(super) fn end_leases(&mut self, ended: impl Fn(&Lease) -> bool) {
        let from = Instant::now();
        for message in self.messages.values_mut() {
            if message.lease().is_some_and(&ended) {
                message.state = State::Ready { from };
            }
        }
    }

    pub(super) fn add_worker(&mut self) {
        let client = self.new_client();
        self.workers.push(Worker {
            client,
            wildcard: self.plan.overloaded || self.random.percent(50),
            unanswered: 0,
            unread: Vec::new(),
        });
    }

    pub(super) fn disconnect(&mut self, worker: usize) {
        self.collect();
        let session_id = self.workers.remove(worker).client.session;
        self.end_leases(|lease| lease.session == session_id);
        self.bench()
            .sink
            .deliver_high_priority(Envelope::new(
                RouteAddress::new(self.bench().family, Route::new("queue://cleanup")),
                fitz_core::runtime::SessionCleanup { session_id },
            ))
            .expect("clean up the session");
    }

    pub(super) fn late_writes(&self) -> LateWrites {
        self.bench().sink.config.store.late_writes().clone()
    }

    /// What an error means. Only unconfirmed commits close queues.
    fn check_error(&self, frame: &FrameContext) -> Answer {
        let answer = match error_code(frame) {
            error_codes::queue::ERR_BUSY => Answer::Busy,
            error_codes::queue::ERR_BACKEND_ERROR => Answer::Unknown,
            code => return Answer::Refused(code),
        };
        if !self.plan.unconfirmed_commits {
            self.fail(&format!("storage works, but the answer is {answer:?}"));
        }
        answer
    }

    /// Send a request other than RESERVE and return its answer.
    pub(super) fn call(&mut self, worker: usize, message: u16, body: Bytes) -> Answer {
        self.collect();
        let worker = &mut self.workers[worker];
        let bench = self.bench.as_ref().expect("the broker runs");
        bench.send(&worker.client, message, body);
        let (reserved, mut replies): (Vec<_>, Vec<_>) = worker
            .client
            .frames()
            .into_iter()
            .partition(|frame| frame.msg_type.as_u16() == RESERVE);
        worker.unread.extend(reserved);
        assert_eq!(replies.len(), 1, "seed {}: one answer", self.seed);
        let reply = replies.remove(0);
        if reply.payload[0] == 0 {
            return Answer::Accepted;
        }
        let answer = self.check_error(&reply);
        self.note(format!("the answer is {answer:?}"));
        answer
    }

    /// Read all inboxes, check the deliveries and look at the ready queues.
    pub(super) fn collect(&mut self) {
        for worker in 0..self.workers.len() {
            let mut frames = std::mem::take(&mut self.workers[worker].unread);
            frames.extend(self.workers[worker].client.frames());
            for frame in &frames {
                self.receive(worker, frame);
            }
        }
        let notifications = self.watcher.as_ref().expect("watcher").notified_routes();
        for route in notifications {
            self.note(format!("NOTIFY {route}"));
            let queue = self.queue_of(&route);
            self.queues[queue].notified_at = Some(self.operation);
        }
        self.look_at_ready_counts();
    }

    pub(super) fn queue_of(&self, route: &str) -> usize {
        self.queues
            .iter()
            .position(|queue| queue.route == route)
            .expect("known route")
    }

    /// Check one answer to RESERVE. Returns the queues that were served.
    pub(super) fn receive(&mut self, worker: usize, frame: &FrameContext) -> HashSet<usize> {
        let session = self.workers[worker].client.session;
        self.workers[worker].unanswered -= 1;
        if frame.payload[0] != 0 {
            let answer = self.check_error(frame);
            if let Answer::Refused(code) = answer {
                self.fail(&format!("RESERVE was refused with {code}"));
            }
            self.note(format!("session {session} got {answer:?}"));
            return HashSet::new();
        }
        decode_reserved(frame, self.workers[worker].wildcard)
            .into_iter()
            .map(|reserved| self.deliver(session, &reserved))
            .collect()
    }

    fn deliver(&mut self, session: u64, reserved: &Reserved) -> usize {
        self.delivered += 1;
        let now = Instant::now();
        let number = reserved
            .body
            .first_chunk()
            .map(|it| u32::from_be_bytes(*it));
        let Some((number, message)) =
            number.and_then(|it| Some((it, self.messages.get(&it)?.clone())))
        else {
            self.fail("an expired or unknown message was delivered");
        };
        self.note(format!(
            "session {session} got {number}, before {message:?}"
        ));
        let queue = message.queue;
        if message.bytes != reserved.body.len() {
            self.fail(&format!("message {number} has another length"));
        }
        if reserved
            .route
            .as_ref()
            .is_some_and(|route| *route != self.queues[queue].route)
        {
            self.fail(&format!("message {number} came with the wrong route"));
        }
        if !message.may_be_delivered(now) {
            self.fail(&format!(
                "message {number} was not free for session {session}"
            ));
        }
        let lease = Lease {
            session,
            token: reserved.token,
            ends: now + Duration::from_secs(LEASE_SECONDS),
        };
        self.messages.insert(
            number,
            Message {
                id: Some(reserved.id),
                state: State::Leased(lease),
                uncertain: false,
                ..message
            },
        );
        self.queues[queue].passed_over = 0;
        queue
    }

    fn look_at_ready_counts(&mut self) {
        let keys = self.keys.clone();
        let family = self.bench().family;
        let ready = self
            .bench()
            .sink
            .inspect_family_for_tests(family, move |state| {
                keys.iter()
                    .map(|key| state.actor_registry.counts_of(key).ready)
                    .collect::<Vec<_>>()
            });
        for (queue, ready) in self.queues.iter_mut().zip(ready) {
            queue.ready = ready;
            if ready == 0 {
                queue.empty_at = self.operation;
                queue.passed_over = 0;
                queue.may_hold_expired = false;
            }
        }
    }
}
