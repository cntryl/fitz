//! A Queue domain with test clients that talk to it through real inboxes.

use super::*;
use crate::testkit::clock::MockClock;

pub(super) const ROUTE: &str = "queue://acme/jobs/emails";
pub(super) const ANY: &str = "queue://acme/jobs/*";

pub(super) const ENQUEUE: u16 = 200;
pub(super) const RESERVE: u16 = 202;
pub(super) const EXTEND: u16 = 203;
pub(super) const COMPLETE: u16 = 204;
pub(super) const SUBSCRIBE: u16 = 207;
pub(super) const UNSUBSCRIBE: u16 = 208;
pub(super) const NOTIFY: u16 = 209;
pub(super) const NACK: u16 = 210;

pub(super) struct Bench {
    pub(super) sink: Arc<QueueDomain>,
    pub(super) router: Arc<Router>,
    pub(super) family: RouteFamily,
    pub(super) read_model: Arc<crate::control::admin::AdminReadModel>,
}

pub(super) struct Client {
    pub(super) session: u64,
    pub(super) inbox: RouteAddress,
    pub(super) mailbox: Arc<Mailbox>,
}

impl Bench {
    pub(super) fn on(store: Arc<cntryl_midge::Engine>) -> Self {
        Self::configured(store, |sink| sink)
    }

    /// A broker that sends and accepts frames of up to `bytes` bytes.
    pub(super) fn with_message_limit(store: Arc<cntryl_midge::Engine>, bytes: usize) -> Self {
        Self::configured(store, |sink| sink.with_max_message_bytes(bytes))
    }

    pub(super) fn configured(
        store: Arc<cntryl_midge::Engine>,
        configure: impl FnOnce(QueueDomain) -> QueueDomain,
    ) -> Self {
        let router = Arc::new(Router::new());
        let read_model = crate::control::admin::AdminReadModel::new();
        let sink = new_queue_domain_sink(store, router.clone(), read_model.clone());
        let sink = Arc::new(configure(sink));
        Self {
            sink,
            router,
            family: RouteFamily::new(1),
            read_model,
        }
    }

    pub(super) fn new() -> Self {
        Self::on(crate::testkit::create_test_engine_with_cfs(vec![1, 2]))
    }

    pub(super) fn client(&self, session: u64) -> Client {
        self.client_with_inbox(session, 256)
    }

    /// A client whose inbox holds `frames` frames.
    pub(super) fn client_with_inbox(&self, session: u64, frames: usize) -> Client {
        let inbox = RouteAddress::new(
            self.family,
            Route::new(format!("inbox://session/{session}")),
        );
        let mailbox = Arc::new(Mailbox::new(frames));
        self.router.register(inbox.clone(), mailbox.clone());
        Client {
            session,
            inbox,
            mailbox,
        }
    }

    pub(super) fn send(&self, client: &Client, message: u16, body: Bytes) {
        self.sink
            .deliver(Envelope::from_route(
                client.inbox.clone(),
                RouteAddress::new(self.family, Route::new("queue://inbound")),
                FrameContext::new(
                    client.session,
                    ChannelId::Pub,
                    MessageType::new(message),
                    body,
                    self.family,
                ),
            ))
            .expect("deliver queue frame");
    }

    pub(super) fn call(&self, client: &Client, message: u16, body: Bytes) -> FrameContext {
        self.send(client, message, body);
        receive_queue_frame(&client.mailbox, "queue reply")
    }

    pub(super) fn sweep(&self, times: usize) {
        for _ in 0..times {
            self.sink.sweep_runtime_state_at(Instant::now());
            // On a slow machine the call above can return before the sweep ends.
            self.sink.inspect_family_for_tests(self.family, |_| ());
        }
    }

    /// Keep only so many empty queues in memory.
    pub(super) fn limit_empty_queues(&self, queues: usize) {
        self.sink
            .inspect_family_for_tests(self.family, move |state| state.max_empty_actors = queues);
    }

    pub(super) fn closed_count(&self) -> usize {
        self.sink.inspect_family_for_tests(self.family, |state| {
            state.actor_registry.availability.closed.keys().count()
        })
    }

    /// Let storage finish, and give the family time to notice it. A sweep opens
    /// all of its queues, unless the machine is slow.
    pub(super) fn settle(&self) {
        self.sink.settle_unknown_writes();
        loop {
            let closed = self.closed_count();
            self.sweep(1);
            if !(1..closed).contains(&self.closed_count()) {
                break;
            }
        }
    }

    pub(super) fn key(&self, route: &str) -> QueueKey {
        QueueKey::from_route(self.family, &Route::new(route)).expect("queue key")
    }

    /// Serve `route` from an actor whose time the test controls.
    pub(super) fn install_clocked_actor(&self, route: &str) -> MockClock {
        let clock = MockClock::new();
        let key = self.key(route);
        let actor = crate::domain::QueueActor::with_clock(
            key.family,
            key.clone(),
            self.sink.config.store.clone(),
            Box::new(clock.clone()),
            None,
            self.sink.config.dedup_store.clone(),
        );
        self.sink.install_actor_for_tests(key, actor);
        clock
    }
}

/// Send a message and complete it, so that the queue is empty.
pub(super) fn use_queue(bench: &Bench, client: &Client, route: &str) {
    bench.call(client, ENQUEUE, encode_queue_send(route, b"work"));
    let reserved = bench.call(client, RESERVE, encode_queue_reserve(route, 30, 1));
    let (id, token) = receive_response_first_message(&reserved);
    let completed = bench.call(client, COMPLETE, encode_queue_ack(route, id, token));
    assert_eq!(completed.payload[0], 0);
}

/// The system clock, but this much behind.
pub(super) struct LateClock(pub(super) Duration);

impl fitz_core::runtime::clock::Clock for LateClock {
    fn now_instant(&self) -> Instant {
        Instant::now()
    }

    fn now_epoch_ms(&self) -> u64 {
        let behind = u64::try_from(self.0.as_millis()).expect("milliseconds");
        fitz_core::runtime::clock::SystemClock.now_epoch_ms() - behind
    }
}

impl Client {
    /// Frames that arrived since the last look, oldest first.
    pub(super) fn frames(&self) -> Vec<FrameContext> {
        std::iter::from_fn(|| self.mailbox.receiver().try_recv().ok())
            .map(|envelope| envelope.into_payload::<FrameContext>().expect("frame"))
            .collect()
    }

    pub(super) fn notified_routes(&self) -> Vec<String> {
        self.frames()
            .iter()
            .filter(|frame| frame.msg_type.as_u16() == NOTIFY)
            .map(|frame| decode_queue_watch_delivery(frame).1)
            .collect()
    }
}

pub(super) fn encode_queue_nack(route: &str, id: u64, token: u64, delay_seconds: u64) -> Bytes {
    let mut payload = encode_queue_ack(route, id, token).to_vec();
    payload.put_u64(delay_seconds);
    Bytes::from(payload)
}

pub(super) fn error_code(reply: &FrameContext) -> u16 {
    crate::wire::error_codes::decode_error_body(&reply.payload)
        .expect("error body")
        .0
}
