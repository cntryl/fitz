//! A KV domain with clients that speak the wire protocol to it.

use super::*;
use crate::domain::store::KvStore;
use std::collections::HashMap;

/// What one client request was answered with.
pub(super) type Answer = Result<Bytes, (u16, String)>;

/// Where a client's connection receives answers.
struct Inbox {
    mailbox: Mailbox,
    frame_in_progress: parking_lot::Mutex<Option<Instant>>,
}

impl MailboxSink for Inbox {
    fn deliver(&self, envelope: Envelope) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.mailbox.deliver(envelope)
    }

    fn deliver_high_priority(
        &self,
        envelope: Envelope,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.mailbox.deliver_high_priority(envelope)
    }

    fn unfinished_frames_since(&self) -> Option<Instant> {
        *self.frame_in_progress.lock()
    }
}

pub(super) struct Broker {
    pub(super) sink: KvDomain,
    pub(super) read_model: Arc<crate::control::admin::AdminReadModel>,
    router: Arc<Router>,
    inboxes: HashMap<(u32, u64), Arc<Inbox>>,
    /// Run maintenance while a client waits, as the server's job does.
    pub(super) maintained: bool,
    /// How long a client waits before maintenance runs anyway. A machine can be
    /// so busy that storage with room looks full to a COMMIT, which then waits
    /// for a request or for maintenance to retry it.
    pub(super) overdue: Duration,
}

impl Broker {
    pub(super) fn new(families: &[u32], configure: impl FnOnce(KvDomain) -> KvDomain) -> Self {
        Self::with_store(
            crate::testkit::create_test_engine_with_cfs(families.to_vec()),
            families,
            configure,
        )
    }

    pub(super) fn with_store(
        store: impl Into<KvStore>,
        families: &[u32],
        configure: impl FnOnce(KvDomain) -> KvDomain,
    ) -> Self {
        let router = Arc::new(Router::new());
        let read_model = crate::control::admin::AdminReadModel::new();
        let families: Vec<_> = families.iter().map(|id| RouteFamily::new(*id)).collect();
        let sink = configure(KvDomain::new_with_store(
            store.into(),
            router.clone(),
            read_model.clone(),
            &families,
        ));
        Self {
            sink,
            read_model,
            router,
            inboxes: HashMap::new(),
            maintained: false,
            overdue: Duration::from_secs(1),
        }
    }

    fn address(family: u32, session: u64) -> RouteAddress {
        RouteAddress::new(
            RouteFamily::new(family),
            Route::new(format!("inbox://session/{session}")),
        )
    }

    pub(super) fn send(&mut self, family: u32, session: u64, message_type: u16, payload: Bytes) {
        self.send_received(family, session, (message_type, payload), Instant::now());
    }

    /// Send a request that reached the client's connection at `received_at`.
    pub(super) fn send_received(
        &mut self,
        family: u32,
        session: u64,
        request: (u16, Bytes),
        received_at: Instant,
    ) {
        self.try_send(family, session, request, received_at)
            .expect("deliver KV request");
    }

    pub(super) fn try_send(
        &mut self,
        family: u32,
        session: u64,
        (message_type, payload): (u16, Bytes),
        received_at: Instant,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        let family_id = RouteFamily::new(family);
        let address = Self::address(family, session);
        self.inboxes.entry((family, session)).or_insert_with(|| {
            let inbox = Arc::new(Inbox {
                mailbox: Mailbox::new(64),
                frame_in_progress: parking_lot::Mutex::new(None),
            });
            self.router.register(address.clone(), inbox.clone());
            inbox
        });
        let mut request = Envelope::from_route(
            address,
            RouteAddress::new(family_id, Route::new("kv://inbound")),
            FrameContext::new(
                session,
                ChannelId::Sub,
                MessageType::new(message_type),
                payload,
                family_id,
            ),
        );
        request.mark_queued(received_at);
        self.sink.deliver(request)
    }

    /// Let a session's connection work on a frame for another domain that
    /// arrived at this time. Later frames wait behind it.
    pub(super) fn work_on_other_frame(&self, family: u32, session: u64, received_at: Instant) {
        *self.inboxes[&(family, session)].frame_in_progress.lock() = Some(received_at);
    }

    /// End [`Self::work_on_other_frame`].
    pub(super) fn finish_other_frame(&self, family: u32, session: u64) {
        *self.inboxes[&(family, session)].frame_in_progress.lock() = None;
    }

    /// Next frame for this session, or `None` when none arrives in time.
    pub(super) fn receive_within(
        &self,
        family: u32,
        session: u64,
        limit: Duration,
    ) -> Option<FrameContext> {
        self.inboxes[&(family, session)]
            .mailbox
            .receiver()
            .recv_timeout(limit)
            .ok()
            .map(|envelope| envelope.into_payload::<FrameContext>().expect("KV frame"))
    }

    pub(super) fn receive(&self, family: u32, session: u64) -> Answer {
        let sent = Instant::now();
        while sent.elapsed() < Duration::from_secs(60) {
            if self.maintained || sent.elapsed() >= self.overdue {
                self.sink.run_maintenance();
            }
            if let Some(frame) = self.receive_within(family, session, Duration::from_millis(20)) {
                return answer(&frame);
            }
        }
        panic!("no KV response");
    }

    pub(super) fn call(
        &mut self,
        family: u32,
        session: u64,
        message_type: u16,
        payload: Bytes,
    ) -> Answer {
        self.send(family, session, message_type, payload);
        self.receive(family, session)
    }

    pub(super) fn try_begin(
        &mut self,
        family: u32,
        session: u64,
        route: &str,
        mode: u8,
    ) -> Result<u64, (u16, String)> {
        self.call(family, session, 100, encode_kv_begin(route, mode))
            .map(|payload| decode_kv_begin_tx_id(&payload))
    }

    pub(super) fn begin(&mut self, family: u32, session: u64, route: &str, mode: u8) -> u64 {
        self.try_begin(family, session, route, mode)
            .expect("BEGIN must succeed")
    }

    /// Send one request whose body is a transaction id followed by fields.
    pub(super) fn operation(
        &mut self,
        family: u32,
        session: u64,
        message_type: u16,
        tx: u64,
        fields: &[&[u8]],
    ) -> Answer {
        self.call(family, session, message_type, encode_kv_fields(tx, fields))
    }

    pub(super) fn put(
        &mut self,
        family: u32,
        session: u64,
        tx: u64,
        route: &str,
        row: (&[u8], &[u8]),
    ) -> Answer {
        let fields = [route.as_bytes(), row.0, row.1];
        self.operation(family, session, 104, tx, &fields)
    }

    /// Value stored under `key` as this transaction sees it.
    pub(super) fn get(
        &mut self,
        family: u32,
        session: u64,
        tx: u64,
        route: &str,
        key: &[u8],
    ) -> Option<Bytes> {
        let answer = self
            .operation(family, session, 103, tx, &[route.as_bytes(), key])
            .expect("GET must succeed");
        (answer[1] == 1).then(|| answer.slice(6..))
    }

    pub(super) fn commit(&mut self, family: u32, session: u64, tx: u64, route: &str) -> Answer {
        self.call(family, session, 101, encode_kv_commit(tx, route, 0))
    }

    pub(super) fn rollback(&mut self, family: u32, session: u64, tx: u64, route: &str) -> Answer {
        self.operation(family, session, 102, tx, &[route.as_bytes()])
    }

    pub(super) fn drop_scope(&mut self, family: u32, session: u64, route: &str) -> Answer {
        self.call(family, session, 112, encode_kv_begin(route, 1))
    }

    /// Run maintenance and wait until this family has finished it. A request
    /// sent right after `run_maintenance` could be served first.
    pub(super) fn finish_maintenance(&self, family: u32) {
        self.sink.run_maintenance();
        self.sink
            .run_on_family_for_tests(RouteFamily::new(family), |_| ());
    }

    /// Commit one row in its own transaction.
    pub(super) fn write(
        &mut self,
        family: u32,
        session: u64,
        route: &str,
        key: &[u8],
        value: &[u8],
    ) -> Answer {
        let tx = self.try_begin(family, session, route, 1)?;
        self.put(family, session, tx, route, (key, value))?;
        self.commit(family, session, tx, route)
    }

    /// End a session before its cleanup reaches the family, as the server does.
    pub(super) fn end_session(&self, family: u32, session: u64) {
        self.router
            .invalidate_session_work(RouteFamily::new(family), session);
    }

    pub(super) fn disconnect(
        &self,
        family: u32,
        session: u64,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.sink.deliver_high_priority(Envelope::new(
            RouteAddress::new(RouteFamily::new(family), Route::new("kv://inbound")),
            fitz_core::runtime::SessionCleanup {
                session_id: session,
            },
        ))
    }
}

fn answer(frame: &FrameContext) -> Answer {
    if frame.payload[0] == 0 {
        Ok(frame.payload.clone())
    } else {
        Err(error_codes::decode_error_body(&frame.payload).expect("error body"))
    }
}

pub(super) fn encode_kv_fields(tx: u64, fields: &[&[u8]]) -> Bytes {
    let mut payload = Vec::new();
    payload.put_u64(tx);
    for field in fields {
        payload.put_u32(usize_to_u32_saturating(field.len()));
        payload.put_slice(field);
    }
    Bytes::from(payload)
}
