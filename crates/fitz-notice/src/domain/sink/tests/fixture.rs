//! A Notice domain with addressable sessions, for tests of what they see.

use super::*;
use crate::control::admin::SubscriptionRecord;
use crate::domain::sink::delivery_worker::NoticeDeliveryJob;
use fitz_core::observability::metrics::MetricsCollector;

pub(super) const PUBLISHER: u64 = 11;
pub(super) const ROUTE: &str = "notice://acme/app/events";

pub(super) struct Fixture {
    pub(super) family: RouteFamily,
    pub(super) router: Arc<Router>,
    pub(super) admin: Arc<crate::control::admin::AdminReadModel>,
    pub(super) metrics: MetricsCollector,
    pub(super) sink: NoticeDomain,
}

impl Fixture {
    pub(super) fn new() -> Self {
        Self::with_families(2)
    }

    /// Requests use the first family until `family` is changed.
    pub(super) fn with_families(count: u32) -> Self {
        let families = (1..=count).map(RouteFamily::new).collect::<Vec<_>>();
        let router = Arc::new(Router::new());
        let admin = crate::control::admin::AdminReadModel::new();
        let metrics = MetricsCollector::new();
        let sink = NoticeDomain::new_with_families(router.clone(), admin.clone(), &families)
            .with_metrics(metrics.clone());
        Self {
            family: RouteFamily::new(1),
            router,
            admin,
            metrics,
            sink,
        }
    }

    pub(super) fn inbox(&self, session: u64) -> RouteAddress {
        RouteAddress::new(
            self.family,
            Route::new(format!("inbox://session/{session}")),
        )
    }

    pub(super) fn connect(&self, session: u64, live: Arc<dyn MailboxSink>) {
        self.router.register(self.inbox(session), live);
    }

    /// Sends a request and returns the payload of its answer.
    pub(super) fn request(&self, session: u64, message_type: u16, payload: Bytes) -> Bytes {
        let mailbox = Arc::new(Mailbox::new(64));
        self.connect(session, mailbox.clone());
        self.deliver(
            session,
            FrameContext::new(
                session,
                ChannelId::Sub,
                MessageType::new(message_type),
                payload,
                self.family,
            ),
        );
        answer(&mailbox)
    }

    /// Subscribes a session and returns its inbox and the subscription's id.
    pub(super) fn subscribe(&self, session: u64, pattern: &str) -> (Arc<Mailbox>, u64) {
        let answer = self.request(session, 501, encode_notice_subscribe(pattern));
        assert_eq!(answer[..2], [0, 1], "status 0 with a subscription id");
        let mailbox = Arc::new(Mailbox::new(1_024));
        self.connect(session, mailbox.clone());
        let id = answer[2..10].try_into().expect("subscription id");
        (mailbox, u64::from_be_bytes(id))
    }

    pub(super) fn publish(&self, route: &str, payload: &[u8]) {
        self.deliver(PUBLISHER, self.publish_request(route, payload, false));
    }

    /// Publishes with `ACK_REQUESTED` and returns the error code of the answer.
    pub(super) fn publish_acknowledged(&self, route: &str, payload: &[u8]) -> Result<(), u16> {
        let mailbox = Arc::new(Mailbox::new(1));
        self.connect(PUBLISHER, mailbox.clone());
        self.deliver(PUBLISHER, self.publish_request(route, payload, true));
        let answer = answer(&mailbox);
        if answer[..] == [0] {
            return Ok(());
        }
        Err(error_code(&answer))
    }

    pub(super) fn dropped(&self) -> u64 {
        self.metrics
            .counter_get(crate::domain::metrics::METRIC_DELIVERY_DROPS_TOTAL)
    }

    fn publish_request(
        &self,
        route: &str,
        payload: &[u8],
        acknowledge: bool,
    ) -> crate::domain::NoticeClientRequest {
        use crate::domain::protocol::{NotificationMessage, PublishMessage};
        use fitz_core::runtime::{ClientChannel, ClientFrameMeta};

        let meta = ClientFrameMeta::new(PUBLISHER, ClientChannel::Pub, 500, self.family)
            .with_ack_requested(acknowledge);
        let payload = Bytes::copy_from_slice(payload);
        let message = PublishMessage::new(self.family, Route::new(route), payload);
        crate::domain::NoticeClientRequest::new(meta, Ok(NotificationMessage::Publish(message)))
    }

    fn deliver<T: std::any::Any + Send + Sync>(&self, session: u64, request: T) {
        let notice = RouteAddress::new(self.family, Route::new("notice://acme/inbound"));
        self.sink
            .deliver(Envelope::from_route(self.inbox(session), notice, request))
            .expect("request handled");
    }
}

/// One publish with `deliveries` for the session at `address`.
pub(super) fn job_for(
    address: &RouteAddress,
    deliveries: usize,
    payload: &Bytes,
) -> NoticeDeliveryJob {
    let target = Arc::new(NoticeDeliveryTarget::new(
        1,
        Arc::new(NoticeSubscriber::new(7, address.clone())),
        Arc::new(SubscriptionRecord::new(1, 1, 7, ROUTE)),
    ));
    let targets = vec![target; deliveries];
    NoticeDeliveryJob::new(targets, Route::new(ROUTE), payload.clone())
}

/// The answer in the mailbox. Notifications can arrive before it at any time.
fn answer(mailbox: &Mailbox) -> Bytes {
    loop {
        let envelope = mailbox.receiver().try_recv().expect("answer");
        let frame = envelope.into_payload::<FrameContext>().expect("frame");
        if frame.msg_type != MessageType::new(504) {
            return frame.payload;
        }
    }
}

pub(super) fn error_code(answer: &[u8]) -> u16 {
    crate::wire::error_codes::decode_error_body(answer)
        .expect("error body")
        .0
}

pub(super) fn wait_until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}
