//! The cost of one Notice operation must not depend on unrelated subscriptions.

use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{
    ClientChannel, ClientFrameMeta, DeliveryError, Envelope, MailboxSink, Router,
};
use fitz_core::session::SessionId;
use fitz_notice::control::admin::AdminReadModel;
use fitz_notice::protocol::{
    NotificationMessage, PublishMessage, SubscribeMessage, UnsubscribeAllMessage,
};
use fitz_notice::{NoticeClientRequest, NoticeClientResponse, NoticeDomain};
use serial_test::serial;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

struct CountingAllocator;

// SAFETY: every call is forwarded unchanged to the system allocator.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

const HOT_ROUTE: &str = "notice://acme/hot/events";
/// Below the limit for wildcards, which is 128.
const SUBSCRIPTIONS_PER_SESSION: u64 = 100;
const PUBLISHER: u64 = 9_000;
const VISITOR: u64 = 8_000;

/// A session that keeps up with everything it is sent.
struct Session;

impl MailboxSink for Session {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        if let Some(answer) = envelope.payload::<NoticeClientResponse>() {
            assert!(!answer.response.is_failure(), "{:?}", answer.response);
        }
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

/// One Notice family and its sessions.
struct Family {
    id: RouteFamily,
    router: Arc<Router>,
    domain: NoticeDomain,
}

impl Family {
    /// Session 1 subscribes to the hot route; others hold `unrelated` more, which
    /// end in `suffix`.
    fn with_unrelated_subscriptions(unrelated: u64, suffix: &str) -> Self {
        let id = RouteFamily::new(1);
        let router = Arc::new(Router::new());
        let domain = NoticeDomain::new_with_families(router.clone(), AdminReadModel::new(), &[id]);
        let this = Self { id, router, domain };
        for session in [1, PUBLISHER, VISITOR] {
            this.connect(session);
        }
        this.subscribe(1, HOT_ROUTE.to_owned());
        for id in 0..unrelated {
            let session = 2 + id / SUBSCRIPTIONS_PER_SESSION;
            this.connect(session);
            this.subscribe(session, format!("notice://acme/cold/{id}{suffix}"));
        }
        this
    }

    fn connect(&self, session: u64) {
        self.router.register(self.inbox(session), Arc::new(Session));
    }

    fn inbox(&self, session: u64) -> RouteAddress {
        RouteAddress::new(self.id, Route::new(format!("inbox://session/{session}")))
    }

    /// Sends one acknowledged request and waits for its answer.
    fn send(&self, session: u64, message_type: u16, message: NotificationMessage) {
        let meta = ClientFrameMeta::new(session, ClientChannel::Pub, message_type, self.id)
            .with_ack_requested(true);
        self.domain
            .deliver(Envelope::from_route(
                self.inbox(session),
                RouteAddress::new(self.id, Route::new("notice://acme/inbound")),
                NoticeClientRequest::new(meta, Ok(message)),
            ))
            .expect("request handled by the family actor");
    }

    fn subscribe(&self, session: u64, route: String) {
        let subscriber = self.inbox(session);
        let message =
            SubscribeMessage::new(self.id, Route::new(route), SessionId(session), subscriber);
        self.send(session, 501, NotificationMessage::Subscribe(message));
    }

    fn unsubscribe_all(&self, session: u64) {
        let message = UnsubscribeAllMessage::new(SessionId(session), self.inbox(session));
        self.send(session, 503, NotificationMessage::UnsubscribeAll(message));
    }

    fn publish(&self) {
        let payload = Bytes::from_static(b"event");
        let message = PublishMessage::new(self.id, Route::new(HOT_ROUTE), payload);
        self.send(PUBLISHER, 500, NotificationMessage::Publish(message));
    }
}

/// How much `counter` grows with each call.
fn growth_per_call(counter: &AtomicU64, calls: u64, call: impl Fn()) -> u64 {
    call();
    let before = counter.load(Ordering::Relaxed);
    for _ in 0..calls {
        call();
    }
    (counter.load(Ordering::Relaxed) - before) / calls
}

#[test]
#[serial]
fn should_not_do_more_work_per_operation_when_unrelated_subscriptions_exist() {
    // Arrange
    let few = Family::with_unrelated_subscriptions(10, "");
    let many = Family::with_unrelated_subscriptions(1_000, "");
    let join_and_leave = |family: &Family| {
        family.subscribe(VISITOR, "notice://acme/short/lived".to_owned());
        family.unsubscribe_all(VISITOR);
    };

    // Act
    let publish =
        [&few, &many].map(|family| growth_per_call(&ALLOCATIONS, 10, || family.publish()));
    let membership =
        [&few, &many].map(|family| growth_per_call(&ALLOCATIONS, 10, || join_and_leave(family)));

    // Assert
    for (operation, [few, many]) in [("publish", publish), ("join and leave", membership)] {
        assert!(
            many < few * 2,
            "allocations per {operation}: {few} with 10 unrelated subscriptions, {many} with 1,000"
        );
    }
}

#[test]
#[serial]
fn should_not_use_more_memory_per_publish_when_unrelated_wildcards_exist() {
    // Arrange
    let few = Family::with_unrelated_subscriptions(10, "/*");
    let many = Family::with_unrelated_subscriptions(2_000, "/*");

    // Act
    let [few, many] = [&few, &many].map(|family| growth_per_call(&BYTES, 10, || family.publish()));

    // Assert
    assert!(
        many < few * 2,
        "bytes per publish: {few} with 10 unrelated wildcards, {many} with 2,000"
    );
}
