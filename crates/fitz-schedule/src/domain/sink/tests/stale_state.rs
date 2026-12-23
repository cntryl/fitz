//! After an unknown commit outcome the actor's state may be stale. Requests
//! must be answered from reloaded state, or fail with a storage error class.

use super::*;
use crate::domain::{ScheduleFailureCategory, ScheduleStore};

const ROUTE: &str = "schedule://acme/jobs/stale/run";
const CREATE: u16 = 700;
const CANCEL: u16 = 701;
const LIST: u16 = 702;

struct Harness {
    sink: ScheduleDomain,
    store: ScheduleStore,
    router: Arc<Router>,
}

impl Harness {
    fn new() -> Self {
        let store = ScheduleStore::new(crate::testkit::create_test_engine_with_cfs(vec![1, 2]));
        let router = Arc::new(Router::new());
        let sink = ScheduleDomain::new(
            store.clone(),
            router.clone(),
            crate::control::admin::AdminReadModel::new(),
        );
        Self {
            sink,
            store,
            router,
        }
    }

    /// Send one request through production dispatch. `Err` holds the wire code.
    fn request(&self, family: u32, message_type: u16, payload: Bytes) -> Result<(), u16> {
        let family = RouteFamily::new(family);
        let client = RouteAddress::new(family, Route::new("inbox://session/7"));
        let mailbox = Arc::new(Mailbox::new(1));
        self.router.register(client.clone(), mailbox.clone());
        let frame = FrameContext::new(
            7,
            ChannelId::Sub,
            MessageType::new(message_type),
            payload,
            family,
        );
        self.sink
            .deliver(Envelope::from_route(
                client,
                RouteAddress::new(family, Route::new(ROUTE)),
                frame,
            ))
            .expect("deliver request");
        let reply = receive_envelope(&mailbox, "reply")
            .into_payload::<FrameContext>()
            .expect("reply frame")
            .payload;
        match reply[0] {
            0 => Ok(()),
            _ => Err(crate::wire::error_codes::decode_wire_error(&reply)
                .expect("error envelope")
                .code),
        }
    }

    fn create(&self) -> Result<(), u16> {
        self.create_with_payload(b"")
    }

    fn create_with_payload(&self, payload: &[u8]) -> Result<(), u16> {
        self.request(
            1,
            CREATE,
            encode_schedule_create(ROUTE, "* * * * *", payload),
        )
    }

    fn cancel(&self) -> Result<(), u16> {
        self.request(1, CANCEL, encode_schedule_subscribe(ROUTE))
    }

    fn list(&self, family: u32) -> Result<(), u16> {
        self.request(family, LIST, Bytes::new())
    }

    /// The next create applies, but its reply is lost and the reload fails.
    fn lose_next_commit_and_its_reload(&self) {
        self.store
            .report_unknown_after_next_applied_commit_for_tests();
        self.store.fail_next_load_for_tests();
    }
}

#[test]
fn should_cancel_the_durable_definition_after_an_unknown_create_outcome() {
    // Arrange
    let harness = Harness::new();
    harness.list(1).expect("start the family actor");
    harness.lose_next_commit_and_its_reload();
    let created = harness.create();

    // Act
    let cancelled = harness.cancel();
    let durable = harness.store.load_all(1).expect("load").schedules;

    // Assert
    assert_eq!(created, Err(ScheduleFailureCategory::Backend.code()));
    assert_eq!(cancelled, Ok(()));
    assert_eq!(durable, [], "a confirmed cancel leaves nothing to fire");
}

/// A create that matches what the actor holds is confirmed without a commit, so
/// the actor must not hold a definition that storage has already replaced.
#[test]
fn should_store_the_confirmed_payload_after_an_unknown_replacement_outcome() {
    // Arrange
    let harness = Harness::new();
    harness.create_with_payload(b"A").expect("create A");
    harness.lose_next_commit_and_its_reload();
    harness
        .create_with_payload(b"B")
        .expect_err("the replacement outcome is unknown");

    // Act
    let restored = harness.create_with_payload(b"A");
    let durable = harness.store.load_all(1).expect("load").schedules;

    // Assert
    assert_eq!(restored, Ok(()));
    let payloads: Vec<_> = durable.iter().map(|schedule| &schedule.payload).collect();
    assert_eq!(payloads, [&Bytes::from_static(b"A")]);
}

#[test]
fn should_report_a_backend_error_when_stale_state_cannot_be_reloaded() {
    // Arrange
    let harness = Harness::new();
    harness.list(1).expect("start the family actor");
    harness.lose_next_commit_and_its_reload();
    harness.create().expect_err("create outcome is unknown");
    harness.store.fail_next_load_for_tests();

    // Act
    let cancelled = harness.cancel();

    // Assert
    assert_eq!(cancelled, Err(ScheduleFailureCategory::Backend.code()));
}

#[test]
fn should_not_reload_a_family_for_an_unknown_outcome_in_another() {
    // Arrange
    let harness = Harness::new();
    harness.list(2).expect("start the quiet family");
    harness
        .store
        .report_unknown_after_next_applied_commit_for_tests();
    harness.create().expect_err("create outcome is unknown");
    harness.store.fail_next_load_for_tests();

    // Act
    let listed = harness.list(2);

    // Assert
    assert_eq!(listed, Ok(()), "the quiet family has nothing to reload");
}

#[test]
fn should_report_a_backend_error_while_an_earlier_commit_may_still_apply() {
    // Arrange: the create times out, and so does every commit sent after it.
    let harness = Harness::new();
    harness.list(1).expect("start the family actor");
    harness.store.delay_next_commits_for_tests(usize::MAX);
    harness.create().expect_err("create outcome is unknown");

    // Act
    let listed = harness.list(1);

    // Assert
    assert_eq!(listed, Err(ScheduleFailureCategory::Backend.code()));
}
