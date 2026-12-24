//! New schedules refuse `*` anywhere in their route. Stored ones keep working.

use super::*;
use crate::domain::{ScheduleActor, ScheduleDeliveryMode, ScheduleStore};

const CREATE: u16 = 700;
const CANCEL: u16 = 701;
const LIST: u16 = 702;
const SUBSCRIBE: u16 = 703;
const NOTIFY: u16 = 705;
const CREATE_BATCH: u16 = 706;
const INVALID_TARGET: u16 = 7053;
const CRON: &str = "* * * * *";

/// `*` inside a segment: at its start, in the middle and at its end.
const WILDCARD_ROUTES: [&str; 6] = [
    "schedule://*acme/app/users/run",
    "schedule://acme/*pp/users/run",
    "schedule://acme/app/us*rs/run",
    "schedule://acme/app/us**rs/run",
    "schedule://acme/app/users*/run",
    "schedule://acme/app/users/run*",
];
const STORED: &str = "schedule://acme/app/us*rs/run";

struct Harness {
    sink: ScheduleDomain,
    mailbox: Arc<Mailbox>,
}

impl Harness {
    /// A broker over `store`, started as after a restart.
    fn start(store: ScheduleStore) -> Self {
        let router = Arc::new(Router::new());
        let mailbox = Arc::new(Mailbox::new(64));
        router.register(client(), mailbox.clone());
        let sink = ScheduleDomain::new(store, router, crate::control::admin::AdminReadModel::new());
        sink.preload_persisted_families().expect("start the broker");
        Self { sink, mailbox }
    }

    fn send(&self, message_type: u16, payload: Bytes) -> FrameContext {
        self.sink
            .deliver(Envelope::from_route(
                client(),
                RouteAddress::new(family(), Route::new(STORED)),
                FrameContext::new(
                    1,
                    ChannelId::Sub,
                    MessageType::new(message_type),
                    payload,
                    family(),
                ),
            ))
            .expect("deliver");
        receive_envelope(&self.mailbox, "reply")
            .into_payload::<FrameContext>()
            .expect("response frame")
    }

    /// `Err` carries the error code of the reply.
    fn request(&self, message_type: u16, payload: Bytes) -> Result<(), u16> {
        let reply = self.send(message_type, payload);
        match crate::wire::error_codes::decode_error_body(&reply.payload) {
            Ok((code, _)) => Err(code),
            Err(_) => Ok(()),
        }
    }

    fn listed_routes(&self) -> Vec<String> {
        let reply = self.send(LIST, Bytes::new());
        let mut decoder = PayloadDecoder::new(&reply.payload);
        assert_eq!(decoder.get_u8().expect("status"), 0);
        decoder.get_u8().expect("page version");
        decoder.get_u8().expect("has more");
        decoder.get_optional_string().expect("continuation");
        let mut routes = Vec::new();
        while decoder.get_u8().expect("entry flag") == 1 {
            routes.push(decoder.get_string().expect("route"));
            decoder.get_string().expect("cron");
            decoder.get_u8().expect("delivery mode");
            decoder.get_bytes().expect("payload");
        }
        routes
    }
}

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

fn client() -> RouteAddress {
    RouteAddress::new(family(), Route::new("inbox://session/1"))
}

fn empty_store() -> ScheduleStore {
    ScheduleStore::new(crate::testkit::create_in_memory_test_engine_with_cfs(&[1]))
}

/// A store as an older broker left it, with a `*` inside a segment.
fn store_with_wildcard_schedule() -> ScheduleStore {
    let store = empty_store();
    ScheduleActor::new(
        family(),
        store.clone(),
        fitz_storage::domains::WritePolicy::Buffered,
    )
    .create_schedule_with_mode(
        STORED.to_string(),
        CRON.to_string(),
        ScheduleDeliveryMode::Broadcast,
        Bytes::from_static(b"old"),
    )
    .expect("store the schedule");
    store
}

fn create_batch(routes: &[&str]) -> Bytes {
    let mut encoder = PayloadEncoder::new();
    encoder.put_u32(u32::try_from(routes.len()).expect("batch size"));
    for route in routes {
        encoder.put_string(route);
        encoder.put_string(CRON);
        encoder.put_u8(ScheduleDeliveryMode::Broadcast as u8);
        encoder.put_bytes(b"old");
    }
    Bytes::from(encoder.finish())
}

#[test]
fn should_refuse_create_given_a_wildcard_inside_a_segment() {
    // Arrange
    let harness = Harness::start(empty_store());

    // Act
    let replies = WILDCARD_ROUTES
        .map(|route| harness.request(CREATE, encode_schedule_create(route, CRON, b"new")));

    // Assert
    assert_eq!(replies, [Err(INVALID_TARGET); 6]);
    assert_eq!(harness.listed_routes(), [] as [String; 0]);
}

#[test]
fn should_refuse_a_whole_batch_given_a_wildcard_inside_a_segment() {
    // Arrange
    let harness = Harness::start(empty_store());

    // Act
    let replies = WILDCARD_ROUTES.map(|route| {
        harness.request(
            CREATE_BATCH,
            create_batch(&["schedule://acme/app/good/run", route]),
        )
    });

    // Assert
    assert_eq!(replies, [Err(INVALID_TARGET); 6]);
    assert_eq!(harness.listed_routes(), [] as [String; 0]);
}

#[test]
fn should_refuse_to_change_a_stored_schedule_with_a_wildcard() {
    // Arrange
    let harness = Harness::start(store_with_wildcard_schedule());

    // Act
    let reply = harness.request(CREATE, encode_schedule_create(STORED, CRON, b"changed"));

    // Assert
    assert_eq!(reply, Err(INVALID_TARGET));
}

#[test]
fn should_accept_a_stored_schedule_with_a_wildcard_sent_again_unchanged() {
    // Arrange
    let harness = Harness::start(store_with_wildcard_schedule());

    // Act
    let single = harness.request(CREATE, encode_schedule_create(STORED, CRON, b"old"));
    let batch = harness.request(CREATE_BATCH, create_batch(&[STORED]));

    // Assert
    assert_eq!((single, batch), (Ok(()), Ok(())));
}

#[test]
fn should_keep_a_stored_schedule_with_a_wildcard_working_after_a_restart() {
    // Arrange
    let harness = Harness::start(store_with_wildcard_schedule());
    harness
        .request(SUBSCRIBE, encode_schedule_subscribe("schedule://**"))
        .expect("subscribe");
    let listed = harness.listed_routes();
    harness.sink.prepare_actor_scan_for_tests(family(), 1);

    // Act
    harness.sink.scan_due_schedules();
    let fired = receive_envelope(&harness.mailbox, "notification")
        .into_payload::<FrameContext>()
        .expect("notify frame");
    let cancelled = harness.request(CANCEL, encode_schedule_subscribe(STORED));

    // Assert
    assert_eq!(listed, [STORED]);
    assert_eq!(fired.msg_type.as_u16(), NOTIFY);
    assert_eq!(cancelled, Ok(()));
    assert_eq!(harness.listed_routes(), [] as [String; 0]);
}
