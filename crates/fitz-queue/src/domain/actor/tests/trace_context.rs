//! The optional trace context row of a message.

use super::*;
use crate::domain::actor::recovery_store::QueueStore;
use crate::domain::retention::QueueRetention;
use fitz_core::protocol::wire3::extensions::TraceContextList;

/// `[string traceparent][string tracestate]`, opaque to the actor.
const TRACE: &[u8] = b"\0\0\0\x0200\0\0\0\0";
const WORKER: u64 = 7;
const FAMILY: u32 = 1;
const ANSWER_LIMIT: usize = 64 * 1_024;

/// The header of a ready message with ID 1, enqueued and visible at
/// `1_700_000_000_000` ms, as Fitz 0.5.4 stores it.
const HEADER_0_5_4: [u8; 79] = {
    let mut header = [0; 79];
    header[0] = 2; // version
    header[2] = 1; // enqueue sequence
    let time = [0x00, 0x68, 0xe5, 0xcf, 0x8b, 0x01, 0x00, 0x00];
    let mut index = 0;
    while index < time.len() {
        header[22 + index] = time[index]; // visible at
        header[30 + index] = time[index]; // first enqueued at
        index += 1;
    }
    header
};

/// The ID reservation that goes with it.
const NEXT_ID: [u8; 8] = 257_u64.to_le_bytes();

struct Fixture {
    clock: MockClock,
    store: Arc<cntryl_midge::Engine>,
    key: QueueKey,
    retention: QueueRetention,
}

impl Fixture {
    fn new() -> Self {
        let mut key = unique_queue_key("trace-context");
        key.family = RouteFamily::new(FAMILY);
        Self {
            clock: MockClock::new(),
            store: create_test_engine_with_cfs(vec![FAMILY]),
            key,
            retention: QueueRetention::default(),
        }
    }

    /// The queue after a start of the broker. A message has one attempt.
    fn load(&self) -> QueueActor {
        QueueActor::prepare_persisted_state_for_existing_families(self.store.clone())
            .expect("reconcile stored queues");
        QueueActor::with_clock(
            self.key.family,
            self.key.clone(),
            self.store.clone(),
            Box::new(self.clock.clone()),
            Some(1),
            crate::utils::idempotency::default_dedup_store(),
        )
        .with_retention(self.retention)
    }

    fn put(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut txn = self
            .store
            .begin_tx(FAMILY, cntryl_midge::TransactionMode::ReadWrite)
            .expect("begin write");
        txn.put(key, value, None).expect("write row");
        txn.commit(cntryl_midge::WriteOptions::buffered())
            .expect("commit row");
    }

    /// The stored rows of `marker`, without their prefix.
    fn rows(&self, marker: u8) -> Vec<(Vec<u8>, Vec<u8>)> {
        let prefix = QueueActor::prefixed_queue_key(&self.key, marker);
        let txn = self
            .store
            .begin_tx(FAMILY, cntryl_midge::TransactionMode::ReadOnly)
            .expect("begin read");
        let query = cntryl_midge::Query::new().prefix(Bytes::copy_from_slice(&prefix));
        txn.scan(&query)
            .expect("scan rows")
            .map(|row| row.expect("read row"))
            .map(|(key, value)| (key[prefix.len()..].to_vec(), value.to_vec()))
            .collect()
    }
}

fn send(actor: &mut QueueActor, body: &'static [u8], trace_context: Option<&'static [u8]>) {
    let response = actor.handle_send_with_trace_context(
        Bytes::from_static(body),
        None,
        None,
        trace_context.map(Bytes::from_static),
    );
    assert!(matches!(response, QueueResponse::Sent { .. }));
}

fn reserve(actor: &mut QueueActor) -> Vec<ReservedMessage> {
    match actor.handle_receive_for_session(WORKER, 30, Some(10)) {
        QueueResponse::Received { messages } => messages,
        other => panic!("expected messages, found {other:?}"),
    }
}

/// The `trace_contexts` field of an answer with these messages.
fn listed(actor: &QueueActor, messages: &[ReservedMessage]) -> Option<Bytes> {
    let mut list = TraceContextList::new(0, ANSWER_LIMIT);
    let ids = messages.iter().map(|message| message.id).enumerate();
    assert!(actor.list_trace_contexts(ids, &mut list));
    list.finish()
}

/// The field when only the message at `index` has [`TRACE`].
fn only(index: u32) -> Bytes {
    let mut value = 1_u32.to_be_bytes().to_vec();
    value.extend_from_slice(&index.to_be_bytes());
    value.extend_from_slice(TRACE);
    value.into()
}

#[test]
fn should_return_the_trace_context_of_each_message_that_has_one() {
    // Arrange
    let mut actor = Fixture::new().load();
    send(&mut actor, b"plain", None);
    send(&mut actor, b"traced", Some(TRACE));

    // Act
    let messages = reserve(&mut actor);

    // Assert
    let traced = messages
        .iter()
        .position(|message| message.body == b"traced"[..]);
    let traced = u32::try_from(traced.expect("traced message")).unwrap();
    assert_eq!(listed(&actor, &messages), Some(only(traced)));
}

#[test]
fn should_store_a_message_without_a_trace_context_as_before() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    let id = 1_u64.to_be_bytes().to_vec();

    // Act
    send(&mut actor, b"job", None);

    // Assert
    assert_eq!(
        fixture.rows(QUEUE_KEY_FAMILY_HEADER),
        [(id.clone(), HEADER_0_5_4.to_vec())]
    );
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_BODY), [(id, b"job".to_vec())]);
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
}

#[test]
fn should_change_only_the_added_row_for_a_message_with_a_trace_context() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    let id = 1_u64.to_be_bytes().to_vec();

    // Act
    send(&mut actor, b"job", Some(TRACE));

    // Assert
    assert_eq!(
        fixture.rows(QUEUE_KEY_FAMILY_HEADER),
        [(id.clone(), HEADER_0_5_4.to_vec())]
    );
    assert_eq!(
        fixture.rows(QUEUE_KEY_FAMILY_BODY),
        [(id.clone(), b"job".to_vec())]
    );
    let row = [&[1][..], &HEADER_0_5_4[30..38], TRACE].concat();
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT), [(id, row)]);
}

#[test]
fn should_reserve_a_message_that_an_older_broker_stored() {
    // Arrange
    let fixture = Fixture::new();
    let id = MessageId::new(1);
    fixture.put(
        QueueActor::header_key(&fixture.key, id),
        HEADER_0_5_4.to_vec(),
    );
    fixture.put(QueueActor::body_key(&fixture.key, id), b"job".to_vec());
    fixture.put(QueueActor::meta_key(&fixture.key), NEXT_ID.to_vec());
    let mut actor = fixture.load();

    // Act
    let messages = reserve(&mut actor);

    // Assert
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body, b"job"[..]);
    assert_eq!(listed(&actor, &messages), None);
}

#[test]
fn should_keep_the_trace_context_across_a_restart() {
    // Arrange
    let fixture = Fixture::new();
    send(&mut fixture.load(), b"job", Some(TRACE));
    let mut restarted = fixture.load();

    // Act
    let messages = reserve(&mut restarted);

    // Assert
    assert_eq!(listed(&restarted, &messages), Some(only(0)));
}

#[test]
fn should_keep_the_trace_context_when_a_lease_expires() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    actor.max_attempts = None;
    send(&mut actor, b"job", Some(TRACE));
    reserve(&mut actor);
    fixture.clock.advance(Duration::from_secs(31));
    actor.process_expired_timers();

    // Act
    let messages = reserve(&mut actor);

    // Assert
    assert_eq!(messages[0].attempts, 2);
    assert_eq!(listed(&actor, &messages), Some(only(0)));
}

#[test]
fn should_keep_the_trace_context_after_a_nack() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    actor.max_attempts = None;
    send(&mut actor, b"job", Some(TRACE));
    let first = reserve(&mut actor);
    actor.handle_nack_for_session(WORKER, first[0].id, first[0].token, 5);
    fixture.clock.advance(Duration::from_secs(6));
    actor.process_due_work();

    // Act
    let messages = reserve(&mut actor);

    // Assert
    assert_eq!(listed(&actor, &messages), Some(only(0)));
}

#[test]
fn should_return_the_trace_context_of_a_delayed_message() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    let trace_context = Some(Bytes::from_static(TRACE));
    actor.handle_send_with_trace_context(Bytes::new(), Some(10), None, trace_context);
    fixture.clock.advance(Duration::from_secs(11));
    actor.process_due_work();

    // Act
    let messages = reserve(&mut actor);

    // Assert
    assert_eq!(listed(&actor, &messages), Some(only(0)));
}

#[test]
fn should_keep_the_trace_context_of_a_replayed_dead_letter_past_the_dead_letter_ttl() {
    // Arrange
    let mut fixture = Fixture::new();
    fixture.retention.dlq_seconds = Some(1);
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    let id = reserve(&mut actor)[0].id;
    fixture.clock.advance(Duration::from_secs(31));
    actor.process_expired_timers();

    // Act
    let replayed = actor.replay_dead_letter(id);

    // Assert
    assert_eq!(replayed, Ok(true));
    // Storage counts the TTL of a row in real time.
    std::thread::sleep(Duration::from_millis(2_100));
    let messages = reserve(&mut actor);
    assert_eq!(listed(&actor, &messages), Some(only(0)));
}

/// Storage fails to read the trace context of the message with ID 1.
fn make_trace_context_unreadable(fixture: &Fixture) {
    let prefix = QueueActor::prefixed_queue_key(&fixture.key, QUEUE_KEY_FAMILY_TRACE_CONTEXT);
    QueueStore::fail_reads_of_for_tests(QueueActor::cached_id_key(&prefix, MessageId::new(1)));
}

#[test]
fn should_dead_letter_a_message_whose_trace_context_cannot_be_read() {
    // Arrange
    let mut fixture = Fixture::new();
    fixture.retention.dlq_seconds = Some(3_600);
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    reserve(&mut actor);
    fixture.clock.advance(Duration::from_secs(31));
    make_trace_context_unreadable(&fixture);

    // Act
    actor.process_expired_timers();

    // Assert
    assert_eq!(actor.live_counts().dead_letters, 1);
}

#[test]
fn should_replay_a_dead_letter_whose_trace_context_cannot_be_read() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    let id = reserve(&mut actor)[0].id;
    fixture.clock.advance(Duration::from_secs(31));
    actor.process_expired_timers();
    make_trace_context_unreadable(&fixture);

    // Act
    let replayed = actor.replay_dead_letter(id);

    // Assert
    assert_eq!(replayed, Ok(true));
}

/// Storage refuses the next write for its size, as in cloud mode.
fn refuse_next_write_for_its_size() {
    let refusal = "transaction needs 9 WAL replay bytes; recovery replays at most 8 bytes";
    let refusal = cntryl_midge::MidgeError::resource_limit(
        cntryl_midge::ResourceLimitReason::TransactionTooLarge { bytes: 9, limit: 8 },
        refusal.to_string(),
    );
    QueueStore::fail_next_commit_for_tests(refusal);
}

#[test]
fn should_accept_a_message_whose_trace_context_is_too_large_for_storage() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    refuse_next_write_for_its_size();

    // Act
    send(&mut actor, b"job", Some(TRACE));

    // Assert
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_BODY).len(), 1);
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
}

#[test]
fn should_refuse_a_message_that_is_too_large_for_storage_without_a_trace_context() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    refuse_next_write_for_its_size();

    // Act
    let response = actor.handle_send_with_trace_context(Bytes::new(), None, None, None);

    // Assert
    assert!(matches!(response, QueueResponse::Error { .. }));
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_BODY).len(), 0);
}

#[test]
fn should_dead_letter_a_message_whose_trace_context_is_too_large_for_storage() {
    // Arrange
    let mut fixture = Fixture::new();
    fixture.retention.dlq_seconds = Some(3_600);
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    reserve(&mut actor);
    fixture.clock.advance(Duration::from_secs(31));
    refuse_next_write_for_its_size();

    // Act
    actor.process_expired_timers();

    // Assert
    assert_eq!(actor.live_counts().dead_letters, 1);
}

/// Storage has no L0 slot free for the next write.
fn refuse_next_write_for_a_missing_slot() {
    let refusal = "column family 1 has no free L0 slot (15/14)";
    QueueStore::fail_next_commit_for_tests(cntryl_midge::MidgeError::from(
        cntryl_midge::WriteStall::new(cntryl_midge::WriteStallReason::L0Slots, refusal.into())
            .with_family(1),
    ));
}

#[test]
fn should_dead_letter_a_nacked_message_when_storage_refuses_its_size_or_has_no_slot() {
    for refusals in [
        [
            refuse_next_write_for_its_size,
            refuse_next_write_for_a_missing_slot,
        ],
        [
            refuse_next_write_for_a_missing_slot,
            refuse_next_write_for_its_size,
        ],
    ] {
        // Arrange
        let mut fixture = Fixture::new();
        fixture.retention.dlq_seconds = Some(3_600);
        let mut actor = fixture.load();
        send(&mut actor, b"job", Some(TRACE));
        let message = reserve(&mut actor).remove(0);
        for refuse in refusals {
            refuse();
        }

        // Act
        let response = actor.handle_nack_for_session(WORKER, message.id, message.token, 0);

        // Assert
        assert_eq!(response, QueueResponse::Nacked);
        assert_eq!(actor.live_counts().dead_letters, 1);
    }
}

#[test]
fn should_replay_a_dead_letter_whose_trace_context_is_too_large_for_storage() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    let id = reserve(&mut actor)[0].id;
    fixture.clock.advance(Duration::from_secs(31));
    actor.process_expired_timers();
    refuse_next_write_for_its_size();

    // Act
    let replayed = actor.replay_dead_letter(id);

    // Assert
    assert_eq!(replayed, Ok(true));
    // The write that failed would have stored the same value again.
    let messages = reserve(&mut actor);
    assert_eq!(listed(&actor, &messages), Some(only(0)));
}

#[test]
fn should_delete_the_trace_context_with_a_completed_message() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    let message = reserve(&mut actor).remove(0);

    // Act
    let response = actor.handle_ack_for_session(WORKER, message.id, message.token);

    // Assert
    assert_eq!(response, QueueResponse::Acked);
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
}

#[test]
fn should_delete_the_trace_context_with_a_purged_dead_letter() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    let id = reserve(&mut actor)[0].id;
    fixture.clock.advance(Duration::from_secs(31));
    actor.process_expired_timers();

    // Act
    let purged = actor.purge_dead_letter(id);

    // Assert
    assert_eq!(purged, Ok(true));
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
}

#[test]
fn should_delete_the_trace_context_with_an_expired_message() {
    // Arrange
    let mut fixture = Fixture::new();
    fixture.retention.message_seconds = Some(3_600);
    let mut actor = fixture.load();
    send(&mut actor, b"job", Some(TRACE));
    fixture.clock.advance(Duration::from_secs(3_601));

    // Act
    actor.process_due_work();

    // Assert
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
}

#[test]
fn should_not_return_the_trace_context_of_an_earlier_message_with_the_same_id() {
    // Arrange
    let fixture = Fixture::new();
    let id = MessageId::new(1);
    let mut row = vec![1];
    row.extend_from_slice(&1_600_000_000_000_u64.to_le_bytes());
    row.extend_from_slice(TRACE);
    for (marker, value) in [
        (QUEUE_KEY_FAMILY_HEADER, HEADER_0_5_4.to_vec()),
        (QUEUE_KEY_FAMILY_BODY, b"job".to_vec()),
        (QUEUE_KEY_FAMILY_TRACE_CONTEXT, row),
    ] {
        let prefix = QueueActor::prefixed_queue_key(&fixture.key, marker);
        fixture.put(QueueActor::cached_id_key(&prefix, id), value);
    }
    fixture.put(QueueActor::meta_key(&fixture.key), NEXT_ID.to_vec());
    let mut actor = fixture.load();

    // Act
    let messages = reserve(&mut actor);

    // Assert
    assert_eq!(messages.len(), 1);
    assert_eq!(listed(&actor, &messages), None);
}

#[test]
fn should_accept_the_largest_body_without_its_trace_context() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    let body = Bytes::from(vec![b'x'; actor.deliverable_body_limit()]);

    // Act
    let response =
        actor.handle_send_with_trace_context(body, None, None, Some(Bytes::from_static(TRACE)));

    // Assert
    assert!(matches!(response, QueueResponse::Sent { .. }));
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
}

#[test]
fn should_stop_listing_when_the_answer_is_full() {
    // Arrange
    let fixture = Fixture::new();
    let mut actor = fixture.load();
    send(&mut actor, b"one", Some(TRACE));
    send(&mut actor, b"two", Some(TRACE));
    let messages = reserve(&mut actor);
    let ids = messages.iter().map(|message| message.id).enumerate();
    let room_for_one = 4 + 6 + 4 + 4 + TRACE.len();
    let mut list = TraceContextList::new(0, room_for_one);

    // Act
    let complete = actor.list_trace_contexts(ids, &mut list);

    // Assert
    assert_eq!(messages.len(), 2);
    assert!(!complete);
    assert_eq!(list.finish(), Some(only(0)));
}

#[test]
fn should_discard_the_trace_context_of_a_message_that_an_older_broker_deleted() {
    // Arrange
    let fixture = Fixture::new();
    send(&mut fixture.load(), b"kept", None);
    let prefix = QueueActor::trace_context_key_prefix(&fixture.key);
    fixture.put(
        QueueActor::cached_id_key(&prefix, MessageId::new(9)),
        vec![0xff],
    );

    // Act
    let mut actor = fixture.load();

    // Assert
    assert_eq!(fixture.rows(QUEUE_KEY_FAMILY_TRACE_CONTEXT).len(), 0);
    assert_eq!(actor.recovery_path, RecoveryPath::IndexHit);
    assert_eq!(reserve(&mut actor)[0].body, b"kept"[..]);
}
