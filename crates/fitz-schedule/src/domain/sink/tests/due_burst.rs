//! A burst of due schedules fires in bounded batches that follow each other
//! without waiting for the timer, and that leave room for other work.

use super::super::model::{ScheduleDomainCommand, ScheduleSubscription, ScheduleSubscriptionSet};
use super::*;
use crate::domain::actor::MAX_DUE_CLAIMS_PER_SCAN;
use crate::domain::{ScheduleActor, ScheduleCreateEntry, ScheduleDeliveryMode, ScheduleStore};

const SESSION: u64 = 7;
const NOTIFY: u16 = 705;
const BURST: usize = MAX_DUE_CLAIMS_PER_SCAN * 5 + 1;

/// A session inbox that can run one action while a scan hands it a notification,
/// which is after the claim commit and before the acknowledgement commit.
struct Client {
    inbox: Mailbox,
    during_next_notify: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl MailboxSink for Client {
    fn deliver(&self, envelope: Envelope) -> Result<(), fitz_core::runtime::DeliveryError> {
        let action = self.during_next_notify.lock().expect("action").take();
        if let Some(action) = action {
            action();
        }
        self.inbox.deliver(envelope)
    }

    fn deliver_high_priority(
        &self,
        envelope: Envelope,
    ) -> Result<(), fitz_core::runtime::DeliveryError> {
        self.deliver(envelope)
    }
}

/// A family with `BURST` due schedules, and sessions that each watch all of
/// them. The clock moves only when a test moves it.
struct Harness {
    admin: Arc<crate::control::admin::AdminReadModel>,
    sink: ScheduleDomain,
    store: ScheduleStore,
    router: Arc<Router>,
    clock: Arc<MockClock>,
    clients: Vec<Arc<Client>>,
}

impl Harness {
    /// One session with room for every notification.
    fn new() -> Self {
        Self::with_clients(ScheduleDeliveryMode::Broadcast, &[BURST * 2])
    }

    fn with_clients(delivery_mode: ScheduleDeliveryMode, inbox_capacities: &[usize]) -> Self {
        Self::with_payloads(delivery_mode, inbox_capacities, 0)
    }

    fn with_payloads(
        delivery_mode: ScheduleDeliveryMode,
        inbox_capacities: &[usize],
        payload_len: usize,
    ) -> Self {
        let clock = Arc::new(MockClock::new(1_700_000_010_000));
        let store = ScheduleStore::new(crate::testkit::create_in_memory_test_engine_with_cfs(&[1]));
        let mut actor = ScheduleActor::new_with_clock(
            family(),
            store.clone(),
            fitz_storage::domains::WritePolicy::Buffered,
            clock.clone(),
        );
        let entries: Vec<_> = (0..BURST)
            .map(|index| ScheduleCreateEntry {
                route: format!("schedule://acme/jobs/job-{index}/run"),
                cron: "* * * * *".to_string(),
                delivery_mode,
                payload: Bytes::from(vec![7; payload_len]),
            })
            .collect();
        for batch in entries.chunks(MAX_DUE_CLAIMS_PER_SCAN) {
            actor
                .create_schedules(batch.to_vec())
                .expect("create schedules");
        }
        clock.advance(Duration::from_mins(1));

        let router = Arc::new(Router::new());
        let mut subscriptions = ScheduleSubscriptionSet::new();
        let mut clients = Vec::new();
        for (session_id, capacity) in (SESSION..).zip(inbox_capacities) {
            let client = Arc::new(Client {
                inbox: Mailbox::new(*capacity),
                during_next_notify: std::sync::Mutex::default(),
            });
            router.register(client_address(session_id), client.clone());
            subscriptions.insert(
                family(),
                ScheduleSubscription {
                    pattern: fitz_core::runtime::matcher::Pattern::new("schedule://**"),
                    session_id,
                    subscription_id: session_id,
                    subscriber: client_address(session_id),
                },
            );
            clients.push(client);
        }
        let admin = crate::control::admin::AdminReadModel::new();
        let sink = ScheduleDomain::new(store.clone(), router.clone(), admin.clone());
        sink.insert_actor_for_tests(family(), actor);
        sink.insert_subscriptions_for_tests(family(), subscriptions);
        Self {
            admin,
            sink,
            store,
            router,
            clock,
            clients,
        }
    }

    /// Storage has no room for the next scan as one transaction, and then fails
    /// the second one of the smaller transactions.
    fn fail_second_part_of_next_scan(&self) {
        let no_room = cntryl_midge::MidgeError::resource_limit(
            cntryl_midge::ResourceLimitReason::Memory,
            "no memory for it".to_string(),
        );
        self.store.refuse_next_commit_for_tests(no_room);
        self.store.fail_commit_after_for_tests(2);
    }

    /// From the next scan on, storage takes large claims only in small
    /// transactions.
    fn split_large_scans(&self) {
        let too_large = "transaction needs 9 WAL replay bytes; recovery replays at most 8 bytes \
                         with the configured memory budget";
        self.store
            .refuse_next_commit_for_tests(cntryl_midge::MidgeError::resource_limit(
                cntryl_midge::ResourceLimitReason::TransactionTooLarge { bytes: 9, limit: 8 },
                too_large.to_string(),
            ));
    }

    fn during_next_notify(&self, action: impl FnOnce() + Send + 'static) {
        *self.clients[0].during_next_notify.lock().expect("action") = Some(Box::new(action));
    }

    /// Run one timer scan, and one follow-up scan if it queues one. Returns how
    /// many notifications the sessions got, and empties their inboxes.
    fn tick(&self) -> usize {
        self.tick_after(Duration::from_millis(250), &self.clients)
    }

    /// Like `tick`, but let `elapsed` pass, and empty only the inboxes of
    /// `reading`.
    fn tick_after(&self, elapsed: Duration, reading: &[Arc<Client>]) -> usize {
        self.clock.advance(elapsed);
        self.sink.scan_due_schedules();
        self.settle();
        reading
            .iter()
            .map(|client| client.inbox.receiver().try_iter().count())
            .sum()
    }

    /// Wait until the control lane, and then everything already waiting in the
    /// normal lane, has been handled.
    fn settle(&self) {
        self.sink.settle_for_tests();
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        while self
            .sink
            .try_send(
                family(),
                fitz_core::runtime::FamilyActorLane::Normal,
                ScheduleDomainCommand::ReadLiveCounts(reply_tx.clone()),
            )
            .is_err()
        {
            std::thread::yield_now();
        }
        reply_rx.recv().expect("normal lane is handled");
    }

    /// Queue a client request that answers with a frame that is no notification.
    fn queue_request(&self) {
        let route = "schedule://acme/jobs/unknown/run";
        let cancel_unknown = FrameContext::new(
            SESSION,
            ChannelId::Sub,
            MessageType::new(701),
            encode_schedule_subscribe(route),
            family(),
        );
        self.sink
            .deliver(Envelope::from_route(
                client_address(SESSION),
                RouteAddress::new(family(), Route::new(route)),
                cancel_unknown,
            ))
            .expect("queue request");
    }

    /// How many notifications the first session got before that answer.
    fn notifications_before_reply(&self) -> Option<usize> {
        self.receive(BURST + 1)
            .iter()
            .position(|frame| frame.msg_type.as_u16() != NOTIFY)
    }

    /// Hold the family actor until the returned sender is used.
    fn block_actor(&self) -> crossbeam_channel::Sender<()> {
        let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        self.sink.block_actor_for_tests(entered_tx, release_rx);
        entered_rx.recv().expect("actor is blocked");
        release_tx
    }

    fn receive(&self, count: usize) -> Vec<FrameContext> {
        (0..count)
            .map(|index| {
                receive_envelope(&self.clients[0].inbox, &format!("frame {index}"))
                    .into_payload::<FrameContext>()
                    .expect("frame")
            })
            .collect()
    }
}

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

fn client_address(session_id: u64) -> RouteAddress {
    RouteAddress::new(
        family(),
        Route::new(format!("inbox://session/{session_id}")),
    )
}

#[test]
fn should_count_each_occurrence_once_per_stage_in_family_activity() {
    // Arrange
    let harness = Harness::new();

    // Act
    harness.sink.scan_due_schedules();
    harness.receive(BURST);
    let _ = harness.sink.actor_pending_fire_count_for_tests(family());

    // Assert
    assert_eq!(
        fitz_core::testkit::observed_activity(&harness.admin.activity, family()),
        Some([BURST as u64, BURST as u64])
    );
}

#[test]
fn should_mark_activity_incomplete_if_the_store_loses_a_claim_response() {
    // Arrange
    let harness = Harness::new();
    harness
        .store
        .report_unknown_after_next_applied_commit_for_tests();

    // Act
    harness.tick();

    // Assert
    assert_eq!(
        fitz_core::testkit::observed_activity(&harness.admin.activity, family()),
        None
    );
}

#[test]
fn should_fire_a_whole_burst_once_after_one_timer_tick() {
    // Arrange
    let harness = Harness::new();

    // Act
    harness.sink.scan_due_schedules();
    let fired: std::collections::HashSet<Bytes> = harness
        .receive(BURST)
        .into_iter()
        .map(|notify| notify.payload)
        .collect();

    // Assert
    assert_eq!(fired.len(), BURST, "every schedule fired");
    assert_no_envelope(&harness.clients[0].inbox);
}

#[test]
fn should_answer_a_waiting_request_after_one_batch_of_a_burst() {
    // Arrange
    let harness = Harness::new();
    let release = harness.block_actor();
    harness.sink.scan_due_schedules();
    harness.queue_request();

    // Act
    release.send(()).expect("release actor");
    let notifications = harness.notifications_before_reply();

    // Assert
    assert_eq!(notifications, Some(MAX_DUE_CLAIMS_PER_SCAN));
}

#[test]
fn should_admit_control_requests_after_a_blocked_family_missed_many_ticks() {
    // Arrange
    let harness = Harness::new();
    let release = harness.block_actor();

    // Act
    for _ in 0..=fitz_core::runtime::family_actor_pool::FAMILY_ACTOR_CONTROL_LANE_CAPACITY {
        harness.sink.scan_due_schedules();
    }
    let result = harness.sink.run_now(
        family(),
        "schedule://acme/jobs/job-0/run".to_string(),
        Duration::from_millis(10),
    );
    release.send(()).expect("release actor");

    // Assert: the blocked family cannot answer in time, but it took the request.
    assert!(
        matches!(result, Err(ScheduleRunNowError::ReplyTimeout { .. })),
        "{result:?}"
    );
}

#[test]
fn should_keep_firing_after_a_full_control_lane_refused_a_tick() {
    // Arrange
    let harness = Harness::new();
    let release = harness.block_actor();
    let (reply_tx, _reply_rx) = crossbeam_channel::unbounded();
    while harness
        .sink
        .try_send(
            family(),
            fitz_core::runtime::FamilyActorLane::Control,
            ScheduleDomainCommand::ReadLiveCounts(reply_tx.clone()),
        )
        .is_ok()
    {}
    harness.sink.scan_due_schedules();
    release.send(()).expect("release actor");
    harness.sink.settle_for_tests();
    assert_eq!(harness.sink.schedule_count(), BURST);

    // Act
    harness.sink.scan_due_schedules();
    let fired = harness.receive(BURST).len();

    // Assert
    assert_eq!(fired, BURST);
}

#[test]
fn should_skip_a_tick_that_passes_while_a_scan_is_running() {
    // Arrange: stop the first scan while it delivers its first notification.
    let harness = Harness::new();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(1);
    harness.during_next_notify(move || {
        entered_tx.send(()).expect("report running scan");
        release_rx.recv().expect("resume scan");
    });
    harness.sink.scan_due_schedules();
    entered_rx.recv().expect("scan is running");

    // Act
    harness.sink.scan_due_schedules();
    harness.queue_request();
    release_tx.send(()).expect("resume scan");
    let notifications = harness.notifications_before_reply();

    // Assert: a queued second scan would run ahead of the waiting request.
    assert_eq!(notifications, Some(MAX_DUE_CLAIMS_PER_SCAN));
}

#[test]
fn should_leave_a_burst_to_the_timer_after_a_failed_acknowledgement() {
    // Arrange
    let harness = Harness::new();
    let store = harness.store.clone();
    harness.during_next_notify(move || store.fail_next_commit_for_tests());

    // Act
    let after_failure = harness.tick();
    harness.clock.advance(Duration::from_millis(250));
    harness.sink.scan_due_schedules();
    let after_next_tick = harness.receive(BURST - after_failure).len();

    // Assert
    assert_eq!(after_failure, MAX_DUE_CLAIMS_PER_SCAN);
    assert_eq!(after_next_tick, BURST - MAX_DUE_CLAIMS_PER_SCAN);
}

#[test]
fn should_continue_a_burst_on_the_next_tick_after_a_full_lane_refused_its_follow_up() {
    // Arrange: the normal lane is full when the first scan ends.
    let harness = Harness::new();
    let release = harness.block_actor();
    let (reply_tx, _reply_rx) = crossbeam_channel::unbounded();
    while harness
        .sink
        .try_send(
            family(),
            fitz_core::runtime::FamilyActorLane::Normal,
            ScheduleDomainCommand::ReadLiveCounts(reply_tx.clone()),
        )
        .is_ok()
    {}
    harness.sink.scan_due_schedules();
    release.send(()).expect("release actor");
    harness.settle();
    let before = harness.receive(MAX_DUE_CLAIMS_PER_SCAN).len();
    assert_no_envelope(&harness.clients[0].inbox);

    // Act
    harness.clock.advance(Duration::from_millis(250));
    harness.sink.scan_due_schedules();
    let fired = harness.receive(BURST - before).len();

    // Assert: a flag left set would stop this burst after one more batch.
    assert_eq!(before + fired, BURST);
}

#[test]
fn should_leave_a_broadcast_burst_to_the_timer_when_one_of_two_recipients_is_full() {
    // Arrange
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[BURST, 1]);

    // Act
    let per_tick = [harness.tick(), harness.tick()];

    // Assert: one session gets every notification, the other one per tick.
    assert_eq!(per_tick, [MAX_DUE_CLAIMS_PER_SCAN + 1; 2]);
}

#[test]
fn should_leave_a_single_delivery_burst_to_the_timer_when_a_recipient_is_full() {
    // Arrange
    let harness = Harness::with_clients(ScheduleDeliveryMode::Single, &[BURST, 1]);

    // Act
    let per_tick = [harness.tick(), harness.tick()];

    // Assert: the session with room takes what the full one refuses.
    assert_eq!(per_tick, [MAX_DUE_CLAIMS_PER_SCAN; 2]);
}

#[test]
fn should_stay_at_the_timer_pace_after_a_full_recipient_has_drained() {
    // Arrange: the second batch overflows the inbox, one batch alone fits.
    const ROOM: usize = MAX_DUE_CLAIMS_PER_SCAN + 8;
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[ROOM]);
    let overflowed = harness.tick();

    // Act
    let after_drain = harness.tick();

    // Assert
    assert_eq!(overflowed, ROOM);
    assert_eq!(after_drain, MAX_DUE_CLAIMS_PER_SCAN);
}

#[test]
fn should_stay_at_the_timer_pace_after_a_claim_that_could_not_be_stored() {
    // Arrange: the second batch overflows the inbox, one batch alone fits.
    const ROOM: usize = MAX_DUE_CLAIMS_PER_SCAN + 8;
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[ROOM]);
    harness.tick();
    harness.store.fail_next_commit_for_tests();

    // Act
    let per_tick = [harness.tick(), harness.tick()];

    // Assert: the burst has not ended, it only made no progress.
    assert_eq!(per_tick, [0, MAX_DUE_CLAIMS_PER_SCAN]);
}

#[test]
fn should_run_the_next_burst_at_full_speed_after_a_slowed_one() {
    // Arrange: finish a burst that overflowed the inbox.
    const ROOM: usize = MAX_DUE_CLAIMS_PER_SCAN + 8;
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[ROOM]);
    while harness.tick() > 1 {}
    harness.clock.advance(Duration::from_mins(1));

    // Act
    let next_burst = harness.tick();

    // Assert: a follow-up scan filled the room that the first batch left.
    assert_eq!(next_burst, ROOM);
}

#[test]
fn should_not_slow_a_burst_for_a_recipient_that_is_gone() {
    // Arrange
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[BURST, BURST]);
    harness.router.unregister(&client_address(SESSION + 1));

    // Act
    harness.sink.scan_due_schedules();
    let fired = harness.receive(BURST).len();

    // Assert
    assert_eq!(fired, BURST);
}

/// Every schedule is due again at each tick, so the burst never ends.
const CONSTANT_LOAD: Duration = Duration::from_mins(1);

#[test]
fn should_return_to_full_speed_under_constant_load_ten_seconds_after_a_full_recipient() {
    // Arrange: the second batch overflows the inbox, one batch alone fits.
    const ROOM: usize = MAX_DUE_CLAIMS_PER_SCAN + 8;
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[ROOM]);
    let tick = || harness.tick_after(CONSTANT_LOAD, &harness.clients);
    let overflowed = tick();

    // Act
    let slowed: Vec<_> = (0..39).map(|_| tick()).collect();
    let resumed = tick();

    // Assert: a follow-up scan fills the inbox again.
    assert_eq!(overflowed, ROOM);
    assert_eq!(slowed, [MAX_DUE_CLAIMS_PER_SCAN; 39]);
    assert_eq!(resumed, ROOM);
}

#[test]
fn should_keep_a_constant_burst_at_the_timer_pace_while_a_recipient_stays_full() {
    // Arrange: the second session never reads its inbox.
    let harness = Harness::with_clients(ScheduleDeliveryMode::Broadcast, &[BURST, 1]);

    // Act
    let per_tick: Vec<_> = (0..100)
        .map(|_| harness.tick_after(CONSTANT_LOAD, &harness.clients[..1]))
        .collect();

    // Assert
    assert_eq!(per_tick, [MAX_DUE_CLAIMS_PER_SCAN; 100]);
}

#[test]
fn should_pause_pending_handoffs_when_a_claim_and_its_reload_time_out() {
    // Arrange
    let harness = Harness::new();
    let pending = harness.sink.read_family_for_tests(family(), |core| {
        core.actor.as_mut().unwrap().bench_claim_due_fires().len()
    });
    assert_eq!(pending, MAX_DUE_CLAIMS_PER_SCAN);
    harness.store.delay_next_commits_for_tests(2);

    // Act
    let during_outage = harness.tick();
    let pending_during_outage = harness.sink.actor_pending_fire_count_for_tests(family());
    let after_reload = harness.tick();

    // Assert
    assert_eq!(during_outage, 0);
    assert_eq!(pending_during_outage, pending);
    assert!(after_reload >= pending);
}

/// A payload of which four claims fit one transaction when a scan has to split.
const LARGE: usize = 60_000;
const LARGE_CLAIMS_PER_COMMIT: usize = 4;

#[test]
fn should_keep_the_timer_pace_for_large_payloads() {
    // Arrange: the second session never reads its inbox.
    let harness = Harness::with_payloads(ScheduleDeliveryMode::Broadcast, &[BURST, 1], LARGE);
    harness.split_large_scans();

    // Act
    let per_tick =
        [(); 3].map(|()| harness.tick_after(Duration::from_millis(250), &harness.clients[..1]));

    // Assert
    assert_eq!(per_tick, [MAX_DUE_CLAIMS_PER_SCAN; 3]);
}

#[test]
fn should_follow_up_a_split_scan_without_waiting_for_the_timer() {
    // Arrange
    let harness = Harness::with_payloads(ScheduleDeliveryMode::Broadcast, &[BURST], LARGE);
    harness.split_large_scans();

    // Act
    let fired = harness.tick();

    // Assert
    assert_eq!(fired, 2 * MAX_DUE_CLAIMS_PER_SCAN);
}

#[test]
fn should_end_a_paced_tick_when_a_later_claim_cannot_be_stored() {
    // Arrange: the second session never reads its inbox.
    let harness = Harness::with_payloads(ScheduleDeliveryMode::Broadcast, &[BURST, 1], LARGE);
    let tick = || harness.tick_after(Duration::from_millis(250), &harness.clients[..1]);
    tick();
    harness.fail_second_part_of_next_scan();

    // Act
    let per_tick = [tick(), tick()];

    // Assert: what was stored is delivered, and the next tick goes on.
    assert_eq!(per_tick, [LARGE_CLAIMS_PER_COMMIT, MAX_DUE_CLAIMS_PER_SCAN]);
}

#[test]
fn should_leave_a_burst_to_the_timer_when_a_later_claim_cannot_be_stored() {
    // Arrange
    let harness = Harness::with_payloads(ScheduleDeliveryMode::Broadcast, &[BURST], LARGE);
    harness.fail_second_part_of_next_scan();

    // Act
    let fired = harness.tick();

    // Assert
    assert_eq!(fired, LARGE_CLAIMS_PER_COMMIT);
}
