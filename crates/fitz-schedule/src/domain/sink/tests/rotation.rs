//! Single-delivery subscribers take turns, whoever else connects and leaves.

use super::*;
use crate::domain::{ScheduleActor, ScheduleDeliveryMode, ScheduleStore};

const ROUTE: &str = "schedule://acme/jobs/rotate/run";
const SUBSCRIBE: u16 = 703;
const NOTIFY: u16 = 705;

/// A family with one every-minute single-delivery schedule. Subscriptions go
/// through production dispatch, so each one gets the next higher ID.
struct Harness {
    sink: ScheduleDomain,
    router: Arc<Router>,
    clock: Arc<MockClock>,
}

struct Client {
    session_id: u64,
    inbox: Arc<Mailbox>,
}

impl Harness {
    fn new() -> Self {
        let store = ScheduleStore::new(crate::testkit::create_in_memory_test_engine_with_cfs(&[1]));
        let router = Arc::new(Router::new());
        let clock = Arc::new(MockClock::new(1_700_000_010_000));
        let mut actor = ScheduleActor::new_with_clock(
            family(),
            store.clone(),
            fitz_storage::domains::WritePolicy::Buffered,
            clock.clone(),
        );
        actor
            .create_schedule_with_mode(
                ROUTE.to_string(),
                "* * * * *".to_string(),
                ScheduleDeliveryMode::Single,
                Bytes::new(),
            )
            .expect("create");
        let sink = ScheduleDomain::new(
            store,
            router.clone(),
            crate::control::admin::AdminReadModel::new(),
        );
        sink.insert_actor_for_tests(family(), actor);
        Self {
            sink,
            router,
            clock,
        }
    }

    fn connect(&self, session_id: u64) -> Client {
        let address = RouteAddress::new(
            family(),
            Route::new(format!("inbox://session/{session_id}")),
        );
        let inbox = Arc::new(Mailbox::new(128));
        self.router.register(address.clone(), inbox.clone());
        self.sink
            .deliver(Envelope::from_route(
                address,
                RouteAddress::new(family(), Route::new(ROUTE)),
                FrameContext::new(
                    session_id,
                    ChannelId::Sub,
                    MessageType::new(SUBSCRIBE),
                    encode_schedule_subscribe(ROUTE),
                    family(),
                ),
            ))
            .expect("subscribe");
        receive_envelope(&inbox, "subscribe reply");
        Client { session_id, inbox }
    }

    fn disconnect(&self, client: &Client) {
        self.sink
            .cleanup_session(family(), client.session_id)
            .expect("disconnect");
    }

    /// Fire the next occurrence, and wait until it has been handed off.
    fn fire(&self) {
        self.clock.advance(Duration::from_mins(1));
        self.sink.scan_due_schedules();
        self.sink.pending_fire_count();
    }
}

impl Client {
    fn notifications(&self) -> usize {
        self.inbox
            .receiver()
            .try_iter()
            .filter_map(Envelope::into_payload::<FrameContext>)
            .filter(|frame| frame.msg_type.as_u16() == NOTIFY)
            .count()
    }
}

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

#[test]
fn should_keep_the_order_of_the_others_when_the_last_recipient_disconnects() {
    // Arrange
    let harness = Harness::new();
    let clients = [11, 12, 13].map(|session_id| harness.connect(session_id));
    harness
        .sink
        .reset_round_robin_cursor_for_tests(family(), ROUTE);
    let mut recipients = Vec::new();

    // Act
    for occurrence in 0..3 {
        harness.fire();
        for client in &clients {
            if client.notifications() > 0 {
                recipients.push(client.session_id);
            }
        }
        if occurrence == 0 {
            harness.disconnect(&clients[0]);
        }
    }

    // Assert
    assert_eq!(recipients, [11, 12, 13]);
}

/// Two clients stay connected while a third connects anew for some of 60
/// occurrences. Returns what the two and the third received.
fn deliveries_beside_a_reconnecting_client(
    is_connected: impl Fn(u64) -> bool,
) -> ([usize; 2], usize) {
    let harness = Harness::new();
    let stable = [11, 12].map(|session_id| harness.connect(session_id));
    let mut reconnecting = 0;
    for occurrence in 0..60 {
        let client = is_connected(occurrence).then(|| harness.connect(100 + occurrence));
        harness.fire();
        if let Some(client) = client {
            reconnecting += client.notifications();
            harness.disconnect(&client);
        }
    }
    (stable.map(|client| client.notifications()), reconnecting)
}

#[test]
fn should_give_a_fair_share_to_a_client_connected_for_every_second_occurrence() {
    // Arrange
    let every_second = |occurrence: u64| occurrence.is_multiple_of(2);

    // Act
    let (stable, reconnecting) = deliveries_beside_a_reconnecting_client(every_second);

    // Assert: a third of the 30 occurrences it was there for is ten.
    assert_eq!(stable.iter().sum::<usize>() + reconnecting, 60);
    assert!((8..=16).contains(&reconnecting), "it got {reconnecting}");
    assert!(stable.iter().all(|count| *count >= 20), "{stable:?}");
}

#[test]
fn should_not_let_a_client_that_reconnects_every_time_take_the_turns_of_others() {
    // Arrange
    let always = |_| true;

    // Act
    let (stable, reconnecting) = deliveries_beside_a_reconnecting_client(always);

    // Assert
    assert_eq!(stable.iter().sum::<usize>() + reconnecting, 60);
    for count in [stable[0], stable[1], reconnecting] {
        assert!((18..=22).contains(&count), "{stable:?} and {reconnecting}");
    }
}

/// Fire 60 occurrences for `staying` clients that stay connected and
/// `restarting` ones that reconnect one after the other, as in a rolling
/// deployment, after every `every` occurrences. Each connects anew before its
/// old connection closes. Returns what each client received.
fn deliveries_during_rolling_restarts(staying: usize, restarting: usize, every: u64) -> Vec<usize> {
    let harness = Harness::new();
    let mut session_ids = 100..;
    let mut connect = || harness.connect(session_ids.next().expect("session ID"));
    let mut clients: Vec<_> = (0..staying + restarting).map(|_| connect()).collect();
    let mut received = vec![0; clients.len()];
    for occurrence in 1..=60 {
        harness.fire();
        for (client, count) in clients.iter().zip(&mut received) {
            *count += client.notifications();
        }
        if occurrence % every == 0 {
            for client in &mut clients[staying..] {
                let old = std::mem::replace(client, connect());
                harness.disconnect(&old);
            }
        }
    }
    received
}

#[test]
fn should_share_turns_equally_during_rolling_restarts() {
    // Arrange
    let mut shares = Vec::new();

    // Act
    for staying in 0..=3 {
        for restarting in 1..=3 {
            for every in 1..=3 {
                let received = deliveries_during_rolling_restarts(staying, restarting, every);
                shares.push((staying, restarting, every, received));
            }
        }
    }

    // Assert
    for (staying, restarting, every, received) in shares {
        let clients = staying + restarting;
        assert_eq!(
            received,
            vec![60 / clients; clients],
            "{staying} stay, {restarting} reconnect after every {every} occurrences"
        );
    }
}

#[test]
fn should_give_every_one_of_many_subscribers_its_turn() {
    // Arrange: more than a schedule keeps places for by itself.
    let harness = Harness::new();
    let clients: Vec<_> = (100..140).map(|id| harness.connect(id)).collect();

    // Act
    for _ in 0..80 {
        harness.fire();
    }
    let received: Vec<_> = clients.iter().map(Client::notifications).collect();

    // Assert
    assert_eq!(received, vec![2; 40]);
}
