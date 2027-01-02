//! A round-robin cursor lives as long as its schedule exists and at least one
//! live registration matches it, and it costs unrelated disconnects nothing.

use super::super::delivery_strategy::RoundRobinCursor;
use super::super::model::{ScheduleSubscription, ScheduleSubscriptionSet};
use super::*;
use fitz_core::runtime::matcher::Pattern;
use proptest::prelude::*;
use std::collections::BTreeSet;

const ROUTES: [&str; 3] = [
    "schedule://acme/jobs/nightly/run",
    "schedule://acme/jobs/weekly/run",
    "schedule://globex/jobs/nightly/run",
];
const PATTERNS: [&str; 5] = [
    ROUTES[0],
    ROUTES[2],
    "schedule://acme/**",
    "schedule://*/jobs/nightly/run",
    "schedule://**",
];

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

/// Register `pattern` the way SUBSCRIBE does: a repeat is a no-op.
fn subscribe(set: &mut ScheduleSubscriptionSet, session_id: u64, pattern: &str, id: u64) {
    if set.find_existing_id(session_id, pattern).is_none() {
        set.insert(
            family(),
            ScheduleSubscription {
                pattern: Pattern::new(pattern),
                session_id,
                subscription_id: id,
                subscriber: RouteAddress::new(family(), Route::new("inbox://session/1")),
            },
        );
    }
}

#[derive(Clone, Debug)]
enum Step {
    Subscribe(u64, usize),
    Unsubscribe(u64, usize),
    Disconnect(u64),
}

fn step() -> impl Strategy<Value = Step> {
    let session = 1_u64..4;
    prop_oneof![
        3 => (session.clone(), 0..PATTERNS.len()).prop_map(|(s, p)| Step::Subscribe(s, p)),
        2 => (session.clone(), 0..PATTERNS.len()).prop_map(|(s, p)| Step::Unsubscribe(s, p)),
        1 => session.prop_map(Step::Disconnect),
    ]
}

fn is_matched(live: &BTreeSet<(u64, &str)>, route: &str) -> bool {
    live.iter()
        .any(|(_, pattern)| Pattern::new(pattern).matches_str(route))
}

proptest! {
    #[test]
    fn should_keep_exactly_the_cursors_that_a_live_registration_matches(
        steps in prop::collection::vec(step(), 1..40),
    ) {
        // Arrange
        let mut set = ScheduleSubscriptionSet::new();
        let mut live = BTreeSet::new();

        for (id, step) in steps.into_iter().enumerate() {
            let fired: Vec<_> = ROUTES.into_iter().filter(|route| is_matched(&live, route)).collect();
            for route in &fired {
                set.round_robin_cursors.insert((*route).to_string(), RoundRobinCursor::default());
            }

            // Act
            match step {
                Step::Subscribe(session, pattern) => {
                    subscribe(&mut set, session, PATTERNS[pattern], id as u64);
                    live.insert((session, PATTERNS[pattern]));
                }
                Step::Unsubscribe(session, pattern) => {
                    set.remove_session_route(family(), session, PATTERNS[pattern]);
                    live.remove(&(session, PATTERNS[pattern]));
                }
                Step::Disconnect(session) => {
                    set.remove_session(family(), session);
                    live.retain(|(owner, _)| *owner != session);
                }
            }

            // Assert
            let kept: BTreeSet<_> = set.round_robin_cursors.keys().map(String::as_str).collect();
            let expected = fired.into_iter().filter(|route| is_matched(&live, route)).collect();
            prop_assert_eq!(kept, expected);
        }
    }
}

#[test]
fn should_disconnect_quickly_while_another_session_shares_the_pattern() {
    // Arrange
    const SESSIONS: u64 = 300;
    let mut set = ScheduleSubscriptionSet::new();
    for session_id in 0..SESSIONS {
        subscribe(&mut set, session_id, "schedule://**", session_id);
    }
    for index in 0..2_000 {
        set.round_robin_cursors.insert(
            format!("schedule://acme/jobs/job-{index}/run"),
            RoundRobinCursor::default(),
        );
    }

    // Act
    let started = Instant::now();
    for session_id in 1..SESSIONS {
        set.remove_session(family(), session_id);
    }
    let elapsed = started.elapsed();

    // Assert: matching every cursor on every disconnect takes many seconds.
    assert!(elapsed < Duration::from_secs(1), "took {elapsed:?}");
}

/// Whether the route has a cursor before and after a client cancels it.
fn cursor_around_cancel(cancel_is_stored: bool) -> (bool, bool) {
    let client = RouteAddress::new(family(), Route::new("inbox://session/1"));
    let mailbox = Arc::new(Mailbox::new(4));
    let router = Arc::new(Router::new());
    router.register(client.clone(), mailbox.clone());
    let store = crate::domain::ScheduleStore::new(
        crate::testkit::create_in_memory_test_engine_with_cfs(&[1]),
    );
    let mut actor = crate::domain::ScheduleActor::new(
        family(),
        store.clone(),
        fitz_storage::domains::WritePolicy::Buffered,
    );
    actor
        .create_schedule_with_mode(
            ROUTES[0].to_string(),
            "* * * * *".to_string(),
            crate::domain::ScheduleDeliveryMode::Single,
            Bytes::new(),
        )
        .expect("create schedule");
    let mut subscriptions = ScheduleSubscriptionSet::new();
    subscribe(&mut subscriptions, 1, "schedule://**", 1);
    let sink = ScheduleDomain::new(
        store.clone(),
        router,
        crate::control::admin::AdminReadModel::new(),
    );
    sink.insert_actor_for_tests(family(), actor);
    sink.insert_subscriptions_for_tests(family(), subscriptions);
    sink.run_now(family(), ROUTES[0].to_string(), Duration::from_secs(1))
        .expect("hand off once");
    receive_envelope(&mailbox, "notification");
    let has_cursor = || {
        sink.round_robin_cursor_for_tests(family(), ROUTES[0])
            .is_some()
    };
    let before = has_cursor();
    if !cancel_is_stored {
        store.fail_next_commit_for_tests();
    }
    sink.deliver(Envelope::from_route(
        client,
        RouteAddress::new(family(), Route::new(ROUTES[0])),
        FrameContext::new(
            1,
            ChannelId::Sub,
            MessageType::new(701),
            encode_schedule_subscribe(ROUTES[0]),
            family(),
        ),
    ))
    .expect("deliver cancel");
    receive_envelope(&mailbox, "cancel reply");
    (before, has_cursor())
}

#[test]
fn should_drop_the_cursor_of_a_cancelled_schedule() {
    // Arrange
    let cancel_is_stored = true;

    // Act
    let cursors = cursor_around_cancel(cancel_is_stored);

    // Assert
    assert_eq!(cursors, (true, false));
}

#[test]
fn should_keep_the_cursor_of_a_schedule_whose_cancel_failed() {
    // Arrange
    let cancel_is_stored = false;

    // Act
    let cursors = cursor_around_cancel(cancel_is_stored);

    // Assert
    assert_eq!(cursors, (true, true));
}

#[test]
fn should_visit_the_cursors_once_when_a_session_with_many_wildcards_disconnects() {
    // Arrange
    const SESSION: u64 = 7;
    let mut set = ScheduleSubscriptionSet::new();
    for id in 0..128 {
        subscribe(&mut set, SESSION, &format!("schedule://realm-{id}/**"), id);
        set.round_robin_cursors.insert(
            format!("schedule://realm-{id}/jobs/report/run"),
            RoundRobinCursor::default(),
        );
    }

    // Act
    set.remove_session(family(), SESSION);

    // Assert
    assert!(set.round_robin_cursors.is_empty());
    assert_eq!(set.cursor_passes, 1);
}
