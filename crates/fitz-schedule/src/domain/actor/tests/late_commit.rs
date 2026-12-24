//! A commit whose response timed out stays queued in the engine and can still
//! apply. What the actor reads before then is not the final state.

use super::*;
use crate::domain::protocol::{ScheduleMessage, ScheduleResponse};
use std::cell::RefCell;

const ROUTE: &str = "schedule://acme/jobs/late/run";

fn create(actor: &mut ScheduleActor) -> Result<bool, String> {
    actor.create_schedule(ROUTE.to_string(), "* * * * *".to_string(), Bytes::new())
}

fn schedule_count_after_restart(actor: &ScheduleActor) -> Result<usize, String> {
    ScheduleActor::try_new_with_clock(
        actor.family,
        actor.store.clone(),
        actor.write_policy,
        actor.clock.clone(),
    )
    .map(|restarted| restarted.schedule_count())
}

#[test]
fn should_stop_firing_when_a_timed_out_cancel_applies_late() {
    // Arrange: the cancel times out, and so does the barrier sent after it.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    create(&mut actor).expect("create");
    actor.store.delay_next_commits_for_tests(2);
    actor
        .delete_schedule(ROUTE)
        .expect_err("the cancel outcome is unknown");
    clock.advance(Duration::from_mins(1));

    // Act
    let claimed = actor.claim_due_fires();
    let restarted = schedule_count_after_restart(&actor);

    // Assert
    assert!(claimed.is_empty(), "the cancelled schedule must not fire");
    assert_eq!(restarted, Ok(0));
}

#[test]
fn should_report_a_reload_outage_until_a_scan_can_reload() {
    // Arrange: a due schedule, and storage that answers no commit.
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock.clone());
    create(&mut actor).expect("create");
    clock.advance(Duration::from_mins(1));
    let store = actor.store.clone();
    store.mark_unknown_commit_outcome();
    store.delay_next_commits_for_tests(usize::MAX);
    let mut scan = || {
        let fired = actor.claim_due_fires().len();
        (actor.reload_failing, fired)
    };

    // Act
    let during_outage = [scan(), scan()];
    store.delay_next_commits_for_tests(0);
    let after_outage = scan();

    // Assert
    assert_eq!(during_outage, [(true, 0), (true, 0)]);
    assert_eq!(after_outage, (false, 1));
}

#[test]
fn should_delete_a_timed_out_create_when_cancelled_before_it_applies() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock);
    actor.store.delay_next_commits_for_tests(1);
    create(&mut actor).expect_err("the create outcome is unknown");

    // Act
    let cancelled = actor.handle(ScheduleMessage::Cancel {
        route: ROUTE.to_string(),
    });
    actor.store.apply_delayed_commits_for_tests();
    let restarted = schedule_count_after_restart(&actor);

    // Assert
    assert!(matches!(cancelled, ScheduleResponse::Ok));
    assert_eq!(restarted, Ok(0), "a confirmed cancel must not come back");
}

thread_local! {
    static CAPTURED: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
}

/// Keeps what a thread logs while it captures its log.
struct ThreadLog;

impl std::io::Write for ThreadLog {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        CAPTURED.with_borrow_mut(|captured| {
            if let Some(log) = captured {
                log.extend_from_slice(bytes);
            }
        });
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Run `action` and return the lines it logs on this thread, each starting with
/// its level.
///
/// The subscriber listens to the whole process. With one for this thread only, a
/// test on another thread that logs from the same place first makes `tracing`
/// remember that nobody listens there, and this thread logs nothing either.
pub(super) fn logged(action: impl FnOnce()) -> Vec<String> {
    static LISTEN: std::sync::Once = std::sync::Once::new();
    LISTEN.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(|| ThreadLog)
            .finish();
        tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");
    });
    // A place that another thread reached during the installation can have missed it.
    tracing::callsite::rebuild_interest_cache();
    CAPTURED.set(Some(Vec::new()));
    action();
    let log = CAPTURED.take().unwrap_or_default();
    let text = String::from_utf8(log).expect("log is UTF-8");
    text.lines()
        .map(|line| line.trim_start().to_string())
        .collect()
}

#[test]
fn should_warn_once_when_a_reload_outage_begins_and_once_when_it_ends() {
    // Arrange
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let mut actor = make_actor_with_clock(clock);
    let store = actor.store.clone();
    store.mark_unknown_commit_outcome();
    store.delay_next_commits_for_tests(usize::MAX);
    let mut warnings = |scans| {
        let mut log = logged(|| {
            for _ in 0..scans {
                actor.claim_due_fires();
            }
        });
        log.retain(|line| line.starts_with("WARN"));
        log
    };

    // Act
    let during_outage = warnings(5);
    store.delay_next_commits_for_tests(0);
    let after_outage = warnings(5);

    // Assert
    assert_eq!(during_outage.len(), 1, "{during_outage:?}");
    assert!(during_outage[0].contains("cannot be reloaded"));
    assert_eq!(after_outage.len(), 1, "{after_outage:?}");
    assert!(after_outage[0].contains("fires again"));
}

#[test]
fn should_fire_without_a_log_line_per_schedule_at_the_default_level() {
    // Arrange
    let mut actor = make_actor();
    create(&mut actor).expect("create");
    actor.bench_prepare_scan(1);

    // Act
    let log = logged(|| {
        let claims: Vec<_> = actor
            .claim_due_fires()
            .into_iter()
            .map(|claim| (claim.fire_ms, claim.route))
            .collect();
        let acknowledged = actor.ack_pending_fire_claims(&claims);
        assert_eq!(acknowledged.map(|(count, _)| count), Ok(1));
    });

    // Assert: the debug line shows that the log was captured.
    assert!(
        log.iter()
            .any(|line| line.contains("Schedule occurrence claimed")),
        "{log:?}"
    );
    assert!(log.iter().all(|line| line.starts_with("DEBUG")), "{log:?}");
}

/// The client can act on why its write failed. That the state could not be
/// reloaded afterwards is a separate problem, which the log reports.
#[test]
fn should_return_the_error_of_a_write_when_the_reload_after_it_fails_too() {
    // Arrange
    let mut actor = make_actor();
    create(&mut actor).expect("create");
    actor.bench_prepare_scan(1);
    let claims: Vec<_> = actor
        .claim_due_fires()
        .into_iter()
        .map(|claim| (claim.fire_ms, claim.route))
        .collect();
    let store = actor.store.clone();
    let mut fail = |write: &mut dyn FnMut(&mut ScheduleActor) -> Result<(), String>| {
        actor.reconcile_unknown_commit().expect("reload");
        store.report_unknown_after_next_applied_commit_for_tests();
        store.fail_next_load_for_tests();
        write(&mut actor).expect_err("write outcome is unknown")
    };

    // Act
    let errors = [
        fail(&mut |actor| actor.ack_pending_fire_claims(&claims).map(drop)),
        fail(&mut |actor| {
            actor
                .create_schedule(ROUTE.to_string(), "0 2 * * *".to_string(), Bytes::new())
                .map(drop)
        }),
        fail(&mut |actor| actor.delete_schedule(ROUTE).map(drop)),
    ];

    // Assert
    for error in errors {
        assert!(
            error.contains("commit response lost after apply"),
            "{error}"
        );
    }
}
