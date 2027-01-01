//! A COMMIT that needs a second attempt stores what a direct one stores.

use super::event_totals::{lose_a_commit_answer_after, on_actor};
use super::unknown_commits::{commit, fail_a_commit_after, staged_session, ROUTE};
use super::*;
use crate::domain::store::late_writes;
use cntryl_midge::MidgeError;

const OTHER: &str = "stream://elsewhere/events/audit";

/// The write mode, and how many storage commits of the first attempt succeed.
/// A buffered COMMIT reserves its global offsets in a commit of its own.
const ATTEMPTS: [(u8, usize); 3] = [(0, 0), (0, 1), (1, 0)];

/// What goes wrong with the first attempt after so many storage commits, and
/// what happens before the second attempt.
struct Fault {
    name: &'static str,
    before: fn(&TestContext, usize),
    after: fn(&TestContext),
}

const FAULTS: [Fault; 7] = [
    Fault {
        name: "refused",
        before: |context, commits| {
            fail_a_commit_after(context, commits, MidgeError::NoSpace("full".into()));
        },
        after: |_| {},
    },
    Fault {
        name: "refused, then the family settles another commit",
        before: |context, commits| {
            fail_a_commit_after(context, commits, MidgeError::NoSpace("full".into()));
        },
        after: |context| {
            lose_a_commit_answer_after(context, 0);
            seed_committed_stream_route(context, OTHER, 1, b"other");
        },
    },
    Fault {
        name: "conflict",
        before: |context, commits| {
            fail_a_commit_after(context, commits, MidgeError::WriteConflict("lost".into()));
        },
        after: |_| {},
    },
    Fault {
        name: "no memory",
        before: |context, commits| {
            let error = cntryl_midge::MidgeError::from(
                cntryl_midge::WriteStall::new(
                    cntryl_midge::WriteStallReason::MemtableMemory,
                    "write stalled for CF 1 due to memtable memory pressure".into(),
                )
                .with_family(1),
            );
            fail_a_commit_after(context, commits, error);
        },
        after: |_| {},
    },
    Fault {
        name: "applied, answer lost",
        before: lose_a_commit_answer_after,
        after: |_| {},
    },
    Fault {
        name: "applied late",
        before: |context, commits| {
            on_actor(context, move || late_writes::get_stuck_after(commits));
        },
        after: |context| on_actor(context, late_writes::recover),
    },
    Fault {
        name: "rejected late",
        before: |context, commits| {
            on_actor(context, move || late_writes::get_stuck_after(commits));
        },
        after: |context| {
            on_actor(context, || {
                late_writes::reject_queued();
                late_writes::recover();
            });
        },
    },
];

/// Everything that clients can read. A failed attempt may skip global offsets
/// and changes the time, so those are left out.
fn contents(context: &TestContext) -> Vec<String> {
    let mut rows = Vec::new();
    for selector in [
        ROUTE,
        "stream://acme/events/*",
        "stream://acme/**",
        "stream://**",
    ] {
        let (kind, payload) = extract_single_tlv_field(&build_stream_read(selector, 0));
        let data = decode_stream_success_data(&request(context, selector, kind, payload));
        let page = if selector == "stream://**" {
            decode_global_stream_read_payload(&data)
        } else {
            decode_stream_read_payload(&data)
        };
        for (route, event) in page.routes.iter().zip(&page.records) {
            if route == ROUTE {
                rows.push(format!(
                    "{selector}: {} {:?} {:?} {:?} {:?}",
                    event.resource_offset,
                    event.area_offset,
                    event.realm_offset,
                    event.body,
                    event.metadata
                ));
            }
        }
    }
    rows
}

/// COMMIT three events, with a refused APPEND between them, and COMMIT again if
/// the first attempt failed.
fn store_events((mode, commits): (u8, usize), fault: Option<&Fault>) -> Vec<String> {
    let context = setup_test_context();
    let session = staged_session(&context, 0, 3);
    let refused = extract_single_tlv_field(&build_stream_append(session, 9, b"refused"));
    assert_ne!(request(&context, ROUTE, refused.0, refused.1)[0], 0);
    if let Some(fault) = fault {
        (fault.before)(&context, commits);
        let first = commit(&context, session, mode);
        (fault.after)(&context);
        if first.is_ok() {
            return contents(&context);
        }
    }
    // Refused when the first attempt was applied after all.
    let _ = commit(&context, session, mode);
    contents(&context)
}

#[test]
fn should_store_the_same_events_with_a_retried_commit_as_with_a_direct_one() {
    // Arrange
    let direct = ATTEMPTS.map(|attempt| store_events(attempt, None));

    // Act
    let retried = FAULTS.map(|fault| {
        let contents = ATTEMPTS.map(|attempt| store_events(attempt, Some(&fault)));
        (fault.name, contents)
    });

    // Assert
    assert_eq!(direct.each_ref().map(Vec::len), [3 * 4; 3]);
    assert_eq!(retried, FAULTS.map(|fault| (fault.name, direct.clone())));
}
