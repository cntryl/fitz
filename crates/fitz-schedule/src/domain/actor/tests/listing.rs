//! LIST must return every stored definition, in responses of at most 65,535
//! bytes.

use super::*;
use crate::domain::protocol::ScheduleListEntry;

const CRON: &str = "* * * * *";
const MAX_RESPONSE_BYTES: usize = 65_535;

/// The largest payload CREATE accepts for `route`.
fn largest_payload(actor: &mut ScheduleActor, route: &str) -> usize {
    let mut accepted = 0;
    let mut rejected = MAX_RESPONSE_BYTES;
    while rejected - accepted > 1 {
        let payload = accepted.midpoint(rejected);
        if create(actor, route, payload).is_ok() {
            accepted = payload;
        } else {
            rejected = payload;
        }
    }
    accepted
}

fn create(actor: &mut ScheduleActor, route: &str, payload_len: usize) -> Result<bool, String> {
    actor.create_schedule(
        route.to_string(),
        CRON.to_string(),
        Bytes::from(vec![b'p'; payload_len]),
    )
}

/// Page through LIST, and return the listed routes and the largest response.
fn list_all(actor: &mut ScheduleActor, limit: u64) -> Result<(Vec<String>, usize), String> {
    let mut routes = Vec::new();
    let mut largest_response = 0;
    let mut cursor: Option<String> = None;
    loop {
        let (entries, has_more, continuation) = actor.list_entries(cursor.as_deref(), limit)?;
        assert!(
            !has_more || !entries.is_empty(),
            "a page must make progress"
        );
        routes.extend(entries.iter().map(|entry| entry.route.to_string()));
        let response = crate::wire::schedule_codec::encode_response(
            702,
            &crate::domain::ScheduleResponse::ListPage {
                entries,
                has_more,
                continuation: continuation.clone(),
            },
        );
        largest_response = largest_response.max(response.len());
        if !has_more {
            return Ok((routes, largest_response));
        }
        assert_ne!(continuation, cursor, "a page must make progress");
        cursor = continuation;
    }
}

/// Store definitions the way a broker without the CREATE size check did.
fn restart_with_stored(entries: &[(String, usize)]) -> ScheduleActor {
    let clock = Arc::new(MockClock::new(epoch_ms(2026, 6, 1, 8, 59, 30)));
    let store = ScheduleStore::new(create_test_engine_with_cfs(vec![1]));
    for (route, payload_len) in entries {
        let payload = Bytes::from(vec![b'p'; *payload_len]);
        store
            .insert(
                1,
                ScheduleInsert {
                    route,
                    cron: CRON,
                    delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                    payload: &payload,
                    next_fire_ms: epoch_ms(2026, 6, 1, 9, 0, 0),
                    last_fire_ms: None,
                    executions_total: 0,
                },
                fitz_storage::domains::WritePolicy::Buffered,
            )
            .expect("store definition");
    }
    ScheduleActor::new_with_clock(
        RouteFamily::new(1),
        store,
        fitz_storage::domains::WritePolicy::Buffered,
        clock,
    )
}

/// Payload that makes a page of one entry, without a continuation, exactly as
/// large as a response can be.
fn payload_filling_a_response(route: &str) -> usize {
    let page = |payload_len: usize| {
        crate::wire::schedule_codec::encode_response(
            702,
            &crate::domain::ScheduleResponse::ListPage {
                entries: Arc::new(vec![Arc::new(ScheduleListEntry {
                    route: route.into(),
                    cron: CRON.into(),
                    delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                    payload: Bytes::from(vec![b'p'; payload_len]),
                })]),
                has_more: false,
                continuation: None,
            },
        )
        .len()
    };
    MAX_RESPONSE_BYTES - page(0)
}

/// The Schedule specification gives clients this formula.
#[test]
fn should_accept_a_definition_that_fits_a_page_with_its_route_named_twice() {
    // Arrange
    let mut actor = make_actor();
    let route = format!("schedule://acme/jobs/{}/run", "x".repeat(3_000));

    // Act
    let accepted = largest_payload(&mut actor, &route);

    // Assert
    assert_eq!(accepted, 65_535 - 51 - CRON.len() - 2 * route.len());
}

#[test]
fn should_list_every_definition_of_the_largest_accepted_size() {
    // Arrange
    let mut actor = make_actor();
    let long = "x".repeat(3_000);
    let routes = [
        "schedule://acme/jobs/a/run".to_string(),
        format!("schedule://acme/jobs/b-{long}/run"),
        "schedule://acme/jobs/c/run".to_string(),
    ];
    for route in &routes {
        let payload_len = largest_payload(&mut actor, route);
        create(&mut actor, route, payload_len).expect("largest definition");
    }

    // Act
    let (listed, largest_response) = list_all(&mut actor, 1_000).expect("list");

    // Assert
    assert_eq!(listed, routes);
    assert!(largest_response <= MAX_RESPONSE_BYTES);
}

#[test]
fn should_list_definitions_stored_before_create_counted_the_continuation() {
    // Arrange: each fills a response alone, with no room to name the route again.
    let long = "x".repeat(4_000);
    let mut stored: Vec<_> = ["a", "b", "d"]
        .iter()
        .map(|name| format!("schedule://acme/jobs/{name}-{long}/run"))
        .chain(["schedule://acme/jobs/c/run".to_string()])
        .map(|route| {
            let payload_len = payload_filling_a_response(&route) - 40;
            (route, payload_len)
        })
        .collect();
    stored.push(("schedule://acme/jobs/z/run".to_string(), 1));
    let mut actor = restart_with_stored(&stored);
    let mut routes: Vec<_> = stored.into_iter().map(|(route, _)| route).collect();
    routes.sort();

    // Act
    let (listed, largest_response) = list_all(&mut actor, 1_000).expect("list");

    // Assert
    assert_eq!(listed, routes);
    assert!(largest_response <= MAX_RESPONSE_BYTES);
}

#[test]
fn should_name_the_schedule_that_no_response_can_hold() {
    // Arrange
    let route = "schedule://acme/jobs/a/run";
    let payload_len = payload_filling_a_response(route) + 1;
    let mut actor = restart_with_stored(&[(route.to_string(), payload_len)]);

    // Act
    let result = list_all(&mut actor, 1_000);

    // Assert
    assert!(result.is_err_and(|error| error.contains(route)));
}

#[test]
fn should_keep_every_page_within_one_response_given_long_routes() {
    // Arrange: pages fill up at different points, and the continuation repeats
    // a long route.
    for resource_len in [10, 400, 3_900] {
        let mut actor = make_actor();
        let resource = "x".repeat(resource_len);
        let routes: Vec<_> = (0..24)
            .map(|index| format!("schedule://acme/jobs/{resource}-{index:04}/run"))
            .collect();
        for (index, route) in routes.iter().enumerate() {
            create(&mut actor, route, 9_000 + index * 531).expect("create");
        }

        // Act
        let (listed, largest_response) = list_all(&mut actor, 1_000).expect("list");

        // Assert
        assert_eq!(listed, routes);
        assert!(largest_response <= MAX_RESPONSE_BYTES);
    }
}

#[test]
fn should_accept_a_stored_definition_again_although_create_would_refuse_it_now() {
    // Arrange: clients declare their schedules anew at each start.
    let route = format!("schedule://acme/jobs/{}/run", "x".repeat(4_000));
    let payload_len = payload_filling_a_response(&route) - 40;
    let mut actor = restart_with_stored(&[(route.clone(), payload_len)]);

    // Act
    let unchanged = create(&mut actor, &route, payload_len);
    let changed = create(&mut actor, &route, payload_len - 1);

    // Assert
    assert_eq!(unchanged, Ok(false));
    assert!(changed.is_err());
}

/// A continuation that names a route goes on after it even when the schedule is
/// gone. A page with several entries must leave room for that.
#[test]
fn should_continue_after_a_cancelled_schedule_when_its_route_filled_the_page() {
    // Arrange: both fit one response, but not with the second route named again.
    let long = "x".repeat(1_000);
    let routes = ["a", "b", "c"].map(|name| format!("schedule://acme/jobs/{name}-{long}/run"));
    let mut actor = make_actor();
    for (route, payload_len) in routes.iter().zip([31_000, 32_000, 1]) {
        create(&mut actor, route, payload_len).expect("create");
    }

    // Act
    let mut listed = Vec::new();
    let mut cursor = None;
    loop {
        let (entries, _, continuation) =
            actor.list_entries(cursor.as_deref(), 1_000).expect("list");
        listed.extend(entries.iter().map(|entry| entry.route.to_string()));
        let Some(next) = continuation else {
            break;
        };
        let last = entries.last().expect("a page must make progress");
        actor.delete_schedule(&last.route).expect("cancel");
        cursor = Some(next);
    }

    // Assert
    assert_eq!(listed, routes);
}

/// Parsing takes time in proportion to the cron, on the family's thread.
#[test]
fn should_check_the_size_of_a_definition_before_its_cron() {
    // Arrange
    let mut actor = make_actor();
    let cron = format!("{}0 * * * 9", "0-59,".repeat(100_000));

    // Act
    let response = actor.handle(crate::domain::ScheduleMessage::Create {
        route: "schedule://acme/jobs/huge/run".to_string(),
        cron,
        delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
        payload: Bytes::new(),
    });

    // Assert
    let crate::domain::ScheduleResponse::Error(failure) = response else {
        panic!("accepted");
    };
    assert_eq!(failure.category.code(), 7008, "{failure}");
}
