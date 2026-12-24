//! A client that reads to the tail and follows the returned cursor must see
//! the next committed event.

use super::*;

const ROUTE: &str = "stream://acme/events/orders";

/// One selector per shape of the finite READ matrix.
const SELECTORS: [&str; 8] = [
    ROUTE,
    "stream://acme/events/*",
    "stream://acme/*/orders",
    "stream://acme/*/*",
    "stream://*/events/orders",
    "stream://*/events/*",
    "stream://*/*/orders",
    "stream://**",
];

const FIXTURE: &str =
    include_str!("../../../../../../docs/clients/spec/stream-read-conformance.json");

/// The offset that a selector reads by, named as in the fixture.
fn axis(selector: &str) -> &'static str {
    let mut segments = selector.split('/').skip(2);
    match segments.position(|segment| segment.starts_with('*')) {
        Some(0) => "global",
        Some(1) => "realm",
        Some(2) => "area",
        _ => "resource",
    }
}

fn commit_event(context: &TestContext, expected_offset: u64, body: &[u8]) {
    commit_event_to(context, ROUTE, expected_offset, body);
}

fn commit_event_to(context: &TestContext, route: &str, expected_offset: u64, body: &[u8]) {
    let session = begin_stream(context, route);
    let (append_type, append) =
        extract_single_tlv_field(&build_stream_append(session, expected_offset, body));
    request(context, route, append_type, append);
    let (commit_type, commit) = extract_single_tlv_field(&build_stream_commit(session, 1));
    assert_eq!(request(context, route, commit_type, commit)[0], 0);
}

fn read(
    context: &TestContext,
    selector: &str,
    from_offset: u64,
    limit: u64,
) -> DecodedStreamReadPayload {
    let (msg_type, payload) =
        extract_single_tlv_field(&build_stream_read_with_limit(selector, from_offset, limit));
    let response = request(context, selector, msg_type, payload);
    let data = decode_stream_success_data(&response);
    decode_stream_read_payload_with_format(&data, axis(selector) == "global")
}

/// The rule in the conformance fixture: last offset plus one on the selector's
/// axis, or the requested offset without that axis.
/// An exact resource page without an area offset examined nothing.
fn next_offset(selector: &str, page: &DecodedStreamReadPayload, from_offset: u64) -> u64 {
    let last = match axis(selector) {
        "resource" => page.last_area_offset.and(Some(page.last_resource_offset)),
        "area" => page.last_area_offset,
        "realm" => page.last_realm_offset,
        _ => page.last_global_offset,
    };
    last.map_or(from_offset, |last| last + 1)
}

/// Follow `selector` from the tail, then commit one event and read on. Returns
/// the offsets the client sees from its resumed position.
fn events_seen_after_an_empty_read(selector: &str, committed_before: u64) -> Vec<u64> {
    let context = setup_test_context();
    for offset in 0..committed_before {
        commit_event(&context, offset, b"earlier");
    }
    let tail = read(&context, selector, committed_before, 10);
    assert!(tail.records.is_empty() && !tail.has_more);
    let resume = next_offset(selector, &tail, committed_before);
    commit_event(&context, committed_before, b"next");
    read(&context, selector, resume, 10)
        .records
        .iter()
        .map(|record| record.resource_offset)
        .collect()
}

#[test]
fn should_see_the_next_event_after_reading_an_empty_stream() {
    // Arrange
    let expected = SELECTORS.map(|_| vec![0]);

    // Act
    let seen = SELECTORS.map(|selector| events_seen_after_an_empty_read(selector, 0));

    // Assert
    assert_eq!(seen, expected, "events seen for {SELECTORS:?}");
}

#[test]
fn should_see_the_next_event_once_after_reading_at_the_tail() {
    // Arrange
    let expected = SELECTORS.map(|_| vec![2]);

    // Act
    let seen = SELECTORS.map(|selector| events_seen_after_an_empty_read(selector, 2));

    // Assert
    assert_eq!(seen, expected, "events seen for {SELECTORS:?}");
}

#[test]
fn should_not_move_the_cursor_when_a_zero_limit_read_examines_nothing() {
    // Arrange
    let context = setup_test_context();
    for offset in 0..3 {
        commit_event(&context, offset, b"event");
    }
    // The realm frontier moves past the last event for this resource.
    seed_committed_stream_route(&context, "stream://acme/events/other", 2, b"other");
    let positions = [0, 1, 4];

    // Act
    let resumed = SELECTORS.map(|selector| {
        positions.map(|from| next_offset(selector, &read(&context, selector, from, 0), from))
    });

    // Assert
    assert_eq!(resumed, [positions; 8], "resume offsets for {SELECTORS:?}");
}

/// Clients released before the empty-page rule add one to
/// `last_resource_offset` without looking at the page.
#[test]
fn should_keep_old_clients_on_an_exact_resource_at_the_tail() {
    // Arrange
    let context = setup_test_context();
    commit_event(&context, 0, b"earlier");
    let tail = read(&context, ROUTE, 1, 10);

    // Act
    let resume = tail.last_resource_offset + 1;

    // Assert
    assert_eq!(resume, 1);
}

/// `case` of the fixture with the values that the broker answered.
fn answered(
    case: &serde_json::Value,
    selector: &str,
    page: &DecodedStreamReadPayload,
) -> serde_json::Value {
    let mut answer = case.clone();
    for (field, value) in answer.as_object_mut().expect("a case is an object") {
        *value = match field.as_str() {
            "lastResourceOffset" => page.last_resource_offset.into(),
            "lastAreaOffset" => page.last_area_offset.into(),
            "lastRealmOffset" => page.last_realm_offset.into(),
            "lastGlobalOffset" => page.last_global_offset.into(),
            "nextOffset" => next_offset(selector, page, from_offset(case)).into(),
            "axis" | "fromOffset" => continue,
            unknown => panic!("the broker has no value for {unknown}"),
        };
    }
    answer
}

fn from_offset(case: &serde_json::Value) -> u64 {
    case["fromOffset"].as_u64().expect("fromOffset")
}

#[test]
fn should_answer_empty_pages_as_the_conformance_fixture_says() {
    // Arrange
    let fixture: serde_json::Value = serde_json::from_str(FIXTURE).expect("a JSON fixture");
    let cases = fixture["emptyPages"]["cases"].as_array().expect("cases");
    let selectors = fixture["selectors"].as_array().expect("selectors");
    let selectors = selectors.iter().map(|entry| {
        let selector = entry["selector"].as_str().expect("selector");
        assert_eq!(entry["axis"], axis(selector), "{selector}");
        selector
    });
    let selectors = selectors.collect::<Vec<_>>();

    // Act
    let (mut answers, mut expected) = (Vec::new(), Vec::new());
    for case in cases {
        let from = from_offset(case);
        let pages = [
            ("past the tail", 0, 10),
            ("at the tail", from, 10),
            ("zero limit at the tail", from, 0),
            ("zero limit before more events", from + 3, 0),
        ];
        for (page, events, limit) in pages {
            let context = setup_test_context();
            for offset in 0..events {
                commit_event_to(&context, "stream://realm/area/resource", offset, b"event");
            }
            for selector in selectors.iter().filter(|name| case["axis"] == axis(name)) {
                let read = read(&context, selector, from, limit);
                answers.push((page, *selector, answered(case, selector, &read)));
                expected.push((page, *selector, case.clone()));
            }
        }
    }

    // Assert
    assert_eq!(answers.len(), selectors.len() * 2 * 4, "pages per selector");
    assert_eq!(answers, expected);
}
