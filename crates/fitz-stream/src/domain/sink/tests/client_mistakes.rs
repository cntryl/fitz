//! A client mistake must not look like a storage failure that may have applied.

use super::*;
use fitz_core::protocol::error_codes::{decode_wire_error, stream};
use fitz_core::protocol::wire2::envelope::Effect;

const ROUTE: &str = "stream://acme/events/orders";

fn answer(context: &TestContext, frame: &[u8]) -> (u16, Effect) {
    let (msg_type, payload) = extract_single_tlv_field(frame);
    let response = request(context, ROUTE, msg_type, payload);
    let error = decode_wire_error(&response).expect("an error envelope");
    (error.code, error.effect)
}

#[test]
fn should_report_unusable_commits_as_not_applied() {
    // Arrange
    let context = setup_test_context();
    let empty = begin_stream(&context, ROUTE);

    // Act
    let answers = [
        ("mode 9", answer(&context, &build_stream_commit(empty, 9))),
        (
            "no events",
            answer(&context, &build_stream_commit(empty, 1)),
        ),
    ];

    // Assert
    let expected = (stream::ERR_BAD_REQUEST, Effect::NotApplied);
    assert_eq!(answers, [("mode 9", expected), ("no events", expected)]);
}

#[test]
fn should_report_an_append_over_the_batch_limit_as_not_applied() {
    // Arrange
    let context = setup_test_context();
    let session = begin_stream(&context, ROUTE);
    let body = vec![0; 400 * 1024];
    for offset in 0..25 {
        let (msg_type, payload) =
            extract_single_tlv_field(&build_stream_append(session, offset, &body));
        assert_eq!(request(&context, ROUTE, msg_type, payload)[0], 0);
    }

    // Act
    let answer = answer(&context, &build_stream_append(session, 25, &body));

    // Assert
    assert_eq!(answer, (stream::ERR_BAD_REQUEST, Effect::NotApplied));
}

#[test]
fn should_report_an_unusable_read_continuation_as_not_applied() {
    // Arrange
    let context = setup_test_context();
    seed_committed_stream_route(&context, ROUTE, 2, b"event");
    let read = crate::testkit::build_stream_read_with_snapshot_cursor;
    let global = "stream://**";
    let reads = [
        ("foreign token", read(global, 1, 10, Some(7), Some(2))),
        (
            "token without watermark",
            read(global, 1, 10, Some(7), None),
        ),
        (
            "watermark without token",
            read(global, 1, 10, None, Some(2)),
        ),
        ("future watermark", read(global, 1, 10, Some(7), Some(9))),
        ("token on a resource", read(ROUTE, 1, 10, Some(7), None)),
        ("watermark on a resource", read(ROUTE, 1, 10, None, Some(2))),
    ];

    // Act
    let answers = reads.map(|(name, frame)| (name, answer(&context, &frame)));

    // Assert
    let expected = (stream::ERR_BAD_REQUEST, Effect::NotApplied);
    assert_eq!(answers, answers.map(|(name, _)| (name, expected)));
}

#[test]
fn should_report_undecodable_writes_as_not_applied() {
    // Arrange
    let context = setup_test_context();
    let session = begin_stream(&context, ROUTE);
    let writes = [
        build_stream_append(session, 0, b"event"),
        build_stream_commit(session, 1),
        crate::testkit::build_stream_rollback(session),
    ];

    // Act
    let mut answers = Vec::new();
    for frame in &writes {
        let (msg_type, payload) = extract_single_tlv_field(frame);
        // One extra byte could be the presence byte of a discriminator.
        let trailing = [&payload[..], &[0, 0]].concat();
        let truncated = (0..payload.len()).map(|length| payload.slice(..length));
        for payload in truncated.chain([Bytes::from(trailing)]) {
            let length = payload.len();
            let response = request(&context, ROUTE, msg_type, payload);
            let error = decode_wire_error(&response).expect("an error envelope");
            answers.push((msg_type, length, error.code, error.effect));
        }
    }

    // Assert
    answers.retain(|(.., code, effect)| {
        (*code, *effect) != (stream::ERR_BAD_REQUEST, Effect::NotApplied)
    });
    assert_eq!(answers, []);
}
