//! Which error code answers a request that Notice cannot accept.

use super::fixture::{error_code, Fixture, ROUTE};
use super::*;
use crate::wire::error_codes::notice::{ERR_BAD_REQUEST, ERR_INVALID_PATTERN, ERR_INVALID_ROUTE};

#[test]
fn should_answer_bad_request_when_a_request_cannot_be_decoded() {
    // Arrange
    let fixture = Fixture::new();
    let mut trailing = encode_notice_subscribe(ROUTE).to_vec();
    trailing.push(0);
    let cases = [
        ("SUBSCRIBE with a trailing byte", 501, trailing),
        ("UNSUBSCRIBE cut short", 502, vec![0, 0, 0]),
        ("UNSUBSCRIBE_ALL with a body", 503, vec![1]),
        ("PUBLISH cut short", 500, vec![0, 0]),
    ];

    // Act
    let answers = cases.map(|(name, message_type, payload)| {
        let answer = fixture.request(7, message_type, Bytes::from(payload));
        let error = crate::wire::error_codes::decode_wire_error(&answer).expect("error");
        (name, error.code)
    });

    // Assert
    assert_eq!(answers, answers.map(|(name, _)| (name, ERR_BAD_REQUEST)));
}

#[test]
fn should_keep_invalid_routes_apart_from_undecodable_requests() {
    // Arrange
    let fixture = Fixture::new();
    let publish = |route| fixture.request(7, 500, encode_notice_publish(route, b"event"));
    let subscribe = |pattern| fixture.request(7, 501, encode_notice_subscribe(pattern));

    // Act
    let codes = [
        publish("notice://acme/app/*"),
        publish("notice://acme//events"),
        subscribe("notice://acme/ord*ers/x"),
    ]
    .map(|answer| error_code(&answer));

    // Assert
    assert_eq!(
        codes,
        [ERR_INVALID_ROUTE, ERR_INVALID_ROUTE, ERR_INVALID_PATTERN]
    );
}
