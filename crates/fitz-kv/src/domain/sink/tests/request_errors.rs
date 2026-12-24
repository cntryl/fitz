//! Error codes and counters for requests that KV refuses.
//!
//! These requests go straight to the KV domain. In the broker, ingress reads the
//! route of a BEGIN or DROP first. It closes the connection of a client that sent
//! a malformed BEGIN, so for BEGIN these tests show what the domain answers, not
//! what a client sees.

use super::broker::{encode_kv_fields, Broker};
use super::*;

const ROUTE: &str = "kv://acme/app/users";

#[test]
fn should_answer_bad_request_when_a_scan_sets_a_reserved_option_bit() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    let tx = broker.begin(1, 7, ROUTE, 0);
    let mut scan = encode_kv_fields(tx, &[ROUTE.as_bytes()]).to_vec();
    scan.put_slice(&[0, 0, 0, 0b100]);

    // Act
    let answer = broker.call(1, 7, 108, Bytes::from(scan));

    // Assert
    assert_eq!(answer.map_err(|(code, _)| code), Err(1008));
}

#[test]
fn should_answer_bad_request_when_a_body_is_malformed() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    let tx = broker.begin(1, 7, ROUTE, 1);
    let with_byte = |body: Bytes, byte: u8| Bytes::from([&body[..], &[byte]].concat());
    let get = encode_kv_fields(tx, &[ROUTE.as_bytes(), b"key"]);
    let mut wildcard_batch = bytes::BytesMut::new();
    wildcard_batch.put_u32(1);
    for field in [&b"kv://acme/app/*"[..], b"key"] {
        wildcard_batch.put_u32(usize_to_u32_saturating(field.len()));
        wildcard_batch.put_slice(field);
    }
    let malformed = [
        ("BEGIN mode, domain only", 100, encode_kv_begin(ROUTE, 9)),
        ("COMMIT persistence", 101, encode_kv_commit(tx, ROUTE, 9)),
        ("GET trailing byte", 103, with_byte(get.clone(), 0)),
        (
            "GET without key",
            103,
            encode_kv_fields(tx, &[ROUTE.as_bytes()]),
        ),
        (
            "DROP persistence, domain only",
            112,
            encode_kv_begin(ROUTE, 9),
        ),
        (
            "DELETE_RANGE order",
            107,
            encode_kv_fields(tx, &[ROUTE.as_bytes(), b"b", b"a"]),
        ),
        ("GET_BATCH wildcard", 113, wildcard_batch.freeze()),
    ];

    // Act
    let answers = malformed.map(|(name, message_type, body)| {
        let answer = broker.call(1, 7, message_type, body);
        (name, answer.map_err(|(code, _)| code))
    });

    // Assert
    for (name, answer) in answers {
        assert_eq!(answer, Err(1008), "{name}");
    }
}

#[test]
fn should_answer_invalid_route_when_the_route_is_wrong() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink);
    let tx = broker.begin(1, 7, ROUTE, 1);
    let bad_routes = [
        (
            "BEGIN, domain only",
            100,
            encode_kv_begin("kv://acme/app", 1),
        ),
        (
            "GET",
            103,
            encode_kv_fields(tx, &[b"kv://acme/*/users", b"key"]),
        ),
        (
            "GET elsewhere",
            103,
            encode_kv_fields(tx, &[b"kv://acme/app/x", b"key"]),
        ),
        (
            "DROP, domain only",
            112,
            encode_kv_begin("kv://acme/*/users", 1),
        ),
    ];

    // Act
    let answers = bad_routes.map(|(name, message_type, body)| {
        let answer = broker.call(1, 7, message_type, body);
        (name, answer.map_err(|(code, _)| code))
    });

    // Assert
    for (name, answer) in answers {
        assert_eq!(answer, Err(1002), "{name}");
    }
}

#[test]
fn should_answer_1058_when_one_row_cannot_fit_the_negotiated_message_size() {
    // Arrange
    let mut broker = Broker::new(&[1], |sink| sink.with_max_message_bytes(1024));
    let tx = broker.begin(1, 7, ROUTE, 1);
    broker
        .put(1, 7, tx, ROUTE, (b"key", &[7; 1024]))
        .expect("PUT");
    let mut scan = encode_kv_fields(tx, &[ROUTE.as_bytes()]).to_vec();
    scan.put_slice(&[0, 0, 0, 0]);

    // Act
    let answer = broker.call(1, 7, 108, Bytes::from(scan));

    // Assert
    assert_eq!(answer.map_err(|(code, _)| code), Err(1058));
}

#[test]
fn should_not_count_a_commit_for_an_unknown_transaction_as_a_failure_to_persist() {
    // Arrange
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let mut broker = Broker::new(&[1], |sink| sink.with_metrics(collector.clone()));

    // Act
    let answer = broker.commit(1, 7, 99, ROUTE);

    // Assert
    assert_eq!(answer.map_err(|(code, _)| code), Err(1050));
    assert_eq!(collector.counter_get("fitz_kv_commits_failed_total"), 0);
    assert_eq!(
        collector.counter_get("fitz_kv_invalid_transaction_rejects_total"),
        1
    );
}
