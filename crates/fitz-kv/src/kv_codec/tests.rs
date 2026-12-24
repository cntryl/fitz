use super::*;
use crate::domain::protocol::{KvError, KvMessage, KvResponse};
use bytes::{BufMut, Bytes};
use fitz_core::runtime::routing::RouteFamily;

#[test]
fn should_require_commit_persistence_by_rejecting_legacy_begin_bytes() {
    // Arrange
    let mut begin = Vec::new();
    put_route(&mut begin, "kv://acme/kv/users");
    begin.extend_from_slice(&[1, 0]);

    // Act
    let result = parse_request(msg_type::BEGIN, RouteFamily::new(1), &begin);

    // Assert
    assert!(result.is_err(), "legacy persistence field was accepted");
}

#[test]
fn should_require_commit_persistence_with_both_explicit_choices() {
    // Arrange
    let mut commit = 1_u64.to_be_bytes().to_vec();
    put_route(&mut commit, "kv://acme/kv/users");

    // Act
    let results = [0, 1].map(|choice| {
        let mut payload = commit.clone();
        payload.push(choice);
        parse_request(msg_type::COMMIT, RouteFamily::new(1), &payload)
    });

    // Assert
    assert!(results.iter().all(Result::is_ok), "{results:?}");
}

#[test]
fn should_parse_batch_requests_with_ordered_resource_scopes() {
    // Arrange
    let mut payload = Vec::new();
    payload.extend_from_slice(&2_u32.to_be_bytes());
    put_route(&mut payload, "kv://acme/app/one");
    payload.extend_from_slice(&1_u32.to_be_bytes());
    payload.push(b'a');
    put_route(&mut payload, "kv://acme/app/two");
    payload.extend_from_slice(&1_u32.to_be_bytes());
    payload.push(b'b');

    // Act
    let result = parse_request(msg_type::GET_BATCH, RouteFamily::new(4), &payload);

    // Assert
    let crate::domain::KvMessage::GetBatch {
        route_family,
        items,
    } = result.unwrap()
    else {
        panic!("expected GET_BATCH");
    };
    assert_eq!(route_family, RouteFamily::new(4));
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].scope.resource, "one");
    assert_eq!(items[1].key, Bytes::from_static(b"b"));
}

#[test]
fn should_encode_batch_entries_in_request_order() {
    // Arrange
    let response = KvResponse::GetBatchResult {
        items: vec![
            crate::domain::KvGetBatchResultItem {
                found: true,
                value: Some(Bytes::from_static(b"abc")),
            },
            crate::domain::KvGetBatchResultItem {
                found: false,
                value: None,
            },
        ],
    };

    // Act
    let encoded = encode_response(&response);

    // Assert
    assert_eq!(
        encoded,
        [0, 0, 0, 0, 2, 1, 0, 0, 0, 3, b'a', b'b', b'c', 0, 0, 0, 0, 0]
    );
}

#[test]
fn should_reject_batch_counts_outside_one_through_1024() {
    // Arrange
    let payloads = [0_u32, 1_025].map(u32::to_be_bytes);

    // Act
    let results =
        payloads.map(|payload| parse_request(msg_type::GET_BATCH, RouteFamily::new(1), &payload));

    // Assert
    assert!(results.iter().all(Result::is_err));
}

#[test]
fn should_accept_maximum_get_batch_count() {
    // Arrange
    let mut payload = Vec::new();
    payload.extend_from_slice(&1_024_u32.to_be_bytes());
    for _ in 0..1_024 {
        put_route(&mut payload, "kv://acme/app/one");
        payload.extend_from_slice(&0_u32.to_be_bytes());
    }

    // Act
    let result = parse_request(msg_type::GET_BATCH, RouteFamily::new(1), &payload);

    // Assert
    let KvMessage::GetBatch { items, .. } = result.unwrap() else {
        panic!("expected GET_BATCH");
    };
    assert_eq!(items.len(), 1_024);
}

#[test]
fn should_extract_every_batch_route_in_request_order() {
    // Arrange
    let mut payload = Vec::new();
    payload.extend_from_slice(&2_u32.to_be_bytes());
    put_route(&mut payload, "kv://acme/app/one");
    payload.extend_from_slice(&0_u32.to_be_bytes());
    put_route(&mut payload, "kv://acme/app/two");
    payload.extend_from_slice(&1_u32.to_be_bytes());
    payload.push(b'k');

    // Act
    let routes = extract_batch_auth_routes(&payload)
        .unwrap()
        .into_iter()
        .map(std::borrow::Cow::into_owned)
        .collect::<Vec<_>>();
    // Assert
    assert_eq!(routes, ["kv://acme/app/one", "kv://acme/app/two"]);
}

#[test]
fn should_reject_trailing_batch_authorization_bytes() {
    // Arrange
    let mut payload = Vec::new();
    payload.extend_from_slice(&1_u32.to_be_bytes());
    put_route(&mut payload, "kv://acme/app/one");
    payload.extend_from_slice(&0_u32.to_be_bytes());
    payload.push(0);

    // Act
    let result = extract_batch_auth_routes(&payload);

    // Assert
    assert!(result.is_err());
}

#[test]
fn should_reject_invalid_batch_routes_consistently_before_auth_or_dispatch() {
    // Arrange
    let invalid_routes = [
        "stream://acme/app/one",
        "acme/app/one",
        "kv://acme/app/one/deep",
        "kv://acme/app/*",
        "kv://acme/\napp/one",
    ];

    // Act
    let results = invalid_routes.map(|route| {
        let mut payload = Vec::new();
        payload.extend_from_slice(&1_u32.to_be_bytes());
        put_route(&mut payload, route);
        payload.extend_from_slice(&0_u32.to_be_bytes());
        (
            parse_request(msg_type::GET_BATCH, RouteFamily::new(1), &payload).is_ok(),
            extract_batch_auth_routes(&payload).is_ok(),
        )
    });

    // Assert
    assert!(results.iter().all(|(request, auth)| !request && !auth));
}

#[test]
fn should_require_commit_persistence_when_the_choice_is_missing() {
    // Arrange
    let mut commit = 1_u64.to_be_bytes().to_vec();
    put_route(&mut commit, "kv://acme/kv/users");

    // Act
    let result = parse_request(msg_type::COMMIT, RouteFamily::new(1), &commit);

    // Assert
    assert!(result.is_err(), "implicit commit persistence was accepted");
}

fn len_to_u32(len: usize) -> u32 {
    u32::try_from(len).expect("test payload length should fit in u32")
}

fn put_route(payload: &mut Vec<u8>, route: &str) {
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
}

fn canonical_operation_payloads() -> Vec<(u16, Vec<u8>)> {
    let route = "kv://acme/kv/users";
    let mut begin = Vec::new();
    put_route(&mut begin, route);
    begin.push(1);

    let mut transaction_only = Vec::new();
    transaction_only.put_u64(1);
    put_route(&mut transaction_only, route);

    let mut keyed = transaction_only.clone();
    keyed.put_u32(1);
    keyed.put_u8(b'k');

    let mut key_value = keyed.clone();
    key_value.put_u32(1);
    key_value.put_u8(b'v');

    let mut range = keyed.clone();
    range.put_u32(1);
    range.put_u8(b'z');

    let mut scan = transaction_only.clone();
    scan.extend_from_slice(&[0, 0, 0, 0]);

    vec![
        (msg_type::BEGIN, begin),
        (msg_type::COMMIT, {
            let mut commit = transaction_only.clone();
            commit.push(0);
            commit
        }),
        (msg_type::ROLLBACK, transaction_only),
        (msg_type::GET, keyed.clone()),
        (msg_type::PUT, key_value.clone()),
        (msg_type::INSERT, key_value),
        (msg_type::DELETE, keyed),
        (msg_type::DELETE_RANGE, range),
        (msg_type::SCAN, scan),
    ]
}

#[test]
fn should_parse_begin_read_write() {
    // Arrange
    let route = "kv://acme/kv/users";
    let mut payload = Vec::new();
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(1); // ReadWrite

    // Act
    let result = parse_request(msg_type::BEGIN, RouteFamily::new(1), &payload);

    // Assert
    assert!(matches!(result, Ok(KvMessage::Begin { .. })));
}

#[test]
fn should_parse_get_with_key() {
    // Arrange
    let route = "kv://acme/kv/users";
    let key = b"user:1001";
    let mut payload = Vec::new();
    payload.put_u64(1); // tx_id
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u32(len_to_u32(key.len()));
    payload.put_slice(key);

    // Act
    let result = parse_request(msg_type::GET, RouteFamily::new(1), &payload);

    // Assert
    let Ok(KvMessage::Get { tx_id, scope, .. }) = result else {
        panic!("expected parsed GET");
    };
    assert_eq!(tx_id, 1);
    assert_eq!(scope.route_family, RouteFamily::new(1));
    assert_eq!(scope.realm, "acme");
    assert_eq!(scope.area, "kv");
    assert_eq!(scope.resource, "users");
}

#[test]
fn should_reject_trailing_bytes_for_every_kv_operation() {
    // Arrange
    let payloads = canonical_operation_payloads();

    // Act
    let results = payloads
        .into_iter()
        .map(|(message_type, mut payload)| {
            payload.push(0xff);
            parse_request(message_type, RouteFamily::new(1), &payload)
        })
        .collect::<Vec<_>>();

    // Assert
    assert!(results.iter().enumerate().all(|(index, result)| {
        if result.is_err() {
            true
        } else {
            panic!("noncanonical scan flag set {index} was accepted: {result:?}");
        }
    }));
}

#[test]
fn should_reject_noncanonical_scan_flags() {
    // Arrange
    let mut prefix = Vec::new();
    prefix.put_u64(1);
    put_route(&mut prefix, "kv://acme/kv/users");
    let flag_sets = [[2, 0, 0, 0], [0, 2, 0, 0], [0, 0, 2, 0], [0, 0, 0, 4]];

    // Act
    let results = flag_sets.map(|flags| {
        let mut payload = prefix.clone();
        payload.extend_from_slice(&flags);
        parse_request(msg_type::SCAN, RouteFamily::new(1), &payload)
    });

    // Assert
    for (index, result) in results.iter().enumerate() {
        assert!(
            result.is_err(),
            "noncanonical scan flag set {index} was accepted: {result:?}"
        );
    }
}

#[test]
fn should_decode_scan_options_zero_as_forward_inclusive() {
    // Arrange
    let mut payload = Vec::new();
    payload.put_u64(1);
    put_route(&mut payload, "kv://acme/kv/users");
    payload.extend_from_slice(&[0, 0, 0, 0]);

    // Act
    let message = parse_request(msg_type::SCAN, RouteFamily::new(1), &payload).unwrap();

    // Assert
    assert!(matches!(
        message,
        KvMessage::Scan { query, .. } if !query.reverse && !query.start_exclusive
    ));
}

#[test]
fn should_decode_scan_option_bits_for_reverse_exclusive_resume() {
    // Arrange
    let mut payload = Vec::new();
    payload.put_u64(1);
    put_route(&mut payload, "kv://acme/kv/users");
    payload.extend_from_slice(&[0, 0, 0, SCAN_OPTION_REVERSE | SCAN_OPTION_START_EXCLUSIVE]);

    // Act
    let message = parse_request(msg_type::SCAN, RouteFamily::new(1), &payload).unwrap();

    // Assert
    assert!(matches!(
        message,
        KvMessage::Scan { query, .. } if query.reverse && query.start_exclusive
    ));
}

#[test]
fn should_reject_scan_payload_with_a_trailing_byte_after_options() {
    // Arrange
    let mut payload = Vec::new();
    payload.put_u64(1);
    put_route(&mut payload, "kv://acme/kv/users");
    payload.extend_from_slice(&[0, 0, 0, 0, 1]);

    // Act
    let result = parse_request(msg_type::SCAN, RouteFamily::new(1), &payload);

    // Assert
    assert!(result.is_err(), "SCAN is exact-length: {result:?}");
}

#[test]
fn should_reject_scan_with_any_required_flag_missing() {
    // Arrange
    let mut prefix = Vec::new();
    prefix.put_u64(1);
    put_route(&mut prefix, "kv://acme/kv/users");

    // Act
    let results = (0..4)
        .map(|present_flags| {
            let mut payload = prefix.clone();
            payload.resize(payload.len() + present_flags, 0);
            parse_request(msg_type::SCAN, RouteFamily::new(1), &payload)
        })
        .collect::<Vec<_>>();

    // Assert
    assert!(results.iter().all(Result::is_err));
}

proptest::proptest! {
    #[test]
    fn should_never_panic_given_arbitrary_kv_payload(
        message_type in msg_type::BEGIN..=msg_type::SCAN,
        payload in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..512),
    ) {
        // Arrange
        // Act
        let _ = parse_request(message_type, RouteFamily::new(1), &payload);
        // Assert
    }
}

#[test]
fn should_encode_exact_get_result_payload() {
    // Arrange
    let response = KvResponse::GetResult {
        found: true,
        value: Some(Bytes::from("test_value")),
    };

    // Act
    let encoded = encode_response(&response);

    // Assert
    assert_eq!(encoded.as_slice(), b"\x00\x01\x00\x00\x00\x0atest_value");
}

#[test]
fn should_encode_get_result_not_found() {
    // Arrange
    let response = KvResponse::GetResult {
        found: false,
        value: None,
    };

    // Act
    let encoded = encode_response(&response);

    // Assert
    assert_eq!(encoded, [0, 0, 0, 0, 0, 0]);
}

#[test]
fn should_parse_commit_with_sync_persistence() {
    // Arrange
    let route = "kv://acme/kv/users";
    let mut payload = Vec::new();
    payload.put_u64(1);
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(1); // sync durability (per CLIENT_SPEC: 1=sync)

    // Act
    let result = parse_request(msg_type::COMMIT, RouteFamily::new(1), &payload);

    // Assert
    match result {
        Ok(KvMessage::Commit { persistence, .. }) => {
            // Verify that durability byte 1 maps to sync
            assert_eq!(
                persistence,
                fitz_storage::domains::CommitPersistence::Sync,
                "Durability byte 1 should map to sync"
            );
        }
        _ => panic!("Expected KvMessage::Commit with sync write options"),
    }
}

#[test]
fn should_parse_commit_with_buffered_persistence() {
    // Arrange
    let route = "kv://acme/kv/users";
    let mut payload = Vec::new();
    payload.put_u64(1);
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(0); // buffered durability (per CLIENT_SPEC: 0=buffered)

    // Act
    let result = parse_request(msg_type::COMMIT, RouteFamily::new(1), &payload);

    // Assert
    match result {
        Ok(KvMessage::Commit { persistence, .. }) => {
            // Verify that durability byte 0 maps to buffered
            assert_eq!(
                persistence,
                fitz_storage::domains::CommitPersistence::Buffered,
                "Durability byte 0 should map to buffered"
            );
        }
        _ => panic!("Expected KvMessage::Commit with buffered write options"),
    }
}

#[test]
fn should_reject_commit_with_invalid_persistence() {
    // Arrange
    let route = "kv://acme/kv/users";
    let mut base_payload = Vec::new();
    base_payload.put_u64(1);
    base_payload.put_u32(len_to_u32(route.len()));
    base_payload.put_slice(route.as_bytes());

    // Act
    let results = (2_u8..=255)
        .map(|durability| {
            let mut payload = base_payload.clone();
            payload.put_u8(durability);
            parse_request(msg_type::COMMIT, RouteFamily::new(1), &payload)
        })
        .collect::<Vec<_>>();

    // Assert
    assert!(results.iter().all(Result::is_err));
    assert!(results.iter().all(|result| result
        .as_ref()
        .unwrap_err()
        .to_string()
        .contains("Invalid commit persistence")));
}

#[test]
fn should_reject_begin_with_too_few_route_segments() {
    // Arrange
    let route = "kv://acme/kv";
    let mut payload = Vec::new();
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(1); // ReadWrite

    // Act
    let result = parse_request(msg_type::BEGIN, RouteFamily::new(1), &payload);

    // Assert
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("realm/area/resource"));
}

#[test]
fn should_reject_begin_given_nested_resource_path() {
    // Arrange
    let route = "kv://acme/kv/users/by/id";
    let mut payload = Vec::new();
    payload.put_u32(len_to_u32(route.len()));
    payload.put_slice(route.as_bytes());
    payload.put_u8(1);

    // Act
    let result = parse_request(msg_type::BEGIN, RouteFamily::new(1), &payload);

    // Assert
    assert!(result.is_err());
}

#[test]
fn should_encode_subscribe_ok_response() {
    // Arrange
    let response = KvResponse::SubscribeOk { subscription_id: 9 };

    // Act
    let encoded = encode_response(&response);

    // Assert
    assert_eq!(encoded.len(), 9);
    assert_eq!(encoded[0], 0);
    assert_eq!(u64::from_be_bytes(encoded[1..9].try_into().unwrap()), 9);
}

#[test]
fn should_encode_read_only_write_with_canonical_error_code() {
    // Arrange
    let response = KvResponse::Error {
        error: KvError::ReadOnlyWrite,
    };

    // Act
    let encoded = encode_response(&response);

    // Assert
    assert_eq!(encoded[0], 1);
    assert_eq!(
        crate::wire::error_codes::decode_error_body(&encoded)
            .expect("error envelope")
            .0,
        crate::wire::error_codes::kv::ERR_WRITE_IN_READONLY
    );
}

#[test]
fn should_not_infer_read_only_write_from_backend_message() {
    // Arrange
    let response = KvResponse::Error {
        error: KvError::BackendError("read-only replica conflict".to_string()),
    };

    // Act
    let encoded = encode_response(&response);

    // Assert
    assert_eq!(
        crate::wire::error_codes::decode_error_body(&encoded)
            .expect("error envelope")
            .0,
        crate::wire::error_codes::kv::ERR_BACKEND_ERROR
    );
}

#[test]
fn should_encode_timeout_with_indeterminate_effect() {
    // Arrange
    let response = KvResponse::Error {
        error: KvError::Timeout("commit response deadline elapsed".to_string()),
    };

    // Act
    let encoded = encode_response(&response);
    let decoded = crate::wire::error_codes::decode_wire_error(&encoded).expect("error envelope");

    // Assert
    assert_eq!(decoded.code, crate::wire::error_codes::kv::ERR_TIMEOUT);
    assert_eq!(
        decoded.effect,
        crate::wire::wire2::envelope::Effect::Indeterminate
    );
}

#[test]
fn should_keep_the_error_code_of_a_write_whose_outcome_is_unknown() {
    // Arrange
    let late = KvError::Timeout("commit response deadline elapsed".to_string());
    let failed = KvError::BackendError("sync failed".to_string());

    // Act
    let codes = [late, failed].map(|error| {
        let error = KvError::OutcomeUnknown(Box::new(error));
        let encoded = encode_response(&KvResponse::Error { error });
        crate::wire::error_codes::decode_error_body(&encoded)
            .expect("error envelope")
            .0
    });

    // Assert
    assert_eq!(codes, [1007, 1006]);
}

#[test]
fn should_preserve_kv_wire_golden_vectors() {
    // Arrange
    let request = [
        0, 0, 0, 15, b'k', b'v', b':', b'/', b'/', b'a', b'c', b'm', b'e', b'/', b'a', b'/', b'r',
        b'e', b's', 1,
    ];

    // Act
    let parsed = parse_request(msg_type::BEGIN, RouteFamily::new(1), &request);
    let response = encode_response(&KvResponse::SubscribeOk { subscription_id: 7 });
    let notification = super::encode_notify(
        7,
        &fitz_core::runtime::routing::Route::new("kv://acme/a/res"),
        crate::domain::KvNotification { mutation_count: 2 },
    );
    let error = encode_response(&KvResponse::Error {
        error: KvError::ReadOnlyWrite,
    });

    // Assert
    assert!(matches!(parsed, Ok(KvMessage::Begin { .. })));
    assert_eq!(response, [0, 0, 0, 0, 0, 0, 0, 0, 7]);
    assert_eq!(
        notification,
        [
            0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 15, b'k', b'v', b':', b'/', b'/', b'a', b'c', b'm',
            b'e', b'/', b'a', b'/', b'r', b'e', b's', 0, 0, 0, 0, 0, 0, 0, 2,
        ]
    );
    let decoded = crate::wire::error_codes::decode_wire_error(&error).expect("error");
    assert_eq!(
        (decoded.code, decoded.message.as_str()),
        (
            crate::wire::error_codes::kv::ERR_WRITE_IN_READONLY,
            "Cannot write in read-only transaction"
        )
    );
}
