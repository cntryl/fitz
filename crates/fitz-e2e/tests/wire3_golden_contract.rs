use fitz::protocol::wire3::extensions::{
    decode_core_payload, decode_payload, encode_capability_ids, encode_payload, ExtensionDirection,
    ExtensionField, RegistrationLimits, CAPABILITY_IDS_FIELD_ID, HELLO_MESSAGE_TYPE,
    REGISTRATION_LIMITS_FIELD_ID,
};
use fitz::protocol::wire3::handshake::{Connect, Hello};
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use std::num::NonZeroU64;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const VECTORS: &str = include_str!("fixtures/golden/wire3_vectors.txt");

#[test]
fn should_encode_the_hello_with_registration_limits_vector() {
    // Arrange
    let core = Hello {
        version: 3,
        broker_caps: 0,
        max_message_bytes: 1_048_576,
        max_in_flight: 64,
        session_id: 42,
    }
    .encode();
    let capabilities = encode_capability_ids(fitz::protocol::wire3::BROKER_CAPABILITY_IDS).unwrap();
    let registration_limits = RegistrationLimits {
        non_stream_total_per_session: 1_024,
        non_stream_wildcards_per_session: 128,
        stream_total_per_session: 10_000,
        stream_shared_budget_bytes: 134_217_728,
    }
    .encode();
    let payload = encode_payload(
        &core,
        2,
        ExtensionDirection::BrokerToClient,
        &[
            ExtensionField {
                field_id: CAPABILITY_IDS_FIELD_ID,
                value: &capabilities,
            },
            ExtensionField {
                field_id: REGISTRATION_LIMITS_FIELD_ID,
                value: &registration_limits,
            },
        ],
    )
    .unwrap();
    // Act
    let frame = encode_message(
        2,
        HeaderFlags::extensions_present(),
        None,
        payload.value.as_ref(),
    );
    // Assert
    assert_matches_vector("hello_wire3_capabilities_with_read_filters", &frame);
}

#[test]
fn should_encode_commit_write_count_vectors() {
    // Arrange
    let mut kv = fitz::protocol::payload_codec::PayloadEncoder::new();
    kv.put_u64(7);
    kv.put_string("kv://acme/app/users");
    kv.put_u8(1);
    let mut stream = fitz::protocol::payload_codec::PayloadEncoder::new();
    stream.put_u64(7);
    stream.put_u8(1);
    let fields = [ExtensionField {
        field_id: 2,
        value: &2_u64.to_be_bytes(),
    }];

    // Act
    let direction = ExtensionDirection::ClientToBroker;
    let kv = extended_frame(101, direction, NonZeroU64::new(1), &kv.finish(), &fields);
    let stream = extended_frame(
        602,
        direction,
        NonZeroU64::new(2),
        &stream.finish(),
        &fields,
    );

    // Assert
    assert_matches_vector("kv_commit_wire3_write_count2_corr1", &kv);
    assert_matches_vector("stream_commit_wire3_write_count2_corr2", &stream);
}

#[test]
fn should_encode_the_get_batch_request_vector() {
    // Arrange
    let mut request = fitz::protocol::payload_codec::PayloadEncoder::new();
    request.put_u32(2);
    request.put_string("kv://acme/app/users");
    request.put_bytes(b"id1");
    request.put_string("kv://acme/app/orders");
    request.put_bytes(b"id2");
    // Act
    let request = encode_message(
        113,
        HeaderFlags::none(),
        NonZeroU64::new(1),
        &request.finish(),
    );

    // Assert
    assert_matches_vector("kv_get_batch_request", &request);
}

#[test]
fn should_encode_the_get_batch_response_vector() {
    // Arrange
    use fitz::domains::kv::{KvGetBatchResultItem, KvResponse};
    let response = KvResponse::GetBatchResult {
        items: vec![
            KvGetBatchResultItem {
                found: true,
                value: Some(bytes::Bytes::from_static(b"alice")),
            },
            KvGetBatchResultItem {
                found: false,
                value: None,
            },
        ],
    };

    // Act
    let payload = fitz::protocol::kv_codec::encode_response(&response);
    let response = encode_message(
        113,
        HeaderFlags::response_final(),
        NonZeroU64::new(1),
        &payload,
    );

    // Assert
    assert_matches_vector("kv_get_batch_response", &response);
}

#[tokio::test]
async fn should_disclose_default_registration_limits_in_hello() {
    // Arrange
    let server = fitz_e2e::testkit::TestServer::start().await.unwrap();
    let connect = fitz_e2e::testkit::transport::build_connect_frame("", "");
    let mut client = tokio::net::TcpStream::connect(server.tcp_addr)
        .await
        .unwrap();
    client
        .write_u32(u32::try_from(connect.len()).unwrap())
        .await
        .unwrap();
    client.write_all(&connect).await.unwrap();

    // Act
    let hello_len = client.read_u32().await.unwrap();
    let mut hello = vec![0; usize::try_from(hello_len).unwrap()];
    client.read_exact(&mut hello).await.unwrap();
    let (header, payload) = decode_message(&hello, u32::MAX).unwrap();
    let decoded = decode_payload(
        payload,
        HELLO_MESSAGE_TYPE,
        ExtensionDirection::BrokerToClient,
        header.flags.is_extensions_present(),
    )
    .unwrap();

    // Assert
    assert_eq!(header.message_type, HELLO_MESSAGE_TYPE);
    assert_eq!(
        decoded.registration_limits,
        Some(RegistrationLimits {
            non_stream_total_per_session: 1_024,
            non_stream_wildcards_per_session: 128,
            stream_total_per_session: 10_000,
            stream_shared_budget_bytes: 134_217_728,
        })
    );
    server.shutdown().await.unwrap();
}

#[test]
fn should_encode_enqueue_with_a_two_hour_ttl() {
    // Arrange
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_string("queue://acme/jobs/q");
    core.put_bytes(b"job");
    core.put_u8(0);
    let core = core.finish();
    let ttl = 2_u32.to_be_bytes();
    let payload = encode_payload(
        &core,
        200,
        ExtensionDirection::ClientToBroker,
        &[ExtensionField {
            field_id: 1,
            value: &ttl,
        }],
    )
    .unwrap();
    // Act
    let frame = encode_message(
        200,
        HeaderFlags::extensions_present(),
        NonZeroU64::new(1),
        payload.value.as_ref(),
    );
    // Assert
    assert_matches_vector("enqueue_wire3_ttl2h_corr1", &frame);
}

const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

/// `[string traceparent][string tracestate]`, with an empty tracestate.
fn trace_context_value() -> Vec<u8> {
    let mut value = fitz::protocol::payload_codec::PayloadEncoder::new();
    value.put_string(TRACEPARENT);
    value.put_string("");
    value.finish()
}

fn extended_frame(
    message_type: u16,
    direction: ExtensionDirection,
    correlation: Option<NonZeroU64>,
    core: &[u8],
    fields: &[ExtensionField<'_>],
) -> Vec<u8> {
    let payload = encode_payload(core, message_type, direction, fields).unwrap();
    encode_message(
        message_type,
        HeaderFlags::extensions_present(),
        correlation,
        payload.value.as_ref(),
    )
}

#[test]
fn should_encode_a_request_with_a_trace_context() {
    // Arrange
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_string("kv://acme/app/users");
    core.put_u8(1);
    let core = core.finish();
    let trace = trace_context_value();
    // Act
    let frame = extended_frame(
        100,
        ExtensionDirection::ClientToBroker,
        NonZeroU64::new(1),
        &core,
        &[ExtensionField {
            field_id: 1,
            value: &trace,
        }],
    );
    // Assert
    assert_matches_vector("kv_begin_wire3_trace_context_corr1", &frame);
}

#[test]
fn should_encode_both_enqueue_extension_fields() {
    // Arrange
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_string("queue://acme/jobs/q");
    core.put_bytes(b"job");
    core.put_u8(0);
    let core = core.finish();
    let ttl = 2_u32.to_be_bytes();
    let trace = trace_context_value();
    // Act
    let frame = extended_frame(
        200,
        ExtensionDirection::ClientToBroker,
        NonZeroU64::new(1),
        &core,
        &[
            ExtensionField {
                field_id: 1,
                value: &ttl,
            },
            ExtensionField {
                field_id: 2,
                value: &trace,
            },
        ],
    );
    // Assert
    assert_matches_vector("enqueue_wire3_ttl2h_trace_context_corr1", &frame);
}

#[test]
fn should_encode_a_notification_with_a_trace_context() {
    // Arrange
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_u64(7);
    core.put_string("notice://acme/app/events");
    core.put_bytes(b"event");
    let core = core.finish();
    let trace = trace_context_value();
    // Act
    let frame = extended_frame(
        504,
        ExtensionDirection::BrokerToClient,
        None,
        &core,
        &[ExtensionField {
            field_id: 1,
            value: &trace,
        }],
    );
    // Assert
    assert_matches_vector("notice_notify_wire3_trace_context_sub7", &frame);
}

/// `[u32 count]` and then `[u32 item index][trace_context]`, for one item.
fn trace_contexts_value(index: u32) -> Vec<u8> {
    let mut value = fitz::protocol::payload_codec::PayloadEncoder::new();
    value.put_u32(1);
    value.put_u32(index);
    value.put_raw(&trace_context_value());
    value.finish()
}

/// A final answer whose item at `index` has a trace context.
fn traced_answer(message_type: u16, correlation: u64, core: &[u8], index: u32) -> Vec<u8> {
    let value = trace_contexts_value(index);
    let field = ExtensionField {
        field_id: 1,
        value: &value,
    };
    let direction = ExtensionDirection::BrokerToClient;
    let payload = encode_payload(core, message_type, direction, &[field]).unwrap();
    encode_message(
        message_type,
        HeaderFlags::response_final().with_extensions_present(),
        NonZeroU64::new(correlation),
        payload.value.as_ref(),
    )
}

#[test]
fn should_encode_a_reserve_answer_with_trace_contexts() {
    // Arrange
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_u8(0);
    core.put_u32(2);
    for (id, token, body) in [(1, 9, &b"job"[..]), (2, 10, b"job2")] {
        core.put_u64(id);
        core.put_u64(token);
        core.put_bytes(body);
    }
    // Act
    let frame = traced_answer(202, 4, &core.finish(), 1);
    // Assert
    assert_matches_vector("queue_reserve_response_wire3_trace_contexts_corr4", &frame);
}

#[test]
fn should_encode_a_read_answer_with_trace_contexts() {
    // Arrange
    let mut page = fitz::protocol::payload_codec::PayloadEncoder::new();
    page.put_u32(1);
    page.put_string("stream://acme/app/orders");
    page.put_u8(0); // an event
    page.put_u64(0);
    page.put_optional_u64(Some(0));
    page.put_optional_u64(Some(0));
    page.put_bytes(b"placed");
    page.put_u8(0); // no metadata
    page.put_u64(1_700_000_000_000);
    page.put_u64(0); // the cursor
    page.put_optional_u64(Some(0));
    page.put_optional_u64(Some(0));
    page.put_u8(0);
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_u8(0);
    core.put_optional_u64(None);
    core.put_bytes(&page.finish());
    // Act
    let frame = traced_answer(604, 5, &core.finish(), 0);
    // Assert
    assert_matches_vector("stream_read_response_wire3_trace_contexts_corr5", &frame);
}

#[test]
fn should_encode_a_stream_notification_with_a_trace_context() {
    // Arrange
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_u64(7);
    core.put_string("stream://acme/app/orders");
    core.put_bytes(br#"{"batch_size":1,"event":"committed"}"#);
    let trace = trace_context_value();
    // Act
    let frame = extended_frame(
        609,
        ExtensionDirection::BrokerToClient,
        None,
        &core.finish(),
        &[ExtensionField {
            field_id: 1,
            value: &trace,
        }],
    );
    // Assert
    assert_matches_vector("stream_notify_wire3_trace_context_sub7", &frame);
}

fn nack_core(visibility_seconds: u64) -> Vec<u8> {
    let mut core = fitz::protocol::payload_codec::PayloadEncoder::new();
    core.put_string("queue://acme/jobs/q");
    core.put_u64(1);
    core.put_u64(9);
    core.put_u64(visibility_seconds);
    core.finish()
}

#[test]
fn should_encode_an_immediate_nack() {
    // Arrange
    let core = nack_core(0);
    // Act
    let frame = encode_message(210, HeaderFlags::none(), NonZeroU64::new(2), &core);
    // Assert
    assert_matches_vector("nack_wire3_immediate_corr2", &frame);
}

#[test]
fn should_encode_a_delayed_nack() {
    // Arrange
    let core = nack_core(60);
    // Act
    let frame = encode_message(210, HeaderFlags::none(), NonZeroU64::new(3), &core);
    // Assert
    assert_matches_vector("nack_wire3_delay60_corr3", &frame);
}

fn vector(name: &str) -> Vec<u8> {
    let hex = VECTORS
        .lines()
        .find_map(|line| {
            let (vector_name, hex) = line.split_once(' ')?;
            (vector_name == name).then_some(hex)
        })
        .expect("named Wire 3 golden vector");
    (0..hex.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("hex byte"))
        .collect()
}

fn assert_matches_vector(name: &str, actual: &[u8]) {
    let actual = hex::encode(actual);
    let expected = VECTORS
        .lines()
        .find_map(|line| {
            let (vector_name, hex) = line.split_once(' ')?;
            (vector_name == name).then_some(hex)
        })
        .expect("named Wire 3 golden vector");
    assert_eq!(actual, expected, "{name}");
}

#[test]
fn should_preserve_core_only_frame_bytes() {
    // Arrange
    let correlation = NonZeroU64::new(1);

    // Act
    let frame = encode_message(104, HeaderFlags::none(), correlation, b"hi");

    // Assert
    assert_matches_vector("core_only_type104_corr1_value_hi", &frame);
}

#[test]
fn should_encode_connect_with_an_explicit_empty_capability_set() {
    // Arrange
    let core = Connect {
        min_version: 3,
        max_version: 3,
        client_caps: 0,
        jwt: String::new(),
        service_name: String::new(),
        client_build: "fitz-testkit".to_owned(),
    }
    .encode();
    let capabilities = encode_capability_ids(&[]).unwrap();
    let fields = [ExtensionField {
        field_id: CAPABILITY_IDS_FIELD_ID,
        value: &capabilities,
    }];
    let payload = encode_payload(&core, 1, ExtensionDirection::ClientToBroker, &fields).unwrap();

    // Act
    let frame = encode_message(
        1,
        HeaderFlags::extensions_present(),
        None,
        payload.value.as_ref(),
    );

    // Assert
    assert_matches_vector("connect_wire3_empty_capabilities", &frame);
}

#[test]
fn should_encode_hello_with_an_explicit_empty_capability_set() {
    // Arrange
    let core = Hello {
        version: 3,
        broker_caps: 0,
        max_message_bytes: 1_048_576,
        max_in_flight: 64,
        session_id: 42,
    }
    .encode();
    let capabilities = encode_capability_ids(&[]).unwrap();
    let fields = [ExtensionField {
        field_id: CAPABILITY_IDS_FIELD_ID,
        value: &capabilities,
    }];
    let payload = encode_payload(
        &core,
        HELLO_MESSAGE_TYPE,
        ExtensionDirection::BrokerToClient,
        &fields,
    )
    .unwrap();

    // Act
    let frame = encode_message(
        HELLO_MESSAGE_TYPE,
        HeaderFlags::extensions_present(),
        None,
        payload.value.as_ref(),
    );

    // Assert
    assert_matches_vector("hello_wire3_empty_capabilities_session42", &frame);
}

#[test]
fn should_decode_core_from_golden_vector_with_unknown_extension() {
    // Arrange
    let frame = vector("unknown_extension_type104_corr1_core_hi");

    // Act
    let (header, payload) = decode_message(&frame, u32::MAX).unwrap();
    let core = decode_core_payload(
        payload,
        104,
        ExtensionDirection::ClientToBroker,
        header.flags.is_extensions_present(),
    )
    .unwrap();

    // Assert
    assert_eq!(header.correlation, NonZeroU64::new(1));
    assert_eq!(core.get(payload), Some(&b"hi"[..]));
}

#[test]
fn should_encode_registered_filter_request_vectors() {
    use fitz::domains::stream::{StreamFilterClause, StreamFilterSet};
    use fitz::protocol::payload_codec::PayloadEncoder;

    // Arrange
    let filter = StreamFilterSet {
        clauses: vec![StreamFilterClause::NotEquals("known-v1".into())],
    };
    let handle = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    let mut registration = PayloadEncoder::new();
    registration.put_bytes(&filter.encode());
    let mut read = PayloadEncoder::new();
    read.put_string("stream://*/events/*");
    read.put_u64(21);
    read.put_u64(48);
    read.put_optional_u64(Some(512));
    read.put_raw(&handle);
    read.put_optional_u64(Some(42));
    read.put_optional_u64(Some(100));

    // Act
    let requests = [registration.finish(), handle.to_vec(), read.finish()];
    let frames = requests.into_iter().enumerate().map(|(index, payload)| {
        encode_message(
            611 + u16::try_from(index).unwrap(),
            HeaderFlags::none(),
            NonZeroU64::new(u64::try_from(index).unwrap() + 1),
            &payload,
        )
    });

    // Assert
    for (frame, name) in frames.zip([
        "stream_register_read_filter_request",
        "stream_release_read_filter_request",
        "stream_read_with_filter_continuation_request",
    ]) {
        assert_matches_vector(name, &frame);
    }
}

#[test]
fn should_encode_registered_filter_response_vectors() {
    use fitz::domains::stream::protocol::StreamClientResponseBody;
    use fitz::protocol::stream_codec;

    // Arrange
    let responses = [
        (
            611,
            1,
            (0..16).collect(),
            "stream_register_read_filter_response",
        ),
        (612, 2, Vec::new(), "stream_release_read_filter_response"),
    ];

    // Act
    let frames = responses.map(|(id, correlation, data, name)| {
        let response = StreamClientResponseBody::Ok {
            session_id: None,
            data,
        };
        let payload = stream_codec::encode_response(id, &response);
        (
            encode_message(
                id,
                HeaderFlags::response_final(),
                NonZeroU64::new(correlation),
                &payload,
            ),
            name,
        )
    });

    // Assert
    for (frame, name) in frames {
        assert_matches_vector(name, &frame);
    }
}
