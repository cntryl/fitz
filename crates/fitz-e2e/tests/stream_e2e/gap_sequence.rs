use super::common::*;

fn parse_subscribe_ack(frame: &[u8]) -> (u64, Option<u64>) {
    let (_message_type, status, payload) = parse_stream_response(frame);
    assert_eq!(status, 0, "SUBSCRIBE succeeds");
    assert_eq!(payload[1], 1, "SUBSCRIBE returns its registration ID");
    let subscription_id = u64::from_be_bytes(payload[2..10].try_into().expect("subscription ID"));
    assert_eq!(&payload[10..14], &[0, 0, 0, 0], "empty SUBSCRIBE data");
    let next_seq = (payload.len() == 22)
        .then(|| u64::from_be_bytes(payload[14..22].try_into().expect("next sequence")));
    (subscription_id, next_seq)
}

pub(crate) async fn should_keep_legacy_subscribe_ack_without_sequence_capability<C>(
    server: &TestServer,
) where
    C: StreamConnector,
{
    // Arrange
    let mut client = C::connect(server)
        .await
        .expect("connect without capability");

    // Act
    let response = client
        .send_and_receive(&build_stream_subscribe("stream://test/app/items"), 2_000)
        .await
        .expect("SUBSCRIBE response");

    // Assert
    let (_, next_seq) = parse_subscribe_ack(&response);
    assert_eq!(next_seq, None);
    assert_eq!(parse_stream_response(&response).2.len(), 14);
}

pub(crate) async fn should_return_next_sequence_when_capability_is_negotiated<C>(
    server: &TestServer,
) where
    C: StreamConnector,
{
    // Arrange
    let mut client = C::connect_with_capabilities(server, &[4])
        .await
        .expect("connect with Stream sequence capability");

    // Act
    let response = client
        .send_and_receive(&build_stream_subscribe("stream://test/app/items"), 2_000)
        .await
        .expect("SUBSCRIBE response");

    // Assert
    let (_, next_seq) = parse_subscribe_ack(&response);
    assert!(next_seq.is_some());
    assert_eq!(parse_stream_response(&response).2.len(), 22);
}

pub(crate) async fn should_assign_contiguous_sequence_to_commit_notifications<C>(
    server: &TestServer,
) where
    C: StreamConnector,
{
    // Arrange
    let route = "stream://test/app/items";
    let mut subscriber = C::connect_with_capabilities(server, &[4])
        .await
        .expect("connect subscriber with sequence capability");
    let subscribe = subscriber
        .send_and_receive(&build_stream_subscribe(route), 2_000)
        .await
        .expect("SUBSCRIBE response");
    let (subscription_id, next_seq) = parse_subscribe_ack(&subscribe);
    let mut writer = C::connect(server).await.expect("connect writer");

    // Act
    commit_stream_record_with_offset(&mut writer, route, 0, b"first").await;
    commit_stream_record_with_offset(&mut writer, route, 1, b"second").await;
    let first = subscriber.recv_frame(2_000).await.expect("first NOTIFY");
    let second = subscriber.recv_frame(2_000).await.expect("second NOTIFY");

    // Assert
    let first = parse_stream_delivery(&first).expect("parse first NOTIFY");
    let second = parse_stream_delivery(&second).expect("parse second NOTIFY");
    let first_payload: serde_json::Value =
        serde_json::from_slice(&first.body).expect("first notification JSON");
    let second_payload: serde_json::Value =
        serde_json::from_slice(&second.body).expect("second notification JSON");
    let first_seq = first_payload["seq"].as_u64().expect("first seq");
    let second_seq = second_payload["seq"].as_u64().expect("second seq");
    assert_eq!(first.subscription_id, subscription_id);
    assert_eq!(second.subscription_id, subscription_id);
    assert_eq!(first_seq, next_seq.expect("negotiated next seq"));
    assert_eq!(second_seq, first_seq + 1);
}

pub(crate) async fn should_share_sequence_across_canonical_selector_aliases<C>(server: &TestServer)
where
    C: StreamConnector,
{
    // Arrange
    let route = "stream://test/app/items";
    let mut subscriber = C::connect_with_capabilities(server, &[4])
        .await
        .expect("connect with sequence capability");
    let alias_ack = subscriber
        .send_and_receive(&build_stream_subscribe("stream://test/**"), 2_000)
        .await
        .expect("subscribe canonical alias");
    let explicit_ack = subscriber
        .send_and_receive(&build_stream_subscribe("stream://test/*/*"), 2_000)
        .await
        .expect("subscribe explicit selector");
    let (_, alias_next) = parse_subscribe_ack(&alias_ack);
    let (_, explicit_next) = parse_subscribe_ack(&explicit_ack);
    let mut writer = C::connect(server).await.expect("connect writer");

    // Act
    commit_stream_record_with_offset(&mut writer, route, 0, b"committed").await;
    let first = subscriber.recv_frame(2_000).await.expect("alias NOTIFY");
    let second = subscriber.recv_frame(2_000).await.expect("explicit NOTIFY");

    // Assert
    let first = parse_stream_delivery(&first).expect("parse alias NOTIFY");
    let second = parse_stream_delivery(&second).expect("parse explicit NOTIFY");
    let first_json: serde_json::Value = serde_json::from_slice(&first.body).unwrap();
    let second_json: serde_json::Value = serde_json::from_slice(&second.body).unwrap();
    let first_seq = first_json["seq"].as_u64().expect("alias seq");
    let second_seq = second_json["seq"].as_u64().expect("explicit seq");
    assert_eq!(alias_next, explicit_next);
    assert_eq!(first_seq, second_seq);
}

pub(crate) async fn should_reuse_original_sequence_on_duplicate_subscribe<C>(server: &TestServer)
where
    C: StreamConnector,
{
    // Arrange
    let route = "stream://test/app/items";
    let mut subscriber = C::connect_with_capabilities(server, &[4])
        .await
        .expect("connect with sequence capability");
    let first_ack = subscriber
        .send_and_receive(&build_stream_subscribe(route), 2_000)
        .await
        .expect("first SUBSCRIBE");
    let (subscription_id, original_next) = parse_subscribe_ack(&first_ack);
    let mut writer = C::connect(server).await.expect("connect writer");
    commit_stream_record_with_offset(&mut writer, route, 0, b"committed").await;

    // Act
    subscriber
        .send_frame(&build_stream_subscribe(route))
        .await
        .expect("send duplicate SUBSCRIBE");
    let first = subscriber.recv_frame(2_000).await.expect("first frame");
    let second = subscriber.recv_frame(2_000).await.expect("second frame");
    let first_type = {
        let mut parser = FrameParser::new(&first);
        parser.next_field().expect("first field").0
    };
    let (ack, notify) = if first_type == 609 {
        (second, first)
    } else {
        (first, second)
    };

    // Assert
    let (duplicate_id, duplicate_next) = parse_subscribe_ack(&ack);
    let notify = parse_stream_delivery(&notify).expect("parse queued NOTIFY");
    let payload: serde_json::Value = serde_json::from_slice(&notify.body).unwrap();
    assert_eq!(duplicate_id, subscription_id);
    assert_eq!(duplicate_next, original_next);
    assert_eq!(payload["seq"].as_u64(), original_next);
}

define_transport_tests!(
    TcpStreamConnector,
    WsStreamConnector;
    should_keep_legacy_subscribe_ack_without_sequence_capability_tcp / should_keep_legacy_subscribe_ack_without_sequence_capability_ws => should_keep_legacy_subscribe_ack_without_sequence_capability,
    should_return_next_sequence_when_capability_is_negotiated_tcp / should_return_next_sequence_when_capability_is_negotiated_ws => should_return_next_sequence_when_capability_is_negotiated,
    should_assign_contiguous_sequence_to_commit_notifications_tcp / should_assign_contiguous_sequence_to_commit_notifications_ws => should_assign_contiguous_sequence_to_commit_notifications,
    should_share_sequence_across_canonical_selector_aliases_tcp / should_share_sequence_across_canonical_selector_aliases_ws => should_share_sequence_across_canonical_selector_aliases,
    should_reuse_original_sequence_on_duplicate_subscribe_tcp / should_reuse_original_sequence_on_duplicate_subscribe_ws => should_reuse_original_sequence_on_duplicate_subscribe,
);
