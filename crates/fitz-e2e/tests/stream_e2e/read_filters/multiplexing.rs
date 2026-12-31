use super::*;

const SEED: &str = "stream://test/events/seed";
const KV: &str = "kv://test/events/users";

async fn staged(client: &mut impl StreamConnector, route: &str) -> Vec<u8> {
    let session = begin_stream_session(client, route).await;
    append(client, session, 0, b"published", None).await;
    let mut commit = build_stream_commit(session);
    *commit.last_mut().unwrap() = 1;
    commit
}

fn count(body: &[u8]) -> u32 {
    let page = decode_stream_read_data(body);
    u32::from_be_bytes(page[..4].try_into().unwrap())
}

async fn send(client: &mut impl StreamConnector, correlation: u64, frame: Vec<u8>) {
    let (header, body) = decode_message(&frame, u32::MAX).unwrap();
    let labelled = encode_message(
        header.message_type,
        header.flags,
        NonZeroU64::new(correlation),
        body,
    );
    client.send_frame(&labelled).await.unwrap();
}

async fn exercise<C: StreamConnector>(server: &TestServer) {
    let mut client = C::connect_with_capabilities(server, &[STREAM_READ_FILTER_CAPABILITY_ID])
        .await
        .unwrap();
    let mut other = C::connect(server).await.unwrap();
    let filter = filter();
    let handle = register(&mut client, &filter).await;
    let tx = parse_kv_tx_id(&request(&mut client, &build_kv_begin(KV, 1)).await).unwrap();
    let seed = staged(&mut client, SEED).await;
    assert_eq!(request(&mut client, &seed).await[0], 0);
    let first = staged(&mut client, ROUTE).await;
    let second = staged(&mut client, "stream://test/events/two").await;
    let third = staged(&mut client, "stream://test/events/three").await;

    let mut gate = server.block_next_stream_commit().unwrap();
    send(&mut client, 100, first).await;
    gate.wait_until_blocked(Duration::from_secs(5))
        .await
        .unwrap();
    let pinned = read(ROUTE, 0, 10, &filter, Some(&handle), (None, None));
    send(&mut client, 101, build_stream_read(ROUTE, 0)).await;
    send(&mut client, 102, build_stream_last(ROUTE)).await;
    send(&mut client, 103, build_stream_get_metadata(ROUTE)).await;
    send(&mut client, 104, pinned.clone()).await;
    send(&mut client, 105, second).await;
    send(&mut client, 106, third).await;

    assert_eq!(
        request(&mut client, &build_kv_get(tx, KV, b"key")).await[0],
        0
    );
    for reader in [&mut client, &mut other] {
        assert_eq!(
            count(&request(reader, &build_stream_read(SEED, 0)).await),
            1
        );
    }
    for route in ["stream://test/events/*", "stream://test/**", "stream://**"] {
        for handle in [None, Some(&handle)] {
            let broad = read(route, 0, 10, &filter, handle, (None, None));
            assert_eq!(count(&request(&mut client, &broad).await), 1, "{route}");
        }
    }
    assert_eq!(request(&mut client, &frame(612, &handle)).await[0], 0);
    let retired = request(&mut client, &pinned).await;
    assert_eq!(
        decode_wire_error(&retired).unwrap().code,
        stream::ERR_FILTER_REFERENCE_INVALID
    );
    gate.open();
    let mut expected: std::collections::BTreeSet<_> = (100..=106).collect();
    while !expected.is_empty() {
        let reply = client.recv_frame(5000).await.unwrap();
        let (header, body) = decode_message(&reply, u32::MAX).unwrap();
        let id = header.correlation.unwrap().get();
        assert!(expected.remove(&id), "duplicate or unexpected {id}");
        assert_eq!(body[0], 0, "{id}: {body:?}");
        if matches!(id, 101 | 104) {
            assert_eq!(count(body), 1);
        }
        if (101..=104).contains(&id) {
            assert!(!expected.contains(&100));
        }
    }
    assert_eq!(
        gate.transactions(),
        2,
        "the next two saves share one transaction"
    );
    assert_eq!(
        count(&request(&mut client, &build_stream_read("stream://test/events/*", 0)).await),
        4
    );
}

#[tokio::test]
async fn should_multiplex_while_sync_is_pending_on_tcp() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    exercise::<TcpStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_multiplex_while_sync_is_pending_on_websocket() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    exercise::<WsStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_order_a_read_behind_a_drop_queued_during_an_independent_commit() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let mut client = TcpStreamConnector::connect(&server).await.unwrap();
    let seed = staged(&mut client, SEED).await;
    assert_eq!(request(&mut client, &seed).await[0], 0);
    let held = staged(&mut client, ROUTE).await;
    let mut gate = server.block_next_stream_commit().unwrap();
    send(&mut client, 100, held).await;
    gate.wait_until_blocked(Duration::from_secs(5))
        .await
        .unwrap();

    // Act
    send(&mut client, 101, fitz::benchkit::build_stream_drop(SEED, 1)).await;
    send(&mut client, 102, build_stream_read(SEED, 0)).await;
    send(
        &mut client,
        103,
        build_stream_read("stream://test/events/free", 0),
    )
    .await;
    let first = client.recv_frame(5000).await.unwrap();
    gate.open();

    // Assert
    assert_eq!(
        decode_message(&first, u32::MAX).unwrap().0.correlation,
        NonZeroU64::new(103)
    );
    for id in 100..=102 {
        let response = client.recv_frame(5000).await.unwrap();
        let (header, body) = decode_message(&response, u32::MAX).unwrap();
        assert_eq!(header.correlation, NonZeroU64::new(id));
        assert_eq!(body[0], 0, "{body:?}");
        if id == 102 {
            assert_eq!(count(body), 0);
        }
    }
    server.shutdown().await.unwrap();
}

async fn disconnect<C: StreamConnector>(server: &TestServer) {
    let mut original = C::connect(server).await.unwrap();
    let first = staged(&mut original, ROUTE).await;
    let waiting = staged(&mut original, SEED).await;
    let mut gate = server.block_next_stream_commit().unwrap();
    send(&mut original, 100, first).await;
    gate.wait_until_blocked(Duration::from_secs(5))
        .await
        .unwrap();
    send(&mut original, 101, waiting).await;
    // This later read proves both COMMITs have reached the actor.
    assert_eq!(
        count(
            &request(
                &mut original,
                &build_stream_read("stream://test/events/*", 0)
            )
            .await
        ),
        0
    );
    drop(original);
    server.wait_for_session_count(0).await.unwrap();
    gate.open();
    let mut fresh = C::connect(server).await.unwrap();
    assert_eq!(
        count(&request(&mut fresh, &build_stream_read(ROUTE, 0)).await),
        1
    );
    assert_eq!(
        count(&request(&mut fresh, &build_stream_read(SEED, 0)).await),
        0
    );
    assert_eq!(gate.transactions(), 1);
    begin_stream_session(&mut fresh, SEED).await;
}

#[tokio::test]
async fn should_discard_unstarted_commits_on_tcp_disconnect() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    disconnect::<TcpStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_discard_unstarted_commits_on_websocket_disconnect() {
    // Arrange
    let server = TestServer::start().await.unwrap();

    // Act
    disconnect::<WsStreamConnector>(&server).await;

    // Assert
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn should_not_gate_a_commit_to_another_store() {
    // Arrange
    let server = TestServer::start().await.unwrap();
    let store = Arc::new(StreamStore::new(fitz_e2e::testkit::create_test_db()));
    let mut actor = make_stream_actor(store, "test", "events", "elsewhere");
    actor.begin_append_session(10, 100, None).unwrap();
    append_for_owner(&mut actor, 10, 100, 0, Bytes::from_static(b"other"));
    let gate = server.block_next_stream_commit().unwrap();

    // Act
    commit_for_owner(&mut actor, 10, 100);

    // Assert
    assert_eq!(gate.transactions(), 0);
    drop(gate);
    server.shutdown().await.unwrap();
}

#[cfg(feature = "recovery-qualification")]
mod cloud {
    use super::*;
    use cntryl_midge::__internal::simulation::{
        Failure, Fate, Operation, Schedule, SimulatedObjectStore,
    };

    #[tokio::test]
    async fn should_group_concurrent_cloud_saves_from_one_tcp_connection() {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let server = TestServer::start_with_simulated_cloud(dir.path().display().to_string())
            .await
            .unwrap();

        // Act
        exercise::<TcpStreamConnector>(&server).await;

        // Assert
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn should_group_concurrent_cloud_saves_from_one_websocket_connection() {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let server = TestServer::start_with_simulated_cloud(dir.path().display().to_string())
            .await
            .unwrap();

        // Act
        exercise::<WsStreamConnector>(&server).await;

        // Assert
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn should_upload_the_log_once_for_each_lone_save() {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let server = TestServer::start_with_cloud_objects(
            dir.path().display().to_string(),
            objects.process(),
        )
        .await
        .unwrap();
        let mut client = TcpStreamConnector::connect(&server).await.unwrap();
        let mut commits = Vec::new();
        for index in 0..5 {
            commits.push(staged(&mut client, &format!("stream://test/events/lone-{index}")).await);
        }
        let uploads = || {
            let trace = objects.trace();
            trace
                .iter()
                .filter(|(id, _)| id.operation == Operation::Put && id.key.starts_with("wal/"))
                .count()
        };
        let before = uploads();

        // Act
        for commit in &commits {
            assert_eq!(request(&mut client, commit).await[0], 0);
        }

        // Assert
        assert_eq!(uploads() - before, commits.len());
        server.shutdown().await.unwrap();
    }

    async fn withhold_acknowledgement<C: StreamConnector>(
        server: &TestServer,
        objects: &SimulatedObjectStore,
    ) {
        let mut client = C::connect_with_capabilities(server, &[STREAM_READ_FILTER_CAPABILITY_ID])
            .await
            .unwrap();
        let seed = staged(&mut client, SEED).await;
        assert_eq!(request(&mut client, &seed).await[0], 0);
        let commit = staged(&mut client, ROUTE).await;
        let filter = filter();
        let handle = register(&mut client, &filter).await;
        let selector = read(
            "stream://test/events/*",
            0,
            10,
            &filter,
            Some(&handle),
            (None, None),
        );
        let prefix = request(&mut client, &selector).await;
        objects.set_schedule(Schedule::Seeded {
            seed: 0,
            fates: vec![Fate::FailBefore(Failure::Server)],
            scope: vec!["wal/".into()],
            operations: vec![Operation::Put],
        });
        send(&mut client, 100, commit).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !objects
                .trace()
                .iter()
                .any(|(_, fate)| matches!(fate, Fate::FailBefore(_)))
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("provider received WAL upload");
        send(&mut client, 101, build_stream_read(ROUTE, 0)).await;
        let before = request(&mut client, &selector).await;
        assert_eq!(
            count(&request(&mut client, &build_stream_read(SEED, 0)).await),
            1
        );
        objects.set_schedule(Schedule::Eager);
        assert_eq!(before, prefix);
        for id in [100, 101] {
            let frame = client.recv_frame(10000).await.unwrap();
            let (header, body) = decode_message(&frame, u32::MAX).unwrap();
            assert_eq!(header.correlation, NonZeroU64::new(id));
            assert_eq!(body[0], 0, "{body:?}");
            if id == 101 {
                assert_eq!(count(body), 1);
            }
        }
        assert_eq!(count(&request(&mut client, &selector).await), 2);
    }

    #[tokio::test]
    async fn should_publish_only_after_cloud_acknowledgement_on_tcp() {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let server = TestServer::start_with_cloud_objects(
            dir.path().display().to_string(),
            objects.process(),
        )
        .await
        .unwrap();

        // Act
        withhold_acknowledgement::<TcpStreamConnector>(&server, &objects).await;

        // Assert
        server.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn should_publish_only_after_cloud_acknowledgement_on_websocket() {
        // Arrange
        let dir = tempfile::tempdir().unwrap();
        let objects = SimulatedObjectStore::versioned(Schedule::Eager);
        let server = TestServer::start_with_cloud_objects(
            dir.path().display().to_string(),
            objects.process(),
        )
        .await
        .unwrap();

        // Act
        withhold_acknowledgement::<WsStreamConnector>(&server, &objects).await;

        // Assert
        server.shutdown().await.unwrap();
    }
}
