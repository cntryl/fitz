use super::super::fixtures::transport::{
    build_kv_begin, build_kv_commit, build_kv_put, build_lease_release, build_notice_publish,
    build_queue_enqueue, build_rpc_request, build_schedule_cancel, build_schedule_create,
    build_stream_append, build_stream_begin, build_stream_commit, TestClient, TestServer,
};
use super::harness::{
    attribute, call, capture, children, connect, finished, named, one, server, wait_for,
};
use fitz::protocol::payload_codec::PayloadDecoder;
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use opentelemetry::trace::{SpanKind, Status};
use serial_test::serial;
use std::num::NonZeroU64;

const KV_ROUTE: &str = "kv://acme/app/users";

/// Persistence of a KV COMMIT that does not wait for durable storage.
pub const BUFFERED: u8 = 0;
/// Persistence of a KV COMMIT that waits for durable storage.
pub const SYNC: u8 = 1;

/// Give a fixture frame its own correlation.
pub fn correlated(frame: &[u8], correlation: u64) -> Vec<u8> {
    let (header, payload) = decode_message(frame, u32::MAX).expect("fixture frame");
    encode_message(
        header.message_type,
        HeaderFlags::none(),
        NonZeroU64::new(correlation),
        payload,
    )
}

/// A stream COMMIT that asks for durability; the fixture asks for none.
fn durable_stream_commit(session: u64, correlation: u64) -> Vec<u8> {
    let mut frame = correlated(&build_stream_commit(session), correlation);
    *frame.last_mut().expect("write mode") = 1;
    frame
}

/// The `u64` that follows a success status byte.
fn identifier(payload: &[u8]) -> u64 {
    let mut decoder = PayloadDecoder::new(payload);
    assert_eq!(decoder.get_u8().expect("status"), 0, "success");
    decoder.get_u64().expect("identifier")
}

pub async fn kv_write(client: &mut TestClient, route: &str, key: &[u8], value: &[u8]) {
    kv_write_with(client, route, key, value, SYNC).await;
}

/// Write one key in a transaction, with the persistence its COMMIT asks for.
pub async fn kv_write_with(
    client: &mut TestClient,
    route: &str,
    key: &[u8],
    value: &[u8],
    persistence: u8,
) {
    let begun = call(client, &correlated(&build_kv_begin(route, 1), 1)).await;
    let transaction = identifier(&begun);
    call(
        client,
        &correlated(&build_kv_put(transaction, route, key, value), 2),
    )
    .await;
    let committed = call(
        client,
        &correlated(&build_kv_commit(transaction, route, persistence), 3),
    )
    .await;
    assert_eq!(committed.first(), Some(&0), "KV commit succeeds");
}

pub async fn stream_write(client: &mut TestClient, data: &[u8]) {
    let route = "stream://acme/app/orders";
    let begun = call(client, &correlated(&build_stream_begin(route), 1)).await;
    let session = identifier(&begun);
    call(
        client,
        &correlated(&build_stream_append(session, 0, data), 2),
    )
    .await;
    let committed = call(client, &durable_stream_commit(session, 3)).await;
    assert_eq!(committed.first(), Some(&0), "stream commit succeeds");
}

/// A broker on local disk, where the storage engine keeps its callers' spans.
async fn durable_server() -> (TestServer, tempfile::TempDir) {
    capture();
    let directory = tempfile::tempdir().expect("database directory");
    let server = TestServer::start_with_local_storage(directory.path().to_string_lossy())
        .await
        .expect("start broker");
    (server, directory)
}

#[tokio::test]
#[serial]
async fn should_export_a_kv_commit_with_the_storage_commit_beneath_it() {
    // Arrange
    let (server, _directory) = durable_server().await;
    let mut client = connect(&server, &[]).await;

    // Act
    kv_write(&mut client, KV_ROUTE, b"key", b"value").await;

    // Assert
    let operation = one("fitz.kv.commit").await;
    let spans = wait_for("midge.commit under the operation", |spans| {
        !children(spans, &operation, "midge.commit").is_empty()
    })
    .await;
    assert_eq!(children(&spans, &operation, "midge.commit").len(), 1);
    assert_eq!(operation.span_kind, SpanKind::Server);
    assert_eq!(attribute(&operation, "fitz.domain").as_deref(), Some("kv"));
    assert_eq!(
        attribute(&operation, "fitz.operation").as_deref(),
        Some("commit")
    );
    assert_eq!(attribute(&operation, "fitz.outcome").as_deref(), Some("ok"));
    assert_eq!(
        attribute(&operation, "fitz.route.scheme").as_deref(),
        Some("kv")
    );
    assert!(attribute(&operation, "fitz.request.bytes").is_some());
    assert!(attribute(&operation, "fitz.response.bytes").is_some());
    assert!(attribute(&operation, "fitz.mailbox.wait_us").is_some());
}

#[tokio::test]
#[serial]
async fn should_export_a_stream_append_commit_with_the_storage_commit_beneath_it() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[]).await;

    // Act
    stream_write(&mut client, b"event").await;

    // Assert
    let append = one("fitz.stream.append").await;
    let commit = one("fitz.stream.commit").await;
    let spans = wait_for("midge.commit under the stream commit", |spans| {
        !children(spans, &commit, "midge.commit").is_empty()
    })
    .await;
    assert_eq!(attribute(&append, "fitz.outcome").as_deref(), Some("ok"));
    assert_ne!(children(&spans, &commit, "midge.commit").len(), 0);
}

#[tokio::test]
#[serial]
async fn should_export_one_operation_span_in_every_domain_with_its_error_code() {
    // Arrange
    let server = server().await;
    let mut client = connect(&server, &[]).await;
    let requests = [
        build_kv_begin("kv://acme/app/users", 1),
        build_stream_begin("stream://acme/app/orders"),
        build_queue_enqueue("queue://acme/app/jobs", b"job"),
        build_notice_publish("notice://acme/app/events", "acme", b"event"),
        build_rpc_request("rpc://acme/app/users/get", "get", b"call"),
        build_lease_release("lease://acme/app/locks/one", "owner", 1),
        build_schedule_cancel("schedule://acme/app/jobs/nightly"),
    ];

    // Act
    for (correlation, frame) in (1..).zip(&requests) {
        let (header, payload) = decode_message(frame, u32::MAX).expect("fixture frame");
        // Notice PUBLISH only answers when asked to.
        let flags = if header.message_type == 500 {
            HeaderFlags::ack_requested()
        } else {
            HeaderFlags::none()
        };
        let frame = encode_message(
            header.message_type,
            flags,
            NonZeroU64::new(correlation),
            payload,
        );
        client.request(&frame, 5_000).await.expect("response");
    }

    // Assert
    let names = [
        "fitz.kv.begin",
        "fitz.stream.begin",
        "fitz.queue.enqueue",
        "fitz.notice.publish",
        "fitz.rpc.request",
        "fitz.lease.release",
        "fitz.schedule.cancel",
    ];
    let spans = wait_for("a span in every domain", |spans| {
        names.iter().all(|name| !named(spans, name).is_empty())
    })
    .await;
    for name in names {
        assert_eq!(named(&spans, name).len(), 1, "{name}");
        assert!(
            attribute(named(&spans, name)[0], "fitz.outcome").is_some(),
            "{name}"
        );
    }
    // No worker is registered, so the call fails with the Fitz code.
    let rpc = named(&spans, "fitz.rpc.request")[0];
    assert_eq!(attribute(rpc, "fitz.outcome").as_deref(), Some("error"));
    assert!(attribute(rpc, "fitz.error.code").is_some_and(|code| code.starts_with("60")));
    assert_eq!(
        attribute(rpc, "error.type"),
        attribute(rpc, "fitz.error.code")
    );
    assert!(matches!(rpc.status, Status::Error { .. }));
}

#[tokio::test]
#[serial]
async fn should_show_the_wait_for_a_busy_commit_thread_apart_from_the_commit() {
    // Arrange
    let (server, _directory) = durable_server().await;
    let mut client = connect(&server, &[]).await;
    let mut commits = Vec::new();
    for index in 0..16_u64 {
        let route = format!("kv://acme/app/users{index}");
        let begun = call(&mut client, &correlated(&build_kv_begin(&route, 1), 1)).await;
        let transaction = identifier(&begun);
        call(
            &mut client,
            &correlated(&build_kv_put(transaction, &route, b"key", b"value"), 2),
        )
        .await;
        commits.push(correlated(
            &build_kv_commit(transaction, &route, 1),
            100 + index,
        ));
    }
    let count = commits.len();

    // Act
    for commit in &commits {
        client.send_frame(commit).await.expect("send commit");
    }
    for _ in 0..count {
        client.recv_frame(10_000).await.expect("commit reply");
    }

    // Assert
    wait_for("every commit span", |spans| {
        named(spans, "fitz.kv.commit").len() == count && named(spans, "midge.commit").len() >= count
    })
    .await;
    let spans = finished();
    let longest_wait = named(&spans, "fitz.kv.commit")
        .iter()
        .filter_map(|span| {
            attribute(span, "fitz.mailbox.wait_us")?
                .parse::<u128>()
                .ok()
        })
        .max()
        .expect("mailbox waits");
    let shortest_commit = named(&spans, "midge.commit")
        .iter()
        .filter_map(|span| span.end_time.duration_since(span.start_time).ok())
        .map(|duration| duration.as_micros())
        .min()
        .expect("commit durations");
    assert!(
        longest_wait > shortest_commit,
        "waited {longest_wait}us behind commits of at least {shortest_commit}us"
    );
}

#[tokio::test]
#[serial]
async fn should_link_the_requests_that_share_one_storage_commit() {
    // Arrange
    let (server, _directory) = durable_server().await;
    let mut commits = Vec::new();
    for index in 0..16_u64 {
        let mut client = connect(&server, &[]).await;
        let route = format!("stream://acme/app/orders{index}");
        let begun = call(&mut client, &correlated(&build_stream_begin(&route), 1)).await;
        let session = identifier(&begun);
        call(
            &mut client,
            &correlated(&build_stream_append(session, 0, b"event"), 2),
        )
        .await;
        commits.push((client, durable_stream_commit(session, 3)));
    }

    // Act
    for (client, commit) in &mut commits {
        client.send_frame(commit).await.expect("send commit");
    }
    for (client, _) in &mut commits {
        client.recv_frame(10_000).await.expect("commit reply");
    }

    // Assert
    let spans = wait_for("every stream commit span", |spans| {
        named(spans, "fitz.stream.commit").len() == 16
    })
    .await;
    let group = *named(&spans, "fitz.commit_group")
        .first()
        .expect("a group commit");
    for g in named(&finished(), "fitz.commit_group") {
        eprintln!(
            "G {} {} {}",
            g.span_context.span_id(),
            g.parent_span_id,
            g.links.len()
        );
    }
    assert_ne!(children(&spans, group, "midge.commit").len(), 0);
    assert!(!group.links.is_empty());
    for link in group.links.iter() {
        let member = named(&spans, "fitz.stream.commit")
            .into_iter()
            .find(|span| span.span_context.span_id() == link.span_context.span_id())
            .expect("a linked commit request");
        assert!(member
            .links
            .iter()
            .any(|back| back.span_context.span_id() == group.span_context.span_id()));
        assert!(attribute(member, "fitz.commit_queue.wait_us").is_some());
    }
}

#[tokio::test]
#[serial]
async fn should_put_the_storage_commit_beneath_queue_and_schedule_writes() {
    // Arrange
    let (server, _directory) = durable_server().await;
    let mut client = connect(&server, &[]).await;
    let requests = [
        correlated(&build_queue_enqueue("queue://acme/app/jobs", b"job"), 1),
        correlated(
            &build_schedule_create("schedule://acme/app/jobs/nightly", "0 0 * * *", b"run"),
            2,
        ),
    ];

    // Act
    for request in &requests {
        call(&mut client, request).await;
    }

    // Assert
    for name in ["fitz.queue.enqueue", "fitz.schedule.create"] {
        let operation = one(name).await;
        wait_for(&format!("midge.commit under {name}"), |spans| {
            !children(spans, &operation, "midge.commit").is_empty()
        })
        .await;
    }
}
