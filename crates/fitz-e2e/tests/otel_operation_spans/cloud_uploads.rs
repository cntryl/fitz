//! Links from an upload to the cloud to the storage commits it makes durable.

use super::super::fixtures::transport::{build_queue_enqueue, TestServer};
use super::harness::{attribute, call, capture, children, connect, named, wait_for};
use super::spans::{correlated, kv_write_with, BUFFERED, SYNC};
use opentelemetry::trace::SpanId;
use opentelemetry_sdk::trace::SpanData;
use serial_test::serial;

const KV_ROUTE: &str = "kv://acme/app/users";

/// A broker that uploads commits only when one of them waits for the cloud. The
/// directory comes first, so that it is dropped after the broker.
async fn cloud_server() -> (tempfile::TempDir, TestServer) {
    capture();
    let directory = tempfile::tempdir().expect("cache directory");
    let server = TestServer::start_with_simulated_cloud(directory.path().to_string_lossy())
        .await
        .expect("start broker");
    (directory, server)
}

/// The storage commits that are children of an `operation` span.
fn commits_under<'a>(spans: &'a [SpanData], operation: &str) -> Vec<&'a SpanData> {
    named(spans, operation)
        .into_iter()
        .flat_map(|operation| children(spans, operation, "midge.commit"))
        .collect()
}

fn links_to(upload: &SpanData, commit: &SpanData) -> bool {
    upload
        .links
        .iter()
        .any(|link| link.span_context == commit.span_context)
}

/// The first upload that links to each of `commits`.
fn upload_of<'a>(spans: &'a [SpanData], commits: &[&SpanData]) -> Option<&'a SpanData> {
    named(spans, "midge.cloud.upload")
        .into_iter()
        .find(|upload| commits.iter().all(|commit| links_to(upload, commit)))
}

/// Wait until `count` KV commits are exported, and one upload that links to all.
async fn uploaded_kv_commits(count: usize) -> Vec<SpanData> {
    wait_for("an upload that links to the KV commits", |spans| {
        let commits = commits_under(spans, "fitz.kv.commit");
        commits.len() == count && upload_of(spans, &commits).is_some()
    })
    .await
}

#[tokio::test]
#[serial]
async fn should_link_a_cloud_upload_to_the_storage_commit_beneath_a_kv_commit() {
    // Arrange
    let (_directory, server) = cloud_server().await;
    let mut client = connect(&server, &[]).await;

    // Act
    kv_write_with(&mut client, KV_ROUTE, b"key", b"value", SYNC).await;

    // Assert
    let spans = uploaded_kv_commits(1).await;
    let commits = commits_under(&spans, "fitz.kv.commit");
    let upload = upload_of(&spans, &commits).expect("linked upload");
    assert_eq!(upload.parent_span_id, SpanId::INVALID);
    assert_ne!(
        upload.span_context.trace_id(),
        commits[0].span_context.trace_id()
    );
    assert_eq!(
        attribute(upload, "midge.cloud.object_kind").as_deref(),
        Some("wal")
    );
}

#[tokio::test]
#[serial]
async fn should_link_a_cloud_upload_to_every_commit_it_contains() {
    // Arrange
    let (_directory, server) = cloud_server().await;
    let mut client = connect(&server, &[]).await;

    // Act: the last commit uploads the two before it.
    for persistence in [BUFFERED, BUFFERED, SYNC] {
        kv_write_with(&mut client, KV_ROUTE, b"key", b"value", persistence).await;
    }

    // Assert
    let spans = uploaded_kv_commits(3).await;
    let commits = commits_under(&spans, "fitz.kv.commit");
    let upload = upload_of(&spans, &commits).expect("linked upload");
    let contained = attribute(upload, "midge.cloud.commits").expect("number of commits");
    assert!(contained.parse::<usize>().expect("number") >= 3);
}

/// Queue writes skip the log that is uploaded.
#[tokio::test]
#[serial]
async fn should_not_link_a_cloud_upload_to_a_queue_write() {
    // Arrange
    let (_directory, server) = cloud_server().await;
    let mut client = connect(&server, &[]).await;
    let enqueue = correlated(&build_queue_enqueue("queue://acme/app/jobs", b"job"), 1);

    // Act
    let enqueued = call(&mut client, &enqueue).await;
    kv_write_with(&mut client, KV_ROUTE, b"key", b"value", SYNC).await;

    // Assert
    assert_eq!(enqueued.first(), Some(&0), "ENQUEUE succeeds");
    let spans = uploaded_kv_commits(1).await;
    let queue_commits = commits_under(&spans, "fitz.queue.enqueue");
    assert_ne!(queue_commits.len(), 0);
    for upload in named(&spans, "midge.cloud.upload") {
        assert!(!queue_commits.iter().any(|commit| links_to(upload, commit)));
    }
}
