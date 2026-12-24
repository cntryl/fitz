//! Links from an upload to the cloud to the storage commits it makes durable.

use super::super::fixtures::transport::{build_queue_enqueue, TestServer};
use super::harness::{attribute, call, capture, children, connect, named, wait_for};
use super::spans::{correlated, kv_write_with, BUFFERED, SYNC};
use opentelemetry::trace::{SpanId, Status};
use opentelemetry_sdk::trace::SpanData;
use serial_test::serial;

const KV_ROUTE: &str = "kv://acme/app/users";

/// A broker on simulated cloud storage. The directory comes first, so that it is
/// dropped after the broker.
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

/// The successful uploads that link to `commit`. A retry has the same links as
/// the upload that failed.
fn uploads_of<'a>(spans: &'a [SpanData], commit: &SpanData) -> Vec<&'a SpanData> {
    named(spans, "midge.cloud.upload")
        .into_iter()
        .filter(|upload| !matches!(upload.status, Status::Error { .. }))
        .filter(|upload| links_to(upload, commit))
        .collect()
}

/// Whether `count` KV commits are exported, and an upload that links to each.
fn has_uploaded_kv_commits(spans: &[SpanData], count: usize) -> bool {
    let commits = commits_under(spans, "fitz.kv.commit");
    commits.len() == count
        && commits
            .iter()
            .all(|commit| !uploads_of(spans, commit).is_empty())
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
    let spans = wait_for("the upload of the KV commit", |spans| {
        has_uploaded_kv_commits(spans, 1)
    })
    .await;
    let commit = commits_under(&spans, "fitz.kv.commit")[0];
    let upload = uploads_of(&spans, commit)[0];
    assert_eq!(upload.parent_span_id, SpanId::INVALID);
    assert_ne!(
        upload.span_context.trace_id(),
        commit.span_context.trace_id()
    );
    assert_eq!(
        attribute(upload, "midge.cloud.object_kind").as_deref(),
        Some("wal")
    );
}

/// A `Buffered` commit is uploaded together with the next commit that waits for
/// the cloud. That can be one of the broker's own, such as the recovery of a
/// Stream family soon after the start, so the test expects no particular one.
#[tokio::test]
#[serial]
async fn should_link_a_cloud_upload_to_every_commit_it_contains() {
    // Arrange
    let (_directory, server) = cloud_server().await;
    let mut client = connect(&server, &[]).await;

    // Act
    for persistence in [BUFFERED, BUFFERED, SYNC] {
        kv_write_with(&mut client, KV_ROUTE, b"key", b"value", persistence).await;
    }

    // Assert
    let spans = wait_for("the uploads of the KV commits", |spans| {
        has_uploaded_kv_commits(spans, 3)
    })
    .await;
    let mut most_links = 0;
    for commit in commits_under(&spans, "fitz.kv.commit") {
        let uploads = uploads_of(&spans, commit);
        assert_eq!(uploads.len(), 1, "one upload for each commit");
        let links = uploads[0].links.len();
        assert_eq!(
            attribute(uploads[0], "midge.cloud.commits"),
            Some(links.to_string())
        );
        most_links = most_links.max(links);
    }
    assert!(most_links > 1, "a Buffered commit shares its upload");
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
    let spans = wait_for("the ENQUEUE and the upload of the KV commit", |spans| {
        has_uploaded_kv_commits(spans, 1) && !commits_under(spans, "fitz.queue.enqueue").is_empty()
    })
    .await;
    let queue_commits = commits_under(&spans, "fitz.queue.enqueue");
    for upload in named(&spans, "midge.cloud.upload") {
        assert!(!queue_commits.iter().any(|commit| links_to(upload, commit)));
    }
}
