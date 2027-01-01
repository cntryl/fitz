//! Starting on a local database whose last broker did not shut down.

use super::*;
use std::path::Path;

/// Long enough that a copied lease is still valid when the next broker starts,
/// and that a busy machine can renew the first one.
const LEASE_TTL_SECONDS: u64 = 10;

fn config(db_path: &Path) -> BootConfig {
    BootConfig::with_local_storage(db_path.to_string_lossy().to_string())
        .with_storage_lease_ttl_seconds(LEASE_TTL_SECONDS)
}

fn generation(config: BootConfig, generation: u64) -> BootConfig {
    let generation = std::num::NonZeroU64::new(generation).expect("nonzero generation");
    config.with_storage_writer_handoff(generation, None)
}

fn copy_directory(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create directory");
    for entry in std::fs::read_dir(from).expect("read directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            match std::fs::copy(entry.path(), target) {
                // The running broker renames temporary files of its lease.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                copied => drop(copied.expect("copy file")),
            }
        }
    }
}

/// The files that a broker with one synced row leaves behind when it dies. Its
/// lease is still in them.
async fn crashed_database(directory: &TempDir, config: impl Fn(&Path) -> BootConfig) -> BootConfig {
    let running = directory.path().join("running");
    let store = init(&config(&running))
        .await
        .expect("open the first broker");
    let family = store
        .get_column_family("tenant_default")
        .expect("tenant_default cf");
    write_marker_with_options(
        &store,
        family.id(),
        b"marker",
        b"value",
        WriteOptions::strict(),
    );
    let crashed = directory.path().join("crashed");
    copy_directory(&running, &crashed);
    shutdown_store(store);
    config(&crashed)
}

fn marker(store: &cntryl_midge::Engine) -> Option<Vec<u8>> {
    let family = store
        .get_column_family("tenant_default")
        .expect("tenant_default cf");
    read_marker(store, family.id(), b"marker")
}

/// The process ID and the host name are often the same after a container
/// restarted. They must not make the lease of the dead broker look like its own.
#[tokio::test]
async fn should_wait_for_the_lease_of_a_crashed_broker_then_start_with_its_data() {
    // Arrange
    let directory = TempDir::new().expect("tempdir");
    let config = crashed_database(&directory, config).await;
    let mut restarted = Box::pin(init(&config));

    // Act
    let at_once = tokio::time::timeout(Duration::from_millis(500), &mut restarted).await;
    let store = tokio::time::timeout(
        crate::testkit::scaled_test_timeout(Duration::from_secs(40)),
        restarted,
    )
    .await
    .expect("the lease expires")
    .expect("start after the lease expired");

    // Assert
    assert!(at_once.is_err(), "the old lease was still valid");
    assert_eq!(marker(&store), Some(b"value".to_vec()));
    shutdown_store(store);
}

/// A broker with a writer generation does not wait: only a newer generation may
/// replace a writer. Its supervisor has to start it again.
#[tokio::test]
async fn should_fail_until_the_lease_expires_when_a_crashed_generation_restarts() {
    // Arrange
    let directory = TempDir::new().expect("tempdir");
    let config = crashed_database(&directory, |path| generation(config(path), 1)).await;

    // Act
    let at_once = init(&config).await.err().map(|error| error.to_string());
    let started = Instant::now();
    let store = loop {
        match init(&config).await {
            Ok(store) => break store,
            Err(error) => assert!(
                started.elapsed() < crate::testkit::scaled_test_timeout(Duration::from_secs(40)),
                "{error}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    // Assert
    let refusal = at_once.expect("the old lease was still valid");
    assert!(refusal.contains("newer deployment generation"), "{refusal}");
    assert_eq!(marker(&store), Some(b"value".to_vec()));
    shutdown_store(store);
}

/// Rows can be in the write-ahead log only, so starting without it would lose
/// them silently.
#[tokio::test]
async fn should_refuse_to_start_when_the_write_ahead_log_is_missing() {
    // Arrange
    let directory = TempDir::new().expect("tempdir");
    let path = directory.path().join("fitz-local");
    let store = init(&config(&path)).await.expect("open store");
    shutdown_store(store);
    let segments: Vec<_> = std::fs::read_dir(&path)
        .expect("read the database directory")
        .map(|entry| entry.expect("directory entry"))
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("WAL-"))
        .collect();
    assert!(!segments.is_empty(), "the database has a write-ahead log");
    for segment in segments {
        std::fs::remove_file(segment.path()).expect("lose the write-ahead log");
    }

    // Act
    let refusal = init(&config(&path))
        .await
        .err()
        .map(|error| error.to_string());

    // Assert
    let refusal = refusal.expect("a start without the log");
    assert!(refusal.contains("WAL"), "{refusal}");
}
