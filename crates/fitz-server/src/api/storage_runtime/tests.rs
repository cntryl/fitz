use super::*;
use crate::boot::runtime::StorageMemtableConfig;
use cntryl_midge::{Goal, MemoryBudget, TransactionMode, WorkloadProfile, WriteOptions};
use std::time::Duration;
use tempfile::TempDir;

mod compatibility;
mod lease_lifecycle;
mod sqrzl;
mod unclean_stop;
mod write_admission;

use crate::testkit::sqrzl::ensure_sqrzl_namespace;
use sqrzl::{sqrzl, sqrzl_azure_provider, sqrzl_env, sqrzl_gcs_provider, sqrzl_s3_provider};

fn write_marker(engine: &cntryl_midge::Engine, cf_id: u32, key: &[u8], value: &[u8]) {
    write_marker_with_options(engine, cf_id, key, value, WriteOptions::buffered());
}

fn write_marker_with_options(
    engine: &cntryl_midge::Engine,
    cf_id: u32,
    key: &[u8],
    value: &[u8],
    write_options: WriteOptions,
) {
    let mut tx = engine
        .begin_tx(cf_id, TransactionMode::ReadWrite)
        .expect("begin write tx");
    tx.put(key.to_vec(), value.to_vec(), None)
        .expect("write marker");
    tx.commit(write_options).expect("commit marker");
}

fn read_marker(engine: &cntryl_midge::Engine, cf_id: u32, key: &[u8]) -> Option<Vec<u8>> {
    let tx = engine
        .begin_tx(cf_id, TransactionMode::ReadOnly)
        .expect("begin read tx");
    tx.get(key)
        .expect("read marker")
        .map(|value| value.to_vec())
}

#[test]
fn should_create_boot_config_for_test_storage() {
    // Arrange
    let config = BootConfig::with_memory_storage();

    // Act
    match &config.storage_mode {
        crate::boot::runtime::StorageMode::Memory => {}
        _ => panic!("Expected memory storage mode"),
    }

    // Assert
}

#[test]
fn should_detect_local_storage_by_default() {
    // Arrange
    let config = BootConfig::new();

    // Act
    match &config.storage_mode {
        crate::boot::runtime::StorageMode::LocalDisk { db_path } => {
            // Assert
            assert_eq!(db_path, "./.fitz");
        }
        _ => panic!("Expected local disk storage mode"),
    }
}

#[tokio::test]
async fn should_provision_configured_route_family_column_families() {
    // Arrange
    let config = BootConfig::with_memory_storage().with_route_families(vec![1, 2]);

    // Act
    let store = init(&config).await.expect("open memory store");

    // Assert
    assert_eq!(
        store
            .get_column_family("tenant_default")
            .expect("default route family column family")
            .id(),
        1
    );
    assert_eq!(
        store
            .get_column_family("tenant_2")
            .expect("second route family column family")
            .id(),
        2
    );
}

#[test]
fn should_apply_configured_storage_memtable_bytes_to_midge_options() {
    // Arrange
    let memtable_bytes = 8 * 1024 * 1024;
    let config = BootConfig::with_memory_storage().with_storage_memtable_bytes(memtable_bytes);

    // Act
    let open_options = build_midge_open_options(cntryl_midge::OpenOptions::in_memory(), &config)
        .expect("build memory options");

    // Assert
    assert_eq!(open_options.memtable_size_limit(), memtable_bytes);
}

#[test]
fn should_apply_configured_midge_resource_budgets_to_open_options() {
    // Arrange
    let memory_budget_bytes = 256 * 1024 * 1024;
    let cpu_budget_millicores = 750;
    let config = BootConfig::with_memory_storage()
        .with_storage_memory_budget_bytes(memory_budget_bytes)
        .with_storage_cpu_millicores(cpu_budget_millicores);

    // Act
    let open_options = build_midge_open_options(cntryl_midge::OpenOptions::in_memory(), &config)
        .expect("build memory options");

    // Assert
    assert_eq!(open_options.memory_budget_bytes(), memory_budget_bytes);
    assert_eq!(open_options.cpu_budget_millicores(), cpu_budget_millicores);
}

#[test]
fn should_apply_configured_cloud_wal_recovery_budget_to_midge_options() {
    // Arrange
    let recovery_bytes = 512 * 1024 * 1024;
    let config = BootConfig::with_memory_storage()
        .with_storage_cloud_wal_recovery_memory_bytes(recovery_bytes);
    let temp_dir = TempDir::new().expect("temporary cloud cache");

    // Act
    let open_options = build_midge_open_options(
        cntryl_midge::OpenOptions::cloud_simulated(
            temp_dir.path(),
            "fitz-recovery-budget",
            "recovery-budget",
        ),
        &config,
    )
    .expect("build cloud options");

    // Assert
    assert_eq!(
        open_options.cloud_wal_recovery_memory_budget_bytes(),
        Some(recovery_bytes)
    );
}

#[tokio::test]
async fn should_open_storage_with_configured_midge_memtable_size() {
    // Arrange
    let memtable_bytes = 128 * 1024;
    let config = BootConfig::with_memory_storage().with_storage_memtable_bytes(memtable_bytes);

    // Act
    let store = init(&config).await.expect("open memory store");
    let metrics = store
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");

    // Assert
    assert_eq!(metrics.memtable_size_limit, memtable_bytes);
    assert_eq!(metrics.memtable_flush_threshold, memtable_bytes);
}

#[test]
fn should_apply_cloud_throughput_defaults_when_memtable_is_auto() {
    // Arrange
    let mut config = BootConfig::default().with_storage_mode(StorageMode::CloudBacked(Box::new(
        CloudStorageConfig {
            provider_name: "sqrzl-s3".to_string(),
            provider_config: sqrzl_s3_provider("fitz-cost-tuning"),
            prefix: Some("tests".to_string()),
            local_cache_path: "./.fitz-cloud-cache".to_string(),
        },
    )));
    config.storage_memtable = StorageMemtableConfig::Auto;

    let open_options = cntryl_midge::OpenOptions::cloud_simulated(
        "./target/tmp/fitz-cloud-cost-baseline",
        "fitz-cost-tuning",
        "tests",
    )
    .memory_budget(MemoryBudget::Bytes(512 * 1024 * 1024));
    let memory_budget_bytes = 512 * 1024 * 1024usize;

    // Act
    let tuned = build_midge_open_options(open_options, &config).expect("build cloud options");

    // Assert
    assert_eq!(tuned.goal(), Goal::Throughput);
    assert_eq!(tuned.workload(), WorkloadProfile::WriteHeavy);
    assert!(tuned.memtable_size_limit() > 0);
    assert!(tuned.block_cache_size() > 0);
    assert!(
        tuned.transaction_memory_pool_size()
            + tuned.memtable_size_limit() * 2
            + tuned.block_cache_size()
            <= memory_budget_bytes
    );
    assert_eq!(tuned.wal_buffer_size(), 1024 * 1024);
    assert_eq!(tuned.target_sst_size(), 512 * 1024 * 1024);
}

#[test]
fn should_respect_cloud_memtable_override_before_tuning() {
    // Arrange
    let tempdir = TempDir::new().expect("tempdir");
    let memtable_bytes = 8 * 1024 * 1024;
    let config = BootConfig::default()
        .with_storage_memtable_bytes(memtable_bytes)
        .with_storage_mode(StorageMode::CloudBacked(Box::new(CloudStorageConfig {
            provider_name: "sqrzl-s3".to_string(),
            provider_config: sqrzl_s3_provider("fitz-cost-tuning"),
            prefix: Some("tests".to_string()),
            local_cache_path: tempdir.path().join("cache").to_string_lossy().to_string(),
        })));

    let open_options = cntryl_midge::OpenOptions::cloud_simulated(
        tempdir.path().join("override"),
        "fitz-cost-tuning",
        "tests",
    )
    .memory_budget(MemoryBudget::Bytes(512 * 1024 * 1024));

    // Act
    let tuned = build_midge_open_options(open_options, &config).expect("build cloud options");

    // Assert
    let engine = cntryl_midge::Engine::open(tuned).expect("open tuned cloud engine");
    let metrics = engine
        .metrics()
        .get_runtime_metrics()
        .expect("runtime metrics");

    assert_eq!(metrics.memtable_size_limit, memtable_bytes);
    assert_eq!(metrics.memtable_flush_threshold, memtable_bytes);
}

#[test]
fn should_avoid_a_cloud_memtable_flush_with_throughput_tuning() {
    // Arrange
    let tempdir = TempDir::new().expect("tempdir");
    let burst_value = vec![b'x'; 1024 * 1024];
    let budget = MemoryBudget::Bytes(384 * 1024 * 1024);

    let mut config = BootConfig::default().with_storage_mode(StorageMode::CloudBacked(Box::new(
        CloudStorageConfig {
            provider_name: "sqrzl-s3".to_string(),
            provider_config: sqrzl_s3_provider("fitz-cost-tuning"),
            prefix: Some("tests".to_string()),
            local_cache_path: tempdir.path().join("cache").to_string_lossy().to_string(),
        },
    )));
    config.storage_memtable = StorageMemtableConfig::Auto;

    let baseline_opts = cntryl_midge::OpenOptions::cloud_simulated(
        tempdir.path().join("baseline"),
        "fitz-cost-tuning",
        "tests",
    )
    .memory_budget(budget)
    .build();
    let baseline_opts = baseline_opts.expect("build baseline options");
    let tuned_opts = build_midge_open_options(
        cntryl_midge::OpenOptions::cloud_simulated(
            tempdir.path().join("tuned"),
            "fitz-cost-tuning",
            "tests",
        )
        .memory_budget(budget),
        &config,
    )
    .expect("build tuned options");

    assert_eq!(baseline_opts.wal_buffer_size(), 128 * 1024);
    assert_eq!(tuned_opts.wal_buffer_size(), 1024 * 1024);
    // More than a memtable holds without tuning, less than one holds with it.
    let write_count = baseline_opts.memtable_size_limit() / burst_value.len() + 4;
    assert!(write_count * burst_value.len() < tuned_opts.memtable_size_limit());

    // Act
    let baseline_flushes = flushes_after_cloud_burst(
        baseline_opts,
        write_count,
        &burst_value,
        crate::testkit::scaled_test_timeout(Duration::from_secs(10)),
    );
    let tuned_flushes = flushes_after_cloud_burst(
        tuned_opts,
        write_count,
        &burst_value,
        Duration::from_secs(1),
    );

    // Assert
    assert!(baseline_flushes > 0, "the burst must fill a memtable");
    assert_eq!(tuned_flushes, 0);
}

#[test]
fn should_skip_sqrzl_test_for_transport_errors() {
    // Arrange
    let error =
        "prepare Sqrzl namespace failed: error sending request for url (http://127.0.0.1:9000/fitz-sqrzl-s3)";

    // Act
    let should_skip = should_skip_sqrzl_test(error, false);

    // Assert
    assert!(
        should_skip,
        "expected transport request failures to be skippable"
    );
}

#[test]
fn should_skip_sqrzl_test_for_missing_content_length() {
    // Arrange: the default local endpoint may point at an incompatible emulator.
    let error = "prepare Sqrzl namespace failed: GCS setup request PUT /fitz-sqrzl-gcs failed \
        with status 411 Length Required: <?xml version=\"1.0\" encoding=\"UTF-8\"?>\
        <Error><Code>MissingContentLength</Code>\
        <Message>Content-Length is required unless Transfer-Encoding is chunked.</Message></Error>";

    // Act
    let should_skip = should_skip_sqrzl_test(error, false);

    // Assert
    assert!(
        should_skip,
        "expected a mock-server 411 Length Required response to be skippable"
    );
}

#[test]
fn should_fail_sqrzl_setup_errors_when_an_endpoint_is_explicitly_selected() {
    // Arrange
    let error = "Sqrzl setup failed with status 403 Forbidden";

    // Act
    let should_skip = should_skip_sqrzl_test(error, true);

    // Assert
    assert!(!should_skip);
}

#[test]
fn should_reject_cloud_storage_without_bucket() {
    // Arrange
    let config = BootConfig::default().with_storage_mode(StorageMode::CloudBacked(Box::new(
        CloudStorageConfig {
            provider_name: "sqrzl-s3".to_string(),
            provider_config: sqrzl_s3_provider(""),
            prefix: Some("prod".to_string()),
            local_cache_path: "./.fitz-cloud-cache".to_string(),
        },
    )));

    // Act
    let validation_result = config.validate();

    // Assert
    assert!(validation_result.is_err());
}

#[tokio::test]
async fn should_return_error_given_cloud_open_failure_when_called_inside_async_runtime() {
    // Arrange
    let tempdir = TempDir::new().expect("tempdir");
    let config = BootConfig::default().with_storage_mode(StorageMode::CloudBacked(Box::new(
        CloudStorageConfig {
            provider_name: "s3-compatible".to_string(),
            provider_config: cntryl_midge::CloudProviderConfig::s3_compatible_static(
                "fitz-runtime-drop-test",
                "http://127.0.0.1:1",
                "test-access-key",
                "test-secret-key",
            ),
            prefix: Some(format!("tests/{}/", uuid::Uuid::new_v4())),
            local_cache_path: tempdir.path().join("cache").to_string_lossy().to_string(),
        },
    )));

    // Act
    let init_result = tokio::time::timeout(Duration::from_secs(5), init(&config))
        .await
        .expect("cloud init should not hang");

    // Assert
    match init_result {
        Ok(_) => panic!("cloud init should surface an open error"),
        Err(error) => assert!(
            error
                .to_string()
                .contains("Failed to open cloud-backed Midge"),
            "expected cloud open error, got: {error}"
        ),
    }
}

#[tokio::test]
async fn should_recover_marker_from_sqrzl_s3_after_cache_loss() {
    // Arrange
    if !sqrzl_recovery_configured() {
        return;
    }
    let provider = sqrzl_s3_provider("fitz-sqrzl-s3");

    // Act
    let recovered = match recover_marker_from_sqrzl("sqrzl-s3", provider).await {
        Ok(value) => value,
        Err(error) if should_skip_sqrzl_test(&error, sqrzl_endpoint_was_selected()) => {
            eprintln!("Skipping sqrzl-s3 recovery test: {error}");
            return;
        }
        Err(error) => panic!("sqrzl-s3 recovery failed: {error}"),
    };

    // Assert
    assert_eq!(recovered, Some(b"value".to_vec()));
}

#[tokio::test]
async fn should_recover_marker_from_sqrzl_azure_after_cache_loss() {
    // Arrange
    if !sqrzl_recovery_configured() {
        return;
    }
    let provider = sqrzl_azure_provider("fitz-sqrzl-azure");

    // Act
    let recovered = match recover_marker_from_sqrzl("sqrzl-azure", provider).await {
        Ok(value) => value,
        Err(error) if should_skip_sqrzl_test(&error, sqrzl_endpoint_was_selected()) => {
            eprintln!("Skipping sqrzl-azure recovery test: {error}");
            return;
        }
        Err(error) => panic!("sqrzl-azure recovery failed: {error}"),
    };

    // Assert
    assert_eq!(recovered, Some(b"value".to_vec()));
}

#[tokio::test]
async fn should_recover_marker_from_sqrzl_gcs_after_cache_loss() {
    // Arrange
    if !sqrzl_recovery_configured() {
        return;
    }
    let provider = sqrzl_gcs_provider("fitz-sqrzl-gcs");

    // Act
    let recovered = match recover_marker_from_sqrzl("sqrzl-gcs", provider).await {
        Ok(value) => value,
        Err(error) if should_skip_sqrzl_test(&error, sqrzl_endpoint_was_selected()) => {
            eprintln!("Skipping sqrzl-gcs recovery test: {error}");
            return;
        }
        Err(error) => panic!("sqrzl-gcs recovery failed: {error}"),
    };

    // Assert
    assert_eq!(recovered, Some(b"value".to_vec()));
}

/// Write a burst and return how many memtable flushes it started. Waits up to
/// `wait_time` for the first, because a flush starts after the commit returns.
fn flushes_after_cloud_burst(
    engine_opts: cntryl_midge::OpenOptions,
    write_count: usize,
    value: &[u8],
    wait_time: Duration,
) -> u64 {
    let mut engine = cntryl_midge::Engine::open(engine_opts).expect("open cloud-simulated engine");
    let cf = engine.get_column_family("default").expect("default cf");

    for index in 0..write_count {
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("begin write tx");
        let key = format!("cloud-cost-key-{index:04}");
        tx.put(key.into_bytes(), value.to_vec(), None)
            .expect("write burst value");
        tx.commit(WriteOptions::cloud_async())
            .expect("commit burst value");
    }

    let deadline = std::time::Instant::now() + wait_time;
    let flushes = loop {
        let metrics = engine
            .metrics()
            .get_runtime_metrics()
            .expect("runtime metrics");
        if metrics.flush_enqueued_total > 0 || std::time::Instant::now() >= deadline {
            break metrics.flush_enqueued_total;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    // The whole burst may still have to be written out.
    engine
        .shutdown(crate::testkit::scaled_test_timeout(Duration::from_secs(60)))
        .expect("shutdown cloud-simulated engine");
    flushes
}

async fn recover_marker_from_sqrzl(
    provider_name: &str,
    provider_config: cntryl_midge::CloudProviderConfig,
) -> Result<Option<Vec<u8>>, String> {
    ensure_sqrzl_namespace(&sqrzl(), &provider_config)
        .await
        .map_err(|error| format!("prepare Sqrzl namespace failed: {error}"))?;

    let tempdir = TempDir::new().expect("tempdir");
    let prefix = format!("manual/{}/", uuid::Uuid::new_v4());
    let first_cache = tempdir.path().join("first-cache");
    let second_cache = tempdir.path().join("second-cache");
    let first_config = sqrzl_boot_config(
        provider_name,
        provider_config.clone(),
        &prefix,
        &first_cache,
    );

    let store = init(&first_config)
        .await
        .map_err(|error| format!("open first cloud store: {error}"))?;
    let cf = store
        .get_column_family("tenant_default")
        .expect("tenant_default cf");
    write_marker_with_options(
        store.as_ref(),
        cf.id(),
        b"marker",
        b"value",
        WriteOptions::cloud_strict(),
    );
    store.flush_cf(&cf).expect("force cloud SST upload");
    shutdown_store(store);
    std::fs::remove_dir_all(first_cache)
        .map_err(|error| format!("delete first cloud cache: {error}"))?;

    let second_config = sqrzl_boot_config(provider_name, provider_config, &prefix, &second_cache);
    let reopened = init(&second_config)
        .await
        .map_err(|error| format!("reopen cloud store: {error}"))?;
    let reopened_cf = reopened
        .get_column_family("tenant_default")
        .expect("tenant_default cf after reopen");
    let marker = read_marker(reopened.as_ref(), reopened_cf.id(), b"marker");
    shutdown_store(reopened);
    Ok(marker)
}

fn sqrzl_endpoint_was_selected() -> bool {
    std::env::var_os("FITZ_TEST_SQRZL_ENDPOINT").is_some()
}

fn sqrzl_recovery_configured() -> bool {
    let configured = sqrzl_env("SQRZL_SECRET_ACCESS_KEY").is_some();
    assert!(
        configured || !sqrzl_endpoint_was_selected(),
        "FITZ_TEST_SQRZL_ENDPOINT requires a nonempty SQRZL_SECRET_ACCESS_KEY"
    );
    if !configured {
        eprintln!("Skipping Sqrzl recovery test because SQRZL_SECRET_ACCESS_KEY is unset");
    }
    configured
}

fn should_skip_sqrzl_test(error: &str, endpoint_selected: bool) -> bool {
    if endpoint_selected {
        return false;
    }
    let lower = error.to_ascii_lowercase();
    lower.contains("connection refused")
        || lower.contains("error sending request")
        || lower.contains("failed to connect")
        || lower.contains("connection reset")
        || lower.contains("timed out")
        || lower.contains("dns")
        || lower.contains("signaturedoesnotmatch")
        || lower.contains("status 403")
        || lower.contains("status 411")
        || lower.contains("status 500")
        || lower.contains("lease acquisition i/o error")
}

fn sqrzl_boot_config(
    provider_name: &str,
    provider_config: cntryl_midge::CloudProviderConfig,
    prefix: &str,
    cache_path: &std::path::Path,
) -> BootConfig {
    BootConfig::default().with_storage_mode(StorageMode::CloudBacked(Box::new(
        CloudStorageConfig {
            provider_name: provider_name.to_string(),
            provider_config,
            prefix: Some(prefix.to_string()),
            local_cache_path: cache_path.to_string_lossy().to_string(),
        },
    )))
}

fn shutdown_store(store: Arc<cntryl_midge::Engine>) {
    let mut engine = Arc::try_unwrap(store).unwrap_or_else(|store| {
        panic!(
            "Midge shutdown blocked by {} leftover engine references",
            Arc::strong_count(&store)
        );
    });
    engine
        .shutdown(crate::testkit::scaled_test_timeout(Duration::from_secs(2)))
        .expect("shutdown Midge");
}
