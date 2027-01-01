//! Cloud storage without a provider, for tests: Midge keeps the objects in the
//! cache directory.

use super::{build_midge_open_options, finish_open_attempt, open_and_provision};
use crate::boot::runtime::{BootConfig, BootResult, CloudStorageConfig, StorageMode};
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "recovery-qualification")]
tokio::task_local! {
    pub(crate) static OBJECTS: cntryl_midge::__internal::simulation::SimulatedObjectStore;
}

const PROVIDER: &str = "simulated";
const BUCKET: &str = "fitz";

/// Cloud storage whose objects stay in `cache_path`.
pub(crate) fn storage_mode(cache_path: String) -> StorageMode {
    // Nothing connects to this provider: `init` opens the simulation instead.
    let provider_config = cntryl_midge::CloudProviderConfig::s3_compatible_static(
        BUCKET,
        "http://127.0.0.1:9",
        "unused",
        "unused",
    );
    StorageMode::CloudBacked(Box::new(CloudStorageConfig {
        provider_name: PROVIDER.to_string(),
        provider_config,
        prefix: None,
        local_cache_path: cache_path,
    }))
}

/// The configuration of the simulated cloud, if `config` selects it.
pub(super) fn selected(config: &BootConfig) -> Option<&CloudStorageConfig> {
    match &config.storage_mode {
        StorageMode::CloudBacked(cloud) if cloud.provider_name == PROVIDER => Some(cloud),
        _ => None,
    }
}

/// Open storage that does not upload its log because of its age or size. Each
/// commit that waits for the cloud uploads the log with all commits in it. The
/// broker makes such commits on its own too, so a test does not decide which
/// commits share an upload.
pub(super) async fn init(
    config: &BootConfig,
    cloud: &CloudStorageConfig,
) -> BootResult<Arc<cntryl_midge::Engine>> {
    let options = cntryl_midge::OpenOptions::cloud_simulated(
        cloud.local_cache_path.as_str(),
        BUCKET,
        "broker",
    )
    .cloud_write_policy_for_testing(cntryl_midge::CloudWritePolicy {
        wal_seal_min_segment_bytes: usize::MAX,
        wal_seal_max_flush_delay: Duration::from_hours(1),
        wal_seal_max_pending_writes: usize::MAX,
        ..cntryl_midge::CloudWritePolicy::default()
    });
    #[cfg(feature = "recovery-qualification")]
    let options = match OBJECTS
        .try_with(cntryl_midge::__internal::simulation::SimulatedObjectStore::process)
    {
        Ok(objects) => options.object_store_for_testing(Arc::new(objects)),
        Err(_) => options,
    };
    let options = build_midge_open_options(options, config)?;
    let attempt = open_and_provision(options, config.route_families.clone(), false).await?;
    let store = finish_open_attempt(attempt, "Failed to open simulated cloud storage").await?;
    Ok(Arc::new(store))
}
