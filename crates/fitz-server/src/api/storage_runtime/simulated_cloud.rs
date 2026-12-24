//! Cloud storage without a provider, for tests: Midge keeps the objects in the
//! cache directory.

use super::{build_midge_open_options, finish_open_attempt, open_and_provision};
use crate::boot::runtime::{BootConfig, BootResult, CloudStorageConfig, StorageMode};
use std::sync::Arc;
use std::time::Duration;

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

/// Open storage that uploads its log only when a commit waits for the cloud, so
/// that a test decides which commits share an upload.
pub(super) async fn init(
    config: &BootConfig,
    cloud: &CloudStorageConfig,
) -> BootResult<Arc<cntryl_midge::Engine>> {
    let options = cntryl_midge::OpenOptions::cloud_simulated(
        cloud.local_cache_path.as_str(),
        BUCKET,
        "broker",
    )
    .cloud_write_policy(cntryl_midge::CloudWritePolicy {
        wal_seal_min_segment_bytes: usize::MAX,
        wal_seal_max_flush_delay: Duration::from_hours(1),
        wal_seal_max_pending_writes: usize::MAX,
        ..cntryl_midge::CloudWritePolicy::default()
    });
    let options = build_midge_open_options(options, config)?;
    let attempt = open_and_provision(options, config.route_families.clone(), false).await?;
    let store = finish_open_attempt(attempt, "Failed to open simulated cloud storage").await?;
    Ok(Arc::new(store))
}
