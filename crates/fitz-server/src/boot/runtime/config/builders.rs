use super::{
    BootConfig, LocalListenerExposure, StorageMemtableConfig, StorageMode, StorageWriterHandoff,
    StreamStorageLayout, ENV_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_BYTES, ENV_STORAGE_CPU_MILLICORES,
    ENV_STORAGE_MEMORY_BUDGET_BYTES,
};
use std::time::Duration;

impl BootConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_memory_storage() -> Self {
        Self {
            storage_mode: StorageMode::Memory,
            ..Default::default()
        }
    }

    pub fn with_local_storage(path: impl Into<String>) -> Self {
        Self {
            storage_mode: StorageMode::LocalDisk {
                db_path: path.into(),
            },
            ..Default::default()
        }
    }

    #[must_use]
    pub fn with_http_port(mut self, port: u16) -> Self {
        self.http_port = port;
        self
    }

    #[must_use]
    pub fn with_tcp_port(mut self, port: u16) -> Self {
        self.tcp_port = port;
        self
    }

    #[must_use]
    pub fn with_tcp_enabled(mut self, enabled: bool) -> Self {
        self.tcp_enabled = enabled;
        self
    }

    #[must_use]
    pub fn with_bind_addr(mut self, addr: String) -> Self {
        self.bind_addr = addr;
        self
    }

    #[must_use]
    pub fn with_metrics_bind_addr(mut self, addr: String) -> Self {
        self.metrics_bind_addr = addr;
        self
    }

    #[must_use]
    pub fn with_metrics_port(mut self, port: u16) -> Self {
        self.metrics_port = port;
        self
    }

    #[must_use]
    pub fn with_assume_external_tls(mut self, assume_external_tls: bool) -> Self {
        self.assume_external_tls = assume_external_tls;
        self
    }

    #[must_use]
    pub fn with_assume_local_loopback_edge(mut self, assume_local_loopback_edge: bool) -> Self {
        self.local_listener_exposure =
            LocalListenerExposure::from_assumption(assume_local_loopback_edge);
        self
    }

    #[must_use]
    pub fn assume_external_tls(&self) -> bool {
        self.assume_external_tls
    }

    #[must_use]
    pub fn assume_local_loopback_edge(&self) -> bool {
        self.local_listener_exposure.is_host_loopback_edge()
    }

    #[must_use]
    pub fn with_ws_allowed_origins(
        mut self,
        origins: Vec<crate::api::origin::ExactOrigin>,
    ) -> Self {
        self.ws_allowed_origins = origins;
        self.ws_allowed_origins_error = None;
        self
    }

    #[must_use]
    pub fn with_drain_grace_seconds(mut self, seconds: u64) -> Self {
        self.drain_grace_seconds = seconds;
        self.drain_config_error = None;
        self
    }

    #[must_use]
    pub fn with_schedule_preload_timeout_seconds(mut self, seconds: u64) -> Self {
        self.schedule_preload_timeout_seconds = seconds;
        self.schedule_preload_timeout_error = None;
        self
    }

    #[must_use]
    pub fn with_drain_close_reason(mut self, reason: impl Into<String>) -> Self {
        self.drain_close_reason = reason.into();
        self
    }

    #[must_use]
    pub fn with_storage_mode(mut self, mode: StorageMode) -> Self {
        self.storage_mode = mode;
        self
    }

    #[must_use]
    pub fn with_stream_storage_layout(mut self, layout: StreamStorageLayout) -> Self {
        self.stream_storage_layout = layout;
        self
    }

    #[must_use]
    pub fn with_auth_config(mut self, auth_config: crate::auth::AuthConfig) -> Self {
        self.auth_required = !matches!(auth_config, crate::auth::AuthConfig::Disabled);
        self.auth_config = auth_config;
        self
    }

    #[must_use]
    pub fn with_auth_claims_config(
        mut self,
        auth_claims_config: crate::auth::AuthClaimsConfig,
    ) -> Self {
        self.auth_claims_config = auth_claims_config;
        self
    }

    #[must_use]
    pub fn with_route_family_resolver(
        mut self,
        route_family_resolver: crate::auth::RouteFamilyResolverConfig,
    ) -> Self {
        self.route_family_resolver = route_family_resolver;
        self
    }

    #[must_use]
    pub fn with_route_families(mut self, route_families: Vec<u32>) -> Self {
        self.route_families = route_families;
        self
    }

    #[must_use]
    pub fn with_storage_memtable_bytes(mut self, bytes: usize) -> Self {
        self.storage_memtable = StorageMemtableConfig::Bytes(bytes);
        self
    }

    #[must_use]
    pub fn storage_memtable_bytes(&self) -> Option<usize> {
        self.storage_memtable.bytes()
    }

    #[must_use]
    pub fn with_storage_memory_budget_bytes(mut self, bytes: usize) -> Self {
        self.storage_memory_budget_bytes = Some(bytes);
        self.storage_memory_budget_error = (bytes == 0)
            .then(|| format!("{ENV_STORAGE_MEMORY_BUDGET_BYTES} must be greater than 0"));
        self
    }

    #[must_use]
    pub fn with_storage_cloud_wal_recovery_memory_bytes(mut self, bytes: usize) -> Self {
        self.storage_cloud_wal_recovery_memory_bytes = Some(bytes);
        self.storage_cloud_wal_recovery_memory_error = (bytes == 0).then(|| {
            format!("{ENV_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_BYTES} must be greater than 0")
        });
        self
    }

    #[must_use]
    pub fn with_storage_cpu_millicores(mut self, millicores: u32) -> Self {
        self.storage_cpu_millicores = Some(millicores);
        self.storage_cpu_error = (millicores == 0)
            .then(|| format!("{ENV_STORAGE_CPU_MILLICORES} must be greater than 0"));
        self
    }

    #[must_use]
    /// Override the embedded Midge primary storage-writer lease TTL.
    pub fn with_storage_lease_ttl_seconds(mut self, seconds: u64) -> Self {
        self.storage_lease_ttl_seconds = seconds;
        self.storage_lease_ttl_error = None;
        self
    }

    #[must_use]
    /// Configure generation-ordered replacement for the embedded Midge writer.
    pub fn with_storage_writer_handoff(
        mut self,
        generation: std::num::NonZeroU64,
        transaction_drain_grace: Option<Duration>,
    ) -> Self {
        self.storage_writer_handoff = Ok(Some(StorageWriterHandoff::new(
            generation,
            transaction_drain_grace,
        )));
        self
    }
}
