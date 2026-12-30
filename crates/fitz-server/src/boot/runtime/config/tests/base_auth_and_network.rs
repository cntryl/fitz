use super::*;
pub(super) use crate::prelude;
use crate::process_env::fixture;
pub(super) use serial_test::serial;

fn with_env<T>(keys: &[&str], values: &[(&str, &str)], test: impl FnOnce() -> T) -> T {
    let _restore = fixture::scope();
    for key in keys {
        fixture::remove(key);
    }
    for (key, value) in values {
        fixture::set(key, value);
    }
    test()
}

pub(super) fn with_config_env<T>(values: &[(&str, &str)], test: impl FnOnce() -> T) -> T {
    // BootConfig defaults read transport, authorization, domain limits, and storage
    // together, even when validation later targets one of those concerns.
    let keys = [
        "FITZ_AUTH_REQUIRED",
        "FITZ_JWT_AUDIENCE",
        "FITZ_JWT_AUDIENCES",
        "FITZ_JWT_JWKS_MAP",
        "FITZ_JWT_HMAC_SECRET",
        "FITZ_JWT_ALLOW_INSECURE_HTTP",
        "FITZ_ROUTE_FAMILIES",
        "FITZ_ROUTE_FAMILY_MAP",
        "FITZ_ROUTE_FAMILY_CLAIM",
        "FITZ_AUTH_CUSTOM_CLAIM",
        "FITZ_AUTH_ROLE_CLAIM",
        "FITZ_AUTH_ORG_CLAIM",
        "FITZ_AUTH_PERMISSIONS_CLAIM",
        "FITZ_AUTH_ALLOW_JWT_ROUTE_FAMILY",
        "FITZ_ASSUME_EXTERNAL_TLS",
        "FITZ_ASSUME_LOCAL_LOOPBACK_EDGE",
        "FITZ_HTTP_PORT",
        "FITZ_TCP_PORT",
        "FITZ_TCP_ENABLED",
        "FITZ_MAX_CONNECTIONS",
        "FITZ_MAX_PENDING_CONNECTS",
        "FITZ_BIND_ADDR",
        "FITZ_METRICS_BIND_ADDR",
        "FITZ_METRICS_PORT",
        ENV_MAX_MESSAGE_KIB,
        "FITZ_WS_ALLOWED_ORIGINS",
        "FITZ_ADMIN_AUTH_MODE",
        "FITZ_ROOT_PASSWORD",
        "FITZ_ADMIN_COOKIE_SECURE",
        "FITZ_ADMIN_PUBLIC_ORIGIN",
        ENV_QUEUE_WRITE_POLICY,
        ENV_QUEUE_LOSS_WINDOW_MS,
        "FITZ_QUEUE_MAX_ATTEMPTS",
        "FITZ_QUEUE_MESSAGE_TTL_DAYS",
        "FITZ_QUEUE_DLQ_TTL_DAYS",
        ENV_KV_IDLE_TRANSACTION_TTL_SECS,
        ENV_SCHEDULE_PRELOAD_TIMEOUT_SECS,
        ENV_DRAIN_GRACE_SECS,
        ENV_DRAIN_CLOSE_REASON,
        "FITZ_STORAGE_MODE",
        "FITZ_STORAGE_PROVIDER",
        "FITZ_STORAGE_BUCKET",
        "FITZ_STORAGE_CONTAINER",
        "FITZ_STORAGE_PREFIX",
        "FITZ_STORAGE_CACHE_PATH",
        "FITZ_STORAGE_PATH",
        "FITZ_STORAGE_ENDPOINT",
        "FITZ_STORAGE_REGION",
        "FITZ_STORAGE_FORCE_PATH_STYLE",
        "FITZ_STORAGE_NAMESPACE",
        "FITZ_STORAGE_ACCOUNT",
        "FITZ_STORAGE_CLOUD_DURABILITY",
        "FITZ_STORAGE_LEASE_TTL_SECS",
        "FITZ_STORAGE_WRITER_GENERATION",
        "FITZ_STORAGE_WRITER_DRAIN_GRACE_MS",
        "FITZ_STORAGE_MEMTABLE_MIB",
        "FITZ_STORAGE_MEMORY_BUDGET_MIB",
        "FITZ_STORAGE_CLOUD_WAL_RECOVERY_MEMORY_MIB",
        "FITZ_STREAM_STORAGE_LAYOUT",
        "FITZ_STREAM_MAX_SUBSCRIPTIONS_PER_SESSION",
        "FITZ_STREAM_SUBSCRIPTION_BUDGET_MIB",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AZURE_STORAGE_ACCOUNT_NAME",
        "AZURE_STORAGE_ACCOUNT_KEY",
        "AZURE_STORAGE_CONNECTION_STRING",
        "AZURE_STORAGE_SAS_TOKEN",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_CLOUD_PROJECT",
        "GCS_HMAC_ACCESS_ID",
        "GCS_HMAC_SECRET",
    ];
    with_env(&keys, values, test)
}

pub(super) fn cloud_config(config: &BootConfig) -> &CloudStorageConfig {
    match &config.storage_mode {
        StorageMode::CloudBacked(cloud) => cloud.as_ref(),
        other => panic!("expected cloud storage mode, got {other:?}"),
    }
}
pub(super) fn auth_ready_config() -> BootConfig {
    BootConfig::new()
        .with_auth_config(crate::auth::AuthConfig::hmac("test-secret-key", "fitz"))
        .with_route_family_resolver(crate::auth::RouteFamilyResolverConfig::from_mappings(
            "tid",
            [("acme", 1)],
        ))
}

mod authentication;
mod network;
mod startup;
