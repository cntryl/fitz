//! The emulator that the environment selects for the recovery tests.

use crate::testkit::sqrzl::Sqrzl;

pub(super) fn sqrzl() -> Sqrzl {
    Sqrzl {
        endpoint: sqrzl_endpoint().to_string(),
        access_key: sqrzl_access_key().to_string(),
        secret_key: sqrzl_secret_key().to_string(),
    }
}

pub(super) fn sqrzl_s3_provider(bucket: &str) -> cntryl_midge::CloudProviderConfig {
    cntryl_midge::CloudProviderConfig::s3_compatible_static(
        bucket,
        sqrzl_endpoint(),
        sqrzl_access_key(),
        sqrzl_secret_key(),
    )
}

pub(super) fn sqrzl_azure_provider(container: &str) -> cntryl_midge::CloudProviderConfig {
    cntryl_midge::CloudProviderConfig::azure_blob_shared_key(
        sqrzl_access_key(),
        container,
        sqrzl_secret_key(),
    )
    .with_endpoint(sqrzl_endpoint())
    .expect("Azure Blob supports endpoint overrides")
}

pub(super) fn sqrzl_gcs_provider(bucket: &str) -> cntryl_midge::CloudProviderConfig {
    cntryl_midge::CloudProviderConfig::gcs_hmac(bucket, sqrzl_access_key(), sqrzl_secret_key())
        .with_gcs_project_id("sqrzl")
        .and_then(|provider| provider.with_endpoint(sqrzl_endpoint()))
        .expect("GCS supports project and endpoint overrides")
}

fn sqrzl_endpoint() -> &'static str {
    static ENDPOINT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ENDPOINT
        .get_or_init(|| {
            std::env::var("FITZ_TEST_SQRZL_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:9000".to_string())
        })
        .as_str()
}
fn sqrzl_access_key() -> &'static str {
    static ACCESS_KEY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ACCESS_KEY
        .get_or_init(|| sqrzl_env("SQRZL_ACCESS_KEY_ID").unwrap_or_else(|| "admin".to_string()))
        .as_str()
}

fn sqrzl_secret_key() -> &'static str {
    static SECRET_KEY: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    SECRET_KEY
        .get_or_init(|| {
            sqrzl_env("SQRZL_SECRET_ACCESS_KEY").unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
        })
        .as_str()
}

pub(super) fn sqrzl_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}
