use super::{
    DEFAULT_DRAIN_CLOSE_REASON, DEFAULT_DRAIN_GRACE_SECONDS, DEFAULT_KV_IDLE_TRANSACTION_TTL_SECS,
    DEFAULT_MAX_MESSAGE_BYTES, DEFAULT_QUEUE_LOSS_WINDOW_MS, DEFAULT_STORAGE_LEASE_TTL_SECS,
    ENV_DRAIN_CLOSE_REASON, ENV_DRAIN_GRACE_SECONDS, ENV_KV_IDLE_TRANSACTION_TTL_SECS,
    ENV_MAX_MESSAGE_BYTES, ENV_QUEUE_LOSS_WINDOW_MS, ENV_SCHEDULE_PRELOAD_TIMEOUT_SECS,
    ENV_STORAGE_LEASE_TTL_SECS,
};

pub(super) fn env_non_empty(key: &str) -> Option<String> {
    crate::process_env::var(key)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Returns `default` when `key` is absent or does not parse.
pub(super) fn parsed_env_or<T: std::str::FromStr>(key: &str, default: T) -> T {
    crate::process_env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

pub(super) fn required_env(key: &str) -> Result<String, String> {
    env_non_empty(key).ok_or_else(|| format!("cloud storage requires {key}"))
}

pub(super) fn required_region() -> Result<String, String> {
    env_non_empty("FITZ_STORAGE_REGION")
        .or_else(|| env_non_empty("AWS_REGION"))
        .or_else(|| env_non_empty("AWS_DEFAULT_REGION"))
        .ok_or_else(|| "aws-s3 storage requires FITZ_STORAGE_REGION or AWS_REGION".to_string())
}

pub(super) fn env_bool(key: &str, default: bool) -> Result<bool, String> {
    match env_non_empty(key) {
        Some(value) => value
            .parse::<bool>()
            .map_err(|_| format!("{key} must be true or false")),
        None => Ok(default),
    }
}

pub(super) fn drain_grace_seconds_from_env() -> (u64, Option<String>) {
    positive_u64_from_env(
        ENV_DRAIN_GRACE_SECONDS,
        DEFAULT_DRAIN_GRACE_SECONDS,
        "second count",
    )
}

pub(super) fn queue_loss_window_ms_from_env() -> (u64, Option<String>) {
    positive_u64_from_env(
        ENV_QUEUE_LOSS_WINDOW_MS,
        DEFAULT_QUEUE_LOSS_WINDOW_MS,
        "millisecond count",
    )
}

pub(super) fn queue_max_attempts_from_env() -> (Option<std::num::NonZeroU32>, Option<String>) {
    optional_positive_u32_from_env(super::ENV_QUEUE_MAX_ATTEMPTS)
}

pub(super) fn queue_retention_from_env() -> (
    crate::domains::queue::retention::QueueRetention,
    Option<String>,
) {
    let (message, message_error) = optional_positive_u32_from_env("FITZ_QUEUE_MESSAGE_TTL");
    let (dlq, dlq_error) = optional_positive_u32_from_env("FITZ_QUEUE_DLQ_TTL");
    (
        crate::domains::queue::retention::QueueRetention::from_days(message, dlq),
        message_error.or(dlq_error),
    )
}

fn optional_positive_u32_from_env(key: &str) -> (Option<std::num::NonZeroU32>, Option<String>) {
    let invalid = || {
        Some(format!(
            "{key} must be an integer between 1 and {}",
            u32::MAX
        ))
    };
    let value = match crate::process_env::var(key) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return (None, None),
        Err(std::env::VarError::NotUnicode(_)) => return (None, invalid()),
    };
    match value.trim().parse::<std::num::NonZeroU32>() {
        Ok(limit) => (Some(limit), None),
        Err(_) => (None, invalid()),
    }
}

fn positive_u64_from_env(key: &str, default: u64, unit_noun: &str) -> (u64, Option<String>) {
    let Some(value) = env_non_empty(key) else {
        return (default, None);
    };

    match value.parse::<u64>() {
        Ok(0) => (0, Some(format!("{key} must be greater than 0"))),
        Ok(value) => (value, None),
        Err(_) => (
            0,
            Some(format!("{key} must be an unsigned integer {unit_noun}")),
        ),
    }
}

pub(super) fn kv_idle_transaction_ttl_seconds_from_env() -> (u64, Option<String>) {
    let Some(value) = env_non_empty(ENV_KV_IDLE_TRANSACTION_TTL_SECS) else {
        return (DEFAULT_KV_IDLE_TRANSACTION_TTL_SECS, None);
    };

    match value.parse::<u64>() {
        Ok(0) => (
            0,
            Some(format!(
                "{ENV_KV_IDLE_TRANSACTION_TTL_SECS} must be greater than 0"
            )),
        ),
        Ok(seconds) => (seconds, None),
        Err(_) => (
            0,
            Some(format!(
                "{ENV_KV_IDLE_TRANSACTION_TTL_SECS} must be an unsigned integer second count"
            )),
        ),
    }
}

pub(super) fn schedule_preload_timeout_seconds_from_env() -> (u64, Option<String>) {
    positive_u64_from_env(
        ENV_SCHEDULE_PRELOAD_TIMEOUT_SECS,
        crate::domains::schedule::DEFAULT_SCHEDULE_PRELOAD_TIMEOUT.as_secs(),
        "second count",
    )
}

pub(super) fn storage_lease_ttl_seconds_from_env() -> (u64, Option<String>) {
    positive_u64_from_env(
        ENV_STORAGE_LEASE_TTL_SECS,
        DEFAULT_STORAGE_LEASE_TTL_SECS,
        "second count",
    )
}

pub(super) fn drain_close_reason_from_env() -> String {
    env_non_empty(ENV_DRAIN_CLOSE_REASON).unwrap_or_else(|| DEFAULT_DRAIN_CLOSE_REASON.to_string())
}

const DEFAULT_MAX_CONNECTIONS: usize = 10_000;
const DEFAULT_MAX_PENDING_CONNECTS: usize = 256;

fn usize_from_env(key: &str, default: usize) -> (usize, Option<String>) {
    let error = || Some(format!("{key} must be a positive integer"));
    match crate::process_env::var(key) {
        Ok(value) => value
            .parse::<usize>()
            .map_or_else(|_| (default, error()), |value| (value, None)),
        Err(std::env::VarError::NotPresent) => (default, None),
        Err(std::env::VarError::NotUnicode(_)) => (default, error()),
    }
}

pub(super) fn max_connections_from_env() -> (usize, Option<String>) {
    usize_from_env("FITZ_MAX_CONNECTIONS", DEFAULT_MAX_CONNECTIONS)
}

pub(super) fn max_pending_connects_from_env(max_connections: usize) -> (usize, Option<String>) {
    usize_from_env(
        "FITZ_MAX_PENDING_CONNECTS",
        max_connections.min(DEFAULT_MAX_PENDING_CONNECTS),
    )
}

pub(super) fn max_frame_size_from_env() -> usize {
    crate::process_env::var(ENV_MAX_MESSAGE_BYTES)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MAX_MESSAGE_BYTES)
}
