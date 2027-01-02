use bytes::Bytes;
use std::sync::Arc;

use fitz_storage::domains::WritePolicy;

use crate::domain::protocol::ScheduleDeliveryMode;

pub(super) const DEFINITION_VALUE_VERSION_V3: u8 = 3;
pub(super) const BODY_VALUE_VERSION_V2: u8 = 2;
pub(super) const PENDING_FIRE_VALUE_VERSION_V3: u8 = 3;
pub(super) const DEFINITION_PREFIX: &[u8] = &[0x01];
pub(super) const BODY_PREFIX: &[u8] = &[0x02];
// 0x03 was the marker of a derived due index. Nothing writes or reads it.
pub(super) const PENDING_FIRE_PREFIX: &[u8] = &[0x04];

#[derive(Clone, Copy)]
pub struct ScheduleInsert<'a> {
    pub route: &'a str,
    pub cron: &'a str,
    pub delivery_mode: ScheduleDeliveryMode,
    pub payload: &'a Bytes,
    pub next_fire_ms: u64,
    pub last_fire_ms: Option<u64>,
    pub executions_total: u64,
}

pub struct ScheduleFireClaim<'a> {
    pub route: &'a str,
    pub cron: &'a str,
    pub payload: &'a Bytes,
    pub delivery_mode: ScheduleDeliveryMode,
    pub claimed_at_ms: u64,
    pub next_fire_ms: u64,
    pub previous_fire_ms: u64,
    pub last_fire_ms: Option<u64>,
    pub executions_total: u64,
}

pub struct SchedulePendingFireClaimAck<'a> {
    pub route: &'a str,
    pub fire_ms: u64,
    pub acknowledged_at_ms: u64,
    pub definition: Option<ScheduleAckDefinition<'a>>,
}

pub struct ScheduleAckDefinition<'a> {
    pub next_fire_ms: u64,
    pub cron: &'a str,
    pub payload: &'a Bytes,
    pub executions_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedSchedule {
    pub route: String,
    pub cron: String,
    pub delivery_mode: ScheduleDeliveryMode,
    pub payload: Bytes,
    pub next_fire_ms: u64,
    pub last_fire_ms: Option<u64>,
    pub executions_total: u64,
}

/// A definition whose body row is missing. Its cron expression and payload were
/// in that row, so the schedule cannot be restored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DamagedDefinition {
    pub route: String,
    pub next_fire_ms: u64,
    pub last_fire_ms: Option<u64>,
    pub executions_total: u64,
}

/// New timing for a definition that startup moves past missed occurrences.
pub struct ScheduleNormalization {
    pub route: String,
    pub next_fire_ms: u64,
    pub last_fire_ms: Option<u64>,
    pub executions_total: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedPendingFireClaim {
    pub route: Arc<str>,
    pub payload: Bytes,
    pub delivery_mode: ScheduleDeliveryMode,
    pub claimed_at_ms: u64,
    pub fire_ms: u64,
}

#[cfg(test)]
pub(super) type DelayedCommit = Box<dyn FnOnce() -> cntryl_midge::MidgeResult<()> + Send>;

#[derive(Clone)]
pub struct ScheduleStore {
    pub(super) db: fitz_storage::storage::FitzStorageEngine,
    pub(super) unknown_commit_generation: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// How long storage may hold a commit until it has room for it.
    pub(super) room_wait: std::time::Duration,
    /// When storage last refused a commit for lack of room, unless it took one
    /// since. All families share it, as they share storage and worker threads.
    pub(super) no_room_since: std::sync::Arc<std::sync::Mutex<Option<std::time::Instant>>>,
    #[cfg(test)]
    pub(super) commits_until_failure: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    pub(super) refuse_next_commit:
        std::sync::Arc<std::sync::Mutex<Option<cntryl_midge::MidgeError>>>,
    #[cfg(test)]
    pub(super) unknown_after_apply: std::sync::Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    pub(super) fail_next_load: std::sync::Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    pub(super) commits_to_delay: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    pub(super) delayed_commits: std::sync::Arc<std::sync::Mutex<Vec<DelayedCommit>>>,
}

#[derive(Debug)]
pub struct SchedulePersistenceError {
    operation: &'static str,
    source: Option<Box<cntryl_midge::MidgeError>>,
    detail: Option<String>,
}

impl SchedulePersistenceError {
    pub(crate) fn midge(operation: &'static str, source: cntryl_midge::MidgeError) -> Self {
        Self {
            operation,
            source: Some(Box::new(source)),
            detail: None,
        }
    }

    /// Whether storage had no room for a write of this size, either ever or right
    /// now. It stored nothing, and a smaller transaction may still fit.
    #[must_use]
    pub fn is_refused_for_size(&self) -> bool {
        use cntryl_midge::MidgeError;
        matches!(
            self.source.as_deref(),
            Some(MidgeError::ResourceLimit(_) | MidgeError::NoSpace(_))
        )
    }

    /// Whether storage had no memory for the write. A full disk is not meant.
    #[must_use]
    pub fn is_out_of_memory(&self) -> bool {
        use cntryl_midge::MidgeError;
        matches!(
            self.source.as_deref(),
            Some(MidgeError::WriteStall(_) | MidgeError::ResourceLimit(_))
        )
    }

    /// Whether storage refused the write now, but may have room for it later.
    pub(super) fn is_out_of_room(&self) -> bool {
        self.is_out_of_memory() && !self.exceeds_transaction_limit()
    }

    /// Whether the write is larger than storage ever accepts in one transaction.
    #[must_use]
    pub fn exceeds_transaction_limit(&self) -> bool {
        self.source
            .as_deref()
            .is_some_and(fitz_storage::storage::write_admission::is_transaction_size_rejection)
    }

    fn classified_message(&self) -> String {
        if self.exceeds_transaction_limit() {
            // Without a category this is a bad request: nothing was stored, and
            // the same write can never succeed.
            return format!("larger than storage accepts in one transaction: {self}");
        }
        let category = if matches!(
            self.source.as_deref(),
            Some(cntryl_midge::MidgeError::Timeout(_))
        ) {
            "SCHEDULE_TIMEOUT:"
        } else {
            "SCHEDULE_BACKEND:"
        };
        format!("{category} {self}")
    }
}

impl std::fmt::Display for SchedulePersistenceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(source) = &self.source {
            return write!(formatter, "{}: {source:?}", self.operation);
        }
        formatter.write_str(self.detail.as_deref().unwrap_or(self.operation))
    }
}

impl std::error::Error for SchedulePersistenceError {}

impl From<String> for SchedulePersistenceError {
    fn from(detail: String) -> Self {
        Self {
            operation: "schedule persistence failed",
            source: None,
            detail: Some(detail),
        }
    }
}

impl From<SchedulePersistenceError> for String {
    fn from(error: SchedulePersistenceError) -> Self {
        error.classified_message()
    }
}

/// Narrow persistence boundary used by schedule claim and acknowledgement policy.
///
/// Success follows the supplied write policy. An error does not generally prove
/// that no durable effect occurred; callers retain recovery state and retry only
/// the explicitly classified admission failure.
pub trait SchedulePersistence {
    /// # Errors
    ///
    /// Returns an error when the claim batch cannot be committed.
    fn persist_claims(
        &self,
        family_id: u64,
        claims: &[ScheduleFireClaim<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError>;

    /// # Errors
    ///
    /// Returns an error when the acknowledgement batch cannot be committed.
    fn acknowledge_claims(
        &self,
        family_id: u64,
        claims: &[SchedulePendingFireClaimAck<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError>;
}

impl SchedulePersistence for ScheduleStore {
    fn persist_claims(
        &self,
        family_id: u64,
        claims: &[ScheduleFireClaim<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        self.claim_due_batch(family_id, claims, write_policy)
    }

    fn acknowledge_claims(
        &self,
        family_id: u64,
        claims: &[SchedulePendingFireClaimAck<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        self.ack_pending_fire_claims(family_id, claims, write_policy)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct DecodedDefinitionRow {
    pub(super) next_fire_ms: u64,
    pub(super) last_fire_ms: Option<u64>,
    pub(super) executions_total: u64,
}
