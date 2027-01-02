use super::model::{
    DamagedDefinition, PersistedPendingFireClaim, PersistedSchedule, SchedulePersistenceError,
    ScheduleStore, BODY_PREFIX, DEFINITION_PREFIX, PENDING_FIRE_PREFIX,
};
use fitz_storage::domains::WritePolicy;
use fitz_storage::storage::domain_scan::visit_domain_marker_rows;
use fitz_storage::storage::write_admission::is_commit_refusal;
use fitz_storage::utils::storage_key::DomainKeyspace;
use std::collections::BTreeMap;

const SCAN_CONTEXT: &str = "scan schedule rows failed";

/// Collect rows from one scan, and name the setting to change when storage has
/// too little memory for it.
fn read_schedule_rows<T: Default>(
    transaction: &impl cntryl_midge::TransactionApi,
    include_marker: impl Fn(u8) -> bool,
    mut visit: impl FnMut(&mut T, &[u8], &[u8]) -> Result<(), String>,
) -> Result<T, SchedulePersistenceError> {
    let mut rows = T::default();
    visit_domain_marker_rows(
        transaction,
        DomainKeyspace::Schedule,
        include_marker,
        SCAN_CONTEXT,
        |key, value| visit(&mut rows, key, value),
    )
    .map_err(|error| {
        // The scanner prefixes storage errors only. A malformed row can mention
        // a limit too.
        if error
            .strip_prefix(SCAN_CONTEXT)
            .is_some_and(|reason| reason.starts_with(": Resource limit: "))
        {
            format!(
                "{error}. Storage needs more memory to read the stored schedules: set \
                 FITZ_STORAGE_MEMORY_BUDGET_MIB to a larger value and start again"
            )
        } else {
            error
        }
    })?;
    Ok(rows)
}

impl ScheduleStore {
    /// Load a family's definitions, and set those without a body aside.
    ///
    /// # Errors
    ///
    /// Returns an error when stored schedule rows cannot be read or decoded.
    pub(super) fn load_and_find_damage(
        &self,
        cf_id: u64,
    ) -> Result<(Vec<PersistedSchedule>, Vec<DamagedDefinition>), SchedulePersistenceError> {
        #[cfg(test)]
        if self
            .fail_next_load
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err("injected schedule store load failure".to_string().into());
        }

        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let read_tx = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadOnly)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;

        // Decode both halves of each definition on one pass.
        let (metadata, mut bodies) = read_schedule_rows(
            &read_tx,
            |marker| [DEFINITION_PREFIX[0], BODY_PREFIX[0]].contains(&marker),
            |(metadata, bodies): &mut (BTreeMap<_, _>, BTreeMap<_, _>), key, value| {
                let suffix = Self::schedule_key_suffix(key);
                if suffix.starts_with(DEFINITION_PREFIX) {
                    let invalid =
                        |error| format!("decode persisted schedule definition failed: {error}");
                    let route = Self::decode_definition_key(key).map_err(invalid)?;
                    metadata.insert(
                        route,
                        Self::decode_definition_value(value).map_err(invalid)?,
                    );
                } else if suffix.starts_with(BODY_PREFIX) {
                    let invalid = |error| format!("decode persisted schedule body failed: {error}");
                    let route = Self::decode_body_key(key).map_err(invalid)?;
                    bodies.insert(
                        route,
                        Self::decode_definition_body_value(value).map_err(invalid)?,
                    );
                }
                Ok(())
            },
        )?;
        drop(read_tx);

        let mut schedules = Vec::with_capacity(metadata.len());
        let mut damaged = Vec::new();
        for (route, row) in metadata {
            let Some((cron, delivery_mode, payload)) = bodies.remove(&route) else {
                damaged.push(DamagedDefinition {
                    route,
                    next_fire_ms: row.next_fire_ms,
                    last_fire_ms: row.last_fire_ms,
                    executions_total: row.executions_total,
                });
                continue;
            };
            schedules.push(PersistedSchedule {
                route,
                cron,
                delivery_mode,
                payload,
                next_fire_ms: row.next_fire_ms,
                last_fire_ms: row.last_fire_ms,
                executions_total: row.executions_total,
            });
        }

        Ok((schedules, damaged))
    }

    /// Return once every commit already submitted for this family has applied
    /// or been rejected, so that the next read is authoritative.
    ///
    /// # Errors
    ///
    /// Returns an error when storage cannot tell. Earlier commits may then
    /// still be waiting.
    pub fn settle_commits(&self, cf_id: u64) -> Result<(), SchedulePersistenceError> {
        let family = Self::u64_to_u32_saturating(cf_id)?;
        let db = self.db.clone();
        self.submit_or_inject(move || db.settle_commits(family))
    }

    /// # Errors
    ///
    /// Returns an error when pending-claim rows cannot be loaded or decoded.
    pub fn load_pending_fire_claims(
        &self,
        cf_id: u64,
    ) -> Result<Vec<PersistedPendingFireClaim>, SchedulePersistenceError> {
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let read_tx = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadOnly)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;

        let mut pending = read_schedule_rows(
            &read_tx,
            |marker| marker == PENDING_FIRE_PREFIX[0],
            |pending: &mut Vec<_>, key, value| {
                if !Self::schedule_key_suffix(key).starts_with(PENDING_FIRE_PREFIX) {
                    return Ok(());
                }
                let invalid = |error| format!("decode pending schedule fire failed: {error}");
                let (fire_ms, route) = Self::decode_pending_fire_key(key).map_err(invalid)?;
                let (claimed_at_ms, delivery_mode, payload) =
                    Self::decode_pending_fire_value(value).map_err(invalid)?;
                pending.push(PersistedPendingFireClaim {
                    route: route.into(),
                    payload,
                    delivery_mode,
                    claimed_at_ms,
                    fire_ms,
                });
                Ok(())
            },
        )?;

        pending
            .sort_by(|left, right| (left.fire_ms, &left.route).cmp(&(right.fire_ms, &right.route)));
        Ok(pending)
    }

    /// # Errors
    ///
    /// Returns an error when the family id is invalid, opening the family
    /// transaction fails, or committing with the caller-selected write options fails.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub(crate) fn sync_family(&self, cf_id: u64, write_policy: WritePolicy) -> Result<(), String> {
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|e| format!("begin schedule commit tx failed: {e:?}"))?;
        txn.commit(write_policy.into())
            .map(drop)
            .map_err(|e| format!("commit schedule column family failed: {e:?}"))
    }

    /// # Errors
    ///
    /// Returns an error when deleting any pending fire-claim row or committing
    /// the transaction fails.
    pub fn delete_pending_fire_claims(
        &self,
        cf_id: u64,
        items: &[(u64, String)],
        write_policy: WritePolicy,
    ) -> Result<(), String> {
        if items.is_empty() {
            return Ok(());
        }

        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let mut txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|e| format!("begin_tx failed: {e:?}"))?;

        for (fire_ms, route) in items {
            txn.delete(Self::encode_pending_fire_key(*fire_ms, route))
                .map_err(|e| format!("delete pending fire failed: {e:?}"))?;
        }

        Ok(self.commit_or_inject(txn, write_policy)?)
    }

    pub(in crate::domain::store) fn u64_to_u32_saturating(value: u64) -> Result<u32, String> {
        u32::try_from(value).map_err(|_| format!("column family id {value} exceeds u32"))
    }

    #[cfg(test)]
    pub fn fail_next_commit_for_tests(&self) {
        self.fail_commit_after_for_tests(0);
    }

    /// Let `successes` commits pass, and fail the one after them.
    #[cfg(test)]
    pub fn fail_commit_after_for_tests(&self, successes: usize) {
        self.commits_until_failure
            .store(successes + 1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Refuse the next commit with `error`, without storing anything.
    #[cfg(test)]
    pub(crate) fn refuse_next_commit_for_tests(&self, error: cntryl_midge::MidgeError) {
        *self.refuse_next_commit.lock().expect("commit refusal") = Some(error);
    }

    #[cfg(test)]
    pub fn report_unknown_after_next_applied_commit_for_tests(&self) {
        self.unknown_after_apply
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Let the next `count` commits time out while they wait in the engine's
    /// queue. They apply, in order, before the first commit after them.
    #[cfg(test)]
    pub fn delay_next_commits_for_tests(&self, count: usize) {
        self.commits_to_delay
            .store(count, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn apply_delayed_commits_for_tests(&self) {
        let delayed = std::mem::take(&mut *self.delayed_commits.lock().expect("delayed commits"));
        for submit in delayed {
            submit().expect("apply delayed commit");
        }
    }

    #[cfg(test)]
    pub fn fail_next_load_for_tests(&self) {
        self.fail_next_load
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Storage keeps the commit for up to `room_wait` if it has no room, and
    /// then refuses it without storing anything. Commits soon after a refusal
    /// do not wait.
    pub(in crate::domain::store) fn commit_or_inject(
        &self,
        txn: cntryl_midge::Transaction,
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        let room_wait = self.next_room_wait();
        let options =
            cntryl_midge::WriteOptions::from(write_policy).with_admission_timeout(room_wait);
        let outcome = self.submit_or_inject(move || txn.commit(options).map(drop));
        self.note_room(room_wait, &outcome);
        outcome
    }

    #[cfg(test)]
    fn submit_or_inject(
        &self,
        submit: impl FnOnce() -> cntryl_midge::MidgeResult<()> + Send + 'static,
    ) -> Result<(), SchedulePersistenceError> {
        let commits_left = self.commits_until_failure.try_update(
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
            |count| count.checked_sub(1),
        );
        if commits_left == Ok(1) {
            return Err("injected schedule store commit failure".to_string().into());
        }
        if let Some(error) = self
            .refuse_next_commit
            .lock()
            .expect("commit refusal")
            .take()
        {
            return Err(self.commit_failed(error));
        }

        if self
            .commits_to_delay
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |count| count.checked_sub(1),
            )
            .is_ok()
        {
            self.delayed_commits
                .lock()
                .expect("delayed commits")
                .push(Box::new(submit));
            self.mark_unknown_commit_outcome();
            return Err(SchedulePersistenceError::midge(
                "commit failed",
                cntryl_midge::MidgeError::OutcomeUnknown("injected response timeout".into()),
            ));
        }
        self.apply_delayed_commits_for_tests();

        match submit() {
            Ok(()) => {
                if self
                    .unknown_after_apply
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    self.mark_unknown_commit_outcome();
                    Err(SchedulePersistenceError::midge(
                        "commit response lost after apply",
                        cntryl_midge::MidgeError::OutcomeUnknown("injected applied commit".into()),
                    ))
                } else {
                    Ok(())
                }
            }
            Err(error) => Err(self.commit_failed(error)),
        }
    }

    #[cfg(not(test))]
    fn submit_or_inject(
        &self,
        submit: impl FnOnce() -> cntryl_midge::MidgeResult<()>,
    ) -> Result<(), SchedulePersistenceError> {
        submit().map_err(|error| self.commit_failed(error))
    }

    /// Unless storage refused the commit, it can still apply it, so the family
    /// has to load its rows again.
    fn commit_failed(&self, error: cntryl_midge::MidgeError) -> SchedulePersistenceError {
        if !is_commit_refusal(&error) {
            self.mark_unknown_commit_outcome();
        }
        SchedulePersistenceError::midge("commit failed", error)
    }
}
