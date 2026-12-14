use super::model::{
    PersistedPendingFireClaim, PersistedSchedule, SchedulePersistenceError, ScheduleStore,
    BODY_PREFIX, DEFINITION_PREFIX, DUE_INDEX_VALUE, DUE_PREFIX, PENDING_FIRE_PREFIX,
};
use crate::domain::route_grammar::parse_concrete_schedule_route;
use fitz_storage::domains::WritePolicy;
use fitz_storage::storage::domain_scan::visit_domain_marker_rows;
use fitz_storage::utils::storage_key::{self, DomainKeyspace};
use std::collections::BTreeMap;

impl ScheduleStore {
    /// Load authoritative durable schedule definitions and rebuild the full due index.
    ///
    /// # Errors
    ///
    /// Returns an error when stored schedule rows cannot be read, decoded,
    /// normalized, or durably rewritten for the current family. Only the
    /// current row generation is read; no other layout is migrated.
    pub fn load_all(
        &self,
        cf_id: u64,
        write_policy: WritePolicy,
    ) -> Result<Vec<PersistedSchedule>, String> {
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let read_tx = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadOnly)
            .map_err(|e| format!("begin_tx failed: {e:?}"))?;

        // Decode both halves of each definition on one pass. Only stale due
        // keys need to survive the scan for the atomic index replacement.
        let mut metadata = BTreeMap::new();
        let mut bodies = BTreeMap::new();
        let mut due_keys = Vec::new();
        visit_domain_marker_rows(
            &read_tx,
            DomainKeyspace::Schedule,
            |marker| [DEFINITION_PREFIX[0], BODY_PREFIX[0], DUE_PREFIX[0]].contains(&marker),
            "scan schedule rows failed",
            |key, value| {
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
                } else if suffix.starts_with(DUE_PREFIX)
                    && storage_key::split_domain_key(key, DomainKeyspace::Schedule).is_some()
                {
                    // Legacy binary keys also reach this visitor. A leading
                    // due marker alone does not establish Schedule ownership.
                    due_keys.push(key.to_vec());
                }
                Ok(())
            },
        )?;
        drop(read_tx);

        let mut schedules = Vec::with_capacity(metadata.len());
        for (route, row) in metadata {
            let (cron, delivery_mode, payload) = bodies.remove(&route).ok_or_else(|| {
                format!("missing schedule body row for persisted definition: {route}")
            })?;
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

        let mut write_tx = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|e| format!("begin schedule load tx failed: {e:?}"))?;

        Self::rewrite_due_index(&mut write_tx, due_keys, &schedules)?;

        self.commit_or_inject(write_tx, write_policy)?;
        Ok(schedules)
    }

    /// # Errors
    ///
    /// Returns an error when pending-claim rows cannot be loaded or decoded.
    pub fn load_pending_fire_claims(
        &self,
        cf_id: u64,
    ) -> Result<Vec<PersistedPendingFireClaim>, String> {
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let read_tx = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadOnly)
            .map_err(|e| format!("begin_tx failed: {e:?}"))?;

        let mut pending = Vec::new();
        visit_domain_marker_rows(
            &read_tx,
            DomainKeyspace::Schedule,
            |marker| marker == PENDING_FIRE_PREFIX[0],
            "scan schedule rows failed",
            |key, value| {
                if !Self::schedule_key_suffix(key).starts_with(PENDING_FIRE_PREFIX) {
                    return Ok(());
                }
                let invalid = |error| format!("decode pending schedule fire failed: {error}");
                let (fire_ms, route) = Self::decode_pending_fire_key(key).map_err(invalid)?;
                let (claimed_at_ms, delivery_mode, payload) =
                    Self::decode_pending_fire_value(value).map_err(invalid)?;
                pending.push(PersistedPendingFireClaim {
                    route,
                    payload,
                    delivery_mode,
                    claimed_at_ms,
                    fire_ms,
                });
                Ok(())
            },
        )?;

        pending.sort_by(|left, right| {
            (left.fire_ms, left.route.as_str()).cmp(&(right.fire_ms, right.route.as_str()))
        });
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

    fn rewrite_due_index(
        write_tx: &mut cntryl_midge::Transaction,
        due_keys: Vec<Vec<u8>>,
        schedules: &[PersistedSchedule],
    ) -> Result<(), String> {
        for key in due_keys {
            write_tx
                .delete(key)
                .map_err(|e| format!("delete stale due index failed: {e:?}"))?;
        }

        for schedule in schedules {
            let parsed = parse_concrete_schedule_route(&schedule.route)?;
            write_tx
                .put(
                    Self::encode_prefixed_timed_route_key_from_realm(
                        &parsed.realm,
                        schedule.next_fire_ms,
                        &schedule.route,
                        DUE_PREFIX,
                    ),
                    DUE_INDEX_VALUE.to_vec(),
                    None,
                )
                .map_err(|e| format!("rebuild due index failed: {e:?}"))?;
        }

        Ok(())
    }

    #[cfg(test)]
    pub fn fail_next_commit_for_tests(&self) {
        self.fail_next_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub fn stall_next_commit_for_tests(&self) {
        self.stall_next_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub fn report_unknown_after_next_applied_commit_for_tests(&self) {
        self.unknown_after_apply
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(in crate::domain::store) fn commit_or_inject(
        &self,
        txn: cntryl_midge::Transaction,
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        if self
            .fail_next_commit
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err("injected schedule store commit failure".to_string().into());
        }
        if self
            .stall_next_commit
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(SchedulePersistenceError::midge(
                "commit failed",
                cntryl_midge::MidgeError::WriteStall("runtime request queue is full".to_string()),
            ));
        }

        match txn.commit(write_policy.into()) {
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
            Err(error) => {
                if matches!(
                    error,
                    cntryl_midge::MidgeError::OutcomeUnknown(_)
                        | cntryl_midge::MidgeError::Timeout(_)
                ) {
                    self.mark_unknown_commit_outcome();
                }
                Err(SchedulePersistenceError::midge("commit failed", error))
            }
        }
    }

    #[cfg(not(test))]
    // Keep the receiver so production and test builds share one call shape; test builds
    // use the store-local receiver to inject a commit failure deterministically.
    #[allow(clippy::unused_self)]
    pub(in crate::domain::store) fn commit_or_inject(
        &self,
        txn: cntryl_midge::Transaction,
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        txn.commit(write_policy.into()).map_err(|error| {
            if matches!(
                error,
                cntryl_midge::MidgeError::OutcomeUnknown(_) | cntryl_midge::MidgeError::Timeout(_)
            ) {
                self.mark_unknown_commit_outcome();
            }
            SchedulePersistenceError::midge("commit failed", error)
        })
    }
}
