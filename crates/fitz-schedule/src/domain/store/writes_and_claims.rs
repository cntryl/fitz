use super::model::{
    ScheduleFireClaim, ScheduleInsert, ScheduleNormalization, SchedulePendingFireClaimAck,
    SchedulePersistenceError, ScheduleStore, BODY_PREFIX, DEFINITION_PREFIX, PENDING_FIRE_PREFIX,
};
use crate::domain::route_grammar::parse_concrete_schedule_route;
use fitz_storage::domains::WritePolicy;

impl ScheduleStore {
    /// # Errors
    ///
    /// Returns an error when the route cannot be parsed, any write fails, or
    /// the transaction commit fails.
    pub fn insert(
        &self,
        cf_id: u64,
        schedule: ScheduleInsert<'_>,
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        self.insert_batch(cf_id, &[schedule], write_policy)
    }

    /// Persist definitions in one transaction.
    ///
    /// The definition row is authoritative. Actors build their in-memory ready
    /// heap from it, so no due row is written.
    ///
    /// # Errors
    ///
    /// Returns an error when any route cannot be parsed, any write fails, or
    /// the transaction commit fails.
    pub fn insert_batch(
        &self,
        cf_id: u64,
        items: &[ScheduleInsert<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        if items.is_empty() {
            return Ok(());
        }
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;

        let mut txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;

        for item in items {
            let route = parse_concrete_schedule_route(item.route)?;
            Self::put_definition_metadata(
                &mut txn,
                &route,
                item.next_fire_ms,
                item.last_fire_ms,
                item.executions_total,
            )?;
            Self::put_definition_body(
                &mut txn,
                &route,
                item.cron,
                item.delivery_mode,
                item.payload,
            )?;
        }

        self.commit_or_inject(txn, write_policy)
    }

    /// Persist new timing for existing definitions in one transaction. Bodies
    /// are left alone, so the transaction does not grow with payload size.
    ///
    /// # Errors
    ///
    /// Returns an error when any write or the transaction commit fails.
    pub fn normalize_batch(
        &self,
        cf_id: u64,
        items: &[ScheduleNormalization],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let mut txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;
        for item in items {
            Self::put_definition_metadata(
                &mut txn,
                &parse_concrete_schedule_route(&item.route)?,
                item.next_fire_ms,
                item.last_fire_ms,
                item.executions_total,
            )?;
        }
        self.commit_or_inject(txn, write_policy)
    }

    /// # Errors
    ///
    /// Returns an error when any claimed route cannot be parsed, any write
    /// fails, or the transaction commit fails.
    pub fn claim_due_batch(
        &self,
        cf_id: u64,
        items: &[ScheduleFireClaim<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        if items.is_empty() {
            return Ok(());
        }
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;

        let mut txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;

        for item in items {
            let route = parse_concrete_schedule_route(item.route)?;
            Self::put_definition_metadata(
                &mut txn,
                &route,
                item.next_fire_ms,
                item.last_fire_ms,
                item.executions_total,
            )?;
            txn.put(
                Self::encode_timed_route_key(item.previous_fire_ms, &route, PENDING_FIRE_PREFIX),
                Self::encode_pending_fire_value(
                    item.payload,
                    item.claimed_at_ms,
                    item.delivery_mode,
                ),
                None,
            )
            .map_err(|error| SchedulePersistenceError::midge("put pending fire failed", error))?;
        }

        self.commit_or_inject(txn, write_policy)
    }

    /// # Errors
    ///
    /// Returns an error when any pending-claim route cannot be parsed, any
    /// write fails, or the transaction commit fails.
    pub fn ack_pending_fire_claims(
        &self,
        cf_id: u64,
        items: &[SchedulePendingFireClaimAck<'_>],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        if items.is_empty() {
            return Ok(());
        }
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;

        let mut txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;

        for item in items {
            let route = parse_concrete_schedule_route(item.route)?;
            txn.delete(Self::encode_timed_route_key(
                item.fire_ms,
                &route,
                PENDING_FIRE_PREFIX,
            ))
            .map_err(|e| format!("delete pending fire failed: {e:?}"))?;

            if let Some(definition) = &item.definition {
                Self::put_definition_metadata(
                    &mut txn,
                    &route,
                    definition.next_fire_ms,
                    Some(item.acknowledged_at_ms),
                    definition.executions_total,
                )
                .map_err(|error| {
                    format!("update schedule acknowledgement state failed: {error}")
                })?;
            }
        }

        self.commit_or_inject(txn, write_policy)
    }

    /// Delete a definition together with its claims at `pending_fire_ms`.
    ///
    /// # Errors
    ///
    /// Returns an error when the route cannot be parsed or the delete/commit
    /// operation fails.
    pub fn delete_current(
        &self,
        cf_id: u64,
        route: &str,
        pending_fire_ms: &[u64],
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        let route = parse_concrete_schedule_route(route)?;
        let cf_id_u32 = Self::u64_to_u32_saturating(cf_id)?;
        let mut txn = self
            .db
            .begin_tx(cf_id_u32, cntryl_midge::TransactionMode::ReadWrite)
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;

        txn.delete(Self::encode_route_key(&route, DEFINITION_PREFIX))
            .map_err(|e| format!("delete schedule definition failed: {e:?}"))?;
        txn.delete(Self::encode_route_key(&route, BODY_PREFIX))
            .map_err(|e| format!("delete schedule body failed: {e:?}"))?;
        for fire_ms in pending_fire_ms {
            txn.delete(Self::encode_timed_route_key(
                *fire_ms,
                &route,
                PENDING_FIRE_PREFIX,
            ))
            .map_err(|e| format!("delete schedule pending fire failed: {e:?}"))?;
        }

        self.commit_or_inject(txn, write_policy)
    }
}
