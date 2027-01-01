//! Finding and removing definitions that lost their body row.
//!
//! The body row holds the cron expression and the payload, so such a definition
//! can neither run nor be restored. Startup refuses to load it, and an operator
//! removes it with `fitz repair-schedules`.

use super::model::{
    DamagedDefinition, PersistedSchedule, SchedulePersistenceError, ScheduleStore, BODY_PREFIX,
    DEFINITION_PREFIX,
};
use crate::domain::route_grammar::parse_concrete_schedule_route;
use fitz_core::runtime::routing::RouteFamily;
use fitz_storage::domains::WritePolicy;

impl ScheduleStore {
    /// Load authoritative durable schedule definitions without writing.
    ///
    /// # Errors
    ///
    /// Returns an error when stored schedule rows cannot be read or decoded
    /// for the current family, or when a definition has no body. Only the
    /// current row generation is read; no other layout is migrated.
    pub fn load_all(&self, cf_id: u64) -> Result<Vec<PersistedSchedule>, SchedulePersistenceError> {
        let (loaded, damaged) = self.load_and_find_damage(cf_id)?;
        let Some(first) = damaged.first() else {
            return Ok(loaded);
        };
        Err(format!(
            "missing schedule body row for persisted definition: {} (damaged definitions in route family {cf_id}: {}). Stop the broker and run `fitz repair-schedules` to list and remove them",
            first.route,
            damaged.len()
        )
        .into())
    }

    pub(super) fn remove_damaged_definition(
        &self,
        cf_id: u64,
        route: &str,
        write_policy: WritePolicy,
    ) -> Result<bool, SchedulePersistenceError> {
        let route = parse_concrete_schedule_route(route)?;
        let definition_key = Self::encode_route_key(&route, DEFINITION_PREFIX);
        let body_key = Self::encode_route_key(&route, BODY_PREFIX);
        let mut txn = self
            .db
            .begin_tx(
                Self::u64_to_u32_saturating(cf_id)?,
                cntryl_midge::TransactionMode::ReadWrite,
            )
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;
        let exists = |key: &[u8]| {
            txn.get(key)
                .map(|row| row.is_some())
                .map_err(|error| SchedulePersistenceError::midge("read schedule row failed", error))
        };
        if exists(&body_key)? || !exists(&definition_key)? {
            return Ok(false);
        }
        txn.delete(definition_key).map_err(|error| {
            SchedulePersistenceError::midge("delete damaged definition failed", error)
        })?;
        self.commit_or_inject(txn, write_policy)?;
        Ok(true)
    }

    /// Lose the body row of `route`, as a broker before #609 could.
    ///
    /// # Errors
    ///
    /// Returns an error when `route` is not concrete or the delete fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn lose_body_for_tests(
        &self,
        cf_id: u64,
        route: &str,
    ) -> Result<(), SchedulePersistenceError> {
        let route = parse_concrete_schedule_route(route)?;
        let key = Self::encode_route_key(&route, BODY_PREFIX);
        self.delete_row_for_tests(cf_id, key, WritePolicy::Sync)
    }

    /// # Errors
    ///
    /// Returns an error when the delete fails.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn delete_row_for_tests(
        &self,
        cf_id: u64,
        key: Vec<u8>,
        write_policy: WritePolicy,
    ) -> Result<(), SchedulePersistenceError> {
        let mut txn = self
            .db
            .begin_tx(
                Self::u64_to_u32_saturating(cf_id)?,
                cntryl_midge::TransactionMode::ReadWrite,
            )
            .map_err(|error| SchedulePersistenceError::midge("begin_tx failed", error))?;
        txn.delete(key)
            .map_err(|error| SchedulePersistenceError::midge("delete row failed", error))?;
        self.commit_or_inject(txn, write_policy)
    }
}

/// What one route family's definition rows look like to an operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionReport {
    /// How many definitions have their body.
    pub complete: usize,
    pub damaged: Vec<DamagedDefinition>,
}

/// What became of a definition that was to be removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Removal {
    Removed,
    /// It has a body, or is gone already. Nothing was changed.
    NotDamaged,
    /// Storage did not confirm the removal, for this reason. The definition can
    /// be gone already, and can still go until storage is closed.
    Unknown(String),
}

/// Access to stored definitions while no broker runs.
pub struct ScheduleRepair {
    store: ScheduleStore,
}

impl ScheduleRepair {
    #[must_use]
    pub fn new(engine: std::sync::Arc<cntryl_midge::Engine>) -> Self {
        Self {
            store: ScheduleStore::new(engine),
        }
    }

    /// Read a family's definitions without writing.
    ///
    /// # Errors
    ///
    /// Returns an error when rows cannot be read or decoded.
    pub fn inspect(&self, family: RouteFamily) -> Result<DefinitionReport, String> {
        let (loaded, damaged) = self.store.load_and_find_damage(family.as_u64())?;
        Ok(DefinitionReport {
            complete: loaded.len(),
            damaged,
        })
    }

    /// Delete the definition row of `route`, unless it has a body row and so is
    /// not damaged.
    ///
    /// # Errors
    ///
    /// Returns an error when `route` is not concrete, the rows cannot be read,
    /// or the commit fails. Nothing was changed then.
    pub fn remove_damaged(
        &self,
        family: RouteFamily,
        route: &str,
        write_policy: WritePolicy,
    ) -> Result<Removal, String> {
        let unknown_before = self.store.unknown_commit_generation();
        match self
            .store
            .remove_damaged_definition(family.as_u64(), route, write_policy)
        {
            Ok(true) => Ok(Removal::Removed),
            Ok(false) => Ok(Removal::NotDamaged),
            Err(error) if self.store.unknown_commit_generation() != unknown_before => {
                Ok(Removal::Unknown(error.to_string()))
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::model::ScheduleInsert;
    use super::*;
    use crate::domain::ScheduleDeliveryMode;

    const ROUTE: &str = "schedule://acme/jobs/damaged/run";

    fn repair_with_damage() -> ScheduleRepair {
        let repair =
            ScheduleRepair::new(crate::testkit::create_in_memory_test_engine_with_cfs(&[1]));
        let definition = ScheduleInsert {
            route: ROUTE,
            cron: "0 9 * * *",
            delivery_mode: ScheduleDeliveryMode::Broadcast,
            payload: &bytes::Bytes::new(),
            next_fire_ms: 1_780_390_800_000,
            last_fire_ms: None,
            executions_total: 0,
        };
        repair
            .store
            .insert(1, definition, WritePolicy::Buffered)
            .expect("store definition");
        repair
            .store
            .lose_body_for_tests(1, ROUTE)
            .expect("lose the body");
        repair
    }

    fn remove(repair: &ScheduleRepair) -> Result<Removal, String> {
        repair.remove_damaged(RouteFamily::new(1), ROUTE, WritePolicy::Buffered)
    }

    #[test]
    fn should_tell_a_removal_without_confirmation_from_a_failed_one() {
        // Arrange
        let repair = repair_with_damage();
        repair.store.fail_next_commit_for_tests();
        let failed = remove(&repair);
        repair
            .store
            .report_unknown_after_next_applied_commit_for_tests();

        // Act
        let unconfirmed = remove(&repair);
        let again = remove(&repair);

        // Assert
        assert!(failed.is_err(), "{failed:?}");
        assert!(
            matches!(&unconfirmed, Ok(Removal::Unknown(_))),
            "{unconfirmed:?}"
        );
        assert_eq!(again, Ok(Removal::NotDamaged));
    }
}
