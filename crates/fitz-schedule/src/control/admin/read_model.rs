use super::model::{ScheduleIdentity, ScheduleInfo, ScheduleRow};
use parking_lot::{RwLock, RwLockReadGuard};
use std::collections::BTreeMap;
use std::sync::Arc;
use time::UtcDateTime;

fn matches_realm(realm: Option<&str>, value: &str) -> bool {
    realm.is_none_or(|needle| value == needle)
}

#[derive(Default)]
pub struct AdminReadModel {
    pub activity: fitz_core::observability::activity::Activity,
    schedules: RwLock<BTreeMap<ScheduleIdentity, ScheduleRow>>,
    schedule_pending_fire_counts: RwLock<BTreeMap<u64, usize>>,
}

impl AdminReadModel {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn replace_schedules(&self, schedules: Vec<ScheduleInfo>) {
        *self.schedules.write() = schedules.into_iter().map(ScheduleInfo::into_row).collect();
    }

    pub fn replace_schedule_family(
        &self,
        route_family: u64,
        schedules: impl IntoIterator<Item = (ScheduleIdentity, ScheduleRow)>,
    ) {
        let mut current = self.schedules.write();
        current.retain(|identity, _| identity.0 != route_family);
        current.extend(schedules);
    }

    pub fn schedule_count(&self) -> usize {
        self.schedules.read().len()
    }

    pub fn set_schedule_family_pending_fire_count(&self, route_family: u64, count: usize) -> usize {
        let mut counts = self.schedule_pending_fire_counts.write();
        counts.insert(route_family, count);
        counts.values().sum()
    }

    pub fn upsert_schedule(&self, schedule: ScheduleInfo) {
        let (identity, row) = schedule.into_row();
        self.upsert_schedule_row(identity, row);
    }

    pub(crate) fn upsert_schedule_row(&self, identity: ScheduleIdentity, row: ScheduleRow) {
        self.schedules.write().insert(identity, row);
    }

    pub fn upsert_schedule_fields(
        &self,
        route_family: u64,
        realm: String,
        area: String,
        resource: String,
        operation: String,
        cron: String,
    ) {
        self.upsert_schedule_row(
            (route_family, realm, area, resource, operation),
            ScheduleRow {
                cron: cron.into(),
                delivery_mode: crate::domain::ScheduleDeliveryMode::Broadcast,
                next_run: UtcDateTime::now(),
                last_run: None,
                executions_total: 0,
                enabled: true,
            },
        );
    }

    pub fn remove_schedule(
        &self,
        route_family: u64,
        realm: &str,
        area: &str,
        resource: &str,
        operation: &str,
    ) {
        self.remove_schedule_row(&(
            route_family,
            realm.to_string(),
            area.to_string(),
            resource.to_string(),
            operation.to_string(),
        ));
    }

    pub(crate) fn remove_schedule_row(&self, identity: &ScheduleIdentity) {
        self.schedules.write().remove(identity);
    }

    pub fn schedules(&self, realm: Option<&str>) -> Vec<ScheduleInfo> {
        self.schedules
            .read()
            .iter()
            .filter(|(identity, _)| matches_realm(realm, &identity.1))
            .map(|(identity, row)| row.info(identity))
            .collect()
    }

    pub fn schedules_for_route_family(&self, route_family: u64) -> Vec<ScheduleInfo> {
        self.schedules
            .read()
            .iter()
            .filter(|(identity, _)| identity.0 == route_family)
            .map(|(identity, row)| row.info(identity))
            .collect()
    }

    #[doc(hidden)]
    pub fn schedules_rows(&self) -> RwLockReadGuard<'_, BTreeMap<ScheduleIdentity, ScheduleRow>> {
        self.schedules.read()
    }

    #[doc(hidden)]
    pub fn schedule_pending_fire_counts_rows(&self) -> RwLockReadGuard<'_, BTreeMap<u64, usize>> {
        self.schedule_pending_fire_counts.read()
    }
}
