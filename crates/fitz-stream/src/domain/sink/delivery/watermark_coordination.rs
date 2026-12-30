use super::super::model::{
    StreamAreaScope, StreamFamilyRuntime, StreamRealmScope, WatermarkCommit,
};
use crate::domain::metrics::{
    METRIC_WATERMARK_COORDINATION_DEFERRALS_TOTAL, METRIC_WATERMARK_COORDINATION_DROPS_TOTAL,
};
use fitz_core::runtime::routing::{Route, RouteFamily};
use fitz_core::runtime::Actor;
use std::collections::HashSet;

impl StreamFamilyRuntime {
    pub(in crate::domain::sink) fn enqueue_watermark_commit(
        &mut self,
        commit: super::super::model::WatermarkCommit,
    ) {
        if self.pending_watermark_commits.len()
            >= fitz_core::runtime::FAMILY_ACTOR_NORMAL_LANE_CAPACITY
        {
            self.core
                .counter_inc(METRIC_WATERMARK_COORDINATION_DROPS_TOTAL);
            tracing::warn!(
                domain = "stream",
                route_family = commit.family.id(),
                realm = commit.realm,
                area = commit.area,
                "Stream watermark coordination queue was full"
            );
            return;
        }
        self.pending_watermark_commits.push(commit);
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn notify_area_batch_committed(
        &mut self,
        family: RouteFamily,
        realm: &str,
        area: &str,
        commit: &crate::domain::protocol::BatchCommitted,
    ) {
        self.notify_batches_committed(vec![WatermarkCommit {
            checkpoints: None,
            family,
            realm: realm.to_owned(),
            area: area.to_owned(),
            batch: commit.clone(),
            targets: super::super::model::WatermarkTargets::both(),
        }]);
    }

    /// Deliver commits to their area and realm coordinators, then let each of
    /// those write its checkpoint once. A target that cannot be reached because
    /// every coordinator slot at the cap is busy is re-queued, so the range is
    /// folded in on a later sweep instead of being lost and wedging the
    /// watermark.
    fn notify_batches_committed(&mut self, commits: Vec<WatermarkCommit>) {
        let mut areas = HashSet::new();
        let mut realms = HashSet::new();
        let mut delivered = Vec::with_capacity(commits.len());
        for commit in commits {
            let mut remaining = commit.targets;
            if commit.checkpoints.is_some_and(|steps| steps.area.is_none()) {
                remaining.area = false;
            }
            if remaining.area {
                if let Some(scope) = self.record_in_area_coordinator(&commit) {
                    if commit.checkpoints.is_none() {
                        areas.insert(scope);
                    }
                    remaining.area = false;
                }
            }
            if commit
                .checkpoints
                .is_some_and(|steps| steps.realm.is_none())
            {
                remaining.realm = false;
            }
            if remaining.realm {
                if let Some(scope) = self.record_in_realm_coordinator(&commit) {
                    if commit.checkpoints.is_none() {
                        realms.insert(scope);
                    }
                    remaining.realm = false;
                }
            }
            delivered.push((commit, remaining));
        }
        for scope in areas {
            if let Some((actor, context)) = self.watermark_coordinators.area.get_mut(&scope) {
                actor.persist_checkpoint(context);
            }
        }
        for scope in realms {
            if let Some((actor, context)) = self.watermark_coordinators.realm.get_mut(&scope) {
                actor.persist_checkpoint(context);
            }
        }
        for (commit, remaining) in delivered {
            self.core.recheck_commit_scopes(&commit.realm, &commit.area);
            if !remaining.is_empty() {
                self.enqueue_watermark_commit(WatermarkCommit {
                    targets: remaining,
                    ..commit
                });
            }
        }
    }

    /// Returns the scope whose coordinator now holds the commit's area range.
    fn record_in_area_coordinator(&mut self, commit: &WatermarkCommit) -> Option<StreamAreaScope> {
        let family = commit.family;
        let (realm, area, batch) = (&commit.realm, &commit.area, &commit.batch);
        let scope = StreamAreaScope {
            family,
            realm: realm.clone(),
            area: area.clone(),
        };
        if !self.watermark_coordinators.area.contains_key(&scope)
            && self.watermark_coordinators.area.len() >= crate::domain::MAX_WATERMARK_COORDINATORS
            && !evict_idle_coordinator(&mut self.watermark_coordinators.area, |actor| {
                actor.is_idle()
            })
        {
            self.record_capacity_deferral(family, realm, Some(area), "area");
            return None;
        }
        let router = self.watermark_router.clone();
        let store = self.core.stream_store.clone();
        let metrics = self.core.observability.durable_metrics();
        let coordinator = self
            .watermark_coordinators
            .area
            .entry(scope.clone())
            .or_insert_with(|| {
                let address = fitz_core::runtime::routing::RouteAddress::new(
                    family,
                    Route::new(format!(
                        "stream://{realm}/{area}/{}",
                        crate::domain::INTERNAL_AREA_SEGMENT
                    )),
                );
                (
                    crate::domain::area_actor::AreaActor::new(
                        family,
                        realm.clone(),
                        area.clone(),
                        store,
                        metrics,
                    ),
                    fitz_core::runtime::actor::Context::new(address, router),
                )
            });
        if let Some(step) = commit.checkpoints.and_then(|steps| steps.area) {
            coordinator.0.accept_checkpoint(step, &mut coordinator.1);
            return Some(scope);
        }
        coordinator.0.record_batch_committed(
            batch.first_area_offset,
            batch.last_area_offset,
            batch.last_global_offset,
        );
        Some(scope)
    }

    /// Returns the scope whose coordinator now holds the commit's realm range.
    fn record_in_realm_coordinator(
        &mut self,
        commit: &WatermarkCommit,
    ) -> Option<StreamRealmScope> {
        let family = commit.family;
        let (realm, batch) = (&commit.realm, &commit.batch);
        let scope = StreamRealmScope {
            family,
            realm: realm.clone(),
        };
        if !self.watermark_coordinators.realm.contains_key(&scope)
            && self.watermark_coordinators.realm.len() >= crate::domain::MAX_WATERMARK_COORDINATORS
            && !evict_idle_coordinator(&mut self.watermark_coordinators.realm, |actor| {
                actor.is_idle()
            })
        {
            self.record_capacity_deferral(family, realm, None, "realm");
            return None;
        }
        let router = self.watermark_router.clone();
        let store = self.core.stream_store.clone();
        let metrics = self.core.observability.durable_metrics();
        let coordinator = self
            .watermark_coordinators
            .realm
            .entry(scope.clone())
            .or_insert_with(|| {
                let address = fitz_core::runtime::routing::RouteAddress::new(
                    family,
                    Route::new(format!(
                        "stream://{realm}/{}",
                        crate::domain::INTERNAL_REALM_SEGMENT
                    )),
                );
                (
                    crate::domain::realm_actor::RealmActor::new(
                        family,
                        realm.clone(),
                        store,
                        metrics,
                    ),
                    fitz_core::runtime::actor::Context::new(address, router),
                )
            });
        if let Some(step) = commit.checkpoints.and_then(|steps| steps.realm) {
            coordinator.0.accept_checkpoint(step, &mut coordinator.1);
            return Some(scope);
        }
        coordinator.0.record_batch_committed(
            batch.first_realm_offset,
            batch.last_realm_offset,
            batch.last_global_offset,
        );
        Some(scope)
    }

    fn record_capacity_deferral(
        &mut self,
        family: RouteFamily,
        realm: &str,
        area: Option<&str>,
        coordinator: &'static str,
    ) {
        self.core
            .counter_inc(METRIC_WATERMARK_COORDINATION_DEFERRALS_TOTAL);
        tracing::debug!(
            domain = "stream",
            route_family = family.id(),
            realm,
            area = area.unwrap_or(""),
            coordinator,
            "Stream watermark coordinators are all busy at the cap; commit deferred"
        );
    }

    pub(in crate::domain::sink) fn service_watermark_timers(&mut self) {
        if self.commit_group.busy {
            return;
        }
        let commits = std::mem::take(&mut self.pending_watermark_commits);
        #[cfg(feature = "benchkit")]
        let started = (!commits.is_empty())
            .then(crate::commit_timing::start)
            .flatten();
        self.notify_batches_committed(commits);
        #[cfg(feature = "benchkit")]
        crate::commit_timing::finish(started, "scope_checkpoints", self.core.family.as_u64());
        self.fire_watermark_timers();
        self.route_watermark_events();
    }

    fn fire_watermark_timers(&mut self) {
        // This runs after every delivered envelope, so read the clock once
        // and skip coordinators with no armed timer: the timer wheel only
        // short-circuits when a deadline exists and lies in the future.
        let now = std::time::Instant::now();
        let mut areas = Vec::new();
        let mut realms = Vec::new();
        for (scope, (actor, context)) in &mut self.watermark_coordinators.area {
            if context
                .timer_manager()
                .next_deadline()
                .is_none_or(|deadline| deadline > now)
            {
                continue;
            }
            for timer in context.timer_manager().fired_timers_at(now) {
                if let Some((offset, cutoff)) = actor.handle_timer(timer, context) {
                    areas.push((scope.clone(), offset, cutoff));
                }
            }
        }
        for (scope, (actor, context)) in &mut self.watermark_coordinators.realm {
            if context
                .timer_manager()
                .next_deadline()
                .is_none_or(|deadline| deadline > now)
            {
                continue;
            }
            for timer in context.timer_manager().fired_timers_at(now) {
                if let Some((offset, cutoff)) = actor.handle_timer(timer, context) {
                    realms.push((scope.clone(), offset, cutoff));
                }
            }
        }
        if !areas.is_empty() || !realms.is_empty() {
            let store = self.core.stream_store.clone();
            self.persist(move || {
                let areas = areas
                    .into_iter()
                    .map(|(key, offset, cutoff)| {
                        let result = store.set_watermark_fenced(
                            key.family.as_u64(),
                            &key.realm,
                            &key.area,
                            offset,
                            cutoff,
                        );
                        (key, offset, result)
                    })
                    .collect::<Vec<_>>();
                let realms = realms
                    .into_iter()
                    .map(|(key, offset, cutoff)| {
                        let result = store.set_realm_watermark_fenced(
                            key.family.as_u64(),
                            &key.realm,
                            offset,
                            cutoff,
                        );
                        (key, offset, result)
                    })
                    .collect::<Vec<_>>();
                Box::new(move |state| {
                    for (key, offset, result) in areas {
                        if let Some((actor, context)) =
                            state.watermark_coordinators.area.get_mut(&key)
                        {
                            actor.finish_checkpoint(offset, result, context);
                        }
                    }
                    for (key, offset, result) in realms {
                        if let Some((actor, context)) =
                            state.watermark_coordinators.realm.get_mut(&key)
                        {
                            actor.finish_checkpoint(offset, result, context);
                        }
                    }
                })
            });
        }
    }

    fn route_watermark_events(&mut self) {
        while let Ok(event) = self.watermark_events.try_recv() {
            self.core.handle_domain_publish(&event);
            let destination = fitz_core::runtime::routing::RouteAddress::new(
                event.family_id,
                event.route.clone(),
            );
            let _ = self
                .core
                .router
                .route_exact(fitz_core::runtime::Envelope::new(destination, event));
        }
        let watermark_generation = self.core.observability.watermark_generation();
        if watermark_generation != self.last_watermark_generation {
            self.core.mark_committed_admin_snapshot_dirty();
            self.last_watermark_generation = watermark_generation;
        }
    }
}

/// Make room at the coordinator cap by dropping one coordinator whose state is
/// fully persisted. Returns false when every coordinator still holds unfolded
/// ranges or an armed timer.
fn evict_idle_coordinator<K, A>(
    coordinators: &mut std::collections::HashMap<K, (A, fitz_core::runtime::actor::Context<A>)>,
    is_idle: impl Fn(&A) -> bool,
) -> bool
where
    K: Clone + Eq + std::hash::Hash,
    A: Actor,
{
    let idle = coordinators
        .iter()
        .find(|(_, (actor, _))| is_idle(actor))
        .map(|(scope, _)| scope.clone());
    idle.is_some_and(|scope| coordinators.remove(&scope).is_some())
}
