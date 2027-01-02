use super::{
    BTreeMap, BTreeSet, FxBuildHasher, HashMap, HashSet, Route, RouteAddress, RouteFamily,
    RpcFastMap, RpcRegistrationId, RpcWorker, RpcWorkerKey, RpcWorkerRegistration,
};
use fitz_core::runtime::subscriptions::{SubscriptionId, SubscriptionIndex};

#[cfg(test)]
thread_local! {
    /// Workers looked at on this thread to find one for a call.
    pub(in crate::domain::sink) static WORKER_CHECKS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// Owns registration identity, lookup, and lifecycle bookkeeping.
pub(in crate::domain::sink) struct RegistrationTable {
    by_id: BTreeMap<RpcRegistrationId, RpcWorker>,
    by_registration: RpcFastMap<RpcWorkerKey, RpcRegistrationId>,
    /// Registrations without a wildcard, by the one route they serve.
    exact_routes: RpcFastMap<RouteAddress, Vec<RpcRegistrationId>>,
    wildcard_routes: SubscriptionIndex,
    by_session: HashMap<u64, HashSet<RpcWorkerKey>>,
    session_counts: HashMap<u64, SessionRegistrationCount>,
    /// Workers whose outgoing queue had no room for a call. They get none until
    /// they finish one or the next sweep tries again.
    full_sessions: HashSet<u64>,
    /// Registrations that may have become available since waiting calls were last
    /// offered to workers.
    freed: RpcFastMap<RouteFamily, BTreeSet<RpcRegistrationId>>,
    next_id: RpcRegistrationId,
}

#[derive(Default)]
struct SessionRegistrationCount {
    total: usize,
    wildcard: usize,
}

impl RegistrationTable {
    pub(in crate::domain::sink) fn new() -> Self {
        Self {
            by_id: BTreeMap::new(),
            by_registration: HashMap::with_capacity_and_hasher(64, FxBuildHasher),
            exact_routes: HashMap::with_capacity_and_hasher(64, FxBuildHasher),
            wildcard_routes: SubscriptionIndex::new(),
            by_session: HashMap::new(),
            session_counts: HashMap::new(),
            full_sessions: HashSet::new(),
            freed: HashMap::with_capacity_and_hasher(8, FxBuildHasher),
            next_id: 1,
        }
    }

    pub(in crate::domain::sink) fn contains_registration(&self, key: &RpcWorkerKey) -> bool {
        self.by_registration.contains_key(key)
    }

    pub(in crate::domain::sink) fn registration_policy_violation(
        &self,
        registration: &RpcWorker,
    ) -> Option<RpcWorkerRegistration> {
        let (session_total_count, session_wildcard_count) = self
            .session_counts
            .get(&registration.session_id)
            .map_or((0, 0), |counts| (counts.total, counts.wildcard));
        match fitz_core::domains::subscription_state::registration_limit_for_counts(
            session_total_count,
            registration.pattern(),
            session_wildcard_count,
        ) {
            Some(fitz_core::domains::subscription_state::RegistrationLimit::Total) => {
                Some(RpcWorkerRegistration::TotalLimit)
            }
            Some(fitz_core::domains::subscription_state::RegistrationLimit::Wildcard) => {
                Some(RpcWorkerRegistration::WildcardLimit)
            }
            None => None,
        }
    }

    /// Applies the terms of a repeated subscription to the registration it
    /// repeats. Returns `false` when `key` is not registered.
    pub(in crate::domain::sink) fn update_existing(
        &mut self,
        key: &RpcWorkerKey,
        registration: &RpcWorker,
    ) -> bool {
        let Some(registration_id) = self.by_registration.get(key).copied() else {
            return false;
        };
        let Some(existing) = self.by_id.get_mut(&registration_id) else {
            return false;
        };
        existing.update_terms(registration);
        self.mark_freed(*key.addr.family(), [registration_id]);
        true
    }

    /// Lists the registrations that serve `route`, oldest first. Worker
    /// selection rotates in this order.
    pub(in crate::domain::sink) fn matching_ids(
        &self,
        family: RouteFamily,
        route: &Route,
    ) -> Vec<RpcRegistrationId> {
        let mut ids = self
            .exact_routes
            .get(&RouteAddress::new(family, route.clone()))
            .cloned()
            .unwrap_or_default();
        ids.extend(
            self.wildcard_routes
                .match_all(family, route)
                .into_iter()
                .map(|id| id.0),
        );
        ids.sort_unstable();
        ids
    }

    fn index_route(&mut self, registration_id: RpcRegistrationId, registration: &RpcWorker) {
        let addr = &registration.addr;
        if registration.is_wildcard() {
            self.wildcard_routes.insert(
                *addr.family(),
                addr.route(),
                SubscriptionId(registration_id),
            );
        } else {
            self.exact_routes
                .entry(addr.clone())
                .or_default()
                .push(registration_id);
        }
    }

    fn unindex_route(&mut self, registration_id: RpcRegistrationId, registration: &RpcWorker) {
        let addr = &registration.addr;
        if registration.is_wildcard() {
            self.wildcard_routes.remove(
                *addr.family(),
                addr.route(),
                SubscriptionId(registration_id),
            );
        } else if let Some(ids) = self.exact_routes.get_mut(addr) {
            ids.retain(|id| *id != registration_id);
            if ids.is_empty() {
                self.exact_routes.remove(addr);
            }
        }
    }

    pub(in crate::domain::sink) fn families_for_session(
        &self,
        session_id: u64,
    ) -> Vec<RouteFamily> {
        let mut families = self
            .by_session
            .get(&session_id)
            .into_iter()
            .flatten()
            .map(|key| *key.addr.family())
            .collect::<Vec<_>>();
        families.sort_by_key(RouteFamily::id);
        families.dedup();
        families
    }

    /// Whether a registration has credit and its worker room for a call.
    pub(in crate::domain::sink) fn is_available(&self, registration_id: RpcRegistrationId) -> bool {
        #[cfg(test)]
        WORKER_CHECKS.set(WORKER_CHECKS.get() + 1);
        self.get(registration_id).is_some_and(|registration| {
            registration.is_available() && !self.full_sessions.contains(&registration.session_id)
        })
    }

    pub(in crate::domain::sink) fn mark_full(&mut self, session_id: u64) {
        self.full_sessions.insert(session_id);
    }

    /// Lets calls go to full workers again. Returns whether there were any.
    pub(in crate::domain::sink) fn retry_full_sessions(&mut self) -> bool {
        let sessions = std::mem::take(&mut self.full_sessions);
        for session_id in &sessions {
            self.mark_session_freed(*session_id);
        }
        !sessions.is_empty()
    }

    /// Notes registrations that may be able to take a waiting call now.
    pub(super) fn mark_freed(
        &mut self,
        family: RouteFamily,
        registration_ids: impl IntoIterator<Item = RpcRegistrationId>,
    ) {
        self.freed
            .entry(family)
            .or_default()
            .extend(registration_ids);
    }

    fn mark_session_freed(&mut self, session_id: u64) {
        for key in self.by_session.get(&session_id).into_iter().flatten() {
            if let Some(registration_id) = self.by_registration.get(key) {
                self.freed
                    .entry(*key.addr.family())
                    .or_default()
                    .insert(*registration_id);
            }
        }
    }

    /// Takes the freed registrations that can still take a call, oldest first.
    pub(super) fn take_available_freed(&mut self, family: RouteFamily) -> Vec<RpcRegistrationId> {
        let freed = self.freed.remove(&family).unwrap_or_default();
        freed
            .into_iter()
            .filter(|registration_id| self.is_available(*registration_id))
            .collect()
    }

    /// Frees a slot of a registration, and shows that its worker still works. Its
    /// other registrations can take calls again too if the worker was full.
    pub(in crate::domain::sink) fn release_slot(
        &mut self,
        registration_id: RpcRegistrationId,
        latency_us: Option<u64>,
    ) {
        let Some(registration) = self.by_id.get_mut(&registration_id) else {
            return;
        };
        let was_available = registration.is_available();
        if let Some(latency_us) = latency_us {
            registration.record_completion(latency_us);
        }
        registration.release_slot();
        let family = *registration.addr.family();
        let session_id = registration.session_id;
        if self.full_sessions.remove(&session_id) {
            self.mark_session_freed(session_id);
        } else if !was_available {
            self.mark_freed(family, [registration_id]);
        }
    }

    pub(in crate::domain::sink) fn insert(
        &mut self,
        key: RpcWorkerKey,
        mut registration: RpcWorker,
    ) -> RpcRegistrationId {
        let registration_id = self.allocate_id();
        registration.assign_registration_id(registration_id);
        let counts = self
            .session_counts
            .entry(registration.session_id)
            .or_default();
        counts.total = counts.total.saturating_add(1);
        if registration.is_wildcard() {
            counts.wildcard = counts.wildcard.saturating_add(1);
        }
        self.by_registration.insert(key.clone(), registration_id);
        self.by_session
            .entry(registration.session_id)
            .or_default()
            .insert(key);
        self.index_route(registration_id, &registration);
        self.mark_freed(*registration.addr.family(), [registration_id]);
        self.by_id.insert(registration_id, registration);
        fitz_core::domains::subscription_state::record_registration_delta("rpc", true);
        registration_id
    }

    fn allocate_id(&mut self) -> RpcRegistrationId {
        loop {
            let candidate = self.next_id;
            self.next_id = self.next_id.wrapping_add(1).max(1);
            if !self.by_id.contains_key(&candidate) {
                return candidate;
            }
        }
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn id_for(&self, key: &RpcWorkerKey) -> Option<RpcRegistrationId> {
        self.by_registration.get(key).copied()
    }

    pub(in crate::domain::sink) fn get(
        &self,
        registration_id: RpcRegistrationId,
    ) -> Option<&RpcWorker> {
        self.by_id.get(&registration_id)
    }

    pub(in crate::domain::sink) fn get_mut(
        &mut self,
        registration_id: RpcRegistrationId,
    ) -> Option<&mut RpcWorker> {
        self.by_id.get_mut(&registration_id)
    }

    pub(in crate::domain::sink) fn values(&self) -> impl Iterator<Item = &RpcWorker> {
        self.by_id.values()
    }

    pub(in crate::domain::sink) fn len(&self) -> usize {
        self.by_id.len()
    }

    pub(in crate::domain::sink) fn remove_by_key(
        &mut self,
        key: &RpcWorkerKey,
    ) -> Option<(RpcRegistrationId, RpcWorker)> {
        let registration_id = self.by_registration.remove(key)?;
        let registration = self
            .by_id
            .remove(&registration_id)
            .expect("indexed RPC registration");
        self.unindex_route(registration_id, &registration);
        let session_id = registration.session_id;
        if let Some(keys) = self.by_session.get_mut(&session_id) {
            keys.remove(key);
            if keys.is_empty() {
                self.by_session.remove(&session_id);
            }
        }
        if let Some(counts) = self.session_counts.get_mut(&session_id) {
            counts.total = counts.total.saturating_sub(1);
            if registration.is_wildcard() {
                counts.wildcard = counts.wildcard.saturating_sub(1);
            }
            if counts.total == 0 {
                self.session_counts.remove(&session_id);
                self.full_sessions.remove(&session_id);
            }
        }
        fitz_core::domains::subscription_state::record_registration_delta("rpc", false);
        Some((registration_id, registration))
    }

    pub(in crate::domain::sink) fn remove_session(
        &mut self,
        session_id: u64,
    ) -> Vec<(RpcRegistrationId, RpcWorker)> {
        let keys = self
            .by_session
            .get(&session_id)
            .cloned()
            .unwrap_or_default();
        keys.into_iter()
            .filter_map(|key| self.remove_by_key(&key))
            .collect()
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn registration_count_for_session(&self, session_id: u64) -> usize {
        self.session_counts
            .get(&session_id)
            .map_or(0, |counts| counts.total)
    }
}

impl Drop for RegistrationTable {
    fn drop(&mut self) {
        for _ in 0..self.by_id.len() {
            fitz_core::domains::subscription_state::record_registration_delta("rpc", false);
        }
    }
}

#[cfg(test)]
mod tests;
