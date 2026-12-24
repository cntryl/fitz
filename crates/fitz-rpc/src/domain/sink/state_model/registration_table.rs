use super::{
    BTreeMap, Duration, FxBuildHasher, HashMap, HashSet, Instant, Route, RouteAddress, RouteFamily,
    RpcFastMap, RpcRegistrationId, RpcWorker, RpcWorkerKey, RpcWorkerRegistration,
};
use fitz_core::runtime::subscriptions::{SubscriptionId, SubscriptionIndex};

/// Owns registration identity, lookup, and lifecycle bookkeeping.
pub(in crate::domain::sink) struct RegistrationTable {
    by_id: BTreeMap<RpcRegistrationId, RpcWorker>,
    by_registration: RpcFastMap<RpcWorkerKey, RpcRegistrationId>,
    /// Registrations without a wildcard, by the one route they serve.
    exact_routes: RpcFastMap<RouteAddress, Vec<RpcRegistrationId>>,
    wildcard_routes: SubscriptionIndex,
    by_session: HashMap<u64, HashSet<RpcWorkerKey>>,
    session_counts: HashMap<u64, SessionRegistrationCount>,
    refusals: HashMap<u64, Refusal>,
    next_id: RpcRegistrationId,
}

#[derive(Default)]
struct SessionRegistrationCount {
    total: usize,
    wildcard: usize,
}

/// A session that did not take a call because its outbound queue was full.
struct Refusal {
    /// When the unbroken run of refusals began.
    since: Instant,
    last: Instant,
    /// Whether calls go to other sessions first.
    passed_over: bool,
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
            refusals: HashMap::new(),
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
        let Some(existing) = self
            .by_registration
            .get(key)
            .and_then(|registration_id| self.by_id.get_mut(registration_id))
        else {
            return false;
        };
        existing.update_terms(registration);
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

    pub(in crate::domain::sink) fn release_slot(
        &mut self,
        registration_id: RpcRegistrationId,
        latency_us: Option<u64>,
    ) -> Option<RouteFamily> {
        let registration = self.get_mut(registration_id)?;
        let was_available = registration.is_available();
        if let Some(latency_us) = latency_us {
            registration.record_completion(latency_us);
        }
        registration.release_slot();
        (!was_available && registration.is_available()).then_some(*registration.addr.family())
    }

    /// Notes that a session refused a call and passes it over from now on.
    /// Returns whether it has refused every call for at least `limit`.
    pub(in crate::domain::sink) fn record_refusal(
        &mut self,
        session_id: u64,
        now: Instant,
        limit: Duration,
    ) -> bool {
        let refusal = self.refusals.entry(session_id).or_insert(Refusal {
            since: now,
            last: now,
            passed_over: true,
        });
        // Nobody asked for so long that the queue may have been empty between.
        if now.saturating_duration_since(refusal.last) > limit {
            refusal.since = now;
        }
        refusal.last = now;
        refusal.passed_over = true;
        now.saturating_duration_since(refusal.since) >= limit
    }

    /// Forgets the refusals of a session that took or answered a call. Returns
    /// whether it was passed over.
    pub(in crate::domain::sink) fn clear_refusals(&mut self, session_id: u64) -> bool {
        self.refusals
            .remove(&session_id)
            .is_some_and(|refusal| refusal.passed_over)
    }

    /// Lets every session be offered calls again. Returns whether any was
    /// passed over.
    pub(in crate::domain::sink) fn stop_passing_over(&mut self) -> bool {
        let mut changed = false;
        for refusal in self.refusals.values_mut() {
            changed |= std::mem::take(&mut refusal.passed_over);
        }
        changed
    }

    pub(in crate::domain::sink) fn is_passed_over(
        &self,
        registration_id: RpcRegistrationId,
    ) -> bool {
        !self.refusals.is_empty()
            && self
                .get(registration_id)
                .and_then(|registration| self.refusals.get(&registration.session_id))
                .is_some_and(|refusal| refusal.passed_over)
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
                self.refusals.remove(&session_id);
            }
        }
        if let Some(counts) = self.session_counts.get_mut(&session_id) {
            counts.total = counts.total.saturating_sub(1);
            if registration.is_wildcard() {
                counts.wildcard = counts.wildcard.saturating_sub(1);
            }
            if counts.total == 0 {
                self.session_counts.remove(&session_id);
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
