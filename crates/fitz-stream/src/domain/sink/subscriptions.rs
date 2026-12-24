use super::budget::{Budget, Reservation};
use crate::domain::route_grammar::{classify_stream_route_shape, StreamRouteShape};
use fitz_core::domains::subscription_state::record_registration_delta;
use fitz_core::runtime::routing::{route_triplet, RouteAddress};
use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
pub struct StreamSubscriptionLimits {
    pub(crate) per_session: NonZeroUsize,
    pub(crate) bytes: NonZeroUsize,
}

impl Default for StreamSubscriptionLimits {
    fn default() -> Self {
        Self {
            per_session: NonZeroUsize::new(10_000).unwrap(),
            bytes: NonZeroUsize::new(128 * 1024 * 1024).unwrap(),
        }
    }
}

impl StreamSubscriptionLimits {
    #[must_use]
    pub const fn new(per_session: NonZeroUsize, bytes: NonZeroUsize) -> Self {
        Self { per_session, bytes }
    }

    #[must_use]
    pub const fn max_per_session(self) -> usize {
        self.per_session.get()
    }

    #[must_use]
    pub const fn budget_bytes(self) -> usize {
        self.bytes.get()
    }

    ///
    /// # Errors
    /// Returns an error if a configured subscription limit is malformed or out of bounds.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name))
    }

    /// Reads the limits through `lookup` instead of the process environment.
    ///
    /// # Errors
    /// Returns an error if a configured subscription limit is malformed or out of bounds.
    pub fn from_lookup(
        lookup: impl Fn(&str) -> Result<String, std::env::VarError>,
    ) -> Result<Self, String> {
        let defaults = Self::default();
        Ok(Self {
            per_session: positive_value(
                &lookup,
                "FITZ_STREAM_MAX_SUBSCRIPTIONS_PER_SESSION",
                defaults.per_session,
            )?,
            bytes: positive_value(
                &lookup,
                "FITZ_STREAM_SUBSCRIPTION_BUDGET_BYTES",
                defaults.bytes,
            )?,
        })
    }
}

fn positive_value(
    lookup: &impl Fn(&str) -> Result<String, std::env::VarError>,
    name: &str,
    default: NonZeroUsize,
) -> Result<NonZeroUsize, String> {
    match lookup(name) {
        Err(std::env::VarError::NotPresent) => Ok(default),
        value => value
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| format!("{name} must be a positive integer")),
    }
}

pub(super) enum RegistrationError {
    Limit,
    IdExhausted,
}

pub(super) struct Subscription {
    pub(super) original: Arc<str>,
    pub(super) canonical: Arc<str>,
    pub(super) session_id: u64,
    pub(super) subscriber: RouteAddress,
    starting_sequence: u64,
    _bytes: Reservation,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        record_registration_delta("stream", false);
    }
}

#[derive(Default)]
struct Bucket {
    ids: BTreeSet<u64>,
}

pub(super) struct SubscriptionRegistry {
    buckets: HashMap<Arc<str>, Bucket>,
    next_sequences: HashMap<Arc<str>, u64>,
    registrations: HashMap<u64, Subscription>,
    sessions: HashMap<u64, HashMap<Arc<str>, u64>>,
    wildcard_buckets: usize,
    next_id: Arc<AtomicU64>,
    bytes: Budget,
    per_session: usize,
}

impl SubscriptionRegistry {
    pub(super) fn new(next_id: Arc<AtomicU64>, bytes: Budget, per_session: usize) -> Self {
        Self {
            buckets: HashMap::new(),
            next_sequences: HashMap::new(),
            registrations: HashMap::new(),
            sessions: HashMap::new(),
            wildcard_buckets: 0,
            next_id,
            bytes,
            per_session,
        }
    }

    pub(super) fn subscribe(
        &mut self,
        session_id: u64,
        original: &str,
        shape: StreamRouteShape<'_>,
        subscriber: RouteAddress,
    ) -> Result<(u64, bool), RegistrationError> {
        if let Some(patterns) = self.sessions.get(&session_id) {
            if let Some(&id) = patterns.get(original) {
                return Ok((id, false));
            }
            if patterns.len() >= self.per_session {
                return Err(RegistrationError::Limit);
            }
        }
        let canonical = shape.canonical();
        let bytes = self
            .bytes
            .reserve(512 + original.len() + canonical.len())
            .ok_or(RegistrationError::Limit)?;
        let id = self
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| RegistrationError::IdExhausted)?;

        let canonical = if let Some((key, _)) = self.buckets.get_key_value(canonical.as_str()) {
            key.clone()
        } else {
            self.wildcard_buckets +=
                usize::from(!matches!(shape, StreamRouteShape::Resource { .. }));
            Arc::from(canonical)
        };
        let original: Arc<str> = Arc::from(original);
        let is_new_selector = !self.buckets.contains_key(canonical.as_ref());
        self.buckets
            .entry(canonical.clone())
            .or_default()
            .ids
            .insert(id);
        if is_new_selector {
            self.next_sequences.insert(canonical.clone(), 1);
        }
        let starting_sequence = self.next_sequences[&canonical];
        self.sessions
            .entry(session_id)
            .or_default()
            .insert(original.clone(), id);
        self.registrations.insert(
            id,
            Subscription {
                original,
                canonical,
                session_id,
                subscriber,
                starting_sequence,
                _bytes: bytes,
            },
        );
        record_registration_delta("stream", true);
        Ok((id, true))
    }

    pub(super) fn find(&self, session_id: u64, pattern: &str) -> Option<u64> {
        self.sessions.get(&session_id)?.get(pattern).copied()
    }

    pub(super) fn next_sequence_for(&self, id: u64) -> Option<u64> {
        let subscription = self.registrations.get(&id)?;
        Some(subscription.starting_sequence)
    }

    pub(super) fn allocate_sequence(&mut self, selector: &str) -> Option<u64> {
        let next = self.next_sequences.get_mut(selector)?;
        let sequence = *next;
        *next = next.checked_add(1)?;
        Some(sequence)
    }

    #[cfg(test)]
    pub(super) fn current_sequence_for(&self, selector: &str) -> Option<u64> {
        self.next_sequences.get(selector).copied()
    }

    pub(super) fn remove(&mut self, id: u64) -> Option<Subscription> {
        let entry = self.registrations.remove(&id)?;
        if let Some(patterns) = self.sessions.get_mut(&entry.session_id) {
            patterns.remove(&entry.original);
            compact(patterns);
            if patterns.is_empty() {
                self.sessions.remove(&entry.session_id);
            }
        }
        self.remove_from_bucket(id, &entry.canonical);
        self.compact();
        Some(entry)
    }

    pub(super) fn remove_session(&mut self, session: u64) -> Vec<(u64, Subscription)> {
        let Some(patterns) = self.sessions.remove(&session) else {
            return Vec::new();
        };
        let removed = patterns
            .into_values()
            .filter_map(|id| {
                let entry = self.registrations.remove(&id)?;
                self.remove_from_bucket(id, &entry.canonical);
                Some((id, entry))
            })
            .collect();
        self.compact();
        removed
    }

    fn remove_from_bucket(&mut self, id: u64, key: &str) {
        let bucket = self
            .buckets
            .get_mut(key)
            .expect("registration has a selector bucket");
        bucket.ids.remove(&id);
        if bucket.ids.is_empty() {
            self.buckets.remove(key);
            self.next_sequences.remove(key);
            self.wildcard_buckets -= usize::from(key.contains('*'));
        }
    }

    fn compact(&mut self) {
        compact(&mut self.registrations);
        compact(&mut self.sessions);
        compact(&mut self.buckets);
    }

    pub(super) fn count(&self) -> usize {
        self.registrations.len()
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Subscription> {
        self.registrations.values()
    }

    pub(super) fn get(&self, id: u64) -> &Subscription {
        &self.registrations[&id]
    }

    pub(super) fn has_wildcards(&self) -> bool {
        self.wildcard_buckets > 0
    }

    pub(super) fn bucket(&self, canonical: &str) -> Option<(&Arc<str>, &BTreeSet<u64>)> {
        self.buckets
            .get_key_value(canonical)
            .map(|(key, bucket)| (key, &bucket.ids))
    }

    pub(super) fn ids(&self, key: &str) -> Option<&BTreeSet<u64>> {
        self.buckets.get(key).map(|bucket| &bucket.ids)
    }

    pub(super) fn matching_count(&self, route: &str) -> usize {
        let mut count = 0;
        if let Some(parts) = route_triplet(route) {
            self.for_each_match(&parts, |_, ids, _| count += ids.len());
        }
        count
    }

    pub(super) fn inventory_groups(&self, realm: Option<&str>) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for key in self.buckets.keys() {
            if let Some((entry_realm, area, _)) = exact_selector(key) {
                let name = match realm {
                    Some(realm) if realm == entry_realm => area,
                    None => entry_realm,
                    _ => continue,
                };
                if !names.contains(name) {
                    names.insert(name.to_owned());
                }
            }
        }
        names
    }

    pub(super) fn inventory_counts(&self, realm: &str, area: &str) -> HashMap<Arc<str>, usize> {
        self.buckets
            .iter()
            .filter_map(|(key, bucket)| {
                let (selector_realm, tail) = key.split_once('/')?;
                let (selector_area, _) = tail.split_once('/')?;
                let matches_realm = selector_realm == "*" || selector_realm == realm;
                let matches_area = selector_area == "*" || selector_area == area;
                (matches_realm && matches_area).then(|| (key.clone(), bucket.ids.len()))
            })
            .collect()
    }

    pub(super) fn for_each_match(
        &self,
        parts: &fitz_core::runtime::routing::RouteTriplet<'_>,
        mut visit: impl FnMut(&Arc<str>, &BTreeSet<u64>, StreamRouteShape<'_>),
    ) {
        if self.buckets.is_empty() {
            return;
        }
        for_each_matching_selector(
            parts.realm,
            parts.area,
            parts.resource,
            self.has_wildcards(),
            |key, shape| {
                if let Some((canonical, bucket)) = self.buckets.get_key_value(key) {
                    visit(canonical, &bucket.ids, shape);
                }
            },
        );
    }
}

pub(super) fn exact_selector(selector: &str) -> Option<(&str, &str, &str)> {
    let (realm, tail) = selector.split_once('/')?;
    let (area, resource) = tail.split_once('/')?;
    (!selector.contains('*')).then_some((realm, area, resource))
}

pub(super) fn for_each_matching_selector<'a>(
    realm: &'a str,
    area: &'a str,
    resource: &'a str,
    wildcard: bool,
    mut visit: impl FnMut(&str, StreamRouteShape<'a>),
) {
    // Keep reads, subscriptions, and admin observations on the same route grammar.
    use StreamRouteShape::{
        Area, Global, GlobalFilterArea, GlobalFilterAreaResource, GlobalFilterResource, Realm,
        RealmFilterResource, Resource,
    };
    let shapes = [
        Resource {
            realm,
            area,
            resource,
        },
        Area { realm, area },
        RealmFilterResource { realm, resource },
        Realm { realm },
        GlobalFilterAreaResource { area, resource },
        GlobalFilterArea { area },
        GlobalFilterResource { resource },
        Global,
    ];
    let count = if wildcard { shapes.len() } else { 1 };
    let mut key = String::with_capacity(realm.len() + area.len() + resource.len() + 2);
    for shape in &shapes[..count] {
        key.clear();
        shape.write_canonical(&mut key);
        visit(&key, *shape);
    }
}

pub(super) fn compact<K: std::hash::Hash + Eq, V>(map: &mut HashMap<K, V>) {
    if map.capacity() > 64 && map.capacity() / 4 > map.len() {
        map.shrink_to(map.len() * 2);
    }
}

pub(super) fn validate_selector(route: &str) -> Result<StreamRouteShape<'_>, String> {
    fitz_core::runtime::DomainKind::Stream
        .descriptor()
        .compile_registration_pattern(route)?;
    classify_stream_route_shape(route)
}

#[cfg(test)]
mod sequence_tests {
    use super::*;
    use crate::domain::sink::budget::Budget;
    use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};

    fn registry() -> SubscriptionRegistry {
        SubscriptionRegistry::new(Arc::new(AtomicU64::new(0)), Budget::new(64 * 1024), 100)
    }

    fn add(registry: &mut SubscriptionRegistry, session: u64, selector: &str) -> u64 {
        let shape = validate_selector(selector).expect("valid selector");
        registry
            .subscribe(
                session,
                selector,
                shape,
                RouteAddress::new(RouteFamily::new(1), Route::new("session://subscriber")),
            )
            .unwrap_or_else(|_| panic!("registration"))
            .0
    }

    #[test]
    fn should_share_bounded_sequence_state_for_canonical_aliases() {
        // Arrange
        let mut registry = registry();
        let expanded = add(&mut registry, 1, "stream://bench/*/*");
        let alias = add(&mut registry, 2, "stream://bench/**");

        // Act
        assert_eq!(registry.allocate_sequence("bench/*/*"), Some(1));

        // Assert
        assert_eq!(registry.next_sequence_for(expanded), Some(1));
        assert_eq!(registry.next_sequence_for(alias), Some(1));
        assert_eq!(registry.next_sequences.get("bench/*/*"), Some(&2));
        assert_eq!(registry.next_sequences.len(), 1);
    }

    #[test]
    fn should_start_new_selector_generation_at_one_after_last_unsubscribe() {
        // Arrange
        let mut registry = registry();
        let old_id = add(&mut registry, 1, "stream://bench/events/orders");
        assert_eq!(registry.allocate_sequence("bench/events/orders"), Some(1));
        registry.remove(old_id);

        // Act
        let new_id = add(&mut registry, 2, "stream://bench/events/orders");

        // Assert
        assert_eq!(registry.next_sequence_for(new_id), Some(1));
        assert_eq!(registry.next_sequences.len(), 1);
    }

    #[test]
    fn should_keep_original_start_sequence_for_idempotent_registration() {
        // Arrange
        let mut registry = registry();
        let id = add(&mut registry, 1, "stream://bench/events/orders");
        assert_eq!(registry.allocate_sequence("bench/events/orders"), Some(1));

        // Act
        let repeated = add(&mut registry, 1, "stream://bench/events/orders");

        // Assert
        assert_eq!(repeated, id);
        assert_eq!(registry.next_sequence_for(repeated), Some(1));
    }
}
