//! The leases one family holds, and when the next of them can expire.

use super::model::SinkLeaseState;
use crate::domain::protocol::LeaseKey;
use std::collections::BTreeMap;
use std::ops::RangeBounds;
use std::time::Instant;

/// Held leases ordered by [`LeaseKey`], which `LIST` relies on to scan them in
/// route order (see `LeaseListSnapshot`).
#[derive(Default)]
pub(super) struct HeldLeases {
    leases: BTreeMap<LeaseKey, SinkLeaseState>,
    /// No held lease expires before this. A renewal or release can leave it too
    /// early, which costs one extra scan and never delays an expiry.
    earliest_expiry: Option<Instant>,
}

impl HeldLeases {
    pub(super) fn len(&self) -> usize {
        self.leases.len()
    }

    pub(super) fn get(&self, key: &LeaseKey) -> Option<&SinkLeaseState> {
        self.leases.get(key)
    }

    pub(super) fn contains_key(&self, key: &LeaseKey) -> bool {
        self.leases.contains_key(key)
    }

    pub(super) fn range(
        &self,
        range: impl RangeBounds<LeaseKey>,
    ) -> impl Iterator<Item = (&LeaseKey, &SinkLeaseState)> {
        self.leases.range(range)
    }

    pub(super) fn insert(&mut self, key: LeaseKey, state: SinkLeaseState) {
        self.expect_expiry(state.expiry);
        self.leases.insert(key, state);
    }

    /// Move a held lease's expiry, in either direction.
    pub(super) fn set_expiry(
        &mut self,
        key: &LeaseKey,
        expiry: Instant,
    ) -> Option<&SinkLeaseState> {
        self.expect_expiry(expiry);
        let state = self.leases.get_mut(key)?;
        state.expiry = expiry;
        Some(state)
    }

    pub(super) fn remove(&mut self, key: &LeaseKey) -> Option<SinkLeaseState> {
        self.leases.remove(key)
    }

    /// Remove every lease that has expired by `now`, in key order. The leases
    /// are scanned only once one of them can have expired.
    pub(super) fn take_expired(&mut self, now: Instant) -> Vec<(LeaseKey, SinkLeaseState)> {
        if self.earliest_expiry.is_none_or(|earliest| earliest > now) {
            return Vec::new();
        }
        let expired = self
            .leases
            .extract_if(.., |_, state| state.expiry <= now)
            .collect();
        self.earliest_expiry = self.leases.values().map(|state| state.expiry).min();
        expired
    }

    fn expect_expiry(&mut self, expiry: Instant) {
        self.earliest_expiry = Some(
            self.earliest_expiry
                .map_or(expiry, |earliest| earliest.min(expiry)),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::admin::LeaseRecord;
    use fitz_core::runtime::routing::RouteFamily;
    use std::sync::Arc;
    use std::time::Duration;

    fn key(resource: &str) -> LeaseKey {
        LeaseKey::from_parts(RouteFamily::new(1), "acme", "locks", resource)
    }

    fn hold(leases: &mut HeldLeases, resource: &str, expiry: Instant) {
        let state = SinkLeaseState {
            owner_session_id: 7,
            expiry,
            record: Arc::new(LeaseRecord::new("owner".to_string(), 1, expiry, expiry)),
        };
        leases.insert(key(resource), state);
    }

    fn take_expired(leases: &mut HeldLeases, now: Instant) -> Vec<LeaseKey> {
        let expired = leases.take_expired(now);
        expired.into_iter().map(|(key, _)| key).collect()
    }

    #[test]
    fn should_take_each_lease_once_its_own_expiry_passes() {
        // Arrange
        let start = Instant::now();
        let mut leases = HeldLeases::default();
        hold(&mut leases, "late", start + Duration::from_secs(20));
        hold(&mut leases, "early", start + Duration::from_secs(10));

        // Act
        let before = take_expired(&mut leases, start);
        let first = take_expired(&mut leases, start + Duration::from_secs(10));
        let second = take_expired(&mut leases, start + Duration::from_secs(20));

        // Assert
        assert_eq!(before, []);
        assert_eq!(first, [key("early")]);
        assert_eq!(second, [key("late")]);
        assert_eq!(leases.len(), 0);
    }

    #[test]
    fn should_expire_at_the_new_time_when_expiry_moves_either_way() {
        // Arrange
        let start = Instant::now();
        let mut leases = HeldLeases::default();
        hold(&mut leases, "extended", start + Duration::from_secs(10));
        hold(&mut leases, "shortened", start + Duration::from_secs(30));

        // Act
        leases.set_expiry(&key("extended"), start + Duration::from_secs(40));
        leases.set_expiry(&key("shortened"), start + Duration::from_secs(5));
        let shortened = take_expired(&mut leases, start + Duration::from_secs(5));
        let not_yet = take_expired(&mut leases, start + Duration::from_secs(39));
        let extended = take_expired(&mut leases, start + Duration::from_secs(40));

        // Assert
        assert_eq!(shortened, [key("shortened")]);
        assert_eq!(not_yet, []);
        assert_eq!(extended, [key("extended")]);
    }
}
