//! The leases one family holds, and when each of them comes due.

use super::deadlines::Deadlines;
use super::model::SinkLeaseState;
use crate::domain::protocol::LeaseKey;
use std::collections::BTreeMap;
use std::ops::RangeBounds;
use std::time::Instant;

struct HeldLease {
    state: SinkLeaseState,
    /// When the sweep next looks at this lease, never after it expires. A
    /// renewal leaves this alone, and the sweep moves it on when it comes due.
    deadline: Instant,
}

/// Held leases ordered by [`LeaseKey`], which `LIST` relies on to scan them in
/// route order (see `LeaseListSnapshot`).
#[derive(Default)]
pub(super) struct HeldLeases {
    leases: BTreeMap<LeaseKey, HeldLease>,
    deadlines: Deadlines<LeaseKey>,
}

impl HeldLeases {
    pub(super) fn len(&self) -> usize {
        self.leases.len()
    }

    pub(super) fn get(&self, key: &LeaseKey) -> Option<&SinkLeaseState> {
        self.leases.get(key).map(|held| &held.state)
    }

    pub(super) fn contains_key(&self, key: &LeaseKey) -> bool {
        self.leases.contains_key(key)
    }

    pub(super) fn range(
        &self,
        range: impl RangeBounds<LeaseKey>,
    ) -> impl Iterator<Item = (&LeaseKey, &SinkLeaseState)> {
        self.leases
            .range(range)
            .map(|(key, held)| (key, &held.state))
    }

    pub(super) fn insert(&mut self, key: LeaseKey, state: SinkLeaseState) {
        let deadline = state.expiry;
        self.deadlines.push(deadline, key.clone());
        self.leases.insert(key, HeldLease { state, deadline });
        self.drop_leftover_deadlines();
    }

    /// Renew a held lease, which can move its expiry in either direction.
    /// Returns whether the lease is held.
    pub(super) fn renew(&mut self, key: &LeaseKey, expiry: Instant) -> bool {
        let Some(held) = self.leases.get_mut(key) else {
            return false;
        };
        held.state.expiry = expiry;
        held.state.record.renew(expiry);
        if expiry < held.deadline {
            held.deadline = expiry;
            self.deadlines.push(expiry, key.clone());
            self.drop_leftover_deadlines();
        }
        true
    }

    pub(super) fn remove(&mut self, key: &LeaseKey) -> Option<SinkLeaseState> {
        let held = self.leases.remove(key)?;
        self.drop_leftover_deadlines();
        Some(held.state)
    }

    /// Remove every lease that has expired by `now`, earliest deadline first.
    pub(super) fn take_expired(&mut self, now: Instant) -> Vec<(LeaseKey, SinkLeaseState)> {
        let mut expired = Vec::new();
        while let Some((deadline, key)) = self.deadlines.pop_due(now) {
            let held = self.leases.get_mut(&key);
            let Some(held) = held.filter(|held| held.deadline == deadline) else {
                continue;
            };
            if held.state.expiry > now {
                held.deadline = held.state.expiry;
                self.deadlines.push(held.deadline, key);
            } else if let Some(state) = self.remove(&key) {
                expired.push((key, state));
            }
        }
        expired
    }

    fn drop_leftover_deadlines(&mut self) {
        if self.deadlines.is_crowded(self.leases.len()) {
            let leases = self.leases.iter();
            self.deadlines
                .reset(leases.map(|(key, held)| (held.deadline, key.clone())));
        }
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
        leases.renew(&key("extended"), start + Duration::from_secs(40));
        leases.renew(&key("shortened"), start + Duration::from_secs(5));
        let shortened = take_expired(&mut leases, start + Duration::from_secs(5));
        let not_yet = take_expired(&mut leases, start + Duration::from_secs(39));
        let extended = take_expired(&mut leases, start + Duration::from_secs(40));

        // Assert
        assert_eq!(shortened, [key("shortened")]);
        assert_eq!(not_yet, []);
        assert_eq!(extended, [key("extended")]);
    }

    #[test]
    fn should_ignore_the_old_deadline_when_key_is_held_again() {
        // Arrange
        let start = Instant::now();
        let mut leases = HeldLeases::default();
        hold(&mut leases, "a", start + Duration::from_secs(10));
        leases.remove(&key("a"));
        hold(&mut leases, "a", start + Duration::from_secs(20));

        // Act
        let at_old_expiry = take_expired(&mut leases, start + Duration::from_secs(10));
        let at_new_expiry = take_expired(&mut leases, start + Duration::from_secs(20));

        // Assert
        assert_eq!(at_old_expiry, []);
        assert_eq!(at_new_expiry, [key("a")]);
    }

    #[test]
    fn should_not_pile_up_deadlines_when_leases_churn() {
        // Arrange
        let expiry = Instant::now() + Duration::from_secs(3600);
        let mut leases = HeldLeases::default();
        for index in 0..1_000 {
            hold(&mut leases, &format!("held-{index}"), expiry);
        }

        // Act
        for index in 0..10_000 {
            hold(&mut leases, &format!("brief-{index}"), expiry);
            leases.remove(&key(&format!("brief-{index}")));
        }
        let while_held = leases.deadlines.len();
        for index in 0..1_000 {
            leases.remove(&key(&format!("held-{index}")));
        }
        let once_released = leases.deadlines.len();

        // Assert
        assert!(while_held < 2_100, "{while_held} deadlines, 1000 leases");
        assert!(once_released < 100, "{once_released} deadlines, no leases");
    }

    #[test]
    fn should_still_expire_every_lease_when_leftover_deadlines_were_dropped() {
        // Arrange
        let start = Instant::now();
        let mut leases = HeldLeases::default();
        hold(&mut leases, "renewed", start + Duration::from_secs(10));
        hold(&mut leases, "untouched", start + Duration::from_secs(20));
        leases.renew(&key("renewed"), start + Duration::from_secs(40));

        // Act
        for index in 0..100 {
            hold(
                &mut leases,
                &format!("brief-{index}"),
                start + Duration::from_secs(90),
            );
            leases.remove(&key(&format!("brief-{index}")));
        }
        let deadlines_kept = leases.deadlines.len();
        let expired = [10, 20, 40]
            .map(|elapsed| take_expired(&mut leases, start + Duration::from_secs(elapsed)));

        // Assert
        assert!(deadlines_kept < 100, "leftovers were never dropped");
        assert_eq!(
            expired,
            [vec![], vec![key("untouched")], vec![key("renewed")]]
        );
    }

    #[test]
    fn should_not_pile_up_deadlines_while_renewals_keep_shortening_a_lease() {
        // Arrange
        let start = Instant::now();
        let mut leases = HeldLeases::default();
        hold(&mut leases, "a", start + Duration::from_secs(20_000));

        // Act
        for elapsed in 0..10_000 {
            leases.renew(&key("a"), start + Duration::from_secs(19_999 - elapsed));
        }

        // Assert
        assert!(leases.deadlines.len() < 100);
    }
}
