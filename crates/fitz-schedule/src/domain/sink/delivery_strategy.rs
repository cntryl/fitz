//! Pure recipient selection for schedule delivery modes.

use crate::domain::ScheduleDeliveryMode;

pub(super) struct DeliveryStrategy {
    recipients: Vec<u64>,
    stop_after_first_success: bool,
}

impl DeliveryStrategy {
    /// `start` is the index of the candidate that is offered a single delivery
    /// first.
    pub(super) fn select_recipients(
        mode: ScheduleDeliveryMode,
        candidates: &[u64],
        start: usize,
    ) -> Self {
        match mode {
            ScheduleDeliveryMode::Broadcast => Self {
                recipients: candidates.to_vec(),
                stop_after_first_success: false,
            },
            ScheduleDeliveryMode::Single => {
                let recipients = (0..candidates.len())
                    .map(|offset| candidates[(start + offset) % candidates.len()])
                    .collect();
                Self {
                    recipients,
                    stop_after_first_success: true,
                }
            }
        }
    }

    pub(super) fn recipients(&self) -> &[u64] {
        &self.recipients
    }

    pub(super) fn stops_after_success(&self) -> bool {
        self.stop_after_first_success
    }
}

/// Whose turn it is for the single deliveries of one route.
///
/// Subscribers take turns in rounds, in the order of their subscription IDs.
/// Naming subscribers by ID instead of by position keeps everyone's turn when
/// others leave.
///
/// A client that reconnects gets a new, higher ID, so its ID alone cannot tell
/// how long it has been waiting. All subscribers that arrived during the round
/// therefore wait together: normally until the round is over, but no longer than
/// one round's worth of occurrences. Without that limit, a client that is often
/// away when the round ends would never be served. And serving newcomers at once
/// would let a client that reconnects before every occurrence take them all.
///
/// The default starts with the lowest ID.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct RoundRobinCursor {
    /// The ID served last in this round, or 0 when the round has just begun.
    last_served: u64,
    /// The highest ID when the round began. Higher ones are newcomers.
    newest_member: u64,
    /// Occurrences since a newcomer was last served that went to a member
    /// although a newcomer was there.
    passed_over: usize,
}

impl RoundRobinCursor {
    /// The index of the candidate whose turn it is. `candidates` are in
    /// ascending order.
    pub(super) fn next(&self, candidates: &[u64]) -> usize {
        let members = self.count_members(candidates);
        if members < candidates.len() && self.passed_over >= members {
            return members;
        }
        let next = candidates.partition_point(|id| *id <= self.last_served);
        if next < candidates.len() {
            next
        } else {
            0
        }
    }

    /// Record that it was the turn of the candidate at `turn`, and that the one
    /// at `served` took the delivery.
    pub(super) fn advance(&mut self, candidates: &[u64], turn: usize, served: usize) {
        let (Some(newest), Some(&served_id)) = (candidates.last(), candidates.get(served)) else {
            return;
        };
        let members = self.count_members(candidates);
        let newcomers_turn = turn >= members;
        if newcomers_turn || served >= members {
            self.passed_over = 0;
        } else if members < candidates.len() {
            self.passed_over += 1;
        }
        let members_waiting = candidates[..members]
            .last()
            .is_some_and(|member| *member > self.last_served);
        if newcomers_turn && members_waiting {
            // The round goes on where it was.
            return;
        }

        let new_round = self.last_served == 0 || served_id <= self.last_served;
        if new_round || served >= members {
            self.newest_member = *newest;
        }
        let round_is_over = newcomers_turn && served_id == *newest;
        self.last_served = if round_is_over { 0 } else { served_id };
    }

    fn count_members(&self, candidates: &[u64]) -> usize {
        candidates.partition_point(|id| *id <= self.newest_member)
    }
}

/// Index of the first recipient of a route that has not delivered before.
///
/// Starting every unseen route at 0 sends every first-time Single schedule to
/// the same subscriber: the cursor is per route, so a fleet of one-shot
/// schedules never rotates at all. Seeding from the route spreads them
/// deterministically while later fires still advance the stored cursor.
pub(super) fn initial_recipient(route: &str, candidates: usize) -> usize {
    use std::hash::{Hash, Hasher};

    let mut hasher = rustc_hash::FxHasher::default();
    route.hash(&mut hasher);
    usize::try_from(hasher.finish()).unwrap_or(usize::MAX) % candidates.max(1)
}

#[cfg(test)]
#[path = "delivery_strategy_tests.rs"]
mod tests;
