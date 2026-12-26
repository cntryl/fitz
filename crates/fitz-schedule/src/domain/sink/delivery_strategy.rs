//! Whose turn it is among the subscribers of a single-delivery schedule.

/// How many places of subscribers that left are kept for others to take over:
/// enough for the clients of one route to restart together.
const MAX_VACATED_PLACES: usize = 64;

/// The queue in which the subscribers of one route take their turns.
///
/// Every subscriber holds a place. The place at the front has the next turn, and
/// then goes to the back. A client that reconnects gets a new, higher ID and
/// cannot be told from a new one, so a subscriber that arrives takes over the
/// place of one that left. At the back it could always be replaced before its
/// turn, and at the front it could take the turns of the others.
///
/// A subscriber that stays has a turn at least once in every N occurrences, where
/// N is the most subscribers present at one of them. A place ahead of it goes to
/// the back once at most before its own turn. And only N places are in use,
/// because those that arrive take over the places that were vacated last.
///
/// Nothing is promised to a client that reconnects. It normally gets its own place
/// back if no other subscriber left or arrived between the same two occurrences.
/// Otherwise it can get the place of another one, and have its next turn sooner or
/// later.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct RoundRobinCursor {
    /// Counts places that went to the back.
    turns: u64,
    /// The subscribers present at the last occurrence, by ascending ID.
    places: Vec<Place>,
    /// The `last_turn` of vacated places, those vacated last at the end.
    vacated: Vec<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Place {
    subscriber: u64,
    /// The value of `turns` when the place last went to the back. The lowest is
    /// at the front. New places at the back share one, and go by ID.
    last_turn: u64,
}

impl RoundRobinCursor {
    /// The queue of a route that has not delivered before.
    ///
    /// If every such route began with the lowest ID, a fleet of one-shot
    /// schedules would send everything to one subscriber. Starting at a place
    /// that depends on the route spreads them.
    pub(super) fn for_new_route(route: &str, present: &[u64]) -> Self {
        use std::hash::{Hash, Hasher};

        let mut hasher = rustc_hash::FxHasher::default();
        route.hash(&mut hasher);
        let hash = usize::try_from(hasher.finish()).unwrap_or(usize::MAX);
        let mut cursor = Self::default();
        let order = cursor.next_turns(present);
        cursor.move_to_back(&order[..hash % order.len().max(1)]);
        cursor
    }

    /// The subscribers `present`, given by ascending ID, in the order of their
    /// turns.
    pub(super) fn next_turns(&mut self, present: &[u64]) -> Vec<u64> {
        let before = std::mem::take(&mut self.places);
        let stayed = |place: &&Place| present.binary_search(&place.subscriber).is_ok();
        let arrived = present.len() - before.iter().filter(stayed).count();
        let left = before.iter().filter(|place| !stayed(place));
        self.vacated.extend(left.map(|place| place.last_turn));

        let kept = self.vacated.len().saturating_sub(arrived);
        let mut taken_over = self.vacated.split_off(kept).into_iter();
        self.places = present
            .iter()
            .map(
                |id| match before.binary_search_by_key(id, |place| place.subscriber) {
                    Ok(index) => before[index],
                    Err(_) => Place {
                        subscriber: *id,
                        last_turn: taken_over.next().unwrap_or(self.turns),
                    },
                },
            )
            .collect();
        self.vacated
            .drain(..self.vacated.len().saturating_sub(MAX_VACATED_PLACES));
        // A mass disconnect can grow the buffer far beyond the places we keep.
        self.vacated.shrink_to(MAX_VACATED_PLACES);

        let mut order = self.places.clone();
        order.sort_unstable_by_key(|place| (place.last_turn, place.subscriber));
        order.into_iter().map(|place| place.subscriber).collect()
    }

    /// Record that `subscribers` had their turns, in this order.
    pub(super) fn move_to_back(&mut self, subscribers: &[u64]) {
        for id in subscribers {
            if let Ok(index) = self
                .places
                .binary_search_by_key(id, |place| place.subscriber)
            {
                self.turns += 1;
                self.places[index].last_turn = self.turns;
            }
        }
    }
}

#[cfg(test)]
#[path = "delivery_strategy_tests.rs"]
mod tests;
