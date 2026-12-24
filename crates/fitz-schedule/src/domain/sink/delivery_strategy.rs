//! Whose turn it is among the subscribers of a single-delivery schedule.
//!
//! A schedule that at most [`MAX_OWN_PLACES`] registrations match keeps their
//! places itself. Above that, one number per registration in [`SharedPlaces`]
//! serves every schedule, and each schedule only remembers how far it has got.

use std::collections::{BTreeMap, HashMap};

/// The most registrations for which a schedule keeps a queue of its own. It
/// bounds the memory that the turns of one schedule take.
pub(super) const MAX_OWN_PLACES: usize = 16;

/// How many places of subscribers that left are kept for others to take over:
/// enough for the clients of one route to restart together.
const MAX_VACATED_PLACES: usize = 64;

/// The queue in which the subscribers of one route take their turns.
///
/// What follows holds while the route keeps its own queue. After more than
/// [`MAX_OWN_PLACES`] registrations have matched it once, it takes them in the
/// order of [`SharedPlaces`] instead, until no registration matches it.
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
    /// Set once the route takes its turns from [`SharedPlaces`]: the lowest
    /// place that has not had its turn in this round. Nothing above is used
    /// from then on.
    shared_from: Option<u64>,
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
    /// turns, from whichever queue the route uses.
    pub(super) fn turns(&mut self, shared: &mut SharedPlaces, present: &[u64]) -> Vec<u64> {
        if self.shared_from.is_none() && present.len() <= MAX_OWN_PLACES {
            return self.next_turns(present);
        }
        shared.seat_arrivals();
        let from = match self.shared_from {
            Some(from) => from,
            None => {
                // Whoever was next in the own queue stays next.
                let next = self.next_turns(present)[0];
                *self = Self::default();
                *self.shared_from.insert(shared.place_of(next))
            }
        };
        let mut order: Vec<_> = present
            .iter()
            .map(|id| {
                let place = shared.place_of(*id);
                (place < from, place, *id)
            })
            .collect();
        order.sort_unstable();
        order.into_iter().map(|(_, _, id)| id).collect()
    }

    /// Record that the first `tried` of [`Self::turns`] had their turns.
    pub(super) fn take_turns(&mut self, shared: &SharedPlaces, tried: &[u64]) {
        match (&mut self.shared_from, tried.last()) {
            (Some(from), Some(last)) => *from = shared.place_of(*last).saturating_add(1),
            _ => self.move_to_back(tried),
        }
    }

    /// How many places this route remembers by itself.
    #[cfg(test)]
    pub(super) fn remembered_places(&self) -> usize {
        self.places.len() + self.vacated.len()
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

/// The order in which the registrations of a route family take turns on the
/// routes that too many of them match to keep a queue each.
///
/// Every registration has a place, and a route goes round the places of those
/// that match it. A registration that stays keeps its place, so it has its turn
/// once in every round. A new one takes over a place that a registration of the
/// same pattern vacated, the last one first, so that a client that reconnects
/// normally gets its own back. Otherwise its place is after all others.
///
/// A vacated place is kept while a route may still go past it. Dropping it
/// earlier would give a returning client a new place every time, and enough of
/// those ahead of a registration that stays would take all its turns.
#[derive(Debug, Default)]
pub(super) struct SharedPlaces {
    places: HashMap<u64, u64>,
    next_place: u64,
    /// Registrations without a place yet, with their patterns. They get one at
    /// the next delivery, so that all that left until then have vacated theirs.
    arrived: BTreeMap<u64, String>,
    /// Vacated places by pattern, those vacated last at the end.
    vacated: HashMap<String, Vec<u64>>,
}

impl SharedPlaces {
    pub(super) fn join(&mut self, subscriber: u64, pattern: &str) {
        self.arrived.insert(subscriber, pattern.to_string());
    }

    pub(super) fn leave(&mut self, subscriber: u64, pattern: &str) {
        self.arrived.remove(&subscriber);
        if let Some(place) = self.places.remove(&subscriber) {
            self.vacated
                .entry(pattern.to_string())
                .or_default()
                .push(place);
        }
    }

    /// Drop the vacated places of a pattern that no route goes past any more.
    pub(super) fn forget_pattern(&mut self, pattern: &str) {
        self.vacated.remove(pattern);
    }

    fn seat_arrivals(&mut self) {
        let mut without_one = Vec::new();
        for (subscriber, pattern) in std::mem::take(&mut self.arrived).into_iter().rev() {
            match self.vacated.get_mut(&pattern).and_then(Vec::pop) {
                Some(place) => {
                    self.places.insert(subscriber, place);
                }
                None => without_one.push(subscriber),
            }
        }
        for subscriber in without_one.into_iter().rev() {
            self.places.insert(subscriber, self.next_place);
            self.next_place += 1;
        }
    }

    fn place_of(&self, subscriber: u64) -> u64 {
        // Every live registration has one after `seat_arrivals`.
        self.places.get(&subscriber).copied().unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "delivery_strategy_tests.rs"]
mod tests;
