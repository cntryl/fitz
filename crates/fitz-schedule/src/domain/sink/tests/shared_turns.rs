//! Turns on schedules that more registrations match than a schedule keeps
//! places for.

use super::super::delivery_strategy::{RoundRobinCursor, MAX_OWN_PLACES};
use super::super::model::{ScheduleSubscription, ScheduleSubscriptionSet};
use super::*;
use fitz_core::runtime::matcher::Pattern;
use proptest::prelude::*;
use std::collections::{BTreeMap, HashMap};

const ROUTES: [&str; 3] = [
    "schedule://acme/jobs/nightly/run",
    "schedule://acme/jobs/weekly/run",
    "schedule://globex/jobs/nightly/run",
];
/// The first matches every route, the others one each.
const PATTERNS: [&str; 3] = ["schedule://**", ROUTES[0], ROUTES[1]];

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

fn subscribe(set: &mut ScheduleSubscriptionSet, id: u64, pattern: &str) {
    set.insert(
        family(),
        ScheduleSubscription {
            pattern: Pattern::new(pattern),
            session_id: id,
            subscription_id: id,
            subscriber: RouteAddress::new(family(), Route::new("inbox://session/1")),
        },
    );
}

/// The registrations that match `route`, in the order of their turns.
fn turns(set: &mut ScheduleSubscriptionSet, route: &str) -> Vec<u64> {
    let mut present = set.matching_ids(family(), route);
    present.sort_unstable();
    if present.is_empty() {
        return present;
    }
    set.round_robin_cursors
        .entry(route.to_string())
        .or_insert_with(|| RoundRobinCursor::for_new_route(route, &present))
        .turns(&mut set.places, &present)
}

/// Offer one occurrence of `route`, refused by the first `refusals`.
fn deliver_after(set: &mut ScheduleSubscriptionSet, route: &str, refusals: usize) -> Option<u64> {
    let order = turns(set, route);
    let taker = *order.get(refusals)?;
    set.round_robin_cursors
        .get_mut(route)?
        .take_turns(&set.places, &order[..=refusals]);
    Some(taker)
}

fn deliver(set: &mut ScheduleSubscriptionSet, route: &str) -> Option<u64> {
    deliver_after(set, route, 0)
}

/// What each route remembers, after each has delivered three times.
fn remembered_places(subscribers: u64) -> Vec<usize> {
    let mut set = ScheduleSubscriptionSet::new();
    for id in 1..=subscribers {
        subscribe(&mut set, id, PATTERNS[0]);
    }
    for _ in 0..3 {
        for route in ROUTES {
            deliver(&mut set, route);
        }
    }
    ROUTES
        .iter()
        .map(|route| set.round_robin_cursors[*route].remembered_places())
        .collect()
}

#[test]
fn should_remember_a_bounded_number_of_places_for_each_schedule() {
    // Arrange
    let sizes = [1, MAX_OWN_PLACES as u64, 100, 1_000];

    // Act
    let remembered = sizes.map(remembered_places);

    // Assert
    assert_eq!(
        remembered,
        [vec![1; 3], vec![MAX_OWN_PLACES; 3], vec![0; 3], vec![0; 3]]
    );
}

#[test]
fn should_give_the_next_turn_to_the_one_after_a_stand_in_when_places_are_shared() {
    // Arrange
    let mut set = ScheduleSubscriptionSet::new();
    for id in 1..=40 {
        subscribe(&mut set, id, PATTERNS[0]);
    }
    let order = turns(&mut set, ROUTES[0]);

    // Act
    let taker = deliver_after(&mut set, ROUTES[0], 2);
    let next = turns(&mut set, ROUTES[0]);

    // Assert
    assert_eq!(taker, Some(order[2]));
    assert_eq!(next[0], order[3]);
}

#[test]
fn should_give_a_reconnecting_client_its_own_place_back_when_places_are_shared() {
    // Arrange
    let mut set = ScheduleSubscriptionSet::new();
    for id in 1..=40 {
        subscribe(&mut set, id, PATTERNS[0]);
    }
    let order = turns(&mut set, ROUTES[0]);

    // Act
    set.remove_session(family(), order[1]);
    subscribe(&mut set, 41, PATTERNS[0]);
    let served = [(); 3].map(|()| deliver(&mut set, ROUTES[0]));

    // Assert
    assert_eq!(served, [Some(order[0]), Some(41), Some(order[2])]);
}

/// The same rules in their simplest form: seats in a fixed order, and for each
/// route the seat that it served last.
#[derive(Default)]
struct Model {
    seats: BTreeMap<u64, u64>,
    next_seat: u64,
    free: HashMap<usize, Vec<u64>>,
    arrived: Vec<(u64, usize)>,
    pattern_of: HashMap<u64, usize>,
    served_last: HashMap<&'static str, u64>,
}

impl Model {
    fn join(&mut self, id: u64, pattern: usize) {
        self.arrived.push((id, pattern));
        self.pattern_of.insert(id, pattern);
    }

    fn leave(&mut self, id: u64) {
        let pattern = self.pattern_of.remove(&id).expect("registered");
        self.arrived.retain(|(other, _)| *other != id);
        let seat = self.seats.iter().find(|(_, holder)| **holder == id);
        if let Some(seat) = seat.map(|(seat, _)| *seat) {
            self.seats.remove(&seat);
            self.free.entry(pattern).or_default().push(seat);
        }
    }

    /// Newcomers take over free seats, the latest the last one freed. Those
    /// left over sit down after everybody, in the order they came.
    fn seat_arrivals(&mut self) {
        let mut standing = Vec::new();
        while let Some((id, pattern)) = self.arrived.pop() {
            match self.free.get_mut(&pattern).and_then(Vec::pop) {
                Some(seat) => {
                    self.seats.insert(seat, id);
                }
                None => standing.push(id),
            }
        }
        for id in standing.into_iter().rev() {
            self.seats.insert(self.next_seat, id);
            self.next_seat += 1;
        }
    }

    fn matches(&self, id: u64, route: &str) -> bool {
        Pattern::new(PATTERNS[self.pattern_of[&id]]).matches_str(route)
    }

    /// Who is next on a route that has served before.
    fn next(&self, route: &str) -> Option<u64> {
        let last = *self.served_last.get(route)?;
        self.seats
            .range(last + 1..)
            .chain(self.seats.range(..=last))
            .map(|(_, id)| *id)
            .find(|id| self.matches(*id, route))
    }

    fn served(&mut self, route: &'static str, id: u64) {
        let seat = self.seats.iter().find(|(_, holder)| **holder == id);
        let seat = *seat.expect("seated").0;
        self.served_last.insert(route, seat);
    }
}

/// Connect the client if it is away, and disconnect it if it is there.
fn toggle(
    set: &mut ScheduleSubscriptionSet,
    model: &mut Model,
    connected: &mut BTreeMap<usize, u64>,
    next_id: &mut u64,
    client: usize,
) {
    if let Some(id) = connected.remove(&client) {
        set.remove_session(family(), id);
        model.leave(id);
    } else {
        let pattern = client % PATTERNS.len();
        subscribe(set, *next_id, PATTERNS[pattern]);
        model.join(*next_id, pattern);
        connected.insert(client, *next_id);
        *next_id += 1;
    }
}

proptest! {
    /// More than `MAX_OWN_PLACES` clients that match everything stay, while
    /// others, which match some or all of the routes, join, leave and
    /// reconnect between the occurrences of three routes.
    #[test]
    fn should_take_turns_like_a_ring_of_seats_while_subscribers_come_and_go(
        steps in prop::collection::vec(
            (prop::collection::vec(0_usize..12, 0..10), 0..ROUTES.len()),
            1..150,
        ),
    ) {
        // Arrange
        let mut set = ScheduleSubscriptionSet::new();
        let mut model = Model::default();
        let mut connected = BTreeMap::new();
        let mut next_id = 1;
        for _ in 0..=MAX_OWN_PLACES {
            subscribe(&mut set, next_id, PATTERNS[0]);
            model.join(next_id, 0);
            next_id += 1;
        }
        // A route's first turn goes wherever its name puts it.
        model.seat_arrivals();
        for route in ROUTES {
            let first = deliver(&mut set, route).expect("somebody stays");
            model.served(route, first);
        }

        for (toggles, route) in steps {
            for client in toggles {
                toggle(&mut set, &mut model, &mut connected, &mut next_id, client);
            }
            let route = ROUTES[route];
            model.seat_arrivals();
            let expected = model.next(route);

            // Act
            let served = deliver(&mut set, route).expect("somebody stays");

            // Assert
            prop_assert_eq!(Some(served), expected);
            model.served(route, served);
        }
    }

    /// A route that moves to the shared places must not make a subscriber that
    /// stays wait longer than two rounds, however the number of subscribers
    /// swings around the limit.
    #[test]
    fn should_give_a_turn_within_two_rounds_around_the_limit_of_own_places(
        steps in prop::collection::vec(prop::collection::vec(0_usize..8, 0..6), 1..200),
    ) {
        // Arrange
        let mut set = ScheduleSubscriptionSet::new();
        for id in 1..MAX_OWN_PLACES as u64 {
            subscribe(&mut set, id, PATTERNS[0]);
        }
        let mut connected = BTreeMap::new();
        let mut next_id = 100;
        let mut passed_over: HashMap<u64, usize> = HashMap::new();
        let most = MAX_OWN_PLACES - 1 + 8;

        for toggles in steps {
            for client in toggles {
                if let Some(id) = connected.remove(&client) {
                    set.remove_session(family(), id);
                } else {
                    subscribe(&mut set, next_id, PATTERNS[0]);
                    connected.insert(client, next_id);
                    next_id += 1;
                }
            }

            // Act
            let served = deliver(&mut set, ROUTES[0]).expect("somebody stays");

            // Assert
            passed_over.remove(&served);
            for id in (1..MAX_OWN_PLACES as u64).filter(|id| *id != served) {
                let waited = passed_over.entry(id).or_default();
                *waited += 1;
                prop_assert!(*waited < 2 * most, "{} had no turn in {} occurrences", id, waited);
            }
        }
    }
}
