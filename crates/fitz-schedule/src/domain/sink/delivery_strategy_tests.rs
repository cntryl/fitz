use super::*;
use proptest::prelude::*;
use std::collections::{BTreeMap, HashMap};

#[test]
fn should_spread_first_delivery_of_distinct_routes_across_subscribers() {
    // Arrange
    // Every one of these routes is firing for the first time. If each began
    // with the same subscriber, one client would absorb the whole fleet's load.
    let subscribers = [10_u64, 20, 30, 40];

    // Act
    let chosen: Vec<_> = (0..200)
        .map(|index| format!("schedule://acme/jobs/one-shot-{index:04}/run"))
        .map(|route| RoundRobinCursor::for_new_route(&route, &subscribers))
        .map(|mut cursor| cursor.next_turns(&subscribers)[0])
        .collect();

    // Assert
    for subscriber in subscribers {
        let share = chosen
            .iter()
            .filter(|picked| **picked == subscriber)
            .count();
        assert!(
            share > 0,
            "subscriber {subscriber} received none of {} first deliveries",
            chosen.len()
        );
    }
}

/// Offer one occurrence to `present` and return the ID that took it.
fn deliver(cursor: &mut RoundRobinCursor, present: &[u64]) -> u64 {
    let next = cursor.next_turns(present)[0];
    cursor.move_to_back(&[next]);
    next
}

#[test]
fn should_keep_the_order_of_the_others_when_a_subscriber_leaves() {
    // Arrange
    let mut cursor = RoundRobinCursor::default();

    // Act
    let served = [
        deliver(&mut cursor, &[1, 2, 3, 4]),
        deliver(&mut cursor, &[2, 3, 4]),
        deliver(&mut cursor, &[2, 4]),
        deliver(&mut cursor, &[2, 4]),
    ];

    // Assert
    assert_eq!(served, [1, 2, 4, 2]);
}

#[test]
fn should_give_the_next_turn_to_the_one_after_a_subscriber_that_stood_in() {
    // Arrange: 1 refuses, and 2 accepts.
    let present = [1, 2, 3];
    let mut cursor = RoundRobinCursor::default();
    let order = cursor.next_turns(&present);
    cursor.move_to_back(&order[..2]);

    // Act
    let next = cursor.next_turns(&present);

    // Assert
    assert_eq!(next, [3, 1, 2]);
}

#[test]
fn should_keep_a_bounded_number_of_vacated_places() {
    // Arrange
    let many: Vec<_> = (1..=1_000).collect();
    let mut cursor = RoundRobinCursor::default();
    cursor.next_turns(&many);

    // Act
    cursor.next_turns(&many[..1]);

    // Assert
    assert_eq!(cursor.vacated.len(), MAX_VACATED_PLACES);
    assert!(cursor.vacated.capacity() <= MAX_VACATED_PLACES);
}

proptest! {
    #[test]
    fn should_serve_a_stable_set_in_turn(
        ids in prop::collection::btree_set(1_u64..1_000, 1..8),
        first in any::<prop::sample::Index>(),
    ) {
        // Arrange
        let ids: Vec<_> = ids.into_iter().collect();
        let first = first.index(ids.len());
        let mut cursor = RoundRobinCursor::default();
        cursor.next_turns(&ids);
        cursor.move_to_back(&ids[..first]);

        // Act
        let served: Vec<_> = (0..ids.len() * 3).map(|_| deliver(&mut cursor, &ids)).collect();

        // Assert
        let expected: Vec<_> = ids.iter().cycle().skip(first).take(served.len()).copied().collect();
        prop_assert_eq!(served, expected);
    }

    /// The guarantee for a subscriber that stays, whoever else comes and goes.
    /// Each step connects or disconnects some of ten clients before the next
    /// occurrence. A client that does both comes back with a new ID.
    #[test]
    fn should_give_a_turn_within_as_many_occurrences_as_there_are_subscribers(
        steps in prop::collection::vec(prop::collection::vec(0_usize..10, 0..12), 1..120),
    ) {
        // Arrange
        let mut cursor = RoundRobinCursor::default();
        let mut connected: BTreeMap<usize, u64> = BTreeMap::new();
        let mut next_id = 1;
        // How many subscribers each occurrence had that passed one over.
        let mut passed_over: HashMap<u64, Vec<usize>> = HashMap::new();

        for toggles in steps {
            for client in toggles {
                if connected.remove(&client).is_none() {
                    connected.insert(client, next_id);
                    next_id += 1;
                }
            }
            let mut present: Vec<_> = connected.values().copied().collect();
            present.sort_unstable();
            if present.is_empty() {
                // The broker forgets the cursor of a route nobody watches.
                cursor = RoundRobinCursor::default();
                continue;
            }

            // Act
            let served = deliver(&mut cursor, &present);

            // Assert
            passed_over.remove(&served);
            for id in present.iter().filter(|id| **id != served) {
                let crowds = passed_over.entry(*id).or_default();
                crowds.push(present.len());
                let mut most = 0;
                for (occurrences, crowd) in (1..).zip(crowds.iter().rev()) {
                    most = most.max(*crowd);
                    prop_assert!(
                        occurrences < most,
                        "{} had no turn in {} occurrences with {} subscribers", id, occurrences, most
                    );
                }
            }
        }
    }
}

/// One client comes and goes in a repeating pattern beside subscribers that
/// stay. Over all patterns up to seven occurrences long, nobody may be squeezed
/// out, whether the client reconnects for each occurrence or stays while the
/// pattern keeps it present.
#[test]
fn should_give_everyone_a_fair_share_when_one_client_keeps_reconnecting() {
    // Arrange
    let mut worst_client = f64::INFINITY;
    let mut worst_stable = f64::INFINITY;

    // Act
    for stable in 1..=5_u32 {
        for period in 1..=7_u32 {
            for pattern in 1_u32..1 << period {
                for reconnects_each_time in [true, false] {
                    let share = shares(stable, period, pattern, reconnects_each_time);
                    worst_client = worst_client.min(share.client);
                    worst_stable = worst_stable.min(share.stable);
                }
            }
        }
    }

    // Assert: shares are relative to an even split of every occurrence among
    // those present.
    assert!(worst_client > 0.9, "the client got {worst_client:.2}");
    assert!(
        worst_stable > 0.6,
        "a stable subscriber got {worst_stable:.2}"
    );
}

struct Shares {
    client: f64,
    stable: f64,
}

fn shares(stable: u32, period: u32, pattern: u32, reconnects_each_time: bool) -> Shares {
    let occurrences = period * 60;
    let mut cursor = RoundRobinCursor::default();
    let mut present: Vec<u64> = (1..=u64::from(stable)).collect();
    let mut served = vec![0_u32; stable as usize + 1];
    let (mut even_client, mut even_stable) = (0.0, 0.0);
    let mut next_id = 100;
    for occurrence in 0..occurrences {
        let connected = pattern >> (occurrence % period) & 1 == 1;
        if !connected || reconnects_each_time {
            present.truncate(stable as usize);
        }
        if connected && present.len() == stable as usize {
            present.push(next_id);
            next_id += 1;
        }
        let id = deliver(&mut cursor, &present);
        let turn = present.binary_search(&id).expect("a subscriber is served");
        served[turn] += 1;
        if connected {
            even_client += 1.0 / f64::from(stable + 1);
            even_stable += 1.0 / f64::from(stable + 1);
        } else {
            even_stable += 1.0 / f64::from(stable);
        }
    }
    let least = served[..stable as usize].iter().min().copied();
    Shares {
        client: f64::from(served[stable as usize]) / even_client,
        stable: f64::from(least.unwrap_or_default()) / even_stable,
    }
}
