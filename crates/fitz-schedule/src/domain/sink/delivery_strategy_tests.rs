use super::*;
use proptest::prelude::*;

#[test]
fn should_spread_first_delivery_of_distinct_routes_across_subscribers() {
    // Arrange
    // Every one of these routes is firing for the first time, so each has no
    // stored cursor. If unseen routes start at zero they all choose the same
    // subscriber and one client absorbs the entire fleet's load.
    let candidates = [10_u64, 20, 30, 40];

    // Act
    let chosen: Vec<_> = (0..200)
        .map(|index| format!("schedule://acme/jobs/one-shot-{index:04}/run"))
        .map(|route| {
            let start = initial_recipient(&route, candidates.len());
            DeliveryStrategy::select_recipients(ScheduleDeliveryMode::Single, &candidates, start)
                .recipients()[0]
        })
        .collect();

    // Assert
    for candidate in candidates {
        let share = chosen.iter().filter(|picked| **picked == candidate).count();
        assert!(
            share > 0,
            "subscriber {candidate} received none of {} first deliveries",
            chosen.len()
        );
    }
}

#[test]
fn should_rotate_single_delivery_candidates_without_router() {
    // Arrange
    let candidates = [10, 20, 30];

    // Act
    let selected =
        DeliveryStrategy::select_recipients(ScheduleDeliveryMode::Single, &candidates, 1);

    // Assert
    assert_eq!(selected.recipients(), &[20, 30, 10]);
    assert!(selected.stops_after_success());
}

/// Offer one occurrence to `present` and return the ID that took it.
fn deliver(cursor: &mut RoundRobinCursor, present: &[u64]) -> u64 {
    let turn = cursor.next(present);
    cursor.advance(present, turn, turn);
    present[turn]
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
    // Arrange: it is 1's turn, but only 2 accepts.
    let present = [1, 2, 3];
    let mut cursor = RoundRobinCursor::default();
    cursor.advance(&present, cursor.next(&present), 1);

    // Act
    let next = deliver(&mut cursor, &present);

    // Assert
    assert_eq!(next, 3);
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
        cursor.advance(&ids, first, first);

        // Act
        let served: Vec<_> = (0..ids.len() * 3).map(|_| deliver(&mut cursor, &ids)).collect();

        // Assert
        let expected: Vec<_> = ids.iter().cycle().skip(first + 1).take(served.len()).copied().collect();
        prop_assert_eq!(served, expected);
    }
}

/// One client comes and goes in a repeating pattern beside subscribers that
/// stay. Over all patterns up to ten occurrences long, nobody may be squeezed
/// out, whether the client reconnects for each occurrence or stays while the
/// pattern keeps it present.
#[test]
fn should_give_everyone_a_fair_share_when_one_client_keeps_reconnecting() {
    // Arrange
    let mut worst_client = f64::INFINITY;
    let mut worst_stable = f64::INFINITY;

    // Act
    for stable in 1..=5_u32 {
        for period in 1..=10_u32 {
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
    assert!(worst_client > 0.5, "the client got {worst_client:.2}");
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
        let turn = cursor.next(&present);
        cursor.advance(&present, turn, turn);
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
