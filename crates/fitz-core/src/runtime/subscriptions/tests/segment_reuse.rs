//! Literal segments live as long as a registration that contains them.

use super::*;
use crate::runtime::matcher::{compile_registration_pattern, Pattern, PatternDepth};
use proptest::prelude::*;
use std::collections::BTreeSet;

/// Patterns and routes over a few segments, so that they often share some.
const PATTERNS: &str = "n://(([a-e]|\\*|\\*\\*)/){0,3}([a-e]|\\*|\\*\\*)";
const ROUTES: &str = "n://([a-f]/){0,3}[a-f]";

fn literals(index: &SubscriptionIndex) -> BTreeSet<&str> {
    let ids = &index.segment_interner.ids;
    ids.keys().map(String::as_str).collect()
}

fn compiled(text: &str) -> Result<Pattern, String> {
    compile_registration_pattern(text, "n", PatternDepth::Flexible)
}

#[test]
fn should_release_interned_segments_after_wildcard_registration_churn() {
    // Arrange
    let mut index = SubscriptionIndex::new();
    let f = family(1);

    // Act: one session keeps at most one live wildcard registration.
    for generation in 0..10_000_u64 {
        let pattern = route(&format!("schedule://acme/tenant-{generation}/**"));
        index.insert(f, &pattern, sub_id(generation));
        index.remove(f, &pattern, sub_id(generation));
    }

    // Assert
    assert_eq!(index.count_subscriptions(f), 0);
    assert_eq!(literals(&index), BTreeSet::new());
    assert!(index.segment_interner.free_ids.len() <= 2);
}

#[test]
fn should_release_the_segments_of_a_registration_that_was_inserted_twice() {
    // Arrange
    let mut index = SubscriptionIndex::new();
    let patterns = ["notice://acme/a/**", "notice://acme/a/*/b"].map(route);
    for pattern in patterns.iter().chain(&patterns) {
        index.insert(family(1), pattern, sub_id(1));
    }

    // Act
    for pattern in &patterns {
        index.remove(family(1), pattern, sub_id(1));
    }

    // Assert
    assert_eq!(literals(&index), BTreeSet::new());
}

#[test]
fn should_keep_the_segments_of_others_when_an_unknown_registration_is_removed() {
    // Arrange
    let mut index = SubscriptionIndex::new();
    let pattern = route("notice://acme/a/**/b");
    index.insert(family(1), &pattern, sub_id(1));

    // Act
    index.remove(family(1), &pattern, sub_id(2));
    index.remove(family(2), &pattern, sub_id(1));
    index.remove(family(1), &route("notice://acme/a/b"), sub_id(1));

    // Assert
    assert_eq!(literals(&index), BTreeSet::from(["acme", "a", "b"]));
    let matches = index.match_all(family(1), &route("notice://acme/a/x/b"));
    assert_eq!(matches.as_slice(), [sub_id(1)]);
}

proptest! {
    /// IDs are reused all the time here, so a stale one would match a route
    /// that its registration does not.
    #[test]
    fn should_match_like_a_plain_list_while_segments_are_reused(
        changes in proptest::collection::vec(
            (
                any::<bool>(),
                1..3_u64,
                0..4_u64,
                PATTERNS.prop_filter("a legal registration", |text| compiled(text).is_ok()),
            ),
            1..80,
        ),
        routes in proptest::collection::vec(ROUTES, 8),
    ) {
        // Arrange
        let mut index = SubscriptionIndex::new();
        let mut registered = BTreeSet::new();

        for (is_insert, family_id, id, pattern) in changes {
            // Act: remove a registration about as often as one is added.
            let key = (family_id, pattern, id);
            if is_insert || !registered.contains(&key) {
                index.insert(family(family_id), &route(&key.1), sub_id(id));
                registered.insert(key);
            } else {
                index.remove(family(family_id), &route(&key.1), sub_id(id));
                registered.remove(&key);
            }
            if registered.len() > 6 {
                let (family_id, pattern, id) = registered.pop_first().expect("registration");
                index.remove(family(family_id), &route(&pattern), sub_id(id));
            }

            // Assert
            let expected_literals: BTreeSet<_> = registered
                .iter()
                .flat_map(|(_, pattern, _)| pattern["n://".len()..].split('/'))
                .filter(|segment| !segment.starts_with('*'))
                .collect();
            prop_assert_eq!(literals(&index), expected_literals);
            for path in &routes {
                let actual: BTreeSet<_> = index
                    .match_all(family(1), &route(path))
                    .iter()
                    .map(|id| id.0)
                    .collect();
                let expected: BTreeSet<_> = registered
                    .iter()
                    .filter(|(family_id, pattern, _)| {
                        *family_id == 1 && compiled(pattern).expect("legal").matches_str(path)
                    })
                    .map(|(_, _, id)| *id)
                    .collect();
                prop_assert_eq!(actual, expected, "{}", path);
            }
        }
    }
}
