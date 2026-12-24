//! The pages of a global READ show one snapshot. The pair of
//! `cursor_fingerprint` and `captured_watermark` that ties them together ends
//! with the last page, so a client that follows the selector sees later events.

use super::*;
use crate::domain::protocol::{StreamFilterClause, StreamFilterSet};

/// Every global shape of the finite READ matrix.
const SELECTORS: [&str; 5] = [
    "stream://*/events/orders",
    "stream://*/events/*",
    "stream://*/*/orders",
    "stream://*/*/*",
    "stream://**",
];

/// Stops a read that never ends.
const MAX_PAGES: usize = 50;

/// `cursor_fingerprint` and `captured_watermark` as a client sends them.
type Pair = (Option<u64>, Option<u64>);

const NO_PAIR: Pair = (None, None);

/// What can end a page before the read is complete.
#[derive(Clone, Copy, Debug)]
struct Bounds {
    limit: u64,
    max_bytes: Option<u64>,
    /// Send a filter that no event matches.
    filtered: bool,
}

const fn limit(limit: u64) -> Bounds {
    Bounds {
        limit,
        max_bytes: None,
        filtered: false,
    }
}

/// Commit one event that every global selector matches. The realms differ, so
/// the global offset is the number of earlier calls.
fn commit_in_realm(context: &TestContext, realm: u64) {
    let route = format!("stream://realm-{realm}/events/orders");
    seed_committed_stream_route(context, &route, 1, b"event");
}

fn read(
    context: &TestContext,
    selector: &str,
    from_offset: u64,
    bounds: Bounds,
    (cursor_fingerprint, captured_watermark): Pair,
) -> DecodedStreamReadPayload {
    let filter = bounds.filtered.then(|| {
        StreamFilterSet {
            clauses: vec![StreamFilterClause::Equals("no such event".to_string())],
        }
        .encode()
    });
    let mut payload = PayloadEncoder::new();
    payload.put_string(selector);
    payload.put_u64(from_offset);
    payload.put_u64(bounds.limit);
    payload.put_optional_u64(bounds.max_bytes);
    payload.put_u8(u8::from(filter.is_some()));
    if let Some(filter) = filter {
        payload.put_bytes(&filter);
    }
    payload.put_optional_u64(cursor_fingerprint);
    payload.put_optional_u64(captured_watermark);
    let response = request(context, selector, 604, Bytes::from(payload.finish()));
    decode_global_stream_read_payload(&decode_stream_success_data(&response))
}

fn pair(page: &DecodedStreamReadPayload) -> Pair {
    (page.cursor_fingerprint, page.captured_watermark)
}

fn offsets(page: &DecodedStreamReadPayload) -> Vec<u64> {
    let offsets = page.records.iter().map(|record| record.global_offset);
    offsets.map(|offset| offset.expect("offset")).collect()
}

/// Read page by page through the first one without `has_more`, with
/// `between_pages` before every next READ.
fn read_to_the_end(
    context: &TestContext,
    selector: &str,
    (mut next, mut continuation): (u64, Pair),
    bounds: Bounds,
    mut between_pages: impl FnMut(),
) -> Vec<DecodedStreamReadPayload> {
    let mut pages = Vec::new();
    loop {
        let page = read(context, selector, next, bounds, continuation);
        next = page.last_global_offset.map_or(next, |last| last + 1);
        continuation = pair(&page);
        let has_more = page.has_more;
        pages.push(page);
        if !has_more {
            return pages;
        }
        assert!(pages.len() < MAX_PAGES, "{selector} does not end");
        between_pages();
    }
}

/// Follow every selector from an empty broker over seven events. After a last
/// page the next READ carries what `after_the_end` makes of its pair.
fn follow_every_selector(after_the_end: fn(Pair) -> Pair) -> [Vec<u64>; 5] {
    let context = setup_test_context();
    let mut positions = SELECTORS.map(|_| (0, NO_PAIR));
    let mut seen = SELECTORS.map(|_| Vec::new());
    let mut committed = 0;
    // The last wake covers more events than one page has room for.
    for new_events in [0, 1, 1, 0, 5] {
        for _ in 0..new_events {
            commit_in_realm(&context, committed);
            committed += 1;
        }
        for ((selector, position), seen) in SELECTORS.iter().zip(&mut positions).zip(&mut seen) {
            let pages = read_to_the_end(&context, selector, *position, limit(2), || {});
            seen.extend(pages.iter().flat_map(offsets));
            let last = pages.last().expect("a last page");
            let next = last.last_global_offset.map_or(position.0, |last| last + 1);
            *position = (next, after_the_end(pair(last)));
        }
    }
    seen
}

/// The followers in fitz-ts and fitz-go take the pair of every page, the last
/// one included.
#[test]
fn should_see_every_event_once_when_a_client_sends_back_the_last_pair() {
    // Arrange
    let expected = SELECTORS.map(|_| (0..7).collect::<Vec<_>>());

    // Act
    let seen = follow_every_selector(|pair| pair);

    // Assert
    assert_eq!(seen, expected, "events seen for {SELECTORS:?}");
}

/// The rule for a client that also talks to brokers through 0.5.4, whose last
/// page has a pair.
#[test]
fn should_see_every_event_once_when_a_client_drops_the_last_pair() {
    // Arrange
    let expected = SELECTORS.map(|_| (0..7).collect::<Vec<_>>());

    // Act
    let seen = follow_every_selector(|_| NO_PAIR);

    // Assert
    assert_eq!(seen, expected, "events seen for {SELECTORS:?}");
}

#[test]
fn should_show_one_snapshot_when_events_are_committed_between_the_pages() {
    for selector in SELECTORS {
        for page_size in [1, 2, 3] {
            // Arrange
            let context = setup_test_context();
            let mut committed = 0;
            let mut commit = || {
                commit_in_realm(&context, committed);
                committed += 1;
            };
            (0..5).for_each(|_| commit());

            // Act
            let start = (0, NO_PAIR);
            let pages = read_to_the_end(&context, selector, start, limit(page_size), commit);

            // Assert
            let seen = pages.iter().flat_map(offsets).collect::<Vec<_>>();
            assert_eq!(seen, [0, 1, 2, 3, 4], "{selector} by {page_size}");
        }
    }
}

#[test]
fn should_carry_the_pair_on_every_page_but_the_last() {
    // Arrange
    let context = setup_test_context();
    (0..5).for_each(|realm| commit_in_realm(&context, realm));
    let one_byte = Bounds {
        max_bytes: Some(1),
        ..limit(100)
    };
    let filtered = Bounds {
        filtered: true,
        ..limit(2)
    };

    for selector in SELECTORS {
        for (bounds, page_count) in [(limit(2), 3), (one_byte, 5), (filtered, 3)] {
            // Act
            let pages = read_to_the_end(&context, selector, (0, NO_PAIR), bounds, || {});

            // Assert
            let carried = pages.iter().map(pair).collect::<Vec<_>>();
            let (last, earlier) = carried.split_last().expect("a last page");
            assert_eq!(carried.len(), page_count, "{selector} {bounds:?}");
            assert_eq!(*last, NO_PAIR, "{selector} {bounds:?}");
            assert!(
                earlier
                    .iter()
                    .all(|(token, watermark)| token.is_some() && *watermark == Some(5)),
                "{selector} {bounds:?}: {earlier:?}"
            );
        }
    }
}

#[test]
fn should_carry_the_pair_on_a_zero_limit_page_only_before_the_tail() {
    // Arrange
    let context = setup_test_context();
    (0..5).for_each(|realm| commit_in_realm(&context, realm));

    // Act
    let watermarks = SELECTORS.map(|selector| {
        [0, 4, 5, 9].map(|from| {
            let page = read(&context, selector, from, limit(0), NO_PAIR);
            let (token, watermark) = pair(&page);
            assert_eq!(token.is_some(), watermark.is_some(), "{selector}");
            (page.has_more, watermark)
        })
    });

    // Assert
    let (before, at_the_tail) = ((true, Some(5)), (false, None));
    let expected = [before, before, at_the_tail, at_the_tail];
    assert_eq!(watermarks, [expected; 5], "{SELECTORS:?}");
}

/// A pair that a client still sends keeps its meaning.
#[test]
fn should_stay_at_the_captured_watermark_when_a_client_repeats_a_pair() {
    for selector in SELECTORS {
        // Arrange
        let context = setup_test_context();
        (0..2).for_each(|realm| commit_in_realm(&context, realm));
        let continuation = pair(&read(&context, selector, 0, limit(1), NO_PAIR));

        // Act
        let answers = [2, 3].map(|realm| {
            commit_in_realm(&context, realm);
            let page = read(&context, selector, 1, limit(10), continuation);
            (offsets(&page), page.has_more)
        });

        // Assert
        assert_eq!(answers, [(vec![1], false), (vec![1], false)], "{selector}");
    }
}
