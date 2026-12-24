//! One page of names in `(name, family)` order, merged from every family one
//! name at a time, so that the reads follow the page size.

use super::model::NamePath;
use crate::storage::name_scan::NameSeek;
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::Instant;

/// Realms without a match that one page steps over.
const SKIP_BUDGET: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
pub(super) struct Position {
    pub name: String,
    pub family: u64,
}

pub(super) struct Page {
    pub hits: Vec<Position>,
    /// Where the next page starts, when there may be more.
    pub next: Option<Position>,
    /// The deadline ended the page.
    pub timed_out: bool,
}

/// The next name of one family, and whether it is a match.
type Head = Reverse<(Position, bool)>;

/// Merge the names of `families`. `seek` reads the first name of a family from
/// a bound on, as [`crate::storage::name_scan::seek_name`] does.
///
/// A page costs one seek for each family and one for each name that it takes.
/// The deadline is checked before every seek but the first. A page that runs
/// out of time after all families were asked has moved past one name at least.
pub(super) fn page(
    families: &[u64],
    mut seek: impl FnMut(u64, &str) -> Result<NameSeek, String>,
    path: &NamePath,
    after: Option<&Position>,
    limit: usize,
    deadline: Instant,
) -> Result<Page, String> {
    let mut head = |family: u64, lower: &str| -> Result<Option<Head>, String> {
        let (name, matched) = match seek(family, lower)? {
            NameSeek::Found(name) => (name, true),
            NameSeek::Skipped(name) => (name, false),
            NameSeek::End => return Ok(None),
        };
        let within = name.starts_with(&path.prefix) && (!path.exact || name == path.prefix);
        Ok(within.then_some(Reverse((Position { name, family }, matched))))
    };

    let mut heads = BinaryHeap::with_capacity(families.len());
    for (index, &family) in families.iter().enumerate() {
        if index > 0 && Instant::now() >= deadline {
            // Without every family's next name, no name is known to be first.
            let unmoved = Position {
                name: String::new(),
                family: u64::MAX,
            };
            return Ok(Page {
                hits: Vec::new(),
                next: Some(after.cloned().unwrap_or(unmoved)),
                timed_out: true,
            });
        }
        let bound = after.map_or_else(String::new, |after| {
            if family > after.family {
                after.name.clone()
            } else {
                successor(&after.name)
            }
        });
        heads.extend(head(family, &bound.max(path.prefix.clone()))?);
    }

    let mut hits: Vec<Position> = Vec::new();
    let mut skipped = 0;
    while let Some(Reverse((position, matched))) = heads.pop() {
        if matched {
            if hits.len() == limit {
                let next = hits.last().cloned();
                return Ok(Page {
                    hits,
                    next,
                    timed_out: false,
                });
            }
            hits.push(position.clone());
            // Another family's match already shows that there is more.
            if hits.len() == limit && heads.peek().is_some_and(|Reverse((_, matched))| *matched) {
                return Ok(Page {
                    hits,
                    next: Some(position),
                    timed_out: false,
                });
            }
        } else {
            skipped += 1;
        }
        let timed_out = Instant::now() >= deadline;
        if timed_out || skipped >= SKIP_BUDGET {
            // Every name up to this one has been taken.
            return Ok(Page {
                hits,
                next: Some(position),
                timed_out,
            });
        }
        heads.extend(head(position.family, &successor(&position.name))?);
    }

    Ok(Page {
        hits,
        next: None,
        timed_out: false,
    })
}

/// The lowest bound past `name`, as names hold no control characters.
fn successor(name: &str) -> String {
    format!("{name}\u{1}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn path(prefix: &str) -> NamePath {
        NamePath {
            parents: Vec::new(),
            prefix: prefix.to_string(),
            exact: false,
        }
    }

    fn found(names: &[String], lower: &str) -> NameSeek {
        let next = names.partition_point(|name| name.as_str() < lower);
        names
            .get(next)
            .map_or(NameSeek::End, |name| NameSeek::Found(name.clone()))
    }

    fn later() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    #[test]
    fn should_read_only_one_page_of_names_from_many() {
        // Arrange
        let names: Vec<_> = (0..10_000).map(|index| format!("job-{index:05}")).collect();
        let mut reads = 0;
        let seek = |_, lower: &str| {
            reads += 1;
            Ok(found(&names, lower))
        };

        // Act
        let page = page(&[1], seek, &path("job-05"), None, 10, later()).unwrap();

        // Assert
        assert_eq!((page.hits.len(), reads), (10, 11));
    }

    #[test]
    fn should_read_one_name_of_each_family_beyond_the_page() {
        // Arrange
        let families: Vec<u64> = (0..100).collect();
        let names: Vec<Vec<String>> = families
            .iter()
            .map(|family| {
                (0..100)
                    .map(|index| format!("job-{:03}-{index:03}", 99 - family))
                    .collect()
            })
            .collect();
        let mut reads = 0;
        let seek = |family: u64, lower: &str| {
            reads += 1;
            Ok(found(&names[usize::try_from(family).unwrap()], lower))
        };

        // Act
        let page = page(&families, seek, &path(""), None, 10, later()).unwrap();

        // Assert
        assert_eq!(page.hits.len(), 10);
        assert!(reads <= families.len() + 10, "{reads}");
    }

    #[test]
    fn should_reach_every_name_when_each_page_is_out_of_time() {
        // Arrange
        let names: Vec<String> = ["a", "b", "c"].map(str::to_string).to_vec();
        let mut after = None;
        let mut taken = Vec::new();

        // Act
        for _ in 0..4 {
            let seek = |_, lower: &str| Ok(found(&names, lower));
            let page = page(&[1], seek, &path(""), after.as_ref(), 10, Instant::now()).unwrap();
            taken.extend(page.hits.into_iter().map(|hit| hit.name));
            after = page.next;
            if after.is_none() {
                break;
            }
        }

        // Assert
        assert_eq!((taken, after), (names, None));
    }

    #[test]
    fn should_return_a_cursor_when_time_ends_before_every_family_was_asked() {
        // Arrange
        let seek = |_, _: &str| Ok(NameSeek::Found("a".to_string()));

        // Act
        let page = page(&[1, 2], seek, &path(""), None, 10, Instant::now()).unwrap();

        // Assert
        assert_eq!(
            (page.hits.len(), page.next.is_some(), page.timed_out),
            (0, true, true)
        );
    }

    #[test]
    fn should_continue_after_the_skip_budget_is_spent() {
        // Arrange
        let seek = |_, lower: &str| {
            let next = lower
                .trim_end_matches('\u{1}')
                .parse::<usize>()
                .map_or(10_000, |last| last + 1);
            Ok(NameSeek::Skipped(next.to_string()))
        };

        // Act
        let page = page(&[1], seek, &path(""), None, 10, later()).unwrap();

        // Assert
        let next = page.next.expect("cursor");
        assert_eq!(next.name, (9_999 + SKIP_BUDGET).to_string());
    }
}
