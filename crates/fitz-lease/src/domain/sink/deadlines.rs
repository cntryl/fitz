//! Finding what has come due without looking at everything that has not.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::Instant;

/// Leftover deadlines allowed beyond twice the live ones, so that small sets
/// are not rebuilt over and over.
const SPARE_DEADLINES: usize = 64;

/// Deadlines, earliest first.
///
/// An item that goes away early leaves its deadline behind. Its owner ignores a
/// leftover that comes due, and calls [`Self::reset`] once there are too many.
pub(super) struct Deadlines<T>(BinaryHeap<Reverse<(Instant, T)>>);

impl<T: Ord> Default for Deadlines<T> {
    fn default() -> Self {
        Self(BinaryHeap::new())
    }
}

impl<T: Ord> Deadlines<T> {
    pub(super) fn push(&mut self, deadline: Instant, item: T) {
        self.0.push(Reverse((deadline, item)));
    }

    /// Remove the earliest deadline if it has passed by `now`.
    pub(super) fn pop_due(&mut self, now: Instant) -> Option<(Instant, T)> {
        self.0.peek().filter(|Reverse((at, _))| *at <= now)?;
        self.0.pop().map(|Reverse(due)| due)
    }

    /// Whether leftovers outnumber the deadlines of `live` items.
    pub(super) fn is_crowded(&self, live: usize) -> bool {
        self.0.len() > live.saturating_mul(2).saturating_add(SPARE_DEADLINES)
    }

    /// Start again from the live items, dropping every leftover.
    pub(super) fn reset(&mut self, live: impl Iterator<Item = (Instant, T)>) {
        self.0 = live.map(Reverse).collect();
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }
}
