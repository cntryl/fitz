//! What the test knows about each message.

use std::time::{Duration, Instant};

/// Storage keeps times in milliseconds, so a message can come this much
/// earlier than the model expects.
const ROUNDING: Duration = Duration::from_millis(5);

/// A small generator with a fixed sequence for each seed.
pub(super) struct Random(u64);

impl Random {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 >> 11
    }

    pub(super) fn below(&mut self, limit: usize) -> usize {
        let limit = u64::try_from(limit).expect("limit");
        usize::try_from(self.next() % limit).expect("below the limit")
    }

    pub(super) fn percent(&mut self, chance: usize) -> bool {
        self.below(100) < chance
    }
}

#[derive(Debug, Clone)]
pub(super) struct Message {
    pub(super) queue: usize,
    pub(super) bytes: usize,
    /// Known after the first delivery.
    pub(super) id: Option<u64>,
    pub(super) state: State,
    /// Its ENQUEUE or COMPLETE was not confirmed, so it may or may not exist.
    pub(super) uncertain: bool,
    pub(super) deliveries: u32,
    /// The broker can count more attempts than there were deliveries.
    pub(super) may_count_more: bool,
}

#[derive(Debug, Clone)]
pub(super) enum State {
    /// Not delivered before `from`, and certainly there after `latest`.
    Ready {
        from: Instant,
        latest: Instant,
    },
    Leased(Lease),
    /// Completed, or never accepted.
    Gone,
}

impl State {
    pub(super) fn ready_at(from: Instant) -> Self {
        Self::Ready { from, latest: from }
    }
}

/// The answer to a request that changes a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    Accepted,
    /// Nothing was changed, because the queue is closed for a moment.
    Busy,
    /// Storage did not confirm the change.
    Unknown,
    Refused(u16),
}

#[derive(Debug, Clone)]
pub(super) struct Lease {
    pub(super) session: u64,
    pub(super) token: u64,
    /// Not delivered again before.
    pub(super) ends: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Availability {
    Ready,
    Unavailable,
    Unclear,
}

impl Message {
    pub(super) fn lease(&self) -> Option<&Lease> {
        match &self.state {
            State::Leased(lease) => Some(lease),
            State::Ready { .. } | State::Gone => None,
        }
    }

    fn deliverable_from(&self) -> Option<Instant> {
        match &self.state {
            State::Ready { from, .. } => Some(*from),
            State::Leased(lease) => Some(lease.ends),
            State::Gone => None,
        }
    }

    pub(super) fn may_be_delivered(&self, now: Instant) -> bool {
        self.deliverable_from()
            .is_some_and(|from| from <= now + ROUNDING)
    }

    /// Whether the broker counted the message as ready between two times. An
    /// operation can have taken up to `slack`.
    pub(super) fn availability(
        &self,
        started: Instant,
        ended: Instant,
        slack: Duration,
    ) -> Availability {
        let certain_from = match &self.state {
            State::Ready { latest, .. } => Some(*latest),
            State::Leased(lease) => Some(lease.ends),
            State::Gone => None,
        };
        let is_certain =
            !self.uncertain && certain_from.is_some_and(|at| at + slack + ROUNDING < started);
        match self.deliverable_from() {
            _ if is_certain => Availability::Ready,
            Some(from) if from <= ended + ROUNDING => Availability::Unclear,
            Some(_) | None => Availability::Unavailable,
        }
    }
}
