//! Bounded operation counts for one domain, independent of admin polling.
//! Families write to their own slots. All domains use the same monotonic
//! boundaries so a single cutoff describes an entire Overview snapshot.

use crate::runtime::{routing::RouteFamily, FamilyCounts};
use parking_lot::Mutex;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

const TICK_SECONDS: u64 = 5;
pub const GROUP_SECONDS: u64 = 300;
const GROUPS: usize = 6;
const TICKS_PER_GROUP: u64 = GROUP_SECONDS / TICK_SECONDS;
// Keep the open tick as well as the preceding thirty minutes.
const SLOTS: usize = 361;
static ORIGIN: LazyLock<Instant> = LazyLock::new(Instant::now);

#[derive(Clone, Copy)]
pub struct Cutoff {
    tick: u64,
    lag: Duration,
}

impl Cutoff {
    #[must_use]
    pub fn now() -> Self {
        Self::at(ORIGIN.elapsed())
    }

    fn at(elapsed: Duration) -> Self {
        let tick = elapsed.as_secs() / TICK_SECONDS;
        Self {
            tick,
            lag: elapsed.saturating_sub(Duration::from_secs(tick * TICK_SECONDS)),
        }
    }

    #[must_use]
    pub fn lag(self) -> Duration {
        self.lag
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Coverage {
    Complete,
    WarmingUp,
    Interrupted,
    Unavailable,
}

pub struct Snapshot {
    pub coverage: Coverage,
    /// Oldest first. A missing interval is different from a measured zero.
    pub buckets: [Option<[u64; 2]>; GROUPS],
}

#[derive(Default)]
pub struct Activity {
    families: FamilyCounts<Arc<Mutex<History>>>,
}

impl Activity {
    /// Register when the family starts, including families with no traffic.
    #[must_use]
    pub fn register(&self, family: RouteFamily) -> Writer {
        self.register_at(family, ORIGIN.elapsed())
    }

    fn register_at(&self, family: RouteFamily, elapsed: Duration) -> Writer {
        let start = Cutoff::at(elapsed);
        let history = Arc::new(Mutex::new(History {
            first: start.tick + u64::from(!start.lag.is_zero()),
            ..History::default()
        }));
        self.families.register(family).publish(history.clone());
        Writer {
            live: Arc::new(Live(history)),
        }
    }

    #[must_use]
    pub fn snapshot(&self, family: RouteFamily, cutoff: Cutoff) -> Snapshot {
        let Some(history) = self.families.get(family) else {
            return Snapshot {
                coverage: Coverage::Unavailable,
                buckets: [None; GROUPS],
            };
        };
        let snapshot = history.lock().snapshot(cutoff.tick);
        snapshot
    }

    /// Include the still-open tick for deterministic domain tests.
    pub(crate) fn observed_counts(&self, family: RouteFamily) -> Option<[u64; 2]> {
        let history = self.families.get(family)?;
        let history = history.lock();
        let end = history.latest + 1;
        history.sum(end.saturating_sub(SLOTS as u64), end)
    }
}

/// The last writer going away ends coverage, preserving completed groups.
#[derive(Clone)]
pub struct Writer {
    live: Arc<Live>,
}

struct Live(Arc<Mutex<History>>);

impl Drop for Live {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Live {
    fn stop(&self) {
        let mut history = self.0.lock();
        history.stopped.get_or_insert(Cutoff::now().tick);
    }
}

impl Writer {
    /// A failed actor can remain in its pool after it stops serving requests.
    pub fn stop(&self) {
        self.live.stop();
    }

    /// An indeterminate operation leaves a gap in just its own interval.
    pub fn interrupt(&self) {
        let mut history = self.live.0.lock();
        history.bucket(Cutoff::now().tick).interrupted = true;
    }

    pub fn record(&self, first: u64, second: u64) {
        let mut history = self.live.0.lock();
        history.record(Cutoff::now().tick, [first, second]);
    }

    #[cfg(test)]
    fn record_at(&self, elapsed: Duration, first: u64, second: u64) {
        self.live
            .0
            .lock()
            .record(Cutoff::at(elapsed).tick, [first, second]);
    }

    #[cfg(test)]
    fn interrupt_at(&self, elapsed: Duration) {
        self.live
            .0
            .lock()
            .bucket(Cutoff::at(elapsed).tick)
            .interrupted = true;
    }

    #[cfg(test)]
    fn stop_at(&self, elapsed: Duration) {
        self.live.0.lock().stopped = Some(Cutoff::at(elapsed).tick);
    }
}

#[derive(Default, Clone, Copy)]
struct Bucket {
    tick: u64,
    counts: [u64; 2],
    interrupted: bool,
}

#[derive(Default)]
struct History {
    first: u64,
    stopped: Option<u64>,
    latest: u64,
    buckets: Option<Box<[Bucket]>>,
}

fn slot(tick: u64) -> usize {
    usize::try_from(tick % SLOTS as u64).expect("index is bounded by the ring length")
}

impl History {
    fn bucket(&mut self, tick: u64) -> &mut Bucket {
        self.latest = tick;
        let buckets = self
            .buckets
            .get_or_insert_with(|| vec![Bucket::default(); SLOTS].into_boxed_slice());
        let bucket = &mut buckets[slot(tick)];
        if bucket.tick != tick {
            *bucket = Bucket {
                tick,
                ..Bucket::default()
            };
        }
        bucket
    }

    fn record(&mut self, tick: u64, counts: [u64; 2]) {
        let bucket = self.bucket(tick);
        for (total, count) in bucket.counts.iter_mut().zip(counts) {
            *total = total.saturating_add(count);
        }
    }

    fn sum(&self, start: u64, end: u64) -> Option<[u64; 2]> {
        let mut counts = [0u64; 2];
        if let Some(buckets) = &self.buckets {
            for tick in start..end {
                let bucket = buckets[slot(tick)];
                if bucket.tick == tick {
                    if bucket.interrupted {
                        return None;
                    }
                    for (total, count) in counts.iter_mut().zip(bucket.counts) {
                        *total = total.saturating_add(count);
                    }
                }
            }
        }
        Some(counts)
    }

    fn snapshot(&self, end: u64) -> Snapshot {
        let mut coverage = Coverage::Complete;
        let buckets = std::array::from_fn(|index| {
            let distance = (GROUPS - index) as u64 * TICKS_PER_GROUP;
            let Some(start) = end
                .checked_sub(distance)
                .filter(|&start| start >= self.first)
            else {
                coverage = Coverage::WarmingUp;
                return None;
            };
            let limit = start + TICKS_PER_GROUP;
            // The reader can be delayed after capturing the common cutoff.
            if self.stopped.is_some_and(|stop| limit > stop)
                || self.latest.saturating_sub(start) >= SLOTS as u64
            {
                coverage = Coverage::Interrupted;
                return None;
            }
            let counts = self.sum(start, limit);
            if counts.is_none() {
                coverage = Coverage::Interrupted;
            }
            counts
        });
        Snapshot { coverage, buckets }
    }
}

#[cfg(test)]
mod tests;
