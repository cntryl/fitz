//! How a maintenance tick uses storage that may be stuck.
//!
//! The recovery of a family that is not settled is a commit, and so is each
//! compaction. While storage is stuck they block the thread until storage
//! gives up, and with it every other family there. Ticks run once a second and
//! go before client commands, so they must rarely wait.
//!
//! The pause covers the whole maintenance slice: compaction and the cleanup
//! after a DROP. A client COMMIT, a DROP or a restore batch that storage
//! confirmed shows that writes work again, so it ends the pause. A READ and a
//! refused or unknown write do not. While maintenance stays stuck, another
//! user of the thread pays at most one wait for each such write of the family.

use super::model::StreamFamilyState;
use std::time::{Duration, Instant};

/// After a failed try, ticks pause it for this many times as long as it took.
/// They wait for it at most a twentieth of the time.
const PAUSE_FACTOR: u32 = 20;

/// A compaction that failed sooner than this is tried again on the next tick:
/// once a second, such tries take at most a twentieth of the time.
const SLOW_COMPACTION: Duration = Duration::from_millis(50);

/// When a tick may try again.
#[derive(Default)]
pub(super) struct TickRecovery {
    not_before: Option<Instant>,
    compaction_not_before: Option<Instant>,
    /// What every failed compaction counts as having taken, so that tests do
    /// not depend on the speed of the machine.
    #[cfg(test)]
    pub(super) compaction_took_for_tests: Option<Duration>,
}

impl TickRecovery {
    /// Let the next tick compact again.
    pub(super) fn end_compaction_pause(&mut self) {
        self.compaction_not_before = None;
    }

    /// Whether ticks leave compaction and DROP cleanup alone for now.
    pub(super) fn is_compaction_paused(&self) -> bool {
        self.compaction_not_before
            .is_some_and(|not_before| Instant::now() < not_before)
    }

    /// Pause compaction if the try that began at `started` failed slowly.
    /// Returns the pause.
    pub(super) fn pause_compaction_after(&mut self, started: Instant) -> Duration {
        let took = started.elapsed();
        #[cfg(test)]
        let took = self.compaction_took_for_tests.unwrap_or(took);
        let pause = if took < SLOW_COMPACTION {
            Duration::ZERO
        } else {
            took * PAUSE_FACTOR
        };
        self.compaction_not_before = Some(Instant::now() + pause);
        pause
    }
}

impl StreamFamilyState {
    /// Recover the family if needed. Returns whether it is settled.
    ///
    /// Every client request recovers the family too, without this pause, so
    /// only a family that nobody uses depends on the ticks.
    pub(super) fn recover_in_tick(&mut self) -> bool {
        let family = self.family.as_u64();
        if self.stream_store.is_recovered(family) {
            self.tick_recovery.not_before = None;
            return true;
        }
        let started = Instant::now();
        if self
            .tick_recovery
            .not_before
            .is_some_and(|not_before| started < not_before)
        {
            return false;
        }
        let Err(error) = self
            .stream_store
            .ensure_layout_activation_for_family(family)
        else {
            self.tick_recovery.not_before = None;
            return true;
        };
        let pause = started.elapsed() * PAUSE_FACTOR;
        self.tick_recovery.not_before = Some(Instant::now() + pause);
        tracing::warn!(
            domain = "stream",
            family,
            error,
            pause_seconds = pause.as_secs(),
            "Stream recovery failed in a maintenance tick; ticks pause unless a request recovers the family"
        );
        false
    }
}
