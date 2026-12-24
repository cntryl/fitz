//! How a maintenance tick recovers a family that is not settled.
//!
//! The recovery is a commit. While storage is stuck it blocks the thread until
//! storage gives up, and with it every other family there. Ticks run once a
//! second and go before client commands, so they must rarely wait.

use super::model::StreamFamilyState;
use std::time::Instant;

/// After a failed recovery, ticks leave the family alone for this many times
/// as long as the recovery took. They wait at most a twentieth of the time.
const PAUSE_FACTOR: u32 = 20;

/// When a tick may try again.
#[derive(Default)]
pub(super) struct TickRecovery {
    not_before: Option<Instant>,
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
