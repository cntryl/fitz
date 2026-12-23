//! Frame-loop busy accounting for one transport session.
//!
//! A session reads and processes inbound frames one at a time, so while a frame
//! is in progress (for example a Stream commit waiting on storage) the session
//! cannot read anything else. Domains that wait on a session's next frame use
//! this busy time to avoid charging the session for time it could not read.

use parking_lot::Mutex;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct FrameLoopClock {
    state: Mutex<FrameLoopState>,
}

#[derive(Default)]
struct FrameLoopState {
    completed_busy: Duration,
    in_progress: Option<FrameInProgress>,
}

#[derive(Clone, Copy)]
struct FrameInProgress {
    received_at: Instant,
    started_at: Instant,
}

/// Marks the frame loop busy until dropped, including when the frame future is cancelled.
pub(crate) struct FrameLoopBusy<'a> {
    clock: &'a FrameLoopClock,
}

impl FrameLoopClock {
    pub(crate) fn begin_frame(&self, received_at: Instant, now: Instant) -> FrameLoopBusy<'_> {
        self.state.lock().in_progress = Some(FrameInProgress {
            received_at,
            started_at: now,
        });
        FrameLoopBusy { clock: self }
    }

    /// Arrival time of the frame in progress. Frames behind it arrived later.
    pub(crate) fn frame_received_at(&self) -> Option<Instant> {
        self.state.lock().in_progress.map(|frame| frame.received_at)
    }

    fn end_frame(&self, now: Instant) {
        let mut state = self.state.lock();
        if let Some(frame) = state.in_progress.take() {
            state.completed_busy += now.saturating_duration_since(frame.started_at);
        }
    }

    /// Total busy time up to `now`, including a frame still in progress.
    pub(crate) fn busy_time(&self, now: Instant) -> Duration {
        let state = self.state.lock();
        let in_progress = state.in_progress.map_or(Duration::ZERO, |frame| {
            now.saturating_duration_since(frame.started_at)
        });
        state.completed_busy + in_progress
    }
}

impl Drop for FrameLoopBusy<'_> {
    fn drop(&mut self) {
        self.clock.end_frame(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_count_frame_in_progress_as_busy() {
        // Arrange
        let clock = FrameLoopClock::default();
        let started = Instant::now();

        // Act
        let _busy = clock.begin_frame(started, started);
        let busy = clock.busy_time(started + Duration::from_secs(7));

        // Assert
        assert_eq!(busy, Duration::from_secs(7));
    }

    #[test]
    fn should_stop_counting_once_frame_finishes() {
        // Arrange
        let clock = FrameLoopClock::default();
        let started = Instant::now();
        // Forget the guard so the test, not the wall clock, decides when the frame ends.
        std::mem::forget(clock.begin_frame(started, started));
        clock.end_frame(started + Duration::from_secs(2));

        // Act
        let later = clock.busy_time(started + Duration::from_secs(60));

        // Assert
        assert_eq!(later, Duration::from_secs(2));
    }

    #[test]
    fn should_end_frame_when_busy_guard_is_dropped() {
        // Arrange
        let clock = FrameLoopClock::default();
        let started = Instant::now();
        let busy = clock.begin_frame(started, started);

        // Act
        drop(busy);
        let after_drop = clock.busy_time(Instant::now());
        let much_later = clock.busy_time(Instant::now() + Duration::from_secs(60));

        // Assert
        assert_eq!(after_drop, much_later);
    }

    #[test]
    fn should_report_idle_loop_as_not_busy() {
        let clock = FrameLoopClock::default();

        assert_eq!(clock.busy_time(Instant::now()), Duration::ZERO);
    }

    #[test]
    fn should_report_when_the_frame_in_progress_arrived_until_it_finishes() {
        // Arrange
        let clock = FrameLoopClock::default();
        let received = Instant::now();
        let started = received + Duration::from_secs(5);

        // Act
        let before = clock.frame_received_at();
        let busy = clock.begin_frame(received, started);
        let during = clock.frame_received_at();
        drop(busy);
        let after = clock.frame_received_at();

        // Assert
        assert_eq!([before, during, after], [None, Some(received), None]);
    }
}
