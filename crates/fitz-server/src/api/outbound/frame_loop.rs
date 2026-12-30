//! Transport stalls extend RPC cleanup grace only while the decoder cannot
//! progress. Unadmitted frames keep their arrival times independently so
//! ordered work waiting for admission still protects KV transactions.

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct FrameLoopClock {
    state: Mutex<FrameLoopState>,
}

#[derive(Default)]
struct FrameLoopState {
    completed_busy: Duration,
    busy_since: Option<Instant>,
    /// What keeps the connection busy: a frame in progress, a frame that waits
    /// for room, or both.
    busy_with: usize,
    /// Arrival times of the frames that the loop has not finished, oldest first.
    unfinished: VecDeque<Instant>,
}

/// Marks the frame loop busy until dropped, including when the frame future is cancelled.
pub(crate) struct FrameLoopBusy<'a> {
    clock: &'a FrameLoopClock,
}

/// Marks a connection busy until dropped, because it reads nothing more before the
/// frame it has just read finds room.
pub(crate) struct WaitingForRoom<'a> {
    clock: &'a FrameLoopClock,
}

impl FrameLoopState {
    fn begin(&mut self, now: Instant) {
        self.busy_with += 1;
        self.busy_since.get_or_insert(now);
    }

    fn end(&mut self, now: Instant) {
        self.busy_with -= 1;
        if self.busy_with == 0 {
            if let Some(started) = self.busy_since.take() {
                self.completed_busy += now.saturating_duration_since(started);
            }
        }
    }
}

impl FrameLoopClock {
    /// The connection received a frame for the loop.
    pub(crate) fn frame_arrived(&self, received_at: Instant) {
        self.state.lock().unfinished.push_back(received_at);
    }

    /// The frame that arrived last will not reach the loop.
    pub(crate) fn last_frame_refused(&self) {
        self.state.lock().unfinished.pop_back();
    }

    /// Arrival time of the oldest frame that the loop has not finished.
    pub(crate) fn unfinished_since(&self) -> Option<Instant> {
        self.state.lock().unfinished.front().copied()
    }

    pub(crate) fn admitted(&self, arrival: Instant) {
        let mut state = self.state.lock();
        if let Some(index) = state.unfinished.iter().position(|time| *time == arrival) {
            state.unfinished.remove(index);
        }
    }

    pub(crate) fn begin_frame(&self, now: Instant) -> FrameLoopBusy<'_> {
        self.state.lock().begin(now);
        FrameLoopBusy { clock: self }
    }

    pub(crate) fn wait_for_room(&self, now: Instant) -> WaitingForRoom<'_> {
        self.state.lock().begin(now);
        WaitingForRoom { clock: self }
    }

    fn end_frame(&self, now: Instant) {
        let mut state = self.state.lock();
        state.unfinished.pop_front();
        state.end(now);
    }

    /// Total busy time up to `now`, including a frame still in progress.
    pub(crate) fn busy_time(&self, now: Instant) -> Duration {
        let state = self.state.lock();
        let in_progress = state.busy_since.map_or(Duration::ZERO, |started| {
            now.saturating_duration_since(started)
        });
        state.completed_busy + in_progress
    }
}

impl Drop for FrameLoopBusy<'_> {
    fn drop(&mut self) {
        self.clock.end_frame(Instant::now());
    }
}

impl Drop for WaitingForRoom<'_> {
    fn drop(&mut self) {
        self.clock.state.lock().end(Instant::now());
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
        let _busy = clock.begin_frame(started);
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
        std::mem::forget(clock.begin_frame(started));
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
        let busy = clock.begin_frame(Instant::now());

        // Act
        drop(busy);
        let after_drop = clock.busy_time(Instant::now());
        let much_later = clock.busy_time(Instant::now() + Duration::from_secs(60));

        // Assert
        assert_eq!(after_drop, much_later);
    }

    #[test]
    fn should_count_time_once_when_a_frame_waits_for_room_behind_another() {
        // Arrange
        let clock = FrameLoopClock::default();
        let started = Instant::now();
        let after = |seconds| started + Duration::from_secs(seconds);
        // The test, not the wall clock, decides when each of them ends.
        std::mem::forget(clock.begin_frame(started));
        std::mem::forget(clock.wait_for_room(after(1)));
        clock.end_frame(after(2));

        // Act
        let waiting = clock.busy_time(after(3));
        clock.state.lock().end(after(5));
        let later = clock.busy_time(after(60));

        // Assert
        assert_eq!([waiting, later], [3, 5].map(Duration::from_secs));
    }

    #[test]
    fn should_report_idle_loop_as_not_busy() {
        let clock = FrameLoopClock::default();

        assert_eq!(clock.busy_time(Instant::now()), Duration::ZERO);
    }

    #[test]
    fn should_report_the_oldest_frame_until_the_loop_finishes_it() {
        // Arrange
        let clock = FrameLoopClock::default();
        let first = Instant::now();
        let second = first + Duration::from_secs(1);
        clock.frame_arrived(first);
        clock.frame_arrived(second);

        // Act
        let queued = clock.unfinished_since();
        let busy = clock.begin_frame(second);
        let in_progress = clock.unfinished_since();
        drop(busy);
        let next_queued = clock.unfinished_since();
        drop(clock.begin_frame(second));
        let quiet = clock.unfinished_since();

        // Assert
        assert_eq!(
            [queued, in_progress, next_queued, quiet],
            [Some(first), Some(first), Some(second), None]
        );
    }

    #[test]
    fn should_keep_the_oldest_waiter_when_a_later_rpc_completion_is_admitted() {
        // Arrange
        let clock = FrameLoopClock::default();
        let first = Instant::now();
        let completion = first + Duration::from_secs(1);
        clock.frame_arrived(first);
        clock.frame_arrived(completion);

        // Act
        clock.admitted(completion);
        let oldest = clock.unfinished_since();
        clock.admitted(first);

        // Assert
        assert_eq!(oldest, Some(first));
        assert_eq!(clock.unfinished_since(), None);
        assert_eq!(clock.busy_time(completion), Duration::ZERO);
    }

    #[test]
    fn should_forget_a_frame_that_was_refused() {
        // Arrange
        let clock = FrameLoopClock::default();
        let first = Instant::now();
        clock.frame_arrived(first);
        clock.frame_arrived(first + Duration::from_secs(1));

        // Act
        clock.last_frame_refused();
        drop(clock.begin_frame(first));

        // Assert
        assert_eq!(clock.unfinished_since(), None);
    }
}
