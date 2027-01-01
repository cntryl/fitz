//! RESERVE requests that wait for a message.

use super::reserve::ReserveOutcome;
use super::QueueFamilyState;
use crate::domain::sink::model::{PendingQueueReserve, ReserveRetry, ReserveSelector};
use crate::domain::sink::wakeups::queue_route;
use crate::domain::{QueueKey, QueueResponse};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

/// Names that the scans of one sweep compare. The last scan can take more.
const MAX_NAMES_PER_SWEEP: usize = 65_536;

impl QueueFamilyState {
    /// Offer the messages of one queue to the requests that wait for it, first
    /// come first served. Only this queue is tried, so the cost does not depend
    /// on how many other queues a waiting wildcard matches.
    pub(in crate::domain::sink) fn serve_waiting_reserves(
        &mut self,
        key: &Arc<QueueKey>,
        now: Instant,
    ) {
        if self.reservation_book.has_no_pending() {
            return;
        }
        let route = queue_route(key);
        // Both kinds of request can differ: a wildcard answer has less room
        // for each message. One attempt that finds nothing speaks for its kind.
        let mut exact_found_nothing = false;
        let mut wildcard_found_nothing = false;
        let mut defer_arrival = false;
        self.retry_pending_reserves(now, |state, pending| {
            let request = &pending.request;
            let is_wildcard = matches!(request.selector, ReserveSelector::Pattern(_));
            let found_nothing = if is_wildcard {
                &mut wildcard_found_nothing
            } else {
                &mut exact_found_nothing
            };
            if state.actor_registry.counts_of(key).ready == 0
                || !request.selector.matches(key, &route)
            {
                return None;
            }
            if state.actor_registry.is_rechecking(key) {
                // The actor will report this head again. Do not turn its
                // backoff into a separate storage retry for every waiter.
                pending.retry = ReserveRetry::Paused;
                return None;
            }
            if defer_arrival || pending.retry == ReserveRetry::Paused {
                defer_arrival = true;
                // Remember the missed arrival on the request, so the next
                // sweep can find the job without retaining arrival records.
                pending.scan_unfinished = true;
                return None;
            }
            if *found_nothing {
                return None;
            }
            let response = if is_wildcard {
                state.reserve_routed_from_queue(key, request)
            } else {
                state.reserve_from_queue(key, request)
            };
            let outcome = ReserveOutcome {
                scan_unfinished: pending.scan_unfinished,
                ..response.into()
            };
            if is_wildcard && outcome.was_refused() {
                state.actor_registry.availability.end_turn(key);
            }
            *found_nothing = outcome.is_empty();
            defer_arrival = state.actor_registry.is_rechecking(key);
            Some(outcome)
        });
    }

    /// End waits whose time is up, and let requests go on that have not looked
    /// at all of their queues. Wildcards compare the names of all ready queues,
    /// so they take turns over several sweeps. An exact route is one queue.
    ///
    /// The next sweep goes on behind the request where this one had to stop.
    /// Otherwise a scan that does not end, because it always finds queues whose
    /// messages cannot be read, would hold back all wildcards behind it.
    pub(in crate::domain::sink) fn sweep_pending_reserves_at(&mut self, now: Instant) {
        self.reservation_book.resume_waiters();
        let last_scan = self.reservation_book.last_scan.take().unwrap_or(0);
        let mut names_left = MAX_NAMES_PER_SWEEP;
        for is_behind in [true, false] {
            self.retry_pending_reserves(now, |state, pending| {
                if pending.retry == ReserveRetry::Paused
                    || !pending.scan_unfinished
                    || (pending.number > last_scan) != is_behind
                {
                    return None;
                }
                if let ReserveSelector::Queue(key) = &pending.request.selector {
                    if state.actor_registry.is_rechecking(key) {
                        return None;
                    }
                    return Some(state.reserve(&pending.request));
                }
                if names_left == 0 {
                    return None;
                }
                let ready = state.actor_registry.availability.ready_count();
                let outcome = state.reserve(&pending.request);
                names_left = if outcome.scan_unfinished {
                    0
                } else {
                    names_left.saturating_sub(ready)
                };
                if names_left == 0 {
                    state.reservation_book.last_scan = Some(pending.number);
                }
                Some(outcome)
            });
        }
    }

    /// Run `attempt` for each waiting request. It returns `None` to leave the
    /// request alone; an attempt that finds nothing keeps it waiting if the
    /// client asked for that or the scan has to go on.
    fn retry_pending_reserves(
        &mut self,
        now: Instant,
        mut attempt: impl FnMut(&mut Self, &mut PendingQueueReserve) -> Option<ReserveOutcome>,
    ) {
        if self.reservation_book.has_no_pending() {
            return;
        }
        let waiting = self.reservation_book.take_pending();
        let mut still_waiting = VecDeque::with_capacity(waiting.len());
        for mut pending in waiting {
            if pending.deadline <= now {
                let response = if pending.scan_unfinished || pending.retry != ReserveRetry::Ready {
                    // An empty answer would claim that there is no message.
                    QueueResponse::Busy
                } else {
                    self.empty_reserve_response(&pending.request.selector)
                };
                self.finish_pending_reserve(&pending, &response);
                continue;
            }
            if let Some(outcome) = attempt(self, &mut pending) {
                if outcome.state_changed {
                    self.mark_admin_snapshot_dirty();
                }
                let goes_on = pending.waits || outcome.continues_without_wait();
                if !goes_on || !outcome.is_empty() {
                    self.finish_pending_reserve(&pending, &outcome.response);
                    continue;
                }
                pending.scan_unfinished = outcome.scan_unfinished;
                pending.retry = outcome.retry_state();
            }
            still_waiting.push_back(pending);
        }
        self.reservation_book.restore_pending(&mut still_waiting);
    }

    fn finish_pending_reserve(&mut self, pending: &PendingQueueReserve, response: &QueueResponse) {
        self.finish_reserve(
            &pending.envelope,
            pending.meta,
            pending.request_started,
            &pending.request,
            response,
        );
    }
}
