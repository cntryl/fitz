//! Broker-local waiting reservations.

use super::model::{PendingQueueReserve, ReserveRetry};
use std::collections::VecDeque;

/// Bound retained waiters per family; excess long-polls receive an immediate error.
pub(super) const MAX_PENDING_QUEUE_RESERVES_PER_FAMILY: usize = 128;
/// Prevent one client session from occupying the family's entire waiter budget.
pub(super) const MAX_PENDING_QUEUE_RESERVES_PER_SESSION: usize = 16;

pub(super) struct ReservationBook {
    inventory_error: Option<String>,
    pending_reserves: VecDeque<PendingQueueReserve>,
    last_number: u64,
    /// The request after whose scan the last sweep started no other one.
    pub(super) last_scan: Option<u64>,
}

impl ReservationBook {
    pub(super) fn new(inventory_error: Option<String>) -> Self {
        Self {
            inventory_error,
            pending_reserves: VecDeque::new(),
            last_number: 0,
            last_scan: None,
        }
    }

    pub(super) fn inventory_error(&self) -> Option<&str> {
        self.inventory_error.as_deref()
    }

    #[cfg(test)]
    pub(super) fn set_inventory_error(&mut self, error: String) {
        self.inventory_error = Some(error);
    }

    pub(super) fn has_no_pending(&self) -> bool {
        self.pending_reserves.is_empty()
    }

    pub(super) fn next_number(&mut self) -> u64 {
        self.last_number += 1;
        self.last_number
    }

    pub(super) fn enqueue(&mut self, pending: PendingQueueReserve) {
        self.pending_reserves.push_back(pending);
    }

    pub(super) fn can_enqueue(&self, session_id: u64) -> bool {
        self.pending_reserves.len() < MAX_PENDING_QUEUE_RESERVES_PER_FAMILY
            && self
                .pending_reserves
                .iter()
                .filter(|pending| pending.meta.session_id == session_id)
                .count()
                < MAX_PENDING_QUEUE_RESERVES_PER_SESSION
    }

    pub(super) fn take_pending(&mut self) -> VecDeque<PendingQueueReserve> {
        std::mem::take(&mut self.pending_reserves)
    }

    pub(super) fn restore_pending(&mut self, pending: &mut VecDeque<PendingQueueReserve>) {
        self.pending_reserves.append(pending);
    }

    /// A waiting request that encountered a refused write can try again.
    pub(super) fn resume_waiters(&mut self) {
        for pending in &mut self.pending_reserves {
            if pending.retry == ReserveRetry::Paused {
                pending.retry = ReserveRetry::Refused;
            }
        }
    }

    /// Let every waiting request look at all of its queues again.
    pub(super) fn restart_scans(&mut self) {
        for pending in &mut self.pending_reserves {
            pending.scan_unfinished = true;
        }
    }

    pub(super) fn remove_session(&mut self, session_id: u64) {
        let mut waiting = self.take_pending();
        for pending in waiting.drain(..) {
            if pending.meta.session_id == session_id {
                pending.envelope.release();
            } else {
                self.pending_reserves.push_back(pending);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn unfinished_scan_count(&self) -> usize {
        let pending = self.pending_reserves.iter();
        pending.filter(|pending| pending.scan_unfinished).count()
    }

    #[cfg(test)]
    pub(super) fn pending_count(&self) -> usize {
        self.pending_reserves.len()
    }
}
