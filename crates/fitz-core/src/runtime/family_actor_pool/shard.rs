use super::{
    thread, Arc, Duration, FamilyActorLane, FamilyActorReceivers, FamilyActorShard,
    FamilyActorWork, OnceLock, RecvTimeoutError, RouteFamily, CONTROL_LANE_BURST_LIMIT,
};

impl<M> Drop for FamilyActorShard<M> {
    fn drop(&mut self) {
        for receivers in &self.receivers {
            receivers.close();
        }
    }
}

impl<M: Send + 'static> FamilyActorShard<M> {
    pub(super) fn new(
        receivers: Vec<Arc<FamilyActorReceivers<M>>>,
        worker: Arc<OnceLock<thread::Thread>>,
    ) -> Self {
        Self {
            receivers,
            worker,
            cursor: 0,
            consecutive_control_messages: 0,
        }
    }

    #[must_use]
    pub fn families(&self) -> Vec<RouteFamily> {
        self.receivers.iter().map(|item| item.family).collect()
    }

    /// Drain one ready message, using a round-robin family cursor.
    pub fn try_next(&mut self) -> Option<FamilyActorWork<M>> {
        let len = self.receivers.len();
        if len == 0 {
            return None;
        }

        for offset in 0..len {
            let index = (self.cursor + offset) % len;
            let receiver = &self.receivers[index];
            if let Some(message) = receiver.take_completion() {
                if receiver.is_closed() {
                    return None;
                }
                self.cursor = (index + 1) % len;
                return Some(FamilyActorWork {
                    family: receiver.family,
                    lane: FamilyActorLane::Control,
                    message,
                });
            }
        }
        let lane_order = if self.consecutive_control_messages >= CONTROL_LANE_BURST_LIMIT {
            [FamilyActorLane::Normal, FamilyActorLane::Control]
        } else {
            [FamilyActorLane::Control, FamilyActorLane::Normal]
        };
        for lane in lane_order {
            for offset in 0..len {
                let index = (self.cursor + offset) % len;
                let receiver = &self.receivers[index];
                let messages = match lane {
                    FamilyActorLane::Normal => &receiver.normal,
                    FamilyActorLane::Control => &receiver.control,
                };
                if let Ok(message) = messages.try_recv() {
                    if receiver.is_closed() {
                        return None;
                    }
                    self.cursor = (index + 1) % len;
                    let family = receiver.family;
                    self.record_dequeued_lane(lane);
                    return Some(FamilyActorWork {
                        family,
                        lane,
                        message,
                    });
                }
            }
        }
        None
    }

    fn record_dequeued_lane(&mut self, lane: FamilyActorLane) {
        match lane {
            FamilyActorLane::Control => {
                self.consecutive_control_messages =
                    self.consecutive_control_messages.saturating_add(1);
            }
            FamilyActorLane::Normal => self.consecutive_control_messages = 0,
        }
    }

    /// Wait for one message while preserving the same fair drain order.
    ///
    /// # Errors
    ///
    /// Returns a timeout or disconnected error when no family mailbox produces
    /// work within the requested interval.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<FamilyActorWork<M>, RecvTimeoutError> {
        let _ = self.worker.set(thread::current());
        if let Some(work) = self.try_next() {
            return Ok(work);
        }
        if self.receivers.is_empty() {
            return Err(RecvTimeoutError::Disconnected);
        }
        thread::park_timeout(timeout);
        self.try_next().ok_or(RecvTimeoutError::Timeout)
    }
}
