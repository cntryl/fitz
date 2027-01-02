use super::mutation_storage::QueueMutationError;
use super::recovery_store::{QueueStoreError, QueueTransaction};
use super::{
    obs, Bytes, DelayedMessage, Duration, Instant, MessageId, QueueActor, QueueCommit, QueueRecord,
    QueueResponse, ReadyRange, Reverse,
};

struct SendTiming {
    visible_at_ms: u64,
    visible_at: Instant,
}

/// One message to enqueue.
#[derive(Clone, Default)]
pub(crate) struct QueueSend {
    pub(crate) body: Bytes,
    pub(crate) delay_seconds: Option<u64>,
    pub(crate) ttl_hours: Option<std::num::NonZeroU32>,
    /// That of the ENQUEUE request.
    pub(crate) trace_context: Option<Bytes>,
}

/// A message that memory takes over once its transaction is committed.
struct PlannedSend {
    id: MessageId,
    record: QueueRecord,
    body: Bytes,
    trace_context: Option<Bytes>,
    visible_at: Instant,
    is_ready: bool,
}

impl QueueActor {
    /// The largest body that every RESERVE shape can return.
    pub(super) fn deliverable_body_limit(&self) -> usize {
        let route_len = "queue://".len()
            + self.queue_key.realm.len()
            + 1
            + self.queue_key.area.len()
            + 1
            + self.queue_key.resource.len();
        crate::domain::protocol::max_deliverable_body_bytes(route_len, self.response_payload_limit)
    }

    /// Refuse a body that no RESERVE shape could ever return.
    ///
    /// Accepting it would tell the producer the message is stored and then
    /// dead-letter it at reserve time, turning a rejectable write into a loss
    /// the consumer discovers instead.
    fn validate_deliverable_body(body_len: usize, limit: usize) -> Result<(), String> {
        if body_len > limit {
            return Err(format!(
                "ERR_MESSAGE_TOO_LARGE: body is {body_len} bytes, exceeding the {limit}-byte \
                 limit a reserve response can return for this queue"
            ));
        }
        Ok(())
    }

    /// Enqueue without the deliverable-body check, to stand in for records
    /// written before that limit existed. The reserve-time dead-letter path
    /// still has to handle those, so it still needs coverage.
    #[cfg(test)]
    pub(crate) fn handle_send_unvalidated_for_tests(
        &mut self,
        body: Bytes,
        delay_seconds: Option<u64>,
    ) -> QueueResponse {
        let send = QueueSend {
            body,
            delay_seconds,
            ..QueueSend::default()
        };
        self.send_group(&[send], usize::MAX).remove(0)
    }

    /// Handle send operation
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn handle_send(&mut self, body: Bytes, delay_seconds: Option<u64>) -> QueueResponse {
        self.handle_send_with_ttl(body, delay_seconds, None)
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn handle_send_with_ttl(
        &mut self,
        body: Bytes,
        delay_seconds: Option<u64>,
        ttl_hours: Option<std::num::NonZeroU32>,
    ) -> QueueResponse {
        self.handle_send_with_trace_context(body, delay_seconds, ttl_hours, None)
    }

    /// Send a message together with the trace context of its ENQUEUE request.
    pub fn handle_send_with_trace_context(
        &mut self,
        body: Bytes,
        delay_seconds: Option<u64>,
        ttl_hours: Option<std::num::NonZeroU32>,
        trace_context: Option<Bytes>,
    ) -> QueueResponse {
        let send = QueueSend {
            body,
            delay_seconds,
            ttl_hours,
            trace_context,
        };
        self.handle_sends(&[send]).remove(0)
    }

    /// Enqueue messages of separate requests in one transaction, and answer
    /// each of them. A message that is refused does not affect the others.
    pub(crate) fn handle_sends(&mut self, sends: &[QueueSend]) -> Vec<QueueResponse> {
        self.send_group(sends, self.deliverable_body_limit())
    }

    fn send_group(&mut self, sends: &[QueueSend], body_limit: usize) -> Vec<QueueResponse> {
        if self.storage_outcome_is_unknown() {
            return vec![QueueResponse::Unsettled; sends.len()];
        }
        let now = self.clock.now_instant();
        let now_ms = self.clock.now_epoch_ms();
        let mut planned = Vec::with_capacity(sends.len());
        let mut responses = Vec::with_capacity(sends.len());
        for send in sends {
            let plan = self.plan_send(send, planned.len(), body_limit, now, now_ms);
            responses.push(match plan {
                Ok(plan) => {
                    let id = plan.id;
                    planned.push(plan);
                    QueueResponse::Sent { id }
                }
                Err(response) => response,
            });
        }
        if planned.is_empty() {
            return responses;
        }

        let commit_start = Instant::now();
        let reserved_limit = self.reserved_id_limit_for(Self::usize_to_u64(planned.len()));
        if let Err(error) = self.commit_sends(&planned, reserved_limit) {
            // Each of them may still fit into a transaction of its own.
            if error.is_too_large() && planned.len() > 1 {
                return sends
                    .iter()
                    .flat_map(|send| self.send_group(std::slice::from_ref(send), body_limit))
                    .collect();
            }
            let failure = error.into_response();
            for response in &mut responses {
                if matches!(response, QueueResponse::Sent { .. }) {
                    *response = failure.clone();
                }
            }
            return responses;
        }
        Self::observe_elapsed_us(obs::METRIC_QUEUE_ENQUEUE_COMMIT_LATENCY, commit_start);

        let count = Self::usize_to_u64(planned.len());
        for plan in planned {
            self.apply_send_post_commit(plan, reserved_limit);
        }
        self.enqueue_success_window.record(now_ms, count);
        if let Some(activity) = &self.activity {
            activity.record(count, 0);
        }
        responses
    }

    /// Check a message and give it the ID after the `planned` ones before it.
    fn plan_send(
        &mut self,
        send: &QueueSend,
        planned: usize,
        body_limit: usize,
        now: Instant,
        now_ms: u64,
    ) -> Result<PlannedSend, QueueResponse> {
        Self::validate_deliverable_body(send.body.len(), body_limit)
            .map_err(|reason| QueueResponse::BadRequest { reason })?;
        let planned = Self::usize_to_u64(planned);
        if !self.has_message_id_capacity(planned + 1) {
            return Err(QueueResponse::Error {
                message: "queue message id space exhausted".to_string(),
            });
        }
        let timing = Self::send_timing(send.delay_seconds, now, now_ms)?;
        let id = MessageId::new(self.next_id + planned);
        let is_ready = timing.visible_at <= now;
        let mut record = QueueRecord::enqueued(id, timing.visible_at_ms, is_ready, now_ms);
        self.set_publish_deadline(&mut record, send.ttl_hours)?;
        Ok(PlannedSend {
            id,
            record,
            body: send.body.clone(),
            trace_context: self.storable_trace_context(send.body.len(), send.trace_context.clone()),
            visible_at: timing.visible_at,
            is_ready,
        })
    }

    fn commit_sends(
        &self,
        planned: &[PlannedSend],
        reserved_limit: Option<u64>,
    ) -> Result<(), QueueMutationError> {
        let mut txn = self.begin_mutation_transaction()?;
        let prepare = |txn: &mut QueueTransaction| self.stage_sends(txn, planned, reserved_limit);
        prepare(&mut txn).map_err(|error| {
            QueueMutationError::from(error).with_context("Failed to add messages to transaction")
        })?;
        // A group that is too large is split before any trace context is lost.
        let result = if planned.len() > 1 {
            self.commit_whole(txn, QueueCommit::Enqueue)
        } else {
            self.commit_prepared(txn, QueueCommit::Enqueue, |txn| {
                prepare(txn).map_err(|error| error.to_string())
            })
        };
        result.map_err(|error| error.with_context("Failed to commit transaction"))
    }

    fn stage_sends(
        &self,
        txn: &mut QueueTransaction,
        planned: &[PlannedSend],
        reserved_limit: Option<u64>,
    ) -> Result<(), QueueStoreError> {
        let mut ready_tails: Vec<_> = self
            .persisted_ready_shards
            .iter()
            .map(|ranges| ranges.back().copied())
            .collect();
        let mut ready_count = self.persisted_ready_count;
        let mut delayed_count = self.persisted_delayed.len();
        let mut next_visibility = self.min_persisted_delayed_visibility_ms();
        for plan in planned {
            let visible_at_ms = plan.record.visible_at_ms;
            let ready_index_write = if plan.is_ready {
                ready_count = ready_count.saturating_add(1);
                let tail = ready_tails[Self::shard_for_id(plan.id)];
                let (shard, range) = Self::prepare_persisted_ready_append(tail, plan.id);
                ready_tails[shard] = Some(range);
                Some((shard, range))
            } else {
                delayed_count = delayed_count.saturating_add(1);
                next_visibility =
                    Some(next_visibility.map_or(visible_at_ms, |next| next.min(visible_at_ms)));
                None
            };
            self.write_send_record(txn, plan, ready_index_write)?;
            self.write_trace_context(txn, plan.id, &plan.record, plan.trace_context.as_ref())?;
        }
        self.write_enqueue_meta(
            txn,
            reserved_limit,
            reserved_limit.unwrap_or(self.next_id_limit),
            ready_count,
            delayed_count,
            next_visibility,
        )
    }

    /// Send several messages together, and stop at the first refusal.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn handle_send_batch(&mut self, items: &[(Bytes, Option<u64>)]) -> QueueResponse {
        let limit = self.deliverable_body_limit();
        for (body, _) in items {
            if let Err(reason) = Self::validate_deliverable_body(body.len(), limit) {
                return QueueResponse::BadRequest { reason };
            }
        }
        let sends: Vec<_> = items
            .iter()
            .map(|(body, delay_seconds)| QueueSend {
                body: body.clone(),
                delay_seconds: *delay_seconds,
                ..QueueSend::default()
            })
            .collect();
        let mut ids = Vec::with_capacity(sends.len());
        for response in self.handle_sends(&sends) {
            match response {
                QueueResponse::Sent { id } => ids.push(id),
                refused => return refused,
            }
        }
        QueueResponse::SentBatch { ids }
    }

    fn send_timing(
        delay_seconds: Option<u64>,
        now_instant: Instant,
        now_epoch_ms: u64,
    ) -> Result<SendTiming, QueueResponse> {
        let Some(delay_ms) = delay_seconds.unwrap_or(0).checked_mul(1_000) else {
            return Err(QueueResponse::BadRequest {
                reason: "delay_seconds is too large".to_string(),
            });
        };
        let Some(visible_at_ms) = now_epoch_ms.checked_add(delay_ms) else {
            return Err(QueueResponse::BadRequest {
                reason: "delay_seconds is too large".to_string(),
            });
        };
        let Some(visible_at) = now_instant.checked_add(Duration::from_millis(delay_ms)) else {
            return Err(QueueResponse::BadRequest {
                reason: "delay_seconds is too large".to_string(),
            });
        };

        Ok(SendTiming {
            visible_at_ms,
            visible_at,
        })
    }

    fn write_send_record(
        &self,
        txn: &mut QueueTransaction,
        plan: &PlannedSend,
        ready_index_write: Option<(usize, ReadyRange)>,
    ) -> Result<(), QueueStoreError> {
        let record = &plan.record;
        let ttl = self.record_ttl_seconds(record);
        txn.put(
            self.cached_header_key(plan.id),
            Self::encode_record_header(record),
            ttl,
        )?;
        txn.put(self.cached_body_key(plan.id), plan.body.to_vec(), ttl)?;
        if let Some((shard, range)) = ready_index_write {
            txn.put(
                self.ready_range_key(shard, range.next),
                Self::encode_ready_range_value(range),
                None,
            )
        } else {
            txn.put(
                self.delayed_index_key(record.visible_at_ms, plan.id),
                Self::index_expiry_value(record.retention_expires_at_ms),
                ttl,
            )
        }
    }

    fn write_enqueue_meta(
        &self,
        txn: &mut QueueTransaction,
        reserved_limit: Option<u64>,
        next_id: u64,
        ready_count: usize,
        delayed_count: usize,
        next_delayed_visibility: Option<u64>,
    ) -> Result<(), QueueStoreError> {
        if let Some(limit) = reserved_limit {
            txn.put(
                self.persistence.recovery.meta_key.clone(),
                limit.to_le_bytes().to_vec(),
                None,
            )?;
        }
        txn.put(
            self.persistence.recovery.index_meta_key.clone(),
            Self::encode_index_meta(
                next_id,
                Self::usize_to_u64(ready_count),
                Self::usize_to_u64(delayed_count),
                next_delayed_visibility,
            ),
            None,
        )
    }

    fn apply_send_post_commit(&mut self, plan: PlannedSend, reserved_limit: Option<u64>) {
        let PlannedSend {
            id,
            record,
            body,
            visible_at,
            is_ready,
            ..
        } = plan;
        let visible_at_ms = record.visible_at_ms;
        self.next_id = self.next_id.saturating_add(1);
        if let Some(limit) = reserved_limit {
            self.next_id_limit = limit;
        }
        self.cache_record(id, record);
        self.cache_body(id, body);

        if is_ready {
            self.push_ready(id);
            self.push_persisted_ready(id);
        } else {
            self.delayed.push(Reverse(DelayedMessage {
                id,
                enqueue_seq: id.as_u64(),
                visible_at,
                visible_at_ms,
            }));
            if visible_at < self.next_delayed_deadline {
                self.next_delayed_deadline = visible_at;
            }
            self.insert_persisted_delayed(id, visible_at_ms);
        }
        if !self.index_meta_written {
            self.index_meta_written = true;
        }
    }
}
