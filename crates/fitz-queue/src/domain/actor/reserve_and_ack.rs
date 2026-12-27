//! Queue receive, lease extension, and acknowledgement processing.

use super::{
    decode_cached_response, encode_cached_response, obs, Clock, DlqReason, Duration, Inflight,
    InflightExpiry, Instant, MessageId, PersistedIndexMutationPlan, QueueActor, QueueCommit,
    QueueRecord, QueueResponse, QueueState, Reverse,
};
#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
use super::{FxBuildHasher, HashMap, HashSet, PersistedReadyMutation, ReadyRange, VecDeque};
use crate::utils::idempotency::{DedupIdentifier, DedupKey, Domain};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckAuthorizationError {
    InvalidToken,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReserveWireBudgetDecision {
    Reserve(usize),
    /// The message went to the dead letters.
    Skip,
    /// The message has to wait for an answer with more room.
    Stop,
    /// The message belongs in the dead letters, but storage failed.
    Failed,
}

/// What became of a ready message that could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnhydratableReady {
    /// It had expired, or went to the dead letters.
    Gone,
    Unreadable,
    /// It has to go, but storage refused the write.
    WriteRefused,
}

fn validate_ack_authorization(
    inflight: &Inflight,
    token: u64,
    now: Instant,
) -> Result<(), AckAuthorizationError> {
    if inflight.token != token {
        return Err(AckAuthorizationError::InvalidToken);
    }
    if inflight.expires_at <= now {
        return Err(AckAuthorizationError::Expired);
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support", feature = "benchkit"))]
struct AckBatchDelete {
    id: MessageId,
    dedup_key: DedupKey,
    index_plan: PersistedIndexMutationPlan,
}

impl QueueActor {
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn handle_receive_for_session(
        &mut self,
        session_id: u64,
        inflight_seconds: u64,
        batch_size: Option<usize>,
    ) -> QueueResponse {
        let mut response_bytes_remaining = usize::MAX;
        self.handle_receive_for_session_with_wire_budget(
            session_id,
            inflight_seconds,
            batch_size,
            &mut response_bytes_remaining,
            0,
        )
        .0
    }

    /// Also returns whether the request must not take more messages from other
    /// queues, because its answer is full or storage refused a write.
    pub(crate) fn handle_receive_for_session_with_wire_budget(
        &mut self,
        session_id: u64,
        inflight_seconds: u64,
        batch_size: Option<usize>,
        response_bytes_remaining: &mut usize,
        message_wire_overhead_bytes: usize,
    ) -> (QueueResponse, bool) {
        if self.storage_outcome_is_unknown() {
            return (QueueResponse::Unsettled, false);
        }
        self.handle_receive_internal(
            Some(session_id),
            inflight_seconds,
            batch_size.unwrap_or(1),
            response_bytes_remaining,
            message_wire_overhead_bytes,
        )
    }

    fn handle_receive_internal(
        &mut self,
        owner_session_id: Option<u64>,
        inflight_seconds: u64,
        batch_size: usize,
        response_bytes_remaining: &mut usize,
        message_wire_overhead_bytes: usize,
    ) -> (QueueResponse, bool) {
        // Refuses a time that does not fit before anything is written. The
        // leases get their end after the last write.
        let now = self.clock.now_instant();
        let now_epoch_ms = self.clock.now_epoch_ms();
        let (expires_at, expires_at_epoch_ms) =
            match Self::inflight_expiration(now, now_epoch_ms, inflight_seconds) {
                Ok(expiration) => expiration,
                Err(response) => return (response, false),
            };

        let mut prepared = Vec::with_capacity(self.ready.len().min(batch_size));
        let mut remaining = *response_bytes_remaining;
        let mut budget_exhausted = false;
        let mut storage_refused = false;
        let mut inspected = 0usize;
        let inspection_limit = batch_size.saturating_add(super::MAX_DUE_ITEMS_PER_PASS);

        while prepared.len() < batch_size && inspected < inspection_limit {
            let Some(id) = self.ready.front().map(|entry| entry.id) else {
                break;
            };
            if self.expired_ready.contains(&id) {
                self.pop_ready_entry();
                continue;
            }
            inspected += 1;

            // Skip hydration (real storage I/O) when this message's fixed
            // per-response overhead alone already exceeds what's left of the
            // wire budget: no body size, however small, changes that outcome.
            // This only short-circuits once a prior message has already been
            // reserved this call - an untouched budget failing here instead
            // means the message may be fundamentally too large for any
            // response, which the divert check below can only decide once
            // it knows the body size.
            if !prepared.is_empty() && message_wire_overhead_bytes > remaining {
                budget_exhausted = true;
                break;
            }

            let (body, attempts) = match super::ack_timing::measure(
                true,
                super::ack_timing::Phase::ReserveHydration,
                || self.hydrate_record_for_receive(id),
            ) {
                Ok(record) => record,
                Err(error) => match self.recover_unhydratable_ready(id, &error, now_epoch_ms) {
                    UnhydratableReady::Gone => continue,
                    problem => {
                        storage_refused = problem == UnhydratableReady::WriteRefused;
                        break;
                    }
                },
            };

            let (next_attempts, inflight_epoch) = match self.next_delivery(id, attempts) {
                Ok(delivery) => delivery,
                Err(reason) => {
                    if self.divert_ready_or_log(id, reason, now_epoch_ms) {
                        continue;
                    }
                    storage_refused = true;
                    break;
                }
            };

            let message_wire_bytes = match self.reserve_wire_budget_decision(
                id,
                body.len(),
                message_wire_overhead_bytes,
                remaining,
                now_epoch_ms,
            ) {
                ReserveWireBudgetDecision::Reserve(bytes) => bytes,
                ReserveWireBudgetDecision::Skip => continue,
                decision => {
                    budget_exhausted = decision == ReserveWireBudgetDecision::Stop;
                    storage_refused = decision == ReserveWireBudgetDecision::Failed;
                    break;
                }
            };

            let Some(ready) = self.pop_ready_entry() else {
                break;
            };
            remaining -= message_wire_bytes;

            prepared.push(self.prepare_reservation(
                ready,
                body,
                Inflight {
                    token: Self::generate_token(),
                    expires_at,
                    expires_at_epoch_ms,
                    owner_session_id,
                    attempts: next_attempts,
                    inflight_epoch,
                },
                inflight_seconds,
                now_epoch_ms,
            ));
        }

        let committed = self.commit_reservation_batch(prepared);
        if committed.is_ok() {
            *response_bytes_remaining = remaining;
        }
        self.finish_receive(
            committed,
            storage_refused,
            budget_exhausted,
            batch_size,
            inspected >= inspection_limit,
        )
    }

    fn finish_receive(
        &mut self,
        committed: Result<(Vec<super::ReservedMessage>, bool), QueueResponse>,
        storage_refused: bool,
        budget_exhausted: bool,
        batch_size: usize,
        limit_reached: bool,
    ) -> (QueueResponse, bool) {
        let (messages, cleanup_failed) = match committed {
            Ok(result) => result,
            Err(response) => {
                // A rejected counter write restored the head. Wake the other
                // workers once storage has had time to recover.
                self.recheck_after_empty_reserve(false);
                return (response, false);
            }
        };
        let storage_refused = storage_refused || cleanup_failed;
        if storage_refused || (messages.is_empty() && batch_size > 0 && !budget_exhausted) {
            self.recheck_after_empty_reserve(!storage_refused && limit_reached);
        }
        if messages.is_empty() && storage_refused {
            return (QueueResponse::Busy, true);
        }
        (
            QueueResponse::Received { messages },
            budget_exhausted || storage_refused,
        )
    }

    /// The attempt and the lease epoch of the next delivery, or why this message
    /// cannot be delivered any more.
    fn next_delivery(&self, id: MessageId, attempts: u32) -> Result<(u32, u64), DlqReason> {
        if self.max_attempts.is_some_and(|limit| attempts >= limit) {
            return Err(DlqReason::MaxAttemptsExceeded);
        }
        let next_attempts = attempts
            .checked_add(1)
            .ok_or(DlqReason::DeliveryAttemptsExhausted)?;
        let inflight_epoch = self
            .next_reservation_epoch(id)
            .ok_or(DlqReason::InflightEpochExhausted)?;
        Ok((next_attempts, inflight_epoch))
    }

    fn recover_unhydratable_ready(
        &mut self,
        id: MessageId,
        error: &str,
        now_ms: u64,
    ) -> UnhydratableReady {
        match self.current_record(id) {
            Ok(Some(record)) if !self.record_has_expired(&record) => self.cache_record(id, record),
            Ok(_) => {
                return match self.remove_unavailable_message(id) {
                    Ok(()) => UnhydratableReady::Gone,
                    Err(error) => {
                        tracing::warn!(queue = ?self.queue_key, message_id = id.as_u64(),
                            error_reason = %error, "Failed to remove an expired queue message");
                        UnhydratableReady::WriteRefused
                    }
                }
            }
            Err(_) => return UnhydratableReady::Unreadable,
        }
        tracing::warn!(queue = ?self.queue_key, message_id = id.as_u64(), error_reason = error,
            "Failed to hydrate queue record for receive");
        if self.divert_ready_or_log(id, DlqReason::HydrationFailed, now_ms) {
            UnhydratableReady::Gone
        } else {
            UnhydratableReady::WriteRefused
        }
    }

    pub(super) fn schedule_inflight_expiration(
        &mut self,
        id: MessageId,
        inflight_epoch: u64,
        expires_at: Instant,
        expires_at_epoch_ms: u64,
    ) {
        self.timers.push(Reverse(InflightExpiry {
            id,
            inflight_epoch,
            expires_at,
            expires_at_ms: expires_at_epoch_ms,
        }));
        if expires_at < self.next_expiration_deadline {
            self.next_expiration_deadline = expires_at;
        }
    }

    fn reserve_wire_budget_decision(
        &mut self,
        id: MessageId,
        body_bytes: usize,
        message_wire_overhead_bytes: usize,
        response_bytes_remaining: usize,
        now_epoch_ms: u64,
    ) -> ReserveWireBudgetDecision {
        let message_wire_bytes = message_wire_overhead_bytes.saturating_add(body_bytes);
        if message_wire_bytes <= response_bytes_remaining {
            return ReserveWireBudgetDecision::Reserve(message_wire_bytes);
        }
        let empty_response_message_budget =
            self.response_payload_limit - crate::domain::protocol::RECEIVED_RESPONSE_HEADER_BYTES;
        // Dead-lettering is permanent, so it must only fire when *no* reserve
        // shape could ever carry this body. A wildcard reserve pays extra
        // per-message overhead (routing envelope + route string) that a
        // concrete reserve does not, so judging by this caller's overhead
        // would discard messages a concrete `RESERVE` delivers fine. Charge
        // the smallest possible shape instead, and let a wildcard caller that
        // cannot fit the message simply `Stop` and leave it ready.
        let smallest_possible_message_wire_bytes =
            crate::domain::protocol::RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES
                .saturating_add(body_bytes);
        if smallest_possible_message_wire_bytes <= empty_response_message_budget {
            if message_wire_bytes > empty_response_message_budget {
                self.refused_head = Some(id);
            }
            return ReserveWireBudgetDecision::Stop;
        }
        if self.divert_ready_or_log(id, DlqReason::ReserveResponseTooLarge, now_epoch_ms) {
            ReserveWireBudgetDecision::Skip
        } else {
            ReserveWireBudgetDecision::Failed
        }
    }

    fn divert_ready_or_log(
        &mut self,
        id: MessageId,
        reason: DlqReason,
        dead_lettered_at_ms: u64,
    ) -> bool {
        if let Err(error) = self.divert_ready_to_dlq(id, reason, dead_lettered_at_ms) {
            tracing::error!(
                queue = ?self.queue_key,
                message_id = id.as_u64(),
                error_reason = %error,
                "Failed to divert undeliverable queue message"
            );
            return false;
        }
        true
    }

    fn divert_ready_to_dlq(
        &mut self,
        id: MessageId,
        reason: DlqReason,
        dead_lettered_at_ms: u64,
    ) -> Result<(), String> {
        let ready_entry = self
            .ready
            .front()
            .copied()
            .filter(|entry| entry.id == id)
            .ok_or_else(|| format!("Message {id} is no longer ready"))?;
        let mut record = self.records.get(&id).cloned().unwrap_or_else(|| {
            let enqueued_at_ms = ready_entry.enqueued_at_ms.unwrap_or(dead_lettered_at_ms);
            QueueRecord::enqueued(id, 0, true, enqueued_at_ms)
        });
        record.state = QueueState::Dlq;
        record.ready_seq = None;
        record.visible_at_ms = 0;
        record.inflight_token = None;
        record.inflight_expires_at_ms = None;
        record.dead_lettered_at_ms = Some(dead_lettered_at_ms);
        record.dlq_reason = Some(reason);
        self.cap_dead_letter_deadline(&mut record, dead_lettered_at_ms);

        let index_plan = self.plan_index_mutation_for_unavailable_message(id);
        let mut txn = self
            .persistence
            .store
            .begin(
                self.queue_key.family.id(),
                super::recovery_store::QueueTransactionMode::ReadWrite,
            )
            .map_err(|error| format!("Failed to begin ready diversion for {id}: {error:?}"))?;
        let prepare = |txn: &mut super::recovery_store::QueueTransaction| {
            self.write_dead_letter_record(txn, id, &record)?;
            self.write_index_mutation_plan(txn, id, index_plan, Some(&record))
        };
        prepare(&mut txn)?;
        self.commit_prepared_with_admission_retry(txn, QueueCommit::Reserve, prepare)
            .map_err(|error| format!("Failed to commit ready diversion for {id}: {error}"))?;

        let popped = self.pop_ready();
        debug_assert_eq!(popped, Some(id));
        self.apply_index_mutation_plan(id, index_plan, Some(dead_lettered_at_ms));
        self.cache_record(id, record.metadata_only_from());
        self.evict_cached_body(id);
        Self::increment_counter(obs::METRIC_QUEUE_DLQ_TRANSITIONS);
        if reason == DlqReason::HydrationFailed {
            Self::increment_counter(obs::METRIC_QUEUE_HYDRATION_DLQ_TRANSITIONS);
        }
        Ok(())
    }

    /// What a queue without messages answers to RESERVE.
    pub(crate) fn reserve_from_empty_queue(inflight_seconds: u64) -> QueueResponse {
        let clock = fitz_core::runtime::clock::SystemClock;
        let (now, now_epoch_ms) = (clock.now_instant(), clock.now_epoch_ms());
        match Self::inflight_expiration(now, now_epoch_ms, inflight_seconds) {
            Ok(_) => QueueResponse::Received {
                messages: Vec::new(),
            },
            Err(response) => response,
        }
    }

    pub(super) fn inflight_expiration(
        now: Instant,
        now_epoch_ms: u64,
        inflight_seconds: u64,
    ) -> Result<(Instant, u64), QueueResponse> {
        let Some(expires_at) = now.checked_add(Duration::from_secs(inflight_seconds)) else {
            return Err(QueueResponse::BadRequest {
                reason: "inflight_seconds is too large".to_string(),
            });
        };
        let Some(inflight_duration_ms) = inflight_seconds.checked_mul(1_000) else {
            return Err(QueueResponse::BadRequest {
                reason: "inflight_seconds is too large".to_string(),
            });
        };
        let Some(expires_at_epoch_ms) = now_epoch_ms.checked_add(inflight_duration_ms) else {
            return Err(QueueResponse::BadRequest {
                reason: "inflight_seconds is too large".to_string(),
            });
        };

        Ok((expires_at, expires_at_epoch_ms))
    }

    /// Handle session-bound extend operation
    pub fn handle_extend_for_session(
        &mut self,
        session_id: u64,
        id: MessageId,
        token: u64,
        inflight_seconds: u64,
    ) -> QueueResponse {
        // This also works while storage has not settled an earlier write,
        // because a lease is not stored. The worker could lose it otherwise.
        if self
            .inflight
            .get(&id)
            .is_some_and(|entry| entry.owner_session_id == Some(session_id))
        {
            match self.message_is_live(id) {
                Ok(true) => {}
                Ok(false) => return QueueResponse::NotFound,
                Err(error) => return error.into_response(),
            }
        }
        match self.inflight.get(&id) {
            Some(inflight) if inflight.owner_session_id == Some(session_id) => {
                self.handle_extend_authorized(id, token, inflight_seconds)
            }
            Some(_) | None => self.response_without_lease(id),
        }
    }

    fn handle_extend_authorized(
        &mut self,
        id: MessageId,
        token: u64,
        inflight_seconds: u64,
    ) -> QueueResponse {
        // Check if message is inflight
        let Some(inflight) = self.inflight.get(&id) else {
            return self.response_without_lease(id);
        };

        // Validate token
        if inflight.token != token {
            return QueueResponse::InvalidToken;
        }

        // Check if already expired
        if inflight.expires_at <= self.clock.now_instant() {
            self.handle_inflight_expired(id);
            return QueueResponse::InflightExpired;
        }

        self.restart_lease(id, inflight_seconds)
    }

    /// Handle session-bound acknowledge operation
    pub fn handle_ack_for_session(
        &mut self,
        session_id: u64,
        id: MessageId,
        token: u64,
    ) -> QueueResponse {
        if self.storage_outcome_is_unknown() {
            return QueueResponse::Unsettled;
        }
        match self.inflight.get(&id) {
            Some(inflight) if inflight.owner_session_id == Some(session_id) => {
                self.handle_ack_authorized(session_id, id, token)
            }
            Some(_) => self.response_without_lease(id),
            // A missing live entry may be a retry of an already-completed acknowledgement;
            // intentionally fall through so the dedup cache can return the original response.
            None => self.handle_ack_authorized(session_id, id, token),
        }
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn handle_ack_batch_for_session(
        &mut self,
        session_id: u64,
        acknowledgements: &[(MessageId, u64)],
    ) -> Vec<QueueResponse> {
        if self.storage_outcome_is_unknown() {
            return vec![QueueResponse::Unsettled; acknowledgements.len()];
        }
        if acknowledgements.is_empty() {
            return Vec::new();
        }
        if acknowledgements.len() == 1 {
            // This fast path aliases the single-ack implementation and must remain behaviorally identical.
            let (id, token) = acknowledgements[0];
            return vec![self.handle_ack_for_session(session_id, id, token)];
        }

        let now = self.clock.now_instant();
        let Some(deletes) = self.plan_ack_batch(session_id, acknowledgements, now) else {
            return acknowledgements
                .iter()
                .map(|&(id, token)| self.handle_ack_for_session(session_id, id, token))
                .collect();
        };

        if let Err(error) = self.commit_ack_batch_delete(&deletes) {
            return vec![error.into_response(); acknowledgements.len()];
        }

        for delete in deletes {
            self.apply_index_mutation_plan(delete.id, delete.index_plan, None);
            let _ = self.finish_ack_success(delete.id, delete.dedup_key);
        }

        vec![QueueResponse::Acked; acknowledgements.len()]
    }

    fn handle_ack_authorized(
        &mut self,
        owner_session_id: u64,
        id: MessageId,
        token: u64,
    ) -> QueueResponse {
        // Check deduplication store first (prevents re-processing completed operations)
        let dedup_key = self.ack_response_dedup_key(owner_session_id, id, token);

        if let Some(cached_response) = self.dedup_store.get(&dedup_key) {
            tracing::debug!(
                realm = %self.queue_key.realm,
                area = %self.queue_key.area,
                resource = %self.queue_key.resource,
                message_id = id.as_u64(),
                token = token,
                "Queue COMPLETE deduplicated (returning cached response)"
            );
            // Deserialize cached response
            match decode_cached_response(&cached_response) {
                Ok(resp) => return resp,
                Err(e) => {
                    tracing::warn!(
                        message_id = id.as_u64(),
                        token = token,
                        error = ?e,
                        "Failed to deserialize cached COMPLETE response, processing normally"
                    );
                }
            }
        }

        if self.inflight.contains_key(&id) {
            match self.message_is_live(id) {
                Ok(true) => {}
                Ok(false) => return QueueResponse::NotFound,
                Err(error) => return error.into_response(),
            }
        }
        let now = self.clock.now_instant();
        let Some(inflight) = self.inflight.get(&id).cloned() else {
            return self.response_without_lease(id);
        };

        if let Err(rejection) = validate_ack_authorization(&inflight, token, now) {
            Self::increment_counter(obs::METRIC_QUEUE_COMPLETE_REJECTED);
            return match rejection {
                // Invalid tokens are deliberately not cached: every attempt must fail.
                AckAuthorizationError::InvalidToken => QueueResponse::InvalidToken,
                AckAuthorizationError::Expired => {
                    self.handle_inflight_expired(id);
                    QueueResponse::InflightExpired
                }
            };
        }

        let index_plan = self.plan_index_mutation_for_unavailable_message(id);
        if let Err(error) = self.commit_ack_delete(id, index_plan) {
            return error.into_response();
        }

        self.finish_ack_success(id, dedup_key)
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    fn plan_ack_batch(
        &self,
        owner_session_id: u64,
        acknowledgements: &[(MessageId, u64)],
        now: Instant,
    ) -> Option<Vec<AckBatchDelete>> {
        let mut seen = HashSet::with_capacity(acknowledgements.len());
        let mut staged_ready_shards = self.persisted_ready_shards.clone();
        let mut staged_ready_count = self.persisted_ready_count;
        let mut staged_delayed = self.persisted_delayed.clone();
        let mut staged_next_delayed_visibility = self.persisted_next_delayed_visibility_ms;
        let mut deletes = Vec::with_capacity(acknowledgements.len());

        for &(id, token) in acknowledgements {
            if !seen.insert(id) {
                return None;
            }

            let dedup_key = self.ack_response_dedup_key(owner_session_id, id, token);
            if self.dedup_store.get(&dedup_key).is_some() {
                return None;
            }

            let inflight = self.inflight.get(&id)?;
            if self.record_has_expired(&self.current_record(id).ok()??) {
                return None;
            }
            if inflight.owner_session_id != Some(owner_session_id)
                || inflight.token != token
                || inflight.expires_at <= now
            {
                return None;
            }

            let ready_mutation = Self::plan_ready_index_mutation(&staged_ready_shards, id);
            if let Some((shard, mutation)) = ready_mutation {
                Self::apply_staged_ready_mutation(
                    &mut staged_ready_shards,
                    &mut staged_ready_count,
                    shard,
                    mutation,
                );
            }

            let delayed_index_delete = Self::stage_delayed_mutation(
                &mut staged_delayed,
                &mut staged_next_delayed_visibility,
                id,
            );

            deletes.push(AckBatchDelete {
                id,
                dedup_key,
                index_plan: PersistedIndexMutationPlan {
                    ready_mutation,
                    delayed_index_delete,
                    staged_ready_count,
                    staged_delayed_count: staged_delayed.len(),
                    staged_next_delayed_visibility,
                },
            });
        }

        Some(deletes)
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    fn apply_staged_ready_mutation(
        staged_ready_shards: &mut [VecDeque<ReadyRange>],
        staged_ready_count: &mut usize,
        shard: usize,
        mutation: PersistedReadyMutation,
    ) {
        let removed_len = match mutation {
            PersistedReadyMutation::Delete { removed }
            | PersistedReadyMutation::Replace { removed, .. }
            | PersistedReadyMutation::Split { removed, .. } => Self::range_len(removed),
        };
        let inserted_len = match mutation {
            PersistedReadyMutation::Delete { .. } => 0,
            PersistedReadyMutation::Replace { inserted, .. } => Self::range_len(inserted),
            PersistedReadyMutation::Split { left, right, .. } => {
                Self::range_len(left) + Self::range_len(right)
            }
        };

        Self::apply_ready_index_mutation_to_shards(staged_ready_shards, shard, mutation);
        *staged_ready_count = staged_ready_count
            .saturating_sub(removed_len)
            .saturating_add(inserted_len);
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    fn stage_delayed_mutation(
        staged_delayed: &mut HashMap<MessageId, u64, FxBuildHasher>,
        staged_next_delayed_visibility: &mut Option<u64>,
        id: MessageId,
    ) -> Option<u64> {
        let removed = staged_delayed.remove(&id);
        if removed.is_some() {
            *staged_next_delayed_visibility = staged_delayed.values().copied().min();
        }
        removed
    }

    fn ack_response_dedup_key(&self, owner_session_id: u64, id: MessageId, token: u64) -> DedupKey {
        DedupKey {
            realm: self.queue_key.realm.clone(),
            domain: Domain::Queue,
            identifier: DedupIdentifier::QueueComplete {
                family: self.queue_key.family.as_u64(),
                area: self.queue_key.area.clone(),
                resource: self.queue_key.resource.clone(),
                owner_session_id,
                message_id: id.as_u64(),
                token,
            },
        }
    }

    /// Answer a COMPLETE, EXTEND or NACK whose session holds no lease on the
    /// message. The answer is not remembered: a retry gets the same one, and
    /// clients can name any number of messages.
    pub(super) fn response_without_lease(&self, id: MessageId) -> QueueResponse {
        if id.as_u64() >= self.next_id {
            // The queue never handed out this ID.
            return QueueResponse::InvalidToken;
        }
        match self.current_record(id) {
            Ok(Some(record))
                if record.state != QueueState::Dlq && !self.record_has_expired(&record) =>
            {
                QueueResponse::InflightExpired
            }
            Ok(_) => QueueResponse::NotFound,
            Err(message) => QueueResponse::Error { message },
        }
    }

    fn commit_ack_delete(
        &mut self,
        id: MessageId,
        index_plan: PersistedIndexMutationPlan,
    ) -> Result<(), super::mutation_storage::QueueMutationError> {
        self.commit_ack_with_admission_retry(|txn| {
            self.delete_record(txn, id)
                .map_err(|error| format!("Failed to delete message {id} in txn: {error}"))?;
            self.write_index_mutation_plan(txn, id, index_plan, None)
        })
        .map_err(|error| {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                message_id = id.as_u64(),
                error_reason = %error,
                "Failed to commit queue delete transaction"
            );
            error.with_context(&format!("Failed to commit delete txn for message {id}"))
        })?;
        self.apply_index_mutation_plan(id, index_plan, None);
        Ok(())
    }

    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    fn commit_ack_batch_delete(
        &self,
        deletes: &[AckBatchDelete],
    ) -> Result<(), super::mutation_storage::QueueMutationError> {
        self.commit_ack_with_admission_retry(|txn| {
            for delete in deletes {
                self.delete_record(txn, delete.id).map_err(|error| {
                    format!(
                        "Failed to delete message {} in queue ack batch tx: {error}",
                        delete.id
                    )
                })?;
                self.write_index_mutation_plan(txn, delete.id, delete.index_plan, None)?;
            }
            Ok(())
        })
        .map_err(|error| {
            tracing::warn!(
                queue = ?self.queue_key,
                route_family = self.queue_key.family.as_u64(),
                error_reason = %error,
                ack_count = deletes.len(),
                "Failed to commit queue ack batch transaction"
            );
            error.with_context("Failed to commit queue ack batch transaction")
        })
    }

    fn finish_ack_success(&mut self, id: MessageId, dedup_key: DedupKey) -> QueueResponse {
        self.inflight.remove(&id);
        self.evict_cached_record(id);
        self.evict_cached_body(id);
        self.retention_schedule.schedule(id, None);
        let now_epoch_ms = self.clock.now_epoch_ms();
        self.complete_success_window.record(now_epoch_ms, 1);
        if let Some(activity) = &self.activity {
            activity.record(0, 1);
        }

        let response = QueueResponse::Acked;
        if let Some(bytes) = encode_cached_response(&response) {
            self.dedup_store.record(dedup_key, bytes);
        }

        tracing::info!(
            realm = %self.queue_key.realm,
            area = %self.queue_key.area,
            resource = %self.queue_key.resource,
            message_id = id.as_u64(),
            "Queue COMPLETE processed successfully"
        );

        response
    }
}

#[cfg(test)]
mod authorization_tests {
    use super::*;

    #[test]
    fn should_reject_wrong_ack_token_without_transaction() {
        // Arrange
        let now = Instant::now();
        let inflight = Inflight {
            token: 7,
            expires_at: now + Duration::from_secs(30),
            expires_at_epoch_ms: 30_000,
            owner_session_id: Some(1),
            attempts: 1,
            inflight_epoch: 1,
        };

        // Act
        let result = validate_ack_authorization(&inflight, 8, now);

        // Assert
        assert_eq!(result, Err(AckAuthorizationError::InvalidToken));
    }
}
