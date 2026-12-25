//! Append-session and read frames: the operations that reach `StreamActor`.

use super::{
    Envelope, IngestMetadata, Ordering, PayloadEncoder, Route, RouteFamily,
    StreamClientResponseBody, StreamFamilyState, StreamReadExecution, StreamSessionOwner,
    StreamStoreError,
};
use crate::domain::sink::model::{StreamCommitOutcome, WatermarkCommit};
use crate::domain::store::EventPayload;
use crate::domain::{StreamClientError, StreamClientErrorKind, StreamMessage};

fn requested_family(message: &StreamMessage) -> Option<RouteFamily> {
    match message {
        StreamMessage::Begin { family_id, .. }
        | StreamMessage::Read { family_id, .. }
        | StreamMessage::Last { family_id, .. }
        | StreamMessage::GetMetadata { family_id, .. } => Some(*family_id),
        StreamMessage::Append { .. }
        | StreamMessage::Commit { .. }
        | StreamMessage::Rollback { .. } => None,
    }
}

#[cfg(feature = "benchkit")]
fn start_commit_timing(envelope: &Envelope, family: u64) -> Option<std::time::Instant> {
    crate::commit_timing::finish(envelope.queued_at(), "mailbox_wait", family);
    crate::commit_timing::start()
}

#[cfg(feature = "benchkit")]
fn finish_commit_timing(
    reply_started: Option<std::time::Instant>,
    handler_started: Option<std::time::Instant>,
    family: u64,
) {
    crate::commit_timing::finish(reply_started, "reply_handoff", family);
    crate::commit_timing::finish(handler_started, "actor_commit", family);
}

impl super::super::model::StreamFamilyRuntime {
    pub(super) fn handle_actor_operation_frame(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        request_started: Option<std::time::Instant>,
        stream_msg: crate::domain::protocol::StreamMessage,
        expected_write_count: Option<u64>,
    ) {
        if requested_family(&stream_msg).is_some_and(|family| family != meta.route_family) {
            let response = StreamFamilyState::stream_error_response("route family mismatch");
            self.core
                .route_stream_response(envelope, meta, &response, request_started);
            return;
        }

        let is_begin = matches!(&stream_msg, StreamMessage::Begin { .. });
        let is_commit = matches!(&stream_msg, StreamMessage::Commit { .. });
        #[cfg(feature = "benchkit")]
        let handler_started = is_commit
            .then(|| start_commit_timing(envelope, meta.route_family.as_u64()))
            .flatten();
        let mut trace_contexts = None;
        let (response, admin_dirty) = match stream_msg {
            StreamMessage::Begin {
                family_id,
                route,
                ingest_metadata,
            } => self
                .core
                .handle_begin_operation(meta, family_id, &route, ingest_metadata),
            StreamMessage::Append {
                session_id,
                expected_offset,
                body,
                metadata,
                discriminator,
            } => self.core.handle_append_operation(
                meta,
                session_id,
                expected_offset,
                EventPayload {
                    body,
                    metadata,
                    discriminator,
                },
                envelope.trace_context().cloned(),
            ),
            StreamMessage::Commit { session_id, mode } => {
                // Check before either path can take the batch, including a
                // group commit that falls back to a direct commit.
                let mismatch = expected_write_count.and_then(|expected| {
                    self.core.write_count_mismatch(meta, session_id, expected)
                });
                if let Some(error) = mismatch {
                    self.flush_staged_commits();
                    (StreamFamilyState::stream_error_response(error), false)
                } else {
                    if self.try_stage_commit(envelope, meta, request_started, session_id, mode) {
                        return;
                    }
                    self.handle_commit_operation(meta, session_id, mode)
                }
            }
            StreamMessage::Rollback { session_id } => {
                self.core.handle_rollback_operation(meta, session_id)
            }
            StreamMessage::Read {
                family_id,
                route,
                from_offset,
                limit,
                max_bytes,
                filter,
                cursor_fingerprint,
                captured_watermark,
            } => {
                let request = StreamReadExecution {
                    family_id,
                    route: &route,
                    from_offset,
                    limit,
                    max_bytes,
                    filter: filter.as_ref(),
                    cursor_fingerprint,
                    captured_watermark,
                };
                let (answer, listed) = self.core.handle_read_operation(envelope, request);
                trace_contexts = listed;
                (answer, false)
            }
            StreamMessage::Last { family_id, route } => {
                self.core.handle_last_operation(family_id, &route)
            }
            StreamMessage::GetMetadata { family_id, route } => {
                self.core.handle_metadata_operation(family_id, &route)
            }
        };

        if admin_dirty {
            if is_commit {
                self.core.mark_committed_admin_snapshot_dirty();
            } else {
                self.core.mark_admin_snapshot_dirty();
            }
        }

        #[cfg(feature = "benchkit")]
        let reply_started = is_commit.then(crate::commit_timing::start).flatten();
        self.core.route_operation_response(
            envelope,
            meta,
            request_started,
            is_begin,
            &response,
            trace_contexts.as_ref(),
        );
        #[cfg(feature = "benchkit")]
        finish_commit_timing(reply_started, handler_started, meta.route_family.as_u64());
    }

    fn handle_commit_operation(
        &mut self,
        meta: fitz_core::runtime::ClientFrameMeta,
        session_id: u64,
        mode: crate::domain::protocol::StreamWriteMode,
    ) -> (StreamClientResponseBody, bool) {
        let outcome = self.core.handle_commit_operation(meta, session_id, mode);
        self.apply_commit_outcome(outcome)
    }

    pub(in crate::domain::sink) fn apply_commit_outcome(
        &mut self,
        outcome: StreamCommitOutcome,
    ) -> (StreamClientResponseBody, bool) {
        if let Some((event, commit)) = outcome.committed {
            self.core.handle_committed_batch(&event, &commit.batch);
            // Hand off one bounded slice before waking the committing client.
            self.core.dispatch_ready_notifications();
            self.enqueue_watermark_commit(commit);
        }
        (outcome.response, outcome.admin_dirty)
    }
}

impl StreamFamilyState {
    pub(in crate::domain::sink) fn route_operation_response(
        &mut self,
        envelope: &Envelope,
        meta: fitz_core::runtime::ClientFrameMeta,
        request_started: Option<std::time::Instant>,
        is_begin: bool,
        response: &StreamClientResponseBody,
        trace_contexts: Option<&bytes::Bytes>,
    ) {
        let begin_session = match (response, is_begin) {
            (
                StreamClientResponseBody::Ok {
                    session_id: Some(session_id),
                    ..
                },
                true,
            ) => Some(*session_id),
            _ => None,
        };
        if !self.route_stream_answer(envelope, meta, response, trace_contexts, request_started) {
            if let Some(session_id) = begin_session {
                let (_, admin_dirty) = self.handle_rollback_operation(meta, session_id);
                if admin_dirty {
                    self.mark_admin_snapshot_dirty();
                }
            }
        }
    }

    fn handle_begin_operation(
        &mut self,
        meta: fitz_core::runtime::ClientFrameMeta,
        family_id: fitz_core::runtime::routing::RouteFamily,
        route: &Route,
        ingest_metadata: Option<IngestMetadata>,
    ) -> (StreamClientResponseBody, bool) {
        if family_id != meta.route_family {
            return (Self::stream_error_response("route family mismatch"), false);
        }

        match Self::actor_key_for_route(family_id, route) {
            Ok(key) => {
                let Ok(stream_session_id) = self.next_session_id.try_update(
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                    |current| current.checked_add(1),
                ) else {
                    return (
                        Self::stream_error_response("stream session ID space exhausted"),
                        false,
                    );
                };

                match self.get_or_create_actor(&key) {
                    Ok(actor) => {
                        let begin_result = actor.begin_append_session(
                            meta.session_id,
                            stream_session_id,
                            ingest_metadata,
                        );
                        match begin_result {
                            Ok(session_id) => {
                                self.session_owners.insert(
                                    session_id,
                                    StreamSessionOwner {
                                        key,
                                        owner_session_id: meta.session_id,
                                    },
                                );
                                self.counter_inc("fitz_stream_append_sessions_started_total");
                                (
                                    StreamClientResponseBody::Ok {
                                        session_id: Some(session_id),
                                        data: vec![],
                                    },
                                    true,
                                )
                            }
                            Err(error) => {
                                if !actor.has_active_session() {
                                    self.actors.remove(&key);
                                }
                                fitz_core::observability::counter_inc(
                                    "fitz_stream_append_conflicts_total",
                                );
                                (Self::stream_error_response(error), false)
                            }
                        }
                    }
                    Err(error) => (Self::stream_error_response(error), false),
                }
            }
            Err(error) => (Self::stream_error_response(error), false),
        }
    }

    pub(in crate::domain::sink) fn session_owner_for(
        &mut self,
        owner_session_id: u64,
        family_id: RouteFamily,
        stream_session_id: u64,
    ) -> Option<StreamSessionOwner> {
        self.session_owners
            .for_owner(stream_session_id, owner_session_id, family_id)
    }

    fn write_count_mismatch(
        &mut self,
        meta: fitz_core::runtime::ClientFrameMeta,
        session_id: u64,
        expected: u64,
    ) -> Option<StreamClientError> {
        let owner = self.session_owner_for(meta.session_id, meta.route_family, session_id)?;
        let actor = self.actors.get(&owner.key)?;
        let accepted = actor.staged_write_count(meta.session_id, session_id)?;
        (accepted != expected).then(|| {
            StreamClientError::new(
                StreamClientErrorKind::WriteCountMismatch,
                format!("COMMIT expected {expected} writes but accepted {accepted}"),
            )
        })
    }

    fn handle_append_operation(
        &mut self,
        meta: fitz_core::runtime::ClientFrameMeta,
        session_id: u64,
        expected_offset: u64,
        event: EventPayload,
        trace_context: Option<bytes::Bytes>,
    ) -> (StreamClientResponseBody, bool) {
        let Some(owner) = self.session_owner_for(meta.session_id, meta.route_family, session_id)
        else {
            return (
                Self::stream_error_response(StreamStoreError::SessionNotFound),
                false,
            );
        };
        let Some(actor) = self.actors.get_mut(&owner.key) else {
            return (
                Self::stream_error_response(StreamStoreError::SessionNotFound),
                false,
            );
        };
        let append_result = actor.append_to_session_with_discriminator_for_owner(
            meta.session_id,
            session_id,
            expected_offset,
            event.body,
            event.metadata,
            event.discriminator,
        );
        match append_result {
            Ok(assigned_offset) => {
                if let Some(trace_context) = trace_context {
                    actor.keep_trace_context(trace_context);
                }
                let mut encoder = PayloadEncoder::new();
                encoder.put_u64(assigned_offset);
                (
                    StreamClientResponseBody::Ok {
                        session_id: None,
                        data: encoder.finish(),
                    },
                    false,
                )
            }
            Err(error) => {
                let removed = self.remove_inactive_append_session(session_id, &owner.key);
                (Self::stream_error_response(error), removed)
            }
        }
    }

    fn handle_commit_operation(
        &mut self,
        meta: fitz_core::runtime::ClientFrameMeta,
        session_id: u64,
        mode: crate::domain::protocol::StreamWriteMode,
    ) -> StreamCommitOutcome {
        let mode = self.resolve_write_mode(mode);
        let Some(owner) = self.session_owner_for(meta.session_id, meta.route_family, session_id)
        else {
            return StreamCommitOutcome {
                response: Self::stream_error_response(StreamStoreError::SessionNotFound),
                committed: None,
                admin_dirty: false,
            };
        };
        let commit_result = {
            self.actors
                .get_mut(&owner.key)
                .expect("session owner references a live Stream actor")
                .commit_session_for_owner(meta.session_id, session_id, mode)
        };
        self.complete_commit_operation(&owner, session_id, commit_result)
    }

    pub(in crate::domain::sink) fn resolve_write_mode(
        &self,
        mode: crate::domain::protocol::StreamWriteMode,
    ) -> crate::domain::protocol::StreamWriteMode {
        if mode == crate::domain::protocol::StreamWriteMode::Sync {
            self.sync_write_mode
        } else {
            mode
        }
    }

    pub(in crate::domain::sink) fn complete_commit_operation(
        &mut self,
        owner: &StreamSessionOwner,
        session_id: u64,
        commit_result: Result<crate::domain::protocol::CommitSessionResponse, String>,
    ) -> StreamCommitOutcome {
        match commit_result {
            Ok(commit) => {
                // Storage takes writes, so compaction need not wait any longer.
                self.tick_recovery.end_compaction_pause();
                self.session_owners.remove(session_id);
                self.actors.remove(&owner.key);
                self.counter_inc("fitz_stream_append_sessions_ended_total");
                self.count_committed_events(
                    (&owner.key.realm, &owner.key.area, &owner.key.resource),
                    commit.batch_size,
                );
                let watermark_commit = WatermarkCommit {
                    family: owner.key.family,
                    realm: owner.key.realm.clone(),
                    area: owner.key.area.clone(),
                    targets: crate::domain::sink::model::WatermarkTargets::both(),
                    batch: crate::domain::protocol::BatchCommitted {
                        first_area_offset: commit.first_area_offset,
                        last_area_offset: commit.last_area_offset,
                        first_realm_offset: commit.first_realm_offset,
                        last_realm_offset: commit.last_realm_offset,
                        first_global_offset: commit.first_global_offset,
                        last_global_offset: commit.last_global_offset,
                    },
                };
                let event = fitz_core::runtime::DomainPublishEvent::new(
                    owner.key.family,
                    owner.key.resource_route(),
                    Self::encode_stream_commit_notify_payload(&commit),
                )
                .with_trace_context(commit.trace_context);
                StreamCommitOutcome {
                    response: StreamClientResponseBody::Ok {
                        session_id: None,
                        data: vec![],
                    },
                    committed: Some((event, watermark_commit)),
                    admin_dirty: true,
                }
            }
            Err(error) => {
                self.recount_after_failed_commit(&error);
                let removed = self.remove_inactive_append_session(session_id, &owner.key);
                self.recheck_commit_scopes(&owner.key.realm, &owner.key.area);
                StreamCommitOutcome {
                    response: Self::stream_error_response(error),
                    committed: None,
                    admin_dirty: removed,
                }
            }
        }
    }

    fn handle_rollback_operation(
        &mut self,
        meta: fitz_core::runtime::ClientFrameMeta,
        session_id: u64,
    ) -> (StreamClientResponseBody, bool) {
        let Some(owner) = self.session_owner_for(meta.session_id, meta.route_family, session_id)
        else {
            return (
                Self::stream_error_response(StreamStoreError::SessionNotFound),
                false,
            );
        };
        let rollback_result = {
            self.actors
                .get_mut(&owner.key)
                .expect("session owner references a live Stream actor")
                .rollback_session_for_owner(meta.session_id, session_id)
        };
        match rollback_result {
            Ok(()) => {
                self.session_owners.remove(session_id);
                self.actors.remove(&owner.key);
                self.counter_inc("fitz_stream_append_sessions_ended_total");
                self.recheck_commit_scopes(&owner.key.realm, &owner.key.area);
                (
                    StreamClientResponseBody::Ok {
                        session_id: None,
                        data: vec![],
                    },
                    true,
                )
            }
            Err(error) => (Self::stream_error_response(error), false),
        }
    }

    fn remove_inactive_append_session(
        &mut self,
        session_id: u64,
        key: &crate::domain::sink::model::StreamResourceScope,
    ) -> bool {
        if self
            .actors
            .get(key)
            .is_some_and(crate::domain::StreamActor::has_active_session)
        {
            return false;
        }
        self.session_owners.remove(session_id);
        self.actors.remove(key);
        self.counter_inc("fitz_stream_append_sessions_ended_total");
        true
    }

    fn encode_operation_result(
        result: Result<Vec<u8>, String>,
    ) -> (StreamClientResponseBody, bool) {
        match result {
            Ok(data) => (
                StreamClientResponseBody::Ok {
                    session_id: None,
                    data,
                },
                false,
            ),
            Err(error) => (Self::stream_error_response(error), false),
        }
    }

    /// The answer to a READ and its `trace_contexts` field.
    fn handle_read_operation(
        &mut self,
        envelope: &Envelope,
        request: StreamReadExecution<'_>,
    ) -> (StreamClientResponseBody, Option<bytes::Bytes>) {
        let read = self.encode_read_response_data(request);
        let trace_contexts = read
            .as_ref()
            .ok()
            .filter(|_| envelope.accepts_trace_contexts())
            .and_then(|read| {
                self.stream_store.read_trace_contexts(
                    request.family_id.as_u64(),
                    &read.items,
                    read.data.len(),
                    request.max_bytes,
                )
            });
        let (answer, _) = Self::encode_operation_result(read.map(|read| read.data));
        (answer, trace_contexts)
    }

    fn handle_last_operation(
        &mut self,
        family_id: fitz_core::runtime::routing::RouteFamily,
        route: &Route,
    ) -> (StreamClientResponseBody, bool) {
        Self::encode_operation_result(self.encode_last_response_data(family_id, route))
    }

    fn handle_metadata_operation(
        &mut self,
        family_id: fitz_core::runtime::routing::RouteFamily,
        route: &Route,
    ) -> (StreamClientResponseBody, bool) {
        Self::encode_operation_result(self.encode_metadata_response_data(family_id, route))
    }
}
