//! Standalone deletion belongs to the family, outside live append sessions.

use super::model::{StreamFamilyRuntime, StreamFamilyState};
use crate::domain::{StreamClientResponseBody, StreamDropRequest};
use fitz_core::runtime::{ClientFrameMeta, Envelope};

impl StreamFamilyRuntime {
    pub(super) fn handle_drop_frame(
        &mut self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        request_started: Option<std::time::Instant>,
        request: &StreamDropRequest,
    ) {
        if let Some(response) = self.drop_refusal(envelope, meta, request) {
            self.core
                .route_stream_response(envelope, meta, &response, request_started);
            return;
        }
        let scope = request.scope.clone();
        let mode = request.mode;
        let counted = self.counted_events_in(&scope);
        let store = self.core.stream_store.clone();
        let envelope = envelope.clone_for_deferred_reply();
        let reply = self.commit_group.delivery_reply.take();
        self.commit_group.dropping = Some(scope.clone());
        self.persist(move || {
            let result = (!envelope.is_closed_session_work(meta.session_id))
                .then(|| store.drop_scope_with_deadline(&scope, mode, envelope.deadline()));
            Box::new(move |state| {
                state.commit_group.dropping = None;
                if let Some(result) = result {
                    let response = state.finish_drop(&scope, counted, result);
                    if !envelope.is_closed_session_work(meta.session_id) {
                        state.core.route_stream_response(
                            &envelope,
                            meta,
                            &response,
                            request_started,
                        );
                    }
                }
                if let Some(reply) = reply {
                    reply.send(Ok(()));
                }
            })
        });
    }

    fn drop_refusal(
        &self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        request: &StreamDropRequest,
    ) -> Option<StreamClientResponseBody> {
        let scope = &request.scope;
        if scope.route_family != meta.route_family {
            return Some(StreamFamilyState::stream_error_response(
                "route family mismatch",
            ));
        }
        if let Err(error) = scope.validate() {
            return Some(StreamFamilyState::stream_error_response(
                crate::domain::StreamClientError::new(
                    crate::domain::StreamClientErrorKind::InvalidRoute,
                    error,
                ),
            ));
        }
        if envelope.is_expired() {
            return Some(StreamFamilyState::stream_error_response(
                crate::domain::StreamClientError::new(
                    crate::domain::StreamClientErrorKind::BadRequest,
                    "Stream DROP deadline expired before admission",
                ),
            ));
        }
        if self.core.actors.iter().any(|(key, actor)| {
            actor.has_active_session()
                && scope.matches_parts(key.family, &key.realm, &key.area, &key.resource)
        }) {
            return Some(StreamFamilyState::stream_error_response(
                crate::domain::StreamClientError::new(
                    crate::domain::StreamClientErrorKind::ConcurrencyConflict,
                    "DROP scope contains an active append session",
                ),
            ));
        }
        None
    }

    fn finish_drop(
        &mut self,
        scope: &crate::domain::StreamDropScope,
        counted: Option<u64>,
        result: Result<(), String>,
    ) -> StreamClientResponseBody {
        self.uncount_dropped_events(counted.filter(|_| result.is_ok()));
        match result {
            Ok(()) => {
                // Storage takes writes, so maintenance need not wait any longer.
                self.core.tick_recovery.end_compaction_pause();
                self.forget_dropped_runtime_state(scope);
                self.core.discard_drop_notifications(scope);
                self.core.observability.forget_drop_watermarks(scope);
                self.core.mark_committed_admin_snapshot_dirty();
                StreamClientResponseBody::Ok {
                    session_id: None,
                    data: vec![],
                }
            }
            Err(error) => StreamFamilyState::stream_error_response(error),
        }
    }

    fn forget_dropped_runtime_state(&mut self, scope: &crate::domain::StreamDropScope) {
        self.core.actors.retain(|key, _| {
            !scope.matches_parts(key.family, &key.realm, &key.area, &key.resource)
        });
        self.watermark_coordinators
            .area
            .retain(|key, _| !scope.resets_area(&key.realm, &key.area));
        self.watermark_coordinators
            .realm
            .retain(|key, _| !scope.resets_realm(&key.realm));
        for commit in &mut self.pending_watermark_commits {
            commit.targets.area &= !scope.resets_area(&commit.realm, &commit.area);
            commit.targets.realm &= !scope.resets_realm(&commit.realm);
        }
        self.pending_watermark_commits
            .retain(|commit| !commit.targets.is_empty());
    }
}
