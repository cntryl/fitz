//! Stream actor: live append-session owner for a single resource stream.

use crate::domain::prepared_filter::ReadPredicate;
use bytes::Bytes;
use std::sync::Arc;

use fitz_core::runtime::routing::RouteFamily;

use super::protocol::{
    CommitSessionResponse, GetMetadataResponse, IngestMetadata, PeekResponse, ReadResponse,
    StreamClientError, StreamClientErrorKind, StreamDiscriminator, StreamFilterSet,
    StreamWriteMode, ERR_BATCH_TOO_LARGE, ERR_EMPTY_BATCH, MAX_EVENT_SIZE,
};
use super::store::write_admission::commit_outcome_is_unknown;
use super::store::{
    CommitRecordsParams, DropFence, EventPayload, EventTraceContext, StreamStore, StreamStoreError,
};

#[derive(Debug, Clone)]
struct ActiveAppendSession {
    stream_session_id: u64,
    owner_session_id: u64,
    expected_offset: Option<u64>,
    staged_events: Vec<EventPayload>,
    total_bytes: usize,
    /// In event order. Kept only in the room that the events leave free.
    trace_contexts: Vec<EventTraceContext>,
    trace_context_bytes: usize,
    ingest_metadata: Option<IngestMetadata>,
    drop_fence: DropFence,
}

impl ActiveAppendSession {
    fn staged_bytes(&self) -> usize {
        self.total_bytes.saturating_add(self.trace_context_bytes)
    }

    /// Give up trace contexts, the newest first, that the batch has no room for.
    fn make_room(&mut self, max_batch_bytes: usize) {
        while self.staged_bytes() > max_batch_bytes {
            let Some(trace_context) = self.trace_contexts.pop() else {
                return;
            };
            self.trace_context_bytes -= trace_context.value.len();
        }
    }
}

/// A session batch taken for a durable commit.
pub(crate) struct PendingSessionCommit {
    session: ActiveAppendSession,
    expected_offset: u64,
}

impl PendingSessionCommit {
    pub(crate) fn params<'a>(
        &'a self,
        family: u64,
        realm: &'a str,
        area: &'a str,
        resource: &'a str,
        mode: StreamWriteMode,
    ) -> (CommitRecordsParams<'a>, DropFence) {
        (
            CommitRecordsParams {
                family,
                realm,
                area,
                resource,
                expected_resource_next_offset: self.expected_offset,
                events: &self.session.staged_events,
                ingest_metadata: self.session.ingest_metadata.clone(),
                mode,
            },
            self.session.drop_fence,
        )
    }

    /// Payload bytes staged in the batch.
    #[must_use]
    pub(crate) fn staged_bytes(&self) -> usize {
        self.session.staged_bytes()
    }

    /// The trace contexts of events in the batch.
    #[must_use]
    pub(crate) fn trace_contexts(&self) -> &[EventTraceContext] {
        &self.session.trace_contexts
    }
}

/// Warm in-memory append-session state for a single resource stream.
///
/// The actor holds only live session state for the current broker process.
/// Committed events, offsets, and metadata stay in [`StreamStore`].
pub struct StreamActor {
    family_id: RouteFamily,
    realm: String,
    area: String,
    resource: String,
    store: Arc<StreamStore>,
    /// `None` after a commit with an unknown outcome: only storage can tell.
    next_resource_offset: Option<u64>,
    drop_fence: DropFence,
    active_session: Option<ActiveAppendSession>,
}

impl StreamActor {
    /// # Errors
    ///
    /// Returns an error when loading the next durable resource offset from the
    /// backing `StreamStore` fails.
    pub fn new(
        family_id: RouteFamily,
        realm: String,
        area: String,
        resource: String,
        store: Arc<StreamStore>,
    ) -> Result<Self, String> {
        let drop_fence = store.resource_drop_fence(family_id.as_u64(), &realm, &area, &resource)?;
        let next_resource_offset =
            store.get_next_resource_offset(family_id.as_u64(), &realm, &area, &resource)?;

        Ok(Self {
            family_id,
            realm,
            area,
            resource,
            store,
            next_resource_offset: Some(next_resource_offset),
            drop_fence,
            active_session: None,
        })
    }

    pub(crate) fn pending_bytes(&self) -> usize {
        self.active_session
            .as_ref()
            .map_or(0, ActiveAppendSession::staged_bytes)
    }

    pub fn has_active_session(&self) -> bool {
        self.active_session.is_some()
    }

    /// Another writer changed the resource, or may have.
    pub(crate) fn forget_resource_end(&mut self) {
        self.next_resource_offset = None;
    }

    /// Read the end of the resource from storage if it is not known.
    fn load_resource_end(&mut self) -> Result<(), String> {
        if self.next_resource_offset.is_none() {
            self.next_resource_offset = Some(self.store.get_next_resource_offset(
                self.family_id.as_u64(),
                &self.realm,
                &self.area,
                &self.resource,
            )?);
        }
        Ok(())
    }

    /// # Errors
    ///
    /// Returns an error when a live append session is already active for this
    /// resource stream.
    pub fn begin_append_session(
        &mut self,
        owner_session_id: u64,
        stream_session_id: u64,
        ingest_metadata: Option<IngestMetadata>,
    ) -> Result<u64, String> {
        if self.active_session.is_some() {
            return Err("session already active".to_string());
        }

        let drop_fence = self.store.resource_drop_fence(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
        )?;
        if drop_fence != self.drop_fence || self.next_resource_offset.is_none() {
            self.next_resource_offset = Some(self.store.get_next_resource_offset(
                self.family_id.as_u64(),
                &self.realm,
                &self.area,
                &self.resource,
            )?);
            self.drop_fence = drop_fence;
        }

        self.active_session = Some(ActiveAppendSession {
            stream_session_id,
            owner_session_id,
            expected_offset: None,
            staged_events: Vec::new(),
            total_bytes: 0,
            trace_contexts: Vec::new(),
            trace_context_bytes: 0,
            ingest_metadata,
            drop_fence,
        });
        Ok(stream_session_id)
    }

    /// # Errors
    ///
    /// Returns an error when the session is missing, the expected offset does
    /// not match the live staged state, the event exceeds size limits, or the
    /// staged batch exceeds configured limits.
    pub fn append_to_session_with_discriminator_for_owner(
        &mut self,
        owner_session_id: u64,
        stream_session_id: u64,
        expected_offset: u64,
        body: Bytes,
        metadata: Option<Bytes>,
        discriminator: Option<StreamDiscriminator>,
    ) -> Result<u64, String> {
        self.ensure_session_current(owner_session_id, stream_session_id)?;
        // The first APPEND of a session is checked against the end.
        if self
            .active_session
            .as_ref()
            .is_some_and(|session| session.expected_offset.is_none())
        {
            self.load_resource_end()?;
        }
        let session = self
            .active_session
            .as_mut()
            .filter(|session| {
                session.stream_session_id == stream_session_id
                    && session.owner_session_id == owner_session_id
            })
            .ok_or_else(|| {
                StreamStoreError::SessionNotFound
                    .client_message()
                    .to_string()
            })?;

        let assigned_offset = if let Some(base_expected_offset) = session.expected_offset {
            let staged_event_count = u64::try_from(session.staged_events.len()).map_err(|_| {
                StreamStoreError::ConcurrencyConflict
                    .client_message()
                    .to_string()
            })?;
            let next_expected_offset = base_expected_offset
                .checked_add(staged_event_count)
                .ok_or_else(|| {
                    StreamStoreError::ConcurrencyConflict
                        .client_message()
                        .to_string()
                })?;
            if expected_offset != next_expected_offset {
                return Err(StreamStoreError::ConcurrencyConflict
                    .client_message()
                    .to_string());
            }
            next_expected_offset
        } else {
            if Some(expected_offset) != self.next_resource_offset {
                return Err(StreamStoreError::ConcurrencyConflict
                    .client_message()
                    .to_string());
            }
            session.expected_offset = Some(expected_offset);
            expected_offset
        };

        let payload_bytes = body
            .len()
            .checked_add(metadata.as_ref().map_or(0, Bytes::len))
            .ok_or_else(|| "event too large".to_string())?;
        if payload_bytes > MAX_EVENT_SIZE {
            return Err("event too large".to_string());
        }

        let event_size = payload_bytes
            .checked_add(
                discriminator
                    .as_ref()
                    .map_or(0, |value| value.as_str().len()),
            )
            .ok_or_else(|| "event too large".to_string())?;

        let limits = self.store.batch_limits();
        let next_event_count = session
            .staged_events
            .len()
            .checked_add(1)
            .ok_or_else(|| ERR_BATCH_TOO_LARGE.to_string())?;
        let next_total_bytes = session
            .total_bytes
            .checked_add(event_size)
            .ok_or_else(|| ERR_BATCH_TOO_LARGE.to_string())?;
        if next_event_count > limits.max_batch_events || next_total_bytes > limits.max_batch_bytes {
            return Err(ERR_BATCH_TOO_LARGE.to_string());
        }

        session.total_bytes = next_total_bytes;
        session.staged_events.push(EventPayload {
            body,
            metadata,
            discriminator,
        });
        session.make_room(limits.max_batch_bytes);
        Ok(assigned_offset)
    }

    /// Keep the trace context of the event that the active session appended
    /// last. It counts towards the size limits of an event and of a batch, but
    /// never makes either fail: without room for it, the event has none.
    pub(crate) fn keep_trace_context(&mut self, value: Bytes) {
        let max_batch_bytes = self.store.batch_limits().max_batch_bytes;
        let Some(session) = self.active_session.as_mut() else {
            return;
        };
        let Some(event) = session.staged_events.last() else {
            return;
        };
        let event_bytes = event.body.len() + event.metadata.as_ref().map_or(0, Bytes::len);
        if event_bytes + value.len() > MAX_EVENT_SIZE
            || session.staged_bytes() + value.len() > max_batch_bytes
        {
            return;
        }
        session.trace_context_bytes += value.len();
        session.trace_contexts.push(EventTraceContext {
            index: session.staged_events.len() - 1,
            value,
        });
    }

    /// # Errors
    ///
    /// Returns an error when the session is missing, empty, uninitialized, or
    /// when the durable commit fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn commit_session_for_owner(
        &mut self,
        owner_session_id: u64,
        stream_session_id: u64,
        mode: StreamWriteMode,
    ) -> Result<CommitSessionResponse, String> {
        let pending = self
            .take_commit(owner_session_id, stream_session_id, None)
            .map_err(|error| error.message)?;
        self.commit_pending(pending, mode)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn commit_pending(
        &mut self,
        pending: PendingSessionCommit,
        mode: StreamWriteMode,
    ) -> Result<CommitSessionResponse, String> {
        let (params, drop_fence) = self.commit_params(&pending, mode);
        let result = self
            .store
            .commit_records_fenced(params, pending.trace_contexts(), drop_fence);
        self.finish_commit(pending, result)
    }

    /// Take the session's staged batch for a durable commit. Pass the result
    /// of storing [`StreamActor::commit_params`] to
    /// [`StreamActor::finish_commit`].
    ///
    /// # Errors
    ///
    /// Validate ownership and the DROP fence before comparing the count. A
    /// mismatch leaves the live session and all of its events in place.
    pub(crate) fn take_commit(
        &mut self,
        owner_session_id: u64,
        stream_session_id: u64,
        expected_write_count: Option<u64>,
    ) -> Result<PendingSessionCommit, StreamClientError> {
        self.ensure_session_current(owner_session_id, stream_session_id)?;
        let session = self
            .active_session
            .take()
            .ok_or(StreamStoreError::SessionNotFound)?;
        let accepted = session.staged_events.len() as u64;
        if let Some(expected) = expected_write_count.filter(|&count| count != accepted) {
            self.active_session = Some(session);
            return Err(StreamClientError::new(
                StreamClientErrorKind::WriteCountMismatch,
                format!("COMMIT expected {expected} writes but accepted {accepted}"),
            ));
        }

        if session.staged_events.is_empty() {
            self.active_session = Some(session);
            return Err(ERR_EMPTY_BATCH.into());
        }

        let Some(expected_offset) = session.expected_offset else {
            self.active_session = Some(session);
            return Err("session not initialized".into());
        };
        Ok(PendingSessionCommit {
            session,
            expected_offset,
        })
    }

    /// Storage parameters for a taken batch.
    #[must_use]
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn commit_params<'a>(
        &'a self,
        pending: &'a PendingSessionCommit,
        mode: StreamWriteMode,
    ) -> (CommitRecordsParams<'a>, DropFence) {
        pending.params(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
            mode,
        )
    }

    /// Apply the storage result of a taken batch. A failure other than a DROP
    /// returns the session so the client may retry or roll back.
    ///
    /// # Errors
    ///
    /// Returns the client-facing storage error.
    pub(crate) fn finish_commit(
        &mut self,
        pending: PendingSessionCommit,
        result: Result<super::store::CommitResponse, String>,
    ) -> Result<CommitSessionResponse, String> {
        let response = match result {
            Ok(response) => response,
            Err(error) => {
                if commit_outcome_is_unknown(&error) {
                    self.next_resource_offset = None;
                }
                let store_error = StreamStoreError::from_store_message(&error);
                if store_error != Some(StreamStoreError::Dropped) {
                    self.active_session = Some(pending.session);
                }
                return Err(store_error.map_or(error, |error| error.client_message().to_string()));
            }
        };

        self.next_resource_offset = Some(response.last_resource_offset.saturating_add(1));
        Ok(CommitSessionResponse {
            first_resource_offset: response.first_resource_offset,
            last_resource_offset: response.last_resource_offset,
            first_area_offset: response.first_area_offset,
            last_area_offset: response.last_area_offset,
            first_realm_offset: response.first_realm_offset,
            last_realm_offset: response.last_realm_offset,
            first_global_offset: response.first_global_offset,
            last_global_offset: response.last_global_offset,
            batch_size: response.batch_size,
            ingest_metadata: response.ingest_metadata,
            trace_context: pending
                .session
                .trace_contexts
                .into_iter()
                .next()
                .map(|trace_context| trace_context.value),
        })
    }

    /// # Errors
    ///
    /// Returns an error when the session is missing or owned by a different
    /// caller.
    pub fn rollback_session_for_owner(
        &mut self,
        owner_session_id: u64,
        stream_session_id: u64,
    ) -> Result<(), String> {
        let session = self.active_session.take().ok_or_else(|| {
            StreamStoreError::SessionNotFound
                .client_message()
                .to_string()
        })?;

        if session.stream_session_id != stream_session_id
            || session.owner_session_id != owner_session_id
        {
            self.active_session = Some(session);
            return Err(StreamStoreError::SessionNotFound
                .client_message()
                .to_string());
        }

        if let Err(error) = self.store.abandon_pending_global_reservation(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
        ) {
            self.active_session = Some(session);
            return Err(error);
        }

        Ok(())
    }

    pub fn cleanup_session(&mut self, owner_session_id: u64) -> Option<u64> {
        let matches_owner = self
            .active_session
            .as_ref()
            .is_some_and(|session| session.owner_session_id == owner_session_id);
        if !matches_owner {
            return None;
        }
        let session = self.active_session.take()?;
        if let Err(error) = self.store.abandon_pending_global_reservation(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
        ) {
            tracing::warn!(
                domain = "stream",
                route_family = self.family_id.id(),
                realm = self.realm.as_str(),
                area = self.area.as_str(),
                resource = self.resource.as_str(),
                error = %error,
                "Stream cleanup could not resolve an abandoned global reservation"
            );
        }
        Some(session.stream_session_id)
    }

    fn ensure_session_current(
        &mut self,
        owner_session_id: u64,
        stream_session_id: u64,
    ) -> Result<(), String> {
        let session = self
            .active_session
            .as_ref()
            .filter(|session| {
                session.owner_session_id == owner_session_id
                    && session.stream_session_id == stream_session_id
            })
            .ok_or_else(|| {
                StreamStoreError::SessionNotFound
                    .client_message()
                    .to_string()
            })?;
        let cutoff = self.store.resource_drop_fence(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
        )?;
        if cutoff != session.drop_fence {
            self.cleanup_session(owner_session_id);
            return Err(StreamStoreError::Dropped.store_code().to_string());
        }
        Ok(())
    }

    /// # Errors
    ///
    /// Returns an error when the underlying durable read fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn read(
        &self,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
    ) -> Result<ReadResponse, String> {
        self.read_with_filter(from_offset, limit, max_bytes, None)
    }

    /// # Errors
    ///
    /// Returns an error when the underlying durable read fails.
    pub fn read_with_filter(
        &self,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<&StreamFilterSet>,
    ) -> Result<ReadResponse, String> {
        self.read_with_predicate(
            from_offset,
            limit,
            max_bytes,
            filter.map(ReadPredicate::Inline),
        )
    }

    pub(super) fn read_with_predicate(
        &self,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<ReadPredicate<'_>>,
    ) -> Result<ReadResponse, String> {
        let is_past_the_end = self
            .next_resource_offset
            .is_some_and(|next| from_offset >= next);
        if limit == 0 || is_past_the_end {
            return Ok(ReadResponse {
                items: Vec::new(),
                cursor: StreamStore::unread_resource_cursor(from_offset),
            });
        }

        let params = crate::domain::store::ReadResourceParams {
            family: self.family_id.as_u64(),
            realm: &self.realm,
            area: &self.area,
            resource: &self.resource,
            from_offset,
            limit,
            max_bytes,
        };
        let (items, cursor) = self.store.read_resource_with_predicate(&params, filter)?;
        Ok(ReadResponse { items, cursor })
    }

    /// # Errors
    ///
    /// Returns an error when the underlying durable peek fails.
    pub fn last(&self) -> Result<PeekResponse, String> {
        if self.next_resource_offset == Some(0) {
            return Ok(PeekResponse { record: None });
        }

        let record = self.store.peek_resource(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
        )?;
        Ok(PeekResponse { record })
    }

    /// # Errors
    ///
    /// Returns an error when loading durable stream metadata fails.
    pub fn metadata(&self) -> Result<GetMetadataResponse, String> {
        let metadata = self.store.get_metadata(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            &self.resource,
        )?;
        Ok(GetMetadataResponse { metadata })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_refresh_a_cached_resource_head_after_drop_before_begin() {
        // Arrange
        let family = RouteFamily::new(1);
        let store = Arc::new(StreamStore::new(
            fitz_storage::testkit::create_test_engine_with_cfs(vec![1]),
        ));
        store
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "acme",
                area: "logs",
                resource: "events",
                expected_resource_next_offset: 0,
                events: &[EventPayload {
                    body: Bytes::from_static(b"old"),
                    metadata: None,
                    discriminator: None,
                }],
                ingest_metadata: None,
                mode: StreamWriteMode::Sync,
            })
            .unwrap();
        let mut actor = StreamActor::new(
            family,
            "acme".into(),
            "logs".into(),
            "events".into(),
            store.clone(),
        )
        .unwrap();
        let scope =
            crate::domain::StreamDropScope::parse(family, "stream://acme/logs/events").unwrap();
        store.drop_scope(&scope, StreamWriteMode::Sync).unwrap();

        // Act
        actor.begin_append_session(7, 9, None).unwrap();
        let assigned = actor.append_to_session_with_discriminator_for_owner(
            7,
            9,
            0,
            Bytes::from_static(b"new"),
            None,
            None,
        );

        // Assert
        assert_eq!(assigned.unwrap(), 0);
    }
    use fitz_storage::testkit::create_test_engine_with_cfs;

    mod invariants;
    mod state_model;
    mod trace_context;

    #[test]
    fn should_preserve_active_session_given_store_commit_failure() {
        // Arrange
        let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
        let mut actor = StreamActor::new(
            RouteFamily::new(1),
            "test".to_string(),
            "events".to_string(),
            "orders".to_string(),
            store.clone(),
        )
        .expect("create actor");
        actor
            .begin_append_session(10, 100, None)
            .expect("begin append session");
        actor
            .append_to_session_with_discriminator_for_owner(
                10,
                100,
                0,
                Bytes::from_static(b"retry"),
                None,
                None,
            )
            .expect("append staged event");
        store.fail_next_promotion_frontier_commit_for_tests();

        // Act
        let failed = actor.commit_session_for_owner(10, 100, StreamWriteMode::Buffered);
        let retry = actor
            .commit_session_for_owner(10, 100, StreamWriteMode::Buffered)
            .expect("retry commit should preserve staged event");
        let (records, cursor) = store
            .read_resource(&crate::domain::store::ReadResourceParams {
                family: 1,
                realm: "test",
                area: "events",
                resource: "orders",
                from_offset: 0,
                limit: 10,
                max_bytes: None,
            })
            .expect("read committed resource records");

        // Assert
        assert_eq!(
            failed.expect_err("injected store failure should fail"),
            "Injected stream commit failure"
        );
        assert_eq!(retry.first_resource_offset, 0);
        assert_eq!(retry.first_area_offset, 0);
        assert_eq!(retry.first_realm_offset, 0);
        assert!(!actor.has_active_session());
        assert_eq!(records.len(), 1);
        assert_eq!(cursor.last_resource_offset, 0);
    }

    #[test]
    fn should_resolve_retry_reservation_when_session_is_rolled_back() {
        // Arrange
        let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
        let mut actor = StreamActor::new(
            RouteFamily::new(1),
            "test".to_string(),
            "events".to_string(),
            "orders".to_string(),
            store.clone(),
        )
        .expect("create actor");
        actor
            .begin_append_session(10, 100, None)
            .expect("begin append session");
        actor
            .append_to_session_with_discriminator_for_owner(
                10,
                100,
                0,
                Bytes::from_static(b"abandoned"),
                None,
                None,
            )
            .expect("append staged event");
        store.fail_next_promotion_frontier_commit_for_tests();
        let _failed = actor.commit_session_for_owner(10, 100, StreamWriteMode::Buffered);
        let later_events = [EventPayload {
            body: Bytes::from_static(b"visible"),
            metadata: None,
            discriminator: None,
        }];
        store
            .commit_records(CommitRecordsParams {
                family: 1,
                realm: "test",
                area: "events",
                resource: "audit",
                expected_resource_next_offset: 0,
                events: &later_events,
                ingest_metadata: None,
                mode: StreamWriteMode::Buffered,
            })
            .expect("commit later global range");
        let held_watermark = store.get_global_watermark(1).expect("held watermark");

        // Act
        actor
            .rollback_session_for_owner(10, 100)
            .expect("roll back failed commit session");

        // Assert
        assert_eq!(held_watermark, 0);
        assert_eq!(
            store.get_global_watermark(1).expect("advanced watermark"),
            2
        );
        assert!(!actor.has_active_session());
    }

    #[test]
    fn should_reject_an_append_above_the_event_payload_limit() {
        // Arrange
        // Oversized events must be rejected before staging or commit.
        let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
        let mut actor = StreamActor::new(
            RouteFamily::new(1),
            "test".to_string(),
            "events".to_string(),
            "orders".to_string(),
            store,
        )
        .expect("create actor");
        actor
            .begin_append_session(10, 100, None)
            .expect("begin append session");

        // Act
        let rejected = actor.append_to_session_with_discriminator_for_owner(
            10,
            100,
            0,
            Bytes::from(vec![b'a'; MAX_EVENT_SIZE + 1]),
            None,
            None,
        );

        // Assert
        let error = rejected.expect_err("an unreadable append must be refused");
        assert!(
            error.contains("event too large"),
            "unexpected error: {error}"
        );
        assert!(
            actor
                .commit_session_for_owner(10, 100, StreamWriteMode::Buffered)
                .is_err(),
            "the refused event must not have been staged for commit"
        );
    }

    #[test]
    fn should_accept_an_append_at_the_published_event_size_limit() {
        // Arrange
        // The public limit reserves enough space for the largest valid route,
        // so an event at that boundary must remain readable here.
        let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
        let realm = "r".repeat(
            fitz_core::utils::route_shape::MAX_ROUTE_BYTES
                - "stream://".len()
                - "/events/orders".len(),
        );
        let mut actor = StreamActor::new(
            RouteFamily::new(1),
            realm,
            "events".to_string(),
            "orders".to_string(),
            store.clone(),
        )
        .expect("create actor");
        actor
            .begin_append_session(10, 100, None)
            .expect("begin append session");
        let largest_body = MAX_EVENT_SIZE;

        // Act
        let accepted = actor.append_to_session_with_discriminator_for_owner(
            10,
            100,
            0,
            Bytes::from(vec![b'a'; largest_body]),
            None,
            None,
        );
        actor
            .commit_session_for_owner(10, 100, StreamWriteMode::Buffered)
            .expect("commit the largest readable event");
        let read = actor.read(0, 10, None).expect("read it back");

        // Assert
        assert_eq!(accepted, Ok(0));
        assert_eq!(
            read.items.len(),
            1,
            "the largest accepted event must read back"
        );
    }

    #[test]
    fn should_preserve_active_session_given_uninitialized_staged_state() {
        // Arrange
        let store = Arc::new(StreamStore::new(create_test_engine_with_cfs(vec![1])));
        let mut actor = StreamActor::new(
            RouteFamily::new(1),
            "test".to_string(),
            "events".to_string(),
            "orders".to_string(),
            store,
        )
        .expect("create actor");
        actor
            .begin_append_session(10, 100, None)
            .expect("begin append session");
        let session = actor.active_session.as_mut().expect("active session");
        session.staged_events.push(EventPayload {
            body: Bytes::from_static(b"staged"),
            metadata: None,
            discriminator: None,
        });
        session.total_bytes = 6;

        // Act
        let result = actor.commit_session_for_owner(10, 100, StreamWriteMode::Buffered);

        // Assert
        assert_eq!(
            result.expect_err("uninitialized state should fail"),
            "session not initialized"
        );
        assert!(actor.has_active_session());
    }
}
