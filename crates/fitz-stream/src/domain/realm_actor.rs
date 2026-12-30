//! Realm actor: tracks the realm watermark

use std::collections::BTreeMap;
use std::sync::Arc;

use fitz_core::runtime::actor::Context;
use fitz_core::runtime::domain_event::DomainPublishEvent;
use fitz_core::runtime::routing::{Route, RouteFamily};
use fitz_core::runtime::Actor;

use super::constants::WATERMARK_PERSIST_RETRY_MS;
use super::protocol::StreamCoordinationMessage;
use super::store::StreamStore;
use super::watermark_notification::{CommittedRange, WatermarkNotification};

/// `RealmActor` tracks the realm watermark
///
/// Responsibilities:
/// - Track committed realm-wide ranges from `BatchCommitted` notifications
/// - Calculate and advance the realm watermark (highest contiguous
///   *realm-wide* offset), mirroring `AreaActor`'s own contiguous-range
///   algorithm but over the realm-wide offset space rather than area-local.
///
/// Realm-wide offsets are assigned by one counter shared across every area in
/// the realm, so the realm watermark cannot be derived by aggregating each
/// area's own area-local watermark (those are a different, incomparable
/// numbering space) — it must track realm-wide contiguity directly, the same
/// way `AreaActor` tracks area-local contiguity.
pub struct RealmActor {
    family_id: RouteFamily,

    /// Realm identity
    realm: String,

    /// Storage layer for watermark persistence
    store: Arc<StreamStore>,

    durable_metrics: Arc<super::metrics::StreamDurableMetrics>,

    /// Realm watermark (highest contiguous committed realm-wide offset).
    ///
    /// `None` means no offset has committed yet. Offset 0 is a valid
    /// committed watermark because realm offsets are minted from zero.
    realm_watermark: Option<u64>,

    /// Whether the durable realm watermark was loaded successfully.
    watermark_initialized: bool,

    /// Broker-side reset fence; never exposed as a client generation token.
    drop_cutoff: Option<u64>,

    /// Committed realm-wide ranges from `BatchCommitted` (for watermark
    /// calculation). Key: `first_realm_offset`, Value: `last_realm_offset`.
    committed_ranges: BTreeMap<u64, CommittedRange>,

    /// Debounced, retryable realm watermark notification state.
    notification: WatermarkNotification,

    /// Retry timer for failed realm watermark persistence attempts
    watermark_retry_timer: Option<fitz_core::runtime::context::TimerId>,
}

impl RealmActor {
    pub fn new(
        family_id: RouteFamily,
        realm: String,
        store: Arc<StreamStore>,
        durable_metrics: Arc<super::metrics::StreamDurableMetrics>,
    ) -> Self {
        let drop_cutoff = store.realm_drop_cutoff(family_id.as_u64(), &realm).ok();
        let (realm_watermark, watermark_initialized) =
            match store.get_persisted_realm_watermark(family_id.as_u64(), &realm) {
                Ok(watermark) => (watermark, true),
                Err(error) => {
                    tracing::warn!(
                        domain = "stream",
                        route_family = family_id.id(),
                        realm = realm.as_str(),
                        error = %error,
                        "Stream realm watermark actor initialization failed"
                    );
                    (None, false)
                }
            };

        Self {
            family_id,
            realm,
            store,
            durable_metrics,
            realm_watermark,
            watermark_initialized,
            drop_cutoff,
            committed_ranges: BTreeMap::new(),
            notification: WatermarkNotification::new(),
            watermark_retry_timer: None,
        }
    }

    /// Handle `BatchCommitted` from `StreamActor`
    fn handle_batch_committed(
        &mut self,
        first_realm_offset: u64,
        last_realm_offset: u64,
        last_global_offset: u64,
        ctx: &mut Context<Self>,
    ) {
        self.record_batch_committed(first_realm_offset, last_realm_offset, last_global_offset);
        self.persist_checkpoint(ctx);
    }

    /// Remember a committed range without writing the checkpoint, so that the
    /// commits waiting together share one [`Self::persist_checkpoint`].
    pub(super) fn record_batch_committed(
        &mut self,
        first_realm_offset: u64,
        last_realm_offset: u64,
        last_global_offset: u64,
    ) {
        if last_global_offset < self.drop_cutoff.unwrap_or(0) {
            return;
        }
        self.committed_ranges
            .entry(first_realm_offset)
            .and_modify(|range| {
                if last_global_offset > range.last_global {
                    *range = CommittedRange {
                        last: last_realm_offset,
                        last_global: last_global_offset,
                    };
                }
            })
            .or_insert(CommittedRange {
                last: last_realm_offset,
                last_global: last_global_offset,
            });
    }

    /// Write the checkpoint over every recorded range, under the current DROP
    /// fence. A failed write keeps the ranges and arms the retry timer.
    pub(super) fn persist_checkpoint(&mut self, ctx: &mut Context<Self>) {
        if self.reconcile_drop(ctx) {
            self.flush_candidate_watermark(ctx);
        }
    }

    /// Compute the highest contiguous watermark candidate without mutating
    /// the currently visible watermark.
    fn candidate_watermark(&mut self) -> Result<Option<u64>, String> {
        super::watermark_notification::checkpoint_candidate(
            self.realm_watermark,
            &mut self.committed_ranges,
            || {
                self.store
                    .realm_visible_end(self.family_id.as_u64(), &self.realm)
            },
        )
    }

    fn flush_candidate_watermark(&mut self, ctx: &mut Context<Self>) {
        let Some(candidate_watermark) = self.prepare_checkpoint(ctx) else {
            return;
        };
        let result = self.store.set_realm_watermark_fenced(
            self.family_id.as_u64(),
            &self.realm,
            candidate_watermark,
            self.drop_cutoff.unwrap_or(0),
        );
        self.finish_checkpoint(candidate_watermark, result, ctx);
    }

    fn prepare_checkpoint(&mut self, ctx: &mut Context<Self>) -> Option<u64> {
        if !self.ensure_watermark_initialized(ctx) {
            return None;
        }

        let candidate_watermark = match self.candidate_watermark() {
            Ok(Some(candidate)) => candidate,
            Ok(None) => return None,
            Err(error) => {
                tracing::warn!(domain = "stream", %error, "Cannot recover watermark from committed records");
                self.schedule_watermark_retry(ctx);
                return None;
            }
        };

        Some(candidate_watermark)
    }

    pub(super) fn handle_timer(
        &mut self,
        timer: fitz_core::runtime::context::TimerId,
        ctx: &mut Context<Self>,
    ) -> Option<(u64, u64)> {
        if self.watermark_retry_timer != Some(timer) {
            self.on_timer(timer, ctx);
            return None;
        }
        self.watermark_retry_timer = None;
        if !self.reconcile_drop(ctx) {
            return None;
        }
        self.prepare_checkpoint(ctx)
            .map(|offset| (offset, self.drop_cutoff.unwrap_or(0)))
    }

    pub(super) fn finish_checkpoint(
        &mut self,
        candidate_watermark: u64,
        result: Result<(), String>,
        ctx: &mut Context<Self>,
    ) {
        match result {
            Ok(()) => self.apply_persisted_watermark(candidate_watermark, ctx),
            Err(error) => {
                tracing::warn!(
                    domain = "stream",
                    route_family = self.family_id.id(),
                    realm = self.realm.as_str(),
                    attempted_watermark = candidate_watermark,
                    error = %error,
                    "Stream realm watermark persistence failed"
                );
                self.schedule_watermark_retry(ctx);
            }
        }
    }

    fn ensure_watermark_initialized(&mut self, ctx: &mut Context<Self>) -> bool {
        if self.watermark_initialized {
            return true;
        }

        match self
            .store
            .get_persisted_realm_watermark(self.family_id.as_u64(), &self.realm)
        {
            Ok(watermark) => {
                self.realm_watermark = watermark;
                self.watermark_initialized = true;
                true
            }
            Err(error) => {
                tracing::warn!(
                    domain = "stream",
                    route_family = self.family_id.id(),
                    realm = self.realm.as_str(),
                    error = %error,
                    "Stream realm watermark actor initialization retry failed"
                );
                self.schedule_watermark_retry(ctx);
                false
            }
        }
    }

    fn reconcile_drop(&mut self, ctx: &mut Context<Self>) -> bool {
        let cutoff = match self
            .store
            .realm_drop_cutoff(self.family_id.as_u64(), &self.realm)
        {
            Ok(cutoff) => cutoff,
            Err(error) => {
                tracing::warn!(domain = "stream", error = %error, "Cannot read realm DROP fence");
                self.schedule_watermark_retry(ctx);
                return false;
            }
        };
        if self.drop_cutoff != Some(cutoff) {
            self.drop_cutoff = Some(cutoff);
            self.realm_watermark = None;
            self.watermark_initialized = false;
            self.committed_ranges
                .retain(|_, range| range.last_global >= cutoff);
            self.notification.clear(ctx);
            if let Some(timer) = self.watermark_retry_timer.take() {
                let _ = ctx.timer_manager().cancel(timer);
            }
        }
        true
    }

    /// The worker already persisted this step. A newly initialized actor
    /// reads the new value, so the transaction supplies its predecessor.
    pub(super) fn accept_checkpoint(
        &mut self,
        (previous, current): (u64, u64),
        ctx: &mut Context<Self>,
    ) {
        if self.realm_watermark.is_some_and(|value| value > current) {
            return;
        }
        self.watermark_initialized = true;
        self.realm_watermark = Some(previous);
        self.apply_persisted_watermark(current, ctx);
    }

    fn apply_persisted_watermark(&mut self, current_watermark: u64, ctx: &mut Context<Self>) {
        let previous_watermark = self.realm_watermark.unwrap_or(0);
        self.realm_watermark = Some(current_watermark);
        self.durable_metrics.set_realm_watermark(
            self.family_id.as_u64(),
            &self.realm,
            current_watermark,
        );
        self.committed_ranges
            .retain(|_, range| range.last > current_watermark);

        if let Some(timer_id) = self.watermark_retry_timer.take() {
            let _ = ctx.timer_manager().cancel(timer_id);
        }

        let route = Route::new(format!("stream://{}/*/*/watermark", self.realm));
        self.notification.queue(
            DomainPublishEvent::new(
                self.family_id,
                route,
                super::watermark_notification::watermark_payload(
                    previous_watermark,
                    current_watermark,
                ),
            ),
            ctx,
        );
    }

    fn schedule_watermark_retry(&mut self, ctx: &mut Context<Self>) {
        if self.watermark_retry_timer.is_some() {
            return;
        }

        let timer_id = ctx
            .timer_manager()
            .schedule_once(std::time::Duration::from_millis(WATERMARK_PERSIST_RETRY_MS));
        self.watermark_retry_timer = Some(timer_id);
    }

    fn publish_pending_notification(&mut self, ctx: &mut Context<Self>) {
        if let Err(error) = self.notification.publish(ctx) {
            tracing::warn!(
                domain = "stream",
                route_family = self.family_id.id(),
                realm = self.realm.as_str(),
                error = %error,
                "Stream realm watermark notification delivery failed"
            );
        }
    }

    /// Get current realm watermark (for testing)
    #[cfg(test)]
    pub fn watermark(&self) -> u64 {
        self.realm_watermark.unwrap_or(0)
    }

    /// True when every committed range has been folded into the persisted
    /// watermark and no notification or retry is outstanding. An idle
    /// coordinator holds no state that the store does not already have, so the
    /// family may drop it and rebuild it from storage on the next commit.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        self.committed_ranges.is_empty()
            && self.notification.is_idle()
            && self.watermark_retry_timer.is_none()
    }

    /// Get committed ranges (for testing)
    #[cfg(test)]
    pub fn committed_ranges(&self) -> Vec<std::ops::RangeInclusive<u64>> {
        self.committed_ranges
            .iter()
            .map(|(&first, range)| first..=range.last)
            .collect()
    }
}

impl Actor for RealmActor {
    type Message = StreamCoordinationMessage;

    fn receive(&mut self, msg: Self::Message, ctx: &mut Context<Self>) {
        match msg {
            StreamCoordinationMessage::BatchCommitted(commit) => {
                self.handle_batch_committed(
                    commit.first_realm_offset,
                    commit.last_realm_offset,
                    commit.last_global_offset,
                    ctx,
                );
            }
        }
    }

    fn on_timer(
        &mut self,
        timer_id: fitz_core::runtime::context::TimerId,
        ctx: &mut Context<Self>,
    ) {
        let retry = self.watermark_retry_timer == Some(timer_id);
        if retry {
            self.watermark_retry_timer = None;
        }
        let notification = self.notification.take_fired_timer(timer_id);
        if !retry && !notification {
            return;
        }
        if !self.reconcile_drop(ctx) {
            return;
        }
        if retry {
            self.flush_candidate_watermark(ctx);
        }

        if notification || self.notification.has_unarmed_pending() {
            self.publish_pending_notification(ctx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    mod drop_retry;
    use fitz_core::runtime::routing::{Route, RouteAddress};
    use fitz_core::runtime::Mailbox;

    fn make_test_actor_with_watermark(
        persisted_watermark: Option<u64>,
    ) -> (RealmActor, Context<RealmActor>) {
        let router = Arc::new(fitz_core::runtime::router::Router::new());
        let family = RouteFamily::new(0);
        let addr = RouteAddress::new(family, Route::new("stream://realm1/__realm__"));
        let db = Arc::new(
            cntryl_midge::Engine::open(
                cntryl_midge::OpenOptions::in_memory()
                    .build()
                    .expect("build in-memory test options"),
            )
            .expect("Failed to open store"),
        );
        let store = Arc::new(StreamStore::new(db));
        if let Some(watermark) = persisted_watermark {
            store
                .set_realm_watermark(family.as_u64(), "realm1", watermark)
                .expect("persist realm watermark");
        }
        let actor = RealmActor::new(
            family,
            "realm1".to_string(),
            store,
            Arc::new(crate::domain::metrics::StreamDurableMetrics::default()),
        );
        let ctx = Context::new(addr, router);
        (actor, ctx)
    }

    fn make_test_actor() -> (RealmActor, Context<RealmActor>) {
        make_test_actor_with_watermark(None)
    }

    fn make_test_actor_with_stream_mailbox() -> (RealmActor, Context<RealmActor>, Arc<Mailbox>) {
        let router = Arc::new(fitz_core::runtime::router::Router::new());
        let family = RouteFamily::new(0);
        let stream_mailbox = Arc::new(Mailbox::new(8));
        router.register_domain_pattern("stream", stream_mailbox.clone());
        let addr = RouteAddress::new(family, Route::new("stream://realm1/__realm__"));
        let db = Arc::new(
            cntryl_midge::Engine::open(
                cntryl_midge::OpenOptions::in_memory()
                    .build()
                    .expect("build in-memory test options"),
            )
            .expect("Failed to open store"),
        );
        let store = Arc::new(StreamStore::new(db));
        let actor = RealmActor::new(
            family,
            "realm1".to_string(),
            store,
            Arc::new(crate::domain::metrics::StreamDurableMetrics::default()),
        );
        let ctx = Context::new(addr, router);
        (actor, ctx, stream_mailbox)
    }

    #[test]
    fn should_advance_watermark_on_contiguous_commit() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act
        actor.handle_batch_committed(0, 3, 3, &mut ctx);

        // Assert
        assert_eq!(actor.watermark(), 3);
        assert_eq!(
            actor.durable_metrics.snapshot().realm_watermarks[0].watermark,
            3
        );
    }

    #[test]
    fn should_repair_a_lagging_realm_checkpoint_from_committed_records() {
        // Arrange
        let (fixture, mut ctx) = make_test_actor_with_watermark(Some(0));
        let store = fixture.store;
        let family = fixture.family_id;
        let event = crate::domain::store::EventPayload {
            body: bytes::Bytes::from_static(b"placed"),
            metadata: None,
            discriminator: None,
        };
        store
            .commit_records(crate::domain::store::CommitRecordsParams {
                family: family.as_u64(),
                realm: "realm1",
                area: "area1",
                resource: "one",
                expected_resource_next_offset: 0,
                events: &vec![event; 3],
                ingest_metadata: None,
                mode: crate::domain::protocol::StreamWriteMode::Sync,
            })
            .unwrap();
        let mut actor = RealmActor::new(
            family,
            "realm1".to_string(),
            store.clone(),
            fixture.durable_metrics,
        );

        // Act
        actor.handle_batch_committed(2, 2, 2, &mut ctx);

        // Assert
        assert_eq!(
            store
                .get_persisted_realm_watermark(family.as_u64(), "realm1")
                .unwrap(),
            Some(2)
        );
        assert!(actor.committed_ranges.is_empty());
        assert!(!actor.notification.is_idle());
    }

    #[test]
    fn should_advance_from_persisted_watermark_after_restart() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor_with_watermark(Some(5));

        // Act
        actor.handle_batch_committed(6, 6, 6, &mut ctx);

        // Assert
        assert_eq!(actor.realm_watermark, Some(6));
        assert_eq!(actor.committed_ranges(), Vec::new());
    }

    #[test]
    fn should_advance_watermark_given_first_committed_offset_zero() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act
        actor.handle_batch_committed(0, 0, 0, &mut ctx);

        // Assert
        assert_eq!(actor.realm_watermark, Some(0));
        assert_eq!(actor.watermark(), 0);
        assert_eq!(actor.committed_ranges(), Vec::new());
    }

    #[test]
    fn should_not_advance_watermark_with_gap() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act
        actor.handle_batch_committed(0, 3, 3, &mut ctx);
        actor.handle_batch_committed(6, 8, 8, &mut ctx); // Gap at 4-5 (e.g. a
                                                         // different area's
                                                         // commit still
                                                         // in-flight)

        // Assert
        assert_eq!(actor.watermark(), 3); // Stuck at 3 due to gap
    }

    #[test]
    fn should_advance_watermark_when_gap_filled() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act - Create gap then fill it
        actor.handle_batch_committed(0, 3, 3, &mut ctx);
        actor.handle_batch_committed(6, 8, 8, &mut ctx);
        actor.handle_batch_committed(4, 5, 5, &mut ctx); // Fill gap

        // Assert
        assert_eq!(actor.watermark(), 8); // Now advanced to 8
    }

    #[test]
    fn should_clean_up_consumed_ranges() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act - Commit contiguous ranges from two different areas sharing
        // this realm's offset space
        actor.handle_batch_committed(0, 3, 3, &mut ctx);
        actor.handle_batch_committed(4, 6, 6, &mut ctx);

        // Assert
        assert_eq!(actor.watermark(), 6);
        assert_eq!(actor.committed_ranges().len(), 0); // All consumed
    }

    #[test]
    fn should_buffer_out_of_order_ranges() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act - Commit in reverse order
        actor.handle_batch_committed(11, 13, 13, &mut ctx);
        actor.handle_batch_committed(6, 8, 8, &mut ctx);
        actor.handle_batch_committed(0, 3, 3, &mut ctx);

        // Assert
        assert_eq!(actor.watermark(), 3);
        assert_ne!(actor.committed_ranges(), Vec::new()); // Buffered future ranges
    }

    #[test]
    fn should_retry_failed_realm_watermark_persistence_before_publish() {
        // Arrange
        let (mut actor, mut ctx, stream_mailbox) = make_test_actor_with_stream_mailbox();
        StreamStore::fail_next_realm_watermark_persist_for_tests();

        // Act
        actor.handle_batch_committed(0, 3, 3, &mut ctx);

        // Assert
        assert_eq!(actor.realm_watermark, None);
        assert!(actor.notification.timer().is_none());
        assert!(!actor.notification.has_pending());
        assert!(actor.watermark_retry_timer.is_some());
        assert!(stream_mailbox.receiver().try_recv().is_err());

        // Continue
        assert_eq!(actor.candidate_watermark().unwrap(), Some(3));
        assert_eq!(
            actor
                .store
                .get_realm_watermark(actor.family_id.as_u64(), "realm1")
                .expect("read initial realm watermark"),
            0
        );
        actor.flush_candidate_watermark(&mut ctx);

        // Assert
        assert_eq!(
            actor
                .store
                .get_realm_watermark(actor.family_id.as_u64(), "realm1")
                .expect("read persisted realm watermark"),
            3
        );
        assert_eq!(actor.realm_watermark, Some(3));
        assert!(actor.watermark_retry_timer.is_none());

        // Continue
        let notification_timer = actor
            .notification
            .timer()
            .expect("notification timer should be scheduled");
        actor.on_timer(notification_timer, &mut ctx);

        // Assert
        let publish = stream_mailbox
            .receiver()
            .try_recv()
            .expect("expected published realm watermark event");
        let published_event = publish
            .payload::<fitz_core::runtime::domain_event::DomainPublishEvent>()
            .expect("expected publish event payload");
        assert_eq!(
            published_event.route.as_str(),
            "stream://realm1/*/*/watermark"
        );
        let payload = std::str::from_utf8(&published_event.payload).expect("utf8 payload");
        assert_eq!(
            fitz_core::testkit::golden::mask_json_number(payload, "ts"),
            r#"{"previous":0,"ts":<n>,"watermark":3}"#
        );
    }

    #[test]
    fn should_retain_realm_watermark_publish_when_router_is_backpressured() {
        // Arrange
        let (mut actor, mut ctx, stream_mailbox) = make_test_actor_with_stream_mailbox();
        for index in 0..stream_mailbox.capacity() {
            stream_mailbox
                .sender()
                .try_send(fitz_core::runtime::Envelope::new(
                    RouteAddress::new(RouteFamily::new(0), Route::new("stream://filled")),
                    index,
                ))
                .expect("fill Stream mailbox");
        }
        actor.handle_batch_committed(0, 3, 3, &mut ctx);
        let timer = actor
            .notification
            .timer()
            .expect("realm notification timer");

        // Act
        actor.on_timer(timer, &mut ctx);

        // Assert
        assert!(actor.notification.has_pending());
        assert!(actor.notification.timer().is_some());
    }

    #[test]
    fn should_keep_retrying_realm_watermark_publish_after_initial_retry_burst() {
        // Arrange
        let (mut actor, mut ctx, stream_mailbox) = make_test_actor_with_stream_mailbox();
        for index in 0..stream_mailbox.capacity() {
            stream_mailbox
                .sender()
                .try_send(fitz_core::runtime::Envelope::new(
                    RouteAddress::new(RouteFamily::new(0), Route::new("stream://filled")),
                    index,
                ))
                .expect("fill Stream mailbox");
        }
        actor.handle_batch_committed(0, 3, 3, &mut ctx);

        // Act
        for _ in 0..=8 {
            let timer = actor
                .notification
                .timer()
                .expect("realm notification retry timer");
            actor.on_timer(timer, &mut ctx);
        }

        // Assert
        assert!(actor.notification.has_pending());
        assert!(actor.notification.timer().is_some());
    }
}
