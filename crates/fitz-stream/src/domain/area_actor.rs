//! Area actor: mints area-level offsets and tracks watermarks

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

/// `AreaActor` tracks the area-level watermark
///
/// Responsibilities:
/// - Track committed ranges from `BatchCommitted` notifications
/// - Calculate and advance area watermark (highest contiguous offset)
///
/// Area offsets themselves are minted by `StreamStore`, not here.
pub struct AreaActor {
    family_id: RouteFamily,

    /// Realm and area identity
    realm: String,
    area: String,

    /// Storage layer for watermark persistence
    store: Arc<StreamStore>,

    durable_metrics: Arc<super::metrics::StreamDurableMetrics>,

    /// Area watermark (highest contiguous committed offset).
    ///
    /// `None` means no offset has committed yet. Offset 0 is a valid committed
    /// watermark because area offsets are minted from zero.
    area_watermark: Option<u64>,

    /// Whether the durable area watermark was loaded successfully.
    watermark_initialized: bool,

    /// Broker-side reset fence; never exposed as a client generation token.
    drop_cutoff: Option<u64>,

    /// Committed ranges from resources (for watermark calculation)
    /// Key: `first_offset`, Value: `last_offset`
    committed_ranges: BTreeMap<u64, CommittedRange>,

    /// Debounced, retryable area watermark notification state.
    notification: WatermarkNotification,

    /// Retry timer for failed watermark persistence attempts
    watermark_retry_timer: Option<fitz_core::runtime::context::TimerId>,
}

impl AreaActor {
    pub fn new(
        family_id: RouteFamily,
        realm: String,
        area: String,
        store: Arc<StreamStore>,
        durable_metrics: Arc<super::metrics::StreamDurableMetrics>,
    ) -> Self {
        let drop_cutoff = store
            .area_drop_cutoff(family_id.as_u64(), &realm, &area)
            .ok();
        let (area_watermark, watermark_initialized) = store
            .get_persisted_area_watermark(family_id.as_u64(), &realm, &area)
            .map_or_else(
                |error| {
                    tracing::warn!(
                        domain = "stream",
                        route_family = family_id.id(),
                        realm = realm.as_str(),
                        area = area.as_str(),
                        error = %error,
                        "Stream area watermark actor initialization failed"
                    );
                    (None, false)
                },
                |watermark| (watermark, true),
            );

        Self {
            family_id,
            realm,
            area,
            store,
            durable_metrics,
            area_watermark,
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
        first_area_offset: u64,
        last_area_offset: u64,
        last_global_offset: u64,
        ctx: &mut Context<Self>,
    ) {
        self.record_batch_committed(first_area_offset, last_area_offset, last_global_offset);
        self.persist_checkpoint(ctx);
    }

    /// Remember a committed range without writing the checkpoint, so that the
    /// commits waiting together share one [`Self::persist_checkpoint`].
    pub(super) fn record_batch_committed(
        &mut self,
        first_area_offset: u64,
        last_area_offset: u64,
        last_global_offset: u64,
    ) {
        if last_global_offset < self.drop_cutoff.unwrap_or(0) {
            return;
        }
        self.committed_ranges
            .entry(first_area_offset)
            .and_modify(|range| {
                if last_global_offset > range.last_global {
                    *range = CommittedRange {
                        last: last_area_offset,
                        last_global: last_global_offset,
                    };
                }
            })
            .or_insert(CommittedRange {
                last: last_area_offset,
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

    /// Compute the highest contiguous watermark candidate without mutating the
    /// currently visible watermark.
    fn candidate_watermark(&mut self) -> Result<Option<u64>, String> {
        super::watermark_notification::checkpoint_candidate(
            self.area_watermark,
            &mut self.committed_ranges,
            || {
                self.store
                    .area_visible_end(self.family_id.as_u64(), &self.realm, &self.area)
            },
        )
    }

    fn flush_candidate_watermark(&mut self, ctx: &mut Context<Self>) {
        let Some(candidate_watermark) = self.prepare_checkpoint(ctx) else {
            return;
        };
        let result = self.store.set_watermark_fenced(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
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
                    area = self.area.as_str(),
                    attempted_watermark = candidate_watermark,
                    error = %error,
                    "Stream area watermark persistence failed"
                );
                self.schedule_watermark_retry(ctx);
            }
        }
    }

    fn ensure_watermark_initialized(&mut self, ctx: &mut Context<Self>) -> bool {
        if self.watermark_initialized {
            return true;
        }

        match self.store.get_persisted_area_watermark(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
        ) {
            Ok(watermark) => {
                self.area_watermark = watermark;
                self.watermark_initialized = true;
                true
            }
            Err(error) => {
                tracing::warn!(
                    domain = "stream",
                    route_family = self.family_id.id(),
                    realm = self.realm.as_str(),
                    area = self.area.as_str(),
                    error = %error,
                    "Stream area watermark actor initialization retry failed"
                );
                self.schedule_watermark_retry(ctx);
                false
            }
        }
    }

    fn reconcile_drop(&mut self, ctx: &mut Context<Self>) -> bool {
        let cutoff = match self.store.area_drop_cutoff(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
        ) {
            Ok(cutoff) => cutoff,
            Err(error) => {
                tracing::warn!(domain = "stream", error = %error, "Cannot read area DROP fence");
                self.schedule_watermark_retry(ctx);
                return false;
            }
        };
        if self.drop_cutoff != Some(cutoff) {
            self.drop_cutoff = Some(cutoff);
            self.area_watermark = None;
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
        if self.area_watermark.is_some_and(|value| value > current) {
            return;
        }
        self.watermark_initialized = true;
        self.area_watermark = Some(previous);
        self.apply_persisted_watermark(current, ctx);
    }

    fn apply_persisted_watermark(&mut self, current_watermark: u64, ctx: &mut Context<Self>) {
        let previous_watermark = self.area_watermark.unwrap_or(0);
        self.area_watermark = Some(current_watermark);
        self.durable_metrics.set_area_watermark(
            self.family_id.as_u64(),
            &self.realm,
            &self.area,
            current_watermark,
        );
        self.committed_ranges
            .retain(|_, range| range.last > current_watermark);

        if let Some(timer_id) = self.watermark_retry_timer.take() {
            let _ = ctx.timer_manager().cancel(timer_id);
        }

        let route = Route::new(format!("stream://{}/{}/*/watermark", self.realm, self.area));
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
                area = self.area.as_str(),
                error = %error,
                "Stream area watermark notification delivery failed"
            );
        }
    }

    /// Get current watermark (for testing)
    #[cfg(test)]
    pub fn watermark(&self) -> u64 {
        self.area_watermark.unwrap_or(0)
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

impl Actor for AreaActor {
    type Message = StreamCoordinationMessage;

    fn receive(&mut self, msg: Self::Message, ctx: &mut Context<Self>) {
        match msg {
            StreamCoordinationMessage::BatchCommitted(commit) => {
                self.handle_batch_committed(
                    commit.first_area_offset,
                    commit.last_area_offset,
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
    ) -> (AreaActor, Context<AreaActor>) {
        let router = Arc::new(fitz_core::runtime::router::Router::new());
        let family = RouteFamily::new(0);
        let addr = RouteAddress::new(family, Route::new("stream://realm1/area1/__area__"));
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
                .set_watermark(family.as_u64(), "realm1", "area1", watermark)
                .expect("persist area watermark");
        }
        let actor = AreaActor::new(
            family,
            "realm1".to_string(),
            "area1".to_string(),
            store,
            Arc::new(crate::domain::metrics::StreamDurableMetrics::default()),
        );
        let ctx = Context::new(addr, router);
        (actor, ctx)
    }

    fn make_test_actor() -> (AreaActor, Context<AreaActor>) {
        make_test_actor_with_watermark(None)
    }

    fn make_test_actor_with_stream_mailbox() -> (AreaActor, Context<AreaActor>, Arc<Mailbox>) {
        let router = Arc::new(fitz_core::runtime::router::Router::new());
        let family = RouteFamily::new(0);
        let stream_mailbox = Arc::new(Mailbox::new(8));
        router.register_domain_pattern("stream", stream_mailbox.clone());
        let addr = RouteAddress::new(family, Route::new("stream://realm1/area1/__area__"));
        let db = Arc::new(
            cntryl_midge::Engine::open(
                cntryl_midge::OpenOptions::in_memory()
                    .build()
                    .expect("build in-memory test options"),
            )
            .expect("Failed to open store"),
        );
        let store = Arc::new(StreamStore::new(db));
        let actor = AreaActor::new(
            family,
            "realm1".to_string(),
            "area1".to_string(),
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
            actor.durable_metrics.snapshot().area_watermarks[0].watermark,
            3
        );
    }

    #[test]
    fn should_repair_a_lagging_area_checkpoint_from_committed_records() {
        // Arrange
        let (fixture, mut ctx) = make_test_actor_with_watermark(None);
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
        let mut actor = AreaActor::new(
            family,
            "realm1".to_string(),
            "area1".to_string(),
            store.clone(),
            fixture.durable_metrics,
        );

        // Act
        actor.handle_batch_committed(2, 2, 2, &mut ctx);

        // Assert
        assert_eq!(
            store
                .get_persisted_area_watermark(family.as_u64(), "realm1", "area1")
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
        assert_eq!(actor.area_watermark, Some(6));
        assert_eq!(actor.committed_ranges(), Vec::new());
    }

    #[test]
    fn should_advance_watermark_given_first_committed_offset_zero() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act
        actor.handle_batch_committed(0, 0, 0, &mut ctx);

        // Assert
        assert_eq!(actor.area_watermark, Some(0));
        assert_eq!(actor.watermark(), 0);
        assert_eq!(actor.committed_ranges(), Vec::new());
    }

    #[test]
    fn should_not_advance_watermark_with_gap() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();

        // Act
        actor.handle_batch_committed(0, 3, 3, &mut ctx);
        actor.handle_batch_committed(6, 8, 8, &mut ctx); // Gap at 4-5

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

        // Act - Commit contiguous ranges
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
    fn should_retry_failed_area_watermark_persistence_before_publish() {
        // Arrange
        let (mut actor, mut ctx, stream_mailbox) = make_test_actor_with_stream_mailbox();
        StreamStore::fail_next_area_watermark_persist_for_tests();

        // Act
        actor.handle_batch_committed(0, 3, 3, &mut ctx);

        // Assert
        assert_eq!(actor.area_watermark, None);
        assert!(actor.notification.timer().is_none());
        assert!(!actor.notification.has_pending());
        assert!(actor.watermark_retry_timer.is_some());
        assert!(stream_mailbox.receiver().try_recv().is_err());

        // Continue
        assert_eq!(actor.candidate_watermark().unwrap(), Some(3));
        assert_eq!(
            actor
                .store
                .get_watermark(actor.family_id.as_u64(), "realm1", "area1")
                .expect("read initial area watermark"),
            0
        );
        actor.flush_candidate_watermark(&mut ctx);

        // Assert
        assert_eq!(
            actor
                .store
                .get_watermark(actor.family_id.as_u64(), "realm1", "area1")
                .expect("read persisted area watermark"),
            3
        );
        assert_eq!(actor.area_watermark, Some(3));
        assert!(actor.watermark_retry_timer.is_none());
        assert!(stream_mailbox.receiver().try_recv().is_err());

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
            .expect("expected published watermark event");
        let published_event = publish
            .payload::<fitz_core::runtime::domain_event::DomainPublishEvent>()
            .expect("expected publish event payload");
        assert_eq!(
            published_event.route.as_str(),
            "stream://realm1/area1/*/watermark"
        );
        let payload = std::str::from_utf8(&published_event.payload).expect("utf8 payload");
        assert_eq!(
            fitz_core::testkit::golden::mask_json_number(payload, "ts"),
            r#"{"previous":0,"ts":<n>,"watermark":3}"#
        );
    }

    #[test]
    fn should_retain_area_watermark_publish_when_router_is_backpressured() {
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
        let timer = actor.notification.timer().expect("area notification timer");

        // Act
        actor.on_timer(timer, &mut ctx);

        // Assert
        assert!(actor.notification.has_pending());
        assert!(actor.notification.timer().is_some());
    }

    #[test]
    fn should_retry_area_watermark_publish_when_stream_route_is_temporarily_absent() {
        // Arrange
        let (mut actor, mut ctx) = make_test_actor();
        actor.handle_batch_committed(0, 3, 3, &mut ctx);
        let timer = actor.notification.timer().expect("area notification timer");

        // Act
        actor.on_timer(timer, &mut ctx);

        // Assert
        assert!(actor.notification.has_pending());
        assert!(actor.notification.timer().is_some());
    }
}
