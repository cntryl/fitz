//! Shared retry state for area and realm watermark notifications.

use super::constants::{NOTICE_DEBOUNCE_MS, WATERMARK_NOTIFICATION_MAX_RETRY_SHIFT};
use fitz_core::runtime::actor::{Actor, Context, SendError};
use fitz_core::runtime::context::TimerId;
use fitz_core::runtime::DomainPublishEvent;
use std::time::Duration;

pub(super) struct CommittedRange {
    pub(super) last: u64,
    pub(super) last_global: u64,
}

/// Recover a missed coordinator notification from the dense counter committed with its records.
pub(super) fn checkpoint_candidate(
    current: Option<u64>,
    ranges: &mut std::collections::BTreeMap<u64, CommittedRange>,
    committed_end: impl FnOnce() -> Result<u64, String>,
) -> Result<Option<u64>, String> {
    while ranges
        .first_key_value()
        .is_some_and(|(_, range)| Some(range.last) <= current)
    {
        ranges.pop_first();
    }
    let mut candidate = current;
    let mut next = current.map_or(Some(0), |last| last.checked_add(1));
    while let Some(range) = next.and_then(|offset| ranges.get(&offset)) {
        candidate = Some(range.last);
        next = range.last.checked_add(1);
    }
    if let Some((_, suffix)) = ranges.last_key_value() {
        if Some(suffix.last) > candidate {
            // The advisory checkpoint may have been lost on restart. Only cover
            // outstanding notices whose records the store can already serve.
            let recovered = committed_end()?
                .checked_sub(1)
                .map(|last| last.min(suffix.last));
            candidate = candidate.max(recovered);
        }
    }
    Ok(candidate.filter(|last| Some(*last) > current))
}

/// Encode the watermark notification body published to
/// `stream://…/watermark` subscribers.
pub(super) fn watermark_payload(previous: u64, watermark: u64) -> bytes::Bytes {
    let payload_json = serde_json::json!({
        "previous": previous,
        "watermark": watermark,
        "ts": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    });
    bytes::Bytes::from(payload_json.to_string())
}

pub(super) struct WatermarkNotification {
    pending: Option<DomainPublishEvent>,
    timer: Option<TimerId>,
    retry_attempts: u8,
}

impl WatermarkNotification {
    pub(super) const fn new() -> Self {
        Self {
            pending: None,
            timer: None,
            retry_attempts: 0,
        }
    }

    /// True when nothing is queued and no debounce or retry timer is armed.
    pub(super) const fn is_idle(&self) -> bool {
        self.pending.is_none() && self.timer.is_none()
    }

    pub(super) const fn has_unarmed_pending(&self) -> bool {
        self.pending.is_some() && self.timer.is_none()
    }

    pub(super) fn clear<A: Actor>(&mut self, ctx: &mut Context<A>) {
        if let Some(timer) = self.timer.take() {
            let _ = ctx.timer_manager().cancel(timer);
        }
        self.pending = None;
        self.retry_attempts = 0;
    }

    pub(super) fn queue<A: Actor>(&mut self, event: DomainPublishEvent, ctx: &mut Context<A>) {
        self.pending = Some(event);
        self.retry_attempts = 0;
        if self.timer.is_none() {
            self.timer = Some(
                ctx.timer_manager()
                    .schedule_once(Duration::from_millis(NOTICE_DEBOUNCE_MS)),
            );
        }
    }

    pub(super) fn publish<A: Actor>(&mut self, ctx: &mut Context<A>) -> Result<(), SendError> {
        let Some(event) = self.pending.take() else {
            return Ok(());
        };

        if let Err(error) = ctx.publish_event(event.clone()) {
            self.pending = Some(event);
            self.retry_attempts = self.retry_attempts.saturating_add(1);
            let retry_shift = u32::from(self.retry_attempts.saturating_sub(1))
                .min(WATERMARK_NOTIFICATION_MAX_RETRY_SHIFT);
            self.timer = Some(
                ctx.timer_manager()
                    .schedule_once(Duration::from_millis(NOTICE_DEBOUNCE_MS << retry_shift)),
            );
            return Err(error);
        }

        self.retry_attempts = 0;
        Ok(())
    }

    pub(super) fn take_fired_timer(&mut self, timer_id: TimerId) -> bool {
        if self.timer != Some(timer_id) {
            return false;
        }
        self.timer = None;
        true
    }

    #[cfg(test)]
    pub(super) const fn timer(&self) -> Option<TimerId> {
        self.timer
    }

    #[cfg(test)]
    pub(super) const fn has_pending(&self) -> bool {
        self.pending.is_some()
    }
}

#[cfg(test)]
mod payload_tests {
    use super::watermark_payload;

    #[test]
    fn should_encode_watermark_payload_with_stable_field_layout() {
        // Arrange
        let (previous, watermark) = (4, 9);

        // Act
        let payload = watermark_payload(previous, watermark);

        // Assert
        let text = std::str::from_utf8(&payload).expect("utf8 payload");
        assert_eq!(
            fitz_core::testkit::golden::mask_json_number(text, "ts"),
            r#"{"previous":4,"ts":<n>,"watermark":9}"#
        );
    }
}
