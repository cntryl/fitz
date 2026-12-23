use super::model::{NoticeDeliveryTarget, NoticeDeliveryTargets};
use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteFamily};
use fitz_core::runtime::{DeliveryError, Envelope, RouteError, Router};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Maximum retry window after a subscriber reports mailbox backpressure.
const NOTICE_MAILBOX_RETRY_TIMEOUT: Duration = Duration::from_millis(5);
const NOTICE_DELIVERY_WORKER_CAPACITY: usize = 64;
const NOTICE_DELIVERY_TARGETS_PER_JOB: usize = 64;

pub(super) fn push_notice_delivery_target(
    targets: &mut NoticeDeliveryTargets,
    target: NoticeDeliveryTarget,
) -> Option<NoticeDeliveryTargets> {
    targets.push(target);
    (targets.len() == NOTICE_DELIVERY_TARGETS_PER_JOB).then(|| std::mem::take(targets))
}

pub(super) fn flush_notice_delivery_targets(
    targets: &mut NoticeDeliveryTargets,
) -> Option<NoticeDeliveryTargets> {
    (!targets.is_empty()).then(|| std::mem::take(targets))
}

pub(super) struct NoticeDeliveryJob {
    targets: NoticeDeliveryTargets,
    route: Route,
    payload: Bytes,
    trace_context: Option<Bytes>,
}

impl NoticeDeliveryJob {
    pub(super) fn new(targets: NoticeDeliveryTargets, route: Route, payload: Bytes) -> Self {
        Self {
            targets,
            route,
            payload,
            trace_context: None,
        }
    }

    /// Pass the publisher's `trace_context` through to every subscriber.
    pub(super) fn with_trace_context(mut self, trace_context: Option<&Bytes>) -> Self {
        self.trace_context = trace_context.cloned();
        self
    }

    pub(super) fn target_count(&self) -> usize {
        self.targets.len()
    }
}

pub(super) fn spawn_notice_delivery_worker(
    router: Arc<Router>,
    family: RouteFamily,
    metrics: Option<crate::domain::metrics::NoticeMetrics>,
) -> std::io::Result<crossbeam_channel::Sender<NoticeDeliveryJob>> {
    let (sender, receiver) =
        crossbeam_channel::bounded::<NoticeDeliveryJob>(NOTICE_DELIVERY_WORKER_CAPACITY);
    std::thread::Builder::new()
        .name(format!("fitz-notice-delivery-{}", family.as_u64()))
        .spawn(move || {
            while let Ok(job) = receiver.recv() {
                for target in &job.targets {
                    deliver_notice(&router, target, &job, metrics.as_ref());
                }
            }
        })?;
    Ok(sender)
}

pub(super) fn notice_delivery_worker(
    workers: &mut HashMap<RouteFamily, crossbeam_channel::Sender<NoticeDeliveryJob>>,
    router: &Arc<Router>,
    family: RouteFamily,
    metrics: Option<&crate::domain::metrics::NoticeMetrics>,
) -> Option<crossbeam_channel::Sender<NoticeDeliveryJob>> {
    if let Some(worker) = workers.get(&family) {
        return Some(worker.clone());
    }

    match spawn_notice_delivery_worker(router.clone(), family, metrics.cloned()) {
        Ok(worker) => {
            workers.insert(family, worker.clone());
            Some(worker)
        }
        Err(error) => {
            tracing::error!(
                domain = "notice",
                route_family = family.as_u64(),
                error = %error,
                "Notice delivery worker spawn failed"
            );
            None
        }
    }
}

/// Record a dropped delivery on the sink's own collector when one was injected,
/// and on the process-global collector otherwise.
///
/// A sink given its own collector must see every one of its drops there. Writing
/// only to the global collector made an injected collector silently incomplete,
/// and made any assertion on the global count depend on what every other live
/// Notice sink in the process happened to be doing.
pub(super) fn record_delivery_drops(
    metrics: Option<&crate::domain::metrics::NoticeMetrics>,
    count: usize,
) {
    let count = u64::try_from(count).unwrap_or(u64::MAX);
    match metrics {
        Some(metrics) => metrics.record_delivery_drops(count),
        None => fitz_core::observability::counter_add(
            crate::domain::metrics::METRIC_DELIVERY_DROPS_TOTAL,
            count,
        ),
    }
}

fn deliver_notice(
    router: &Router,
    target: &NoticeDeliveryTarget,
    job: &NoticeDeliveryJob,
    metrics: Option<&crate::domain::metrics::NoticeMetrics>,
) {
    deliver_with_retry(router, &target.subscriber, metrics, || {
        build_notify_envelope(target, job)
    });
}

pub(super) fn deliver_with_retry(
    router: &Router,
    subscriber: &fitz_core::runtime::routing::RouteAddress,
    metrics: Option<&crate::domain::metrics::NoticeMetrics>,
    build_envelope: impl Fn() -> Envelope,
) {
    deliver_with_retry_for(
        router,
        subscriber,
        NOTICE_MAILBOX_RETRY_TIMEOUT,
        metrics,
        build_envelope,
    );
}

#[cfg(test)]
pub(super) fn deliver_with_retry_for_test(
    router: &Router,
    subscriber: &fitz_core::runtime::routing::RouteAddress,
    timeout: Duration,
    build_envelope: impl Fn() -> Envelope,
) {
    deliver_with_retry_for(router, subscriber, timeout, None, build_envelope);
}

fn deliver_with_retry_for(
    router: &Router,
    subscriber: &fitz_core::runtime::routing::RouteAddress,
    timeout: Duration,
    metrics: Option<&crate::domain::metrics::NoticeMetrics>,
    build_envelope: impl Fn() -> Envelope,
) {
    let deadline = Instant::now() + timeout;
    let mut attempts = 0_u32;

    loop {
        attempts += 1;
        let envelope = build_envelope();
        let subscriber_sink = router.resolve_sink(subscriber);
        let result = if let Some(sink) = subscriber_sink.as_ref() {
            router.route_to_resolved_sink(envelope, sink)
        } else {
            router.route(envelope)
        };

        match result {
            Ok(()) => return,
            // Always give a transient full mailbox one more attempt. The
            // deadline bounds how long we keep trying, but a subscriber that
            // was full for a microsecond should not lose its delivery just
            // because this thread happened to be descheduled past the deadline
            // between the two attempts.
            Err(RouteError::DeliveryFailed(_, DeliveryError::MailboxFull { .. }))
                if attempts == 1 || Instant::now() < deadline =>
            {
                std::thread::yield_now();
            }
            Err(_) => {
                record_delivery_drops(metrics, 1);
                return;
            }
        }
    }
}

fn build_notify_envelope(target: &NoticeDeliveryTarget, job: &NoticeDeliveryJob) -> Envelope {
    let (route, payload) = (&job.route, &job.payload);
    #[cfg(test)]
    let notification = {
        use crate::wire::frame::ChannelId;
        use crate::wire::frame_context::FrameContext;
        use crate::wire::message::MessageType;

        let payload = crate::wire::notice_codec::encode_notify(
            target.subscription_id,
            route,
            payload.as_ref(),
        );
        FrameContext::new(
            target.session_id,
            ChannelId::Sub,
            MessageType::new(504),
            payload.into(),
            *target.subscriber.family(),
        )
    };

    #[cfg(not(test))]
    let notification = crate::domain::NoticeClientNotification::new(
        target.session_id,
        *target.subscriber.family(),
        target.subscription_id,
        route.clone(),
        payload.clone(),
    )
    .with_trace_context(job.trace_context.clone());

    Envelope::new(target.subscriber.clone(), notification)
}

#[cfg(test)]
mod tests {
    use super::{flush_notice_delivery_targets, push_notice_delivery_target};
    use crate::domain::sink::model::{NoticeDeliveryTarget, NoticeDeliveryTargets};
    use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};

    #[test]
    fn should_keep_notice_delivery_batches_within_job_target_limit() {
        // Arrange
        let family = RouteFamily::new(1);
        let mut targets = NoticeDeliveryTargets::new();
        let mut batch_sizes = Vec::new();

        // Act
        for session_id in 1..=130 {
            if let Some(batch) = push_notice_delivery_target(
                &mut targets,
                NoticeDeliveryTarget {
                    session_id,
                    subscription_id: session_id,
                    subscriber: RouteAddress::new(
                        family,
                        Route::new(format!("inbox://session/{session_id}")),
                    ),
                },
            ) {
                batch_sizes.push(batch.len());
            }
        }
        if let Some(batch) = flush_notice_delivery_targets(&mut targets) {
            batch_sizes.push(batch.len());
        }

        // Assert
        assert_eq!(batch_sizes, [64, 64, 2]);
    }
}
