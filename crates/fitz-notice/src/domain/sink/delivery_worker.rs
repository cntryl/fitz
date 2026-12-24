//! The family's delivery thread, and the bounded backlog in front of it.
//!
//! The family thread hands over one job for each publish and never waits. The
//! delivery thread takes the jobs in order and finishes one before it starts the
//! next, so every subscriber gets notifications in publish order.

use super::model::{usize_to_u64, NoticeDeliveryTarget};
use super::NoticeMetrics;
use bytes::Bytes;
use fitz_core::runtime::routing::{Route, RouteFamily};
use fitz_core::runtime::{DeliveryError, Envelope, RouteError, Router};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Longest wait, for one publish, for subscribers whose mailbox is full.
const NOTICE_MAILBOX_RETRY_TIMEOUT: Duration = Duration::from_millis(5);
/// Publishes that may queue up behind such a wait before it ends early.
const NOTICE_PATIENT_PUBLISHES: usize = 64;
/// Memory that the waiting publishes of all families together may hold before
/// another one is refused. The family threads are much faster than delivery, so
/// a low bound would lose bursts to healthy subscribers.
const NOTICE_BACKLOG_BYTES: usize = 64 * 1024 * 1024;

/// The room of each family when a broker has this many. The shares are fixed, so
/// a busy family cannot take the room of another one.
pub(super) fn family_backlog_bytes(families: usize) -> usize {
    NOTICE_BACKLOG_BYTES / families.max(1)
}

/// One publish and everybody who should get it.
pub(super) struct NoticeDeliveryJob {
    targets: Vec<Arc<NoticeDeliveryTarget>>,
    route: Route,
    payload: Bytes,
    trace_context: Option<Bytes>,
}

impl NoticeDeliveryJob {
    pub(super) fn new(
        targets: Vec<Arc<NoticeDeliveryTarget>>,
        route: Route,
        payload: Bytes,
    ) -> Self {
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

    /// Copies the parts that still point into the publisher's incoming frame. All
    /// of a frame counts against the transport budget until nothing points into
    /// it, so waiting publishes would otherwise use up the budget that the
    /// publisher, and everybody else, needs for the next request.
    fn release_frame(&mut self) {
        self.payload = Bytes::copy_from_slice(&self.payload);
        let trace_context = self.trace_context.as_deref();
        self.trace_context = trace_context.map(Bytes::copy_from_slice);
    }

    /// The memory it holds while it waits.
    fn bytes(&self) -> usize {
        let trace_context = self.trace_context.as_ref().map_or(0, Bytes::len);
        size_of::<Self>()
            + self.targets.capacity() * size_of::<Arc<NoticeDeliveryTarget>>()
            + self.route.as_str().len()
            + self.payload.len()
            + trace_context
    }
}

/// The family thread's side of its delivery thread, which ends after the
/// backlog when this is dropped.
pub(super) struct NoticeDeliveryWorker {
    jobs: crossbeam_channel::Sender<NoticeDeliveryJob>,
    /// How much memory the publishes that wait may hold.
    backlog_bytes: usize,
    /// The memory of all publishes that wait. Only the family thread adds to it,
    /// so nothing else can fill the room that it just saw.
    waiting_bytes: Arc<AtomicUsize>,
}

impl NoticeDeliveryWorker {
    pub(super) fn spawn(
        router: Arc<Router>,
        family: RouteFamily,
        backlog_bytes: usize,
        metrics: Option<NoticeMetrics>,
    ) -> std::io::Result<Self> {
        // The backlog bounds this channel, because every job holds some memory.
        let (jobs, receiver) = crossbeam_channel::unbounded::<NoticeDeliveryJob>();
        let waiting_bytes = Arc::new(AtomicUsize::new(0));
        let waiting = waiting_bytes.clone();
        std::thread::Builder::new()
            .name(format!("fitz-notice-delivery-{}", family.as_u64()))
            .spawn(move || {
                while let Ok(job) = receiver.recv() {
                    waiting.fetch_sub(job.bytes(), Ordering::Relaxed);
                    let can_wait = || receiver.len() < NOTICE_PATIENT_PUBLISHES;
                    let timeout = NOTICE_MAILBOX_RETRY_TIMEOUT;
                    deliver_job(&router, &job, timeout, can_wait, metrics.as_ref());
                }
            })?;
        Ok(Self {
            jobs,
            backlog_bytes,
            waiting_bytes,
        })
    }

    /// Hands over a publish for all its subscribers, or refuses it for all of
    /// them. Returns whether it was accepted.
    ///
    /// Its own size does not matter, so an audience larger than the whole backlog
    /// is still served. The backlog exceeds its bound by one publish at most.
    pub(super) fn accept(&self, mut job: NoticeDeliveryJob) -> bool {
        if self.waiting_bytes.load(Ordering::Relaxed) >= self.backlog_bytes {
            return false;
        }
        job.release_frame();
        self.waiting_bytes.fetch_add(job.bytes(), Ordering::Relaxed);
        self.jobs.send(job).is_ok()
    }
}

/// Record dropped deliveries on the sink's own collector when one was injected,
/// and on the process-global collector otherwise.
///
/// A sink given its own collector must see every one of its drops there. Writing
/// only to the global collector made an injected collector silently incomplete,
/// and made any assertion on the global count depend on what every other live
/// Notice sink in the process happened to be doing.
pub(super) fn record_delivery_drops(metrics: Option<&NoticeMetrics>, count: usize) {
    let count = usize_to_u64(count);
    match metrics {
        Some(metrics) => metrics.record_delivery_drops(count),
        None => fitz_core::observability::counter_add(
            crate::domain::metrics::METRIC_DELIVERY_DROPS_TOTAL,
            count,
        ),
    }
}

enum Attempt {
    /// The session accepted it, or no longer wants it.
    Done,
    Full,
    Failed,
}

/// Offers one publish to every subscriber, then waits for the full ones.
///
/// All of them share one wait of up to `timeout`. A subscriber that stays full is
/// not waited for again until it accepts something, so a session that stopped
/// reading costs the others one wait, not one for each message. Sessions that
/// read slowly can cause many waits, so a wait also ends when `can_wait` says
/// that too much is queued behind it. Each full subscriber that is not known to
/// be stalled still gets a second attempt.
///
/// A subscription that has ended by now gets nothing, which is not a drop. Only
/// what its session already accepted can still reach the client.
pub(super) fn deliver_job(
    router: &Router,
    job: &NoticeDeliveryJob,
    timeout: Duration,
    can_wait: impl Fn() -> bool,
    metrics: Option<&NoticeMetrics>,
) {
    let mut dropped = 0;
    let mut full = Vec::new();
    for target in &job.targets {
        match attempt(router, job, target) {
            Attempt::Done => {}
            Attempt::Full if !target.subscriber.is_stalled() => full.push(target),
            Attempt::Full | Attempt::Failed => dropped += 1,
        }
    }

    let deadline = Instant::now() + timeout;
    let mut is_second_attempt = true;
    while !full.is_empty() && (is_second_attempt || (can_wait() && Instant::now() < deadline)) {
        is_second_attempt = false;
        std::thread::yield_now();
        full.retain(|target| match attempt(router, job, target) {
            Attempt::Done => false,
            Attempt::Full => true,
            Attempt::Failed => {
                dropped += 1;
                false
            }
        });
    }
    for target in &full {
        target.subscriber.set_stalled(true);
    }

    dropped += full.len();
    if dropped > 0 {
        record_delivery_drops(metrics, dropped);
    }
}

fn attempt(router: &Router, job: &NoticeDeliveryJob, target: &NoticeDeliveryTarget) -> Attempt {
    if target.has_ended() {
        return Attempt::Done;
    }
    let envelope = build_notify_envelope(target, job);
    // Resolved every time, because the session's route can change between attempts.
    let result = match router.resolve_sink(&target.subscriber.address) {
        Some(sink) => router.route_to_resolved_sink(envelope, &sink),
        None => router.route(envelope),
    };
    match result {
        Ok(()) => {
            target.subscriber.set_stalled(false);
            target.record.count_received();
            Attempt::Done
        }
        Err(RouteError::DeliveryFailed(_, DeliveryError::MailboxFull { .. })) => Attempt::Full,
        Err(_) => Attempt::Failed,
    }
}

fn build_notify_envelope(target: &NoticeDeliveryTarget, job: &NoticeDeliveryJob) -> Envelope {
    let subscriber = &target.subscriber;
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
            subscriber.session_id,
            ChannelId::Sub,
            MessageType::new(504),
            payload.into(),
            *subscriber.address.family(),
        )
    };

    #[cfg(not(test))]
    let notification = crate::domain::NoticeClientNotification::new(
        subscriber.session_id,
        *subscriber.address.family(),
        target.subscription_id,
        route.clone(),
        payload.clone(),
    )
    .with_trace_context(job.trace_context.clone());

    Envelope::new(subscriber.address.clone(), notification)
}
