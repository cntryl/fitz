use super::*;
use crate::runtime::routing::{Route, RouteAddress};
use crate::runtime::{Envelope, MailboxSink, Router};
use std::time::Instant;

struct ClosedWorkSink(crossbeam_channel::Sender<bool>);

impl MailboxSink for ClosedWorkSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.0.send(envelope.is_closed_session_work(42)).unwrap();
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

#[tokio::test]
async fn should_invalidate_queued_handoff_before_cleanup_can_run() {
    // Arrange
    let router = Arc::new(Router::new());
    let (seen_tx, seen_rx) = crossbeam_channel::bounded(1);
    router.register_domain_pattern("queue", Arc::new(ClosedWorkSink(seen_tx)));
    let ingress = Arc::new(super::super::RuntimeIngress::new(false).with_router(router.clone()));
    let family = ingress
        .dispatcher
        .admissions
        .queue
        .family(RouteFamily::new(1));
    let held = family.running.clone().acquire_many_owned(64).await.unwrap();
    let source = crate::runtime::routing::session_inbox_address(RouteFamily::new(1), 42);
    let destination = RouteAddress::new(RouteFamily::new(1), Route::new("queue://in"));
    let envelope = Envelope::from_route(source, destination, ());
    let waiting_ingress = ingress.clone();
    let waiting_router = router.clone();
    let handoff = tokio::spawn(async move {
        waiting_ingress
            .dispatcher
            .route_client_domain(
                &waiting_router,
                DispatchDomain::Queue,
                FrameRole::Request,
                envelope,
                Instant::now().into(),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while family.waiting.available_permits() == WAITING_REQUESTS_PER_FAMILY {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Act
    router.invalidate_session_work(RouteFamily::new(1), 42);
    drop(held);
    handoff.await.unwrap().unwrap();

    // Assert
    assert!(seen_rx.try_recv().unwrap());
}

struct BlockingSink {
    entered: crossbeam_channel::Sender<RouteFamily>,
    release: crossbeam_channel::Receiver<()>,
}

impl MailboxSink for BlockingSink {
    fn admit(
        &self,
        envelope: Envelope,
        reply: fitz_core::runtime::reply_wait::DeliveryReply,
    ) -> Result<fitz_core::runtime::reply_wait::DeliveryReceipt, DeliveryError> {
        self.entered.send(*envelope.destination().family()).unwrap();
        let release = self.release.clone();
        std::thread::spawn(move || {
            let _ = release.recv();
            reply.send(Ok(()));
        });
        Ok(fitz_core::runtime::reply_wait::DeliveryReceipt::Pending(
            Duration::from_secs(60),
        ))
    }

    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.entered.send(*envelope.destination().family()).unwrap();
        self.release.recv().unwrap();
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

fn overlapping_handoffs(second_family: u32, cancel_first: bool) -> bool {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(2);
    let (release_tx, release_rx) = crossbeam_channel::bounded(2);
    let router = Arc::new(Router::new());
    router.register_domain_pattern(
        "queue",
        Arc::new(BlockingSink {
            entered: entered_tx,
            release: release_rx,
        }),
    );
    let ingress = Arc::new(super::super::RuntimeIngress::new(false).with_router(router.clone()));
    let running = ingress
        .dispatcher
        .admissions
        .queue
        .family(RouteFamily::new(1))
        .running
        .clone();
    // Leave exactly one place to check the lifetime of the first receipt.
    let _held = cancel_first.then(|| running.try_acquire_many_owned(63).unwrap());
    let dispatch = |family: u32| {
        let ingress = ingress.clone();
        let router = router.clone();
        rt.spawn(async move {
            let destination = RouteAddress::new(RouteFamily::new(family), Route::new("queue://in"));
            ingress
                .dispatcher
                .route_client_domain(
                    &router,
                    DispatchDomain::Queue,
                    FrameRole::Request,
                    Envelope::new(destination, ()),
                    Instant::now().into(),
                )
                .await
        })
    };
    let first = dispatch(1);
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    if cancel_first {
        first.abort();
    }
    let second = dispatch(second_family);
    let overlapped = entered_rx.recv_timeout(Duration::from_millis(100)).is_ok();
    release_tx.send(()).unwrap();
    if !overlapped {
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    }
    release_tx.send(()).unwrap();
    rt.block_on(async {
        if cancel_first {
            assert!(first.await.unwrap_err().is_cancelled());
        } else {
            first.await.unwrap().unwrap();
        }
        second.await.unwrap().unwrap();
    });
    overlapped
}

#[test]
fn should_allow_independent_queue_receipts_within_a_route_family() {
    // Arrange
    let family = 1;

    // Act
    let overlapped = overlapping_handoffs(family, false);

    // Assert
    assert!(
        overlapped,
        "adaptive Queue admission should be able to use the whole window"
    );
}

#[test]
fn should_keep_queue_handoffs_independent_across_route_families() {
    // Arrange
    let family = 2;

    // Act
    let overlapped = overlapping_handoffs(family, false);

    // Assert
    assert!(
        overlapped,
        "one blocked Queue family must not hold another family"
    );
}

#[test]
fn should_retain_queue_family_handoff_after_transport_waiter_is_canceled() {
    // Arrange
    let family = 1;

    // Act
    let overlapped = overlapping_handoffs(family, true);

    // Assert
    assert!(
        !overlapped,
        "cancellation cannot recycle an active Queue handoff"
    );
}

#[test]
fn should_reject_expired_queue_handoff_before_enqueue() {
    // Arrange
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    // Without a sender, a sink that is reached fails instead of blocking.
    let (_, release_rx) = crossbeam_channel::bounded(1);
    let router = Arc::new(Router::new());
    router.register_domain_pattern(
        "queue",
        Arc::new(BlockingSink {
            entered: entered_tx,
            release: release_rx,
        }),
    );
    let ingress = super::super::RuntimeIngress::new(false).with_router(router.clone());
    let family = ingress
        .dispatcher
        .admissions
        .queue
        .family(RouteFamily::new(1));
    let _active_handoff = family.running.clone().try_acquire_owned().unwrap();
    let destination = RouteAddress::new(RouteFamily::new(1), Route::new("queue://in"));
    let started_at = Instant::now()
        .checked_sub(QUEUE_CLIENT_REPLY_TIMEOUT)
        .unwrap();

    // Act
    let result = rt.block_on(ingress.dispatcher.route_client_domain(
        &router,
        DispatchDomain::Queue,
        FrameRole::Request,
        Envelope::new(destination, ()),
        started_at.into(),
    ));

    // Assert
    assert!(matches!(
        result,
        Err(RouteError::DeliveryFailed(
            _,
            DeliveryError::MailboxFull { .. }
        ))
    ));
    assert!(
        entered_rx.try_recv().is_err(),
        "expired handoff reached the sink"
    );
}

#[test]
fn should_keep_queue_handoff_within_the_existing_client_reply_budget() {
    // Arrange
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(2);
    let (release_tx, release_rx) = crossbeam_channel::bounded(2);
    let router = Arc::new(Router::new());
    router.register_domain_pattern(
        "queue",
        Arc::new(BlockingSink {
            entered: entered_tx,
            release: release_rx,
        }),
    );
    let ingress = Arc::new(super::super::RuntimeIngress::new(false).with_router(router.clone()));
    let dispatch = || {
        let ingress = ingress.clone();
        let router = router.clone();
        rt.spawn(async move {
            ingress
                .dispatcher
                .route_client_domain(
                    &router,
                    DispatchDomain::Queue,
                    FrameRole::Request,
                    Envelope::new(
                        RouteAddress::new(RouteFamily::new(1), Route::new("queue://in")),
                        (),
                    ),
                    Instant::now().into(),
                )
                .await
        })
    };
    let first = dispatch();
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let mut second = dispatch();

    // Act
    let early =
        rt.block_on(async { tokio::time::timeout(Duration::from_millis(1200), &mut second).await });
    let returned_early = early.is_ok();
    release_tx.send(()).unwrap();
    let second_result = if let Ok(result) = early {
        result
    } else {
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        release_tx.send(()).unwrap();
        rt.block_on(second)
    };
    rt.block_on(first).unwrap().unwrap();

    // Assert
    assert!(
        !returned_early,
        "transport added a one-second Queue rejection deadline"
    );
    assert!(second_result.unwrap().is_ok());
}

struct DeadlineSink(crossbeam_channel::Sender<Option<Instant>>);

impl MailboxSink for DeadlineSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.0.send(envelope.deadline()).unwrap();
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

#[test]
fn should_pass_original_queue_reply_deadline_through_handoff() {
    // Arrange
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (deadline_tx, deadline_rx) = crossbeam_channel::bounded(1);
    let router = Arc::new(Router::new());
    router.register_domain_pattern("queue", Arc::new(DeadlineSink(deadline_tx)));
    let ingress = super::super::RuntimeIngress::new(false).with_router(router.clone());
    let started_at = Instant::now().checked_sub(Duration::from_secs(5)).unwrap();
    let destination = RouteAddress::new(RouteFamily::new(1), Route::new("queue://in"));

    // Act
    let result = rt.block_on(ingress.dispatcher.route_client_domain(
        &router,
        DispatchDomain::Queue,
        FrameRole::Request,
        Envelope::new(destination, ()),
        started_at.into(),
    ));

    // Assert
    assert!(result.is_ok());
    assert_eq!(
        deadline_rx.recv().unwrap(),
        Some(started_at + QUEUE_CLIENT_REPLY_TIMEOUT)
    );
}

/// Blocks every delivery to family 1 until released and accepts the others.
struct StalledFamilySink(parking_lot::Mutex<Option<Vec<DeliveryReply>>>);

impl MailboxSink for StalledFamilySink {
    fn admit(
        &self,
        envelope: Envelope,
        reply: DeliveryReply,
    ) -> Result<DeliveryReceipt, DeliveryError> {
        if envelope.destination().family().id() == 1 {
            let mut held = self.0.lock();
            let Some(replies) = held.as_mut() else {
                return Ok(DeliveryReceipt::Complete);
            };
            replies.push(reply);
            return Ok(DeliveryReceipt::Pending(Duration::from_secs(60)));
        }
        Ok(DeliveryReceipt::Complete)
    }
    fn deliver(&self, _: Envelope) -> Result<(), DeliveryError> {
        Ok(())
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.deliver(envelope)
    }
}

/// A domain in which family 1 is stalled until `release` is dropped.
struct StalledFamily {
    ingress: Arc<super::super::RuntimeIngress>,
    router: Arc<Router>,
    domain: DispatchDomain,
    release: Arc<StalledFamilySink>,
}

impl StalledFamily {
    fn new(domain: DispatchDomain) -> Self {
        let router = Arc::new(Router::new());
        let release = Arc::new(StalledFamilySink(parking_lot::Mutex::new(Some(Vec::new()))));
        router.register_domain_pattern(domain.as_str(), release.clone());
        Self {
            ingress: Arc::new(super::super::RuntimeIngress::new(false).with_router(router.clone())),
            router,
            domain,
            release,
        }
    }

    fn dispatch(
        &self,
        family: u32,
    ) -> impl std::future::Future<Output = Result<(), RouteError>> + Send + 'static {
        let (ingress, router, domain) = (self.ingress.clone(), self.router.clone(), self.domain);
        async move {
            let destination =
                RouteAddress::new(RouteFamily::new(family), domain.inbound_route().clone());
            ingress
                .dispatcher
                .route_client_domain(
                    &router,
                    domain,
                    FrameRole::Request,
                    Envelope::new(destination, ()),
                    Instant::now().into(),
                )
                .await
        }
    }

    /// Send family 1 more requests than it may have outstanding and return them
    /// once the first was refused.
    async fn saturate(&self) -> tokio::task::JoinSet<Result<(), RouteError>> {
        let mut requests = tokio::task::JoinSet::new();
        for _ in 0..=2 * WAITING_REQUESTS_PER_FAMILY {
            requests.spawn(self.dispatch(1));
        }
        let first = requests.join_next().await.unwrap().unwrap();
        assert!(first.is_err(), "a stalled family completed a request");
        requests
    }
}

#[tokio::test]
async fn should_admit_a_waiting_session_before_a_busy_session_reuses_the_last_place() {
    // Arrange
    let stalled = StalledFamily::new(DispatchDomain::Stream);
    let family = RouteFamily::new(1);
    let dispatcher = &stalled.ingress.dispatcher;
    let running = dispatcher.admissions.stream.family(family).running.clone();
    let _other_work = running.clone().try_acquire_many_owned(255).unwrap();
    let dispatch = |session| {
        let source = crate::runtime::routing::session_inbox_address(family, session);
        let target = RouteAddress::new(family, stalled.domain.inbound_route().clone());
        dispatcher.route_client_domain(
            &stalled.router,
            stalled.domain,
            FrameRole::Request,
            Envelope::from_route(source, target, ()),
            Instant::now().into(),
        )
    };
    let active = dispatch(10);
    let waiting = dispatch(20);
    tokio::pin!(active, waiting);
    assert!(futures_util::poll!(&mut active).is_pending());
    assert!(futures_util::poll!(&mut waiting).is_pending());

    // Act
    let replies = stalled.release.0.lock().take().unwrap();
    assert_eq!(replies.len(), 1);
    for reply in replies {
        reply.send(Ok(()));
    }
    active.await.unwrap();
    let next = dispatch(10);
    tokio::pin!(next);
    let overtook = futures_util::poll!(&mut next).is_ready();

    // Assert
    assert!(!overtook);
    assert_eq!(waiting.await, Ok(()));
    assert_eq!(next.await, Ok(()));
    assert_eq!(running.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn should_refuse_requests_that_arrived_together_within_one_wait() {
    // Arrange
    let stalled = StalledFamily::new(DispatchDomain::Stream);
    let dispatcher = &stalled.ingress.dispatcher;
    let family = RouteFamily::new(1);
    let running = dispatcher.admissions.stream.family(family).running.clone();
    let _other_work = running.try_acquire_many_owned(256).unwrap();
    let received = tokio::time::Instant::now();

    // Act: one connection offers its requests one after another.
    for _ in 0..5 {
        let target = RouteAddress::new(family, stalled.domain.inbound_route().clone());
        let refused = dispatcher
            .route_client_domain(
                &stalled.router,
                stalled.domain,
                FrameRole::Request,
                Envelope::new(target, ()),
                received,
            )
            .await;
        assert!(refused.is_err());
    }

    // Assert
    assert!(received.elapsed() < 2 * REQUEST_WAIT);
}

#[tokio::test(start_paused = true)]
async fn should_give_a_late_request_a_place_that_is_free() {
    // Arrange
    let stalled = StalledFamily::new(DispatchDomain::Stream);
    stalled.release.0.lock().take();
    let target = RouteAddress::new(RouteFamily::new(1), stalled.domain.inbound_route().clone());
    let received = tokio::time::Instant::now();
    tokio::time::advance(10 * REQUEST_WAIT).await;

    // Act
    let result = stalled
        .ingress
        .dispatcher
        .route_client_domain(
            &stalled.router,
            stalled.domain,
            FrameRole::Request,
            Envelope::new(target, ()),
            received,
        )
        .await;

    // Assert
    assert_eq!(result, Ok(()));
}

async fn healthy_family_result(domain: DispatchDomain) -> Result<(), RouteError> {
    let stalled = StalledFamily::new(domain);
    let requests = stalled.saturate().await;
    let healthy = tokio::time::timeout(Duration::from_secs(10), stalled.dispatch(2))
        .await
        .expect("family 2 waited for family 1");
    for reply in stalled.release.0.lock().take().unwrap() {
        reply.send(Ok(()));
    }
    requests.join_all().await;
    healthy
}

#[tokio::test(flavor = "multi_thread")]
async fn should_accept_queue_work_for_a_healthy_family_while_another_is_stalled() {
    // Arrange
    let domain = DispatchDomain::Queue;

    // Act
    let healthy = healthy_family_result(domain).await;

    // Assert
    assert_eq!(healthy, Ok(()));
}

#[tokio::test(flavor = "multi_thread")]
async fn should_accept_stream_work_for_a_healthy_family_while_another_is_stalled() {
    // Arrange
    let domain = DispatchDomain::Stream;

    // Act
    let healthy = healthy_family_result(domain).await;

    // Assert
    assert_eq!(healthy, Ok(()));
}

#[tokio::test(flavor = "multi_thread")]
async fn should_accept_rpc_work_for_a_healthy_family_while_another_is_stalled() {
    // Arrange
    let domain = DispatchDomain::Rpc;

    // Act
    let healthy = healthy_family_result(domain).await;

    // Assert
    assert_eq!(healthy, Ok(()));
}

/// One thread, because a request that starts to run gives up its waiting place a
/// moment later. Another thread could find that place still taken.
#[tokio::test]
async fn should_refuse_requests_beyond_the_waiting_limit_of_their_family() {
    // Arrange
    let stalled = StalledFamily::new(DispatchDomain::Queue);
    let running = 64;

    // Act
    let mut requests = stalled.saturate().await;
    let mut refused = 1;
    while requests.len() > WAITING_REQUESTS_PER_FAMILY + running {
        let request = requests.join_next().await.unwrap().unwrap();
        assert!(matches!(
            request,
            Err(RouteError::DeliveryFailed(
                _,
                DeliveryError::MailboxFull { .. }
            ))
        ));
        refused += 1;
    }
    for reply in stalled.release.0.lock().take().unwrap() {
        reply.send(Ok(()));
    }
    let admitted = requests.join_all().await;

    // Assert
    assert_eq!(refused, WAITING_REQUESTS_PER_FAMILY + 1 - running);
    assert_eq!(
        admitted,
        vec![Ok(()); WAITING_REQUESTS_PER_FAMILY + running]
    );
}
