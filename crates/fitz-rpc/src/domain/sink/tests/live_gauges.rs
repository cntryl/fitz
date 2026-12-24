//! RPC gauges cover every family, and periodic jobs leave failed ones alone.

use super::*;

fn two_family_sink() -> (
    RpcDomain,
    Arc<Router>,
    fitz_core::observability::metrics::MetricsCollector,
) {
    let router = Arc::new(Router::new());
    let collector = fitz_core::observability::metrics::MetricsCollector::new();
    let sink = RpcDomain::new_with_families(
        router.clone(),
        crate::control::admin::AdminReadModel::new(),
        &[RouteFamily::new(1), RouteFamily::new(2)],
    )
    .with_metrics(collector.clone());
    (sink, router, collector)
}

fn register_worker(sink: &RpcDomain, router: &Router, family: u32, session_id: u64) {
    let family = RouteFamily::new(family);
    let address = session_inbox_address(family, session_id);
    router.register(
        address.clone(),
        Arc::new(CaptureRpcFrameSink {
            frames: Arc::new(parking_lot::Mutex::new(Vec::new())),
        }) as Arc<dyn MailboxSink>,
    );
    let route = "rpc://bench/system/resource/shared";
    let mut payload = u32::try_from(route.len()).unwrap().to_be_bytes().to_vec();
    payload.extend_from_slice(route.as_bytes());
    payload.extend_from_slice(&[0, 0, 0, 1, 0]);
    sink.deliver(Envelope::from_route(
        address,
        RouteAddress::new(family, Route::new("rpc://inbound")),
        FrameContext::new(
            session_id,
            crate::wire::frame::ChannelId::Rpc,
            crate::wire::message::MessageType::new(300),
            bytes::Bytes::from(payload),
            family,
        ),
    ))
    .expect("register RPC worker");
}

fn fail_family(sink: &RpcDomain, family: RouteFamily) {
    sink.panic_family_actor_for_failpoint(family);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !sink
        .family_health_snapshot()
        .failed_families
        .contains(&family)
    {
        assert!(Instant::now() < deadline, "family did not fail");
        std::thread::yield_now();
    }
}

#[test]
fn should_cover_every_family_in_the_shared_worker_gauge() {
    // Arrange
    let (sink, router, collector) = two_family_sink();
    register_worker(&sink, &router, 1, 41);
    register_worker(&sink, &router, 1, 42);

    // Act
    register_worker(&sink, &router, 2, 43);

    // Assert
    assert_eq!(sink.worker_count(), 3);
    assert_eq!(collector.gauge_get("fitz_rpc_workers_gauge"), 3);
}

#[test]
fn should_remove_a_failed_family_from_the_worker_gauge() {
    // Arrange
    let (sink, router, collector) = two_family_sink();
    register_worker(&sink, &router, 1, 41);
    register_worker(&sink, &router, 1, 42);
    register_worker(&sink, &router, 2, 43);

    // Act
    fail_family(&sink, RouteFamily::new(1));

    // Assert
    assert_eq!(collector.gauge_get("fitz_rpc_workers_gauge"), 1);
}

#[test]
fn should_not_warn_from_periodic_work_about_a_failed_family() {
    // Arrange
    let (sink, _router, _collector) = two_family_sink();
    fail_family(&sink, RouteFamily::new(1));

    // Act
    let warnings = fitz_core::testkit::logs::warnings_logged(|| {
        sink.expire_timed_out_requests();
        sink.refresh_admin_snapshot_if_dirty();
        let _ = sink.worker_count();
    });

    // Assert
    assert_eq!(warnings, Vec::<String>::new());
}

#[test]
fn should_not_drop_the_workers_of_a_busy_family_from_the_count() {
    // Arrange
    let (sink, router, _collector) = two_family_sink();
    register_worker(&sink, &router, 1, 42);
    register_worker(&sink, &router, 2, 43);
    let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
    let (release_tx, release_rx) = crossbeam_channel::bounded(1);
    sink.block_family_actor_for_tests(RouteFamily::new(1), entered_tx, release_rx);
    entered_rx.recv().expect("family actor is busy");

    // Act
    let while_busy = sink.worker_count();
    release_tx.send(()).expect("release family actor");

    // Assert
    assert_eq!(while_busy, 2);
}
