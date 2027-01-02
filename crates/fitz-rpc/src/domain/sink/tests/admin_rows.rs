//! Worker rows that admin reads get after workers came and went.

use super::*;
use fitz_core::observability::metrics::MetricsCollector;

const SUBSCRIPTIONS: usize = 200;

fn family() -> RouteFamily {
    RouteFamily::new(1)
}

struct Broker {
    sink: RpcDomain,
    admin: Arc<crate::control::admin::AdminReadModel>,
    metrics: MetricsCollector,
}

impl Broker {
    fn start() -> Self {
        let router = Arc::new(Router::new());
        for session_id in [7, 8] {
            router.register(
                session_inbox_address(family(), session_id),
                Arc::new(CaptureRpcFrameSink {
                    frames: Arc::default(),
                }) as Arc<dyn MailboxSink>,
            );
        }
        let admin = crate::control::admin::AdminReadModel::new();
        let metrics = MetricsCollector::new();
        let families = [family(), RouteFamily::new(2)];
        let sink = RpcDomain::new_with_families(router, admin.clone(), &families)
            .with_metrics(metrics.clone());
        Self {
            sink,
            admin,
            metrics,
        }
    }

    fn deliver(&self, session_id: u64, message_type: u16, route: &str, terms: &[u8]) {
        let mut payload = u32::try_from(route.len()).unwrap().to_be_bytes().to_vec();
        payload.extend_from_slice(route.as_bytes());
        payload.extend_from_slice(terms);
        self.sink
            .deliver(Envelope::from_route(
                session_inbox_address(family(), session_id),
                RouteAddress::new(family(), Route::new("rpc://inbound")),
                FrameContext::new(
                    session_id,
                    crate::wire::frame::ChannelId::Rpc,
                    crate::wire::message::MessageType::new(message_type),
                    bytes::Bytes::from(payload),
                    family(),
                ),
            ))
            .expect("deliver RPC message");
    }

    fn subscribe(&self, session_id: u64, route: &str) {
        self.deliver(session_id, 300, route, &[0, 0, 0, 1, 0]);
    }

    fn unsubscribe(&self, session_id: u64, route: &str) {
        self.deliver(session_id, 301, route, &[]);
    }

    fn disconnect(&self, session_id: u64) {
        self.sink
            .deliver_high_priority(Envelope::new(
                RouteAddress::new(family(), Route::new("rpc://cleanup")),
                fitz_core::runtime::SessionCleanup { session_id },
            ))
            .expect("clean up session");
    }

    fn fail_family(&self) {
        self.sink.panic_family_actor_for_failpoint(family());
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.sink.family_runtime.is_family_failed(family()) {
            assert!(Instant::now() < deadline, "the family should fail");
            std::thread::yield_now();
        }
    }

    /// The sessions and routes that an admin read lists.
    fn rows(&self) -> Vec<(String, String)> {
        for (_, reply) in self.sink.request_admin_snapshot_refresh(None) {
            let reply = reply.expect("the refresh should be accepted");
            assert!(reply.wait_until(Instant::now() + Duration::from_secs(60)));
        }
        let workers = self.admin.rpc_workers(None).into_iter();
        let mut rows: Vec<_> = workers
            .map(|worker| (worker.session_id, worker.route))
            .collect();
        rows.sort();
        rows
    }
}

const A: &str = "rpc://acme/jobs/a/run";
const B: &str = "rpc://acme/jobs/b/run";

type Change = (
    &'static str,
    fn(&Broker),
    &'static [(&'static str, &'static str)],
);

const CHANGES: [Change; 5] = [
    ("nothing", |_| {}, &[("7", A), ("7", B), ("8", A)]),
    (
        "a worker unsubscribes",
        |broker| broker.unsubscribe(7, A),
        &[("7", B), ("8", A)],
    ),
    (
        "a worker disconnects",
        |broker| broker.disconnect(7),
        &[("8", A)],
    ),
    (
        "a worker unsubscribes before it subscribes again",
        |broker| {
            broker.unsubscribe(7, A);
            broker.subscribe(7, A);
            broker.subscribe(7, A);
        },
        &[("7", A), ("7", B), ("8", A)],
    ),
    ("the family fails", Broker::fail_family, &[]),
];

#[test]
fn should_list_the_current_workers_after_every_change() {
    for (name, change, expected) in CHANGES {
        for read_before in [false, true] {
            // Arrange
            let broker = Broker::start();
            for (session_id, route) in [(7, A), (7, B), (8, A)] {
                broker.subscribe(session_id, route);
            }
            if read_before {
                broker.rows();
            }

            // Act
            change(&broker);

            // Assert
            let rows = broker.rows();
            let rows: Vec<_> = rows
                .iter()
                .map(|(session, route)| (session.as_str(), route.as_str()))
                .collect();
            assert_eq!(rows, expected, "{name}, read before: {read_before}");
        }
    }
}

#[test]
fn should_not_build_all_rows_for_each_subscription() {
    // Arrange
    let broker = Broker::start();

    // Act
    for index in 0..SUBSCRIPTIONS {
        broker.subscribe(7, &format!("rpc://acme/jobs/{index}/run"));
    }

    // Assert
    let builds = broker
        .metrics
        .histogram_get_buckets("rpc_admin_snapshot_us");
    let builds: u64 = builds.unwrap_or_default().iter().sum();
    println!("{builds} builds for {SUBSCRIPTIONS} subscriptions");
    assert!(builds < SUBSCRIPTIONS as u64 / 2, "{builds} builds");
    assert_eq!(broker.rows().len(), SUBSCRIPTIONS);
}
