//! Views of the admin rows while one family does not answer.

use super::queue_attempts::deliver_queue_request;
use super::*;
use crate::boot::Runtime;

struct Broker {
    runtime: Runtime,
    domains: Arc<BrokerDomains>,
    inbox: RouteAddress,
    mailbox: Arc<crate::runtime::Mailbox>,
}

impl Broker {
    /// A broker with route families 1 and 2.
    fn new() -> Self {
        let store = crate::testkit::create_test_engine_with_cfs(vec![1, 2]);
        let router = Arc::new(Router::new());
        let runtime = Runtime::new(router.clone());
        let mut options = domain_setup_options();
        options.route_families = vec![1, 2];
        let domains = setup(&router, &store, &runtime.admin_read_model(), &options).unwrap();
        runtime.attach_domains(domains.clone());
        let inbox = RouteAddress::new(RouteFamily::new(1), Route::new("inbox://session/7"));
        let mailbox = Arc::new(crate::runtime::Mailbox::new(8));
        router.register(inbox.clone(), mailbox.clone());
        Self {
            runtime,
            domains,
            inbox,
            mailbox,
        }
    }

    /// Enqueue a message in family 1 and wait until that is confirmed.
    fn enqueue(&self, resource: &str) {
        let route = format!("queue://acme/jobs/{resource}");
        let mut enqueue = Vec::new();
        enqueue.put_u32(usize_to_u32_saturating(route.len()));
        enqueue.extend_from_slice(route.as_bytes());
        enqueue.put_u32(1);
        enqueue.extend_from_slice(b"x");
        deliver_queue_request(&self.domains, &self.inbox, 200, enqueue);
        receive_kv_response(&self.mailbox, "enqueue reply");
    }

    fn lists(&self, resource: &str) -> bool {
        let queues = self.runtime.admin_read_model().queues(None);
        queues.iter().any(|queue| queue.resource == resource)
    }

    /// Occupy the RPC thread of family 2 until the sender is dropped.
    fn stall_rpc_family_two(&self) -> crossbeam_channel::Sender<()> {
        let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        self.domains
            .block_rpc_family_for_tests(RouteFamily::new(2), entered_tx, release_rx);
        entered_rx.recv().expect("the family should block");
        release_tx
    }
}

/// Whether a view of family 1 shows what the family confirmed before it, while
/// an earlier view still waits for family 2. A view has a time limit: nothing
/// if this one missed it on a busy machine.
fn view_beside_a_waiting_one() -> Option<bool> {
    let broker = Broker::new();
    broker.enqueue("before");
    let stalled = broker.stall_rpc_family_two();
    std::thread::scope(|scope| {
        scope.spawn(|| broker.runtime.refresh_admin_snapshots(None));
        // Then the first view has the rows of family 1 and waits for family 2.
        while !broker.lists("before") {
            std::thread::yield_now();
        }
        broker.enqueue("after");
        let begin = std::time::Instant::now();
        broker.runtime.refresh_admin_snapshots(Some(1));
        let in_time = begin.elapsed() < ADMIN_REFRESH_BUDGET;
        let shown = broker.lists("after");
        drop(stalled);
        in_time.then_some(shown)
    })
}

#[test]
fn should_show_what_a_family_confirmed_while_another_view_waits_for_a_stalled_family() {
    // Arrange
    let mut attempts = (0..10).map(|_| view_beside_a_waiting_one());

    // Act
    let shown = attempts.find_map(|shown| shown);

    // Assert
    assert_eq!(shown, Some(true));
}
