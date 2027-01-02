//! Opaque full-domain composition for integration tests.

use crate::boot::domains::BrokerDomains;
use crate::boot::Runtime;
use crate::domains::kv::KvDomain;
use crate::domains::lease::LeaseDomain;
use crate::domains::notice::NoticeDomain;
use crate::domains::queue::QueueDomain;
use crate::domains::rpc::RpcDomain;
use crate::domains::schedule::ScheduleDomain;
use crate::domains::stream::{StreamDomain, StreamStorageWriteOptions};
use crate::runtime::Router;
use std::sync::Arc;

/// Full broker fixture without exposing production composition or endpoints.
pub struct DomainRuntimeFixture {
    runtime: Arc<Runtime>,
    store: Arc<cntryl_midge::Engine>,
    schedule: Arc<ScheduleDomain>,
    #[cfg(test)]
    rpc: Arc<RpcDomain>,
}

impl DomainRuntimeFixture {
    #[must_use]
    pub fn runtime(&self) -> Arc<Runtime> {
        self.runtime.clone()
    }

    #[must_use]
    pub fn store(&self) -> Arc<cntryl_midge::Engine> {
        self.store.clone()
    }

    /// Load durable schedule state through the family-owned endpoint.
    ///
    /// # Errors
    /// Returns the schedule preload failure.
    pub fn preload_schedules(&self) -> Result<(), String> {
        self.schedule.preload_persisted_families()
    }

    /// Subscribe an RPC worker in family 1, as its connected session would.
    #[cfg(test)]
    pub(crate) fn subscribe_rpc_worker(&self, session_id: u64, route: &str) {
        use crate::runtime::routing::{session_inbox_address, Route, RouteAddress, RouteFamily};
        use crate::runtime::MailboxSink;
        let family = RouteFamily::new(1);
        let inbox = session_inbox_address(family, session_id);
        let mailbox = Arc::new(crate::runtime::Mailbox::new(8));
        self.runtime.router.register(inbox.clone(), mailbox);
        let length = u32::try_from(route.len()).expect("short route");
        let mut payload = length.to_be_bytes().to_vec();
        payload.extend_from_slice(route.as_bytes());
        // One call at a time, without cancellation support.
        payload.extend_from_slice(&[0, 0, 0, 1, 0]);
        let frame = crate::protocol::FrameContext::new(
            session_id,
            crate::protocol::frame::ChannelId::Rpc,
            crate::protocol::message::MessageType::new(300),
            payload.into(),
            family,
        );
        let destination = RouteAddress::new(family, Route::new("rpc://inbound"));
        let request = super::domain_request(inbox, destination, frame);
        self.rpc.deliver(request).expect("subscribe RPC worker");
    }

    /// Dead-letter one family-1 Queue message directly in the store, leaving
    /// the runtime's Queue actor and admin projection untouched.
    #[cfg(test)]
    pub(crate) fn seed_queue_dead_letter(
        &self,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> crate::domains::queue::MessageId {
        use crate::domains::queue::{QueueKey, QueueResponse};
        use crate::testkit::domain_internals::queue::QueueActor;
        let family = crate::runtime::routing::RouteFamily::new(1);
        let key = QueueKey {
            family,
            realm: realm.into(),
            area: area.into(),
            resource: resource.into(),
        };
        let mut actor = QueueActor::new(
            family,
            key,
            self.store(),
            Some(2),
            crate::utils::idempotency::default_dedup_store(),
        );
        let QueueResponse::Sent { id } =
            actor.handle_send(bytes::Bytes::from_static(b"private work payload"), None)
        else {
            panic!("send real queue work")
        };
        for _ in 0..2 {
            // Zero-duration reservations are due immediately, without sleeping.
            let QueueResponse::Received { messages } =
                actor.handle_receive_for_session(1, 0, Some(1))
            else {
                panic!("reserve real queue work")
            };
            assert_eq!(messages.len(), 1);
            assert!(actor.process_expired_timers());
        }
        id
    }
}

/// Compose all seven domains for black-box admin integration tests.
///
/// # Panics
/// Panics if the isolated Stream endpoint cannot be created.
#[must_use]
pub fn create_domain_runtime_fixture() -> DomainRuntimeFixture {
    let router = Arc::new(Router::new());
    let runtime = Arc::new(Runtime::new(router.clone()));
    let admin_read_model = runtime.admin_read_model();
    let store = super::create_test_engine_with_cfs(vec![1]);
    let schedule = Arc::new(ScheduleDomain::new(
        crate::testkit::domain_internals::schedule::ScheduleStore::new(store.clone()),
        router.clone(),
        admin_read_model.schedule.clone(),
    ));
    let rpc = Arc::new(RpcDomain::new(router.clone(), admin_read_model.rpc.clone()));
    let domains = Arc::new(
        BrokerDomains::new(
            Arc::new(KvDomain::new(
                store.clone(),
                router.clone(),
                admin_read_model.kv.clone(),
            )),
            Arc::new(QueueDomain::new(
                store.clone(),
                router.clone(),
                admin_read_model.queue.clone(),
                crate::utils::idempotency::default_dedup_store(),
            )),
            Arc::new(NoticeDomain::new(
                router.clone(),
                admin_read_model.notice.clone(),
            )),
            Arc::new(
                StreamDomain::try_new(
                    store.clone(),
                    router.clone(),
                    admin_read_model.stream.clone(),
                    StreamStorageWriteOptions::local(),
                )
                .expect("create Stream integration-test endpoint"),
            ),
            rpc.clone(),
            Arc::new(LeaseDomain::new(
                router.clone(),
                admin_read_model.lease.clone(),
            )),
            schedule.clone(),
        )
        .with_admin_store(crate::storage::FitzStorageEngine::new(store.clone())),
    );
    runtime.attach_domains(domains);

    DomainRuntimeFixture {
        runtime,
        store,
        schedule,
        #[cfg(test)]
        rpc,
    }
}
