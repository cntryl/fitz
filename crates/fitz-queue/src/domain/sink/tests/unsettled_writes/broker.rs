//! Short requests to a broker whose storage can answer too late.

use super::super::client_bench::*;
use super::super::*;
use crate::domain::actor::read_faults::ReadFaults;
use crate::domain::actor::recovery_store::late_writes::LateWrites;
use crate::domain::QueueActor;

pub(super) const BUSY: u16 = crate::wire::error_codes::queue::ERR_BUSY;
pub(super) const UNKNOWN: u16 = crate::wire::error_codes::queue::ERR_BACKEND_ERROR;
/// Longer than a test runs.
const LEASE_SECONDS: u64 = 300;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Job {
    pub(super) id: u64,
    pub(super) token: u64,
    pub(super) body: String,
}

/// An error code, or what the request returned.
pub(super) type Answer<T> = Result<T, u16>;

fn answered(reply: &FrameContext) -> Answer<()> {
    if reply.payload[0] == 0 {
        Ok(())
    } else {
        Err(error_code(reply))
    }
}

/// The messages in an answer to RESERVE.
pub(super) fn jobs(reply: &FrameContext, wildcard: bool) -> Answer<Vec<Job>> {
    answered(reply)?;
    let mut decoder = crate::wire::payload_codec::PayloadDecoder::new(reply.payload.as_ref());
    decoder.get_u8().expect("status");
    let count = decoder.get_u32().expect("count");
    let next = |_| {
        if wildcard {
            decoder.get_string().expect("route");
        }
        Job {
            id: decoder.get_u64().expect("message ID"),
            token: decoder.get_u64().expect("token"),
            body: String::from_utf8(decoder.get_bytes().expect("body").to_vec()).expect("text"),
        }
    };
    Ok((0..count).map(next).collect())
}

pub(super) fn bodies(jobs: &Answer<Vec<Job>>) -> Vec<&str> {
    let jobs = jobs.as_ref().expect("an answer to RESERVE");
    jobs.iter().map(|job| job.body.as_str()).collect()
}

impl Bench {
    pub(super) fn late_writes(&self) -> LateWrites {
        self.sink.config.store.late_writes().clone()
    }

    /// The next commit gets no answer in time.
    pub(super) fn delay_next_commit(&self) {
        self.late_writes().delay_next();
    }

    /// Queues with a delayed message that is due. The family does not know them
    /// yet, so nothing can happen to them before the test wants it.
    pub(super) fn due_queues(&self, area: &str, queues: usize) -> Vec<(QueueKey, QueueActor)> {
        let written_ago = Duration::from_secs(10);
        let actors = (0..queues).map(|queue| {
            let key = self.key(&format!("queue://acme/{area}/q{queue}"));
            let mut actor = QueueActor::with_clock(
                self.family,
                key.clone(),
                self.sink.config.store.clone(),
                Box::new(LateClock(written_ago)),
                None,
                self.sink.config.dedup_store.clone(),
            );
            actor.handle_send_with_ttl(Bytes::from_static(b"delayed"), Some(1), None);
            (key, actor)
        });
        actors.collect()
    }

    /// Add these queues without keeping them in memory.
    pub(super) fn store_queues(&self, queues: Vec<(QueueKey, QueueActor)>) {
        self.sink
            .inspect_family_for_tests(self.family, move |state| {
                for (key, actor) in queues {
                    state.actor_registry.insert_for_tests(&key, actor);
                    state.actor_registry.evict(&key);
                }
            });
    }

    pub(super) fn set_faults(&self, faults: ReadFaults) {
        self.sink
            .inspect_family_for_tests(self.family, move |_| faults.set());
    }

    /// Take all queues out of memory.
    pub(super) fn unload_queues(&self) {
        self.sink.inspect_family_for_tests(self.family, |state| {
            let registry = &mut state.actor_registry;
            let keys: Vec<_> = registry.iter().map(|(key, _)| key.clone()).collect();
            for key in keys {
                registry.evict(&key);
            }
        });
    }

    pub(super) fn enqueue(&self, client: &Client, route: &str, body: &str) -> Answer<()> {
        answered(&self.call(client, ENQUEUE, encode_queue_send(route, body.as_bytes())))
    }

    /// Reserve one message for five minutes.
    pub(super) fn reserve(&self, client: &Client, route: &str) -> Answer<Vec<Job>> {
        self.reserve_for(client, route, LEASE_SECONDS)
    }

    pub(super) fn reserve_for(
        &self,
        client: &Client,
        route: &str,
        lease_seconds: u64,
    ) -> Answer<Vec<Job>> {
        let request = encode_queue_reserve(route, lease_seconds, 1);
        jobs(&self.call(client, RESERVE, request), route.contains('*'))
    }

    /// Reserve one message, and wait for it if there is none.
    pub(super) fn wait_for_job(&self, client: &Client, route: &str, wait_seconds: u64) {
        let request = encode_queue_reserve_wait(route, LEASE_SECONDS, 1, wait_seconds);
        self.send(client, RESERVE, request);
    }

    pub(super) fn complete(&self, client: &Client, job: &Job) -> Answer<()> {
        answered(&self.call(client, COMPLETE, encode_queue_ack(ROUTE, job.id, job.token)))
    }

    pub(super) fn nack(&self, client: &Client, job: &Job, delay_seconds: u64) -> Answer<()> {
        let request = encode_queue_nack(ROUTE, job.id, job.token, delay_seconds);
        answered(&self.call(client, NACK, request))
    }

    pub(super) fn extend(&self, client: &Client, job: &Job, seconds: u64) -> Answer<()> {
        let request = encode_queue_extend(ROUTE, job.id, job.token, seconds);
        answered(&self.call(client, EXTEND, request))
    }

    pub(super) fn disconnect(&self, client: &Client) {
        let cleanup = fitz_core::runtime::SessionCleanup {
            session_id: client.session,
        };
        self.sink
            .deliver_high_priority(Envelope::new(
                RouteAddress::new(self.family, Route::new("queue://cleanup")),
                cleanup,
            ))
            .expect("clean up the session");
    }

    /// Store `body` and lease it to the client.
    pub(super) fn lease(&self, client: &Client, body: &str) -> Job {
        self.enqueue(client, ROUTE, body).expect("ENQUEUE");
        let mut jobs = self.reserve(client, ROUTE).expect("RESERVE");
        assert_eq!(jobs.len(), 1);
        jobs.remove(0)
    }
}
