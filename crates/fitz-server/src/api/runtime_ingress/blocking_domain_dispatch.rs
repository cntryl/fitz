//! Hands domain work that waits for an actor's reply to blocking threads.

use super::domain_frame_dispatcher::DomainFrameDispatcher;
use super::DispatchDomain;
use crate::domains::queue::QUEUE_CLIENT_REPLY_TIMEOUT;
use crate::runtime::router::{DeliveryError, RouteError};
use crate::runtime::routing::RouteFamily;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tracing::warn;

/// Requests of one family that may wait for a thread. Any more are refused.
///
/// Waiting holds no thread, so this leaves room for a burst from a few hundred
/// sessions. It does hold the buffered bytes of its session, which count against
/// the transport budget that all families share.
pub(super) const WAITING_REQUESTS_PER_FAMILY: usize = 256;

/// How long a request waits for a thread before it is refused.
const REQUEST_WAIT: Duration = Duration::from_secs(1);

/// How long a frame that finishes work waits before its session is closed. It
/// matches the grace period a worker has to acknowledge a cancellation.
pub(super) const COMPLETION_WAIT: Duration = Duration::from_secs(5);

/// What a client frame does to the work the broker has outstanding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FrameRole {
    /// Starts work, so it can be refused and sent again.
    Request,
    /// Reports finished work. Refusing it would lose the result, because it
    /// has no reply that could tell its sender.
    Completion,
}

impl FrameRole {
    pub(super) fn of(domain: DispatchDomain, msg_type: u16, payload: &[u8]) -> Self {
        use crate::protocol::rpc_codec::{parse_cancellation_message, RpcCancellationMessage};
        let completes = domain == DispatchDomain::Rpc
            && match msg_type {
                303 => true,
                304 => matches!(
                    parse_cancellation_message(payload),
                    Ok(RpcCancellationMessage::WorkerCleanupAck { .. })
                ),
                _ => false,
            };
        if completes {
            Self::Completion
        } else {
            Self::Request
        }
    }
}

/// The blocking threads of every domain whose sink waits for a reply.
///
/// The domains hold at most 448 of Tokio's 512 threads. Session cleanup and MCP
/// may take 32 each, so when every domain is stalled, other blocking work, such
/// as authentication and admin requests, can have to wait for a thread.
pub(super) struct BlockingHandoffs {
    stream: DomainHandoffs,
    queue: DomainHandoffs,
    rpc: DomainHandoffs,
    notice: DomainHandoffs,
}

impl Default for BlockingHandoffs {
    fn default() -> Self {
        Self {
            // A Stream family commits what is waiting for it as one group, so
            // fewer threads per family would make those groups smaller.
            stream: DomainHandoffs::new(64, 256, REQUEST_WAIT),
            queue: DomainHandoffs::new(1, 64, QUEUE_CLIENT_REPLY_TIMEOUT),
            // An RPC or Notice family works through what its threads have
            // queued before it has to wake up again. With 8 threads it slept
            // so often that a busy machine did half the work.
            rpc: DomainHandoffs::new(32, 64, REQUEST_WAIT),
            notice: DomainHandoffs::new(32, 64, REQUEST_WAIT),
        }
    }
}

/// One domain's threads, shared so that a stalled family cannot take them all.
pub(super) struct DomainHandoffs {
    threads_per_family: usize,
    threads: Arc<Semaphore>,
    request_wait: Duration,
    families: dashmap::DashMap<u32, Arc<FamilyHandoffs>>,
}

pub(super) struct FamilyHandoffs {
    pub(super) waiting: Arc<Semaphore>,
    pub(super) running: Arc<Semaphore>,
}

/// Held until the sink returns, even when nobody waits for the result anymore.
struct HandoffThread {
    _family: OwnedSemaphorePermit,
    _domain: OwnedSemaphorePermit,
}

impl DomainHandoffs {
    fn new(threads_per_family: usize, threads: usize, request_wait: Duration) -> Self {
        Self {
            threads_per_family,
            threads: Arc::new(Semaphore::new(threads)),
            request_wait,
            families: dashmap::DashMap::new(),
        }
    }

    pub(super) fn family(&self, family: RouteFamily) -> Arc<FamilyHandoffs> {
        self.families
            .entry(family.id())
            .or_insert_with(|| {
                Arc::new(FamilyHandoffs {
                    waiting: Arc::new(Semaphore::new(WAITING_REQUESTS_PER_FAMILY)),
                    running: Arc::new(Semaphore::new(self.threads_per_family)),
                })
            })
            .clone()
    }

    /// Wait for a thread, or return `None` when the frame must be refused.
    ///
    /// The family's own limit comes first, so work that waits for a stalled
    /// family holds nothing that another family needs. A session waits for one
    /// frame at a time, which keeps its frames in order and bounds how many
    /// completions can wait.
    async fn thread(
        &self,
        family: RouteFamily,
        role: FrameRole,
        started_at: Instant,
    ) -> Option<HandoffThread> {
        let family = self.family(family);
        let (_waiting, wait) = match role {
            FrameRole::Request => (
                Some(family.waiting.clone().try_acquire_owned().ok()?),
                self.request_wait,
            ),
            FrameRole::Completion => (None, COMPLETION_WAIT),
        };
        tokio::time::timeout_at(started_at + wait, async {
            Some(HandoffThread {
                _family: family.running.clone().acquire_owned().await.ok()?,
                _domain: self.threads.clone().acquire_owned().await.ok()?,
            })
        })
        .await
        .ok()
        .flatten()
    }
}

impl BlockingHandoffs {
    /// Sinks that wait for a family-actor reply must not park a Tokio worker.
    /// Stream, Queue, and RPC always wait; Notice waits for every request
    /// except PUBLISH, which the sink accepts without a reply. Returns `None`
    /// for deliveries that are safe to route inline.
    fn for_delivery(
        &self,
        domain: DispatchDomain,
        envelope: &crate::runtime::Envelope,
    ) -> Option<&DomainHandoffs> {
        match domain {
            DispatchDomain::Notice
                if crate::domains::notice::NoticeDomain::can_accept_without_reply(envelope) =>
            {
                None
            }
            _ => self.of(domain),
        }
    }

    pub(super) fn of(&self, domain: DispatchDomain) -> Option<&DomainHandoffs> {
        match domain {
            DispatchDomain::Stream => Some(&self.stream),
            DispatchDomain::Queue => Some(&self.queue),
            DispatchDomain::Rpc => Some(&self.rpc),
            DispatchDomain::Notice => Some(&self.notice),
            _ => None,
        }
    }
}

impl DomainFrameDispatcher {
    pub(super) async fn route_client_domain(
        &self,
        router: &crate::runtime::Router,
        domain: DispatchDomain,
        role: FrameRole,
        envelope: crate::runtime::Envelope,
        started_at: Instant,
    ) -> Result<(), RouteError> {
        let mut envelope = router.retain_session_work(envelope);
        let Some(handoffs) = self.blocking_handoffs.for_delivery(domain, &envelope) else {
            return router.route_to_domain(domain.as_str(), envelope);
        };

        if domain == DispatchDomain::Queue {
            // The wait for a thread and the wait for the actor share a budget.
            let deadline = (started_at + QUEUE_CLIENT_REPLY_TIMEOUT).into_std();
            let deadline = envelope
                .deadline()
                .map_or(deadline, |earlier| earlier.min(deadline));
            envelope = envelope.with_deadline(deadline);
        }
        let destination = envelope.destination().clone();
        let Some(thread) = handoffs
            .thread(*destination.family(), role, started_at)
            .await
        else {
            return Err(RouteError::DeliveryFailed(
                destination,
                DeliveryError::MailboxFull {
                    capacity: WAITING_REQUESTS_PER_FAMILY,
                    current_len: WAITING_REQUESTS_PER_FAMILY,
                },
            ));
        };

        let blocking_router = self
            .router
            .as_ref()
            .expect("domain dispatch requires an attached router")
            .clone();
        match tokio::task::spawn_blocking(move || {
            let _thread = thread;
            blocking_router.route_to_domain(domain.as_str(), envelope)
        })
        .await
        {
            Ok(result) => result,
            Err(error) => {
                warn!(
                    domain = domain.as_str(),
                    error = %error,
                    "Ingress: blocking dispatch task failed after handoff"
                );
                // Handoff may have enqueued the command; this must not become
                // a retryable pre-enqueue rejection.
                Err(RouteError::DeliveryFailed(
                    destination,
                    DeliveryError::ActorStopped,
                ))
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/queue_handoff_serialization.rs"]
mod tests;
