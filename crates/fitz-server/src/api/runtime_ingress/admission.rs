//! Fair, bounded admission. The receipt, not the waiter, holds the delivery credit.
use super::domain_frame_dispatcher::DomainFrameDispatcher;
use super::DispatchDomain;
use crate::domains::queue::QUEUE_CLIENT_REPLY_TIMEOUT;
use crate::runtime::router::{DeliveryError, RouteError};
use crate::runtime::routing::RouteFamily;
use fitz_core::runtime::reply_wait::{DeliveryReceipt, DeliveryReply};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// Requests of one family that may wait for an admission turn. Any more are refused.
///
/// Waiting holds no thread, so this leaves room for a burst from a few hundred
/// sessions. It does hold the buffered bytes of its session, which count in the
/// transport limit of the family.
pub(super) const WAITING_REQUESTS_PER_FAMILY: usize = 256;

/// How long after its arrival a request may still wait for an admission turn.
/// Requests that arrived together are therefore refused together, and delay what
/// their connection sent after them only once.
const REQUEST_WAIT: Duration = Duration::from_secs(1);

/// How long a frame that finishes work waits before its session is closed. It
/// matches the grace period a worker has to acknowledge a cancellation.
pub(in crate::api) const COMPLETION_WAIT: Duration = Duration::from_secs(5);

/// What a client frame does to the work the broker has outstanding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FrameRole {
    /// Starts work, so it can be refused and sent again.
    Request,
    /// Reports finished work. Refusing it would lose the result, because it
    /// has no reply that could tell its sender.
    Completion,
}

/// Transport arrival uses the monotonic host clock. This keeps all deadline
/// comparisons in the runtime clock, including under virtual time.
pub(super) fn received_on_runtime_clock(received_at: std::time::Instant) -> Instant {
    let queued = received_at.elapsed();
    #[cfg(all(feature = "test-support", feature = "benchkit"))]
    fitz_stream::testkit::persistence::CommitProbe::observe_admission(queued);
    Instant::now() - queued
}

impl FrameRole {
    pub(super) fn of(domain: DispatchDomain, msg_type: u16, payload: &[u8]) -> Self {
        let completes =
            domain == DispatchDomain::Rpc && crate::api::session::rpc_completion(msg_type, payload);
        if completes {
            Self::Completion
        } else {
            Self::Request
        }
    }
}

pub(super) struct Admissions {
    stream: DomainAdmissions,
    queue: DomainAdmissions,
    rpc: DomainAdmissions,
    notice: DomainAdmissions,
}

impl Default for Admissions {
    fn default() -> Self {
        Self {
            stream: DomainAdmissions::new(256, REQUEST_WAIT),
            queue: DomainAdmissions::new(64, QUEUE_CLIENT_REPLY_TIMEOUT),
            rpc: DomainAdmissions::new(256, REQUEST_WAIT),
            notice: DomainAdmissions::new(256, REQUEST_WAIT),
        }
    }
}

pub(super) struct DomainAdmissions {
    capacity: usize,
    request_wait: Duration,
    families: dashmap::DashMap<u32, Arc<FamilyAdmissions>>,
}

pub(super) struct FamilyAdmissions {
    pub(super) waiting: Arc<Semaphore>,
    pub(super) running: Arc<Semaphore>,
    pub(super) completions: Arc<Semaphore>,
}

impl DomainAdmissions {
    fn new(capacity: usize, request_wait: Duration) -> Self {
        Self {
            capacity,
            request_wait,
            families: dashmap::DashMap::new(),
        }
    }
    pub(super) fn family(&self, family: RouteFamily) -> Arc<FamilyAdmissions> {
        self.families
            .entry(family.id())
            .or_insert_with(|| {
                Arc::new(FamilyAdmissions {
                    waiting: Arc::new(Semaphore::new(WAITING_REQUESTS_PER_FAMILY)),
                    running: Arc::new(Semaphore::new(self.capacity)),
                    completions: Arc::new(Semaphore::new(64)),
                })
            })
            .clone()
    }

    // Tokio semaphores hand each released permit to the oldest waiter. The
    // connection decoder offers at most one request at a time, including retries.
    async fn acquire(
        &self,
        family: RouteFamily,
        role: FrameRole,
        received: Instant,
    ) -> Option<OwnedSemaphorePermit> {
        let family = self.family(family);
        let (_waiting, places, wait) = match role {
            FrameRole::Request => (
                Some(family.waiting.clone().try_acquire_owned().ok()?),
                &family.running,
                self.request_wait,
            ),
            FrameRole::Completion => (None, &family.completions, COMPLETION_WAIT),
        };
        // A free place is given even when the time is up. Nobody waits for it.
        tokio::time::timeout_at(received + wait, places.clone().acquire_owned())
            .await
            .ok()?
            .ok()
    }
}

impl Admissions {
    pub(super) fn of(&self, domain: DispatchDomain) -> Option<&DomainAdmissions> {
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
        received: Instant,
    ) -> Result<(), RouteError> {
        let mut envelope = router.retain_session_work(envelope);
        let destination = envelope.destination().clone();
        let refused = || {
            let full = DeliveryError::MailboxFull {
                capacity: WAITING_REQUESTS_PER_FAMILY,
                current_len: WAITING_REQUESTS_PER_FAMILY,
            };
            RouteError::DeliveryFailed(destination.clone(), full)
        };
        if domain == DispatchDomain::Queue {
            // Its client does not wait for an answer after this.
            let deadline = received + QUEUE_CLIENT_REPLY_TIMEOUT;
            if Instant::now() >= deadline {
                return Err(refused());
            }
            let deadline = deadline.into_std();
            let deadline = envelope
                .deadline()
                .map_or(deadline, |earlier| earlier.min(deadline));
            envelope = envelope.with_deadline(deadline);
        }
        let credit = if let Some(domain) = self.admissions.of(domain) {
            let permit = domain
                .acquire(*destination.family(), role, received)
                .await
                .ok_or_else(refused)?;
            Some(permit)
        } else {
            None
        };
        let extra = crate::api::session::extra_credit();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let reply = DeliveryReply::new(move |outcome| {
            drop((credit, extra));
            let _ = tx.send(outcome);
        });
        let receipt = router.admit_to_domain(domain.as_str(), envelope, reply)?;
        crate::api::session::admitted();
        let DeliveryReceipt::Pending(wait) = receipt else {
            return Ok(());
        };
        let outcome = match tokio::time::timeout(wait, rx).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => Err(DeliveryError::ActorStopped),
            Err(_) => Err(DeliveryError::Timeout),
        };
        outcome.map_err(|error| {
            let error = match error {
                DeliveryError::HighLaneFull { .. } | DeliveryError::MailboxFull { .. } => {
                    DeliveryError::Timeout
                }
                other => other,
            };
            RouteError::DeliveryFailed(destination, error)
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl super::RuntimeIngress {
    /// Model a domain that is refusing admission. All requests stay on the
    /// transport side of the mailbox, retaining their original byte charges.
    pub(crate) fn hold_admission(
        &self,
        name: &str,
        families: &[u32],
    ) -> Result<Vec<OwnedSemaphorePermit>, String> {
        let domain = DispatchDomain::from_scheme(name)
            .and_then(|domain| self.dispatcher.admissions.of(domain))
            .ok_or_else(|| format!("no admission window for {name}"))?;
        let capacity = u32::try_from(domain.capacity).map_err(|err| err.to_string())?;
        families
            .iter()
            .map(|id| {
                domain
                    .family(RouteFamily::new(*id))
                    .running
                    .clone()
                    .try_acquire_many_owned(capacity)
                    .map_err(|err| err.to_string())
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "tests/queue_handoff_serialization.rs"]
mod tests;
