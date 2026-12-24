//! Client requests that the domain has received but not served yet.
//!
//! Maintenance, restores and the requests of other sessions run before such a
//! request. They must not take its transaction for an idle one.

use crate::domain::KvClientRequest;
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::runtime::Envelope;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

/// Arrival times of waiting requests by session, for each route family.
pub(super) struct KvWaitingRequests(HashMap<RouteFamily, Mutex<ArrivalsBySession>>);

type ArrivalsBySession = HashMap<u64, VecDeque<Instant>>;

/// One waiting request. Dropping it means that the request has been served, or
/// never will be.
pub(super) struct KvWaitingRequest {
    requests: Arc<KvWaitingRequests>,
    family: RouteFamily,
    session_id: u64,
    received_at: Instant,
}

impl KvWaitingRequests {
    pub(super) fn new(families: &[RouteFamily]) -> Self {
        let families = families.iter();
        Self(families.map(|family| (*family, Mutex::default())).collect())
    }

    /// Count a client request as waiting until the returned value is dropped.
    /// Call this before the request enters the family's mailbox.
    pub(super) fn add(
        self: &Arc<Self>,
        family: RouteFamily,
        envelope: &Envelope,
    ) -> Option<KvWaitingRequest> {
        let (session_id, received_at) = arrival(envelope)?;
        let mut sessions = self.0.get(&family)?.lock();
        let waiting = sessions.entry(session_id).or_default();
        waiting.push_back(received_at);
        Some(KvWaitingRequest {
            requests: self.clone(),
            family,
            session_id,
            received_at,
        })
    }

    /// When the oldest waiting request of a session arrived.
    pub(super) fn since(&self, family: RouteFamily, session_id: u64) -> Option<Instant> {
        let sessions = self.0.get(&family)?.lock();
        sessions.get(&session_id)?.iter().min().copied()
    }
}

impl Drop for KvWaitingRequest {
    fn drop(&mut self) {
        let Some(sessions) = self.requests.0.get(&self.family) else {
            return;
        };
        let mut sessions = sessions.lock();
        let Some(waiting) = sessions.get_mut(&self.session_id) else {
            return;
        };
        // Requests are served in order, so this is nearly always the first one.
        if let Some(index) = waiting.iter().position(|at| *at == self.received_at) {
            waiting.remove(index);
        }
        if waiting.is_empty() {
            sessions.remove(&self.session_id);
        }
    }
}

fn arrival(envelope: &Envelope) -> Option<(u64, Instant)> {
    if let Some(request) = envelope.payload::<KvClientRequest>() {
        return Some((request.meta.session_id, request.received_at));
    }
    #[cfg(test)]
    if let Some(frame) = envelope.payload::<crate::wire::frame_context::FrameContext>() {
        return Some((frame.session_id, envelope.queued_at()?));
    }
    None
}
