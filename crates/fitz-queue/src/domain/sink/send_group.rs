//! ENQUEUE requests that wait together share a storage transaction per queue.
//!
//! The family holds a request back only while another one waits behind it, and
//! runs all held ones before it does anything else. Until then, they have
//! changed nothing. Requests therefore still take effect in order of arrival.

use super::delivery::QueueOpKind;
use super::model::{QueueAdmissionSlot, QueueDomainCommand, QueueFamilyRuntime, QueueFamilyState};
use crate::domain::actor::enqueue::QueueSend;
use crate::domain::protocol::QueueMessage;
use crate::domain::{QueueClientFrame, QueueClientRequest, QueueKey, QueueResponse};
use fitz_core::runtime::reply_wait::DeliveryReply;
use fitz_core::runtime::{ClientFrameMeta, DeliveryError, Envelope, FamilyActorIngress};
use std::collections::VecDeque;
use std::time::Instant;

const MAX_GROUP_SENDS: usize = 64;
/// A group is not held open for more bodies than this.
const MAX_GROUP_BYTES: usize = 1024 * 1024;

struct HeldSend {
    envelope: Envelope,
    reply: DeliveryReply,
    admission: Option<QueueAdmissionSlot>,
}

pub(super) struct HeldSends {
    ingress: FamilyActorIngress<QueueDomainCommand>,
    sends: Vec<HeldSend>,
    bytes: usize,
}

impl HeldSends {
    pub(super) fn new(ingress: FamilyActorIngress<QueueDomainCommand>) -> Self {
        Self {
            ingress,
            sends: Vec::new(),
            bytes: 0,
        }
    }
}

/// The length of the body, if `envelope` is an ENQUEUE request.
fn send_body_len(envelope: &Envelope) -> Option<usize> {
    #[cfg(test)]
    if let Some(frame) = envelope.payload::<crate::wire::frame_context::FrameContext>() {
        let is_send = frame.msg_type.as_u16() == crate::wire::queue_codec::msg_type::ENQUEUE;
        return is_send.then_some(frame.payload.len());
    }
    match &envelope.payload::<QueueClientRequest>()?.frame {
        Ok(QueueClientFrame::Op(QueueMessage::Send { body, .. })) => Some(body.len()),
        _ => None,
    }
}

impl QueueFamilyRuntime {
    /// Gives back a command that is no ENQUEUE request.
    pub(super) fn hold_send(&mut self, msg: QueueDomainCommand) -> Option<QueueDomainCommand> {
        let QueueDomainCommand::Deliver(envelope, reply, admission) = msg else {
            return Some(msg);
        };
        let Some(body_len) = send_body_len(&envelope) else {
            return Some(QueueDomainCommand::Deliver(envelope, reply, admission));
        };
        let send = HeldSend {
            envelope,
            reply,
            admission,
        };
        self.held.sends.push(send);
        self.held.bytes = self.held.bytes.saturating_add(body_len);
        if self.held.sends.len() >= MAX_GROUP_SENDS
            || self.held.bytes >= MAX_GROUP_BYTES
            || self.held.ingress.queued_len(self.core.route_family) == 0
        {
            self.run_held_sends();
        }
        None
    }

    pub(super) fn run_held_sends(&mut self) {
        let sends = std::mem::take(&mut self.held.sends);
        self.held.bytes = 0;
        if sends.is_empty() {
            return;
        }
        let started_at = Instant::now();
        let outcomes = match sends.as_slice() {
            [send] => vec![self.core.deliver_envelope(&send.envelope)],
            sends => self.core.deliver_sends(sends),
        };
        super::model::record_service_sample(
            &self.core.delivery_service_us,
            started_at,
            sends.len(),
        );
        self.core.publish_live_counts();
        for (send, outcome) in sends.into_iter().zip(outcomes) {
            send.reply.send(outcome);
            // The work is done, whether or not the caller still waits.
            drop(send.admission);
        }
    }
}

/// An accepted request of a group.
struct GroupedSend<'a> {
    envelope: &'a Envelope,
    meta: ClientFrameMeta,
    request_started: Option<Instant>,
    response: Option<QueueResponse>,
}

impl QueueFamilyState {
    fn deliver_sends(&mut self, sends: &[HeldSend]) -> Vec<Result<(), DeliveryError>> {
        let mut outcomes = Vec::with_capacity(sends.len());
        let mut requests = VecDeque::with_capacity(sends.len());
        let mut queues: Vec<(QueueKey, Vec<usize>, Vec<QueueSend>)> = Vec::new();
        for HeldSend { envelope, .. } in sends {
            let _operation = envelope.enter_operation();
            let accepted = self.accept_request(envelope);
            outcomes.push(accepted.as_ref().map(|_| ()).map_err(Clone::clone));
            let Ok(Some((meta, request_started, frame))) = accepted else {
                continue;
            };
            let response = match Self::grouped_send(envelope, &meta, frame) {
                Ok((key, send)) => {
                    let index = requests.len();
                    match queues.iter_mut().find(|(queue, ..)| *queue == key) {
                        Some((_, indices, sends)) => {
                            indices.push(index);
                            sends.push(send);
                        }
                        None => queues.push((key, vec![index], vec![send])),
                    }
                    None
                }
                Err(response) => Some(response),
            };
            requests.push_back(GroupedSend {
                envelope,
                meta,
                request_started,
                response,
            });
        }

        let mut answered = 0;
        for (key, indices, sends) in queues {
            // Storage work of the group belongs to its first request.
            let _operation = requests[indices[0] - answered].envelope.enter_operation();
            let responses = self
                .try_with_actor(&key, |actor| actor.handle_sends(&sends))
                .unwrap_or_else(|response| vec![response; sends.len()]);
            for (index, response) in indices.into_iter().zip(responses) {
                requests[index - answered].response = Some(response);
            }
            self.mark_admin_snapshot_dirty();
            self.announce_arrivals();
            answered += self.answer_in_order(&mut requests);
        }
        self.answer_in_order(&mut requests);
        self.settle_arrivals(Instant::now());
        self.unload_surplus_empty_actors();
        outcomes
    }

    fn grouped_send(
        envelope: &Envelope,
        meta: &ClientFrameMeta,
        frame: QueueClientFrame,
    ) -> Result<(QueueKey, QueueSend), QueueResponse> {
        let QueueClientFrame::Op(QueueMessage::Send {
            family_id,
            route,
            body,
            delay_seconds,
            ttl_hours,
        }) = frame
        else {
            unreachable!("only ENQUEUE requests are held");
        };
        if family_id != meta.route_family {
            return Err(QueueResponse::BadRequest {
                reason: "route family mismatch".to_string(),
            });
        }
        let send = QueueSend {
            body,
            delay_seconds,
            ttl_hours,
            trace_context: envelope.trace_context().cloned(),
        };
        Ok((Self::queue_key_for_route(family_id, &route)?, send))
    }

    /// Answer up to the first request that still has no response, because a
    /// client may rely on the order of its answers. Returns how many it were.
    fn answer_in_order(&mut self, requests: &mut VecDeque<GroupedSend<'_>>) -> usize {
        let mut answered = 0;
        while let Some(response) = requests.front_mut().and_then(|first| first.response.take()) {
            let request = requests.pop_front().expect("the first request");
            self.route_queue_response(request.envelope, request.meta, &response);
            self.record_operation_metrics(request.request_started, &response, QueueOpKind::Send);
            answered += 1;
        }
        answered
    }
}
