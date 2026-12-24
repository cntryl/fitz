//! The stored trace contexts of the messages in one RESERVE answer.

use super::QueueFamilyState;
use crate::domain::protocol::{
    RECEIVED_RESPONSE_HEADER_BYTES, RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES,
    ROUTED_MESSAGE_WIRE_OVERHEAD_BYTES,
};
use crate::domain::sink::model::{ReserveRequest, ReserveSelector};
use crate::domain::{QueueKey, QueueResponse, ReservedMessage};
use bytes::Bytes;
use fitz_core::protocol::wire3::extensions::TraceContextList;

fn message_bytes(message: &ReservedMessage) -> usize {
    RESERVED_MESSAGE_WIRE_OVERHEAD_BYTES + message.body.len()
}

impl QueueFamilyState {
    /// The `trace_contexts` field for an answer whose messages are reserved
    /// already, so the field only takes the room that they leave.
    pub(in crate::domain::sink) fn reserved_trace_contexts(
        &mut self,
        request: &ReserveRequest,
        response: &QueueResponse,
    ) -> Option<Bytes> {
        let mut list;
        match (&request.selector, response) {
            (ReserveSelector::Queue(key), QueueResponse::Received { messages }) => {
                let core_len = messages.iter().map(message_bytes).sum();
                list = self.new_trace_context_list(core_len);
                self.list_queue_trace_contexts(key, 0, messages.iter(), &mut list);
            }
            (ReserveSelector::Pattern(_), QueueResponse::ReceivedRouted { messages }) => {
                let core_len = messages.iter().map(|routed| {
                    ROUTED_MESSAGE_WIRE_OVERHEAD_BYTES
                        + routed.route.as_str().len()
                        + message_bytes(&routed.message)
                });
                list = self.new_trace_context_list(core_len.sum());
                let mut first_index = 0;
                for same_queue in messages.chunk_by(|left, right| left.route == right.route) {
                    let key = QueueKey::from_route(self.route_family, &same_queue[0].route)?;
                    let messages = same_queue.iter().map(|routed| &routed.message);
                    if !self.list_queue_trace_contexts(&key, first_index, messages, &mut list) {
                        break;
                    }
                    first_index += same_queue.len();
                }
            }
            _ => return None,
        }
        list.finish()
    }

    fn new_trace_context_list(&self, messages_len: usize) -> TraceContextList {
        TraceContextList::new(
            RECEIVED_RESPONSE_HEADER_BYTES + messages_len,
            self.response_payload_limit,
        )
    }

    /// Returns `false` when the answer is full.
    fn list_queue_trace_contexts<'a>(
        &mut self,
        key: &QueueKey,
        first_index: usize,
        messages: impl Iterator<Item = &'a ReservedMessage>,
        list: &mut TraceContextList,
    ) -> bool {
        let messages = (first_index..).zip(messages.map(|message| message.id));
        self.actor_registry
            .get_mut(key)
            .is_none_or(|warm| warm.actor.list_trace_contexts(messages, list))
    }
}
