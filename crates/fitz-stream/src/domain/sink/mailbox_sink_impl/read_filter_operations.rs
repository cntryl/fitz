use super::{Envelope, StreamClientResponseBody, StreamFamilyState};
use crate::domain::protocol::StreamReadFilterRequest;
use fitz_core::runtime::ClientFrameMeta;

impl StreamFamilyState {
    pub(super) fn handle_read_filter_request(
        &mut self,
        envelope: &Envelope,
        meta: ClientFrameMeta,
        request_started: Option<std::time::Instant>,
        request: StreamReadFilterRequest,
        resuming: bool,
    ) {
        match request {
            StreamReadFilterRequest::Register(encoding) => {
                let (response, rollback) =
                    match self.read_filters.register(meta.session_id, &encoding) {
                        Ok(registration) => (
                            StreamClientResponseBody::Ok {
                                session_id: None,
                                data: registration.handle.to_vec(),
                            },
                            registration.inserted.then_some(registration.handle),
                        ),
                        Err(error) => (StreamClientResponseBody::Error(error), None),
                    };
                let delivered =
                    self.route_stream_response(envelope, meta, &response, request_started);
                if let Some(handle) = rollback.filter(|_| !delivered) {
                    self.read_filters.release(meta.session_id, handle);
                }
            }
            StreamReadFilterRequest::Release(handle) => {
                self.read_filters.release(meta.session_id, handle);
                let response = StreamClientResponseBody::Ok {
                    session_id: None,
                    data: Vec::new(),
                };
                self.route_stream_response(envelope, meta, &response, request_started);
            }
            StreamReadFilterRequest::Read {
                route,
                from_offset,
                limit,
                max_bytes,
                handle,
                cursor_fingerprint,
                captured_watermark,
            } => {
                let shape =
                    match crate::domain::route_grammar::classify_stream_route_shape(route.as_str())
                    {
                        Ok(shape) => shape,
                        Err(error) => {
                            let response = StreamFamilyState::stream_error_response(error);
                            self.route_stream_response(envelope, meta, &response, request_started);
                            return;
                        }
                    };
                let (filter, selector_fingerprint) = match self.read_filters.get(
                    meta.session_id,
                    handle,
                    meta.route_family,
                    route.as_str(),
                    resuming,
                    &shape,
                ) {
                    Ok(resolved) => resolved,
                    Err(error) => {
                        let response = StreamClientResponseBody::Error(error);
                        self.route_stream_response(envelope, meta, &response, request_started);
                        return;
                    }
                };
                self.handle_read_operation(
                    envelope,
                    meta,
                    request_started,
                    super::super::model::StreamReadExecution {
                        family_id: meta.route_family,
                        route: &route,
                        from_offset,
                        limit,
                        max_bytes,
                        cursor_fingerprint,
                        captured_watermark,
                        filter: Some(crate::domain::prepared_filter::ReadPredicate::Registered(
                            &filter,
                        )),
                        selector_fingerprint,
                    },
                );
            }
        }
    }
}
