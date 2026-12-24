//! Resource/area/realm/global read execution, cursor integrity, and the
//! per-family actor lookup reads are executed against.

use super::model::{StreamFamilyState, StreamReadExecution, StreamResourceScope};
use crate::domain::protocol::ReadResponse;
use crate::domain::StreamActor;
use fitz_core::runtime::routing::{route_triplet, Route, RouteFamily};

mod read_finalization;
mod wire_encoding;

use read_finalization::apply_global_snapshot_boundary;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadScope {
    Resource,
    Area,
    Realm,
    Global,
}

/// METADATA pattern-head scope byte for `stream://{realm}/{area}/*`.
const PATTERN_HEAD_AREA: u8 = 1;
/// METADATA pattern-head scope byte for `stream://{realm}/*/*` and `stream://{realm}/**`.
const PATTERN_HEAD_REALM: u8 = 2;

impl StreamFamilyState {
    /// Run one slice. Returns whether another one can make progress. After a
    /// failure the next tick retries, so a bad bucket costs one attempt a tick.
    pub(in crate::domain::sink) fn run_maintenance_slice(&mut self, family: u64) -> bool {
        let mut more = self.stream_store.has_pending_maintenance(family);
        if more {
            match self.stream_store.run_maintenance_classified(family) {
                Ok((result, crate::domain::store::StreamMaintenanceKind::Regular))
                    if result.buckets_compacted > 0 =>
                {
                    self.mark_committed_admin_snapshot_dirty();
                }
                Ok(_) => {}
                Err(error) => {
                    more = false;
                    tracing::warn!(
                        domain = "stream",
                        family,
                        error,
                        "Stream maintenance slice failed; queued work will be retried"
                    );
                }
            }
        }
        // Observe after maintenance: a delayed DROP may apply while the slice
        // runs, including a deletion that leaves no payloads to reclaim.
        match self.stream_store.drop_revision(family) {
            Ok(revision) if self.observability.observe_drop_revision(revision) => {
                self.mark_committed_admin_snapshot_dirty();
            }
            Ok(_) => {}
            Err(error) => {
                tracing::warn!(
                    domain = "stream",
                    family,
                    error,
                    "Stream DROP observation failed; next maintenance tick will retry"
                );
            }
        }
        more && self.stream_store.has_pending_maintenance(family)
    }

    fn cursor_integrity_token(
        &mut self,
        selector_fingerprint: u64,
        captured_watermark: u64,
        next_offset: u64,
    ) -> u64 {
        use hmac::{Hmac, KeyInit, Mac};

        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(self.cursor_integrity_key.as_ref())
            .expect("Stream cursor HMAC key has a valid fixed length");
        mac.update(&[1]);
        mac.update(&selector_fingerprint.to_le_bytes());
        mac.update(&captured_watermark.to_le_bytes());
        mac.update(&next_offset.to_le_bytes());
        let bytes = mac.finalize().into_bytes();
        u64::from_le_bytes(
            bytes[..8]
                .try_into()
                .expect("HMAC-SHA256 output is 32 bytes"),
        )
    }

    pub(in crate::domain::sink) fn actor_key_for_route(
        family_id: RouteFamily,
        route: &Route,
    ) -> Result<StreamResourceScope, String> {
        let parts =
            route_triplet(route.as_str()).ok_or_else(|| "invalid stream route".to_string())?;
        if parts.realm.is_empty()
            || parts.area.is_empty()
            || parts.resource.is_empty()
            || parts.realm.contains('*')
            || parts.area.contains('*')
            || parts.resource.contains('*')
        {
            return Err("stream append routes require concrete realm/area/resource".to_string());
        }
        if parts.area == crate::domain::INTERNAL_REALM_SEGMENT {
            return Err(format!(
                "area '{}' is reserved for internal broker use",
                crate::domain::INTERNAL_REALM_SEGMENT
            ));
        }
        if parts.resource == crate::domain::INTERNAL_AREA_SEGMENT {
            return Err(format!(
                "resource '{}' is reserved for internal broker use",
                crate::domain::INTERNAL_AREA_SEGMENT
            ));
        }
        Ok(StreamResourceScope {
            family: family_id,
            realm: parts.realm.to_string(),
            area: parts.area.to_string(),
            resource: parts.resource.to_string(),
        })
    }

    pub(in crate::domain::sink) fn get_or_create_actor(
        &mut self,
        key: &StreamResourceScope,
    ) -> Result<&mut StreamActor, String> {
        use std::collections::hash_map::Entry;

        match self.actors.entry(key.clone()) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let actor = StreamActor::new(
                    key.family,
                    key.realm.clone(),
                    key.area.clone(),
                    key.resource.clone(),
                    self.stream_store.clone(),
                )?;
                Ok(entry.insert(actor))
            }
        }
    }

    fn with_read_actor<T>(
        &mut self,
        key: &StreamResourceScope,
        read: impl FnOnce(&StreamActor) -> Result<T, String>,
    ) -> Result<T, String> {
        let actor = self.get_or_create_actor(key)?;
        let result = read(actor);
        let idle = !actor.has_active_session();
        if idle {
            self.actors.remove(key);
        }
        result
    }

    fn empty_global_read_cursor(
        &mut self,
        request: &StreamReadExecution<'_>,
        selector_fingerprint: u64,
        captured_watermark: u64,
    ) -> crate::domain::protocol::ReadCursor {
        crate::domain::protocol::ReadCursor {
            last_resource_offset: 0,
            last_area_offset: None,
            last_realm_offset: None,
            last_global_offset: None,
            has_more: request.from_offset < captured_watermark,
            cursor_fingerprint: Some(self.cursor_integrity_token(
                selector_fingerprint,
                captured_watermark,
                request.from_offset,
            )),
            captured_watermark: Some(captured_watermark),
        }
    }

    fn execute_read_plan(
        &mut self,
        scope: ReadScope,
        route_realm: Option<&str>,
        route_area: Option<&str>,
        route_filter_area: Option<&str>,
        route_filter_resource: Option<&str>,
        request: &StreamReadExecution<'_>,
    ) -> Result<ReadResponse, String> {
        let (items, cursor) = match scope {
            ReadScope::Realm => {
                let realm = route_realm.ok_or_else(|| "invalid stream route".to_string())?;
                if let Some(resource) = route_filter_resource {
                    self.stream_store.read_realm_resource_posting(
                        &crate::domain::store::ReadRealmPostingParams {
                            family: request.family_id.as_u64(),
                            realm,
                            resource,
                            from_offset: request.from_offset,
                            limit: request.limit,
                            max_bytes: request.max_bytes,
                        },
                        request.filter,
                    )?
                } else {
                    self.stream_store.read_realm_with_filter(
                        request.family_id.as_u64(),
                        realm,
                        request.from_offset,
                        request.limit,
                        request.max_bytes,
                        request.filter,
                    )?
                }
            }
            ReadScope::Area => {
                let realm = route_realm.ok_or_else(|| "invalid stream route".to_string())?;
                let area = route_area.ok_or_else(|| "invalid stream route".to_string())?;
                self.stream_store.read_area_with_filter(
                    &crate::domain::store::ReadAreaParams {
                        family: request.family_id.as_u64(),
                        realm,
                        area,
                        from_offset: request.from_offset,
                        limit: request.limit,
                        max_bytes: request.max_bytes,
                    },
                    request.filter,
                )?
            }
            ReadScope::Resource => {
                let key = Self::actor_key_for_route(request.family_id, request.route)?;
                let response = self.with_read_actor(&key, |actor| {
                    actor.read_with_filter(
                        request.from_offset,
                        request.limit,
                        request.max_bytes,
                        request.filter,
                    )
                })?;
                (response.items, response.cursor)
            }
            ReadScope::Global => self.stream_store.read_global_posting(
                &crate::domain::store::ReadGlobalPostingParams {
                    family: request.family_id.as_u64(),
                    from_offset: request.from_offset,
                    limit: request.limit,
                    max_bytes: request.max_bytes,
                    area: route_filter_area,
                    resource: route_filter_resource,
                },
                request.filter,
            )?,
        };
        Ok(ReadResponse { items, cursor })
    }

    fn finalize_read_response(
        &mut self,
        request: &StreamReadExecution<'_>,
        selector_fingerprint: u64,
        captured_watermark: u64,
        mut response: ReadResponse,
    ) -> ReadResponse {
        apply_global_snapshot_boundary(request.from_offset, captured_watermark, &mut response);
        let next_offset = response
            .cursor
            .last_global_offset
            .map_or(request.from_offset, |offset| offset.saturating_add(1));
        response.cursor.cursor_fingerprint = Some(self.cursor_integrity_token(
            selector_fingerprint,
            captured_watermark,
            next_offset,
        ));
        response.cursor.captured_watermark = Some(captured_watermark);
        response
    }

    pub(in crate::domain::sink) fn encode_read_response_data(
        &mut self,
        request: StreamReadExecution<'_>,
    ) -> Result<Vec<u8>, String> {
        use crate::domain::route_grammar::StreamRouteShape;

        let shape =
            crate::domain::route_grammar::classify_stream_route_shape(request.route.as_str())?;
        let (scope, realm, area, area_filter, resource_filter) = match &shape {
            StreamRouteShape::Resource { realm, area, .. } => {
                (ReadScope::Resource, Some(*realm), Some(*area), None, None)
            }
            StreamRouteShape::Area { realm, area } => {
                (ReadScope::Area, Some(*realm), Some(*area), None, None)
            }
            StreamRouteShape::Realm { realm } => (ReadScope::Realm, Some(*realm), None, None, None),
            StreamRouteShape::RealmFilterResource { realm, resource } => {
                (ReadScope::Realm, Some(*realm), None, None, Some(*resource))
            }
            StreamRouteShape::Global => (ReadScope::Global, None, None, None, None),
            StreamRouteShape::GlobalFilterArea { area } => {
                (ReadScope::Global, None, None, Some(*area), None)
            }
            StreamRouteShape::GlobalFilterResource { resource } => {
                (ReadScope::Global, None, None, None, Some(*resource))
            }
            StreamRouteShape::GlobalFilterAreaResource { area, resource } => {
                (ReadScope::Global, None, None, Some(*area), Some(*resource))
            }
        };
        if scope != ReadScope::Global {
            if request.cursor_fingerprint.is_some() || request.captured_watermark.is_some() {
                return Err(
                    "ERR_CURSOR_UNSUPPORTED: snapshot cursors require a global stream selector"
                        .to_string(),
                );
            }
            let response =
                self.execute_read_plan(scope, realm, area, area_filter, resource_filter, &request)?;
            return Ok(Self::encode_stream_read_data(
                &response.items,
                &response.cursor,
                false,
            ));
        }

        let selector_fingerprint = crate::domain::route_grammar::cursor_fingerprint(
            request.family_id,
            &shape,
            request.filter,
        );
        let current_frontier = self
            .stream_store
            .get_global_watermark(request.family_id.as_u64())?;
        let captured_watermark = request.captured_watermark.unwrap_or(current_frontier);
        if captured_watermark > current_frontier {
            return Err(
                "ERR_CURSOR_WATERMARK_INVALID: captured watermark is ahead of the visible frontier"
                    .to_string(),
            );
        }
        let is_continuation =
            request.cursor_fingerprint.is_some() || request.captured_watermark.is_some();
        let expected_token = self.cursor_integrity_token(
            selector_fingerprint,
            captured_watermark,
            request.from_offset,
        );
        if is_continuation && request.cursor_fingerprint != Some(expected_token) {
            return Err(
                "ERR_CURSOR_SELECTOR_MISMATCH: cursor was issued for a different stream route \
                 family, selector, filter, snapshot, or position"
                    .to_string(),
            );
        }
        if request.limit == 0 {
            let cursor =
                self.empty_global_read_cursor(&request, selector_fingerprint, captured_watermark);
            return Ok(Self::encode_stream_read_data(&[], &cursor, true));
        }
        let response =
            self.execute_read_plan(scope, realm, area, area_filter, resource_filter, &request)?;
        let response = self.finalize_read_response(
            &request,
            selector_fingerprint,
            captured_watermark,
            response,
        );
        Ok(Self::encode_stream_read_data(
            &response.items,
            &response.cursor,
            true,
        ))
    }

    pub(in crate::domain::sink) fn encode_last_response_data(
        &mut self,
        family_id: RouteFamily,
        route: &Route,
    ) -> Result<Vec<u8>, String> {
        let parts =
            route_triplet(route.as_str()).ok_or_else(|| "invalid stream route".to_string())?;
        if parts.area == "*" || parts.resource == "*" {
            return Ok(Vec::new());
        }
        let key = Self::actor_key_for_route(family_id, route)?;
        self.with_read_actor(&key, |actor| {
            Ok(actor
                .last()?
                .record
                .as_ref()
                .map_or_default(Self::encode_stream_last_data))
        })
    }

    pub(in crate::domain::sink) fn encode_metadata_response_data(
        &mut self,
        family_id: RouteFamily,
        route: &Route,
    ) -> Result<Vec<u8>, String> {
        use crate::domain::route_grammar::{classify_stream_route_shape, StreamRouteShape};

        let family = family_id.as_u64();
        let head = match classify_stream_route_shape(route.as_str()) {
            Ok(StreamRouteShape::Resource { .. }) => None,
            Ok(StreamRouteShape::Area { realm, area }) => Some((
                PATTERN_HEAD_AREA,
                self.stream_store.area_visible_end(family, realm, area)?,
            )),
            Ok(StreamRouteShape::Realm { realm }) => Some((
                PATTERN_HEAD_REALM,
                self.stream_store.realm_visible_end(family, realm)?,
            )),
            _ => return Err(crate::domain::protocol::ERR_METADATA_ROUTE_SHAPE.to_string()),
        };
        if let Some((scope, next_offset)) = head {
            let mut encoder = fitz_core::protocol::payload_codec::PayloadEncoder::new();
            encoder.put_u8(scope);
            encoder.put_u64(next_offset);
            return Ok(encoder.finish());
        }
        let key = Self::actor_key_for_route(family_id, route)?;
        self.with_read_actor(&key, |actor| {
            Ok(Self::encode_stream_metadata_data(
                &actor.metadata()?.metadata,
            ))
        })
    }
}
