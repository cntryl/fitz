use super::super::{
    kv_byte_value, troubleshooting, AdminStreamReadRequest, ResourcePath, Response, RouteFamily,
    Runtime, StreamAdminRecord, StreamRecordsResponse,
};

pub(super) fn stream_read_item_to_admin_record(
    route_family: u64,
    path: &ResourcePath<'_>,
    item: crate::domains::stream::protocol::StreamReadItem,
) -> Option<StreamAdminRecord> {
    match item {
        crate::domains::stream::protocol::StreamReadItem::Event(record) => {
            Some(StreamAdminRecord {
                route_family,
                realm: path.realm.to_string(),
                area: path.area.to_string(),
                resource: path.resource.to_string(),
                resource_offset: record.resource_offset,
                area_offset: record.area_offset,
                realm_offset: record.realm_offset,
                created_at_ms: record.created_at,
                body: kv_byte_value(record.body.as_ref()),
                metadata: record.metadata.as_deref().map(kv_byte_value),
            })
        }
        crate::domains::stream::protocol::StreamReadItem::Filtered { .. }
        | crate::domains::stream::protocol::StreamReadItem::FilteredRange { .. } => None,
    }
}

/// Returns committed stream records for a specific resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
///
/// # Panics
///
/// Panics if called without prior HTTP-boundary validation of `family`.
pub fn stream_records_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: u64,
    from_offset: u64,
    limit: usize,
    discriminator: Option<&str>,
) -> Response {
    match runtime.stream_read_resource_records(&AdminStreamReadRequest {
        family: RouteFamily::try_from(family)
            .expect("admin route family is validated at the HTTP boundary"),
        realm: path.realm,
        area: path.area,
        resource: path.resource,
        from_offset,
        limit: u64::try_from(limit).unwrap_or(u64::MAX),
        discriminator: discriminator.map(ToOwned::to_owned),
    }) {
        Ok((items, cursor)) => {
            let records = items
                .into_iter()
                .filter_map(|item| stream_read_item_to_admin_record(family, path, item))
                .collect();
            crate::api::admin::json_response(StreamRecordsResponse {
                route_family: family,
                realm: Some(path.realm.to_string()),
                area: Some(path.area.to_string()),
                resource: Some(path.resource.to_string()),
                from_offset,
                limit,
                has_more: cursor.has_more,
                // Filtered records count toward the limit, so a page can be
                // empty and still have more. Only a page that stopped early
                // has a last examined offset to continue from.
                next_cursor: cursor
                    .has_more
                    .then(|| cursor.last_resource_offset.saturating_add(1).to_string()),
                records,
            })
        }
        Err(error) => {
            crate::api::admin::error_response(hyper::StatusCode::SERVICE_UNAVAILABLE, &error)
        }
    }
}

/// Returns recent stream timeline events for the given resource.
///
/// # Errors
///
/// Propagates JSON response construction failures from the admin HTTP layer.
#[must_use]
pub fn stream_events_for_resource(
    runtime: &Runtime,
    path: &ResourcePath<'_>,
    family: Option<u64>,
    limit: usize,
) -> Response {
    match super::super::detail_views::scoped_stream_resource(runtime, path, family) {
        Ok(stream) => crate::api::admin::json_response(troubleshooting::stream_resource_timeline(
            stream.as_slice(),
            path,
            limit,
        )),
        Err(error) => {
            crate::api::admin::error_response(hyper::StatusCode::SERVICE_UNAVAILABLE, &error)
        }
    }
}
