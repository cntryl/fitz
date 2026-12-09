use super::{
    error_response, json_response, list, require_concrete_route_family, AdminFamilyScope, Response,
    Runtime, StatusCode,
};
use crate::api::admin::auth::AdminPrincipal;

type HttpError = Box<Response>;

fn parse_admin_record_limit(uri: &hyper::Uri) -> Result<usize, HttpError> {
    list::parse_admin_record_limit(uri)
        .map_err(|message| Box::new(error_response(StatusCode::BAD_REQUEST, &message)))
}

pub(super) fn stream_inventory(
    uri: &hyper::Uri,
    runtime: &Runtime,
    principal: &AdminPrincipal,
    family_scope: AdminFamilyScope,
) -> Response {
    use crate::domains::stream::admin::StreamInventoryScope;
    use crate::runtime::routing::RouteFamily;

    let family = match require_concrete_route_family(family_scope, uri, principal) {
        Ok(family) => RouteFamily::try_from(family).expect("admin route family is validated"),
        Err(response) => return *response,
    };
    let limit = match parse_admin_record_limit(uri) {
        Ok(limit) => limit,
        Err(response) => return *response,
    };
    let realm = list::parse_optional_string_query_param(uri, "realm");
    let area = list::parse_optional_string_query_param(uri, "area");
    let after = list::parse_optional_string_query_param(uri, "after");
    if [&realm, &area, &after]
        .into_iter()
        .flatten()
        .any(|segment| {
            segment.len() > fitz_core::utils::route_shape::MAX_ROUTE_BYTES
                || segment.contains(['/', '*'])
                || fitz_core::utils::route_shape::contains_control_character(segment)
        })
    {
        return error_response(StatusCode::BAD_REQUEST, "Invalid Stream inventory segment");
    }
    let scope = match (realm.as_deref(), area.as_deref()) {
        (None, None) => StreamInventoryScope::Realms,
        (Some(realm), None) => StreamInventoryScope::Areas { realm },
        (Some(realm), Some(area)) => StreamInventoryScope::Resources { realm, area },
        (None, Some(_)) => return error_response(StatusCode::BAD_REQUEST, "Area requires a realm"),
    };
    match runtime.stream_inventory_page(family, scope, after.as_deref(), limit) {
        Ok(page) => json_response(page),
        Err(error) => error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
    }
}

pub(super) fn kv_inventory(
    uri: &hyper::Uri,
    runtime: &Runtime,
    principal: &AdminPrincipal,
    scope: AdminFamilyScope,
) -> Response {
    let request = (|| {
        let family = require_concrete_route_family(scope, uri, principal)?;
        let realm = list::parse_optional_string_query_param(uri, "realm");
        let area = list::parse_optional_string_query_param(uri, "area");
        let limit = parse_admin_record_limit(uri)?;
        Ok::<_, HttpError>((family, realm, area, limit))
    })();
    let (family, realm, area, limit) = match request {
        Ok(request) => request,
        Err(response) => return *response,
    };
    let after = list::parse_optional_string_query_param(uri, "after");
    if [realm.as_deref(), area.as_deref(), after.as_deref()]
        .into_iter()
        .flatten()
        .any(|part| {
            part.is_empty()
                || part.len() > fitz_core::utils::route_shape::MAX_ROUTE_BYTES
                || part.contains(['/', '*'])
                || fitz_core::utils::route_shape::contains_control_character(part)
        })
    {
        return error_response(StatusCode::BAD_REQUEST, "Invalid KV inventory segment");
    }
    let (realm, area) = match (realm.as_deref(), area.as_deref()) {
        (Some(realm), Some(area)) => (realm, area),
        (None, Some(_)) => return error_response(StatusCode::BAD_REQUEST, "Area requires a realm"),
        (realm, None) => {
            return match runtime.kv_inventory_group_page(family, realm, after.as_deref(), limit) {
                Ok((names, next_after)) => {
                    let entries: Vec<_> = names
                        .into_iter()
                        .map(|name| serde_json::json!({ "resource": name }))
                        .collect();
                    json_response(
                        serde_json::json!({ "entries": entries, "next_after": next_after }),
                    )
                }
                Err(error) => error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
            };
        }
    };
    let (entries, has_more) = match runtime.kv_inventory_metadata_page(
        family,
        realm,
        Some(area),
        after.as_deref().map(|name| (area, name)),
        limit,
    ) {
        Ok(page) => page,
        Err(error) => return error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
    };
    let next_after = if has_more {
        entries.last().map(|entry| entry.resource.clone())
    } else {
        None
    };
    let entries: Vec<_> = entries
        .into_iter()
        .map(|entry| {
            serde_json::json!({
                "resource": entry.resource,
                "estimated_record_count": entry.estimated_record_count,
                "estimated_storage_bytes": entry.estimated_storage_bytes,
                "estimate_complete": entry.estimate_complete,
            })
        })
        .collect();
    json_response(serde_json::json!({ "entries": entries, "next_after": next_after }))
}
