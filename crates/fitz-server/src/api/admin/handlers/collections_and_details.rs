use super::auth_and_mutations::{
    auth_error_response, no_content_response, require_admin, require_same_origin,
};
use super::{
    auth, list, AdminFeaturesResponse, Infallible, Response, Runtime, SessionResponse, StatusCode,
};
use std::sync::Arc;

pub(super) fn handle_realms_collection(
    scheme: &str,
    runtime: &Arc<Runtime>,
    family: Option<u64>,
    page: Option<&list::NamePage>,
) -> Response {
    if scheme == "notice" {
        if let Some(response) = list::failed_notice_family_response(runtime, family) {
            return response;
        }
    }
    if scheme == "queue" {
        let queues = runtime
            .queue_list_queues_for(family, None)
            .into_iter()
            .filter(|queue| family.is_none_or(|value| queue.family == value))
            .collect::<Vec<_>>();
        return list::list_response(
            page,
            list::collect_queue_realms(&queues),
            |list| &mut list.realms,
            |row| &row.realm,
        );
    }

    if let Some(response) = stream_inventory_groups(scheme, runtime, family, None) {
        return response;
    }
    match resources_for_scheme(scheme, runtime.as_ref(), family) {
        Ok(resources) => list::list_response(
            page,
            list::collect_realms(&resources),
            |list| &mut list.realms,
            |row| &row.realm,
        ),
        Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
    }
}

pub(super) fn handle_areas_collection(
    scheme: &str,
    runtime: &Arc<Runtime>,
    realm: &str,
    family: Option<u64>,
    page: Option<&list::NamePage>,
) -> Response {
    if scheme == "notice" {
        if let Some(response) = list::failed_notice_family_response(runtime, family) {
            return response;
        }
    }
    if scheme == "queue" {
        let queues = runtime
            .queue_list_queues_for(family, Some(realm))
            .into_iter()
            .filter(|queue| family.is_none_or(|value| queue.family == value))
            .collect::<Vec<_>>();
        return list::list_response(
            page,
            list::collect_queue_areas(&queues, realm),
            |list| &mut list.areas,
            |row| &row.area,
        );
    }

    if let Some(response) = stream_inventory_groups(scheme, runtime, family, Some(realm)) {
        return response;
    }
    match resources_for_scheme(scheme, runtime.as_ref(), family) {
        Ok(resources) => list::list_response(
            page,
            list::collect_areas(&resources, realm),
            |list| &mut list.areas,
            |row| &row.area,
        ),
        Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
    }
}

fn stream_inventory_groups(
    scheme: &str,
    runtime: &Runtime,
    family: Option<u64>,
    realm: Option<&str>,
) -> Option<Response> {
    if scheme != "stream" {
        return None;
    }
    let stream = runtime.stream_inspection()?;
    let Ok(family) = family
        .map(crate::runtime::routing::RouteFamily::try_from)
        .transpose()
    else {
        return Some(super::error_response(
            StatusCode::BAD_REQUEST,
            "Invalid Stream route family",
        ));
    };
    let names = match stream.admin_inventory_groups(family, realm) {
        Ok(names) => names,
        Err(error) => {
            return Some(super::error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &error,
            ))
        }
    };
    Some(match realm {
        Some(realm) => super::json_response(list::AreaCollection {
            realm: realm.to_owned(),
            areas: names
                .into_iter()
                .map(|area| list::AreaEntry { area })
                .collect(),
        }),
        None => super::json_response(list::RealmCollection {
            realms: names
                .into_iter()
                .map(|realm| list::RealmEntry { realm })
                .collect(),
        }),
    })
}

pub(super) fn handle_resources_collection(
    scheme: &str,
    runtime: &Arc<Runtime>,
    realm: &str,
    area: &str,
    family: Option<u64>,
    page: Option<&list::NamePage>,
) -> Response {
    if scheme == "queue" {
        let queues = runtime
            .queue_list_queues_for(family, Some(realm))
            .into_iter()
            .filter(|queue| family.is_none_or(|value| queue.family == value))
            .collect::<Vec<_>>();
        return list::list_response(
            page,
            list::collect_queue_resources(&queues, realm, area),
            |list| &mut list.resources,
            |row| &row.resource,
        );
    }

    if scheme == "kv" {
        return match list::collect_kv_resources(runtime.as_ref(), realm, area, family) {
            Ok(collection) => super::json_response(collection),
            Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
        };
    }

    match scheme {
        "stream" => {
            return match list::scoped_stream_resources(runtime, realm, area, family) {
                Ok(collection) => super::json_response(collection),
                Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
            };
        }
        "lease" => {
            return match list::collect_lease_resources(runtime, realm, area, family) {
                Ok(collection) => list::list_response(
                    page,
                    collection,
                    |list| &mut list.resources,
                    |row| &row.resource,
                ),
                Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
            };
        }
        "notice" => {
            return list::failed_notice_family_response(runtime, family).unwrap_or_else(|| {
                list::list_response(
                    page,
                    list::collect_notice_resources(runtime, realm, area, family),
                    |list| &mut list.resources,
                    |row| &row.resource,
                )
            });
        }
        "rpc" => {
            return list::list_response(
                page,
                list::collect_rpc_resources(runtime, realm, area, family),
                |list| &mut list.resources,
                |row| &row.resource,
            );
        }
        "schedule" => {
            return match list::collect_schedule_resources(runtime, realm, area, family) {
                Ok(collection) => list::list_response(
                    page,
                    collection,
                    |list| &mut list.resources,
                    |row| &row.resource,
                ),
                Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
            };
        }
        _ => {}
    }

    match resources_for_scheme(scheme, runtime.as_ref(), family) {
        Ok(resources) => super::json_response(list::collect_resources(&resources, realm, area)),
        Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
    }
}

pub(super) fn handle_resource_detail(
    scheme: &str,
    runtime: &Arc<Runtime>,
    realm: &str,
    area: &str,
    resource: &str,
    queue_family: Option<u64>,
) -> Response {
    let path = list::ResourcePath {
        realm,
        area,
        resource,
    };

    match crate::runtime::DomainKind::from_scheme(scheme) {
        Some(crate::runtime::DomainKind::Kv) => {
            match list::kv_detail(runtime.as_ref(), &path, queue_family) {
                Ok(detail) => super::json_response(detail),
                Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
            }
        }
        Some(crate::runtime::DomainKind::Queue) => {
            super::json_response(list::queue_detail(runtime.as_ref(), &path, queue_family))
        }
        Some(crate::runtime::DomainKind::Stream) => {
            match list::scoped_stream_detail(runtime.as_ref(), &path, queue_family) {
                Ok(detail) => super::json_response(detail),
                Err(error) => super::error_response(StatusCode::SERVICE_UNAVAILABLE, &error),
            }
        }
        Some(crate::runtime::DomainKind::Lease) => {
            super::json_response(list::lease_detail(runtime.as_ref(), &path, queue_family))
        }
        Some(crate::runtime::DomainKind::Schedule) => {
            super::json_response(list::schedule_detail(runtime.as_ref(), &path, queue_family))
        }
        Some(crate::runtime::DomainKind::Notice) => {
            list::failed_notice_family_response(runtime, queue_family).unwrap_or_else(|| {
                super::json_response(list::notice_detail(runtime.as_ref(), &path, queue_family))
            })
        }
        Some(crate::runtime::DomainKind::Rpc) => {
            super::json_response(list::rpc_operations(runtime.as_ref(), &path, queue_family))
        }
        None => super::not_found(),
    }
}

/// # Errors
///
/// Returns an error when the stored resources cannot be read.
pub(super) fn resources_for_scheme(
    scheme: &str,
    runtime: &Runtime,
    family: Option<u64>,
) -> Result<Vec<list::ResourceRef>, String> {
    Ok(match crate::runtime::DomainKind::from_scheme(scheme) {
        Some(crate::runtime::DomainKind::Kv) => list::kv_resources(runtime, family)?,
        Some(crate::runtime::DomainKind::Queue) => list::queue_resources(runtime, family),
        Some(crate::runtime::DomainKind::Stream) => list::stream_resources(runtime, family),
        Some(crate::runtime::DomainKind::Lease) => list::lease_resources(runtime, family),
        Some(crate::runtime::DomainKind::Schedule) => list::schedule_resources(runtime, family),
        Some(crate::runtime::DomainKind::Notice) => list::notice_resources(runtime, family),
        Some(crate::runtime::DomainKind::Rpc) => list::rpc_resources(runtime, family),
        None => vec![],
    })
}

pub(super) async fn handle_login<B>(
    req: hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<Response, Infallible>
where
    B: hyper::body::Body + Send,
{
    let admin_auth = runtime.admin_auth();
    if !admin_auth.login_required() {
        return Ok(no_content_response());
    }

    if !admin_auth.password_login_configured() {
        return Ok(super::error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Admin authentication is not configured",
        ));
    }

    if let Err(response) = require_same_origin(&req, runtime) {
        return Ok(*response);
    }

    let client = req
        .extensions()
        .get::<auth::AdminClientIp>()
        .copied()
        .unwrap_or_default();
    let previous = admin_auth.oidc_session_token(&req);
    let Ok(login) = auth::parse_login_request(req).await else {
        return Ok(super::error_response(
            StatusCode::BAD_REQUEST,
            "Invalid login request",
        ));
    };

    let Some(permit) = runtime.try_acquire_admin_blocking_permit() else {
        return Ok(super::error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Admin authentication executor is saturated",
        ));
    };
    if let Err(error) = admin_auth.begin_login_attempt(client) {
        return Ok(auth_error_response(error));
    }
    let verifier = admin_auth.clone();
    let username = login.username;
    let password = login.password;
    let verification = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        verifier.authenticate_credentials(&username, &password)
    })
    .await;
    let principal = match verification {
        Ok(Ok(principal)) => {
            admin_auth.complete_login_attempt(client, true);
            principal
        }
        Ok(Err(error)) => return Ok(auth_error_response(error)),
        Err(_) => {
            return Ok(super::error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "Admin authentication executor failed",
            ));
        }
    };

    let cookie = match admin_auth.issue_session_cookie(&principal) {
        Ok(cookie) => cookie,
        Err(err) => return Ok(auth_error_response(err)),
    };

    let mut response = auth::session_created_response(&cookie);
    admin_auth.clear_oidc_session(previous.as_deref(), &mut response);
    Ok(response)
}

pub(super) async fn handle_current_session<B>(
    req: hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<Response, Infallible> {
    let principal = match require_admin(&req, runtime) {
        Ok(principal) => principal,
        Err(response) => return Ok(*response),
    };

    Ok(super::json_response(SessionResponse {
        authenticated: true,
        username: principal.username,
        route_families: if principal.route_family_access.is_wildcard() {
            runtime.admin_auth().provisioned_route_families()
        } else {
            principal.route_family_access.route_families()
        },
        route_families_wildcard: principal.route_family_access.is_wildcard(),
    }))
}

pub(super) async fn handle_logout<B>(
    req: &hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<Response, Infallible> {
    if let Err(response) = require_same_origin(req, runtime) {
        return Ok(*response);
    }
    let admin_auth = runtime.admin_auth();
    let mut response = auth::session_deleted_response(&admin_auth.clear_session_cookie());
    let previous = admin_auth.oidc_session_token(req);
    admin_auth.clear_oidc_session(previous.as_deref(), &mut response);
    Ok(response)
}

pub(super) async fn handle_features(runtime: &Arc<Runtime>) -> Result<Response, Infallible> {
    let admin_auth = runtime.admin_auth();
    let login_required = admin_auth.login_required();
    let route_family_access = if login_required {
        None
    } else {
        Some(admin_auth.configured_route_family_access())
    };
    Ok(super::json_response(AdminFeaturesResponse {
        admin_auth_required: login_required,
        admin_auth_mode: admin_auth.auth_mode(),
        admin_oidc_enabled: admin_auth.oidc_enabled(),
        route_families: if login_required {
            Vec::new()
        } else {
            admin_auth.provisioned_route_families()
        },
        route_families_wildcard: route_family_access
            .as_ref()
            .is_some_and(crate::api::admin::auth::AdminRouteFamilyAccess::is_wildcard),
    }))
}
