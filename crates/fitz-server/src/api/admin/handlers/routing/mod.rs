// ! Main HTTP request handler for admin API

mod domain_inventory;
mod hierarchical_get;
mod hierarchical_mutations;

use super::auth_and_mutations::{
    handle_queue_dead_letter_purge, handle_queue_dead_letter_replay, handle_runtime_drain,
    parse_domain_path, parse_event_limit, parse_optional_allowed_family_param,
    parse_optional_u64_param, parse_provisioned_family_scope, parse_required_string_query_param,
    require_admin, require_concrete_route_family, require_data_plane_ready, require_same_origin,
    resource_family_filter,
};
use super::collections_and_details::{
    handle_current_session, handle_features, handle_login, handle_logout,
};
use super::{error_response, json_response, not_found};
use crate::api::admin::auth;
use crate::api::http::Response;
use crate::boot::stats::admin_unanswered;
use crate::boot::Runtime;
use hyper::{Method, StatusCode};
use serde::Serialize;
use std::convert::Infallible;
use std::sync::Arc;

use super::list;
use super::metrics;
use super::probes;
use super::search;
use super::stats;
use super::topology;
use hierarchical_get::handle_hierarchical_get;
use hierarchical_mutations::{handle_hierarchical_delete, handle_hierarchical_post};

#[derive(Debug, Clone, Serialize)]
pub(super) struct AdminFeaturesResponse {
    pub(crate) admin_auth_required: bool,
    pub(crate) admin_oidc_enabled: bool,
    pub(crate) admin_auth_mode: &'static str,
    pub(crate) route_families: Vec<String>,
    pub(crate) route_families_wildcard: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdminFamilyScope {
    All,
    Family(u64),
}

async fn run_bounded_admin_observation(
    runtime: Arc<Runtime>,
    operation: impl FnOnce(Arc<Runtime>) -> Response + Send + 'static,
) -> Result<Response, Infallible> {
    let Some(permit) = runtime.try_acquire_admin_blocking_permit() else {
        crate::api::admin::observation_metrics::record_overload_rejection();
        return Ok(error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Admin observation capacity is full",
        ));
    };
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        admin_unanswered::collecting(|| operation(runtime))
    })
    .await
    {
        Ok(response) => Ok(response),
        Err(error) => {
            tracing::error!(operation = "admin_observation", failure_class = "worker_join", %error, "Admin observation worker failed");
            Ok(error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &format!("Admin observation failed: {error}"),
            ))
        }
    }
}

impl AdminFamilyScope {
    fn filter(self) -> Option<u64> {
        match self {
            Self::Family(family) => Some(family),
            Self::All => None,
        }
    }
}

/// Handles admin HTTP requests and applies browser security headers.
///
/// # Errors
///
/// This function returns `Result` to satisfy the Hyper service boundary even
/// though the current handler path is infallible.
pub async fn handle_request<B>(
    req: hyper::Request<B>,
    runtime: Arc<Runtime>,
) -> Result<Response, Infallible>
where
    B: hyper::body::Body + Send,
{
    let assume_external_tls = runtime.assume_external_tls();
    let response = handle_request_inner(req, runtime).await?;
    Ok(super::with_browser_security_headers(
        response,
        assume_external_tls,
    ))
}

#[allow(clippy::too_many_lines)]
pub(super) async fn handle_request_inner<B>(
    req: hyper::Request<B>,
    runtime: Arc<Runtime>,
) -> Result<Response, Infallible>
where
    B: hyper::body::Body + Send,
{
    let path = req.uri().path().to_string();
    let method = req.method().clone();

    if method == Method::POST && path.starts_with("/destroyer/failpoints/") {
        if !actor_failpoints_enabled(std::env::var("FITZ_DESTROYER_FAILPOINTS").ok().as_deref()) {
            return Ok(not_found());
        }
        // Panicking a live actor is a mutation of broker state; every
        // failpoint route needs the same authority as the other mutating
        // admin routes.
        if let Err(response) = require_wildcard_admin_with_origin(&req, &runtime) {
            return Ok(*response);
        }
    }

    if method == Method::POST {
        if let Some((domain, family)) = parse_family_actor_failpoint_path(&path) {
            let family = match family {
                Ok(family) => family,
                Err(message) => return Ok(error_response(StatusCode::BAD_REQUEST, message)),
            };
            match domain {
                "stream" => runtime.panic_stream_family_actor_for_failpoint(family),
                "rpc" => runtime.panic_rpc_family_actor_for_failpoint(family),
                _ => unreachable!("parser only returns supported family domains"),
            }
            return Ok(json_response(serde_json::json!({
                "injected": true,
                "domain": domain,
                "routeFamily": family.id()
            })));
        }
    }

    match (method, path.as_str()) {
        (Method::GET, "/livez") => Ok(probes::handle_liveness(runtime.as_ref())),
        (Method::GET, "/targetz") => Ok(probes::handle_targetz(runtime.as_ref())),
        (Method::GET, "/healthz") => Ok(probes::handle_healthz(runtime.as_ref())),
        (Method::GET, "/readyz") => Ok(probes::handle_readiness(runtime.as_ref())),
        (Method::GET, "/startupz") => Ok(probes::handle_startup(runtime.as_ref())),
        (Method::GET, "/health") => Ok(probes::handle_health(runtime.as_ref())),
        (Method::POST, "/destroyer/failpoints/notice-actor-panic") => {
            runtime.panic_notice_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "notice" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/queue-actor-panic") => {
            runtime.panic_queue_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "queue" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/kv-actor-panic") => {
            runtime.panic_kv_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "kv" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/lease-actor-panic") => {
            runtime.panic_lease_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "lease" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/schedule-actor-panic") => {
            runtime.panic_schedule_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "schedule" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/stream-actor-panic") => {
            runtime.panic_stream_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "stream" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/rpc-actor-panic") => {
            runtime.panic_rpc_actor_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domain": "rpc" }),
            ))
        }
        (Method::POST, "/destroyer/failpoints/all-domain-actor-panic") => {
            runtime.panic_all_domain_actors_for_failpoint();
            Ok(json_response(
                serde_json::json!({ "injected": true, "domains": 7 }),
            ))
        }

        (Method::POST, "/api/v1/session") => handle_login(req, &runtime).await,
        (Method::GET, "/api/v1/session") => handle_current_session(req, &runtime).await,
        (Method::DELETE, "/api/v1/session") => handle_logout(&req, &runtime).await,
        (Method::GET, "/api/v1/features") => handle_features(&runtime).await,
        (Method::GET, "/api/v1/session/oidc/start") => {
            Ok(auth::oidc_start(req, &runtime.admin_auth()).await)
        }
        (Method::GET, auth::OIDC_CALLBACK_PATH) => {
            Ok(auth::oidc_callback(req, &runtime.admin_auth()).await)
        }

        // Raw Prometheus is exposed only by the dedicated metrics listener.
        // Keep the main authenticated listener from treating this path as an
        // SPA route.
        (Method::GET, "/metrics") => Ok(not_found()),

        (Method::POST, "/api/v1/runtime/drain") => {
            if let Err(response) = require_wildcard_admin_with_origin(&req, &runtime) {
                return Ok(*response);
            }
            handle_runtime_drain(runtime).await
        }

        (Method::GET, "/api/v1/sessions") => {
            if let Err(response) = require_wildcard_admin_only(&req, &runtime) {
                return Ok(*response);
            }
            run_bounded_admin_observation(runtime, |runtime| list::list_sessions(runtime.as_ref()))
                .await
        }

        (Method::GET, path) if path.starts_with("/api/v1/sessions/") => Ok(super::not_found()),

        (Method::GET, "/api/v1/stats") => {
            if let Err(response) = require_wildcard_admin_and_ready(&req, &runtime) {
                return Ok(*response);
            }
            run_bounded_admin_observation(runtime, |runtime| {
                stats::handle_global_stats(runtime.as_ref())
            })
            .await
        }

        (Method::GET, "/api/v1/topology") => {
            if let Err(response) = require_wildcard_admin_and_ready(&req, &runtime) {
                return Ok(*response);
            }
            run_bounded_admin_observation(runtime, |runtime| {
                topology::handle_topology(runtime.as_ref())
            })
            .await
        }

        (Method::GET, "/api/v1/troubleshooting") => {
            if let Err(response) = require_wildcard_admin_and_ready(&req, &runtime) {
                return Ok(*response);
            }
            run_bounded_admin_observation(runtime, |runtime| {
                stats::handle_global_troubleshooting(runtime.as_ref())
            })
            .await
        }

        (Method::GET, path) if is_family_metrics_path(path) => {
            let principal = match require_admin(&req, &runtime) {
                Ok(principal) => principal,
                Err(response) => return Ok(*response),
            };
            if let Err(response) = require_data_plane_ready(&runtime) {
                return Ok(*response);
            }
            let segments = path.trim_matches('/').split('/').collect::<Vec<_>>();
            let scope = match parse_provisioned_family_scope(segments[2], &principal, &runtime) {
                Ok(scope) => scope,
                Err(response) => return Ok(*response),
            };
            let family = scope.filter();
            run_bounded_admin_observation(runtime, move |runtime| {
                metrics::handle_structured_metrics(runtime.as_ref(), family)
            })
            .await
        }

        (Method::GET, path)
            if path.starts_with("/api/v1/") && path.trim_matches('/').split('/').count() == 4 =>
        {
            let principal = match require_admin(&req, &runtime) {
                Ok(principal) => principal,
                Err(response) => return Ok(*response),
            };
            if let Err(response) = require_data_plane_ready(&runtime) {
                return Ok(*response);
            }
            let segments = path.trim_matches('/').split('/').collect::<Vec<_>>();
            let scope = match parse_provisioned_family_scope(segments[2], &principal, &runtime) {
                Ok(scope) => scope,
                Err(response) => return Ok(*response),
            };
            if segments[3] == "activity" {
                let family = match require_concrete_route_family(scope, req.uri(), &principal) {
                    Ok(family) => family,
                    Err(response) => return Ok(*response),
                };
                return run_bounded_admin_observation(runtime, move |runtime| {
                    super::super::activity::handle(&runtime, family)
                })
                .await;
            }
            match scope {
                AdminFamilyScope::All => match segments[3] {
                    "sessions" => {
                        run_bounded_admin_observation(runtime, |runtime| {
                            list::list_sessions(runtime.as_ref())
                        })
                        .await
                    }
                    "stats" => {
                        run_bounded_admin_observation(runtime, |runtime| {
                            stats::handle_global_stats(runtime.as_ref())
                        })
                        .await
                    }
                    "topology" => {
                        run_bounded_admin_observation(runtime, |runtime| {
                            topology::handle_topology(runtime.as_ref())
                        })
                        .await
                    }
                    "troubleshooting" => {
                        run_bounded_admin_observation(runtime, |runtime| {
                            stats::handle_global_troubleshooting(runtime.as_ref())
                        })
                        .await
                    }
                    _ => Ok(not_found()),
                },
                AdminFamilyScope::Family(family) => match segments[3] {
                    "sessions" => {
                        run_bounded_admin_observation(runtime, move |runtime| {
                            list::list_sessions_for_family(runtime.as_ref(), family)
                        })
                        .await
                    }
                    "stats" => {
                        run_bounded_admin_observation(runtime, move |runtime| {
                            stats::handle_family_stats(runtime.as_ref(), family)
                        })
                        .await
                    }
                    "topology" => {
                        run_bounded_admin_observation(runtime, move |runtime| {
                            topology::handle_family_topology(runtime.as_ref(), family)
                        })
                        .await
                    }
                    "troubleshooting" => {
                        run_bounded_admin_observation(runtime, move |runtime| {
                            stats::handle_family_troubleshooting(runtime.as_ref(), family)
                        })
                        .await
                    }
                    _ => Ok(not_found()),
                },
            }
        }

        (Method::GET, "/api/v1/search") => {
            let principal = match require_admin(&req, &runtime) {
                Ok(principal) => principal,
                Err(response) => return Ok(*response),
            };
            if let Err(response) = require_data_plane_ready(&runtime) {
                return Ok(*response);
            }
            let uri = req.uri().clone();
            run_bounded_admin_observation(runtime, move |runtime| {
                search::handle_search(&uri, runtime.as_ref(), &principal)
            })
            .await
        }

        (Method::GET, path) if path.starts_with("/api/v1/") => {
            let principal = match require_admin(&req, &runtime) {
                Ok(principal) => principal,
                Err(response) => return Ok(*response),
            };
            if let Err(response) = require_data_plane_ready(&runtime) {
                return Ok(*response);
            }
            handle_hierarchical_get(req.uri(), runtime, &principal).await
        }

        (Method::POST, path) if path.starts_with("/api/v1/") => {
            let principal = match require_admin(&req, &runtime) {
                Ok(principal) => principal,
                Err(response) => return Ok(*response),
            };
            if let Err(response) = require_origin_and_ready(&req, &runtime) {
                return Ok(*response);
            }
            handle_hierarchical_post(&req, runtime, &principal).await
        }

        (Method::DELETE, path) if path.starts_with("/api/v1/") => {
            let principal = match require_admin(&req, &runtime) {
                Ok(principal) => principal,
                Err(response) => return Ok(*response),
            };
            if let Err(response) = require_origin_and_ready(&req, &runtime) {
                return Ok(*response);
            }
            handle_hierarchical_delete(&req, runtime, &principal).await
        }

        (Method::GET, _) => Ok(super::assets::serve_request(&req)),
        _ => Ok(super::not_found()),
    }
}

/// `/api/v1/{family}/metrics` only: deeper paths ending in `metrics` name a
/// realm, area or resource.
fn is_family_metrics_path(path: &str) -> bool {
    path.strip_prefix("/api/v1/")
        .and_then(|rest| rest.strip_suffix("/metrics"))
        .is_some_and(|family| !family.contains('/'))
}

fn require_wildcard_admin_only<B>(
    req: &hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<(), Box<Response>> {
    let principal = require_admin(req, runtime)?;
    if principal.route_family_access.is_wildcard() {
        Ok(())
    } else {
        Err(Box::new(super::error_response(
            hyper::StatusCode::FORBIDDEN,
            "Wildcard Route Family authority is required for this broker-global endpoint",
        )))
    }
}

fn require_wildcard_admin_and_ready<B>(
    req: &hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<(), Box<Response>> {
    require_wildcard_admin_only(req, runtime)?;
    require_data_plane_ready(runtime)
}

fn require_wildcard_admin_with_origin<B>(
    req: &hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<(), Box<Response>> {
    require_wildcard_admin_only(req, runtime)?;
    require_same_origin(req, runtime)
}

fn require_origin_and_ready<B>(
    req: &hyper::Request<B>,
    runtime: &Arc<Runtime>,
) -> Result<(), Box<Response>> {
    require_same_origin(req, runtime)?;
    require_data_plane_ready(runtime)
}

fn actor_failpoints_enabled(value: Option<&str>) -> bool {
    value == Some("enabled")
}

fn parse_family_actor_failpoint_path(
    path: &str,
) -> Option<(
    &str,
    Result<crate::runtime::routing::RouteFamily, &'static str>,
)> {
    let suffix = path.strip_prefix("/destroyer/failpoints/")?;
    let (domain, family) = suffix.split_once("-family-")?;
    if !matches!(domain, "stream" | "rpc") || !family.ends_with("-actor-panic") {
        return None;
    }
    let family = family.strip_suffix("-actor-panic").unwrap_or_default();
    let parsed = family
        .parse::<u32>()
        .ok()
        .filter(|value| *value > 0)
        .map(crate::runtime::routing::RouteFamily::new)
        .ok_or("route family must be a positive u32");
    Some((domain, parsed))
}

#[cfg(test)]
mod failpoint_tests {
    use super::*;

    #[test]
    fn should_enable_actor_failpoints_only_for_exact_opt_in_value() {
        // Arrange
        // Act
        // Assert
        assert!(actor_failpoints_enabled(Some("enabled")));
        assert!(!actor_failpoints_enabled(None));
        assert!(!actor_failpoints_enabled(Some("true")));
    }

    #[test]
    fn should_parse_targeted_family_actor_failpoint_paths() {
        // Arrange
        let stream_path = "/destroyer/failpoints/stream-family-1-actor-panic";
        let rpc_path = "/destroyer/failpoints/rpc-family-9-actor-panic";

        // Act
        let stream = parse_family_actor_failpoint_path(stream_path);
        let rpc = parse_family_actor_failpoint_path(rpc_path);

        // Assert
        assert_eq!(
            stream.map(|(domain, family)| (domain, family.map(|value| value.id()))),
            Some(("stream", Ok(1)))
        );
        assert_eq!(
            rpc.map(|(domain, family)| (domain, family.map(|value| value.id()))),
            Some(("rpc", Ok(9)))
        );
    }
}

#[cfg(test)]
mod observation_executor_tests {
    use super::*;
    use crate::runtime::Router;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn should_reject_admin_observation_when_capacity_is_exhausted() {
        // Arrange
        let runtime = Arc::new(Runtime::new(Arc::new(Router::new())));
        let permits = (0..2)
            .map(|_| runtime.try_acquire_admin_blocking_permit().unwrap())
            .collect::<Vec<_>>();
        let operation_called = Arc::new(AtomicBool::new(false));
        let observed = operation_called.clone();

        // Act
        let response = run_bounded_admin_observation(runtime, move |_| {
            observed.store(true, Ordering::SeqCst);
            json_response(serde_json::json!({"ok": true}))
        })
        .await
        .unwrap();

        // Assert
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!operation_called.load(Ordering::SeqCst));
        drop(permits);
    }

    #[tokio::test]
    async fn should_contain_admin_observation_panics_to_the_request() {
        // Arrange
        let runtime = Arc::new(Runtime::new(Arc::new(Router::new())));

        // Act
        let response = run_bounded_admin_observation(runtime, |_| -> Response {
            panic!("simulated admin observation panic");
        })
        .await
        .unwrap();

        // Assert
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
