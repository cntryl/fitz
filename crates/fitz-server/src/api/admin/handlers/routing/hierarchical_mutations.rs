use super::{
    handle_queue_dead_letter_purge, handle_queue_dead_letter_replay, parse_domain_path, Infallible,
    Response, Runtime,
};
use crate::api::admin::auth::AdminPrincipal;
use crate::domains::schedule::{ScheduleRunNowError, ScheduleRunNowOutcome, ScheduleRunNowResult};
use crate::runtime::routing::RouteFamily;
use fitz_core::runtime::utc::rfc3339;
use serde::Serialize;
use std::sync::Arc;
use time::UtcDateTime;

pub(super) async fn handle_hierarchical_post<B>(
    req: &hyper::Request<B>,
    runtime: Arc<Runtime>,
    principal: &AdminPrincipal,
) -> Result<Response, Infallible> {
    let Some(permit) = runtime.try_acquire_admin_blocking_permit() else {
        return Ok(super::super::error_response(
            hyper::StatusCode::SERVICE_UNAVAILABLE,
            "Admin blocking executor is saturated",
        ));
    };
    let uri = req.uri().clone();
    let principal = principal.clone();
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        handle_hierarchical_post_blocking(&uri, &runtime, &principal)
    })
    .await
    {
        Ok(result) => Ok(result),
        Err(error) => Ok(super::super::error_response(
            hyper::StatusCode::SERVICE_UNAVAILABLE,
            &format!("Admin blocking executor failed: {error}"),
        )),
    }
}

fn handle_hierarchical_post_blocking(
    uri: &hyper::Uri,
    runtime: &Arc<Runtime>,
    principal: &AdminPrincipal,
) -> Response {
    let path = uri.path();
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let (scope, scheme, tail) = match parse_domain_path(&segments, principal, runtime) {
        Ok(parsed) => parsed,
        Err(response) => return *response,
    };
    let tail: Vec<&str> = tail.iter().map(AsRef::as_ref).collect();

    match tail.as_slice() {
        ["realms", realm, "areas", area, "resources", resource, "operations", operation, "run"]
            if scheme == "schedule" =>
        {
            let family = match scope {
                super::super::AdminFamilyScope::Family(family) => family,
                super::super::AdminFamilyScope::All => {
                    return super::super::error_response(
                        hyper::StatusCode::BAD_REQUEST,
                        "Route family path segment must be concrete for this endpoint",
                    )
                }
            };
            let route = format!("schedule://{realm}/{area}/{resource}/{operation}");
            let result = runtime.schedule_run_now(
                RouteFamily::try_from(family).expect("validated route family"),
                route.clone(),
                std::time::Duration::from_secs(1),
            );
            match result {
                Ok(Some(result)) => {
                    let response = ScheduleRunNowResponse::from_result(family, route, result);
                    tracing::info!(
                        audit = "schedule_run_now",
                        username = %principal.username,
                        route_family = family,
                        route = %response.route,
                        outcome = %response.outcome,
                        matched_subscriptions = response.matched_subscriptions,
                        attempted_handoffs = response.attempted_handoffs,
                        accepted_handoffs = response.accepted_handoffs,
                        "admin schedule run-now"
                    );
                    super::super::json_response(response)
                }
                Ok(None) => super::super::error_response(
                    hyper::StatusCode::NOT_FOUND,
                    "Schedule definition not found",
                ),
                Err(error) => schedule_run_now_error_response(&error),
            }
        }
        ["realms", realm, "areas", area, "resources", resource, "dead-letters", message_id, "replay"]
            if scheme == "queue" =>
        {
            handle_queue_dead_letter_replay(uri, runtime, scope, realm, area, resource, message_id)
        }
        _ => super::not_found(),
    }
}

fn schedule_run_now_error_response(error: &ScheduleRunNowError) -> Response {
    if let ScheduleRunNowError::InvalidRoute(message) = error {
        return super::super::error_response(hyper::StatusCode::BAD_REQUEST, message);
    }
    let message = match error {
        ScheduleRunNowError::ReplyTimeout { .. } => format!(
            "Schedule run-now outcome may be unknown; inspect consumers before triggering again: {error}"
        ),
        _ => error.to_string(),
    };
    super::super::error_response(hyper::StatusCode::SERVICE_UNAVAILABLE, &message)
}

#[derive(Debug, Serialize)]
struct ScheduleRunNowResponse {
    route_family: u64,
    route: String,
    delivery_mode: crate::domains::schedule::ScheduleDeliveryMode,
    triggered_at: String,
    outcome: &'static str,
    matched_subscriptions: usize,
    attempted_handoffs: usize,
    accepted_handoffs: usize,
}

impl ScheduleRunNowResponse {
    fn from_result(route_family: u64, route: String, result: ScheduleRunNowResult) -> Self {
        let outcome = match result.outcome {
            ScheduleRunNowOutcome::HandoffAccepted => "handoff_accepted",
            ScheduleRunNowOutcome::NoLiveSubscriptions => "no_live_subscriptions",
            ScheduleRunNowOutcome::NoHandoffAccepted => "no_handoff_accepted",
        };
        Self {
            route_family,
            route,
            delivery_mode: result.delivery_mode,
            triggered_at: rfc3339(UtcDateTime::now()),
            outcome,
            matched_subscriptions: result.matched_subscriptions,
            attempted_handoffs: result.attempted_handoffs,
            accepted_handoffs: result.accepted_handoffs,
        }
    }
}

pub(super) async fn handle_hierarchical_delete<B>(
    req: &hyper::Request<B>,
    runtime: Arc<Runtime>,
    principal: &AdminPrincipal,
) -> Result<Response, Infallible> {
    let Some(permit) = runtime.try_acquire_admin_blocking_permit() else {
        return Ok(super::super::error_response(
            hyper::StatusCode::SERVICE_UNAVAILABLE,
            "Admin blocking executor is saturated",
        ));
    };
    let uri = req.uri().clone();
    let principal = principal.clone();
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        handle_hierarchical_delete_blocking(&uri, &runtime, &principal)
    })
    .await
    {
        Ok(result) => Ok(result),
        Err(error) => Ok(super::super::error_response(
            hyper::StatusCode::SERVICE_UNAVAILABLE,
            &format!("Admin blocking executor failed: {error}"),
        )),
    }
}

fn handle_hierarchical_delete_blocking(
    uri: &hyper::Uri,
    runtime: &Arc<Runtime>,
    principal: &AdminPrincipal,
) -> Response {
    let path = uri.path();
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    let (scope, scheme, tail) = match parse_domain_path(&segments, principal, runtime) {
        Ok(parsed) => parsed,
        Err(response) => return *response,
    };
    let tail: Vec<&str> = tail.iter().map(AsRef::as_ref).collect();

    match tail.as_slice() {
        ["realms", realm, "areas", area, "resources", resource, "dead-letters", message_id]
            if scheme == "queue" =>
        {
            handle_queue_dead_letter_purge(uri, runtime, scope, realm, area, resource, message_id)
        }
        _ => super::not_found(),
    }
}

#[cfg(test)]
mod run_now_error_tests {
    use super::*;

    #[tokio::test]
    async fn should_report_invalid_run_now_route_as_bad_request() {
        // Arrange
        let error =
            ScheduleRunNowError::InvalidRoute("schedule route must not contain wildcards".into());

        // Act
        let response = schedule_run_now_error_response(&error);

        // Assert
        assert_eq!(response.status(), hyper::StatusCode::BAD_REQUEST);
        let body = crate::testkit::to_bytes(response.into_body())
            .await
            .unwrap();
        assert_eq!(
            body.as_ref(),
            br#"{"error":"schedule route must not contain wildcards"}"#
        );
    }

    #[tokio::test]
    async fn should_report_run_now_storage_failure_as_unavailable() {
        // Arrange
        let error = ScheduleRunNowError::StorageUnavailable("storage timed out".into());

        // Act
        let response = schedule_run_now_error_response(&error);

        // Assert
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn should_warn_of_unknown_run_now_outcome_for_typed_reply_timeout() {
        // Arrange
        let error = ScheduleRunNowError::ReplyTimeout {
            timeout: std::time::Duration::from_millis(10),
        };

        // Act
        let response = schedule_run_now_error_response(&error);

        // Assert
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
        let body = crate::testkit::to_bytes(response.into_body())
            .await
            .unwrap();
        let message = String::from_utf8(body.to_vec()).unwrap();
        assert!(message.contains("outcome may be unknown"));
    }

    #[tokio::test]
    async fn should_report_run_now_enqueue_rejection_without_unknown_outcome_warning() {
        // Arrange
        let error = ScheduleRunNowError::Enqueue(
            crate::runtime::FamilyActorEnqueueError::TooManyAdminRequests,
        );

        // Act
        let response = schedule_run_now_error_response(&error);

        // Assert
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
        let body = crate::testkit::to_bytes(response.into_body())
            .await
            .unwrap();
        let message = String::from_utf8(body.to_vec()).unwrap();
        assert!(message.contains("no handoff was attempted"));
        assert!(message.contains("too many admin requests"));
        assert!(!message.contains("outcome may be unknown"));
    }

    #[tokio::test]
    async fn should_report_run_now_reply_disconnect_without_unknown_outcome_warning() {
        // Arrange
        let error = ScheduleRunNowError::ReplyDisconnected;

        // Act
        let response = schedule_run_now_error_response(&error);

        // Assert
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
        let body = crate::testkit::to_bytes(response.into_body())
            .await
            .unwrap();
        let message = String::from_utf8(body.to_vec()).unwrap();
        assert!(message.contains("reply channel disconnected"));
        assert!(!message.contains("outcome may be unknown"));
    }
}
