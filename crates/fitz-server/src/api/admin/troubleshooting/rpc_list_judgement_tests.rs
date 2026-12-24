//! The RPC detail and comparison views judge only calls that wait for a worker.

use crate::api::admin::list::{
    rpc_compare_detail, rpc_operation_detail, ResourcePath, RpcOperationPath, RpcPendingRequest,
    RpcWorker,
};
use crate::boot::Runtime;
use crate::control::admin::read_model::AdminReadModel;
use crate::runtime::Router;
use std::sync::Arc;

fn runtime_with_calls(waiting: usize, running: usize) -> Runtime {
    let model = AdminReadModel::new();
    model.replace_rpc_workers(vec![RpcWorker {
        route_family: 1,
        session_id: "9001".to_string(),
        realm: "prod".to_string(),
        route: "rpc://prod/api/users/get".to_string(),
        registered_at: "2026-10-04T00:00:00Z".to_string(),
        requests_handled: 0,
        average_latency_ms: 0.0,
    }]);
    model.replace_rpc_pending(
        (0..waiting + running)
            .map(|index| RpcPendingRequest {
                route_family: 1,
                correlation_id: index.to_string(),
                route: "rpc://prod/api/users/get".to_string(),
                submitted_at: "2026-10-04T00:00:00Z".to_string(),
                age_seconds: 1,
                worker_session_id: (index >= waiting).then(|| "9001".to_string()),
            })
            .collect(),
    );
    Runtime::with_admin_read_model(Arc::new(Router::new()), model)
}

fn operation_judgement(runtime: &Runtime) -> (String, usize) {
    let path = RpcOperationPath {
        realm: "prod",
        area: "api",
        resource: "users",
        operation: "get",
    };
    let detail = rpc_operation_detail(runtime, &path, Some(1));
    (detail.diagnostics.current_stage, detail.requests_pending)
}

#[test]
fn should_not_report_a_backlog_on_an_operation_whose_calls_are_running() {
    // Arrange
    let runtime = runtime_with_calls(0, 4);

    // Act
    let judgement = operation_judgement(&runtime);

    // Assert
    assert_eq!(judgement, ("throughput".to_string(), 4));
}

#[test]
fn should_report_a_backlog_on_an_operation_whose_calls_wait() {
    // Arrange
    let runtime = runtime_with_calls(2, 2);

    // Act
    let judgement = operation_judgement(&runtime);

    // Assert
    assert_eq!(judgement, ("backlog_growth".to_string(), 4));
}

#[test]
fn should_compare_only_waiting_calls_as_backlog() {
    // Arrange
    let runtime = runtime_with_calls(1, 3);
    let path = ResourcePath {
        realm: "prod",
        area: "api",
        resource: "users",
    };

    // Act
    let left = rpc_compare_detail(&runtime, &path, Some(1), &path, Some(1)).left;

    // Assert
    assert_eq!(
        (left.metrics.backlog, left.metrics.inflight),
        (Some(1), Some(3))
    );
}
