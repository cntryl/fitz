//! Read-only KV transactions are listed, but they block nobody, so no diagnosis
//! may treat them as contention.

use super::kv_inventory_errors::write;
use super::*;
use crate::api::admin::troubleshooting::{
    build_family_troubleshooting, build_troubleshooting_snapshot, kv_resource_timeline,
};
use crate::testkit::domain_internals::kv::KvActor;
use serde_json::{json, Value};

const PATH: ResourcePath<'static> = ResourcePath {
    realm: "acme",
    area: "app",
    resource: "users",
};

fn open(session_id: u64, access: &str, idle_seconds: u64) -> KvTransaction {
    KvTransaction {
        mode: format!("session:{session_id}:{access}"),
        idle_seconds,
        ..KvTransaction::snapshot(
            1,
            1,
            session_id,
            PATH.realm,
            PATH.area,
            PATH.resource,
            "2026-12-01T00:00:00Z",
        )
    }
}

fn runtime_with(transactions: Vec<KvTransaction>) -> Arc<Runtime> {
    let fixture = crate::testkit::create_domain_runtime_fixture();
    write(&mut KvActor::new(fixture.store()), PATH.resource, 0..1);
    let runtime = fixture.runtime();
    let read_model = runtime.admin_read_model();
    read_model.replace_kv_transactions(transactions);
    runtime
}

/// What every diagnosis of the test resource says about contention.
fn diagnoses(runtime: &Runtime) -> Value {
    let kv_hotspots = |hotspots: Vec<troubleshooting::DiagnosticHotspot>| {
        hotspots
            .into_iter()
            .filter(|hotspot| hotspot.domain == "kv")
            .map(|hotspot| (hotspot.backlog, brief(&hotspot.snapshot)))
            .collect::<Vec<_>>()
    };
    let broker = build_troubleshooting_snapshot(runtime);
    let family = build_family_troubleshooting(runtime, 1);
    let snapshot = runtime.admin_summary_snapshot(Some(1), 100);
    let mcp_detail = snapshot_detail(
        runtime,
        &snapshot,
        &PATH,
        Some(1),
        crate::runtime::DomainKind::Kv,
    )
    .expect("MCP detail");
    let detail = kv_detail(runtime, &PATH, Some(1)).expect("detail");
    let timeline = kv_resource_timeline(&snapshot.kv_transactions, &PATH, 10);
    json!({
        "broker": brief(&broker.kv.snapshot),
        "broker hotspots": kv_hotspots(broker.global.hotspots),
        "family hotspots": kv_hotspots(family.hotspots),
        "detail": brief(&detail.diagnostics),
        "timeline": brief(&timeline.diagnostics),
        "MCP detail": [
            mcp_detail["diagnostics"]["current_stage"],
            mcp_detail["diagnostics"]["waiter_count"],
        ],
    })
}

fn brief(diagnostics: &troubleshooting::DiagnosticSnapshot) -> (String, usize) {
    (diagnostics.current_stage.clone(), diagnostics.waiter_count)
}

#[test]
fn should_report_no_contention_while_clients_only_read() {
    // Arrange
    let runtime = runtime_with(vec![open(7, "readonly", 40), open(8, "readonly", 1)]);

    // Act
    let diagnoses = diagnoses(&runtime);

    // Assert
    let healthy = json!(["healthy", 0]);
    assert_eq!(
        diagnoses,
        json!({
            "broker": healthy,
            "broker hotspots": [],
            "family hotspots": [],
            "detail": healthy,
            "timeline": healthy,
            "MCP detail": healthy,
        })
    );
}

#[test]
fn should_report_a_writer_the_same_when_clients_read_beside_it() {
    // Arrange
    let writer = || open(9, "readwrite", 3);
    let alone = runtime_with(vec![writer()]);
    let with_readers = runtime_with(vec![
        open(7, "readonly", 40),
        writer(),
        open(8, "readonly", 1),
    ]);

    // Act
    let [alone, with_readers] = [alone, with_readers].map(|runtime| diagnoses(&runtime));

    // Assert
    let contention = json!(["contention", 1]);
    assert_eq!(alone["broker hotspots"], json!([[1, contention]]));
    assert_eq!(alone["detail"], contention);
    assert_eq!(with_readers, alone);
}

#[test]
fn should_count_read_only_transactions_as_active() {
    // Arrange
    let runtime = runtime_with(vec![open(7, "readonly", 40), open(8, "readwrite", 1)]);
    let snapshot = runtime.admin_summary_snapshot(Some(1), 100);

    // Act
    let detail = kv_detail(&runtime, &PATH, Some(1)).expect("detail");
    let mcp_detail = snapshot_detail(
        &runtime,
        &snapshot,
        &PATH,
        Some(1),
        crate::runtime::DomainKind::Kv,
    )
    .expect("MCP detail");

    // Assert
    assert_eq!(detail.transactions_active, 2);
    assert_eq!(mcp_detail["transactions_active"], 2);
}

#[test]
fn should_not_find_more_pressure_on_a_resource_that_is_only_read() {
    // Arrange
    let runtime = runtime_with(vec![open(7, "readonly", 40), open(8, "readonly", 1)]);
    let unused = ResourcePath {
        resource: "unused",
        ..PATH
    };

    // Act
    let comparison =
        kv_compare_detail(&runtime, &PATH, Some(1), &unused, Some(1)).expect("comparison");

    // Assert
    assert!(
        comparison
            .summary
            .starts_with("left and right look similar (healthy vs healthy)"),
        "{}",
        comparison.summary
    );
}
