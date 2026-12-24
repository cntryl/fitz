use super::*;
use crate::domains::schedule::ScheduleDeliveryMode;
use crate::domains::WritePolicy;
use crate::testkit::domain_internals::schedule::{ScheduleActor, ScheduleInsert, ScheduleStore};
use bytes::Bytes;

const HEALTHY: &str = "schedule://acme/jobs/healthy/run";
const DAMAGED: [&str; 2] = [
    "schedule://acme/jobs/damaged-a/run",
    "schedule://acme/jobs/damaged-b/run",
];

fn config(directory: &tempfile::TempDir) -> BootConfig {
    let path = directory.path().join("store");
    BootConfig::with_local_storage(path.to_string_lossy()).with_route_families(vec![1, 2])
}

/// Run `action` on the stored schedules of a broker that is not running.
fn with_store<T>(config: &BootConfig, action: impl FnOnce(&ScheduleStore) -> T) -> T {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let engine = runtime
        .block_on(storage_runtime::init(config))
        .expect("open storage");
    let result = action(&ScheduleStore::new(engine.clone()));
    runtime
        .block_on(storage_runtime::shutdown_store(engine))
        .expect("close storage");
    result
}

/// One healthy definition in family 1, and a damaged one in each family.
fn damage(config: &BootConfig) {
    with_store(config, |store| {
        for (family, route) in [(1, HEALTHY), (1, DAMAGED[0]), (2, DAMAGED[1])] {
            let definition = ScheduleInsert {
                route,
                cron: "0 9 * * *",
                delivery_mode: ScheduleDeliveryMode::Broadcast,
                payload: &Bytes::from_static(b"payload"),
                next_fire_ms: 1_780_390_800_000,
                last_fire_ms: None,
                executions_total: 3,
            };
            store
                .insert(family, definition, WritePolicy::Sync)
                .expect("store definition");
            if route != HEALTHY {
                store
                    .lose_body_for_tests(family, route)
                    .expect("lose the body");
            }
        }
    });
}

/// Start both families the way the broker does, and list what they hold.
fn start(config: &BootConfig) -> Result<Vec<String>, String> {
    with_store(config, |store| {
        let mut routes = Vec::new();
        for family in [1, 2] {
            let family = RouteFamily::new(family);
            let actor = ScheduleActor::try_new(family, store.clone(), WritePolicy::Sync)?;
            let schedules = actor.admin_snapshot();
            routes.extend(schedules.into_iter().map(|schedule| schedule.resource));
        }
        Ok(routes)
    })
}

fn repair(config: &BootConfig, apply: bool) -> String {
    let mut report = Vec::new();
    repair_schedules(config.clone(), apply, &mut report).expect("repair");
    String::from_utf8(report).expect("report is UTF-8")
}

#[test]
fn should_name_the_repair_command_when_a_damaged_definition_stops_startup() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let config = config(&directory);
    damage(&config);

    // Act
    let error = start(&config).expect_err("startup must fail closed");

    // Assert
    assert!(error.contains(DAMAGED[0]), "{error}");
    assert!(error.contains("fitz repair-schedules"), "{error}");
}

#[test]
fn should_only_report_damaged_definitions_without_apply() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let config = config(&directory);
    damage(&config);

    // Act
    let first = repair(&config, false);
    let second = repair(&config, false);

    // Assert
    assert_eq!(first, second);
    for route in DAMAGED {
        let line = format!(
            "  damaged: {route} (next fire 2026-06-02T09:00:00+00:00, last fire never, 3 executions)"
        );
        assert!(first.contains(&line), "{first}");
    }
    assert!(!first.contains(HEALTHY), "{first}");
    assert!(start(&config).is_err(), "the damage is still there");
}

#[test]
fn should_let_the_broker_start_with_its_healthy_schedules_after_apply() {
    // Arrange
    let directory = tempfile::tempdir().expect("directory");
    let config = config(&directory);
    damage(&config);

    // Act
    let report = repair(&config, true);

    // Assert
    for route in DAMAGED {
        assert!(
            report.contains(&format!("  removed: {route}\n")),
            "{report}"
        );
    }
    assert!(!report.contains(HEALTHY), "{report}");
    assert_eq!(start(&config), Ok(vec!["healthy".to_string()]));
    assert!(repair(&config, true).contains("No definition lacks its body."));
}

#[test]
fn should_refuse_to_repair_memory_storage() {
    // Arrange
    let config = BootConfig::with_memory_storage();

    // Act
    let result = repair_schedules(config, true, &mut Vec::new());

    // Assert
    let error = result.expect_err("nothing to repair").to_string();
    assert!(error.contains("FITZ_STORAGE_MODE"), "{error}");
}

/// Rerunning the command cannot tell: the definition is gone if the removal
/// happened, like one that was never damaged.
#[test]
fn should_name_the_definition_whose_removal_storage_did_not_confirm() {
    // Arrange
    let damaged: Vec<_> = DAMAGED
        .map(|route| DamagedDefinition {
            route: route.to_string(),
            next_fire_ms: 0,
            last_fire_ms: None,
            executions_total: 0,
        })
        .into();
    let inspect = |_| {
        Ok(DefinitionReport {
            complete: 0,
            damaged: damaged.clone(),
        })
    };
    let remove = |_, route: &str| {
        Ok(if route == DAMAGED[0] {
            Removal::Removed
        } else {
            Removal::Unknown("commit timed out".to_string())
        })
    };
    let mut report = Vec::new();

    // Act
    let result = repair_families(&[1], inspect, Some(remove), &mut report);

    // Assert
    let report = String::from_utf8(report).expect("report is UTF-8");
    let ending = format!(
        "  removed: {}\n  outcome unknown: {}\n",
        DAMAGED[0], DAMAGED[1]
    );
    assert!(report.ends_with(&ending), "{report}");
    let error = result.expect_err("the command must fail").to_string();
    assert!(error.contains(DAMAGED[1]), "{error}");
    assert!(error.contains("commit timed out"), "{error}");
}
