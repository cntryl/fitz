//! `fitz repair-schedules`: list and remove Schedule definitions that keep the
//! broker from starting.

use super::broker_shutdown::ShutdownCoordinator;
use super::storage_runtime::{self, StorageInitOutcome};
use crate::boot::runtime::StorageMode;
use crate::boot::{BootConfig, BootResult};
use crate::domains::schedule::{DamagedDefinition, DefinitionReport, ScheduleRepair};
use crate::domains::WritePolicy;
use crate::runtime::routing::RouteFamily;
use std::io::Write;
use std::sync::Arc;

/// Open the broker's storage and report its damaged Schedule definitions to
/// `report`. With `apply`, also remove them.
///
/// The command holds the storage writer lease while it runs. It waits for a
/// running broker to give the lease up and never takes it over.
///
/// # Errors
///
/// Returns an error when the configuration is not valid, storage cannot be
/// opened or closed, or rows cannot be read, reported or removed.
pub fn repair_schedules(
    mut config: BootConfig,
    apply: bool,
    report: &mut impl Write,
) -> BootResult<()> {
    // Another subscriber is fine too: the caller chose it.
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .try_init();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    // With a handoff configured, opening would take the lease from a running broker.
    config.storage_writer_handoff = Ok(None);
    let store = runtime.block_on(open_storage(&config))?;
    let repaired = repair_families(
        &ScheduleRepair::new(store.clone()),
        &config.route_families,
        apply.then(|| config.request_sync_write_policy()),
        report,
    );
    let closed = runtime.block_on(storage_runtime::shutdown_store(store));
    repaired.and(closed)
}

async fn open_storage(config: &BootConfig) -> BootResult<Arc<cntryl_midge::Engine>> {
    config.validate_storage_access()?;
    if matches!(config.storage_mode, StorageMode::Memory) {
        return Err("FITZ_STORAGE_MODE=memory keeps nothing across a restart, so there is nothing to repair".into());
    }
    let shutdown = ShutdownCoordinator::start()?;
    match storage_runtime::init_with_shutdown(config, shutdown.receiver()).await? {
        StorageInitOutcome::Ready(store) => Ok(store),
        StorageInitOutcome::ShutdownRequested => Err("stopped before storage was open".into()),
    }
}

/// Report every family before changing it, and every removal once it is stored.
/// `remove_with` is `None` when nothing may be changed.
fn repair_families(
    schedules: &ScheduleRepair,
    families: &[u32],
    remove_with: Option<WritePolicy>,
    report: &mut impl Write,
) -> BootResult<()> {
    let mut found = 0;
    for family in families {
        let family = RouteFamily::new(*family);
        let DefinitionReport { healthy, damaged } = schedules.inspect(family)?;
        writeln!(
            report,
            "route family {}: {healthy} healthy definitions, {} without a body",
            family.id(),
            damaged.len()
        )?;
        for definition in &damaged {
            writeln!(report, "  damaged: {}", describe(definition))?;
        }
        found += damaged.len();
        let Some(write_policy) = remove_with else {
            continue;
        };
        for DamagedDefinition { route, .. } in &damaged {
            if schedules.remove_damaged(family, route, write_policy)? {
                writeln!(report, "  removed: {route}")?;
            }
        }
    }
    match (found, remove_with) {
        (0, _) => writeln!(report, "No damaged definitions."),
        (_, None) => writeln!(
            report,
            "Nothing was changed. The cron expression and payload of these definitions are lost. \
             Run `fitz repair-schedules --apply` to remove them, start the broker, and create the \
             schedules again."
        ),
        (_, Some(_)) => writeln!(
            report,
            "The broker can start now. Create the removed schedules again if they are still needed."
        ),
    }?;
    report.flush()?;
    Ok(())
}

fn describe(definition: &DamagedDefinition) -> String {
    let time = |epoch_ms: u64| {
        i64::try_from(epoch_ms)
            .ok()
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map_or_else(|| format!("{epoch_ms} ms"), |time| time.to_rfc3339())
    };
    format!(
        "{} (next fire {}, last fire {}, {} executions)",
        definition.route,
        time(definition.next_fire_ms),
        definition.last_fire_ms.map_or("never".to_string(), time),
        definition.executions_total
    )
}

#[cfg(test)]
mod tests;
