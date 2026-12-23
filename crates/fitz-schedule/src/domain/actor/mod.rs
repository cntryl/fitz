mod claim_and_ack;
mod definitions_and_listing;
mod init_and_create;
mod model;
mod scan_helpers_and_handle;
#[cfg(test)]
mod test_actor_harness;

pub(super) const SCAN_DEDUP_WINDOW: std::time::Duration = std::time::Duration::from_millis(10);
/// Keeps each synchronous Schedule persistence transaction short enough to
/// yield the actor lock between due-storm batches.
pub(super) const MAX_DUE_CLAIMS_PER_SCAN: usize = 32;
/// Bounds each startup transaction by row count. Rows carry a route of up to
/// 4 KiB and no payload, so a batch stays near 2 MiB, below the cloud-mode
/// transaction limit of 1/16 of the storage memory budget.
pub(super) const MAX_STARTUP_ROWS_PER_COMMIT: usize = 512;
/// Definitions own their parsed cron; this cache only accelerates repeated inputs.
pub(super) const MAX_CACHED_CRON_EXPRESSIONS: usize = 128;
/// Keeps pending-fire acknowledgement transactions within the due-scan batch bound.
pub(super) const MAX_PENDING_FIRE_ACKS_PER_SCAN: usize = MAX_DUE_CLAIMS_PER_SCAN;

/// Retry write stalls briefly, so one stalled commit cannot hold up a family.
fn retry_persistence<T>(
    operation: impl FnMut() -> Result<T, crate::domain::store::SchedulePersistenceError>,
) -> Result<T, String> {
    // Sleeps 1, 2 and 4 ms: four attempts in all.
    retry_write_stalls(std::time::Duration::from_millis(7), operation)
}

/// Retry write stalls for as long as storage plausibly needs to flush. Startup
/// writes many batches in a row and serves no requests yet, so it waits out
/// the memory pressure it causes instead of failing.
fn retry_startup_write<T>(
    operation: impl FnMut() -> Result<T, crate::domain::store::SchedulePersistenceError>,
) -> Result<T, String> {
    retry_write_stalls(std::time::Duration::from_secs(30), operation)
}

fn retry_write_stalls<T>(
    max_wait: std::time::Duration,
    mut operation: impl FnMut() -> Result<T, crate::domain::store::SchedulePersistenceError>,
) -> Result<T, String> {
    const MAX_DELAY: std::time::Duration = std::time::Duration::from_millis(64);
    let mut delay = std::time::Duration::from_millis(1);
    let mut waited = std::time::Duration::ZERO;

    loop {
        match operation() {
            Err(error) if error.is_write_stall() && waited < max_wait => {
                std::thread::sleep(delay);
                waited += delay;
                delay = delay.saturating_mul(2).min(MAX_DELAY);
            }
            result => return result.map_err(String::from),
        }
    }
}

pub use model::ScheduleActor;

#[cfg(test)]
mod tests;
