mod claim_and_ack;
mod claim_outage;
mod definitions_and_listing;
mod init_and_create;
mod model;
mod scan_helpers_and_handle;
#[cfg(test)]
mod test_actor_harness;

pub(super) const SCAN_DEDUP_WINDOW: std::time::Duration = std::time::Duration::from_millis(10);
/// Keeps each scan short, so that waiting requests run between the scans of a due
/// storm. A scan claims them in one transaction where storage accepts its size.
pub(super) const MAX_DUE_CLAIMS_PER_SCAN: usize = 32;
/// Bounds each startup transaction by row count.
pub(super) const MAX_STARTUP_ROWS_PER_COMMIT: usize = 512;
/// Bounds each startup transaction by size, and each claim transaction once
/// storage has refused a larger one, because a route can take 4 KiB and a payload
/// almost 64 KiB. Cloud mode accepts at most 1/16 of the storage memory budget per
/// transaction, or half of the local storage budget if that is smaller. This is the
/// limit of an 8 MiB budget, but the smallest budget tested for a start is 32 MiB:
/// with 600 routes of 4 KiB, a restart at 16 MiB or 8 MiB fails while storage reads
/// the rows.
pub(super) const MAX_BYTES_PER_COMMIT: usize = 512 * 1024;
/// Keeps pending-fire acknowledgement transactions within the due-scan batch bound.
/// They hold no payloads, so even the longest routes take less than 550 KiB.
pub(super) const MAX_PENDING_FIRE_ACKS_PER_SCAN: usize = MAX_DUE_CLAIMS_PER_SCAN;

/// What a row adds to the size of a transaction. Storage counts the encoded and
/// the decoded row, and some bytes for the row itself. Those also cover the key
/// prefix and the metadata value.
const fn row_commit_bytes(key_len: usize, value_len: usize) -> usize {
    const FIXED_BYTES_PER_ROW: usize = 512;
    2 * (key_len + value_len) + FIXED_BYTES_PER_ROW
}

/// Splits startup writes into transactions within both limits. Only the route of
/// such a row varies in size.
fn startup_batches(
    rows: &[crate::domain::store::ScheduleNormalization],
) -> impl Iterator<Item = &[crate::domain::store::ScheduleNormalization]> {
    let mut rest = rows;
    std::iter::from_fn(move || {
        let mut bytes = 0;
        let fitting = rest
            .iter()
            .take(MAX_STARTUP_ROWS_PER_COMMIT)
            .take_while(|row| {
                bytes += row_commit_bytes(row.route.len(), 0);
                bytes <= MAX_BYTES_PER_COMMIT
            })
            .count()
            .max(1);
        let (batch, remaining) = rest.split_at_checked(fitting)?;
        rest = remaining;
        Some(batch)
    })
}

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
