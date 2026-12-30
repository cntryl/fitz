//! Stream snapshot artifact compatibility and restore orchestration.

use super::model::{
    StreamDomain, StreamDomainCommand, StreamFamilyRuntime, StreamResourceScope, WatermarkCommit,
};
#[cfg(test)]
use crate::domain::protocol::{ReadCursor, StreamReadItem};
use crate::domain::store::{CommitRecordsParams, DropFence, EventPayload};
use crate::snapshot::{
    SnapshotArtifact, SnapshotDomain, SnapshotSelector, SnapshotStreamRecord,
    SnapshotStreamResource,
};
use fitz_core::runtime::routing::RouteFamily;
use std::collections::BTreeMap;

const RESTORE_BATCH_EVENTS: usize = 64;
const RESTORE_BATCH_TARGET_BYTES: usize = 2 * 1024 * 1024;

fn record_bytes(record: &SnapshotStreamRecord) -> usize {
    record
        .body
        .len()
        .saturating_add(record.metadata.as_ref().map_or(0, Vec::len))
        .saturating_add(record.discriminator.as_ref().map_or(0, String::len))
}

impl StreamDomain {
    /// Assemble a small compatibility artifact from the consistent capture stream.
    ///
    /// # Errors
    /// Returns an error for an unavailable family, invalid selector, unreadable
    /// history, or an artifact over the in-memory capture budget.
    pub fn capture_stream_snapshot(
        &self,
        selector: &SnapshotSelector,
    ) -> Result<SnapshotArtifact, String> {
        const MAX_ARTIFACT_BYTES: usize = 64 * 1024 * 1024;
        let mut size = 0usize;
        let mut resources = BTreeMap::<String, SnapshotStreamResource>::new();
        self.visit_stream_snapshot(selector, |chunk| {
            size = size.saturating_add(chunk.route.len()).saturating_add(128);
            size = chunk.records.iter().fold(size, |size, record| {
                size.saturating_add(64).saturating_add(record_bytes(record))
            });
            if size > MAX_ARTIFACT_BYTES {
                return Err("Stream snapshot exceeds the in-memory capture budget. Use visit_stream_snapshot for a streamed export.".into());
            }
            if let Some(resource) = resources.get_mut(&chunk.route) {
                resource.records.extend(chunk.records);
            } else {
                resources.insert(chunk.route.clone(), chunk);
            }
            Ok(())
        })?;
        SnapshotArtifact::from_stream_resources(selector, resources.into_values().collect())
    }

    /// Replay a validated artifact into an empty destination in bounded actor turns.
    ///
    /// # Errors
    /// Returns an error if the selector matches committed history, another
    /// restore is running in the family, or a batch fails. A competing append
    /// or reset can make a later batch fail its offset or deletion fence. Errors report
    /// what was committed before the failure.
    pub fn restore_stream_snapshot(
        &self,
        artifact: SnapshotArtifact,
    ) -> Result<Vec<String>, String> {
        let family = RouteFamily::try_from(artifact.route_family())
            .map_err(|_| "snapshot route family is invalid".to_string())?;
        let selector = SnapshotSelector::new(artifact.domain(), family, artifact.selector())?;
        if selector.domain() != SnapshotDomain::Stream {
            return Err("Stream snapshot restore requires a Stream artifact".into());
        }
        let reservation = self
            .config
            .snapshot_restores
            .get(&family)
            .ok_or_else(|| "route family is not provisioned".to_string())?;
        let _restore = reservation.try_lock().ok_or_else(|| {
            "A Stream restore is already running in this route family".to_string()
        })?;
        let store = &self.config.stream_store;
        store.validate_snapshot_destination(&selector)?;
        let mut fences = Vec::with_capacity(artifact.stream_resources().len());
        for resource in artifact.stream_resources() {
            let (realm, area, name) =
                parse_stream_resource_route(&resource.route).ok_or_else(|| {
                    format!(
                        "invalid Stream resource route in snapshot: {}",
                        resource.route
                    )
                })?;
            let fence = store.resource_drop_fence(family.as_u64(), realm, area, name)?;
            if store.get_next_resource_offset(family.as_u64(), realm, area, name)? != 0 {
                return Err(format!(
                    "Stream snapshot destination contains matching history at {}",
                    resource.route
                ));
            }
            fences.push(fence);
        }
        let mut completed = Vec::new();
        for (resource, fence) in artifact.into_resources().into_iter().zip(fences) {
            self.restore_snapshot_resource(family, &resource, fence, &completed)?;
            completed.push(resource.route);
        }
        Ok(completed)
    }

    fn restore_snapshot_resource(
        &self,
        family: RouteFamily,
        resource: &SnapshotStreamResource,
        fence: DropFence,
        completed: &[String],
    ) -> Result<(), String> {
        let mut expected_offset = 0;
        let mut records = resource.records.iter().peekable();
        let max_batch_bytes = self.config.stream_store.batch_limits().max_batch_bytes;
        let restore_batch_bytes = RESTORE_BATCH_TARGET_BYTES.min(max_batch_bytes);
        while records.peek().is_some() {
            let mut batch = Vec::new();
            let mut bytes = 0usize;
            while let Some(record) = records.peek() {
                let event_bytes = record_bytes(record);
                if event_bytes > max_batch_bytes {
                    return Err(format!(
                        "Stream snapshot record for {} exceeds the batch byte limit",
                        resource.route
                    ));
                }
                let next_bytes = bytes.saturating_add(event_bytes);
                if batch.len() == RESTORE_BATCH_EVENTS
                    || (!batch.is_empty() && next_bytes > restore_batch_bytes)
                {
                    break;
                }
                batch.push(EventPayload {
                    body: bytes::Bytes::copy_from_slice(&record.body),
                    metadata: record
                        .metadata
                        .as_deref()
                        .map(bytes::Bytes::copy_from_slice),
                    discriminator: record.discriminator.clone().map(Into::into),
                });
                bytes = next_bytes;
                records.next();
            }
            let operation =
                self.dispatch_family_snapshot_command(Some(family), "snapshot restore", |reply| {
                    StreamDomainCommand::RestoreSnapshotBatch {
                        route: resource.route.clone(),
                        expected_offset,
                        fence,
                        events: batch,
                        reply,
                    }
                });
            expected_offset = operation.and_then(std::convert::identity).map_err(|error| {
                format!("Stream snapshot replay failed after resources {completed:?}; resource {} committed {expected_offset} of {} records: {error}",
                    resource.route, resource.records.len())
            })?;
        }
        Ok(())
    }

    /// Visit bounded chunks from one frozen committed-storage snapshot.
    ///
    /// # Errors
    /// Returns an error for an invalid selector, unprovisioned family, failed
    /// read, or failure reported by the receiver. A receiver error stops capture.
    pub fn visit_stream_snapshot(
        &self,
        selector: &SnapshotSelector,
        visit: impl FnMut(SnapshotStreamResource) -> Result<(), String>,
    ) -> Result<(), String> {
        if !self.family_families.contains(&selector.route_family()) {
            return Err("route family is not provisioned".to_string());
        }
        self.config.stream_store.visit_snapshot(selector, visit)
    }
}

/// Collects one resource's readable records below `next_offset`.
///
/// `read_from(from_offset, limit)` performs one bounded resource read.
#[cfg(test)]
pub(super) fn capture_resource_records(
    route: &str,
    next_offset: u64,
    mut read_from: impl FnMut(u64, u64) -> Result<(Vec<StreamReadItem>, ReadCursor), String>,
) -> Result<Vec<SnapshotStreamRecord>, String> {
    let mut records = Vec::new();
    let mut from_offset = 0_u64;
    while from_offset < next_offset {
        let (items, cursor) = read_from(from_offset, next_offset.saturating_sub(from_offset))?;
        for item in items {
            let StreamReadItem::Event(record) = item else {
                return Err(format!(
                    "Stream snapshot read returned a filtered marker for {route}"
                ));
            };
            if record.resource_offset >= next_offset {
                continue;
            }
            records.push(SnapshotStreamRecord {
                body: record.body.to_vec(),
                metadata: record.metadata.map(|value| value.to_vec()),
                discriminator: None,
            });
        }
        // A read reports no more only after scanning every remaining page, so
        // a removed tail below `next_offset` ends capture instead of stepping
        // one empty read per missing offset.
        if !cursor.has_more {
            break;
        }
        let next = cursor
            .last_resource_offset
            .checked_add(1)
            .ok_or_else(|| format!("Stream snapshot offset overflow for {route}"))?;
        if next <= from_offset {
            return Err(format!("Stream snapshot read made no progress for {route}"));
        }
        from_offset = next;
    }
    Ok(records)
}

impl StreamFamilyRuntime {
    pub(super) fn restore_snapshot_batch(
        &mut self,
        route: &str,
        expected_offset: u64,
        fence: DropFence,
        events: Vec<EventPayload>,
        reply: crossbeam_channel::Sender<Result<u64, String>>,
    ) {
        let Some((realm, area, name)) = parse_stream_resource_route(route) else {
            let _ = reply.send(Err(format!(
                "invalid Stream resource route in snapshot: {route}"
            )));
            return;
        };
        let family = self.core.family;
        let store = self.core.stream_store.clone();
        let key = StreamResourceScope {
            family,
            realm: realm.into(),
            area: area.into(),
            resource: name.into(),
        };
        self.commit_group.active.push(key.clone());
        let captured = store.capture_frontiers(family.as_u64(), std::iter::once((realm, area)));
        self.persist(move || {
            let result = captured.and_then(|()| {
                store.commit_records_fenced(
                    CommitRecordsParams {
                        family: family.as_u64(),
                        realm: &key.realm,
                        area: &key.area,
                        resource: &key.resource,
                        expected_resource_next_offset: expected_offset,
                        events: &events,
                        ingest_metadata: None,
                        mode: crate::domain::protocol::StreamWriteMode::Sync,
                    },
                    &[],
                    fence,
                )
            });
            Box::new(move |state| {
                state.commit_group.active.clear();
                store.release_frontiers(family.as_u64());
                let outcome = state.finish_restore(
                    (&key.realm, &key.area, &key.resource),
                    events.len(),
                    result,
                );
                state.service_watermark_timers();
                let _ = reply.send(outcome);
            })
        });
    }

    fn finish_restore(
        &mut self,
        (realm, area, name): (&str, &str, &str),
        count: usize,
        result: Result<crate::domain::store::CommitResponse, String>,
    ) -> Result<u64, String> {
        // Also after a failure, because the batch may have been stored.
        self.forget_cached_resource_end((realm, area, name));
        let commit = result.inspect_err(|error| self.core.recount_after_failed_commit(error))?;
        // Storage takes writes, so maintenance need not wait any longer.
        self.core.tick_recovery.end_compaction_pause();
        self.core.count_committed_events((realm, area, name), count);
        self.core.mark_committed_admin_snapshot_dirty();
        self.enqueue_watermark_commit(WatermarkCommit {
            checkpoints: commit.checkpoints,
            targets: crate::domain::sink::model::WatermarkTargets::both(),
            family: self.core.family,
            realm: realm.to_string(),
            area: area.to_string(),
            batch: crate::domain::protocol::BatchCommitted {
                first_area_offset: commit.first_area_offset,
                last_area_offset: commit.last_area_offset,
                first_realm_offset: commit.first_realm_offset,
                last_realm_offset: commit.last_realm_offset,
                first_global_offset: commit.first_global_offset,
                last_global_offset: commit.last_global_offset,
            },
        });
        Ok(commit.last_resource_offset.saturating_add(1))
    }

    /// An open append session keeps the end of its resource in memory. READ,
    /// LAST and its first APPEND must take the new end from storage.
    fn forget_cached_resource_end(&mut self, (realm, area, resource): (&str, &str, &str)) {
        let scope = StreamResourceScope {
            family: self.core.family,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
        };
        if let Some(actor) = self.core.actors.get_mut(&scope) {
            actor.forget_resource_end();
        }
    }
}

fn parse_stream_resource_route(route: &str) -> Option<(&str, &str, &str)> {
    let rest = route.strip_prefix("stream://")?;
    let (realm, rest) = rest.split_once('/')?;
    let (area, resource) = rest.split_once('/')?;
    if realm.is_empty() || area.is_empty() || resource.is_empty() || resource.contains('/') {
        return None;
    }
    Some((realm, area, resource))
}
