use super::model::{
    DecodedDefinitionRow, SchedulePersistenceError, ScheduleStore, BODY_PREFIX,
    BODY_VALUE_VERSION_V2, DEFINITION_PREFIX, DEFINITION_VALUE_VERSION_V3, PENDING_FIRE_PREFIX,
    PENDING_FIRE_VALUE_VERSION_V3,
};
use crate::domain::protocol::ScheduleDeliveryMode;
use crate::domain::route_grammar::{parse_concrete_schedule_route, ConcreteScheduleRoute};
use bytes::Bytes;
use fitz_storage::utils::storage_key::{self, DomainKeyspace};
use lexkey::{Encoder, LexKey};
use std::sync::Arc;

/// A family serves nothing else while storage holds its commit, so this is short.
const ROOM_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// After a refusal for lack of room, commits do not wait for this many times the
/// room wait. Otherwise the waits of queued requests and scans would add up.
const ROOM_WAIT_PAUSE: u32 = 10;

impl ScheduleStore {
    fn usize_to_u32_saturating(value: usize) -> u32 {
        u32::try_from(value).unwrap_or(u32::MAX)
    }

    pub fn new(db: Arc<cntryl_midge::Engine>) -> Self {
        Self::new_with_storage(fitz_storage::storage::FitzStorageEngine::new(db))
    }

    pub(crate) fn new_with_storage(db: fitz_storage::storage::FitzStorageEngine) -> Self {
        Self {
            db,
            unknown_commit_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            room_wait: ROOM_WAIT,
            no_room_since: Arc::default(),
            #[cfg(test)]
            commits_until_failure: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            refuse_next_commit: Arc::default(),
            #[cfg(test)]
            unknown_after_apply: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            fail_next_load: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            commits_to_delay: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            delayed_commits: Arc::new(std::sync::Mutex::new(Vec::new())),
        }
    }

    /// Clone this store for one route family. Each family counts its own
    /// unknown commit outcomes, so one family's timeout reloads no other.
    pub(crate) fn for_family(&self) -> Self {
        Self {
            unknown_commit_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            ..self.clone()
        }
    }

    /// This store, but storage may hold its commits for `room_wait`, whatever it
    /// refused before.
    pub(crate) fn with_room_wait(&self, room_wait: std::time::Duration) -> Self {
        Self {
            room_wait,
            no_room_since: Arc::default(),
            ..self.clone()
        }
    }

    /// How long the next commit may wait for room: not at all soon after
    /// storage refused one.
    pub(in crate::domain) fn next_room_wait(&self) -> std::time::Duration {
        let paused = self
            .no_room_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some_and(|refused| refused.elapsed() < self.room_wait * ROOM_WAIT_PAUSE);
        if paused {
            std::time::Duration::ZERO
        } else {
            self.room_wait
        }
    }

    /// Remember whether storage had room for a commit that could wait for
    /// `waited`. A refusal during the pause does not prolong it.
    pub(super) fn note_room(
        &self,
        waited: std::time::Duration,
        outcome: &Result<(), SchedulePersistenceError>,
    ) {
        let mut no_room_since = self
            .no_room_since
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match outcome {
            Ok(()) => *no_room_since = None,
            Err(error) if error.is_out_of_room() && !waited.is_zero() => {
                *no_room_since = Some(std::time::Instant::now());
            }
            Err(_) => {}
        }
    }

    #[must_use]
    pub(crate) fn unknown_commit_generation(&self) -> u64 {
        self.unknown_commit_generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn mark_unknown_commit_outcome(&self) {
        self.unknown_commit_generation
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }

    pub(crate) fn has_family(
        &self,
        family: fitz_core::runtime::routing::RouteFamily,
    ) -> Result<bool, SchedulePersistenceError> {
        self.db
            .list_column_families()
            .map(|families| {
                families
                    .iter()
                    .any(|candidate| candidate.id() == family.id())
            })
            .map_err(|error| SchedulePersistenceError::midge("list schedule families", error))
    }

    pub(super) fn schedule_key_suffix(key: &[u8]) -> &[u8] {
        storage_key::strip_domain_prefix(key, DomainKeyspace::Schedule).unwrap_or(key)
    }

    pub(super) fn encode_route_identity_into(
        encoder: &mut Encoder,
        route: &ConcreteScheduleRoute<'_>,
    ) {
        storage_key::encode_segment_into(encoder, route.area);
        storage_key::encode_segment_into(encoder, route.resource);
        encoder.encode_string_into(route.operation);
    }

    pub(super) fn decode_route_identity_from_suffix(
        realm: &str,
        suffix: &[u8],
    ) -> Result<String, String> {
        let mut parts = suffix.splitn(3, |byte| *byte == LexKey::SEPARATOR);
        let area = parts
            .next()
            .filter(|segment| !segment.is_empty())
            .ok_or_else(|| "Invalid schedule route identity".to_string())?;
        let resource = parts
            .next()
            .filter(|segment| !segment.is_empty())
            .ok_or_else(|| "Invalid schedule route identity".to_string())?;
        let operation = parts
            .next()
            .filter(|segment| !segment.is_empty())
            .ok_or_else(|| "Invalid schedule route identity".to_string())?;

        if operation.contains(&LexKey::SEPARATOR) {
            return Err("Invalid schedule route identity".to_string());
        }

        let area = std::str::from_utf8(area)
            .map_err(|e| format!("Invalid schedule area encoding: {e}"))?;
        let resource = std::str::from_utf8(resource)
            .map_err(|e| format!("Invalid schedule resource encoding: {e}"))?;
        let operation = std::str::from_utf8(operation)
            .map_err(|e| format!("Invalid schedule operation encoding: {e}"))?;

        let route = format!("schedule://{realm}/{area}/{resource}/{operation}");
        parse_concrete_schedule_route(&route)
            .map_err(|error| format!("Invalid persisted schedule route: {error}"))?;
        Ok(route)
    }

    pub(super) fn encode_route_key(
        route: &ConcreteScheduleRoute<'_>,
        suffix_prefix: &[u8],
    ) -> Vec<u8> {
        let mut key = storage_key::domain_marker_encoder(
            route.realm,
            DomainKeyspace::Schedule,
            suffix_prefix[0],
            route.area.len() + route.resource.len() + route.operation.len() + 2,
        );
        Self::encode_route_identity_into(&mut key, route);
        key.into_vec()
    }

    pub(super) fn encode_timed_route_key(
        timestamp_ms: u64,
        route: &ConcreteScheduleRoute<'_>,
        suffix_prefix: &[u8],
    ) -> Vec<u8> {
        let mut key = storage_key::domain_marker_encoder(
            route.realm,
            DomainKeyspace::Schedule,
            suffix_prefix[0],
            9 + route.area.len() + route.resource.len() + route.operation.len() + 2,
        );
        key.encode_bytes_into(&timestamp_ms.to_be_bytes());
        key.push_separator();
        Self::encode_route_identity_into(&mut key, route);
        key.into_vec()
    }

    pub(super) fn encode_prefixed_timed_route_key(
        timestamp_ms: u64,
        route: &str,
        suffix_prefix: &[u8],
    ) -> Vec<u8> {
        let route = parse_concrete_schedule_route(route)
            .expect("schedule storage key requires a concrete route");
        Self::encode_timed_route_key(timestamp_ms, &route, suffix_prefix)
    }

    #[cfg(test)]
    pub(crate) fn encode_definition_key(route: &str) -> Vec<u8> {
        Self::encode_route_key(
            &parse_concrete_schedule_route(route).expect("concrete test route"),
            DEFINITION_PREFIX,
        )
    }

    #[cfg(test)]
    pub(crate) fn encode_body_key(route: &str) -> Vec<u8> {
        Self::encode_route_key(
            &parse_concrete_schedule_route(route).expect("concrete test route"),
            BODY_PREFIX,
        )
    }

    pub(crate) fn encode_pending_fire_key(fire_ms: u64, route: &str) -> Vec<u8> {
        Self::encode_prefixed_timed_route_key(fire_ms, route, PENDING_FIRE_PREFIX)
    }

    pub(super) fn decode_definition_key(key: &[u8]) -> Result<String, String> {
        let Some((realm, suffix)) = storage_key::split_domain_key(key, DomainKeyspace::Schedule)
        else {
            return Err("Invalid schedule definition key prefix".to_string());
        };
        if !suffix.starts_with(DEFINITION_PREFIX) {
            return Err("Invalid schedule definition key prefix".to_string());
        }

        Self::decode_route_identity_from_suffix(realm, &suffix[DEFINITION_PREFIX.len()..])
    }

    pub(super) fn decode_body_key(key: &[u8]) -> Result<String, String> {
        let Some((realm, suffix)) = storage_key::split_domain_key(key, DomainKeyspace::Schedule)
        else {
            return Err("Invalid schedule body key prefix".to_string());
        };
        if !suffix.starts_with(BODY_PREFIX) {
            return Err("Invalid schedule body key prefix".to_string());
        }

        Self::decode_route_identity_from_suffix(realm, &suffix[BODY_PREFIX.len()..])
    }

    pub(super) fn decode_due_key_with_prefix(
        key: &[u8],
        prefix: &[u8],
    ) -> Result<(u64, String), String> {
        let Some((realm, suffix)) = storage_key::split_domain_key(key, DomainKeyspace::Schedule)
        else {
            return Err("Invalid schedule due key prefix".to_string());
        };
        if !suffix.starts_with(prefix) {
            return Err("Invalid schedule due key prefix".to_string());
        }

        let remaining = &suffix[prefix.len()..];
        if remaining.len() < 9 {
            return Err("Schedule due key too short".to_string());
        }
        if remaining[8] != LexKey::SEPARATOR {
            return Err("Missing time/route separator".to_string());
        }

        let fire_ms = u64::from_be_bytes(remaining[0..8].try_into().unwrap());
        let route = Self::decode_route_identity_from_suffix(realm, &remaining[9..])?;

        Ok((fire_ms, route))
    }

    pub(super) fn decode_pending_fire_key(key: &[u8]) -> Result<(u64, String), String> {
        Self::decode_due_key_with_prefix(key, PENDING_FIRE_PREFIX)
    }

    pub(super) fn encode_definition_metadata_value(
        next_fire_ms: u64,
        last_fire_ms: Option<u64>,
        executions_total: u64,
    ) -> Vec<u8> {
        let mut value = Vec::with_capacity(1 + 8 + 8 + 8);
        value.push(DEFINITION_VALUE_VERSION_V3);
        value.extend_from_slice(&next_fire_ms.to_be_bytes());
        value.extend_from_slice(&last_fire_ms.unwrap_or(0).to_be_bytes());
        value.extend_from_slice(&executions_total.to_be_bytes());
        value
    }

    pub(super) fn encode_definition_body_value(
        cron: &str,
        delivery_mode: ScheduleDeliveryMode,
        payload: &Bytes,
    ) -> Vec<u8> {
        let mut value = Vec::with_capacity(2 + 4 + cron.len() + 4 + payload.len());
        value.push(BODY_VALUE_VERSION_V2);
        value.push(delivery_mode as u8);
        value.extend_from_slice(&Self::usize_to_u32_saturating(cron.len()).to_be_bytes());
        value.extend_from_slice(cron.as_bytes());
        value.extend_from_slice(&Self::usize_to_u32_saturating(payload.len()).to_be_bytes());
        value.extend_from_slice(payload);
        value
    }

    pub(super) fn decode_definition_value(value: &[u8]) -> Result<DecodedDefinitionRow, String> {
        if value.is_empty() {
            return Err("Schedule definition value too short".to_string());
        }

        match value[0] {
            DEFINITION_VALUE_VERSION_V3 => {
                if value.len() != 25 {
                    return Err("Schedule definition metadata value has invalid length".to_string());
                }

                let next_fire_ms = u64::from_be_bytes(value[1..9].try_into().unwrap());
                let last_fire_ms = u64::from_be_bytes(value[9..17].try_into().unwrap());
                let executions_total = u64::from_be_bytes(value[17..25].try_into().unwrap());
                Ok(DecodedDefinitionRow {
                    next_fire_ms,
                    last_fire_ms: (last_fire_ms != 0).then_some(last_fire_ms),
                    executions_total,
                })
            }
            other => Err(format!(
                "Unsupported schedule definition value version: {other}"
            )),
        }
    }

    pub(super) fn decode_definition_body_value(
        value: &[u8],
    ) -> Result<(String, ScheduleDeliveryMode, Bytes), String> {
        if value.is_empty() {
            return Err("Schedule definition body value too short".to_string());
        }

        match value[0] {
            BODY_VALUE_VERSION_V2 => {
                if value.len() < 10 {
                    return Err("Schedule definition body value too short".to_string());
                }

                let (delivery_mode, length_start) = (ScheduleDeliveryMode::try_from(value[1])?, 2);
                let cron_len =
                    u32::from_be_bytes(value[length_start..length_start + 4].try_into().unwrap())
                        as usize;
                let cron_start = length_start + 4;
                let cron_end = cron_start + cron_len;
                if value.len() < cron_end + 4 {
                    return Err("Schedule definition body value truncated before cron".to_string());
                }

                let cron = String::from_utf8(value[cron_start..cron_end].to_vec())
                    .map_err(|e| format!("Invalid cron encoding: {e}"))?;
                let payload_len =
                    u32::from_be_bytes(value[cron_end..cron_end + 4].try_into().unwrap()) as usize;
                let payload_start = cron_end + 4;
                let payload_end = payload_start + payload_len;
                if value.len() != payload_end {
                    return Err(
                        "Schedule definition body value has invalid payload length".to_string()
                    );
                }

                Ok((
                    cron,
                    delivery_mode,
                    Bytes::copy_from_slice(&value[payload_start..payload_end]),
                ))
            }
            other => Err(format!(
                "Unsupported schedule definition body value version: {other}"
            )),
        }
    }

    pub(super) fn encode_pending_fire_value(
        payload: &Bytes,
        claimed_at_ms: u64,
        delivery_mode: ScheduleDeliveryMode,
    ) -> Vec<u8> {
        let mut value = Vec::with_capacity(2 + std::mem::size_of::<u64>() + payload.len());
        value.push(PENDING_FIRE_VALUE_VERSION_V3);
        value.extend_from_slice(&claimed_at_ms.to_le_bytes());
        value.push(delivery_mode as u8);
        value.extend_from_slice(payload);
        value
    }

    pub(super) fn decode_pending_fire_value(
        value: &[u8],
    ) -> Result<(u64, ScheduleDeliveryMode, Bytes), String> {
        if value.is_empty() {
            return Err("Schedule pending fire value too short".to_string());
        }

        match value[0] {
            PENDING_FIRE_VALUE_VERSION_V3 => {
                if value.len() < 10 {
                    return Err("Schedule pending fire value missing delivery mode".to_string());
                }
                let claimed_at_ms = u64::from_le_bytes(value[1..9].try_into().unwrap());
                let delivery_mode = ScheduleDeliveryMode::try_from(value[9])?;
                Ok((
                    claimed_at_ms,
                    delivery_mode,
                    Bytes::copy_from_slice(&value[10..]),
                ))
            }
            other => Err(format!(
                "Unsupported schedule pending fire value version: {other}"
            )),
        }
    }

    pub(super) fn put_definition_metadata(
        txn: &mut cntryl_midge::Transaction,
        route: &ConcreteScheduleRoute<'_>,
        next_fire_ms: u64,
        last_fire_ms: Option<u64>,
        executions_total: u64,
    ) -> Result<(), SchedulePersistenceError> {
        txn.put(
            Self::encode_route_key(route, DEFINITION_PREFIX),
            Self::encode_definition_metadata_value(next_fire_ms, last_fire_ms, executions_total),
            None,
        )
        .map_err(|error| SchedulePersistenceError::midge("put schedule definition failed", error))
    }

    pub(super) fn put_definition_body(
        txn: &mut cntryl_midge::Transaction,
        route: &ConcreteScheduleRoute<'_>,
        cron: &str,
        delivery_mode: ScheduleDeliveryMode,
        payload: &Bytes,
    ) -> Result<(), String> {
        txn.put(
            Self::encode_route_key(route, BODY_PREFIX),
            Self::encode_definition_body_value(cron, delivery_mode, payload),
            None,
        )
        .map_err(|e| format!("put schedule body failed: {e:?}"))
    }
}
