use super::budget::{Budget, Reservation};
use crate::domain::prepared_filter::{
    limit_error, FilterAdmission, PreparedFilter, MAX_FILTER_BYTES,
};
use crate::domain::protocol::{StreamClientError, StreamClientErrorKind};
use crate::domain::route_grammar::{cursor_fingerprint_bytes, StreamRouteShape};
use bytes::Bytes;
use fitz_core::observability::{global::metrics, metrics::GaugeShare};
use fitz_core::runtime::routing::RouteFamily;
use fitz_core::utils::byte_size::ByteSizeUnit;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

type Handle = [u8; 16];

#[derive(Debug)]
pub(super) struct FilterRegistration {
    pub(super) handle: Handle,
    pub(super) inserted: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct StreamReadFilterLimits {
    entries: usize,
    session_bytes: usize,
    broker_bytes: usize,
}

impl Default for StreamReadFilterLimits {
    fn default() -> Self {
        Self {
            entries: 256,
            session_bytes: 16 * 1024 * 1024,
            broker_bytes: 64 * 1024 * 1024,
        }
    }
}

impl StreamReadFilterLimits {
    /// # Errors
    /// Returns an error for invalid or inconsistent filter limits.
    pub fn from_lookup(
        lookup: impl Fn(&str) -> Result<String, std::env::VarError>,
    ) -> Result<Self, String> {
        let defaults = Self::default();
        let entries = match lookup("FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION") {
            Err(std::env::VarError::NotPresent) => defaults.entries,
            value => value
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|&value| value > 0)
                .ok_or("FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION must be a positive integer")?,
        };
        let session_bytes = ByteSizeUnit::Mib
            .read("FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB", &lookup, 1)?
            .unwrap_or(defaults.session_bytes);
        let broker_bytes = ByteSizeUnit::Mib
            .read("FITZ_STREAM_READ_FILTER_BUDGET_MIB", &lookup, 1)?
            .unwrap_or(defaults.broker_bytes);
        if session_bytes > broker_bytes {
            return Err("The Stream READ filter budget per session exceeds the broker-wide budget (FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB and FITZ_STREAM_READ_FILTER_BUDGET_MIB)".to_string());
        }
        let limits = Self {
            entries,
            session_bytes,
            broker_bytes,
        };
        Ok(limits)
    }
}

#[derive(Clone)]
pub(super) struct SharedReadFilterBudget {
    limits: StreamReadFilterLimits,
    bytes: Budget,
    epoch: [u8; 8],
    next_id: Arc<AtomicU64>,
}

impl SharedReadFilterBudget {
    pub(super) fn new(limits: StreamReadFilterLimits) -> Result<Self, String> {
        let mut epoch = [0; 8];
        getrandom::fill(&mut epoch)
            .map_err(|error| format!("Stream filter handle epoch: {error}"))?;
        Ok(Self {
            limits,
            bytes: Budget::new(limits.broker_bytes),
            epoch,
            next_id: Arc::new(AtomicU64::new(1)),
        })
    }

    fn next_handle(&self) -> Result<Handle, StreamClientError> {
        let id = self
            .next_id
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| limit_error())?;
        let mut handle = [0; 16];
        handle[..8].copy_from_slice(&self.epoch);
        handle[8..].copy_from_slice(&id.to_be_bytes());
        Ok(handle)
    }
}

struct Registration {
    pins: usize,
    retired: bool,
    filter: Arc<PreparedFilter>,
    last_selector: Option<(Box<str>, u64)>,
    bytes: Reservation,
}

#[derive(Default)]
struct SessionFilters {
    by_handle: HashMap<Handle, Registration>,
    by_encoding: HashMap<Bytes, Handle>,
    bytes: usize,
}

pub(super) struct ReadFilterRegistry {
    shared: SharedReadFilterBudget,
    sessions: HashMap<u64, SessionFilters>,
    entries: usize,
    bytes: usize,
    entry_gauge: GaugeShare,
    byte_gauge: GaugeShare,
}

impl ReadFilterRegistry {
    pub(super) fn new(shared: SharedReadFilterBudget) -> Self {
        let collector = metrics();
        Self {
            shared,
            sessions: HashMap::new(),
            entries: 0,
            bytes: 0,
            entry_gauge: GaugeShare::new((*collector).clone(), "fitz_stream_read_filters"),
            byte_gauge: GaugeShare::new(
                (*collector).clone(),
                "fitz_stream_read_filter_charged_bytes",
            ),
        }
    }

    pub(super) fn register(
        &mut self,
        owner: u64,
        encoding: &[u8],
    ) -> Result<FilterRegistration, StreamClientError> {
        let result = self.try_register(owner, encoding);
        if matches!(&result, Err(error) if error.kind == StreamClientErrorKind::FilterRegistrationLimit)
        {
            fitz_core::observability::counter_inc("fitz_stream_read_filter_limit_total");
        }
        result
    }

    fn try_register(
        &mut self,
        owner: u64,
        encoding: &[u8],
    ) -> Result<FilterRegistration, StreamClientError> {
        if encoding.len() > MAX_FILTER_BYTES {
            return Err(limit_error());
        }
        let existing = self.sessions.get(&owner);
        if let Some(handle) = existing.and_then(|session| session.by_encoding.get(encoding)) {
            fitz_core::observability::counter_inc("fitz_stream_read_filter_reused_total");
            return Ok(FilterRegistration {
                handle: *handle,
                inserted: false,
            });
        }
        if existing.is_some_and(|session| session.by_handle.len() >= self.shared.limits.entries) {
            return Err(limit_error());
        }
        let admission = FilterAdmission::inspect(encoding)?;
        let charge = admission.charge;
        if charge
            > self
                .shared
                .limits
                .session_bytes
                .saturating_sub(existing.map_or(0, |session| session.bytes))
        {
            return Err(limit_error());
        }
        let bytes = self.shared.bytes.reserve(charge).ok_or_else(limit_error)?;
        let filter = Arc::new(admission.prepare(encoding)?);
        let handle = self.shared.next_handle()?;
        let session = self.sessions.entry(owner).or_default();
        session.by_encoding.insert(filter.encoding.clone(), handle);
        session.by_handle.insert(
            handle,
            Registration {
                pins: 0,
                retired: false,
                filter,
                last_selector: None,
                bytes,
            },
        );
        session.bytes += charge;
        self.entries += 1;
        self.bytes += charge;
        self.update_gauges();
        fitz_core::observability::counter_inc("fitz_stream_read_filter_registered_total");
        Ok(FilterRegistration {
            handle,
            inserted: true,
        })
    }

    pub(super) fn pin(&mut self, owner: u64, handle: Handle, resuming: bool) -> bool {
        let Some(entry) = self
            .sessions
            .get_mut(&owner)
            .and_then(|s| s.by_handle.get_mut(&handle))
        else {
            return false;
        };
        if entry.retired && !resuming {
            return false;
        }
        entry.pins += 1;
        true
    }

    pub(super) fn unpin(&mut self, owner: u64, handle: Handle) {
        let Some(entry) = self
            .sessions
            .get_mut(&owner)
            .and_then(|s| s.by_handle.get_mut(&handle))
        else {
            return;
        };
        entry.pins -= 1;
        if entry.pins == 0 && entry.retired {
            self.release(owner, handle);
        }
    }

    pub(super) fn get(
        &mut self,
        owner: u64,
        handle: Handle,
        family: RouteFamily,
        route: &str,
        resuming: bool,
        shape: &StreamRouteShape<'_>,
    ) -> Result<(Arc<PreparedFilter>, Option<u64>), StreamClientError> {
        let Some(entry) = self
            .sessions
            .get_mut(&owner)
            .and_then(|session| session.by_handle.get_mut(&handle))
            .filter(|entry| resuming || !entry.retired)
        else {
            fitz_core::observability::counter_inc(
                "fitz_stream_read_filter_invalid_reference_total",
            );
            return Err(Self::invalid_reference());
        };
        let fingerprint = matches!(
            shape,
            StreamRouteShape::Global
                | StreamRouteShape::GlobalFilterArea { .. }
                | StreamRouteShape::GlobalFilterResource { .. }
                | StreamRouteShape::GlobalFilterAreaResource { .. }
        )
        .then(|| {
            if let Some((cached_route, fingerprint)) = &entry.last_selector {
                if cached_route.as_ref() == route {
                    return *fingerprint;
                }
            }
            let fingerprint = cursor_fingerprint_bytes(family, shape, &entry.filter.encoding);
            entry.last_selector = Some((route.into(), fingerprint));
            fingerprint
        });
        Ok((entry.filter.clone(), fingerprint))
    }

    pub(super) fn invalid_reference() -> StreamClientError {
        StreamClientError::new(
            StreamClientErrorKind::FilterReferenceInvalid,
            "Unknown Stream read filter reference",
        )
    }

    pub(super) fn release(&mut self, owner: u64, handle: Handle) {
        let Some(session) = self.sessions.get_mut(&owner) else {
            return;
        };
        let Some(entry) = session.by_handle.get_mut(&handle) else {
            return;
        };
        if !entry.retired {
            session.by_encoding.remove(entry.filter.encoding.as_ref());
        }
        if entry.pins > 0 {
            entry.retired = true;
            return;
        }
        let entry = session
            .by_handle
            .remove(&handle)
            .expect("checked registration");
        let charge = entry.bytes.amount();
        session.bytes -= charge;
        self.entries -= 1;
        self.bytes -= charge;
        if session.by_handle.is_empty() {
            self.sessions.remove(&owner);
            shrink_sparse(&mut self.sessions);
        } else {
            shrink_sparse(&mut session.by_handle);
            shrink_sparse(&mut session.by_encoding);
        }
        self.update_gauges();
    }

    pub(super) fn remove_session(&mut self, owner: u64) {
        if let Some(session) = self.sessions.remove(&owner) {
            self.entries -= session.by_handle.len();
            self.bytes -= session.bytes;
            shrink_sparse(&mut self.sessions);
            self.update_gauges();
        }
    }

    fn update_gauges(&self) {
        self.entry_gauge
            .set(super::model::usize_to_u64_saturating(self.entries));
        self.byte_gauge
            .set(super::model::usize_to_u64_saturating(self.bytes));
    }
}

fn shrink_sparse<K: std::hash::Hash + Eq, V>(map: &mut HashMap<K, V>) {
    if map.len() <= map.capacity() / 4 {
        map.shrink_to_fit();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{StreamFilterClause, StreamFilterSet};

    fn encoding(text: &str) -> Vec<u8> {
        StreamFilterSet {
            clauses: vec![StreamFilterClause::NotEquals(text.to_owned())],
        }
        .encode()
    }

    #[test]
    fn should_read_filter_budgets_in_whole_mib() {
        // Arrange
        let lookup = |name: &str| match name {
            "FITZ_STREAM_MAX_READ_FILTERS_PER_SESSION" => Ok("1024".to_owned()),
            "FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB" => Ok("256".to_owned()),
            "FITZ_STREAM_READ_FILTER_BUDGET_MIB" => Ok("768".to_owned()),
            _ => Err(std::env::VarError::NotPresent),
        };

        // Act
        let limits = StreamReadFilterLimits::from_lookup(lookup).unwrap();

        // Assert
        assert_eq!(limits.entries, 1024);
        assert_eq!(limits.session_bytes, 256 * 1024 * 1024);
        assert_eq!(limits.broker_bytes, 768 * 1024 * 1024);
    }

    #[test]
    fn should_reject_a_session_budget_above_the_broker_budget() {
        // Arrange
        let lookup = |name: &str| match name {
            "FITZ_STREAM_READ_FILTER_BUDGET_PER_SESSION_MIB" => Ok("2".to_owned()),
            "FITZ_STREAM_READ_FILTER_BUDGET_MIB" => Ok("1".to_owned()),
            _ => Err(std::env::VarError::NotPresent),
        };

        // Act
        let result = StreamReadFilterLimits::from_lookup(lookup);

        // Assert
        assert!(result.unwrap_err().contains("exceeds"));
    }

    #[test]
    fn should_reuse_a_registration_at_the_entry_limit() {
        // Arrange
        let shared = SharedReadFilterBudget::new(StreamReadFilterLimits {
            entries: 1,
            ..Default::default()
        })
        .unwrap();
        let mut registry = ReadFilterRegistry::new(shared);
        let filter = encoding("orders");
        let original = registry.register(1, &filter).unwrap();

        // Act
        let repeated = registry.register(1, &filter).unwrap();

        // Assert
        assert_eq!(original.handle, repeated.handle);
        assert_eq!(registry.entries, 1);
    }

    #[test]
    fn should_refuse_a_distinct_filter_at_the_session_byte_limit() {
        // Arrange
        let filter = encoding("orders");
        let limit = FilterAdmission::inspect(&filter).unwrap().charge;
        let shared = SharedReadFilterBudget::new(StreamReadFilterLimits {
            session_bytes: limit,
            ..Default::default()
        })
        .unwrap();
        let mut registry = ReadFilterRegistry::new(shared);
        registry.register(1, &filter).unwrap();

        // Act
        let result = registry.register(1, &encoding("others"));

        // Assert
        assert_eq!(
            result.unwrap_err().kind,
            StreamClientErrorKind::FilterRegistrationLimit
        );
        assert_eq!(registry.bytes, limit);
    }

    #[test]
    fn should_hold_retired_filter_charge_until_the_last_deferred_read_returns() {
        // Arrange
        let filter = encoding("orders");
        let limit = FilterAdmission::inspect(&filter).unwrap().charge;
        let budget = SharedReadFilterBudget::new(StreamReadFilterLimits {
            broker_bytes: limit,
            ..Default::default()
        })
        .unwrap();
        let mut registry = ReadFilterRegistry::new(budget);
        let handle = registry.register(1, &filter).unwrap().handle;
        assert!(registry.pin(1, handle, false));
        assert!(registry.pin(1, handle, false));

        // Act
        registry.release(1, handle);
        registry.unpin(1, handle);
        let held = registry.bytes;
        let unavailable = registry.register(2, &filter).is_err();
        let retired = !registry.pin(1, handle, false);
        registry.unpin(1, handle);

        // Assert
        assert_eq!(held, limit);
        assert!(unavailable && retired);
        assert_eq!(registry.bytes, 0);
        assert!(registry.register(2, &filter).is_ok());
    }

    #[test]
    fn should_reclaim_broker_budget_on_disconnect() {
        // Arrange
        let filter = encoding("orders");
        let limit = FilterAdmission::inspect(&filter).unwrap().charge;
        let shared = SharedReadFilterBudget::new(StreamReadFilterLimits {
            session_bytes: limit,
            broker_bytes: limit,
            ..Default::default()
        })
        .unwrap();
        let mut first = ReadFilterRegistry::new(shared.clone());
        let mut second = ReadFilterRegistry::new(shared);
        first.register(1, &filter).unwrap();
        assert!(second.register(2, &filter).is_err());

        // Act
        first.remove_session(1);

        // Assert
        assert!(second.register(2, &filter).is_ok());
    }

    #[test]
    fn should_bound_concurrent_registration_across_families() {
        // Arrange
        let filter = encoding("orders");
        let limit = FilterAdmission::inspect(&filter).unwrap().charge;
        let shared = SharedReadFilterBudget::new(StreamReadFilterLimits {
            session_bytes: limit,
            broker_bytes: limit,
            ..Default::default()
        })
        .unwrap();
        let barrier = std::sync::Barrier::new(2);

        // Act
        let admissions = std::thread::scope(|scope| {
            (1..=2)
                .map(|owner| {
                    let mut registry = ReadFilterRegistry::new(shared.clone());
                    let filter = &filter;
                    let barrier = &barrier;
                    scope.spawn(move || {
                        let admitted = registry.register(owner, filter).is_ok();
                        barrier.wait();
                        admitted
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect::<Vec<_>>()
        });

        // Assert
        assert_eq!(
            admissions.into_iter().filter(|admitted| *admitted).count(),
            1
        );
    }
}
