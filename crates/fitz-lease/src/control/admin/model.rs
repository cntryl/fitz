use crate::calendar::Calendar;
use crate::domain::protocol::{session_scoped_parts, LeaseKey};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// One held lease, shared by the family that owns it and the admin read model.
///
/// A renewal updates it in place, and it is formatted only when an admin reads
/// it. Expiry is descriptive here: the owning family decides when a lease ends.
#[derive(Debug)]
pub(crate) struct LeaseRecord {
    /// Session-scoped owner.
    pub(crate) owner_id: String,
    pub(crate) fencing_token: u64,
    pub(crate) acquired_at: Instant,
    /// Expiry as microseconds after `acquired_at`, since no atomic holds an
    /// [`Instant`].
    lifetime_micros: AtomicU64,
    renewals: AtomicUsize,
}

fn lifetime_micros(acquired_at: Instant, expiry: Instant) -> u64 {
    let lifetime = expiry.saturating_duration_since(acquired_at);
    u64::try_from(lifetime.as_micros()).unwrap_or(u64::MAX)
}

impl LeaseRecord {
    pub(crate) fn new(
        owner_id: String,
        fencing_token: u64,
        acquired_at: Instant,
        expiry: Instant,
    ) -> Self {
        Self {
            owner_id,
            fencing_token,
            acquired_at,
            lifetime_micros: AtomicU64::new(lifetime_micros(acquired_at, expiry)),
            renewals: AtomicUsize::new(0),
        }
    }

    pub(crate) fn renew(&self, expiry: Instant) {
        self.lifetime_micros
            .store(lifetime_micros(self.acquired_at, expiry), Ordering::Relaxed);
        self.renewals.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn renewals(&self) -> usize {
        self.renewals.load(Ordering::Relaxed)
    }

    pub(crate) fn to_info(&self, key: &LeaseKey, calendar: &Calendar) -> LeaseInfo {
        let lifetime = Duration::from_micros(self.lifetime_micros.load(Ordering::Relaxed));
        let (session_id, owner_id) = session_scoped_parts(&self.owner_id);
        let mut info = LeaseInfo::snapshot(
            key.family.as_u64(),
            key.realm(),
            key.area(),
            key.resource(),
            session_id,
            &calendar.rfc3339(self.acquired_at),
            calendar.rfc3339(self.acquired_at + lifetime),
            self.renewals(),
            self.fencing_token,
        );
        info.owner_id = owner_id.to_string();
        info
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_info(info: &LeaseInfo, calendar: &Calendar) -> Self {
        let owner = if info.owner_id.is_empty() {
            info.owner_session_id.clone()
        } else {
            format!("session:{}:{}", info.owner_session_id, info.owner_id)
        };
        let record = Self::new(
            owner,
            info.fencing_token,
            calendar.instant(&info.acquired_at),
            calendar.instant(&info.expires_at),
        );
        record.renewals.store(info.renewals, Ordering::Relaxed);
        record
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseInfo {
    pub route_family: u64,
    pub realm: String,
    pub area: String,
    pub resource: String,
    /// The owner id that the holding client sent with its acquire.
    #[serde(default)]
    pub owner_id: String,
    /// The broker session that holds the lease, as `/sessions` names it.
    pub owner_session_id: String,
    pub acquired_at: String,
    pub expires_at: String,
    pub renewals: usize,
    pub fencing_token: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseWaiterInfo {
    pub route_family: u64,
    pub realm: String,
    pub area: String,
    pub resource: String,
    pub owner_id: String,
    pub session_id: String,
    pub queued_token: u64,
    pub expires_at: String,
}

impl LeaseInfo {
    /// Names the holder for people: the owner id, when there is one, and the
    /// session.
    #[must_use]
    pub fn holder(&self) -> String {
        let session = &self.owner_session_id;
        if self.owner_id.is_empty() {
            format!("session {session}")
        } else {
            format!("{} (session {session})", self.owner_id)
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn snapshot(
        route_family: u64,
        realm: &str,
        area: &str,
        resource: &str,
        owner_session_id: &str,
        acquired_at: &str,
        expires_at: String,
        renewals: usize,
        fencing_token: u64,
    ) -> Self {
        Self {
            route_family,
            realm: realm.to_string(),
            area: area.to_string(),
            resource: resource.to_string(),
            owner_id: String::new(),
            owner_session_id: owner_session_id.to_string(),
            acquired_at: acquired_at.to_string(),
            expires_at,
            renewals,
            fencing_token,
        }
    }
}
