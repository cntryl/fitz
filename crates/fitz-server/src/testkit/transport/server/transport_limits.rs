//! Small transport limits, and domains that are busy for a while.

use super::TestServer;
use crate::api::buffer_budget::TransportLimits;
use crate::api::ingress::IngressConfig;
use crate::boot::runtime::MIN_MAX_MESSAGE_BYTES;
use crate::runtime::{DeliveryError, Envelope, MailboxSink};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::Duration;

/// The message limit of a test server, and the byte limits that follow from it
/// unless the test has its own.
pub(super) struct FrameLimits {
    pub(super) max_message_bytes: usize,
    transport: Option<TransportLimits>,
    write_timeout: Option<Duration>,
}

impl From<usize> for FrameLimits {
    fn from(max_message_bytes: usize) -> Self {
        Self {
            max_message_bytes,
            transport: None,
            write_timeout: None,
        }
    }
}

impl FrameLimits {
    pub(super) fn apply(&self, config: IngressConfig) -> IngressConfig {
        let config = match self.transport {
            Some(limits) => config.with_transport_limits(limits),
            None => config,
        };
        match self.write_timeout {
            Some(timeout) => config.with_write_timeout(timeout),
            None => config,
        }
    }
}

struct StalledSink {
    inner: Arc<dyn MailboxSink>,
    released: crossbeam_channel::Receiver<()>,
}

impl MailboxSink for StalledSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        // Nothing is ever sent: the wait ends when the test drops its handle,
        // which it also does when it fails.
        let _ = self.released.recv();
        self.inner.deliver(envelope)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.inner.deliver_high_priority(envelope)
    }
}

/// Requests to the domain wait until this handle is dropped, and each session
/// waits with its first one.
#[doc(hidden)]
#[must_use = "dropping this handle lets the domain continue"]
pub struct StalledDomain {
    _release: crossbeam_channel::Sender<()>,
}

struct BacklogSink {
    inner: Arc<dyn MailboxSink>,
    /// `None` when requests go straight to the domain again.
    waiting: Mutex<Option<Vec<Envelope>>>,
}

impl MailboxSink for BacklogSink {
    fn deliver(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        let mut waiting = self.waiting.lock();
        match waiting.as_mut() {
            Some(waiting) => {
                waiting.push(envelope);
                Ok(())
            }
            None => self.inner.deliver(envelope),
        }
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.inner.deliver_high_priority(envelope)
    }
}

/// Requests pile up as in the mailbox of a busy domain, so their sessions go on.
/// Dropping this handle passes them to the domain in order.
#[doc(hidden)]
#[must_use = "dropping this handle lets the domain continue"]
pub struct DomainBacklog(Arc<BacklogSink>);

impl DomainBacklog {
    /// How many requests wait.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.0.waiting.lock().as_ref().map_or(0, Vec::len)
    }
}

impl Drop for DomainBacklog {
    fn drop(&mut self) {
        // Later requests wait for the lock, so they do not overtake these.
        let mut waiting = self.0.waiting.lock();
        for envelope in waiting.take().into_iter().flatten() {
            let _ = self.0.inner.deliver(envelope);
        }
    }
}

impl TestServer {
    /// Start an authenticated memory server where each direction of a session may
    /// hold `session_bytes` of frames, and one route family alone can fill
    /// `shared_bytes`. The message limit is the smallest that the broker accepts,
    /// or half of `session_bytes` if that is more.
    ///
    /// # Errors
    ///
    /// Returns an error if the runtime or listeners cannot be initialized.
    pub async fn start_with_transport_limits(
        realms: &[(&str, u32)],
        session_bytes: usize,
        shared_bytes: usize,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_options_and_message_limit(
            true,
            None,
            crate::boot::runtime::StorageMode::Memory,
            false,
            crate::domains::stream::StreamStorageLayout::default(),
            Vec::new(),
            realms.iter().map(|(_, family)| *family).collect(),
            realms
                .iter()
                .map(|(realm, family)| ((*realm).to_owned(), *family))
                .collect(),
            FrameLimits {
                max_message_bytes: MIN_MAX_MESSAGE_BYTES.max(session_bytes / 2),
                transport: Some(TransportLimits::new(session_bytes, shared_bytes)),
                write_timeout: None,
            },
            crate::domains::queue::retention::QueueRetention::default(),
            None,
            None,
        )
        .await
    }

    /// Start a memory server that ends a connection after `write_timeout` when its
    /// client takes nothing of a waiting write.
    ///
    /// # Errors
    ///
    /// Returns an error if the runtime or listeners cannot be initialized.
    pub async fn start_with_write_timeout(
        write_timeout: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        Self::start_with_options_and_message_limit(
            false,
            None,
            crate::boot::runtime::StorageMode::Memory,
            false,
            crate::domains::stream::StreamStorageLayout::default(),
            Vec::new(),
            vec![1],
            super::default_test_route_family_mappings(),
            FrameLimits {
                write_timeout: Some(write_timeout),
                ..FrameLimits::from(16_777_216)
            },
            crate::domains::queue::retention::QueueRetention::default(),
            None,
            None,
        )
        .await
    }

    /// Bytes of the frames that both listeners hold now, without those that each
    /// session may always hold.
    #[must_use]
    pub fn transport_bytes_held(&self) -> usize {
        self.transport_budget.held()
    }

    /// Lets every request to `domain` wait.
    ///
    /// # Errors
    ///
    /// Returns an error when this server has no such domain.
    #[doc(hidden)]
    pub fn stall_domain(&self, domain: &'static str) -> Result<StalledDomain, String> {
        let inner = self.domain_sink(domain)?;
        let (release, released) = crossbeam_channel::bounded(0);
        let stalled = Arc::new(StalledSink { inner, released });
        self.runtime
            .router()
            .register_domain_pattern(domain, stalled);
        Ok(StalledDomain { _release: release })
    }

    /// Lets the requests to `domain` pile up.
    ///
    /// # Errors
    ///
    /// Returns an error when this server has no such domain.
    #[doc(hidden)]
    pub fn hold_domain_requests(&self, domain: &'static str) -> Result<DomainBacklog, String> {
        let backlog = Arc::new(BacklogSink {
            inner: self.domain_sink(domain)?,
            waiting: Mutex::new(Some(Vec::new())),
        });
        self.runtime
            .router()
            .register_domain_pattern(domain, backlog.clone());
        Ok(DomainBacklog(backlog))
    }

    fn domain_sink(&self, domain: &str) -> Result<Arc<dyn MailboxSink>, String> {
        self.runtime
            .router()
            .resolve_domain_sink_for_tests(domain)
            .ok_or_else(|| format!("{domain} sink is not registered"))
    }
}
