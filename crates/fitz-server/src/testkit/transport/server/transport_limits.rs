//! Small transport limits, and a domain that takes no requests for a while.

use super::TestServer;
use crate::api::buffer_budget::TransportLimits;
use crate::api::ingress::IngressConfig;
use crate::runtime::{DeliveryError, Envelope, MailboxSink};
use std::sync::Arc;
use std::time::Duration;

const STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// The message limit of a test server, and the byte limits that follow from it
/// unless the test has its own.
pub(super) struct FrameLimits {
    pub(super) max_message_bytes: usize,
    transport: Option<TransportLimits>,
}

impl From<usize> for FrameLimits {
    fn from(max_message_bytes: usize) -> Self {
        Self {
            max_message_bytes,
            transport: None,
        }
    }
}

impl FrameLimits {
    pub(super) fn apply(&self, config: IngressConfig) -> IngressConfig {
        match self.transport {
            Some(limits) => config.with_transport_limits(limits),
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
        // Nothing is ever sent: the wait ends when the test drops its handle.
        let _ = self.released.recv_timeout(STALL_TIMEOUT);
        self.inner.deliver(envelope)
    }

    fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
        self.inner.deliver_high_priority(envelope)
    }
}

/// Requests to the domain wait until this handle is dropped.
#[doc(hidden)]
#[must_use = "dropping this handle lets the domain continue"]
pub struct StalledDomain {
    _release: crossbeam_channel::Sender<()>,
}

impl TestServer {
    /// Start an authenticated memory server where each direction of a session may
    /// hold `session_bytes` of frames, and one route family alone can fill
    /// `shared_bytes`. Messages may have half of `session_bytes`.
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
                max_message_bytes: session_bytes / 2,
                transport: Some(TransportLimits::new(session_bytes, shared_bytes)),
            },
            crate::domains::queue::retention::QueueRetention::default(),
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
        let router = self.runtime.router();
        let inner = router
            .resolve_domain_sink_for_tests(domain)
            .ok_or_else(|| format!("{domain} sink is not registered"))?;
        let (release, released) = crossbeam_channel::bounded(0);
        router.register_domain_pattern(domain, Arc::new(StalledSink { inner, released }));
        Ok(StalledDomain { _release: release })
    }
}
