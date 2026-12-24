//! The storage that admin reads use for the names of stored resources.

use super::{BrokerDomains, DomainAdminPorts};
use crate::storage::FitzStorageEngine;

impl BrokerDomains {
    /// Let admin reads see the names of stored resources.
    #[must_use]
    pub(crate) fn with_admin_store(mut self, store: FitzStorageEngine) -> Self {
        self.admin_store = Some(store);
        self
    }
}

impl DomainAdminPorts {
    /// Storage for reads of stored resource names, off the family threads.
    pub(crate) fn store(&self) -> Option<FitzStorageEngine> {
        self.store.clone()
    }
}
