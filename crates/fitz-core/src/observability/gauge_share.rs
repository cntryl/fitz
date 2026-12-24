//! Gauges that cover the whole broker while each route family counts only itself.

use super::metrics::MetricsCollector;
use std::sync::atomic::{AtomicU64, Ordering};

/// One contributor's part of a gauge. The gauge holds the sum of all parts.
///
/// Contributors add the change of their own part, so they cannot overwrite each
/// other and need no lock between them. Dropping a part takes it out of the
/// sum; a contributor that stays in memory after it stops serving must
/// [`set`](Self::set) its part to zero. A clone starts with no part of its own.
///
/// Nothing else may set a gauge that has shares.
pub struct GaugeShare {
    collector: MetricsCollector,
    name: &'static str,
    published: AtomicU64,
}

impl GaugeShare {
    #[must_use]
    pub fn new(collector: MetricsCollector, name: &'static str) -> Self {
        Self {
            collector,
            name,
            published: AtomicU64::new(0),
        }
    }

    /// Make this contributor's part of the gauge `value`.
    pub fn set(&self, value: u64) {
        let previous = self.published.swap(value, Ordering::Relaxed);
        self.collector
            .gauge_adjust(self.name, value.wrapping_sub(previous));
    }
}

impl Clone for GaugeShare {
    fn clone(&self) -> Self {
        Self::new(self.collector.clone(), self.name)
    }
}

impl Drop for GaugeShare {
    fn drop(&mut self) {
        if *self.published.get_mut() != 0 {
            self.set(0);
        }
    }
}
