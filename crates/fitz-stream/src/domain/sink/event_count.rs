//! How many committed events the resources of a family hold.
//!
//! The count comes from the stored resource rows. It is read in bounded parts,
//! so that a large family still serves its clients after a restart. Commits and
//! DROPs adjust the rows that were already read.

use super::model::{StreamFamilyRuntime, StreamFamilyState};
use crate::domain::storage::encode_resource_meta_key;
use crate::domain::store::write_admission::commit_outcome_is_unknown;
use crate::domain::StreamDropScope;

#[derive(Default)]
pub(super) struct EventCount {
    events: u64,
    progress: Progress,
}

#[derive(Default)]
enum Progress {
    #[default]
    NotStarted,
    /// Not started either, and storage may still apply a commit. The count
    /// starts once the family is recovered.
    Unsettled,
    /// Rows before this key are counted.
    Before(Vec<u8>),
    Complete,
}

impl EventCount {
    fn includes(&self, resource_key: &[u8]) -> bool {
        match &self.progress {
            Progress::NotStarted | Progress::Unsettled => false,
            Progress::Before(next) => resource_key < next.as_slice(),
            Progress::Complete => true,
        }
    }
}

impl EventCount {
    pub(super) const fn needs_recovery(&self) -> bool {
        matches!(self.progress, Progress::Unsettled)
    }
}

impl StreamFamilyState {
    /// Count the next part of the family. Returns whether another part can be
    /// counted now.
    pub(super) fn count_stored_events(&mut self) -> bool {
        let family = self.family.as_u64();
        let counted = match &self.event_count.progress {
            Progress::Unsettled if !self.stream_store.is_recovered(family) => return false,
            Progress::NotStarted | Progress::Unsettled => {
                self.stream_store.count_events_from(family, None)
            }
            Progress::Before(next) => self
                .stream_store
                .count_events_from(family, Some(next.clone())),
            Progress::Complete => return false,
        };
        match counted {
            Ok((events, next)) => {
                let events = self.event_count.events.saturating_add(events);
                let progress = next.map_or(Progress::Complete, Progress::Before);
                self.publish_event_count(EventCount { events, progress });
                !matches!(self.event_count.progress, Progress::Complete)
            }
            Err(error) => {
                tracing::warn!(
                    domain = "stream",
                    family,
                    error,
                    "Stream event count failed; the next maintenance tick will continue it"
                );
                false
            }
        }
    }

    pub(super) fn count_committed_events(
        &mut self,
        (realm, area, resource): (&str, &str, &str),
        events: usize,
    ) {
        // A row that is not counted yet already holds these events.
        if self
            .event_count
            .includes(&encode_resource_meta_key(realm, area, resource))
        {
            let added = u64::try_from(events).unwrap_or(u64::MAX);
            self.event_count.events = self.event_count.events.saturating_add(added);
            self.publish_events_total();
        }
    }

    /// Count again from the next maintenance tick on when a failed commit may
    /// have stored its events. Reading the rows here would count the later
    /// members of a commit group twice: their events are stored already, and
    /// [`Self::count_committed_events`] is still to come.
    pub(super) fn recount_after_failed_commit(&mut self, error: &str) {
        if commit_outcome_is_unknown(error) {
            self.activity.interrupt();
            self.recount();
        }
    }

    fn recount(&mut self) {
        self.event_count = EventCount {
            events: 0,
            progress: Progress::Unsettled,
        };
    }

    /// Take over a total that was just read from every resource row.
    pub(super) fn set_counted_events(&mut self, events: u64) {
        self.publish_event_count(EventCount {
            events,
            progress: Progress::Complete,
        });
    }

    fn publish_event_count(&mut self, count: EventCount) {
        self.event_count = count;
        self.publish_events_total();
    }

    fn publish_events_total(&self) {
        self.observability
            .durable_metrics()
            .set_events_total(self.family.as_u64(), self.event_count.events);
    }
}

impl StreamFamilyRuntime {
    /// The counted events that a DROP is about to remove, or `None` when its
    /// scope holds too many resources to read at once.
    pub(super) fn counted_events_in(&self, scope: &StreamDropScope) -> Option<u64> {
        self.core
            .stream_store
            .count_events_in(scope, |key| self.core.event_count.includes(key))
            .unwrap_or_default()
    }

    /// Adjust the count after a DROP. Without the removed events, or when the
    /// DROP failed and may still have applied, count the family again.
    pub(super) fn uncount_dropped_events(&mut self, dropped: Option<u64>) {
        if let Some(dropped) = dropped {
            let count = &mut self.core.event_count;
            count.events = count.events.saturating_sub(dropped);
            self.core.publish_events_total();
        } else {
            self.core.recount();
        }
    }
}
