use super::super::budget::{Budget, Reservation};
use super::super::subscriptions::compact;
use super::notification_gating::{CommitEvent, VisibilityScope};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write as _;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

const MAX_STAGE_JOBS: usize = 5_000;
const MAX_STAGE_TARGETS: usize = 65_536;
const MAX_STAGE_BYTES: usize = 32 * 1024 * 1024;
const MAX_PROMOTIONS_PER_TURN: usize = 64;
const MAX_SEQUENCE_FIELD_BYTES: usize = b",\"seq\":".len() + 20;

#[derive(Clone)]
pub(in crate::domain::sink) struct SharedDeliveryBudgets {
    ready: Budget,
    parked: Budget,
}

#[cfg(test)]
impl SharedDeliveryBudgets {
    pub(in crate::domain::sink) fn parked_bytes(&self) -> usize {
        self.parked.used()
    }
}

impl Default for SharedDeliveryBudgets {
    fn default() -> Self {
        Self {
            ready: Budget::new(MAX_STAGE_BYTES),
            parked: Budget::new(MAX_STAGE_BYTES),
        }
    }
}

struct StageBudget {
    jobs: Budget,
    targets: Budget,
    bytes: Budget,
    /// The jobs whose trace context counts in `bytes`.
    traced: BTreeSet<u64>,
}

impl StageBudget {
    fn new(bytes: Budget) -> Self {
        Self {
            jobs: Budget::new(MAX_STAGE_JOBS),
            targets: Budget::new(MAX_STAGE_TARGETS),
            bytes,
            traced: BTreeSet::new(),
        }
    }

    fn reserve(&self, targets: usize, bytes: usize) -> Option<StageReservation> {
        Some(StageReservation {
            _job: self.jobs.reserve(1)?,
            targets: self.targets.reserve(targets)?,
            bytes: self.bytes.reserve(bytes)?,
        })
    }

    /// Reserve room for a job, if necessary that of the trace contexts of
    /// waiting `jobs`, the newest first. A notification must not be lost for
    /// optional data.
    fn reserve_before_trace_contexts(
        &mut self,
        targets: usize,
        bytes: usize,
        jobs: &mut HashMap<u64, DeliveryJob>,
    ) -> Option<StageReservation> {
        let job = self.jobs.reserve(1)?;
        let targets = self.targets.reserve(targets)?;
        loop {
            if let Some(bytes) = self.bytes.reserve(bytes) {
                return Some(StageReservation {
                    _job: job,
                    targets,
                    bytes,
                });
            }
            let newest = self.traced.pop_last()?;
            jobs.get_mut(&newest)
                .expect("traced index references a live job")
                .give_up_trace_context();
        }
    }
}

struct StageReservation {
    _job: Reservation,
    targets: Reservation,
    bytes: Reservation,
}

pub(super) struct DeliveryJob {
    pub(super) event: Arc<CommitEvent>,
    pub(super) selector: Arc<str>,
    pub(super) cutoff: u64,
    pub(super) cursor: u64,
    pub(super) notify_payload: bytes::Bytes,
    pub(super) trace_context: Option<bytes::Bytes>,
    parked_at: Option<(VisibilityScope, u64)>,
    immediate: bool,
    reservation: StageReservation,
}

impl DeliveryJob {
    pub(super) fn finish_target(&mut self, subscription: u64) {
        self.cursor = subscription;
        self.reservation.targets.release(1);
    }

    pub(super) fn remaining(&self) -> usize {
        self.reservation.targets.amount()
    }

    fn give_up_trace_context(&mut self) {
        if let Some(value) = self.trace_context.take() {
            self.reservation.bytes.release(value.len());
        }
    }
}

pub(in crate::domain::sink) struct DeliveryQueue {
    ready_budget: StageBudget,
    parked_budget: StageBudget,
    jobs: HashMap<u64, DeliveryJob>,
    selector_jobs: HashMap<Arc<str>, BTreeSet<u64>>,
    dispatchable: BTreeSet<Arc<str>>,
    ready_cursor: Option<Arc<str>>,
    parked: BTreeMap<VisibilityScope, BTreeSet<(u64, u64)>>,
    parked_cursor: Option<VisibilityScope>,
    promotions_left: usize,
    next_job: u64,
    last_job_before_turn: u64,
    dispatched_this_turn: bool,
}

impl DeliveryQueue {
    pub(in crate::domain::sink) fn new(shared: &SharedDeliveryBudgets) -> Self {
        Self {
            ready_budget: StageBudget::new(shared.ready.clone()),
            parked_budget: StageBudget::new(shared.parked.clone()),
            jobs: HashMap::new(),
            selector_jobs: HashMap::new(),
            dispatchable: BTreeSet::new(),
            ready_cursor: None,
            parked: BTreeMap::new(),
            parked_cursor: None,
            promotions_left: MAX_PROMOTIONS_PER_TURN,
            next_job: 0,
            last_job_before_turn: 0,
            dispatched_this_turn: false,
        }
    }

    pub(super) fn enqueue(
        &mut self,
        event: Arc<CommitEvent>,
        selector: Arc<str>,
        cutoff: u64,
        sequence: u64,
        targets: usize,
        parked_at: Option<(VisibilityScope, u64)>,
    ) -> bool {
        let budget = if parked_at.is_some() {
            &mut self.parked_budget
        } else {
            &mut self.ready_budget
        };
        let bytes = reserved_job_bytes(&event, &selector);
        let mut trace_context = event.event.trace_context.clone();
        let mut reservation = trace_context
            .as_ref()
            .and_then(|value| budget.reserve(targets, bytes + value.len()));
        if reservation.is_none() {
            trace_context = None;
            reservation = budget.reserve_before_trace_contexts(targets, bytes, &mut self.jobs);
        }
        let Some(reservation) = reservation else {
            return false;
        };
        let Some(id) = self.next_job.checked_add(1) else {
            return false;
        };
        let Some(notify_payload) = notification_payload(&event.event.payload, sequence) else {
            return false;
        };
        self.next_job = id;
        if trace_context.is_some() {
            budget.traced.insert(id);
        }
        if let Some((scope, offset)) = &parked_at {
            self.parked
                .entry(scope.clone())
                .or_default()
                .insert((*offset, id));
        }
        self.selector_jobs
            .entry(selector.clone())
            .or_default()
            .insert(id);
        let immediate = event.local_commit && parked_at.is_none();
        self.jobs.insert(
            id,
            DeliveryJob {
                event,
                selector: selector.clone(),
                cutoff,
                cursor: 0,
                notify_payload,
                trace_context,
                parked_at,
                immediate,
                reservation,
            },
        );
        self.refresh_dispatchable(selector);
        true
    }

    pub(super) fn promote(&mut self, scope: &VisibilityScope, visible_through: u64) {
        while self.promotions_left > 0 {
            let Some(&(offset, id)) = self.parked.get(scope).and_then(BTreeSet::first) else {
                break;
            };
            if offset > visible_through {
                break;
            }
            let selector = {
                let job = self
                    .jobs
                    .get_mut(&id)
                    .expect("parked index references a live job");
                if let Some(reservation) = self
                    .ready_budget
                    .reserve(job.remaining(), job.reservation.bytes.amount())
                {
                    job.reservation = reservation;
                    if self.parked_budget.traced.remove(&id) {
                        self.ready_budget.traced.insert(id);
                    }
                }
                job.parked_at = None;
                job.selector.clone()
            };
            remove_index_entry(&mut self.parked, scope, &(offset, id));
            self.refresh_dispatchable(selector);
            self.promotions_left -= 1;
        }
    }

    pub(in crate::domain::sink) fn begin_turn(&mut self) {
        self.promotions_left = MAX_PROMOTIONS_PER_TURN;
        self.last_job_before_turn = self.next_job;
        self.dispatched_this_turn = false;
    }

    pub(super) fn begin_dispatch(&mut self) -> bool {
        if self.dispatched_this_turn || !self.has_ready() {
            return false;
        }
        self.dispatched_this_turn = true;
        true
    }

    pub(super) fn has_parked_work(&self) -> bool {
        !self.parked.is_empty()
    }

    pub(super) fn has_parked(&self, scope: &VisibilityScope) -> bool {
        self.parked.contains_key(scope)
    }

    pub(super) fn parked_scopes(&mut self, limit: usize) -> Vec<VisibilityScope> {
        let scopes = match &self.parked_cursor {
            Some(cursor) => self
                .parked
                .range((Excluded(cursor), Unbounded))
                .chain(self.parked.range(..=cursor))
                .take(limit)
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>(),
            None => self.parked.keys().take(limit).cloned().collect(),
        };
        self.parked_cursor = scopes.last().cloned();
        scopes
    }

    pub(in crate::domain::sink) fn has_ready(&self) -> bool {
        !self.dispatchable.is_empty()
    }

    pub(super) fn next_ready(&mut self) -> Option<(u64, bool, &mut DeliveryJob)> {
        let next = self
            .ready_cursor
            .as_ref()
            .and_then(|last| {
                self.dispatchable
                    .range::<Arc<str>, _>((Excluded(last), Unbounded))
                    .next()
            })
            .or_else(|| self.dispatchable.first());
        let selector = next?;
        self.ready_cursor = Some(selector.clone());
        let id = *self
            .selector_jobs
            .get(selector)
            .and_then(BTreeSet::first)
            .expect("dispatchable selector has a live head");
        let job = self
            .jobs
            .get_mut(&id)
            .expect("selector index references a live job");
        // A commit that is ready in its own actor turn has just passed the
        // storage commit fence. Retained work rechecks the persisted cutoff.
        let deferred = !job.immediate || id <= self.last_job_before_turn || job.cursor != 0;
        Some((id, deferred, job))
    }

    pub(super) fn remove(&mut self, id: u64) {
        let job = self.jobs.remove(&id).expect("remove a live job");
        self.ready_budget.traced.remove(&id);
        self.parked_budget.traced.remove(&id);
        let selector = job.selector.clone();
        if let Some((scope, offset)) = job.parked_at {
            remove_index_entry(&mut self.parked, &scope, &(offset, id));
        }
        if let Some(ids) = self.selector_jobs.get_mut(&job.selector) {
            ids.remove(&id);
            if ids.is_empty() {
                self.selector_jobs.remove(&job.selector);
            }
        }
        self.refresh_dispatchable(selector);
        if self.dispatchable.is_empty() {
            self.ready_cursor = None;
        }
        if self.parked.is_empty() {
            self.parked_cursor = None;
        }
        compact(&mut self.jobs);
        compact(&mut self.selector_jobs);
    }

    fn refresh_dispatchable(&mut self, selector: Arc<str>) {
        let head = self
            .selector_jobs
            .get(&selector)
            .and_then(BTreeSet::first)
            .and_then(|id| self.jobs.get(id));
        if head.is_some_and(|job| job.parked_at.is_none()) {
            self.dispatchable.insert(selector);
        } else {
            self.dispatchable.remove(&selector);
        }
    }

    pub(in crate::domain::sink) fn retire(&mut self, selector: &str, subscription: u64) {
        let Some(ids) = self.selector_jobs.get(selector) else {
            return;
        };
        let mut drained = Vec::new();
        for &id in ids {
            let job = self
                .jobs
                .get_mut(&id)
                .expect("selector index references a live job");
            if subscription > job.cursor && subscription <= job.cutoff {
                job.reservation.targets.release(1);
                if job.remaining() == 0 {
                    drained.push(id);
                }
            }
        }
        for id in drained {
            self.remove(id);
        }
    }

    pub(super) fn discard_where(&mut self, mut matches: impl FnMut(&CommitEvent) -> bool) -> usize {
        let ids: Vec<_> = self
            .jobs
            .iter()
            .filter_map(|(&id, job)| matches(&job.event).then_some(id))
            .collect();
        let mut discarded = 0;
        for id in ids {
            discarded += self.jobs[&id].remaining();
            self.remove(id);
        }
        discarded
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn parked_counts(&self) -> (usize, usize) {
        (
            self.parked_budget.jobs.used(),
            self.parked_budget.targets.used(),
        )
    }

    #[cfg(test)]
    pub(in crate::domain::sink) fn parked_is_empty(&self) -> bool {
        self.parked.is_empty()
    }
}

fn reserved_job_bytes(event: &CommitEvent, selector: &str) -> usize {
    512 + event.event.route.as_str().len()
        + selector.len()
        + 2 * event.event.payload.len()
        + MAX_SEQUENCE_FIELD_BYTES
}

fn notification_payload(payload: &[u8], sequence: u64) -> Option<bytes::Bytes> {
    let (end, empty_object) = notification_object_bounds(payload)?;
    let mut output = Vec::with_capacity(payload.len() + MAX_SEQUENCE_FIELD_BYTES);
    output.extend_from_slice(&payload[..end]);
    if !empty_object {
        output.push(b',');
    }
    output.extend_from_slice(b"\"seq\":");
    write!(output, "{sequence}").expect("writing to a Vec cannot fail");
    output.extend_from_slice(&payload[end..]);
    Some(bytes::Bytes::from(output))
}

fn notification_object_bounds(payload: &[u8]) -> Option<(usize, bool)> {
    let start = payload
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())?;
    let end = payload
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())?;
    if payload[start] != b'{' || payload[end] != b'}' {
        return None;
    }
    let empty_object = payload[start + 1..end].iter().all(u8::is_ascii_whitespace);
    Some((end, empty_object))
}

fn remove_index_entry<K: Ord, V: Ord>(index: &mut BTreeMap<K, BTreeSet<V>>, key: &K, value: &V) {
    let entries = index.get_mut(key).expect("job is indexed");
    entries.remove(value);
    if entries.is_empty() {
        index.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::sink::model::StreamResourceScope;
    use fitz_core::runtime::{
        routing::{Route, RouteFamily},
        DomainPublishEvent,
    };

    fn event(offset: u64) -> Arc<CommitEvent> {
        let family = RouteFamily::new(1);
        Arc::new(CommitEvent {
            local_commit: false,
            event: DomainPublishEvent::new(
                family,
                Route::new("stream://bench/events/orders"),
                bytes::Bytes::from_static(b"{}"),
            ),
            resource: StreamResourceScope {
                family,
                realm: "bench".to_owned(),
                area: "events".to_owned(),
                resource: "orders".to_owned(),
            },
            offsets: serde_json::from_value(serde_json::json!({
                "first_global_offset": offset,
                "last_area_offset": offset,
                "last_realm_offset": offset,
                "last_global_offset": offset,
            }))
            .expect("commit offsets"),
            #[cfg(feature = "benchkit")]
            dispatch_started: None,
        })
    }

    #[test]
    fn should_preserve_selector_order_when_parked_job_is_promoted_after_ready_enqueue() {
        // Arrange
        let budgets = SharedDeliveryBudgets::default();
        let mut queue = DeliveryQueue::new(&budgets);
        let selector: Arc<str> = Arc::from("stream://bench/events/*");
        let scope = VisibilityScope::Area("bench".to_owned(), "events".to_owned());
        assert!(queue.enqueue(
            event(1),
            selector.clone(),
            1,
            1,
            1,
            Some((scope.clone(), 1))
        ));
        assert!(queue.enqueue(event(2), selector, 2, 2, 1, None));

        // Act
        let before_promotion = queue.next_ready().map(|(id, _, _)| id);
        queue.promote(&scope, 1);
        let first = queue.next_ready().map(|(id, _, _)| id);
        let second = first.and_then(|id| {
            queue.remove(id);
            queue.next_ready().map(|(id, _, _)| id)
        });

        // Assert
        assert_eq!(before_promotion, None);
        assert_eq!(first, Some(1));
        assert_eq!(second, Some(2));
    }

    #[test]
    fn should_promote_selector_head_when_ready_budget_is_full() {
        // Arrange
        let selector: Arc<str> = Arc::from("stream://bench/events/*");
        let event_size = reserved_job_bytes(&event(1), &selector);
        let budgets = SharedDeliveryBudgets {
            ready: Budget::new(event_size),
            parked: Budget::new(event_size),
        };
        let mut queue = DeliveryQueue::new(&budgets);
        let scope = VisibilityScope::Area("bench".to_owned(), "events".to_owned());
        assert!(queue.enqueue(
            event(1),
            selector.clone(),
            1,
            1,
            1,
            Some((scope.clone(), 1))
        ));
        assert!(queue.enqueue(event(2), selector, 2, 2, 1, None));

        // Act
        queue.promote(&scope, 1);
        let parked_bytes_after_promotion = budgets.parked_bytes();
        let first = queue.next_ready().map(|(id, _, _)| id);
        queue.remove(first.expect("promoted parked head"));
        let second = queue.next_ready().map(|(id, _, _)| id);

        // Assert
        assert_eq!(first, Some(1));
        assert_eq!(second, Some(2));
        assert_eq!(parked_bytes_after_promotion, event_size);
    }

    fn traced_event() -> Arc<CommitEvent> {
        let mut event = Arc::into_inner(event(1)).expect("sole owner");
        event.event.trace_context = Some(bytes::Bytes::from_static(&[7; 100]));
        Arc::new(event)
    }

    /// Enqueue an event with a trace context into a ready budget of `bytes`.
    fn enqueue_traced(bytes: usize) -> (bool, Option<bytes::Bytes>) {
        let budgets = SharedDeliveryBudgets {
            ready: Budget::new(bytes),
            parked: Budget::new(bytes),
        };
        let mut queue = DeliveryQueue::new(&budgets);
        let accepted = queue.enqueue(traced_event(), Arc::from("a"), 1, 1, 1, None);
        let trace_context = queue
            .next_ready()
            .and_then(|(_, _, job)| job.trace_context.clone());
        (accepted, trace_context)
    }

    #[test]
    fn should_count_the_trace_context_of_a_job_in_the_byte_budget() {
        // Arrange
        let bytes = reserved_job_bytes(&traced_event(), "a") + 100;

        // Act
        let (accepted, trace_context) = enqueue_traced(bytes);

        // Assert
        assert!(accepted);
        assert_eq!(trace_context.map(|value| value.len()), Some(100));
    }

    #[test]
    fn should_deliver_without_the_trace_context_when_the_byte_budget_is_full() {
        // Arrange
        let bytes = reserved_job_bytes(&traced_event(), "a") + 99;

        // Act
        let (accepted, trace_context) = enqueue_traced(bytes);

        // Assert
        assert!(accepted);
        assert_eq!(trace_context, None);
    }

    #[test]
    fn should_accept_a_job_in_the_room_of_a_waiting_trace_context() {
        // Arrange
        let selector: Arc<str> = Arc::from("a");
        let bytes = 3 * reserved_job_bytes(&event(1), &selector);
        let budgets = SharedDeliveryBudgets {
            ready: Budget::new(bytes),
            parked: Budget::new(0),
        };
        let mut queue = DeliveryQueue::new(&budgets);

        // Act
        let accepted = [traced_event(), event(2), event(3)]
            .map(|event| queue.enqueue(event, selector.clone(), 1, 1, 1, None));

        // Assert
        assert_eq!(accepted, [true; 3]);
        let (_, _, first) = queue.next_ready().expect("the first job");
        assert_eq!(first.trace_context, None);
    }

    #[test]
    fn should_keep_a_waiting_trace_context_when_another_limit_is_reached() {
        // Arrange
        let mut queue = DeliveryQueue::new(&SharedDeliveryBudgets::default());
        let selector: Arc<str> = Arc::from("a");
        assert!(queue.enqueue(traced_event(), selector.clone(), 1, 1, 1, None));

        // Act
        let accepted = queue.enqueue(event(2), selector, 1, 1, MAX_STAGE_TARGETS, None);

        // Assert
        assert!(!accepted);
        let (_, _, first) = queue.next_ready().expect("the first job");
        assert!(first.trace_context.is_some());
    }

    #[test]
    fn should_accept_a_job_in_the_room_of_a_promoted_trace_context() {
        // Arrange
        let selector: Arc<str> = Arc::from("stream://bench/events/*");
        let bytes = 2 * reserved_job_bytes(&event(1), &selector);
        let budgets = SharedDeliveryBudgets {
            ready: Budget::new(bytes),
            parked: Budget::new(bytes),
        };
        let mut queue = DeliveryQueue::new(&budgets);
        let scope = VisibilityScope::Area("bench".to_owned(), "events".to_owned());
        let parked_at = Some((scope.clone(), 1));
        assert!(queue.enqueue(traced_event(), selector.clone(), 1, 1, 1, parked_at));
        queue.promote(&scope, 1);

        // Act
        let accepted = queue.enqueue(event(2), selector, 1, 1, 1, None);

        // Assert
        assert!(accepted);
        assert_eq!(budgets.parked_bytes(), 0);
        assert_eq!(budgets.ready.used(), bytes);
    }

    #[test]
    fn should_append_sequence_without_reordering_commit_fields() {
        // Arrange
        let payload = br#"{"event":"committed","offset":3}"#;

        // Act
        let encoded = notification_payload(payload, 9).expect("JSON object payload");

        // Assert
        assert_eq!(
            encoded.as_ref(),
            br#"{"event":"committed","offset":3,"seq":9}"#
        );
    }

    #[test]
    fn should_reject_non_object_notification_payload() {
        // Arrange
        let payload = b"not JSON";

        // Act
        let encoded = notification_payload(payload, 1);

        // Assert
        assert!(encoded.is_none());
    }
}
