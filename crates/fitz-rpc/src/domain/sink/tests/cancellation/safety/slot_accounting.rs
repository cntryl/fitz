//! A call takes one worker slot when it is dispatched and frees it once.

use super::*;
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Step {
    Call,
    Cancel(usize),
    Acknowledge(usize),
    Complete(usize),
    BreakStream(usize),
    DisconnectCaller(usize),
    PassDeadlines,
    Subscribe(u8),
}

fn step() -> impl Strategy<Value = Step> {
    let call = 0_usize..6;
    prop_oneof![
        3 => Just(Step::Call),
        2 => call.clone().prop_map(Step::Cancel),
        3 => call.clone().prop_map(Step::Acknowledge),
        2 => call.clone().prop_map(Step::Complete),
        1 => call.clone().prop_map(Step::BreakStream),
        1 => call.prop_map(Step::DisconnectCaller),
        1 => Just(Step::PassDeadlines),
        2 => (1_u8..4).prop_map(Step::Subscribe),
    ]
}

struct Slots {
    in_use: usize,
    dispatched: usize,
    queued: usize,
}

/// One caller session per call, so a caller can disconnect on its own.
struct Model {
    h: Harness,
    calls: Vec<uuid::Uuid>,
    limit: usize,
}

impl Model {
    fn caller_session(call: usize) -> u64 {
        1_000 + call as u64
    }

    fn subscribe(&mut self, max_concurrent: u8) {
        let route = self.h.route.as_str();
        let mut payload = u32::try_from(route.len()).unwrap().to_be_bytes().to_vec();
        payload.extend_from_slice(route.as_bytes());
        payload.extend_from_slice(&[0, 0, 0, max_concurrent, 1]);
        self.h
            .sink
            .deliver(Envelope::from_route(
                session_inbox_address(self.h.family, 42),
                RouteAddress::new(self.h.family, self.h.route.clone()),
                rpc_frame(42, self.h.family, 300, Bytes::from(payload)),
            ))
            .expect("deliver subscription");
        self.limit = usize::from(max_concurrent);
    }

    fn call(&mut self) {
        let session_id = Self::caller_session(self.calls.len());
        let id = uuid::Uuid::new_v4();
        deliver_request(
            &self.h.sink,
            self.h.family,
            &self.h.route,
            session_inbox_address(self.h.family, session_id),
            session_id,
            id,
        );
        self.calls.push(id);
    }

    fn apply(&mut self, step: &Step) {
        let made = |call: usize| self.calls.get(call).copied().map(|id| (call, id));
        match *step {
            Step::Call => self.call(),
            Step::Subscribe(max_concurrent) => self.subscribe(max_concurrent),
            Step::PassDeadlines => self
                .h
                .sink
                .expire_timed_out_requests_at(Instant::now() + Duration::from_secs(31)),
            Step::Cancel(call) => {
                if let Some((call, id)) = made(call) {
                    let session_id = Self::caller_session(call);
                    deliver_caller_cancel(
                        &self.h.sink,
                        self.h.family,
                        &self.h.route,
                        session_inbox_address(self.h.family, session_id),
                        session_id,
                        id,
                    );
                }
            }
            Step::Acknowledge(call) => {
                if let Some((_, id)) = made(call) {
                    self.h.ack(id);
                }
            }
            Step::Complete(call) => {
                if let Some((_, id)) = made(call) {
                    self.h.complete(id);
                }
            }
            Step::BreakStream(call) => {
                if let Some((_, id)) = made(call) {
                    self.h.chunk(id, 7);
                }
            }
            Step::DisconnectCaller(call) => self.h.disconnect(Self::caller_session(call)),
        }
    }

    fn slots(&self) -> Slots {
        self.h.sink.inspect_primary_state_for_tests(|state| Slots {
            in_use: state
                .registrations
                .values()
                .map(RpcWorker::slots_in_use)
                .sum(),
            dispatched: state.pending.len(),
            queued: state.pending.queued_len(),
        })
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

    #[test]
    fn should_hold_exactly_one_slot_per_dispatched_call(steps in prop::collection::vec(step(), 1..=32)) {
        // Arrange
        let mut model = Model { h: Harness::new(), calls: Vec::new(), limit: 1 };

        // Act
        for step in &steps {
            let before = model.slots().in_use;
            model.apply(step);
            let after = model.slots();

            // Assert
            prop_assert_eq!(after.in_use, after.dispatched, "after {:?}", step);
            prop_assert_eq!(model.h.capacity(), after.dispatched + after.queued);
            prop_assert!(after.in_use <= model.limit.max(before), "over the limit after {:?}", step);
            prop_assert!(after.queued == 0 || after.in_use >= model.limit, "idle slot after {:?}", step);
        }
        for call in 0..model.calls.len() {
            model.apply(&Step::Complete(call));
            model.apply(&Step::Acknowledge(call));
        }
        prop_assert_eq!(model.slots().in_use, 0);
        prop_assert_eq!(model.h.capacity(), 0);
    }
}
