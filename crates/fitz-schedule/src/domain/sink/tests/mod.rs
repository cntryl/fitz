use super::*;
use crate::wire::frame::ChannelId;
use crate::wire::frame_context::FrameContext;
use crate::wire::message::MessageType;
use crate::wire::payload_codec::{PayloadDecoder, PayloadEncoder};
use bytes::Bytes;
use fitz_core::runtime::clock::Clock;
use fitz_core::runtime::mailbox::Mailbox;
use fitz_core::runtime::routing::{Route, RouteAddress, RouteFamily};
use fitz_core::runtime::{Envelope, MailboxSink, Router};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod busy_counts;
mod correctness;
mod cursor_lifecycle;
mod delivery_and_subscriptions;
mod due_burst;
mod execution_rate;
mod failed_families;
mod fault_injection;
mod lifecycle_and_admin;
mod recovery_and_claims;
mod rotation;
mod route_wildcards;
mod run_now_errors;
mod stale_state;
mod stalled_family;

fn u128_to_u64_saturating(value: u128) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[derive(Clone)]
struct MockClock {
    state: Arc<std::sync::Mutex<MockClockState>>,
}

#[derive(Clone, Copy)]
struct MockClockState {
    instant: Instant,
    epoch_ms: u64,
}

impl MockClock {
    fn new(epoch_ms: u64) -> Self {
        Self {
            state: Arc::new(std::sync::Mutex::new(MockClockState {
                instant: Instant::now(),
                epoch_ms,
            })),
        }
    }

    fn advance(&self, duration: Duration) {
        let mut state = self.state.lock().expect("lock mock clock");
        state.instant += duration;
        state.epoch_ms = state
            .epoch_ms
            .saturating_add(u128_to_u64_saturating(duration.as_millis()));
    }
}

impl Clock for MockClock {
    fn now_instant(&self) -> Instant {
        self.state.lock().expect("lock mock clock").instant
    }

    fn now_epoch_ms(&self) -> u64 {
        self.state.lock().expect("lock mock clock").epoch_ms
    }
}

fn encode_schedule_create(route: &str, cron: &str, payload: &[u8]) -> Bytes {
    let mut encoder = PayloadEncoder::new();
    encoder.put_string(route);
    encoder.put_string(cron);
    encoder.put_u8(crate::domain::ScheduleDeliveryMode::Broadcast as u8);
    encoder.put_bytes(payload);
    Bytes::from(encoder.finish())
}

fn encode_schedule_subscribe(route: &str) -> Bytes {
    let mut encoder = PayloadEncoder::new();
    encoder.put_string(route);
    Bytes::from(encoder.finish())
}

fn drain_mailbox(mailbox: &Mailbox) {
    while mailbox.receiver().try_recv().is_ok() {}
}

fn receive_envelope(mailbox: &Mailbox, label: &str) -> fitz_core::runtime::Envelope {
    mailbox
        .receiver()
        .recv_timeout(Duration::from_secs(1))
        .unwrap_or_else(|_| panic!("{label}"))
}

fn assert_no_envelope(mailbox: &Mailbox) {
    assert!(mailbox
        .receiver()
        .recv_timeout(Duration::from_millis(50))
        .is_err());
}

fn wait_for_schedule_count(sink: &ScheduleDomain, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if sink.schedule_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.schedule_count(), expected);
}

fn wait_for_subscription_count(sink: &ScheduleDomain, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if sink.subscription_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.subscription_count(), expected);
}

fn wait_for_pending_fire_count(sink: &ScheduleDomain, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if sink.pending_fire_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.pending_fire_count(), expected);
}

fn wait_for_pending_ack_retry_count(sink: &ScheduleDomain, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if sink.pending_ack_retry_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.pending_ack_retry_count(), expected);
}

fn wait_for_notify_failure_count(sink: &ScheduleDomain, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if sink.notify_failure_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.notify_failure_count(), expected);
}

fn wait_for_ack_failure_count(sink: &ScheduleDomain, expected: u64) {
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        if sink.ack_failure_count() == expected {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(sink.ack_failure_count(), expected);
}
