//! Maintenance after a route family has failed.

use super::broker::Broker;
use super::*;
use std::fmt::Write as _;
use tracing::field::{Field, Visit};
use tracing::{span, Event, Metadata, Subscriber};

/// Everything that the recording thread logs, one line per event.
#[derive(Clone, Default)]
struct Logged(Arc<parking_lot::Mutex<Vec<String>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl Subscriber for Logged {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut line = Line(String::new());
        event.record(&mut line);
        self.0.lock().push(line.0);
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[test]
fn should_not_ask_a_failed_family_for_maintenance() {
    // Arrange
    let broker = Broker::new(&[1, 2], |sink| sink);
    broker.sink.fail_family_for_tests(RouteFamily::new(1));
    let logged = Logged::default();

    // Act
    tracing::subscriber::with_default(logged.clone(), || broker.sink.run_maintenance());

    // Assert
    let refused: Vec<_> = logged
        .0
        .lock()
        .iter()
        .filter(|line| line.contains("KV maintenance enqueue failed"))
        .cloned()
        .collect();
    assert_eq!(refused, Vec::<String>::new());
}
