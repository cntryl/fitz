//! Capture of what the calling thread logs.

use std::fmt::Write as _;
use std::sync::Arc;
use tracing::field::{Field, Visit};
use tracing::{span, Event, Level, Metadata, Subscriber};

/// Run `action` and return the warnings and errors it logs on this thread, one
/// line per event with its fields as `name=value`.
pub fn warnings_logged(action: impl FnOnce()) -> Vec<String> {
    // While only one subscriber exists, tracing asks the thread that reaches a
    // log statement first, and never logs it again if that thread has none.
    let _second = tracing::Dispatch::new(Recorder(Arc::default()));
    let lines = Arc::new(parking_lot::Mutex::new(Vec::new()));
    tracing::subscriber::with_default(Recorder(lines.clone()), action);
    let logged = lines.lock().clone();
    logged
}

struct Recorder(Arc<parking_lot::Mutex<Vec<String>>>);

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

impl Subscriber for Recorder {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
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
