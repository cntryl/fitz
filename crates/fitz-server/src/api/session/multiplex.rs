//! One decoder per connection. A turn ends at mailbox admission, while the
//! receipt can stay pending until the actor answers or its deadline expires.
use super::{prepare_frame, Ingress, Session, SessionError};
use crate::api::{
    handlers::SessionCloseFinalizer,
    ingress::{within_connect_deadline, PendingConnectPermit},
    outbound::SessionOutboundSink,
    runtime_ingress::COMPLETION_WAIT,
    tcp::BrokerFrame,
};
use crate::runtime::routing::{session_inbox_address, RouteAddress};
use futures_util::{future::Shared, stream::FuturesUnordered, FutureExt, StreamExt};
use std::{
    cell::RefCell,
    future::Future,
    ops::ControlFlow,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

/// Results, and publishes, of one connection that may wait for their receipts.
const CREDITS: usize = 64;

/// Frames of one connection that may wait for their turn or their receipt. The
/// slots and credits stay below this. It bounds the frames that need neither.
const MAX_ACTIVE: usize = 256;

/// How long a publish waits for a credit while its family makes no progress.
const PUBLISH_WAIT: Duration = Duration::from_secs(1);

const RPC_UNREGISTER: u16 = 301;

pub(in crate::api) struct FrameContext<'a> {
    pub session: &'a mut Session,
    pub ingress: &'a dyn Ingress,
    pub runtime: &'a Arc<crate::boot::Runtime>,
    pub router: &'a Arc<crate::runtime::Router>,
    pub session_id: u64,
    pub sink: &'a Arc<SessionOutboundSink>,
    pub inbox_route: &'a mut RouteAddress,
    pub finalizer: &'a Arc<SessionCloseFinalizer>,
    pub connect_deadline: tokio::time::Instant,
    pub pending_connect: Option<PendingConnectPermit>,
    pub timeout_metric: &'static str,
}

struct Turn {
    sink: Arc<SessionOutboundSink>,
    arrival: Instant,
    _next: oneshot::Sender<()>,
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.sink.admitted(self.arrival);
    }
}

tokio::task_local! {
    static TURN:RefCell<Option<Turn>>;
    static EXTRA:Option<Arc<OwnedSemaphorePermit>>;
}

pub(in crate::api) fn admitted() {
    let _ = TURN.try_with(RefCell::take);
}

pub(in crate::api) fn extra_credit() -> Option<Arc<OwnedSemaphorePermit>> {
    EXTRA.try_with(Clone::clone).ok().flatten()
}

impl FrameContext<'_> {
    async fn handshake(
        &mut self,
        frames: &mut mpsc::Receiver<BrokerFrame>,
    ) -> Result<bool, String> {
        let Some(frame) = within_connect_deadline(
            frames.recv(),
            false,
            self.connect_deadline,
            self.timeout_metric,
        )
        .await?
        else {
            return Ok(false);
        };
        self.runtime.increment_messages_received();
        self.ingress.record_frame_received(self.session_id);
        let _busy = self.sink.begin_frame();
        let process = super::process_bounded_session_frame_at(
            self.session,
            frame.frame,
            self.ingress,
            frame.received_at,
            self.sink,
        );
        let result =
            within_connect_deadline(process, false, self.connect_deadline, self.timeout_metric)
                .await?;
        result.map_err(|error| error.to_string())?;
        let Some(session) = self
            .ingress
            .get_session_info(self.session_id)
            .filter(|s| s.authenticated)
        else {
            return Err("CONNECT did not establish a session".into());
        };
        let family = session.route_family;
        self.sink.join_family(family);
        if family != *self.inbox_route.family() {
            self.router.unregister(self.inbox_route);
            *self.inbox_route = session_inbox_address(family, self.session_id);
            self.router
                .register(self.inbox_route.clone(), self.sink.clone());
            self.finalizer.add_route(self.inbox_route.clone());
        }
        drop(self.pending_connect.take());
        Ok(true)
    }
}

/// Resolves when the frame that holds the matching [`Turn`] gives it up.
type Prior = Shared<oneshot::Receiver<()>>;

#[derive(Default)]
struct Order(Option<Prior>);

impl Order {
    fn append(
        &mut self,
        sink: &Arc<SessionOutboundSink>,
        arrival: Instant,
    ) -> (Option<Prior>, Turn) {
        let (next, prior) = oneshot::channel();
        (
            self.0.replace(prior.shared()),
            Turn {
                sink: sink.clone(),
                arrival,
                _next: next,
            },
        )
    }
}

pub(in crate::api) async fn process_frames(
    frames: mpsc::Receiver<BrokerFrame>,
    context: FrameContext<'_>,
) -> Result<(), String> {
    let sink = context.sink;
    let result = run_frames(frames, context).await;
    if result.is_err() {
        // A repeated CONNECT can queue a rejection after the handshake.
        // Both transports stop the writer as soon as this future returns.
        sink.connection.flush_rejection().await;
    }
    result
}

/// Whether the session goes on after a frame settled with `result`.
fn settle(result: Result<(), SessionError>) -> ControlFlow<Result<(), String>> {
    match result {
        Ok(()) => ControlFlow::Continue(()),
        Err(error) if super::is_stale_session_frame_error(&error) => ControlFlow::Break(Ok(())),
        Err(error) => ControlFlow::Break(Err(error.to_string())),
    }
}

/// The credits of one kind of frame that has no request slot.
struct Credits {
    places: Arc<Semaphore>,
    /// The last wait ended without a credit, so the next one does not wait.
    stalled: bool,
}

impl Credits {
    fn new() -> Self {
        Self {
            places: Arc::new(Semaphore::new(CREDITS)),
            stalled: false,
        }
    }

    /// Wait for a credit until `deadline`. `None` means that none became free.
    ///
    /// This keeps driving `active`: a completed receipt may hold the last credit.
    async fn acquire<F>(
        &mut self,
        active: &mut FuturesUnordered<F>,
        sink: &SessionOutboundSink,
        deadline: tokio::time::Instant,
    ) -> ControlFlow<Result<(), String>, Option<Arc<OwnedSemaphorePermit>>>
    where
        F: Future<Output = Result<(), SessionError>>,
    {
        let permit = self.places.clone().acquire_owned();
        tokio::pin!(permit);
        let _stall = sink.wait_for_room();
        loop {
            tokio::select! {
                // A free credit counts even when the deadline has passed.
                biased;
                acquired = &mut permit => {
                    self.stalled = false;
                    return ControlFlow::Continue(acquired.ok().map(Arc::new));
                }
                Some(result) = active.next(), if !active.is_empty() => settle(result)?,
                () = tokio::time::sleep_until(deadline) => {
                    self.stalled = true;
                    return ControlFlow::Continue(None);
                }
            }
        }
    }

    /// Wait like [`Self::acquire`] for as long as credits keep becoming free. Once
    /// a wait was in vain, later frames do not wait until there is a credit again.
    async fn acquire_while_moving<F>(
        &mut self,
        active: &mut FuturesUnordered<F>,
        sink: &SessionOutboundSink,
    ) -> ControlFlow<Result<(), String>, Option<Arc<OwnedSemaphorePermit>>>
    where
        F: Future<Output = Result<(), SessionError>>,
    {
        let wait = if self.stalled {
            Duration::ZERO
        } else {
            PUBLISH_WAIT
        };
        self.acquire(active, sink, tokio::time::Instant::now() + wait)
            .await
    }
}

async fn run_frames(
    mut frames: mpsc::Receiver<BrokerFrame>,
    mut context: FrameContext<'_>,
) -> Result<(), String> {
    if !context.handshake(&mut frames).await? {
        return Ok(());
    }
    match multiplex(frames, context).await {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(()) => Ok(()),
    }
}

async fn multiplex(
    mut frames: mpsc::Receiver<BrokerFrame>,
    context: FrameContext<'_>,
) -> ControlFlow<Result<(), String>> {
    let mut active = FuturesUnordered::new();
    let mut ordinary = Order::default();
    let mut completions = Order::default();
    let mut rpc = Credits::new();
    let mut publishes = Credits::new();
    loop {
        let full = active.len() >= MAX_ACTIVE;
        let stall = full.then(|| context.sink.wait_for_room());
        let next = tokio::select! {
            biased;
            Some(result) = active.next(), if !active.is_empty() => {
                settle(result)?;
                continue;
            }
            next = frames.recv(), if !full => next,
        };
        drop(stall);
        let Some(BrokerFrame { frame, received_at }) = next else {
            break;
        };
        context.runtime.increment_messages_received();
        context.ingress.record_frame_received(context.session_id);
        let prepared = match prepare_frame(
            context.session,
            &frame.bytes,
            context.ingress,
            received_at,
            Some(context.sink),
        ) {
            Ok(prepared) => prepared,
            Err(error) => return ControlFlow::Break(Err(error.to_string())),
        };
        let Some(super::Prepared {
            kind,
            completion,
            publish,
            dispatch: work,
        }) = prepared
        else {
            context.sink.admitted(received_at);
            continue;
        };
        let permit = if completion {
            let deadline = tokio::time::Instant::from_std(received_at + COMPLETION_WAIT);
            let credit = rpc.acquire(&mut active, context.sink, deadline).await?;
            if credit.is_none() {
                return ControlFlow::Break(Err("session admission deadline expired".into()));
            }
            credit
        } else if publish {
            let credit = publishes
                .acquire_while_moving(&mut active, context.sink)
                .await?;
            if credit.is_none() {
                // Nobody waits for an answer, so the publish only counts.
                crate::observability::counter_inc(
                    crate::observability::METRIC_TRANSPORT_DROPPED_MESSAGES,
                );
                context.sink.admitted(received_at);
                continue;
            }
            credit
        } else {
            None
        };
        // Unregistering fails the calls of the worker that have no result yet.
        let results = (kind == RPC_UNREGISTER)
            .then(|| completions.0.clone())
            .flatten();
        let order = if completion {
            &mut completions
        } else {
            &mut ordinary
        };
        let (prior, turn) = order.append(context.sink, received_at);
        active.push(async move {
            for prior in [prior, results].into_iter().flatten() {
                let _ = prior.await;
            }
            TURN.scope(
                RefCell::new(Some(turn)),
                EXTRA.scope(permit, frame.dispatch(|_| work)),
            )
            .await
        });
    }
    // The client stopped sending. What it sent before still counts.
    while let Some(result) = active.next().await {
        settle(result)?;
    }
    ControlFlow::Continue(())
}

#[cfg(test)]
mod tests;
