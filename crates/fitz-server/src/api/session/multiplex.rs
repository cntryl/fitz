//! One decoder per connection. A turn ends at mailbox admission, while the
//! receipt can stay pending until the actor answers or its deadline expires.
use super::{prepare_frame, Ingress, Session, SessionError};
use crate::api::{
    handlers::SessionCloseFinalizer,
    ingress::{within_connect_deadline, PendingConnectPermit},
    outbound::SessionOutboundSink,
    tcp::BrokerFrame,
};
use crate::runtime::routing::{session_inbox_address, RouteAddress};
use futures_util::{stream::FuturesUnordered, StreamExt};
use std::{
    cell::RefCell,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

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

#[derive(Default)]
struct Order(Option<oneshot::Receiver<()>>);

impl Order {
    fn append(
        &mut self,
        sink: &Arc<SessionOutboundSink>,
        arrival: Instant,
    ) -> (Option<oneshot::Receiver<()>>, Turn) {
        let (next, prior) = oneshot::channel();
        (
            self.0.replace(prior),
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

async fn run_frames(
    mut frames: mpsc::Receiver<BrokerFrame>,
    mut context: FrameContext<'_>,
) -> Result<(), String> {
    if !context.handshake(&mut frames).await? {
        return Ok(());
    }
    let mut active = FuturesUnordered::new();
    let mut ordinary = Order::default();
    let mut completions = Order::default();
    let rpc = Arc::new(Semaphore::new(64));
    let publishes = Arc::new(Semaphore::new(64));
    loop {
        let next = tokio::select! {
            biased;
            Some(result) = active.next(), if !active.is_empty() => {
                let result: Result<(), SessionError> = result;
                if let Err(error) = result {
                    if super::is_stale_session_frame_error(&error) {
                        return Ok(());
                    }
                    return Err(error.to_string());
                }
                continue;
            }
            next = frames.recv() => next,
        };
        let Some(BrokerFrame { frame, received_at }) = next else {
            return Ok(());
        };
        context.runtime.increment_messages_received();
        context.ingress.record_frame_received(context.session_id);
        let Some(super::Prepared {
            completion,
            publish,
            dispatch: work,
        }) = prepare_frame(
            context.session,
            &frame.bytes,
            context.ingress,
            received_at,
            Some(context.sink),
        )
        .map_err(|e| e.to_string())?
        else {
            context.sink.admitted(received_at);
            continue;
        };
        let extra = if completion {
            Some(&rpc)
        } else if publish {
            Some(&publishes)
        } else {
            None
        };
        let permit = if let Some(extra) = extra {
            let deadline = tokio::time::Instant::from_std(received_at + Duration::from_secs(5));
            let permit = extra.clone().acquire_owned();
            tokio::pin!(permit);
            let _stall = context.sink.wait_for_room();
            // Keep driving admission and receipt futures while waiting for a
            // credit. A completed receipt may be holding the very last one.
            loop {
                tokio::select! {
                    acquired = &mut permit => break Some(Arc::new(acquired.map_err(|_| "session closed")?)),
                    Some(result) = active.next(), if !active.is_empty() => result.map_err(|e: SessionError| e.to_string())?,
                    () = tokio::time::sleep_until(deadline) => return Err("session admission deadline expired".into()),
                }
            }
        } else {
            None
        };
        let order = if completion {
            &mut completions
        } else {
            &mut ordinary
        };
        let (prior, turn) = order.append(context.sink, received_at);
        active.push(async move {
            if let Some(prior) = prior {
                let _ = prior.await;
            }
            TURN.scope(
                RefCell::new(Some(turn)),
                EXTRA.scope(permit, frame.dispatch(|_| work)),
            )
            .await
        });
    }
}
