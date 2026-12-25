//! Room for the frames that both listeners hold in memory: incoming ones that
//! wait for their session, and outgoing ones that wait for their client.
//!
//! [`TransportLimits`] has every limit, and docs/operations/resource-limits.md
//! has them in a table.
//!
//! Everybody takes room by one rule: only while they hold less than what is
//! still free. A single busy holder thus leaves room for a quiet one beside it,
//! and holders that stay busy end up with equal parts, one of which stays free.
//! Notice bounds its waiting publishes in the same way.
//!
//! A reservation follows the `Bytes` and is given back when the last clone or
//! slice is dropped, so nothing that ends a session can forget it. This bounds
//! frame bytes, not storage or parser workspaces.

use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Each direction of a session may always hold this much, so CONNECT, small
/// requests and their answers pass when everything else is full. The refusals of
/// 64 requests, as many as may be in flight, take 7,616 of these bytes. They
/// pass even in a family without any room if the session holds nothing else.
///
/// These bytes are not in the counts that sessions share.
pub(crate) const FLOOR_BYTES: usize = 8 * 1024;

/// How long an RPC response or a cancellation waits in its connection for room.
const RESULT_PATIENCE: Duration = Duration::from_secs(5);
const RESULT_RETRY_INTERVAL: Duration = Duration::from_millis(10);

/// Whose limit refuses a frame or a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Full {
    /// The session's own.
    Session,
    /// That of its family, of the broker, or of all that have not authenticated.
    Shared,
}

/// How many bytes may be held, floors not included.
///
/// Room is taken for whole messages: whoever is below a limit may exceed it by
/// one message. Only `direction` is never exceeded.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TransportLimits {
    /// By one direction of one session. Requests that wait thus never take the
    /// room of the session's own replies.
    direction: usize,
    /// By all connections together that have not authenticated yet.
    strangers: usize,
    /// By all sessions of one route family.
    family: usize,
    /// By the whole broker.
    broker: usize,
    /// By the whole broker, for required frames. Refusing one costs a session its
    /// connection, so `family` and `broker` do not apply to them. One family still
    /// leaves half of the ceiling free. It thus closes no session of another family
    /// that holds less than a quarter of the ceiling.
    ceiling: usize,
}

/// What a frame is. This decides which limits it has to respect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// It can be refused or dropped.
    Ordinary,
    /// A call for a worker. It can wait in the RPC domain. A worker always keeps
    /// half of its room for the replies to its own requests.
    Call,
    /// An RPC response or a cancellation from a client. It can wait in its
    /// connection. Accepting one leads to a reply of the same size, which must
    /// find room.
    Result,
    /// A cancellation for a worker, or the answer to one from a caller. Each has
    /// a few bytes, so the message slots of the session bound them.
    Stop,
    /// A reply. Refusing it costs the session its connection.
    Required,
}

impl Kind {
    /// Whether the frame leaves room for the other sessions of its family, and
    /// is refused before the family is full.
    fn shares_the_family(self) -> bool {
        matches!(self, Self::Ordinary | Self::Call)
    }
}

impl TransportLimits {
    pub(crate) fn for_message_limit(max_message_bytes: usize) -> Self {
        let two_messages = max_message_bytes.saturating_mul(2);
        Self::new(
            two_messages.max(8 * 1024 * 1024),
            two_messages.max(64 * 1024 * 1024),
        )
    }

    /// `direction` for each direction of a session, and enough for one family to
    /// fill `shared` and still leave the part of one more session free.
    pub(crate) fn new(direction: usize, shared: usize) -> Self {
        let family = shared.saturating_add(direction);
        let broker = family.saturating_mul(2);
        Self {
            direction,
            strangers: shared / 2,
            family,
            broker,
            ceiling: broker.saturating_add(family),
        }
    }

    /// What a worker may hold before it gets another call.
    fn calls(&self) -> usize {
        self.direction / 2
    }

    /// What the broker may hold before it takes a frame of this kind.
    fn of_broker(&self, kind: Kind) -> usize {
        match kind {
            Kind::Ordinary | Kind::Call => self.broker,
            Kind::Result => self.broker.saturating_add(self.family / 2),
            Kind::Stop | Kind::Required => self.ceiling,
        }
    }
}

/// What all sessions of the broker hold together.
#[derive(Debug)]
pub(crate) struct BrokerBudget {
    limits: TransportLimits,
    held: AtomicUsize,
    strangers: AtomicUsize,
    families: Mutex<HashMap<u32, Arc<FamilyAccount>>>,
    forwarding: AtomicUsize,
}

impl BrokerBudget {
    pub(crate) fn new(limits: TransportLimits) -> Self {
        Self {
            limits,
            held: AtomicUsize::new(0),
            strangers: AtomicUsize::new(0),
            families: Mutex::default(),
            forwarding: AtomicUsize::new(0),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn held(&self) -> usize {
        self.held.load(Relaxed) + self.forwarding.load(Relaxed)
    }
}

#[derive(Debug, Default)]
struct FamilyAccount {
    held: AtomicUsize,
    forwarding: AtomicUsize,
}

/// An incoming frame and the space for the reply it can become.
#[derive(Debug)]
pub(crate) struct Incoming {
    pub(crate) bytes: Bytes,
    pub(super) room: Option<Arc<ReplyRoom>>,
}

tokio::task_local! {
    static FORWARDING: Arc<ReplyRoom>;
}

impl Incoming {
    pub(crate) async fn dispatch<F: Future>(self, process: impl FnOnce(Bytes) -> F) -> F::Output {
        let work = process(self.bytes);
        match self.room {
            Some(room) => FORWARDING.scope(room, work).await,
            None => work.await,
        }
    }
}

/// Attach the reservation to the domain envelope before the task can stop
/// waiting for it. A queued response can outlive the ingress deadline.
pub(super) fn hand_off(message: u16, envelope: &mut fitz_core::runtime::Envelope) {
    if message == 303 {
        let _ = FORWARDING.try_with(|room| envelope.set_reply_room(room.clone()));
    }
}

/// Additional space for the copy that goes to the caller. It is held from
/// admission, including while the worker's original frame is still live.
#[derive(Debug)]
pub(super) struct ReplyRoom(Mutex<Option<ForwardSpace>>);

#[derive(Debug)]
struct ForwardSpace {
    broker: Arc<BrokerBudget>,
    family: Arc<FamilyAccount>,
    bytes: usize,
}

impl ReplyRoom {
    fn reserve(
        broker: &Arc<BrokerBudget>,
        family: &Arc<FamilyAccount>,
        bytes: usize,
    ) -> Result<Arc<Self>, Full> {
        // A separate allowance keeps a stream of unrelated replies from using
        // the space promised to a result. Families share it as for other frames.
        let limit = broker.limits.family;
        let used = family
            .forwarding
            .try_update(Relaxed, Relaxed, |held| {
                (held < limit / 2 && held + broker.forwarding.load(Relaxed) < limit)
                    .then_some(held + bytes)
            })
            .map_err(|_| Full::Shared)?;
        broker
            .forwarding
            .try_update(Relaxed, Relaxed, |held| {
                (used + held < limit).then_some(held + bytes)
            })
            .map_err(|_| {
                family.forwarding.fetch_sub(bytes, Relaxed);
                Full::Shared
            })?;
        Ok(Arc::new(Self(Mutex::new(Some(ForwardSpace {
            broker: broker.clone(),
            family: family.clone(),
            bytes,
        })))))
    }

    fn take(&self, account: &SessionAccount, bytes: usize) -> Result<ForwardSpace, Full> {
        let mut slot = self.0.lock();
        let space = slot.as_ref().ok_or(Full::Shared)?;
        let family = account.family.get().ok_or(Full::Shared)?;
        if bytes > space.bytes || !Arc::ptr_eq(&space.family, family) {
            return Err(Full::Shared);
        }
        slot.take().ok_or(Full::Shared)
    }
}

impl Drop for ForwardSpace {
    fn drop(&mut self) {
        self.broker.forwarding.fetch_sub(self.bytes, Relaxed);
        self.family.forwarding.fetch_sub(self.bytes, Relaxed);
    }
}

/// What one session holds. All clones count together.
#[derive(Clone, Debug)]
pub(crate) struct BufferBudget(Arc<SessionAccount>);

#[derive(Debug)]
struct SessionAccount {
    /// A copy, so that small frames do not touch what all sessions share.
    limits: TransportLimits,
    broker: Arc<BrokerBudget>,
    /// What the session's family holds. Empty until the session authenticates.
    family: OnceLock<Arc<FamilyAccount>>,
    incoming: AtomicUsize,
    outgoing: AtomicUsize,
}

#[derive(Clone, Copy, Debug)]
enum Direction {
    Incoming,
    Outgoing,
}

/// Where a frame counts besides its session.
#[derive(Clone, Copy, Debug)]
enum Share {
    Floor,
    Strangers,
    Family,
}

impl SessionAccount {
    fn held(&self, direction: Direction) -> &AtomicUsize {
        match direction {
            Direction::Incoming => &self.incoming,
            Direction::Outgoing => &self.outgoing,
        }
    }

    /// Where the session's frames count now, and the limit there.
    fn share(&self) -> (Share, &AtomicUsize, usize) {
        self.family.get().map_or(
            (
                Share::Strangers,
                &self.broker.strangers,
                self.limits.strangers,
            ),
            |family| (Share::Family, &family.held, self.limits.family),
        )
    }
}

impl BufferBudget {
    pub(crate) fn new(broker: Arc<BrokerBudget>) -> Self {
        Self(Arc::new(SessionAccount {
            limits: broker.limits,
            broker,
            family: OnceLock::new(),
            incoming: AtomicUsize::new(0),
            outgoing: AtomicUsize::new(0),
        }))
    }

    /// Counts the frames of a session that has authenticated in its family.
    pub(crate) fn join_family(&self, family: u32) {
        self.0.family.get_or_init(|| {
            self.0
                .broker
                .families
                .lock()
                .entry(family)
                .or_default()
                .clone()
        });
    }

    /// Takes room for a frame from the client.
    pub(crate) fn incoming(&self, frame: Bytes) -> Result<Incoming, Full> {
        let limit = self.0.limits.direction;
        let forwards = message_type(&frame) == Some(303);
        let bytes = self.hold(Direction::Incoming, frame, limit, |frame| {
            if is_result(frame) {
                Kind::Result
            } else {
                Kind::Ordinary
            }
        })?;
        let room = if forwards {
            self.0
                .family
                .get()
                .map(|family| ReplyRoom::reserve(&self.0.broker, family, bytes.len()))
                .transpose()?
        } else {
            None
        };
        Ok(Incoming { bytes, room })
    }

    /// Takes room for a refused frame from the client if that can wait. Its
    /// connection reads nothing more meanwhile, so waiting costs no memory.
    pub(crate) async fn incoming_later(&self, frame: &Bytes) -> Option<Incoming> {
        if !is_result(frame) {
            return None;
        }
        let deadline = tokio::time::Instant::now() + RESULT_PATIENCE;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(RESULT_RETRY_INTERVAL).await;
            if let Ok(frame) = self.incoming(frame.clone()) {
                return Some(frame);
            }
        }
        None
    }

    /// Takes room for a frame to the client. If `required` says so, only the
    /// session's own limit and the family's part of the ceiling can refuse it.
    pub(crate) fn outgoing(
        &self,
        frame: Bytes,
        required: impl FnOnce(&[u8]) -> bool,
    ) -> Result<Bytes, Full> {
        let limits = &self.0.limits;
        let limit = match message_type(&frame) {
            Some(302) => limits.calls(),
            _ => limits.direction,
        };
        self.hold(
            Direction::Outgoing,
            frame,
            limit,
            |frame| match message_type(frame) {
                Some(302) => Kind::Call,
                Some(305) => Kind::Stop,
                _ if required(frame) => Kind::Required,
                _ => Kind::Ordinary,
            },
        )
    }

    /// A forwarded result already has room in the broker and family. Only the
    /// receiving session can still be full.
    pub(super) fn forwarded(&self, frame: Bytes, room: &ReplyRoom) -> Result<Bytes, Full> {
        let space = room.take(&self.0, frame.len())?;
        let (_, mut reservation) =
            self.reserve_direction(Direction::Outgoing, frame.len(), self.0.limits.direction)?;
        reservation.forwarding = Some(space);
        Ok(Bytes::from_owner(HeldFrame {
            bytes: frame,
            _reservation: reservation,
        }))
    }

    /// Whether a call for the client would find room now. Encoding it copies it.
    pub(crate) fn has_room_for_call(&self, bytes: usize) -> bool {
        let limits = &self.0.limits;
        let held = self.0.outgoing.load(Relaxed);
        let with_call = held.saturating_add(bytes);
        if with_call > limits.calls() {
            return false;
        }
        let (_, family, family_limit) = self.0.share();
        let of_family = family.load(Relaxed);
        let of_broker = self.0.broker.held.load(Relaxed);
        with_call <= FLOOR_BYTES
            || (held + of_family < family_limit
                && of_family + of_broker < limits.of_broker(Kind::Call))
    }

    /// Whether the broker should start another request of this session. While
    /// its family or the broker is full, a session that has not read the last
    /// replies gets no more of them.
    pub(crate) fn has_room_for_replies(&self) -> bool {
        let held = self.0.outgoing.load(Relaxed);
        if held <= FLOOR_BYTES {
            return true;
        }
        let (_, family, limit) = self.0.share();
        let of_family = family.load(Relaxed);
        let of_broker = self.0.broker.held.load(Relaxed);
        held + of_family < limit && of_family + of_broker < self.0.limits.broker
    }

    fn hold(
        &self,
        direction: Direction,
        frame: Bytes,
        limit: usize,
        kind: impl FnOnce(&[u8]) -> Kind,
    ) -> Result<Bytes, Full> {
        let reservation = self.reserve(direction, frame.len(), limit, || kind(&frame))?;
        Ok(Bytes::from_owner(HeldFrame {
            bytes: frame,
            _reservation: reservation,
        }))
    }

    fn reserve_direction(
        &self,
        direction: Direction,
        bytes: usize,
        limit: usize,
    ) -> Result<(usize, Reservation), Full> {
        let held = self
            .0
            .held(direction)
            .try_update(Relaxed, Relaxed, |held| {
                held.checked_add(bytes).filter(|total| *total <= limit)
            })
            .map_err(|_| Full::Session)?;
        Ok((
            held,
            Reservation {
                account: self.0.clone(),
                direction,
                bytes,
                share: Share::Floor,
                forwarding: None,
            },
        ))
    }

    /// Takes `bytes` from the session, up to `limit`, its family and the broker.
    ///
    /// Each count is checked and raised in one step, so it exceeds its own limit
    /// by at most one message, whatever other threads do. The three steps
    /// together are not one. Between them, the counts taken from one level can
    /// be out of date when the next one uses them. That can make a share a
    /// little larger or smaller than an equal part, but not break a limit. A
    /// frame that the broker refuses counts in no family, unless the last room
    /// went to another thread at that moment.
    fn reserve(
        &self,
        direction: Direction,
        bytes: usize,
        limit: usize,
        kind: impl FnOnce() -> Kind,
    ) -> Result<Reservation, Full> {
        let account = &*self.0;
        let limits = &account.limits;
        let (held, mut reservation) = self.reserve_direction(direction, bytes, limit)?;
        if held + bytes <= FLOOR_BYTES {
            return Ok(reservation);
        }
        let kind = kind();
        if kind == Kind::Stop {
            return Ok(reservation);
        }

        let (share, family, family_limit) = account.share();
        // Whoever has not authenticated has no outcome that could get lost.
        let kind = match share {
            Share::Family => kind,
            Share::Floor | Share::Strangers => Kind::Ordinary,
        };
        let broker_limit = limits.of_broker(kind);
        let of_all = &account.broker.held;
        let of_family = family
            .try_update(Relaxed, Relaxed, |of_family| {
                let room = of_family + of_all.load(Relaxed) < broker_limit
                    && (!kind.shares_the_family() || held + of_family < family_limit);
                room.then_some(of_family + bytes)
            })
            .map_err(|_| Full::Shared)?;
        of_all
            .try_update(Relaxed, Relaxed, |of_broker| {
                (of_family + of_broker < broker_limit).then_some(of_broker + bytes)
            })
            .map_err(|_| {
                family.fetch_sub(bytes, Relaxed);
                Full::Shared
            })?;
        reservation.share = share;
        Ok(reservation)
    }
}

/// A session whose family has no room left, and the replies that take the room.
#[cfg(test)]
pub(crate) fn session_without_room() -> (BufferBudget, Vec<Bytes>) {
    let limits = TransportLimits::new(64 * 1024, 512 * 1024);
    let broker = Arc::new(BrokerBudget::new(limits));
    let session = || {
        let session = BufferBudget::new(broker.clone());
        session.join_family(1);
        session
    };
    let reply = || session().outgoing(vec![0; 16 * 1024].into(), |_| true).ok();
    (session(), std::iter::from_fn(reply).collect())
}

impl Default for BufferBudget {
    fn default() -> Self {
        Self::new(Arc::new(BrokerBudget::new(
            TransportLimits::for_message_limit(0),
        )))
    }
}

/// Whether the frame reports work that the broker waits for: an RPC RESPONSE
/// (303), or a cancellation or its acknowledgement (304). Refusing one would
/// lose a result, and accepting it lets the broker free memory.
fn is_result(frame: &[u8]) -> bool {
    matches!(message_type(frame), Some(303 | 304))
}

fn message_type(frame: &[u8]) -> Option<u16> {
    frame.first_chunk().map(|kind| u16::from_be_bytes(*kind))
}

struct HeldFrame {
    bytes: Bytes,
    _reservation: Reservation,
}

impl AsRef<[u8]> for HeldFrame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Room that was taken. Dropping it gives the room back.
struct Reservation {
    account: Arc<SessionAccount>,
    direction: Direction,
    bytes: usize,
    share: Share,
    forwarding: Option<ForwardSpace>,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let Self {
            account,
            direction,
            bytes,
            share,
            ..
        } = self;
        let shared = match share {
            Share::Floor => None,
            Share::Strangers => Some(&account.broker.strangers),
            // A session stays in the family it joined.
            Share::Family => account.family.get().map(|family| &family.held),
        };
        if let Some(shared) = shared {
            account.broker.held.fetch_sub(*bytes, Relaxed);
            shared.fetch_sub(*bytes, Relaxed);
        }
        account.held(*direction).fetch_sub(*bytes, Relaxed);
    }
}

#[cfg(test)]
mod tests;
