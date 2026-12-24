// LAYER: RUNTIME
//! The answer to a request that its domain can no longer answer.
//!
//! A domain takes a client request over when the mailbox of its route family
//! accepts it. If the family fails after that, the request is dropped: from the
//! mailbox, from the handler that panicked, or from the state that kept it for
//! later. Nobody else would tell the client, whose connection also keeps a place
//! for each unanswered request. So a [`GuardedRequest`] answers when it is
//! dropped.

use super::{ClientFrameMeta, Envelope, Router};
use std::ops::Deref;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;

/// What the client is told. The request may have run before the family failed.
pub const FAMILY_FAILED: &str =
    "the route family failed before it answered; the outcome is unknown";

/// How one domain answers for a failed route family.
pub struct LastAnswer {
    router: Arc<Router>,
    read_meta: fn(&Envelope) -> Option<ClientFrameMeta>,
    build: fn(&Envelope, ClientFrameMeta) -> Option<Envelope>,
}

impl LastAnswer {
    /// `read_meta` returns `None` for an envelope that is not a client request.
    /// `build` makes the final error answer, and must not block.
    #[must_use]
    pub fn new(
        router: Arc<Router>,
        read_meta: fn(&Envelope) -> Option<ClientFrameMeta>,
        build: fn(&Envelope, ClientFrameMeta) -> Option<Envelope>,
    ) -> Arc<Self> {
        Arc::new(Self {
            router,
            read_meta,
            build,
        })
    }

    /// Guard a request that enters a mailbox.
    #[must_use]
    pub fn guard(self: &Arc<Self>, request: Envelope) -> GuardedRequest {
        GuardedRequest {
            request,
            last_answer: Some(self.clone()),
        }
    }

    /// Guard a request that the family keeps, to answer it later.
    #[must_use]
    pub fn hold(self: &Arc<Self>, request: &Envelope, meta: ClientFrameMeta) -> GuardedRequest {
        self.guard(request.clone_for_deferred_reply_with(meta))
    }

    fn send(&self, request: &Envelope) {
        let held = request.payload::<ClientFrameMeta>().copied();
        let Some(meta) = held.or_else(|| (self.read_meta)(request)) else {
            return;
        };
        if request.is_closed_session_work(meta.session_id) || !request.try_claim_reply() {
            return;
        }
        let Some(answer) = (self.build)(request, meta) else {
            return;
        };
        if let Err(error) = self.router.route(answer) {
            tracing::debug!(
                session = meta.session_id,
                error = %error,
                "Last answer of a failed route family was not delivered"
            );
        }
    }
}

/// A client request that is answered at the latest when it is dropped.
///
/// It says nothing if the reply was claimed before, so every final answer of
/// the domain has to claim it with [`Envelope::try_claim_reply`]. It also says
/// nothing to a session that has ended.
pub struct GuardedRequest {
    request: Envelope,
    last_answer: Option<Arc<LastAnswer>>,
}

impl GuardedRequest {
    /// Drop the request without an answer, because the family has handled it or
    /// the caller answers it.
    pub fn release(mut self) {
        self.last_answer = None;
    }
}

impl Deref for GuardedRequest {
    type Target = Envelope;

    fn deref(&self) -> &Envelope {
        &self.request
    }
}

impl Drop for GuardedRequest {
    fn drop(&mut self) {
        let Some(last_answer) = self.last_answer.take() else {
            return;
        };
        // A panic may be unwinding already, and a second one that leaves this
        // function would end the process.
        if catch_unwind(AssertUnwindSafe(|| last_answer.send(&self.request))).is_err() {
            tracing::error!("Last answer of a failed route family panicked");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::routing::{session_inbox_address, Route, RouteAddress, RouteFamily};
    use crate::runtime::{ClientChannel, DeliveryError, Mailbox, MailboxSink, SessionCleanup};

    const SESSION: u64 = 7;

    fn family() -> RouteFamily {
        RouteFamily::new(1)
    }

    fn meta() -> ClientFrameMeta {
        ClientFrameMeta::new(SESSION, ClientChannel::Sub, 100, family())
    }

    /// The payload of a client request in these tests is its frame metadata.
    fn last_answer(router: &Arc<Router>) -> Arc<LastAnswer> {
        LastAnswer::new(
            router.clone(),
            |_| None,
            |request, meta| request.try_reply_to(meta.message_type),
        )
    }

    fn domain() -> RouteAddress {
        RouteAddress::new(family(), Route::new("kv://inbound"))
    }

    fn request(router: &Router) -> Envelope {
        let inbox = session_inbox_address(family(), SESSION);
        router.retain_session_work(Envelope::from_route(inbox, domain(), meta()))
    }

    fn router_with_inbox(sink: Arc<dyn MailboxSink>) -> Arc<Router> {
        let router = Arc::new(Router::new());
        router.register(session_inbox_address(family(), SESSION), sink);
        router
    }

    fn answers(mailbox: &Mailbox) -> Vec<u16> {
        std::iter::from_fn(|| mailbox.receiver().try_recv().ok())
            .filter_map(Envelope::into_payload)
            .collect()
    }

    #[test]
    fn should_answer_once_when_a_request_is_dropped_by_all_of_its_owners() {
        // Arrange
        let mailbox = Arc::new(Mailbox::new(8));
        let router = router_with_inbox(mailbox.clone());
        let last_answer = last_answer(&router);
        let running = last_answer.guard(request(&router));
        let held = last_answer.hold(&running, meta());

        // Act
        drop(running);
        drop(held);

        // Assert
        assert_eq!(answers(&mailbox), [100]);
    }

    #[test]
    fn should_say_nothing_when_the_request_needs_no_answer() {
        // Arrange
        let mailbox = Arc::new(Mailbox::new(8));
        let router = router_with_inbox(mailbox.clone());
        let last_answer = last_answer(&router);
        let answered = last_answer.guard(request(&router));
        assert!(answered.try_claim_reply());
        let inbox = session_inbox_address(family(), SESSION);
        let not_a_request = last_answer.guard(Envelope::from_route(inbox, domain(), "event"));

        // Act
        last_answer.guard(request(&router)).release();
        drop(answered);
        drop(not_a_request);

        // Assert
        assert_eq!(answers(&mailbox), Vec::<u16>::new());
    }

    #[test]
    fn should_say_nothing_to_a_session_that_has_ended() {
        // Arrange
        let mailbox = Arc::new(Mailbox::new(8));
        let router = router_with_inbox(mailbox.clone());
        let last_answer = last_answer(&router);
        let held = last_answer.hold(&request(&router), meta());
        let cleanup = SessionCleanup {
            session_id: SESSION,
        };
        let _ = router.retain_session_work(Envelope::new(domain(), cleanup));

        // Act
        drop(held);

        // Assert
        assert_eq!(answers(&mailbox), Vec::<u16>::new());
    }

    #[test]
    fn should_survive_an_answer_that_panics_while_a_panic_unwinds() {
        // Arrange
        struct PanickingInbox;
        impl MailboxSink for PanickingInbox {
            fn deliver(&self, _: Envelope) -> Result<(), DeliveryError> {
                panic!("the inbox fails");
            }
            fn deliver_high_priority(&self, envelope: Envelope) -> Result<(), DeliveryError> {
                self.deliver(envelope)
            }
        }
        let router = router_with_inbox(Arc::new(PanickingInbox));
        let guarded = last_answer(&router).guard(request(&router));

        // Act
        let unwound = catch_unwind(AssertUnwindSafe(|| {
            let _running = guarded;
            panic!("the handler fails");
        }));

        // Assert
        let panic = unwound.expect_err("the handler panics");
        assert_eq!(panic.downcast_ref(), Some(&"the handler fails"));
    }
}
