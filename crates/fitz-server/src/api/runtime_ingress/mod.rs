mod admission;
mod auth_session_setup;
mod builder_and_sessions;
mod control_announcements;
mod dispatch_policy;
mod domain_error_answers;
mod domain_frame_dispatcher;
pub(crate) mod domain_registry;
mod frame_authorization;
mod session_authenticator;
mod session_cleanup_coordinator;
mod session_registry;
mod trait_impls;
mod types_and_helpers;
mod unreadable_requests;

use crate::observability as obs;
use crate::protocol::frame::ChannelId;
use crate::runtime::DomainKind as DispatchDomain;
use crate::session::{CloseReason, SessionInfo};
use bytes::Bytes;
use std::borrow::Cow;
use tracing::{debug, trace, warn};

#[cfg(test)]
use types_and_helpers::{
    dispatch_session_cleanup, dispatch_session_cleanup_for_domains,
    is_pattern_authorization_target, is_subscription_registration_message,
};
use types_and_helpers::{
    extract_auth_route_for_domain, AuthorizationFailure, AuthorizationPolicy, AuthorizationTargets,
    DomainAuthorizationSpec, DomainDispatchPayload, DomainDispatchRequest, PendingSessionCleanup,
};

pub(in crate::api) use admission::COMPLETION_WAIT;
pub(in crate::api) use domain_error_answers::count_call_refused_by_transport;
pub use types_and_helpers::{Ingress, IngressDecision, RuntimeIngress, SessionEvent, SessionFrame};

#[cfg(test)]
mod tests;
