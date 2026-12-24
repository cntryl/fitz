use super::{debug, obs, RuntimeIngress, SessionEvent};
use crate::session::{SessionInfo, SessionPermissions};

#[derive(Clone)]
pub(super) struct SessionRegistry {
    pub(super) accepting_sessions: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub(super) sessions: std::sync::Arc<dashmap::DashMap<u64, SessionInfo>>,
    pub(super) session_actors:
        std::sync::Arc<dashmap::DashMap<u64, crate::session::actor::SessionActor>>,
    pub(super) session_inbox_routes:
        std::sync::Arc<dashmap::DashMap<u64, crate::runtime::routing::Route>>,
    pub(super) closing_sessions: std::sync::Arc<dashmap::DashMap<u64, ()>>,
    pub(super) connecting_sessions: std::sync::Arc<dashmap::DashSet<u64>>,
    pub(super) event_handler: Option<std::sync::Arc<dyn Fn(SessionEvent) + Send + Sync>>,
    pub(super) admin_read_model:
        Option<std::sync::Arc<crate::control::admin::read_model::AdminReadModel>>,
    pub(super) auth_required: bool,
}

impl RuntimeIngress {
    pub(super) fn session_registry(&self) -> &SessionRegistry {
        &self.registry
    }
}

impl SessionRegistry {
    pub(super) fn retain_session_work(
        &self,
        session_id: u64,
        router: Option<&crate::runtime::Router>,
    ) -> Result<Option<crate::runtime::Envelope>, String> {
        let session = self
            .sessions
            .get(&session_id)
            .ok_or_else(|| format!("unknown session: {session_id}"))?;
        Ok(router.map(|router| {
            let address =
                crate::runtime::routing::session_inbox_address(session.route_family, session_id);
            router.retain_session_work(crate::runtime::Envelope::from_route(
                address.clone(),
                address,
                (),
            ))
        }))
    }

    pub(super) fn open_session(&self, session: SessionInfo) -> u64 {
        let session_id = session.session_id;
        self.closing_sessions.remove(&session_id);

        if let Ok(collector) = std::panic::catch_unwind(crate::observability::metrics) {
            collector.counter_inc(obs::METRIC_SESSIONS_CREATED);
        }

        debug!(
            session_id = session_id,
            transport = %session.transport_kind,
            peer_addr = ?session.peer_addr,
            authenticated = session.authenticated,
            "Ingress: session opened"
        );

        self.sessions.insert(session_id, session.clone());
        self.session_inbox_routes.insert(
            session_id,
            crate::runtime::routing::Route::new(format!("inbox://session/{session_id}")),
        );
        if let Some(admin_read_model) = &self.admin_read_model {
            admin_read_model.record_session_open(&session);
        }

        let permissions = if self.auth_required {
            session.permissions_snapshot.clone()
        } else {
            SessionPermissions::all()
        };

        self.session_actors.insert(
            session_id,
            crate::session::actor::SessionActor::new(
                crate::session::session::SessionId(session_id),
                permissions,
            ),
        );

        if let Some(handler) = &self.event_handler {
            handler(SessionEvent::Open(session_id, session));
        }

        session_id
    }

    pub(super) fn session_actor(
        &self,
        session_id: u64,
    ) -> Option<crate::session::actor::SessionActor> {
        self.session_actors
            .get(&session_id)
            .map(|entry| entry.value().clone())
    }

    pub(super) fn session(&self, session_id: u64) -> Option<SessionInfo> {
        self.sessions
            .get(&session_id)
            .map(|entry| entry.value().clone())
    }

    pub(super) fn active_sessions(&self) -> Vec<SessionInfo> {
        self.sessions
            .iter()
            .map(|entry| entry.value().clone())
            .collect()
    }

    pub(super) fn active_sessions_bounded(&self, limit: usize) -> (Vec<SessionInfo>, bool) {
        self.active_sessions_bounded_for_family(None, limit, limit.saturating_add(1))
    }

    /// Up to `limit` sessions of `families`, which are sorted, and whether
    /// those families have more. Sessions of other families take no place.
    pub(super) fn sessions_of_families(
        &self,
        families: &[u64],
        limit: usize,
    ) -> (Vec<SessionInfo>, bool) {
        let mut sessions = Vec::new();
        for entry in self.sessions.iter() {
            if families
                .binary_search(&entry.route_family.as_u64())
                .is_err()
            {
                continue;
            }
            if sessions.len() == limit {
                return (sessions, true);
            }
            sessions.push(entry.value().clone());
        }
        (sessions, false)
    }

    pub(super) fn active_sessions_bounded_for_family(
        &self,
        family: Option<u64>,
        limit: usize,
        max_examined: usize,
    ) -> (Vec<SessionInfo>, bool) {
        let mut sessions = Vec::with_capacity(limit);
        let mut truncated = false;
        let mut examined = 0;
        for entry in self.sessions.iter().take(max_examined) {
            examined += 1;
            if family.is_some_and(|family| entry.route_family.as_u64() != family) {
                continue;
            }
            if sessions.len() == limit {
                truncated = true;
                break;
            }
            sessions.push(entry.value().clone());
        }
        truncated |= examined == max_examined && self.sessions.len() > examined;
        (sessions, truncated)
    }

    pub(super) fn session_count(&self) -> usize {
        self.sessions.len()
    }

    pub(super) fn route_family(
        &self,
        session_id: u64,
    ) -> Option<crate::runtime::routing::RouteFamily> {
        self.sessions
            .get(&session_id)
            .map(|session| session.route_family)
    }

    pub(super) fn record_frame_received(&self, session_id: u64) {
        if let Some(session) = self.sessions.get(&session_id) {
            session.record_frame_received();
        }
    }

    pub(super) fn record_frame_sent(&self, session_id: u64) {
        if let Some(session) = self.sessions.get(&session_id) {
            session.record_frame_sent();
        }
    }

    pub(super) fn cached_inbox_route(&self, session_id: u64) -> crate::runtime::routing::Route {
        self.session_inbox_routes.get(&session_id).map_or_else(
            || crate::runtime::routing::Route::new(format!("inbox://session/{session_id}")),
            |entry| entry.value().clone(),
        )
    }

    pub(super) fn finalize_close(&self, session_id: u64) -> Option<SessionInfo> {
        let session = self
            .sessions
            .remove(&session_id)
            .map(|(_, session)| session);
        self.session_actors.remove(&session_id);
        self.session_inbox_routes.remove(&session_id);
        if let Some(admin_read_model) = &self.admin_read_model {
            admin_read_model.record_session_close(session_id);
        }
        session
    }
}

#[cfg(test)]
mod tests {
    use super::SessionRegistry;
    use crate::runtime::routing::RouteFamily;
    use crate::session::{
        NewSessionConfig, Session, SessionMetadata, SessionPermissions, TransportKind,
    };
    use std::sync::Arc;

    /// More sessions of family 1 than any limit here, and `visible` of family 2.
    /// The map has no order, so the hidden ones are many to be met first.
    fn registry_with_hidden_and_visible(visible: u64) -> SessionRegistry {
        let registry = SessionRegistry {
            accepting_sessions: Arc::default(),
            sessions: Arc::default(),
            session_actors: Arc::default(),
            session_inbox_routes: Arc::default(),
            closing_sessions: Arc::default(),
            connecting_sessions: Arc::default(),
            event_handler: None,
            admin_read_model: None,
            auth_required: false,
        };
        let hidden = (1_000..1_500).map(|id| (id, 1));
        for (session_id, family) in hidden.chain((1..=visible).map(|id| (id, 2))) {
            let config = NewSessionConfig::unauthenticated(
                TransportKind::Tcp,
                None,
                SessionPermissions::empty(),
                SessionMetadata::new(),
                1,
                None,
                RouteFamily::new(family),
            );
            let session = Session::new(session_id, config).info();
            registry.sessions.insert(session_id, session);
        }
        registry
    }

    #[test]
    fn should_give_no_place_to_sessions_of_other_families() {
        // Arrange
        let registry = registry_with_hidden_and_visible(3);

        // Act
        let (sessions, incomplete) = registry.sessions_of_families(&[2], 3);

        // Assert
        let mut ids: Vec<_> = sessions.iter().map(|session| session.session_id).collect();
        ids.sort_unstable();
        assert_eq!((ids, incomplete), (vec![1, 2, 3], false));
    }

    #[test]
    fn should_mark_more_sessions_of_the_families_than_the_limit() {
        // Arrange
        let registry = registry_with_hidden_and_visible(4);

        // Act
        let (sessions, incomplete) = registry.sessions_of_families(&[2], 3);

        // Assert
        let visible = sessions
            .iter()
            .filter(|session| session.route_family.as_u64() == 2)
            .count();
        assert_eq!((sessions.len(), visible, incomplete), (3, 3, true));
    }
}
