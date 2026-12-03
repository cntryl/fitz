use super::{
    drain_session_tasks, reap_session_tasks, record_connection_opened, session_tasks,
    tcp_session::handle_tcp_connection, ConnectionLifecycle, ListenerHandle,
};
use crate::api::ingress::IngressConfig;
use crate::api::runtime_ingress::Ingress;
use crate::boot::{BootConfig, BootResult};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::info;

/// Spawn TCP listener on configured port.
///
/// # Errors
///
/// Returns an error if the socket cannot be bound or the listener task fails to start.
pub async fn spawn_tcp_listener(
    config: &BootConfig,
    ingress: Arc<dyn Ingress>,
    ingress_config: IngressConfig,
    runtime: crate::boot::Runtime,
) -> BootResult<ListenerHandle> {
    let tcp_addr = format!("{}:{}", config.bind_addr, config.tcp_port);
    let tcp_listener = TcpListener::bind(&tcp_addr).await?;
    info!("TCP endpoint listening on {}", tcp_addr);

    spawn_tcp_listener_with_bound_socket(tcp_listener, ingress, &ingress_config, runtime)
}

/// Spawn TCP listener with a pre-bound socket.
///
/// # Errors
///
/// Returns an error if the listener task cannot be started.
pub fn spawn_tcp_listener_with_bound_socket(
    tcp_listener: TcpListener,
    ingress: Arc<dyn Ingress>,
    ingress_config: &IngressConfig,
    runtime: crate::boot::Runtime,
) -> BootResult<ListenerHandle> {
    let tcp_config = ingress_config.clone();
    let connection_limiter = ingress_config.connection_limiter();
    let runtime = Arc::new(runtime);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();

    let join = tokio::spawn(async move {
        let sessions = session_tasks();
        let mut accept_backoff = super::INITIAL_ACCEPT_BACKOFF;
        let mut accept_errors = 0_u64;
        let mut reap_interval = tokio::time::interval(std::time::Duration::from_millis(250));
        reap_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = ready_tx.send(());

        loop {
            tokio::select! {
                _ = &mut shutdown_rx => {
                    tracing::info!("TCP listener shutdown requested");
                    break;
                }
                accept_result = tcp_listener.accept() => {
                    match accept_result {
                        Ok((stream, peer_addr)) => {
                            accept_backoff = super::INITIAL_ACCEPT_BACKOFF;
                            accept_errors = 0;
                            if !runtime.is_ready_for_traffic() {
                                crate::observability::counter_inc("fitz_admission_rejections_tcp_not_ready_total");
                                tracing::debug!(
                                    peer = %peer_addr,
                                    lifecycle = runtime.lifecycle_state().as_str(),
                                    storage_ready = runtime.is_storage_ready(),
                                    domains_ready = runtime.are_domains_ready(),
                                    startup_complete = runtime.is_startup_complete(),
                                    "TCP connection rejected: broker data plane is not ready"
                                );
                                continue;
                            }

                            let Ok(permit) = connection_limiter.clone().try_acquire_owned() else {
                                crate::observability::counter_inc("fitz_admission_rejections_tcp_connections_total");
                                tracing::debug!(peer = %peer_addr, "TCP connection rejected: connection limit reached");
                                continue;
                            };
                            let Some(pending_permit) = tcp_config.try_pending_connect() else {
                                crate::observability::counter_inc("fitz_admission_rejections_tcp_pending_total");
                                continue;
                            };

                            record_connection_opened();

                            runtime.increment_connections();
                            let accepted_at = tokio::time::Instant::now();
                            let lifecycle = ConnectionLifecycle::new(runtime.clone(), permit);
                            let ingress = ingress.clone();
                            let config = tcp_config.clone();
                            let runtime = runtime.clone();
                            sessions.lock().await.spawn(async move {
                                if let Err(e) = handle_tcp_connection(stream, ingress, config, runtime, lifecycle, accepted_at, pending_permit).await {
                                    tracing::debug!(transport = "tcp", %peer_addr, error = %e, "TCP connection ended with an error");
                                }
                            });
                        }
                        Err(e) => {
                            accept_errors = accept_errors.saturating_add(1);
                            if accept_errors.is_power_of_two() {
                                tracing::error!(error = %e, consecutive_errors = accept_errors, "TCP accept error");
                            }
                            if !super::wait_after_accept_error(&mut shutdown_rx, &mut accept_backoff).await {
                                break;
                            }
                        }
                    }
                }
                _ = reap_interval.tick() => {
                    reap_session_tasks("tcp", &sessions).await;
                }
            }
        }

        drain_session_tasks("tcp", vec![sessions]).await;
    });

    Ok(ListenerHandle {
        ready: ready_rx,
        shutdown: shutdown_tx,
        join,
    })
}
