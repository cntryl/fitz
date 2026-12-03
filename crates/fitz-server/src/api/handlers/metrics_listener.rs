use super::{drain_session_tasks, reap_session_tasks, session_tasks, ListenerHandle};
use crate::api::http::Request;
use crate::boot::{BootConfig, BootResult, Runtime};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::Method;
use hyper_util::rt::{TokioIo, TokioTimer};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tracing::info;

const MAX_METRICS_CONNECTIONS: usize = 16;

/// Spawn the unauthenticated Prometheus and probe listener.
///
/// # Errors
///
/// Returns an error if the configured listener address cannot be bound.
pub async fn spawn_metrics_listener(
    config: &BootConfig,
    runtime: Runtime,
) -> BootResult<ListenerHandle> {
    let metrics_addr = format!("{}:{}", config.metrics_bind_addr, config.metrics_port);
    let metrics_listener = TcpListener::bind(&metrics_addr).await?;
    info!(
        "Metrics endpoint listening on {}",
        metrics_listener.local_addr()?
    );

    spawn_metrics_listener_with_bound_socket(metrics_listener, runtime)
}

/// Spawn the Prometheus listener with a pre-bound socket.
///
/// # Errors
///
/// Returns an error if the listener task cannot be created.
pub fn spawn_metrics_listener_with_bound_socket(
    metrics_listener: TcpListener,
    runtime: Runtime,
) -> BootResult<ListenerHandle> {
    let runtime = Arc::new(runtime);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();

    let join = tokio::spawn(async move {
        let connections = session_tasks();
        let mut accept_backoff = super::INITIAL_ACCEPT_BACKOFF;
        let mut accept_errors = 0_u64;
        let connection_limit = Arc::new(tokio::sync::Semaphore::new(MAX_METRICS_CONNECTIONS));
        let mut reap_interval = tokio::time::interval(std::time::Duration::from_millis(250));
        reap_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let _ = ready_tx.send(());

        loop {
            tokio::select! {
                _ = &mut shutdown_rx => {
                    tracing::info!("Metrics listener shutdown requested");
                    break;
                }
                accept_result = metrics_listener.accept() => {
                    match accept_result {
                        Ok((stream, peer_addr)) => {
                            accept_backoff = super::INITIAL_ACCEPT_BACKOFF;
                            accept_errors = 0;
                            let Ok(connection_permit) = connection_limit.clone().try_acquire_owned() else {
                                tracing::debug!(%peer_addr, "Metrics connection capacity reached; dropping connection");
                                continue;
                            };
                            let runtime = runtime.clone();
                            connections.lock().await.spawn(async move {
                                let _connection_permit = connection_permit;
                                if let Err(error) = handle_metrics_connection(stream, runtime).await {
                                    tracing::debug!(%peer_addr, %error, "Metrics connection ended with an error");
                                }
                            });
                        }
                        Err(error) => {
                            accept_errors = accept_errors.saturating_add(1);
                            if accept_errors.is_power_of_two() {
                                tracing::error!(%error, consecutive_errors = accept_errors, "Metrics accept error");
                            }
                            if !super::wait_after_accept_error(&mut shutdown_rx, &mut accept_backoff).await {
                                break;
                            }
                        }
                    }
                }
                _ = reap_interval.tick() => {
                    reap_session_tasks("metrics", &connections).await;
                }
            }
        }

        drain_session_tasks("metrics", vec![connections]).await;
    });

    Ok(ListenerHandle {
        ready: ready_rx,
        shutdown: shutdown_tx,
        join,
    })
}

async fn handle_metrics_connection(
    stream: TcpStream,
    runtime: Arc<Runtime>,
) -> Result<(), hyper::Error> {
    serve_metrics_connection(
        stream,
        runtime,
        crate::api::ingress::HTTP_HEADER_READ_TIMEOUT,
        crate::api::ingress::HTTP_CONNECTION_MAX_LIFETIME,
    )
    .await
}

async fn serve_metrics_connection(
    stream: TcpStream,
    runtime: Arc<Runtime>,
    header_timeout: std::time::Duration,
    max_lifetime: std::time::Duration,
) -> Result<(), hyper::Error> {
    let service = service_fn(move |req: Request| {
        let runtime = runtime.clone();
        async move {
            let response = match (req.method(), req.uri().path()) {
                (&Method::GET, "/metrics") => handle_metrics_observation(runtime).await,
                (&Method::GET, "/livez") => crate::api::admin::probes::handle_liveness(&runtime),
                (&Method::GET, "/targetz") => crate::api::admin::probes::handle_targetz(&runtime),
                (&Method::GET, "/healthz") => crate::api::admin::probes::handle_healthz(&runtime),
                (&Method::GET, "/readyz") => crate::api::admin::probes::handle_readiness(&runtime),
                (&Method::GET, "/startupz") => crate::api::admin::probes::handle_startup(&runtime),
                (&Method::GET, "/health") => crate::api::admin::probes::handle_health(&runtime),
                _ => hyper::http::Response::builder()
                    .status(hyper::StatusCode::NOT_FOUND)
                    .body(crate::api::http::Body::from("Not Found"))
                    .expect("static metrics 404 response is valid"),
            };
            Ok::<_, std::convert::Infallible>(response)
        }
    });

    let mut builder = http1::Builder::new();
    builder
        .keep_alive(true)
        .timer(TokioTimer::new())
        .header_read_timeout(header_timeout);
    let connection = builder.serve_connection(TokioIo::new(stream), service);
    match tokio::time::timeout(max_lifetime, connection).await {
        Ok(result) => result,
        Err(_) => Ok(()),
    }
}

async fn handle_metrics_observation(runtime: Arc<Runtime>) -> crate::api::http::Response {
    let Some(permit) = runtime.try_acquire_admin_blocking_permit() else {
        crate::api::admin::observation_metrics::record_overload_rejection();
        return hyper::http::Response::builder()
            .status(hyper::StatusCode::SERVICE_UNAVAILABLE)
            .body(crate::api::http::Body::from(
                "Admin observation capacity is full",
            ))
            .expect("static metrics overload response is valid");
    };
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        crate::api::admin::metrics::handle_metrics(runtime.as_ref())
    })
    .await
    {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(transport = "prometheus", operation = "metrics_observation", failure_class = "worker_join", %error, "Metrics observation worker failed");
            hyper::http::Response::builder()
                .status(hyper::StatusCode::SERVICE_UNAVAILABLE)
                .body(crate::api::http::Body::from("Metrics observation failed"))
                .expect("static metrics failure response is valid")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::Router;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn should_close_metrics_connection_with_incomplete_headers() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let runtime = Arc::new(Runtime::new(Arc::new(Router::new())));
        let task = tokio::spawn(serve_metrics_connection(
            server,
            runtime,
            std::time::Duration::from_millis(20),
            std::time::Duration::from_secs(2),
        ));
        client.write_all(b"GET /readyz HTTP/1.1\r\n").await.unwrap();

        // Act
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), task).await;

        // Assert
        assert!(result.is_ok(), "incomplete request held the listener slot");
    }

    #[tokio::test]
    async fn should_reject_metrics_observation_when_admin_capacity_is_exhausted() {
        // Arrange
        let runtime = Arc::new(Runtime::new(Arc::new(Router::new())));
        let permits = (0..2)
            .map(|_| runtime.try_acquire_admin_blocking_permit().unwrap())
            .collect::<Vec<_>>();

        // Act
        let response = handle_metrics_observation(runtime).await;

        // Assert
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
        drop(permits);
    }
}
