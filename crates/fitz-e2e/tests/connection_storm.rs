//! Explicit, separate-process connection storm qualification.
//!
//! Run with `FITZ_STORM_BINARY=/absolute/path/to/fitz cargo test -p fitz-e2e
//! --test connection_storm -- --ignored --nocapture`.

use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire3::header::{decode_message, encode_message, HeaderFlags};
use fitz_e2e::testkit::transport::build_connect_frame;
use futures_util::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

const SECRET: &str = "fitz-storm-local-test-secret";
const ATTEMPTS: usize = 1_000;
const CLIENTS: usize = 32;

enum Wire {
    Tcp(TcpStream),
    WebSocket(Box<WebSocketStream<MaybeTlsStream<TcpStream>>>),
}

impl Wire {
    async fn open(tcp: SocketAddr, http: SocketAddr, websocket: bool) -> Result<Self, String> {
        if websocket {
            tokio_tungstenite::connect_async(format!("ws://{http}/"))
                .await
                .map(|(socket, _)| Self::WebSocket(Box::new(socket)))
                .map_err(|e| e.to_string())
        } else {
            TcpStream::connect(tcp)
                .await
                .map(Self::Tcp)
                .map_err(|e| e.to_string())
        }
    }

    async fn send(&mut self, frame: &[u8]) -> Result<(), String> {
        match self {
            Self::Tcp(socket) => {
                socket
                    .write_u32(u32::try_from(frame.len()).map_err(|e| e.to_string())?)
                    .await
                    .map_err(|e| e.to_string())?;
                socket.write_all(frame).await.map_err(|e| e.to_string())
            }
            Self::WebSocket(socket) => socket
                .send(Message::Binary(frame.to_vec().into()))
                .await
                .map_err(|e| e.to_string()),
        }
    }

    async fn receive(&mut self) -> Result<Vec<u8>, String> {
        match self {
            Self::Tcp(socket) => {
                let len = socket.read_u32().await.map_err(|e| e.to_string())?;
                if len > 1024 * 1024 {
                    return Err("oversized response".to_string());
                }
                let mut bytes = vec![0; usize::try_from(len).map_err(|e| e.to_string())?];
                socket
                    .read_exact(&mut bytes)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(bytes)
            }
            Self::WebSocket(socket) => loop {
                match socket.next().await {
                    Some(Ok(Message::Binary(bytes))) => return Ok(bytes.to_vec()),
                    Some(Ok(Message::Ping(bytes))) => socket
                        .send(Message::Pong(bytes))
                        .await
                        .map_err(|e| e.to_string())?,
                    Some(Ok(Message::Close(_))) | None => return Err("closed".to_string()),
                    Some(Err(error)) => return Err(error.to_string()),
                    _ => {}
                }
            },
        }
    }

    async fn handshake(&mut self, jwt: &str) -> Result<u16, String> {
        self.send(&build_connect_frame("", jwt)).await?;
        let frame = self.receive().await?;
        Ok(decode_message(&frame, u32::MAX)
            .map_err(|e| e.to_string())?
            .0
            .message_type)
    }
}

fn test_jwt(secret: &str) -> String {
    let claims = serde_json::json!({
        "iss": "", "aud": "fitz-broker", "sub": "storm", "tid": "storm",
        "exp": 4_102_444_800_u64, "permissions": ["stream://storm/**#*"]
    });
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(secret.as_bytes()).unwrap(),
    )
    .unwrap()
}

fn metadata_request() -> Vec<u8> {
    let mut body = PayloadEncoder::new();
    body.put_string("stream://storm/load/progress");
    encode_message(606, HeaderFlags::none(), NonZeroU64::new(1), &body.finish())
}

fn available_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Broker(std::process::Child);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn start_broker() -> (Broker, SocketAddr, SocketAddr, SocketAddr) {
    let binary = std::env::var_os("FITZ_STORM_BINARY")
        .expect("set FITZ_STORM_BINARY to a built broker executable");
    let tcp = SocketAddr::from(([127, 0, 0, 1], available_port()));
    let http = SocketAddr::from(([127, 0, 0, 1], available_port()));
    let metrics = SocketAddr::from(([127, 0, 0, 1], available_port()));
    let child = std::process::Command::new(binary)
        .env("FITZ_BIND_ADDR", "127.0.0.1")
        .env("FITZ_METRICS_BIND_ADDR", "127.0.0.1")
        .env("FITZ_TCP_PORT", tcp.port().to_string())
        .env("FITZ_HTTP_PORT", http.port().to_string())
        .env("FITZ_METRICS_PORT", metrics.port().to_string())
        .env("FITZ_STORAGE_MODE", "memory")
        .env("FITZ_AUTH_REQUIRED", "true")
        .env("FITZ_JWT_HMAC_SECRET", SECRET)
        .env("FITZ_JWT_AUDIENCES", "fitz-broker")
        .env("FITZ_ROUTE_FAMILY_MAP", "storm=1")
        .env("FITZ_MAX_CONNECTIONS", "10000")
        .env("FITZ_MAX_PENDING_CONNECTS", "256")
        .env("OTEL_ENABLED", "false")
        .env("RUST_LOG", "warn")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut broker = Broker(child);
    let client = reqwest::Client::new();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            assert!(
                broker.0.try_wait().unwrap().is_none(),
                "broker exited before readiness"
            );
            if client
                .get(format!("http://{http}/readyz"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("broker readiness");
    (broker, tcp, http, metrics)
}

async fn established(mut wire: Wire, stop: Arc<AtomicBool>) -> Result<Vec<u128>, String> {
    let request = metadata_request();
    let mut latencies = Vec::new();
    while !stop.load(Ordering::Acquire) {
        let start = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), async {
            wire.send(&request).await?;
            let reply = wire.receive().await?;
            let (header, body) = decode_message(&reply, u32::MAX).map_err(|e| e.to_string())?;
            if header.correlation != NonZeroU64::new(1) {
                return Err("unexpected response correlation".to_string());
            }
            if body.first() != Some(&0) {
                return Err("metadata request failed".to_string());
            }
            Ok::<(), String>(())
        })
        .await
        .map_err(|_| "established request timed out".to_string())??;
        latencies.push(start.elapsed().as_micros());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(latencies)
}

async fn attempt(
    tcp: SocketAddr,
    http: SocketAddr,
    websocket: bool,
    index: usize,
    valid: Arc<String>,
    invalid: Arc<String>,
    offered_at: Instant,
) -> (bool, bool, bool, u128, u128) {
    let start = Instant::now();
    let launch_delay_us = offered_at.elapsed().as_micros();
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        let mut wire = Wire::open(tcp, http, websocket).await?;
        if index.is_multiple_of(4) {
            tokio::time::sleep(Duration::from_millis(500)).await;
            return Ok(false);
        }
        let invalid_auth = index % 4 == 1;
        let answer = wire
            .handshake(if invalid_auth { &invalid } else { &valid })
            .await?;
        assert!(!invalid_auth || answer != 2, "invalid token authenticated");
        Ok::<bool, String>(!invalid_auth && answer == 2)
    })
    .await;
    let completed = matches!(result, Ok(Ok(true)));
    let rejected = index % 4 == 1 || !matches!(result, Ok(Ok(_)));
    (
        completed,
        rejected,
        index.is_multiple_of(4),
        start.elapsed().as_micros(),
        launch_delay_us,
    )
}

fn metric_value(text: &str, name: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        line.strip_prefix(name)?
            .strip_prefix(' ')?
            .trim()
            .parse()
            .ok()
    })
}

async fn sample_wave(
    metrics: SocketAddr,
    pid: u32,
    done: Arc<AtomicBool>,
) -> Vec<(Option<u64>, Vec<String>, String, String)> {
    let client = reqwest::Client::new();
    let mut samples = Vec::new();
    while !done.load(Ordering::Acquire) {
        if let Ok(response) = client.get(format!("http://{metrics}/metrics")).send().await {
            if let Ok(text) = response.text().await {
                let broker = tokio::task::spawn_blocking(move || process_sample(pid))
                    .await
                    .unwrap();
                let driver = tokio::task::spawn_blocking(|| process_sample(std::process::id()))
                    .await
                    .unwrap();
                samples.push((
                    metric_value(&text, "fitz_pending_handshakes"),
                    text.lines()
                        .filter(|line| line.starts_with("fitz_session_cleanup_"))
                        .map(str::to_string)
                        .collect(),
                    broker,
                    driver,
                ));
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    samples
}

fn process_sample(pid: u32) -> String {
    let output = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "%cpu=", "-o", "rss="])
        .output();
    let descriptors = std::process::Command::new("lsof")
        .args(["-Ff", "-p", &pid.to_string()])
        .output()
        .ok()
        .map(|out| {
            out.stdout
                .split(|byte| *byte == b'\n')
                .filter(|line| {
                    line.first() == Some(&b'f') && line.get(1).is_some_and(u8::is_ascii_digit)
                })
                .count()
        });
    format!(
        "cpu_rss={:?} fds={descriptors:?}",
        output
            .ok()
            .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
    )
}

async fn wait_for_recovery(metrics: SocketAddr) -> (String, Option<u128>) {
    let started = Instant::now();
    let client = reqwest::Client::new();
    let (text, observed) = tokio::time::timeout(Duration::from_secs(15), async {
        let mut quiet_samples = 0;
        loop {
            let text = client
                .get(format!("http://{metrics}/metrics"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            let pending = metric_value(&text, "fitz_pending_handshakes");
            let cleanup = metric_value(&text, "fitz_session_cleanup_pending");
            let inflight = metric_value(&text, "fitz_session_cleanup_inflight");
            if pending.is_none() || inflight.is_none() {
                break (text, false);
            }
            if pending.unwrap_or(0) == 0 && cleanup.unwrap_or(0) == 0 && inflight.unwrap_or(0) == 0
            {
                quiet_samples += 1;
                if quiet_samples == 2 {
                    break (text, true);
                }
            } else {
                quiet_samples = 0;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("admission and cleanup capacity did not recover");
    (text, observed.then(|| started.elapsed().as_millis()))
}

async fn run_transport(
    tcp: SocketAddr,
    http: SocketAddr,
    metrics: SocketAddr,
    pid: u32,
    websocket: bool,
) {
    let valid = Arc::new(test_jwt(SECRET));
    let invalid = Arc::new(test_jwt("wrong-secret"));
    let stop = Arc::new(AtomicBool::new(false));
    let mut clients = tokio::task::JoinSet::new();
    for _ in 0..CLIENTS {
        let mut wire = Wire::open(tcp, http, websocket).await.unwrap();
        assert_eq!(wire.handshake(&valid).await.unwrap(), 2);
        clients.spawn(established(wire, stop.clone()));
    }
    for wave in 0..3 {
        let start = Instant::now();
        let sampling_done = Arc::new(AtomicBool::new(false));
        let collector_task = tokio::spawn(sample_wave(metrics, pid, sampling_done.clone()));
        let mut attempts = tokio::task::JoinSet::new();
        for index in 0..ATTEMPTS {
            attempts.spawn(attempt(
                tcp,
                http,
                websocket,
                index,
                valid.clone(),
                invalid.clone(),
                start,
            ));
        }
        let offered_us = start.elapsed().as_micros();
        let mut succeeded = 0;
        let mut rejected = 0;
        let mut latency = Vec::with_capacity(ATTEMPTS);
        let mut launch_delays = Vec::with_capacity(ATTEMPTS);
        let mut completed = 0;
        let mut stalled = 0;
        while let Some(result) = attempts.join_next().await {
            let (ok, refused, deliberately_stalled, elapsed, launch_delay) = result.unwrap();
            completed += 1;
            succeeded += usize::from(ok);
            rejected += usize::from(refused);
            stalled += usize::from(deliberately_stalled);
            if !deliberately_stalled {
                latency.push(elapsed);
            }
            launch_delays.push(launch_delay);
        }
        sampling_done.store(true, Ordering::Release);
        let samples = collector_task.await.unwrap();
        latency.sort_unstable();
        launch_delays.sort_unstable();
        let (metrics_text, recovery_ms) = wait_for_recovery(metrics).await;
        let max_pending = samples.iter().filter_map(|sample| sample.0).max();
        assert!(max_pending.is_none_or(|count| count <= 256));
        println!("transport={} wave={wave} offered={ATTEMPTS} completed={completed} stalled_offered={stalled} successful={succeeded} rejected_or_failed={rejected} offer_us={offered_us} launch_p99_us={} handshake_p50_us={} handshake_p99_us={} wave_ms={} samples={samples:?} final_metrics={:?} recovery_ms={:?}",
            if websocket { "websocket" } else { "tcp" }, launch_delays[ATTEMPTS*99/100], latency[latency.len()/2], latency[latency.len()*99/100], start.elapsed().as_millis(),
            metrics_text.lines().filter(|line| line.starts_with("fitz_pending_handshakes ") || line.starts_with("fitz_session_cleanup_pending ") || line.starts_with("fitz_session_cleanup_oldest_age_ms ") || line.starts_with("fitz_session_cleanup_inflight ") || line.starts_with("fitz_session_cleanup_inflight_oldest_age_ms ") || line.starts_with("fitz_admission_rejections_")).collect::<Vec<_>>(), recovery_ms);
        assert_eq!(completed, ATTEMPTS);
        assert!(
            succeeded > 0,
            "no valid connections completed during the wave"
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut recovered = Wire::open(tcp, http, websocket)
                .await
                .expect("connect after wave");
            assert_eq!(
                recovered
                    .handshake(&valid)
                    .await
                    .expect("handshake after wave"),
                2
            );
        })
        .await
        .expect("admission did not recover after wave");
    }
    stop.store(true, Ordering::Release);
    let mut latencies = Vec::new();
    while let Some(result) = clients.join_next().await {
        let client = result.unwrap().expect("established client request");
        assert!(!client.is_empty(), "an established client made no progress");
        latencies.extend(client);
    }
    assert!(
        !latencies.is_empty(),
        "established clients made no progress"
    );
    latencies.sort_unstable();
    println!(
        "established_transport={} requests={} p50_us={} p99_us={}",
        if websocket { "websocket" } else { "tcp" },
        latencies.len(),
        latencies[latencies.len() / 2],
        latencies[latencies.len() * 99 / 100]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit separate-process storm qualification"]
async fn should_preserve_established_client_progress_during_connection_storms() {
    // Arrange
    let (broker, tcp, http, metrics) = start_broker().await;

    // Act
    run_transport(tcp, http, metrics, broker.0.id(), false).await;
    run_transport(tcp, http, metrics, broker.0.id(), true).await;

    // Assert
    assert!(broker.0.id() > 0);
}
