use fitz::benchkit::{
    build_stream_append, build_stream_begin, build_stream_commit, parse_stream_session_id,
};
use fitz::protocol::wire3::header::decode_message;
use fitz_e2e::testkit::transport::build_connect_frame;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use super::{Result, Sample};

pub struct Broker {
    child: Child,
    _directory: tempfile::TempDir,
    addr: SocketAddr,
    secret: String,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Broker {
    pub fn start(binary: &Path, families: usize) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let listeners = [
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
            TcpListener::bind("127.0.0.1:0")?,
        ];
        let [tcp, http, metrics] = listeners.each_ref().map(TcpListener::local_addr);
        let addr = tcp?;
        let secret = uuid::Uuid::new_v4().to_string();
        let mut cmd = Command::new(binary);
        // Keep ambient broker settings and credentials out of both versions.
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("FITZ_") {
                cmd.env_remove(key);
            }
        }
        cmd.env("FITZ_BIND_ADDR", "127.0.0.1")
            .env("FITZ_METRICS_BIND_ADDR", "127.0.0.1")
            .env("FITZ_TCP_PORT", addr.port().to_string())
            .env("FITZ_HTTP_PORT", http?.port().to_string())
            .env("FITZ_METRICS_PORT", metrics?.port().to_string())
            .env("FITZ_STORAGE_MODE", "local")
            .env("FITZ_STORAGE_PATH", directory.path())
            .env("FITZ_AUTH_REQUIRED", "true")
            .env("FITZ_JWT_HMAC_SECRET", &secret)
            .env("FITZ_JWT_AUDIENCES", "fitz-broker")
            .env(
                "FITZ_ROUTE_FAMILIES",
                (1..=families)
                    .map(|i| i.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .env(
                "FITZ_ROUTE_FAMILY_MAP",
                (1..=families)
                    .map(|i| format!("identity-{i}={i}"))
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .env("OTEL_ENABLED", "false")
            .stdout(Stdio::from(std::io::stderr()))
            .stderr(Stdio::inherit());
        drop(listeners);
        let mut broker = Self {
            child: cmd.spawn()?,
            _directory: directory,
            addr,
            secret,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if TcpStream::connect(addr).is_ok() {
                return Ok(broker);
            }
            if let Some(status) = broker.child.try_wait()? {
                return Err(format!("broker exited during startup: {status}").into());
            }
            if Instant::now() >= deadline {
                return Err("broker startup timed out".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    pub fn connect(&self, family: usize) -> Result<Client> {
        let socket = TcpStream::connect(self.addr)?;
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(Duration::from_secs(65)))?;
        socket.set_write_timeout(Some(Duration::from_secs(65)))?;
        let mut client = Client { socket };
        let jwt = jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &serde_json::json!({
                "iss": "",
                "aud": "fitz-broker",
                "sub": "bench",
                "tid": format!("identity-{family}"),
                "exp": 4_102_444_800_u64,
                "permissions": ["stream://bench/**#*"]
            }),
            &jsonwebtoken::EncodingKey::from_secret(self.secret.as_bytes())?,
        )?;
        client.exchange(&build_connect_frame("", &jwt), 2)?;
        Ok(client)
    }
}

pub struct Client {
    socket: TcpStream,
}
impl Client {
    fn exchange(&mut self, frame: &[u8], expected: u16) -> Result<Vec<u8>> {
        let mut request = Vec::with_capacity(4 + frame.len());
        request.extend_from_slice(&u32::try_from(frame.len())?.to_be_bytes());
        request.extend_from_slice(frame);
        self.socket.write_all(&request)?;
        let mut len = [0; 4];
        self.socket.read_exact(&mut len)?;
        let len = u32::from_be_bytes(len);
        if len > 1024 * 1024 {
            return Err("oversized reply".into());
        }
        let mut reply = vec![0; len as usize];
        self.socket.read_exact(&mut reply)?;
        let (header, body) = decode_message(&reply, 1024 * 1024)?;
        if header.message_type != expected || (expected != 2 && body.first() != Some(&0)) {
            return Err(format!(
                "unexpected reply type {} to {expected}, body {body:?}",
                header.message_type
            )
            .into());
        }
        Ok(body.to_vec())
    }

    pub fn write_events(&mut self, route: &str, offset: u64, events: u64) -> Result<Sample> {
        let begin = build_stream_begin(route);
        let start = Instant::now();
        let session = parse_stream_session_id(&self.exchange(&begin, 600)?)?;
        let after_begin = Instant::now();
        for event in 0..events {
            self.exchange(
                &build_stream_append(session, offset + event, &[0x43; 128]),
                601,
            )?;
        }
        let after_append = Instant::now();
        self.exchange(&build_stream_commit(session, 1), 602)?;
        let end = Instant::now();
        Ok(Sample {
            begin: (after_begin - start).as_micros(),
            append: (after_append - after_begin).as_micros(),
            commit: (end - after_append).as_micros(),
            cycle: (end - start).as_micros(),
        })
    }
}
