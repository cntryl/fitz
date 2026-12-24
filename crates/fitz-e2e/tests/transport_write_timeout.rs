//! Clients that take nothing, little, or have nothing to take, next to the time
//! limit of a write. The counters belong to the whole process, so each transport
//! has one test that may raise its counter.

mod fixtures;

use fitz::observability::metrics;
use fitz::protocol::payload_codec::PayloadEncoder;
use fitz::protocol::wire2::header::{encode_message, HeaderFlags};
use fitz_e2e::testkit::transport::build_connect_frame;
use fitz_e2e::testkit::TestServer;
use fixtures::transport::{
    build_notice_subscribe, NoticeConnector, TcpNoticeConnector, TestConnectorClient,
};
use futures_util::{SinkExt, StreamExt};
use std::num::NonZeroU64;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio_tungstenite::tungstenite::Message;

const LIMIT: Duration = Duration::from_secs(3);
const PATIENCE: Duration = Duration::from_secs(60);
const ROUTE: &str = "notice://acme/news";
const MESSAGE: usize = 64 * 1024;
/// More messages than a session and the socket buffers hold.
const BACKLOG: usize = 400;

#[derive(Clone, Copy)]
enum Transport {
    Tcp,
    WebSocket,
}

/// A subscriber that has read everything so far. Its kernel buffers little, and
/// from now on the test alone decides what it reads.
async fn subscriber(server: &TestServer, transport: Transport) -> TcpStream {
    let socket = TcpSocket::new_v4().expect("socket");
    socket.set_recv_buffer_size(64 * 1024).expect("buffer size");
    let connect = build_connect_frame("acme", "");
    let subscribe = build_notice_subscribe(ROUTE);
    let frames = [connect, subscribe];
    match transport {
        Transport::Tcp => {
            let mut stream = socket.connect(server.tcp_addr).await.expect("connect");
            for frame in frames {
                let length = u32::try_from(frame.len()).expect("length");
                stream.write_u32(length).await.expect("send");
                stream.write_all(&frame).await.expect("send");
                let length = stream.read_u32().await.expect("answer") as usize;
                stream
                    .read_exact(&mut vec![0; length])
                    .await
                    .expect("answer");
            }
            stream
        }
        Transport::WebSocket => {
            let stream = socket.connect(server.ws_addr).await.expect("connect");
            let url = format!("ws://{}/", server.ws_addr);
            let upgrade = tokio_tungstenite::client_async(url, stream).await;
            let mut client = upgrade.expect("upgrade").0;
            for frame in frames {
                let frame = Message::Binary(frame.into());
                client.send(frame).await.expect("send");
                while !matches!(client.next().await, Some(Ok(Message::Binary(_)))) {}
            }
            client.into_inner()
        }
    }
}

async fn publish(publisher: &mut TcpNoticeConnector) {
    let mut body = PayloadEncoder::new();
    body.put_string(ROUTE);
    body.put_bytes(&vec![7; MESSAGE]);
    let request = encode_message(
        500,
        HeaderFlags::ack_requested(),
        NonZeroU64::new(1),
        &body.finish(),
    );
    publisher.request(&request, 20_000).await.expect("answer");
}

async fn start() -> (TestServer, TcpNoticeConnector) {
    let server = TestServer::start_with_write_timeout(LIMIT).await;
    let server = server.expect("server");
    let publisher = TcpNoticeConnector::connect(&server).await;
    (server, publisher.expect("publisher"))
}

/// Whether the client's session ends while the publisher stays.
async fn ends(server: &TestServer, patience: Duration) -> bool {
    let deadline = Instant::now() + patience;
    while server.runtime.session_count() > 1 {
        if Instant::now() > deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

async fn assert_frozen_client_is_closed(transport: Transport, metric: &str) {
    // Arrange
    let (server, mut publisher) = start().await;
    publish(&mut publisher).await;
    let _client = subscriber(&server, transport).await;
    let closed_before = metrics().counter_get(metric);

    // Act
    for _ in 0..BACKLOG {
        publish(&mut publisher).await;
    }
    let ended = ends(&server, PATIENCE).await;

    // Assert
    assert!(ended);
    assert_eq!(metrics().counter_get(metric) - closed_before, 1);
}

#[cfg(target_os = "linux")]
/// The client reads less than it is sent for `duration`.
async fn assert_slow_client_stays(transport: Transport, duration: Duration) {
    // Arrange
    let (server, mut publisher) = start().await;
    publish(&mut publisher).await;
    let mut client = subscriber(&server, transport).await;
    let started = Instant::now();
    let publish = async {
        while started.elapsed() < duration {
            publish(&mut publisher).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let read = async {
        let mut chunk = vec![0; MESSAGE];
        while started.elapsed() < duration {
            client.read_exact(&mut chunk).await?;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok::<_, std::io::Error>(())
    };

    // Act
    let ((), read) = tokio::join!(publish, read);

    // Assert
    assert!(read.is_ok(), "{read:?} after {:?}", started.elapsed());
    assert_eq!(server.runtime.session_count(), 2);
}

async fn assert_idle_client_stays(transport: Transport) {
    // Arrange
    let (server, mut publisher) = start().await;
    publish(&mut publisher).await;
    let mut client = subscriber(&server, transport).await;

    // Act
    let ended = ends(&server, 2 * LIMIT).await;
    publish(&mut publisher).await;
    let received = client.read_exact(&mut vec![0; MESSAGE]).await;

    // Assert
    assert!(!ended);
    assert_eq!(received.expect("message"), MESSAGE);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_close_a_tcp_client_that_takes_nothing() {
    assert_frozen_client_is_closed(Transport::Tcp, "fitz_write_timeouts_tcp_total").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_close_a_websocket_client_that_takes_nothing() {
    let metric = "fitz_write_timeouts_websocket_total";
    assert_frozen_client_is_closed(Transport::WebSocket, metric).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_keep_a_tcp_client_that_reads_slowly() {
    assert_slow_client_stays(Transport::Tcp, 3 * LIMIT).await;
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_keep_a_websocket_client_that_reads_slowly() {
    // Longer than a WebSocket client may leave pings unanswered.
    assert_slow_client_stays(Transport::WebSocket, Duration::from_secs(17)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_keep_a_tcp_client_that_has_nothing_to_take() {
    assert_idle_client_stays(Transport::Tcp).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn should_keep_a_websocket_client_that_has_nothing_to_take() {
    assert_idle_client_stays(Transport::WebSocket).await;
}
