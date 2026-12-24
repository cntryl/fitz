use super::{is_write_timeout, PeerProgress, PeerSocket};
use std::time::{Duration, Instant};
#[cfg(target_os = "linux")]
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpSocket, TcpStream};

/// More than the socket buffers of both sides take.
const LARGE: usize = 32 * 1024 * 1024;
const LIMIT: Duration = Duration::from_millis(1_500);
const PATIENCE: Duration = Duration::from_secs(30);

/// Both ends of a connection whose client buffers little.
async fn connection() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let client = TcpSocket::new_v4().expect("socket");
    client.set_recv_buffer_size(64 * 1024).expect("buffer size");
    let address = listener.local_addr().expect("address");
    let (client, server) = tokio::join!(client.connect(address), listener.accept());
    (server.expect("accept").0, client.expect("connect"))
}

fn progress_of(server: &TcpStream) -> PeerProgress {
    PeerProgress::new(Some(PeerSocket::of(server)), LIMIT, "test_timeouts", 7)
}

async fn write(server: &mut TcpStream, bytes: usize) -> Result<(), String> {
    let written = server.write_all(&vec![7; bytes]).await;
    written.map_err(|error| error.to_string())
}

#[tokio::test]
async fn should_fail_a_waiting_write_when_the_peer_takes_nothing() {
    // Arrange
    let (mut server, _client) = connection().await;
    let mut peer = progress_of(&server);
    let started = Instant::now();

    // Act
    let result = tokio::time::timeout(PATIENCE, peer.finish(write(&mut server, LARGE)));
    let result = result.await.expect("the write ends");

    // Assert
    assert!(result.is_err_and(|reason| is_write_timeout(&reason)));
    assert!(started.elapsed() >= LIMIT);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn should_finish_a_write_that_takes_a_slow_peer_longer_than_the_limit() {
    // Arrange
    let (mut server, mut client) = connection().await;
    let mut peer = progress_of(&server);
    let read = async {
        let started = Instant::now();
        let mut chunk = vec![0; 256 * 1024];
        while started.elapsed() < 2 * LIMIT {
            client.read_exact(&mut chunk).await.expect("read");
            tokio::time::sleep(LIMIT / 15).await;
        }
        tokio::io::copy(&mut client, &mut tokio::io::sink()).await
    };
    let write = async {
        let result = peer.finish(write(&mut server, LARGE)).await;
        drop(server);
        result
    };

    // Act
    let (written, read) = tokio::join!(write, read);

    // Assert
    assert_eq!(written, Ok(()));
    assert!(read.expect("read the rest") > 0);
}

#[tokio::test]
async fn should_not_limit_a_write_that_does_not_wait() {
    // Arrange
    // Nobody reads, but the socket buffer has room.
    let (mut server, _client) = connection().await;
    let mut peer = progress_of(&server);
    peer.finish(write(&mut server, 1024)).await.expect("write");
    tokio::time::sleep(LIMIT + LIMIT / 5).await;

    // Act
    let result = peer.finish(write(&mut server, 1024)).await;

    // Assert
    assert_eq!(result, Ok(()));
}

#[tokio::test(start_paused = true)]
async fn should_fail_a_write_that_is_not_done_in_time_without_socket_counters() {
    // Arrange
    let (mut server, mut client) = tokio::io::duplex(1024);
    let mut peer = PeerProgress::new(None, LIMIT, "test_timeouts", 7);
    client.write_all(b"unrelated").await.expect("write");
    let write = async {
        let written = server.write_all(&[7; 2048]).await;
        written.map_err(|error| error.to_string())
    };

    // Act
    let result = peer.finish(write).await;

    // Assert
    assert!(result.is_err_and(|reason| is_write_timeout(&reason)));
}

#[cfg(target_os = "linux")]
/// Fills the socket buffers. Returns how much they took.
async fn fill(server: &TcpStream) -> usize {
    let mut filled = 0;
    // The peer's kernel still moves bytes between the buffers for a moment.
    while let Ok(ready) = tokio::time::timeout(LIMIT / 5, server.writable()).await {
        ready.expect("writable");
        filled += server.try_write(&vec![7; 64 * 1024]).unwrap_or(0);
    }
    filled
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn should_see_progress_of_a_peer_that_works_through_a_backlog() {
    // Arrange
    let (server, mut client) = connection().await;
    let mut peer = progress_of(&server);
    let backlog = fill(&server).await;
    let before = peer.last_progress();

    // Act
    let mut taken = vec![0; backlog / 2];
    client.read_exact(&mut taken).await.expect("read");
    let after = peer.last_progress();

    // Assert
    assert_eq!(before, None);
    assert!(after.is_some());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn should_see_no_progress_of_a_peer_that_leaves_its_backlog() {
    // Arrange
    let (server, _client) = connection().await;
    let mut peer = progress_of(&server);
    fill(&server).await;
    peer.last_progress();

    // Act
    tokio::time::sleep(LIMIT / 5).await;
    let progress = peer.last_progress();

    // Assert
    assert_eq!(progress, None);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn should_see_no_progress_in_bytes_that_did_not_wait() {
    // Arrange
    let (mut server, mut client) = connection().await;
    let mut peer = progress_of(&server);
    peer.last_progress();

    // Act
    write(&mut server, 1024).await.expect("write");
    client.read_exact(&mut [0; 1024]).await.expect("read");
    let progress = peer.last_progress();

    // Assert
    assert_eq!(progress, None);
}
