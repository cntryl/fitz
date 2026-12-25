//! Keep WebSocket control traffic live while ordered domain dispatch waits.

use super::{is_normal_websocket_disconnect, monotonic_elapsed_millis};
use crate::api::buffer_budget::{BufferBudget, Full};
use crate::api::ingress::IngressConfig;
#[cfg(test)]
use bytes::Bytes;
use futures_util::StreamExt;
use hyper_tungstenite::tungstenite::Message;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;

pub(super) struct ReceivedFrame {
    pub(super) frame: crate::api::buffer_budget::Incoming,
    pub(super) received_at: Instant,
}

pub(super) struct ReaderContext<'a> {
    pub(super) config: &'a IngressConfig,
    pub(super) budget: BufferBudget,
    pub(super) frames: mpsc::Sender<ReceivedFrame>,
    pub(super) control: &'a mpsc::Sender<Message>,
    pub(super) last_pong: &'a Arc<AtomicU64>,
    pub(super) monotonic_origin: &'a Arc<std::time::Instant>,
    pub(super) session_id: u64,
    pub(super) sink: &'a crate::api::outbound::SessionOutboundSink,
}

impl ReaderContext<'_> {
    fn client_is_alive(&self) {
        let now = monotonic_elapsed_millis(**self.monotonic_origin);
        self.last_pong.store(now, Ordering::Release);
    }
}

pub(super) async fn read_frames<S>(
    receiver: &mut futures_util::stream::SplitStream<hyper_tungstenite::WebSocketStream<S>>,
    context: ReaderContext<'_>,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    while let Some(message) = receiver.next().await {
        match message {
            Ok(Message::Binary(frame)) => {
                let received_at = Instant::now();
                if frame.len() > context.config.max_frame_size {
                    return Err("WebSocket frame exceeds configured message limit".to_owned());
                }
                let reject = |frame: &[u8], full| {
                    let session_id = context.session_id;
                    let sink = context.sink;
                    sink.reject_unqueued_frame(session_id, frame, received_at, full)
                };
                let frame = match context.budget.incoming(frame.clone()) {
                    Ok(frame) => frame,
                    Err(full) => {
                        // Pongs are not read while the frame waits, but the
                        // client has just shown that it is there.
                        context.client_is_alive();
                        let waiting = context.sink.wait_for_room();
                        let later = context.budget.incoming_later(&frame).await;
                        drop(waiting);
                        let Some(frame) = later else {
                            reject(&frame, full)?;
                            continue;
                        };
                        frame
                    }
                };
                context.sink.frame_arrived(received_at);
                // Never park the control reader behind a full data queue.
                match context
                    .frames
                    .try_send(ReceivedFrame { frame, received_at })
                {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(frame)) => {
                        context.sink.last_frame_refused();
                        reject(&frame.frame.bytes, Full::Session)?;
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        return Err("WebSocket inbound frame queue closed".to_owned());
                    }
                }
            }
            Ok(Message::Ping(payload)) => context
                .control
                .try_send(Message::Pong(payload))
                .map_err(|_| "WebSocket control queue full or closed".to_owned())?,
            Ok(Message::Pong(_)) => context.client_is_alive(),
            Ok(Message::Close(_)) => return Ok(()),
            Ok(_) => {}
            Err(error) if is_normal_websocket_disconnect(&error) => return Ok(()),
            Err(error) => return Err(format!("WebSocket error: {error}")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::outbound::SessionOutboundSink;
    use crate::runtime::router::MailboxSink as _;
    use futures_util::SinkExt;
    use hyper_tungstenite::tungstenite::protocol::Role;
    use hyper_tungstenite::WebSocketStream;

    #[tokio::test]
    async fn should_count_websocket_frame_as_unfinished_until_the_frame_loop_ends_it() {
        // Arrange
        let (client, server) = tokio::io::duplex(1024);
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let (_, mut receiver) = server.split();
        let (outbound, _outbound) = mpsc::channel(1);
        let (frames, mut queued) = mpsc::channel(1);
        let (control, _control) = mpsc::channel(1);
        let sink = SessionOutboundSink::new(outbound);
        let context = ReaderContext {
            config: &IngressConfig::default(),
            budget: IngressConfig::default().session_buffer_budget(),
            frames,
            control: &control,
            last_pong: &Arc::default(),
            monotonic_origin: &Arc::new(Instant::now()),
            session_id: 7,
            sink: &sink,
        };
        let frame = Message::Binary(Bytes::from_static(b"frame"));
        client.send(frame).await.expect("send frame");
        client.close(None).await.expect("close connection");

        // Act
        read_frames(&mut receiver, context).await.expect("read");
        let frame = queued.recv().await.expect("queued frame");
        let taken = sink.unfinished_frames_since();
        drop(sink.begin_frame());
        let ended = sink.unfinished_frames_since();

        // Assert
        assert_eq!([taken, ended], [Some(frame.received_at), None]);
    }

    #[tokio::test]
    async fn should_let_an_rpc_response_wait_until_there_is_room() {
        // Arrange
        let wait = std::time::Duration::from_millis(100);
        let (client, server) = tokio::io::duplex(64 * 1024);
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let (_, mut receiver) = server.split();
        let (outbound, _outbound) = mpsc::channel(1);
        let (frames, mut queued) = mpsc::channel(1);
        let (control, _control) = mpsc::channel(1);
        let sink = SessionOutboundSink::new(outbound);
        let (budget, held) = crate::api::buffer_budget::session_without_room();
        let context = ReaderContext {
            config: &IngressConfig::default(),
            budget,
            frames,
            control: &control,
            last_pong: &Arc::default(),
            monotonic_origin: &Arc::new(Instant::now()),
            session_id: 7,
            sink: &sink,
        };
        let mut response = vec![7; 16 * 1024];
        response[..2].copy_from_slice(&303_u16.to_be_bytes());
        let frame = Message::Binary(response.clone().into());
        client.send(frame).await.expect("send response");
        client.close(None).await.expect("close connection");

        // Act
        let mut reading = std::pin::pin!(read_frames(&mut receiver, context));
        let while_full = tokio::time::timeout(wait, reading.as_mut()).await;
        drop(held);
        let read = reading.await;

        // Assert
        assert!(while_full.is_err());
        assert_eq!(read, Ok(()));
        assert_eq!(queued.recv().await.expect("response").frame.bytes, response);
        // A cleanup acknowledgement behind it gets this time on top.
        assert!(sink.frame_loop_busy_time(Instant::now()).unwrap() >= wait / 2);
    }
}
