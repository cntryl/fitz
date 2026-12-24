use super::send_websocket_batch;
use crate::api::buffer_budget::{BrokerBudget, BufferBudget, TransportLimits};
use bytes::Bytes;
use futures_util::StreamExt;
use hyper_tungstenite::tungstenite::protocol::Role;
use hyper_tungstenite::tungstenite::Message;
use hyper_tungstenite::WebSocketStream;
use std::sync::Arc;
use tokio::io::DuplexStream;

/// Both ends of a connection that has `room` bytes under way.
async fn connection(room: usize) -> (WebSocketStream<DuplexStream>, WebSocketStream<DuplexStream>) {
    let (server, client) = tokio::io::duplex(room);
    (
        WebSocketStream::from_raw_socket(server, Role::Server, None).await,
        WebSocketStream::from_raw_socket(client, Role::Client, None).await,
    )
}

async fn read_message(client: &mut WebSocketStream<DuplexStream>) {
    client.next().await.expect("message").expect("frame");
}

#[tokio::test]
async fn should_batch_queued_websocket_frames_in_wire_order() {
    // Arrange
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    tx.try_send(Bytes::from_static(b"second"))
        .expect("queue second frame");
    tx.try_send(Bytes::from_static(b"third"))
        .expect("queue third frame");
    let mut messages = Vec::new();

    // Act
    let frame_count = {
        let mut sink = futures_util::sink::unfold(&mut messages, |messages, message| {
            messages.push(message);
            std::future::ready(Ok::<_, std::convert::Infallible>(messages))
        });
        send_websocket_batch(&mut sink, Bytes::from_static(b"first"), &mut rx, None)
            .await
            .expect("send WebSocket frame batch")
    };

    // Assert
    assert_eq!(frame_count, 3);
    assert_eq!(
        messages,
        vec![
            Message::Binary(Bytes::from_static(b"first")),
            Message::Binary(Bytes::from_static(b"second")),
            Message::Binary(Bytes::from_static(b"third")),
        ]
    );
}

#[tokio::test]
async fn should_hold_the_room_of_websocket_frames_until_a_slow_client_reads() {
    // Arrange: four frames fit into one batch.
    const FRAME: usize = 20 * 1024;
    let limits = TransportLimits::for_message_limit(1024 * 1024);
    let broker = Arc::new(BrokerBudget::new(limits));
    let budget = BufferBudget::new(broker.clone());
    budget.join_family(1);
    let frame = || {
        let bytes = Bytes::from(vec![7; FRAME]);
        budget.outgoing(bytes, |_| true).expect("room")
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    for _ in 0..3 {
        tx.try_send(frame()).expect("queue frame");
    }
    let (mut server, mut client) = connection(1024).await;
    let mut batch = Box::pin(send_websocket_batch(&mut server, frame(), &mut rx, None));

    // Act
    let blocked = futures_util::poll!(&mut batch).is_pending();
    let while_blocked = broker.held();
    let read = async {
        for _ in 0..4 {
            read_message(&mut client).await;
        }
    };
    let (sent, ()) = tokio::join!(batch, read);

    // Assert
    assert!(blocked);
    assert_eq!(while_blocked, 4 * FRAME);
    assert_eq!(sent, Ok(4));
    assert_eq!(broker.held(), 0);
}

#[tokio::test]
async fn should_release_large_websocket_frames_while_a_fast_client_keeps_more_waiting() {
    // Arrange: the client always has some replies outstanding, like one that sends
    // the next GET for each reply. A session may hold 40 of these frames.
    const MESSAGES: usize = 64;
    let budget = BufferBudget::default();
    budget.join_family(1);
    let reply = Bytes::from(vec![7; 200 * 1024]);
    let (tx, mut rx) = tokio::sync::mpsc::channel(MESSAGES);
    for _ in 0..3 {
        let frame = budget.outgoing(reply.clone(), |_| true).expect("room");
        tx.try_send(frame).expect("queue frame");
    }
    let (mut server, mut client) = connection(64 * 1024).await;
    let write = async {
        while let Some(first) = rx.recv().await {
            send_websocket_batch(&mut server, first, &mut rx, None)
                .await
                .expect("write");
        }
    };

    // Act
    let read = async {
        for message in 0..MESSAGES {
            read_message(&mut client).await;
            let frame = budget
                .outgoing(reply.clone(), |_| true)
                .map_err(|reason| (message, reason))?;
            tx.try_send(frame).expect("queue frame");
        }
        Ok::<(), (usize, &str)>(())
    };
    let result = tokio::select! {
        () = write => Err((0, "the writer stopped")),
        result = read => result,
    };

    // Assert
    assert_eq!(result, Ok(()));
}
