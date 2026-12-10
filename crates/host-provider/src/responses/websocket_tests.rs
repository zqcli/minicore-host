use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::StreamExt;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::client::IntoClientRequest};

use super::*;

async fn connect_pair(addr: std::net::SocketAddr) -> Socket {
    let url = reqwest::Url::parse(&format!("ws://{addr}/v1/responses")).unwrap();
    let outbound = crate::OutboundTransport::direct().unwrap();
    let req = url.as_str().into_client_request().unwrap();
    let (socket, _) = outbound
        .connect_websocket(&url, req)
        .await
        .ok()
        .expect("loopback WebSocket connect");
    socket
}

#[tokio::test]
async fn pool_expires_idle_sockets_after_idle_ttl() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let accepts_server = Arc::clone(&accepts);
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (tcp, _) = listener.accept().await.unwrap();
            accepts_server.fetch_add(1, Ordering::SeqCst);
            let mut ws = accept_async(tcp).await.unwrap();
            // Drain until client drops the expired socket.
            while ws.next().await.is_some() {}
        }
    });

    let pool = Arc::new(SessionPool::with_timeouts(
        Duration::from_millis(35),
        Duration::from_secs(60),
    ));
    let AcquireOutcome::Dial { slot } = pool.acquire(Some("sess-idle")) else {
        panic!("first acquire must dial");
    };
    let socket = connect_pair(addr).await;
    let mut lease = SocketLease {
        socket: Some(Box::new(socket)),
        error_context: error::ResponseContext::fixture(101),
        created_at: Instant::now(),
        slot: slot.and_then(SlotReservation::into_slot),
    };
    lease.return_to_pool();

    tokio::time::sleep(Duration::from_millis(80)).await;
    let AcquireOutcome::Dial { slot } = pool.acquire(Some("sess-idle")) else {
        panic!("expired idle socket must not be reused");
    };
    let socket2 = connect_pair(addr).await;
    drop((socket2, slot));
    server.await.unwrap();
    assert_eq!(accepts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn pool_drops_socket_once_max_age_elapses() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        while ws.next().await.is_some() {}
    });

    let pool = Arc::new(SessionPool::with_timeouts(
        Duration::from_secs(60),
        Duration::from_millis(35),
    ));
    let AcquireOutcome::Dial { slot } = pool.acquire(Some("sess-age")) else {
        panic!("first acquire must dial");
    };
    let socket = connect_pair(addr).await;
    let mut lease = SocketLease {
        socket: Some(Box::new(socket)),
        error_context: error::ResponseContext::fixture(101),
        created_at: Instant::now(),
        slot: slot.and_then(SlotReservation::into_slot),
    };
    lease.return_to_pool();

    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(matches!(
        pool.acquire(Some("sess-age")),
        AcquireOutcome::Dial { slot: Some(_) }
    ));
    server.await.unwrap();
}
