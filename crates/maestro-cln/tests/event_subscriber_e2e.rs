//! Integration test: drive the events subscriber against a fake Socket.IO/engine.io server we run in-process.
//!
//! The fake speaks just enough of the protocol to:
//!  * accept the WebSocket upgrade with a `Rune` header
//!  * send engine.io OPEN
//!  * send socket.io CONNECT ack
//!  * push some CLN-flavoured Socket.IO events
//!  * respond to client `40` and to client `3` (pong)
//!
//! It also serves a minimal `/v1/listpeerchannels` REST endpoint so the transport's balance-refresh path can be
//! exercised end-to-end.

use futures::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;

type WsScript = Box<
    dyn for<'a> Fn(
            &'a mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        ) -> futures::future::BoxFuture<'a, ()>
        + Send
        + Sync,
>;

struct FakeConfig {
    expected_rune: &'static str,
    listpeerchannels_body: Arc<Mutex<Option<String>>>,
    ws_script: WsScript,
}

async fn start_fake(config: FakeConfig) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let config = Arc::new(config);

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let config = Arc::clone(&config);
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let n = match stream.peek(&mut buf).await {
                    Ok(n) => n,
                    Err(_) => return,
                };
                let head = String::from_utf8_lossy(&buf[..n]);

                if head.contains("Upgrade: websocket") || head.contains("upgrade: websocket") {
                    handle_ws(stream, config).await;
                } else {
                    handle_http(stream, config).await;
                }
            });
        }
    });

    port
}

async fn handle_ws(stream: tokio::net::TcpStream, config: Arc<FakeConfig>) {
    let expected = config.expected_rune;
    // `ErrorResponse` is dictated by the tungstenite callback trait; we don't get to box it.
    #[allow(clippy::result_large_err)]
    let callback = move |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
        let rune = request.headers().get("Rune").and_then(|v| v.to_str().ok()).unwrap_or("");
        if rune != expected {
            let mut bad = ErrorResponse::new(Some("bad rune".into()));
            *bad.status_mut() = StatusCode::UNAUTHORIZED;
            return Err(bad);
        }
        assert!(request.uri().path() == "/socket.io/", "unexpected path: {}", request.uri().path());
        Ok(response)
    };

    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
        return;
    };
    (config.ws_script)(&mut ws).await;
}

async fn handle_http(mut stream: tokio::net::TcpStream, config: Arc<FakeConfig>) {
    let mut buf = vec![0u8; 8192];
    let n = match stream.read(&mut buf).await {
        Ok(n) if n > 0 => n,
        _ => return,
    };
    let head = String::from_utf8_lossy(&buf[..n]);

    let body_opt = config.listpeerchannels_body.lock().await.clone();

    let response = if head.contains("/v1/listpeerchannels") {
        match body_opt {
            Some(body) => format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            ),
            None => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string(),
        }
    } else {
        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string()
    };

    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.shutdown().await;
}

fn basic_script() -> WsScript {
    Box::new(|ws| {
        Box::pin(async move {
            ws.send(Message::Text(
                r#"0{"sid":"test-sid","upgrades":[],"pingInterval":50000,"pingTimeout":50000}"#.into(),
            ))
            .await
            .unwrap();
            ws.send(Message::Text(r#"40{"sid":"ns-sid"}"#.into())).await.unwrap();

            let message = ws.next().await.unwrap().unwrap();
            match message {
                Message::Text(s) => {
                    assert!(s.starts_with("40"), "expected client connect, got {s}")
                }
                other => panic!("unexpected: {other:?}"),
            }

            ws.send(Message::Text(r#"42["connect",{"id":"03peerpublic_key","direction":"in"}]"#.into())).await.unwrap();

            ws.send(Message::Text(r#"42["block_added",{"hash":"00abcdef","height":42}]"#.into())).await.unwrap();

            ws.send(Message::Text(r#"42["disconnect",{"id":"03peerpublic_key"}]"#.into())).await.unwrap();

            ws.send(Message::Text("2".into())).await.unwrap();
            let message = ws.next().await.unwrap().unwrap();
            match message {
                Message::Text(s) => assert_eq!(s, "3"),
                other => panic!("expected pong, got {other:?}"),
            }

            let _ = ws.close(None).await;
        })
    })
}

#[tokio::test]
async fn end_to_end_event_subscription() {
    let port = start_fake(FakeConfig {
        expected_rune: "good-rune",
        listpeerchannels_body: Arc::new(Mutex::new(Some(r#"{"channels":[]}"#.into()))),
        ws_script: basic_script(),
    })
    .await;
    let base_url = format!("http://127.0.0.1:{port}");

    let http = maestro_cln::HttpClient::new(&base_url, "good-rune".into(), std::time::Duration::from_secs(5))
        .expect("http client");

    let (mut rx, _reconcile_sender) =
        maestro_cln::events_for_test::spawn(&base_url, "good-rune", "alice".to_string(), 16, http)
            .await
            .expect("subscribe");

    let e1 = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await.unwrap().expect("event 1");
    let e2 = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await.unwrap().expect("event 2");
    let e3 = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await.unwrap().expect("event 3");

    use maestro_types::NetworkEvent;
    match e1 {
        NetworkEvent::PeerConnected { observer, peer } => {
            assert_eq!(observer, "alice");
            assert_eq!(peer, "03peerpublic_key");
        }
        other => panic!("e1 = {other:?}"),
    }
    match e2 {
        NetworkEvent::BlockMined { hash, height, .. } => {
            assert_eq!(hash, "00abcdef");
            assert_eq!(height, 42);
        }
        other => panic!("e2 = {other:?}"),
    }
    match e3 {
        NetworkEvent::PeerDisconnected { observer, peer } => {
            assert_eq!(observer, "alice");
            assert_eq!(peer, "03peerpublic_key");
        }
        other => panic!("e3 = {other:?}"),
    }
}

#[tokio::test]
async fn rejects_bad_rune() {
    let port = start_fake(FakeConfig {
        expected_rune: "expected-rune",
        listpeerchannels_body: Arc::new(Mutex::new(None)),
        ws_script: basic_script(),
    })
    .await;
    let base_url = format!("http://127.0.0.1:{port}");

    let http = maestro_cln::HttpClient::new(&base_url, "wrong-rune".into(), std::time::Duration::from_secs(5))
        .expect("http client");

    let result = maestro_cln::events_for_test::spawn(&base_url, "wrong-rune", "alice".to_string(), 16, http).await;

    assert!(result.is_err(), "expected handshake to fail with 401");
}

#[tokio::test]
async fn initial_reconciliation_emits_balance_set_per_channel() {
    // listpeerchannels has two channels; transport must emit two BalanceSet events at subscription start.
    // The implementation reads `channel_id` (CLN's funding-outpoint hash), not `short_channel_id` — see
    // `list_peer_channels` in src/events/transport.rs.
    let lpc = Arc::new(Mutex::new(Some(
        r#"{"channels":[
            {"channel_id":"100x1x0","to_us_msat":1000000},
            {"channel_id":"200x1x0","to_us_msat":2000000}
        ]}"#
        .to_string(),
    )));

    // Minimal script: handshake, then idle. We only care about the initial reconciliation, not subsequent events.
    let script: WsScript = Box::new(|ws| {
        Box::pin(async move {
            ws.send(Message::Text(r#"0{"sid":"s","upgrades":[],"pingInterval":50000,"pingTimeout":50000}"#.into()))
                .await
                .unwrap();
            ws.send(Message::Text(r#"40{"sid":"x"}"#.into())).await.unwrap();
            let _ = ws.next().await.unwrap().unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            let _ = ws.close(None).await;
        })
    });

    let port = start_fake(FakeConfig { expected_rune: "rune", listpeerchannels_body: lpc, ws_script: script }).await;
    let base_url = format!("http://127.0.0.1:{port}");
    let http =
        maestro_cln::HttpClient::new(&base_url, "rune".into(), std::time::Duration::from_secs(5)).expect("http client");

    let (mut rx, _reconcile_sender) =
        maestro_cln::events_for_test::spawn(&base_url, "rune", "alice".to_string(), 16, http).await.expect("subscribe");

    use maestro_types::NetworkEvent;
    let mut seen: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    for _ in 0..2 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .expect("balance_set event");
        match ev {
            NetworkEvent::BalanceSet { channel, balance, .. } => {
                seen.insert(channel, balance);
            }
            other => panic!("expected BalanceSet, got {other:?}"),
        }
    }
    assert_eq!(seen.get("100x1x0"), Some(&1_000_000));
    assert_eq!(seen.get("200x1x0"), Some(&2_000_000));
}

#[tokio::test]
async fn forward_event_settled_emits_two_balance_deltas() {
    // Push a forward_event with status=settled. Mapper should produce two BalanceDelta events (debit out, credit in).
    let lpc = Arc::new(Mutex::new(Some(r#"{"channels":[]}"#.into())));

    let script: WsScript = Box::new(|ws| {
        Box::pin(async move {
            ws.send(Message::Text(r#"0{"sid":"s","upgrades":[],"pingInterval":50000,"pingTimeout":50000}"#.into()))
                .await
                .unwrap();
            ws.send(Message::Text(r#"40{"sid":"x"}"#.into())).await.unwrap();
            let _ = ws.next().await.unwrap().unwrap();

            ws.send(Message::Text(
                r#"42["forward_event",{
                    "payment_hash":"deadbeef",
                    "in_channel":"100x1x0",
                    "out_channel":"200x1x0",
                    "in_msat":50001,
                    "out_msat":50000,
                    "fee_msat":1,
                    "status":"settled",
                    "resolved_time":1700000000.5
                }]"#
                .replace('\n', ""),
            ))
            .await
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            let _ = ws.close(None).await;
        })
    });

    let port = start_fake(FakeConfig { expected_rune: "rune", listpeerchannels_body: lpc, ws_script: script }).await;
    let base_url = format!("http://127.0.0.1:{port}");
    let http =
        maestro_cln::HttpClient::new(&base_url, "rune".into(), std::time::Duration::from_secs(5)).expect("http client");

    let (mut rx, _reconcile_sender) =
        maestro_cln::events_for_test::spawn(&base_url, "rune", "alice".to_string(), 16, http).await.expect("subscribe");

    use maestro_types::NetworkEvent;

    // Collect events. Expect two BalanceDelta. Initial reconciliation emits zero (empty listpeerchannels).
    let e1 = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv()).await.unwrap().expect("event 1");
    let e2 = tokio::time::timeout(std::time::Duration::from_secs(3), rx.recv()).await.unwrap().expect("event 2");

    let (in_delta, out_delta) = match (e1, e2) {
        (
            NetworkEvent::BalanceDelta { channel: c1, delta: d1, .. },
            NetworkEvent::BalanceDelta { channel: c2, delta: d2, .. },
        ) => {
            // First emitted is in_channel credit, second is out_channel debit.
            assert_eq!(c1, "100x1x0");
            assert_eq!(c2, "200x1x0");
            (d1, d2)
        }
        (a, b) => panic!("expected two BalanceDeltas, got {a:?} and {b:?}"),
    };
    assert_eq!(in_delta, 50_001);
    assert_eq!(out_delta, -50_000);
}
