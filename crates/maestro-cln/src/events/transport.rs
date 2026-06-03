//! WebSocket transport for CLNRest's Socket.IO endpoint.
//!
//! `coin_movement` requires CLN's `bookkeeper` plugin (default on since v23.05). We probe at startup via
//! `bkpr-channelsapy`: success → `coin_movement` is the canonical balance stream and `forward_event` is suppressed
//! (otherwise forwards get double-counted). Error → only `forward_event` fires for forwards; end-node sends/receives
//! show up only via periodic `BalanceSet` reconciliations.

use crate::events::resolver::ChannelIdentifierResolver;
use crate::events::{engine_io, mapper, socket_io};
use crate::http::HttpClient;
use futures::{SinkExt, StreamExt};
use maestro_types::NetworkEvent;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::Message;

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("websocket: {0}")]
    WebSocket(String),
    #[error("invalid url: {0}")]
    BadUrl(String),
    #[error("invalid rune header: {0}")]
    BadRune(String),
    #[error("engine.io handshake: expected open, got {0:?}")]
    HandshakeExpected(String),
    #[error("engine.io: {0}")]
    EngineIo(#[from] engine_io::EngineIoError),
    #[error("socket.io: {0}")]
    SocketIo(#[from] socket_io::SocketIoError),
    #[error("connect_error from server: {0}")]
    ConnectError(String),
    #[error("connection closed by server")]
    ServerClosed,
}

/// Returns (events_receiver, reconcile_sender). Send `()` on `reconcile_sender` to trigger an out-of-band BalanceSet
/// reconciliation; the events stream receives a fresh BalanceSet per channel from listpeerchannels.
pub async fn spawn(
    base_url: &str,
    rune: &str,
    observer: String,
    buffer: usize,
    http: HttpClient,
) -> Result<(mpsc::Receiver<NetworkEvent>, mpsc::Sender<()>), TransportError> {
    let ws_url = build_ws_url(base_url)?;
    let request = build_request(&ws_url, rune)?;

    let (ws_stream, response) =
        tokio_tungstenite::connect_async(request).await.map_err(|e| TransportError::WebSocket(e.to_string()))?;
    tracing::debug!(status = response.status().as_u16(), "clnrest websocket upgrade complete");

    let (tx, rx) = mpsc::channel(buffer);
    let (reconcile_sender, mut reconcile_receiver) = mpsc::channel::<()>(8);
    let rune = rune.to_string();
    // Resilient subscriber: reconnect on drop with capped backoff; stop when the receiver is gone. See SPEC §11.4.
    tokio::spawn(async move {
        let mut ws = ws_stream;
        let mut backoff = Duration::from_millis(500);
        loop {
            match run(ws, &observer, &tx, &http, &mut reconcile_receiver).await {
                Ok(()) => break,
                Err(e) => tracing::warn!(error = %e, observer = %observer, "clnrest subscriber dropped; reconnecting"),
            }
            if tx.is_closed() {
                break;
            }
            ws = loop {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
                if tx.is_closed() {
                    return;
                }
                match reconnect(&ws_url, &rune).await {
                    Ok(stream) => {
                        backoff = Duration::from_millis(500);
                        break stream;
                    }
                    Err(e) => tracing::warn!(error = %e, observer = %observer, "clnrest reconnect failed; retrying"),
                }
            };
        }
    });
    Ok((rx, reconcile_sender))
}

fn build_ws_url(base: &str) -> Result<String, TransportError> {
    let parsed = url::Url::parse(base).map_err(|e| TransportError::BadUrl(e.to_string()))?;
    let scheme = match parsed.scheme() {
        "http" => "ws",
        "https" => "wss",
        other => return Err(TransportError::BadUrl(format!("unsupported scheme {other:?}; expected http or https"))),
    };
    let host = parsed.host_str().ok_or_else(|| TransportError::BadUrl("missing host".into()))?;
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    Ok(format!("{scheme}://{host}{port}/socket.io/?EIO=4&transport=websocket"))
}

fn build_request(
    ws_url: &str,
    rune: &str,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request, TransportError> {
    let mut request = ws_url.into_client_request().map_err(|e| TransportError::BadUrl(e.to_string()))?;
    let value = HeaderValue::from_str(rune).map_err(|e| TransportError::BadRune(e.to_string()))?;
    request.headers_mut().insert("Rune", value);
    Ok(request)
}

type WsStream = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Re-establish the clnrest websocket for the reconnect loop. See SPEC §11.4.
async fn reconnect(ws_url: &str, rune: &str) -> Result<WsStream, TransportError> {
    let request = build_request(ws_url, rune)?;
    let (ws, _response) =
        tokio_tungstenite::connect_async(request).await.map_err(|e| TransportError::WebSocket(e.to_string()))?;
    Ok(ws)
}

async fn run(
    mut ws: WsStream,
    observer: &str,
    tx: &mpsc::Sender<NetworkEvent>,
    http: &HttpClient,
    reconcile_receiver: &mut mpsc::Receiver<()>,
) -> Result<(), TransportError> {
    let resolver = Arc::new(ChannelIdentifierResolver::new());
    // engine.io OPEN
    let open = recv_text(&mut ws).await?;
    let packet = engine_io::parse(&open)?;
    let open_payload = match packet {
        engine_io::EnginePacket::Open(p) => p,
        other => return Err(TransportError::HandshakeExpected(format!("{other:?}"))),
    };
    tracing::debug!(
        session_identifier = %open_payload.session_identifier,
        ping_interval_ms = open_payload.ping_interval,
        ping_timeout_ms = open_payload.ping_timeout,
        "engine.io open"
    );

    // socket.io CONNECT
    let connect_frame = engine_io::encode_message(socket_io::encode_connect());
    ws.send(Message::Text(connect_frame)).await.map_err(|e| TransportError::WebSocket(e.to_string()))?;

    // Initial BalanceSet for every channel — engine needs ground truth. Also populates the resolver with the
    // alternate-shape ↔ canonical pair for every channel `listpeerchannels` knows about, so subsequent
    // `forward_event`s resolve.
    if let Err(e) = emit_reconciliation(http, observer, tx, &resolver).await {
        tracing::warn!(error = %e, "initial reconciliation failed; engine starts with no balance state");
    }

    // Probe for the bookkeeper plugin. The mapper dispatches `forward_event` vs `coin_movement` based on this:
    // bookkeeper-on → `coin_movement` is canonical, `forward_event` is suppressed (avoids double-counting
    // forwards). bookkeeper-off → only `forward_event` fires; end-node sends/receives are uncovered until
    // the next reconciliation BalanceSet.
    let bookkeeper_active = probe_bookkeeper(http).await;
    resolver.set_bookkeeper_active(bookkeeper_active);
    if bookkeeper_active {
        tracing::info!(observer = %observer, "bookkeeper plugin detected; coin_movement is the canonical balance stream");
    } else {
        tracing::warn!(
            observer = %observer,
            "bookkeeper plugin not detected; using forward_event for forwards. End-node sends/receives will only \
             show up via periodic BalanceSet reconciliations."
        );
    }

    let watchdog = Duration::from_millis(open_payload.ping_interval + open_payload.ping_timeout);

    loop {
        // Watchdog only on the ws arm; reconcile is internal traffic.
        let next_step = tokio::select! {
            biased;
            req = reconcile_receiver.recv() => {
                match req {
                    Some(()) => NextStep::Reconcile,
                    None => NextStep::ReconcileChannelClosed,
                }
            }
            res = tokio::time::timeout(watchdog, ws.next()) => NextStep::WsFrame(res),
        };

        match next_step {
            NextStep::Reconcile => {
                if let Err(e) = emit_reconciliation(http, observer, tx, &resolver).await {
                    tracing::warn!(error = %e, "engine-triggered reconciliation failed");
                }
                continue;
            }
            NextStep::ReconcileChannelClosed => {
                // Backend dropped; events tx closes soon, we exit via the tx.is_closed() check below.
                tracing::debug!("reconcile trigger channel closed");
                continue;
            }
            NextStep::WsFrame(res) => {
                let frame = match res {
                    Ok(Some(Ok(Message::Text(s)))) => s,
                    Ok(Some(Ok(Message::Ping(data)))) => {
                        ws.send(Message::Pong(data)).await.map_err(|e| TransportError::WebSocket(e.to_string()))?;
                        continue;
                    }
                    Ok(Some(Ok(Message::Close(_)))) | Ok(None) => return Err(TransportError::ServerClosed),
                    Ok(Some(Ok(Message::Binary(_)))) => {
                        tracing::warn!("ignoring unexpected binary websocket frame");
                        continue;
                    }
                    Ok(Some(Ok(Message::Pong(_) | Message::Frame(_)))) => continue,
                    Ok(Some(Err(e))) => return Err(TransportError::WebSocket(e.to_string())),
                    Err(_) => {
                        return Err(TransportError::WebSocket(
                            "watchdog: no frame within ping_interval + ping_timeout".into(),
                        ));
                    }
                };

                if let Err(e) = handle_engine_frame(&frame, observer, &mut ws, tx, &resolver).await {
                    match e {
                        TransportError::ConnectError(_) | TransportError::ServerClosed => return Err(e),
                        _ => tracing::warn!(error = %e, frame, "skipping malformed frame"),
                    }
                }
            }
        }

        if tx.is_closed() {
            return Ok(());
        }
    }
}

enum NextStep {
    Reconcile,
    ReconcileChannelClosed,
    WsFrame(Result<Option<Result<Message, tokio_tungstenite::tungstenite::Error>>, tokio::time::error::Elapsed>),
}

async fn handle_engine_frame(
    frame: &str,
    observer: &str,
    ws: &mut WsStream,
    tx: &mpsc::Sender<NetworkEvent>,
    resolver: &ChannelIdentifierResolver,
) -> Result<(), TransportError> {
    let packet = engine_io::parse(frame)?;
    match packet {
        engine_io::EnginePacket::Ping => {
            ws.send(Message::Text(engine_io::encode_pong().to_string()))
                .await
                .map_err(|e| TransportError::WebSocket(e.to_string()))?;
        }
        engine_io::EnginePacket::Pong => {}
        engine_io::EnginePacket::Close => return Err(TransportError::ServerClosed),
        engine_io::EnginePacket::Open(_) => {
            tracing::warn!("unexpected engine.io OPEN mid-session, ignoring");
        }
        engine_io::EnginePacket::Upgrade | engine_io::EnginePacket::Noop => {}
        engine_io::EnginePacket::Message(body) => {
            let sock = socket_io::parse(&body)?;
            match sock {
                socket_io::SocketPacket::Connect(_) => {
                    tracing::debug!("socket.io connect ack");
                }
                socket_io::SocketPacket::Disconnect => return Err(TransportError::ServerClosed),
                socket_io::SocketPacket::Event { name, mut data } => {
                    let payload = data.drain(..).next().unwrap_or(serde_json::Value::Null);
                    let (event_name, event_payload) = unwrap_clnrest_envelope(&name, payload);
                    for ev in mapper::map(observer, &event_name, &event_payload, resolver) {
                        if tx.send(ev).await.is_err() {
                            return Ok(());
                        }
                    }
                }
                socket_io::SocketPacket::Ack { .. } => {}
                socket_io::SocketPacket::ConnectError(reason) => {
                    return Err(TransportError::ConnectError(reason.to_string()));
                }
                socket_io::SocketPacket::Unsupported(c) => {
                    tracing::warn!(packet_type = %c, "ignoring unsupported socket.io packet");
                }
            }
        }
    }
    Ok(())
}

/// CLNRest delivers every CLN notification as socket.io event `"message"` with body `{<event_type>: <inner>}`. Strip
/// the wrapper so the mapper sees `(<event_type>, <inner>)` — matching its existing contract and tests. Non-`message`
/// names pass through unchanged.
fn unwrap_clnrest_envelope(name: &str, payload: serde_json::Value) -> (String, serde_json::Value) {
    if name != "message" {
        return (name.to_string(), payload);
    }
    let Some(object) = payload.as_object() else { return (name.to_string(), payload) };
    let Some((key, _)) = object.iter().next() else { return (name.to_string(), payload) };
    let key = key.clone();
    if let serde_json::Value::Object(mut outer) = payload
        && let Some(inner) = outer.remove(&key)
    {
        return (key, inner);
    }
    (name.to_string(), serde_json::Value::Null)
}

/// Emit one `BalanceSet` per channel from `listpeerchannels` and populate `resolver` with every observed
/// alternate-shape ↔ canonical pair.
async fn emit_reconciliation(
    http: &HttpClient,
    observer: &str,
    tx: &mpsc::Sender<NetworkEvent>,
    resolver: &ChannelIdentifierResolver,
) -> Result<(), crate::http::HttpError> {
    let snapshot = list_peer_channels(http).await?;
    for entry in snapshot {
        if let Some(scid) = entry.short_channel_id.as_deref() {
            resolver.record(scid, &entry.channel_id);
        }
        let ev = NetworkEvent::BalanceSet {
            observer: observer.to_string(),
            channel: entry.channel_id,
            balance: entry.balance,
        };
        if tx.send(ev).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

#[derive(Debug)]
pub(crate) struct ChannelEntry {
    /// CLN's `channel_id` (funding-txid-hash) — what `fundchannel` returns and what the alias map is keyed on.
    /// Stable from open, present pre- and post-confirmation.
    pub channel_id: String,
    /// BOLT 7 `short_channel_id` (`100x1x0`). Assigned post-gossip; may be absent for newly-opened channels.
    pub short_channel_id: Option<String>,
    pub balance: u64,
}

/// One-shot startup probe: does this daemon have the bookkeeper plugin loaded? We call `bkpr-channelsapy`
/// (a bkpr-prefixed RPC that only exists when the plugin is loaded). Any successful response → yes; any error →
/// no. The probe is deliberately argument-free and the result is unused beyond the boolean.
pub(crate) async fn probe_bookkeeper(http: &HttpClient) -> bool {
    http.call::<serde_json::Value>("bkpr-channelsapy", serde_json::json!({})).await.is_ok()
}

pub(crate) async fn list_peer_channels(http: &HttpClient) -> Result<Vec<ChannelEntry>, crate::http::HttpError> {
    #[derive(serde::Deserialize)]
    struct Response {
        #[serde(default)]
        channels: Vec<Channel>,
    }
    #[derive(serde::Deserialize)]
    struct Channel {
        #[serde(default)]
        channel_id: Option<String>,
        #[serde(default)]
        short_channel_id: Option<String>,
        #[serde(default)]
        to_us_msat: Option<u64>,
    }

    let response: Response = http.call("listpeerchannels", serde_json::json!({})).await?;
    let mut out = Vec::with_capacity(response.channels.len());
    for ch in response.channels {
        if let (Some(channel_id), Some(balance)) = (ch.channel_id, ch.to_us_msat) {
            out.push(ChannelEntry { channel_id, short_channel_id: ch.short_channel_id, balance });
        }
    }
    Ok(out)
}

/// Count of `CHANNELD_NORMAL` channels — bring-up readiness. See SPEC §10.3.
pub(crate) async fn count_normal_channels(http: &HttpClient) -> Result<usize, crate::http::HttpError> {
    #[derive(serde::Deserialize)]
    struct Response {
        #[serde(default)]
        channels: Vec<Channel>,
    }
    #[derive(serde::Deserialize)]
    struct Channel {
        #[serde(default)]
        state: Option<String>,
    }
    let response: Response = http.call("listpeerchannels", serde_json::json!({})).await?;
    Ok(response.channels.iter().filter(|c| c.state.as_deref() == Some("CHANNELD_NORMAL")).count())
}

async fn recv_text(ws: &mut WsStream) -> Result<String, TransportError> {
    while let Some(msg) = ws.next().await {
        let m = msg.map_err(|e| TransportError::WebSocket(e.to_string()))?;
        match m {
            Message::Text(s) => return Ok(s),
            Message::Close(_) => return Err(TransportError::ServerClosed),
            _ => continue,
        }
    }
    Err(TransportError::ServerClosed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_ws_url_basic_http() {
        let u = build_ws_url("http://localhost:3010").unwrap();
        assert_eq!(u, "ws://localhost:3010/socket.io/?EIO=4&transport=websocket");
    }

    #[test]
    fn build_ws_url_https_to_wss() {
        let u = build_ws_url("https://example.com:8443").unwrap();
        assert_eq!(u, "wss://example.com:8443/socket.io/?EIO=4&transport=websocket");
    }

    #[test]
    fn build_ws_url_no_port_omits() {
        let u = build_ws_url("http://example.com").unwrap();
        assert_eq!(u, "ws://example.com/socket.io/?EIO=4&transport=websocket");
    }

    #[test]
    fn build_ws_url_strips_trailing_path() {
        let u = build_ws_url("http://localhost:3010/some/path").unwrap();
        assert_eq!(u, "ws://localhost:3010/socket.io/?EIO=4&transport=websocket");
    }

    #[test]
    fn build_ws_url_rejects_unknown_scheme() {
        assert!(matches!(build_ws_url("ftp://x").unwrap_err(), TransportError::BadUrl(_)));
    }

    #[test]
    fn build_ws_url_rejects_garbage() {
        assert!(build_ws_url("not a url").is_err());
    }

    #[test]
    fn build_request_sets_rune_header() {
        let request = build_request("ws://localhost:3010/socket.io/?EIO=4&transport=websocket", "rune-value").unwrap();
        assert_eq!(request.headers().get("Rune").unwrap(), "rune-value");
    }

    #[test]
    fn build_request_rejects_invalid_rune_header_value() {
        let err = build_request("ws://localhost:3010/socket.io/?EIO=4&transport=websocket", "bad\nvalue").unwrap_err();
        assert!(matches!(err, TransportError::BadRune(_)));
    }
}
