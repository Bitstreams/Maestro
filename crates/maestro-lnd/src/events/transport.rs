//! LND event subscriber. One task per streaming endpoint, fanned into a shared mpsc.
//!
//! Endpoints:
//! - `/v1/channels/subscribe`     — channel lifecycle
//! - `/v1/peers/subscribe`        — peer connect/disconnect
//! - `/v2/router/htlcevents`      — drives signed `BalanceDelta`s via `htlc_tracker`
//! - `/v2/chainnotifier/register/blocks` — block mined (POST)
//!
//! Steady-state balance changes are signed `BalanceDelta`s. `BalanceSet` is reconcile-only — startup and broadcast
//! `Lagged` recovery.

use crate::events::htlc_tracker::HtlcTracker;
use crate::events::reconcile;
use crate::events::resolver::ChannelIdResolver;
use crate::events::{mapper, mapper::Source, streaming};
use crate::http::{HttpClient, HttpError};
use futures::stream::StreamExt;
use maestro_types::NetworkEvent;
use reqwest::Method;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, error, warn};

#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("transport: {0}")]
    Transport(String),
}

impl From<HttpError> for TransportError {
    fn from(e: HttpError) -> Self {
        TransportError::Transport(e.to_string())
    }
}

/// Returns `(events_receiver, reconcile_sender)`. Send `()` to `reconcile_sender` to force a full `BalanceSet` for
/// every channel (engine path on broadcast Lagged).
pub async fn spawn(
    http: HttpClient,
    observer: String,
    buffer: usize,
) -> Result<(mpsc::Receiver<NetworkEvent>, mpsc::Sender<()>), TransportError> {
    let (tx, rx) = mpsc::channel(buffer);

    // `chan_id` → `channel_point` resolver, shared between reconcile (which populates it from `/v1/channels`)
    // and the channel-event mapper / htlc tracker (which translate `chan_id`-keyed payloads to `channel_point`
    // at emit time).
    let resolver = Arc::new(ChannelIdResolver::new());

    // In-flight HTLC cache, populated by `forward_event` and drained by `settle_event` to emit signed
    // `BalanceDelta`s. Shared across the htlc-event stream task.
    let tracker = Arc::new(HtlcTracker::new());

    // Initial `BalanceSet` for every channel + populate resolver.
    if let Err(e) = reconcile::reconcile_now(&http, &observer, &tx, &resolver).await {
        warn!(error = %e, "initial /v1/channels reconciliation failed; engine starts with no balance state");
    }

    // Engine-driven reconcile trigger: every `()` on this channel re-queries `/v1/channels` and emits a full
    // `BalanceSet` snapshot. The engine pings this when its event-broadcast lags.
    let (reconcile_sender, mut reconcile_receiver) = mpsc::channel::<()>(8);
    {
        let http = http.clone();
        let observer = observer.clone();
        let tx = tx.clone();
        let resolver = Arc::clone(&resolver);
        tokio::spawn(async move {
            while reconcile_receiver.recv().await.is_some() {
                if let Err(e) = reconcile::reconcile_now(&http, &observer, &tx, &resolver).await {
                    warn!(error = %e, "engine-triggered reconcile failed");
                }
            }
        });
    }

    spawn_channel_event_stream(http.clone(), observer.clone(), tx.clone(), Arc::clone(&resolver));
    spawn_peer_event_stream(http.clone(), observer.clone(), tx.clone(), Arc::clone(&resolver));
    // chainnotifier wants POST with a body.
    spawn_block_event_stream(http.clone(), observer.clone(), tx.clone(), Arc::clone(&resolver));
    spawn_htlc_event_stream(http.clone(), observer.clone(), tx.clone(), Arc::clone(&resolver), Arc::clone(&tracker));

    Ok((rx, reconcile_sender))
}

type StreamHandle = std::pin::Pin<Box<dyn futures::Stream<Item = Result<Value, streaming::StreamError>> + Send>>;

/// 5xx + transport are retryable. Decode errors aren't (won't fix on retry). LND's "still starting" comes back as 5xx,
/// so we get that for free.
fn is_retryable(e: &streaming::StreamError) -> bool {
    match e {
        streaming::StreamError::Transport(_) => true,
        streaming::StreamError::Server(msg) => msg.starts_with("http 5"),
        streaming::StreamError::Decode(_) => false,
    }
}

/// Retry budget + per-attempt backoff cap for opening an event stream; generous because LND's subsystems come up late
/// under a many-node bring-up (rationale in SPEC §11.2).
const OPEN_RETRY_BUDGET: std::time::Duration = std::time::Duration::from_secs(300);
const OPEN_RETRY_MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

async fn open_retry<F, Fut>(path: &str, mut open: F) -> Result<StreamHandle, streaming::StreamError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<StreamHandle, streaming::StreamError>>,
{
    let started = std::time::Instant::now();
    let mut delay = std::time::Duration::from_millis(200);
    loop {
        match open().await {
            Ok(s) => return Ok(s),
            Err(e) if is_retryable(&e) && started.elapsed() < OPEN_RETRY_BUDGET => {
                debug!(path, error = %e, ?delay, "stream open retry");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(OPEN_RETRY_MAX_DELAY);
            }
            Err(e) => return Err(e),
        }
    }
}

fn spawn_channel_event_stream(
    http: HttpClient,
    observer: String,
    tx: mpsc::Sender<NetworkEvent>,
    resolver: Arc<ChannelIdResolver>,
) {
    tokio::spawn(async move {
        match open_retry("/v1/channels/subscribe", || streaming::open(&http, "/v1/channels/subscribe")).await {
            Ok(mut stream) => {
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(value) if value.is_null() => continue,
                        Ok(value) => {
                            for ev in mapper::map(&observer, Source::Channels, &value, &resolver) {
                                if tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            error!(error = %e, "channel event stream error");
                            return;
                        }
                    }
                }
                debug!("channel event stream ended");
            }
            Err(e) => error!(error = %e, "could not open channel event stream"),
        }
    });
}

fn spawn_peer_event_stream(
    http: HttpClient,
    observer: String,
    tx: mpsc::Sender<NetworkEvent>,
    resolver: Arc<ChannelIdResolver>,
) {
    tokio::spawn(async move {
        match open_retry("/v1/peers/subscribe", || streaming::open(&http, "/v1/peers/subscribe")).await {
            Ok(mut stream) => {
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(value) if value.is_null() => continue,
                        Ok(value) => {
                            for ev in mapper::map(&observer, Source::Peers, &value, &resolver) {
                                if tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            error!(error = %e, "peer event stream error");
                            return;
                        }
                    }
                }
                debug!("peer event stream ended");
            }
            Err(e) => error!(error = %e, "could not open peer event stream"),
        }
    });
}

fn spawn_block_event_stream(
    http: HttpClient,
    observer: String,
    tx: mpsc::Sender<NetworkEvent>,
    resolver: Arc<ChannelIdResolver>,
) {
    // LND's chainnotifier register/blocks endpoint expects a POST per its docs (the GET returns method-not-allowed).
    // The body is an empty BlockEpoch placeholder; we send `{}`.
    tokio::spawn(async move {
        match open_retry("/v2/chainnotifier/register/blocks", || {
            open_post_stream(&http, "/v2/chainnotifier/register/blocks")
        })
        .await
        {
            Ok(mut stream) => {
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(value) if value.is_null() => continue,
                        Ok(value) => {
                            for ev in mapper::map(&observer, Source::Blocks, &value, &resolver) {
                                if tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            error!(error = %e, "block event stream error");
                            return;
                        }
                    }
                }
                debug!("block event stream ended");
            }
            Err(e) => error!(error = %e, "could not open block event stream"),
        }
    });
}

/// Open a streaming POST. Same NDJSON shape as the GETs.
async fn open_post_stream(
    http: &HttpClient,
    path: &str,
) -> Result<
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<Value, streaming::StreamError>> + Send>>,
    streaming::StreamError,
> {
    let response = http
        .request_stream(Method::POST, path)
        .json(&serde_json::json!({}))
        .send()
        .await
        .map_err(|e| streaming::StreamError::Transport(e.to_string()))?;

    let status = response.status();
    if !status.is_success() {
        let bytes = response.bytes().await.unwrap_or_default();
        return Err(streaming::StreamError::Server(format!(
            "http {status}: {}",
            String::from_utf8_lossy(&bytes[..bytes.len().min(200)])
        )));
    }

    let line_stream = streaming::LineStream::new(response.bytes_stream());
    Ok(Box::pin(line_stream.map(|r| match r {
        Ok(buf) => streaming::parse_chunk(&buf),
        Err(e) => Err(streaming::StreamError::Transport(e.to_string())),
    })))
}

/// Drive the in-flight HTLC cache and emit signed `BalanceDelta`s as HTLCs settle. `forward_event` populates the
/// tracker, `settle_event` drains it and produces deltas, fail events evict without emitting.
fn spawn_htlc_event_stream(
    http: HttpClient,
    observer: String,
    tx: mpsc::Sender<NetworkEvent>,
    resolver: Arc<ChannelIdResolver>,
    tracker: Arc<HtlcTracker>,
) {
    tokio::spawn(async move {
        match open_retry("/v2/router/htlcevents", || streaming::open(&http, "/v2/router/htlcevents")).await {
            Ok(mut stream) => {
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(value) if value.is_null() => continue,
                        Ok(value) => {
                            for ev in mapper::map_htlc_event(&observer, &value, &resolver, &tracker) {
                                if tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            error!(error = %e, "htlc event stream error");
                            return;
                        }
                    }
                }
                debug!("htlc event stream ended");
            }
            Err(e) => error!(error = %e, "could not open htlc event stream"),
        }
    });
}
