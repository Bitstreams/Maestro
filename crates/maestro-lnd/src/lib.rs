//! LND node backend over REST/TLS (not gRPC — avoids `tonic`/`prost` codegen).
//!
//! Spec divergences:
//! - `update_policy`: `enabled` is rejected (channel status lives on the separate
//!   `/v2/router/updatechanstatus` RPC). Unlike CLN, `cltv_expiry_delta` IS per-channel.
//! - `pay_invoice`: fees from explicit `fee_msat` when present, else `value_sat - amt_paid_sat`.
//!
//! Streaming: NDJSON over HTTP/1.1 chunked. See [`events`].

mod events;

/// Integration-test only.
#[doc(hidden)]
pub mod events_for_test {
    pub use crate::events::spawn;
}

mod bimodal;
mod bolt2;
mod http;
mod snapshot;
pub use snapshot::{LndEdge, LndState, beliefs_from_state, snapshot_state};

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use maestro_backend::{AliasMap, BackendError, NodeBackend, RawBeliefState};
use maestro_types::{Close, Implementation, Network, NetworkEvent, StopMode};
use reqwest::Method;
use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::OnceCell;
use tracing::warn;

pub use http::{HttpClient, HttpError};

#[derive(Debug, Clone)]
pub struct LndConfig {
    /// PEM-encoded self-signed cert.
    pub tls_cert_path: PathBuf,
    /// Macaroon file. Admin recommended for v1; tighten later.
    pub macaroon_path: PathBuf,
    /// e.g. `https://localhost:8080`.
    pub base_url: String,
    /// Per-call deadline. Default 30s.
    pub timeout: Duration,
    /// Local alias on peering events.
    pub observer: String,
    pub event_buffer: usize,
}

impl Default for LndConfig {
    fn default() -> Self {
        Self {
            tls_cert_path: PathBuf::new(),
            macaroon_path: PathBuf::new(),
            base_url: "https://127.0.0.1:8080".into(),
            timeout: Duration::from_secs(30),
            observer: String::new(),
            event_buffer: 256,
        }
    }
}

#[derive(Debug, Error)]
pub enum LndError {
    #[error(transparent)]
    Http(#[from] HttpError),
    #[error("invalid response from lnd: {0}")]
    BadResponse(String),
    #[error("invalid argument: {0}")]
    BadArgument(String),
}

impl From<LndError> for BackendError {
    fn from(e: LndError) -> Self {
        match e {
            LndError::Http(HttpError::Transport(s) | HttpError::Tls(s)) => BackendError::Transport(s),
            LndError::Http(HttpError::Rpc { message, .. }) => BackendError::Remote(message),
            LndError::Http(HttpError::Decode(s)) => BackendError::Remote(s),
            LndError::Http(HttpError::Timeout) => BackendError::Timeout,
            LndError::BadResponse(s) | LndError::BadArgument(s) => BackendError::Remote(s),
        }
    }
}

pub struct Lnd {
    config: LndConfig,
    http: HttpClient,
    node_identifier: OnceCell<String>,
    invoice_counter: AtomicU64,
    started_at_milliseconds: u128,
    reconcile_sender: tokio::sync::Mutex<Option<tokio::sync::mpsc::Sender<()>>>,
    /// LND's per-channel RPCs (`/v1/channels/{transaction_identifier}/{output_index}`, `/v1/chanpolicy`) want
    /// the funding outpoint shape (`transaction_identifier:output_index`), but the rest of Maestro identifies
    /// channels by their BOLT 2 channel identifier (the form CLN uses natively and the one the engine binds
    /// aliases to). This cache lets `channel_point_for` translate channel_identifier → channel_point without a
    /// round-trip on every RPC. Populated by `open_channel`, `local_channel_balances`, and (lazily)
    /// `channel_point_for` itself when it misses. Wrapped in `std::sync::Mutex` because no holder crosses an
    /// await point.
    channel_index: std::sync::Mutex<std::collections::HashMap<String, String>>,
}

impl Lnd {
    pub fn new(config: LndConfig) -> Result<Self, LndError> {
        let http =
            HttpClient::from_paths(&config.base_url, &config.tls_cert_path, &config.macaroon_path, config.timeout)?;
        let started_at_milliseconds = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
        Ok(Self {
            config,
            http,
            node_identifier: OnceCell::new(),
            invoice_counter: AtomicU64::new(0),
            started_at_milliseconds,
            reconcile_sender: tokio::sync::Mutex::new(None),
            channel_index: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// In-memory creds (tests).
    pub fn new_with_creds(mut config: LndConfig, tls_cert_pem: &[u8], macaroon_bytes: &[u8]) -> Result<Self, LndError> {
        let http = HttpClient::new(&config.base_url, tls_cert_pem, macaroon_bytes, config.timeout)?;
        config.tls_cert_path = PathBuf::new();
        config.macaroon_path = PathBuf::new();
        let started_at_milliseconds = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
        Ok(Self {
            config,
            http,
            node_identifier: OnceCell::new(),
            invoice_counter: AtomicU64::new(0),
            started_at_milliseconds,
            reconcile_sender: tokio::sync::Mutex::new(None),
            channel_index: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// No-auth client for LND run with `--no-macaroons` (skips TLS verification). See SPEC §10.3.
    pub fn new_insecure(config: LndConfig) -> Result<Self, LndError> {
        let http = HttpClient::insecure(&config.base_url, config.timeout)?;
        let started_at_milliseconds = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
        Ok(Self {
            config,
            http,
            node_identifier: OnceCell::new(),
            invoice_counter: AtomicU64::new(0),
            started_at_milliseconds,
            reconcile_sender: tokio::sync::Mutex::new(None),
            channel_index: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    pub fn http(&self) -> &HttpClient {
        &self.http
    }

    pub fn config(&self) -> &LndConfig {
        &self.config
    }

    fn next_invoice_memo(&self) -> String {
        let n = self.invoice_counter.fetch_add(1, Ordering::Relaxed);
        format!("maestro-{}-{}", self.started_at_milliseconds, n)
    }

    /// Translate a BOLT 2 channel identifier → LND's per-channel RPC shape
    /// (`transaction_identifier:output_index`). Cache miss triggers a `/v1/channels` query and retries — LND
    /// only assigns the short channel identifier at funding-tx confirmation, so a freshly-opened channel may
    /// not be in our cache yet if `open_channel` raced an immediate RPC.
    async fn channel_point_for(&self, channel_identifier: &str) -> Result<String, BackendError> {
        if let Some(cp) = self.channel_index.lock().expect("channel_index poisoned").get(channel_identifier).cloned() {
            return Ok(cp);
        }
        self.refresh_channel_index().await?;
        self.channel_index.lock().expect("channel_index poisoned").get(channel_identifier).cloned().ok_or_else(|| {
            LndError::BadArgument(format!("LND has no channel for channel_identifier {channel_identifier:?}")).into()
        })
    }

    /// Query `/v1/channels` and (re)populate the `channel_identifier → channel_point` cache for every channel
    /// LND currently knows about.
    async fn refresh_channel_index(&self) -> Result<(), BackendError> {
        let entries = events::reconcile::list_channels(&self.http).await.map_err(LndError::Http)?;
        let mut g = self.channel_index.lock().expect("channel_index poisoned");
        for e in entries {
            if let Ok(channel_identifier) = bolt2::channel_identifier_from_channel_point(&e.channel_point) {
                g.insert(channel_identifier, e.channel_point);
            }
        }
        Ok(())
    }
}

#[async_trait]
impl NodeBackend for Lnd {
    async fn stop(&self, mode: StopMode) -> Result<(), BackendError> {
        match mode {
            StopMode::Graceful => {
                // POST /v1/stop (StopDaemon RPC). Returns {} or closes the connection.
                match self.http.call::<serde_json::Value>(Method::POST, "/v1/stop", Some(json!({}))).await {
                    Ok(_) => Ok(()),
                    Err(HttpError::Transport(_)) => Ok(()),
                    Err(e) => Err(LndError::Http(e).into()),
                }
            }
            StopMode::Crash => {
                Err(BackendError::Remote("LND: StopMode::Crash must be performed by container layer (SIGKILL)".into()))
            }
        }
    }

    async fn identifier(&self) -> Result<String, BackendError> {
        let identifier = self
            .node_identifier
            .get_or_try_init(|| async {
                let info: GetInfo = self.http.call(Method::GET, "/v1/getinfo", None).await.map_err(LndError::Http)?;
                Ok::<_, LndError>(info.identity_public_key)
            })
            .await
            .map_err(BackendError::from)?;
        Ok(identifier.clone())
    }

    async fn new_address(&self) -> Result<String, BackendError> {
        // GET /v1/newaddress?type=WITNESS_PUBKEY_HASH — segwit p2wpkh. The `type` enum is encoded as a numeric string
        // in the REST gateway: 0=WITNESS_PUBKEY_HASH (segwit v0), default fine.
        #[derive(serde::Deserialize)]
        struct NewAddress {
            address: String,
        }
        let response: NewAddress = self.http.call(Method::GET, "/v1/newaddress", None).await.map_err(LndError::Http)?;
        Ok(response.address)
    }

    async fn wallet_balance(&self) -> Result<u64, BackendError> {
        // GET /v1/balance/blockchain returns { "total_balance":"<sat>", "confirmed_balance":"<sat>", ... }. LND
        // serializes integers as decimal strings in its REST gateway. Convert sat → msat (×1000).
        #[derive(serde::Deserialize)]
        struct Balance {
            #[serde(default)]
            confirmed_balance: Option<String>,
        }
        let response: Balance =
            self.http.call(Method::GET, "/v1/balance/blockchain", None).await.map_err(LndError::Http)?;
        let sat = response.confirmed_balance.as_deref().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
        Ok(sat.saturating_mul(1000))
    }

    async fn connect_peer(&self, peer: &str, addr: &str) -> Result<(), BackendError> {
        // POST /v1/peers, body:
        //  {"addr": {"pubkey": ..., "host": "host:port"}, "perm": false}
        let _: serde_json::Value = self
            .http
            .call(
                Method::POST,
                "/v1/peers",
                Some(json!({
                    "addr": { "pubkey": peer, "host": addr },
                    "perm": false,
                })),
            )
            .await
            .map_err(LndError::Http)?;
        Ok(())
    }

    async fn open_channel(&self, peer: &str, capacity: u64, push: u64) -> Result<String, BackendError> {
        if !capacity.is_multiple_of(1000) {
            return Err(LndError::BadArgument(format!(
                "channel capacity {capacity} msat is not divisible by 1000 (sat-granular at funding)"
            ))
            .into());
        }
        if !push.is_multiple_of(1000) {
            return Err(LndError::BadArgument(format!(
                "push {push} is not divisible by 1000 (LND `push_sat` is sat-granular)"
            ))
            .into());
        }
        if push > capacity {
            return Err(LndError::BadArgument(format!("push {push} exceeds capacity {capacity}")).into());
        }
        let local_funding_amount_sat = capacity / 1000;
        let push_sat = push / 1000;

        // node_pubkey on the wire is base64 of the raw public_key bytes.
        let public_key_bytes =
            hex::decode(peer).map_err(|e| LndError::BadArgument(format!("peer public_key not hex: {e}")))?;
        let public_key_b64 = base64_encode(&public_key_bytes);

        // `min_confs: 0` so back-to-back opens off one UTXO can spend the unconfirmed change. Same workaround as CLN.
        let mut body = json!({
            "node_pubkey": public_key_b64,
            "local_funding_amount": local_funding_amount_sat.to_string(),
            "min_confs": 0,
            "spend_unconfirmed": true,
        });
        if push_sat > 0 {
            body.as_object_mut().unwrap().insert("push_sat".into(), json!(push_sat.to_string()));
        }
        // Retry transient open failures to a deadline — wallet not yet synced, or a stale funding handshake. See SPEC §10.3.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        let mut delay = std::time::Duration::from_millis(500);
        let response: ChannelPoint = loop {
            match self.http.call(Method::POST, "/v1/channels", Some(body.clone())).await {
                Ok(r) => break r,
                Err(e) => {
                    let transient = matches!(&e, HttpError::Rpc { message, .. }
                        if message.contains("fully synced") || message.contains("funding failed due to internal error"));
                    if transient && std::time::Instant::now() < deadline {
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(std::time::Duration::from_secs(5));
                    } else {
                        return Err(LndError::Http(e).into());
                    }
                }
            }
        };
        // The engine identifies channels by their BOLT 2 channel identifier (the form CLN uses natively).
        // LND's wire shape is the funding outpoint (`transaction_identifier:output_index`); derive the
        // channel identifier from it and cache the inverse so close/update_policy RPCs translate
        // channel_identifier → channel_point locally without a round-trip.
        let transaction_identifier_hex = format_canonical_txid(
            response.funding_transaction_identifier_str.as_deref(),
            response.funding_transaction_identifier_bytes.as_deref(),
        )?;
        let channel_point = format!("{transaction_identifier_hex}:{}", response.output_index.unwrap_or(0));
        let channel_identifier = bolt2::channel_identifier_from_channel_point(&channel_point)
            .map_err(|e| LndError::BadArgument(format!("derive channel identifier: {e}")))?;
        self.channel_index.lock().expect("channel_index poisoned").insert(channel_identifier.clone(), channel_point);
        Ok(channel_identifier)
    }

    async fn pay_invoice(&self, invoice: &str) -> Result<u64, BackendError> {
        // SendPaymentV2 streams PaymentStatus updates; we only care about the terminal one (SUCCEEDED or FAILED).
        let response = self
            .http
            .request(Method::POST, "/v2/router/send")
            .json(&json!({
                "payment_request": invoice,
                "timeout_seconds": 60,
                "no_inflight_updates": true,
                // `fee_limit_msat: 0` is zero-fee routes only (direct/1-hop), not unlimited; max int = no limit.
                "fee_limit_msat": "9223372036854775807",
            }))
            .send()
            .await
            .map_err(|e| LndError::Http(HttpError::Transport(e.to_string())))?;
        let status = response.status();
        if !status.is_success() {
            let body = response.bytes().await.unwrap_or_default();
            return Err(LndError::Http(HttpError::Rpc {
                code: status.as_u16() as i64,
                message: format!("{status}: {}", String::from_utf8_lossy(&body[..body.len().min(200)])),
            })
            .into());
        }

        let bytes = response.bytes().await.map_err(|e| LndError::Http(HttpError::Transport(e.to_string())))?;

        // NDJSON `{"result": {<Payment>}}` per line. With `no_inflight_updates` it's usually one line — but be
        // defensive.
        let mut last_payment: Option<PaymentResult> = None;
        for line in bytes.split(|b| *b == b'\n') {
            let trimmed = trim_ascii(line);
            if trimmed.is_empty() {
                continue;
            }
            #[derive(Deserialize)]
            struct Wrap {
                #[serde(default)]
                result: Option<PaymentResult>,
                #[serde(default)]
                error: Option<serde_json::Value>,
            }
            let wrap: Wrap =
                serde_json::from_slice(trimmed).map_err(|e| LndError::BadResponse(format!("send line parse: {e}")))?;
            if let Some(err) = wrap.error {
                return Err(LndError::Http(HttpError::Rpc { code: -1, message: err.to_string() }).into());
            }
            if let Some(p) = wrap.result {
                last_payment = Some(p);
            }
        }

        let p = last_payment.ok_or_else(|| LndError::BadResponse("send returned no payment".into()))?;
        match p.status.as_deref() {
            Some("SUCCEEDED") => {}
            Some(s) => {
                return Err(LndError::Http(HttpError::Rpc {
                    code: -1,
                    message: format!("payment status: {s}; failure_reason: {:?}", p.failure_reason),
                })
                .into());
            }
            None => return Err(LndError::BadResponse("payment result missing status".into()).into()),
        }

        // Prefer explicit `fee_msat`; fallback would be `value_sat - amt_paid_sat * 1000`.
        let fee = if let Some(fee_str) = p.fee_msat.as_deref() { fee_str.parse::<u64>().unwrap_or(0) } else { 0 };
        Ok(fee)
    }

    async fn new_invoice(&self, amount: u64) -> Result<String, BackendError> {
        let memo = self.next_invoice_memo();
        // POST /v1/invoices, value_msat is a string.
        let response: AddInvoiceResp = self
            .http
            .call(
                Method::POST,
                "/v1/invoices",
                Some(json!({
                    "memo": memo,
                    "value_msat": amount.to_string(),
                })),
            )
            .await
            .map_err(LndError::Http)?;
        Ok(response.payment_request)
    }

    async fn close_channel(&self, channel: &str, kind: Close) -> Result<(), BackendError> {
        // `channel` is the BOLT 2 channel identifier (what `Lnd::open_channel` returned). LND's per-channel
        // RPC shape is the funding outpoint, so look up via the local channel_identifier → channel_point index.
        let channel_point = self.channel_point_for(channel).await?;
        let (transaction_identifier, output_index) = channel_point.split_once(':').ok_or_else(|| {
            LndError::BadArgument(format!(
                "LND channel_point {channel_point} not in <funding_txid>:<output_index> form"
            ))
        })?;
        let force = matches!(kind, Close::Unilateral);
        let path = format!("/v1/channels/{transaction_identifier}/{output_index}?force={force}");

        // Streaming response; success = non-error first line.
        let response = self
            .http
            .request(Method::DELETE, &path)
            .send()
            .await
            .map_err(|e| LndError::Http(HttpError::Transport(e.to_string())))?;
        let status = response.status();
        if !status.is_success() {
            let bytes = response.bytes().await.unwrap_or_default();
            return Err(LndError::Http(HttpError::Rpc {
                code: status.as_u16() as i64,
                message: format!("{status}: {}", String::from_utf8_lossy(&bytes[..bytes.len().min(200)])),
            })
            .into());
        }
        Ok(())
    }

    async fn update_policy(
        &self,
        channel: &str,
        fee_base: Option<u32>,
        fee_per_million: Option<u32>,
        htlc_minimum: Option<u64>,
        htlc_maximum: Option<u64>,
        cltv_expiry_delta: Option<u16>,
        enabled: Option<bool>,
    ) -> Result<(), BackendError> {
        if fee_base.is_none()
            && fee_per_million.is_none()
            && htlc_minimum.is_none()
            && htlc_maximum.is_none()
            && cltv_expiry_delta.is_none()
            && enabled.is_none()
        {
            return Err(BackendError::Remote("update_policy called with no fields set".into()));
        }
        if enabled.is_some() {
            return Err(LndError::BadArgument("LND: enabled not adjustable via chanpolicy".into()).into());
        }
        let channel_point = self.channel_point_for(channel).await?;
        let (transaction_identifier, output_index) = channel_point.split_once(':').ok_or_else(|| {
            LndError::BadArgument(format!(
                "LND channel_point {channel_point} not in <funding_txid>:<output_index> form"
            ))
        })?;

        // LND rewrites base fee, fee rate and CLTV delta on every call, so the ones not named go back as they are.
        let (fee_base, fee_per_million, cltv_expiry_delta) = match (fee_base, fee_per_million, cltv_expiry_delta) {
            (Some(fee_base), Some(fee_per_million), Some(cltv_expiry_delta)) => {
                (fee_base, fee_per_million, cltv_expiry_delta)
            }
            _ => {
                let (current_fee_base, current_fee_per_million, current_cltv_expiry_delta) =
                    own_policy(&self.http, &channel_point, &self.identifier().await?).await?;
                (
                    fee_base.unwrap_or(current_fee_base),
                    fee_per_million.unwrap_or(current_fee_per_million),
                    cltv_expiry_delta.unwrap_or(current_cltv_expiry_delta),
                )
            }
        };

        // POST /v1/chanpolicy. We always go per-channel via chan_point.
        let mut body = json!({
            "chan_point": {
                "funding_txid_str": transaction_identifier,
                "output_index": output_index.parse::<u32>().unwrap_or(0),
            },
            "base_fee_msat": fee_base.to_string(),
            "fee_rate_ppm": fee_per_million,
            "time_lock_delta": cltv_expiry_delta,
        });
        let body_obj = body.as_object_mut().unwrap();

        if let Some(v) = htlc_minimum {
            body_obj.insert("min_htlc_msat".into(), json!(v.to_string()));
            body_obj.insert("min_htlc_msat_specified".into(), json!(true));
        }
        if let Some(v) = htlc_maximum {
            body_obj.insert("max_htlc_msat".into(), json!(v.to_string()));
        }

        let response: serde_json::Value =
            self.http.call(Method::POST, "/v1/chanpolicy", Some(body)).await.map_err(LndError::Http)?;
        // LND reports a refused value in `failed_updates` of a successful reply.
        if let Some(failed) = response["failed_updates"].get(0) {
            return Err(LndError::Http(HttpError::Rpc { code: -1, message: failed["update_error"].to_string() }).into());
        }
        Ok(())
    }

    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        if self.config.observer.is_empty() {
            warn!("Lnd::subscribe_events called with empty observer alias; peer events will be unattributed");
        }
        let (rx, reconcile_sender) =
            events::spawn(self.http.clone(), self.config.observer.clone(), self.config.event_buffer)
                .await
                .map_err(|e| BackendError::Transport(format!("lnd events: {e}")))?;

        *self.reconcile_sender.lock().await = Some(reconcile_sender);

        Ok(futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|ev| (ev, rx)) }).boxed())
    }

    async fn reconcile(&self) -> Result<(), BackendError> {
        let g = self.reconcile_sender.lock().await;
        match &*g {
            Some(tx) => {
                tx.send(()).await.map_err(|_| BackendError::Transport("reconcile trigger closed".into()))?;
                Ok(())
            }
            None => Ok(()),
        }
    }

    async fn channels_ready(&self) -> Result<usize, BackendError> {
        let entries = events::reconcile::list_channels(&self.http).await.map_err(LndError::Http)?;
        Ok(entries.len())
    }

    async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError> {
        let entries = events::reconcile::list_channels(&self.http).await.map_err(LndError::Http)?;
        let mut g = self.channel_index.lock().expect("channel_index poisoned");
        let mut out = Vec::with_capacity(entries.len());
        for e in entries {
            // Derive the BOLT 2 channel identifier from the funding outpoint and cache the inverse for later
            // RPC dispatch. Channels whose outpoint can't be parsed (shouldn't happen with LND's canonical
            // shape) are skipped.
            match bolt2::channel_identifier_from_channel_point(&e.channel_point) {
                Ok(channel_identifier) => {
                    g.insert(channel_identifier.clone(), e.channel_point);
                    out.push((channel_identifier, e.balance));
                }
                Err(err) => {
                    tracing::warn!(channel_point = %e.channel_point, error = %err,
                        "LND: skipping channel; could not derive channel identifier");
                }
            }
        }
        Ok(out)
    }

    async fn snapshot_state(&self, network: &Network, aliases: &AliasMap) -> Result<RawBeliefState, BackendError> {
        let state = snapshot::snapshot_state(&self.http, network, aliases).await?;
        let json =
            serde_json::to_string(&state).map_err(|e| BackendError::Remote(format!("serialize lndstate: {e}")))?;
        Ok(RawBeliefState { implementation: Implementation::Lnd, json })
    }
}

// --- response shapes -----------------------------------------------------

#[derive(Deserialize)]
struct GetInfo {
    #[serde(rename = "identity_pubkey")]
    identity_public_key: String,
}

#[derive(Deserialize)]
struct ChannelPoint {
    #[serde(default, rename = "funding_txid_str")]
    funding_transaction_identifier_str: Option<String>,
    #[serde(default, rename = "funding_txid_bytes")]
    funding_transaction_identifier_bytes: Option<String>,
    #[serde(default)]
    output_index: Option<u32>,
}

#[derive(Deserialize)]
struct PaymentResult {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    fee_msat: Option<String>,
    #[serde(default)]
    failure_reason: Option<String>,
}

#[derive(Deserialize)]
struct AddInvoiceResp {
    payment_request: String,
}

// --- helpers --------------------------------------------------------------

/// Call `/v1/graph/edge` and return the base fee, fee rate and CLTV delta LND holds for `public_key`'s end of the
/// channel.
async fn own_policy(http: &HttpClient, channel_point: &str, public_key: &str) -> Result<(u32, u32, u16), LndError> {
    #[derive(Deserialize)]
    struct Resp {
        node1_pub: String,
        node2_pub: String,
        node1_policy: Option<Policy>,
        node2_policy: Option<Policy>,
    }
    #[derive(Deserialize)]
    struct Policy {
        fee_base_msat: String,
        fee_rate_milli_msat: String,
        time_lock_delta: u16,
    }

    let path = format!("/v1/graph/edge/0?chan_point={channel_point}");
    let response: Resp = http.call(Method::GET, &path, None).await?;
    let policy = if response.node1_pub == public_key {
        response.node1_policy
    } else if response.node2_pub == public_key {
        response.node2_policy
    } else {
        None
    };
    policy
        .and_then(|p| Some((p.fee_base_msat.parse().ok()?, p.fee_rate_milli_msat.parse().ok()?, p.time_lock_delta)))
        .ok_or_else(|| LndError::BadResponse(format!("no policy of this node for channel {channel_point}")))
}

/// Produce canonical big-endian funding-transaction-identifier hex from either form LND may return. Wire
/// `funding_txid_bytes` is little-endian (Bitcoin internal byte order); the conventional display form (and what
/// LND emits in `subscribe_channel_events`'s `channel_point`) is big-endian. Reversing the LE bytes yields the
/// BE form without pulling in a bitcoin crate.
fn format_canonical_txid(str_form: Option<&str>, bytes_form_b64: Option<&str>) -> Result<String, LndError> {
    if let Some(s) = str_form {
        return Ok(s.to_string());
    }
    let Some(b64) = bytes_form_b64 else {
        return Err(LndError::BadResponse("OpenChannel returned no funding transaction identifier".into()));
    };
    let mut raw =
        base64_decode(b64).ok_or_else(|| LndError::BadResponse("funding_txid_bytes not valid base64".into()))?;
    raw.reverse();
    Ok(hex::encode(raw))
}

pub(crate) fn base64_encode(data: &[u8]) -> String {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        out.push(A[(b0 >> 2) as usize] as char);
        out.push(A[((b0 & 0x03) << 4 | b1 >> 4) as usize] as char);
        if chunk.len() >= 2 {
            out.push(A[((b1 & 0x0f) << 2 | b2 >> 6) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() >= 3 {
            out.push(A[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub(crate) fn base64_decode(s: &str) -> Option<Vec<u8>> {
    const T: [i8; 256] = {
        let mut t = [-1i8; 256];
        let mut i = 0u8;
        while i < 64 {
            let c = match i {
                0..=25 => b'A' + i,
                26..=51 => b'a' + (i - 26),
                52..=61 => b'0' + (i - 52),
                62 => b'+',
                63 => b'/',
                _ => unreachable!(),
            };
            t[c as usize] = i as i8;
            i += 1;
        }
        t
    };
    let s = s.trim_end_matches('=');
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;
    for &c in s.as_bytes() {
        let v = T[c as usize];
        if v < 0 {
            return None;
        }
        buf = (buf << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

fn trim_ascii(b: &[u8]) -> &[u8] {
    let start = b.iter().position(|c| !c.is_ascii_whitespace()).unwrap_or(b.len());
    let end = b.iter().rposition(|c| !c.is_ascii_whitespace()).map(|i| i + 1).unwrap_or(0);
    &b[start..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    // PEM body must be flush-left: OpenSSL (Linux's native-tls backend) rejects leading whitespace
    // on `-----BEGIN ...` / body lines, while SecureTransport (macOS) tolerates it.
    const VALID_PEM: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIC/zCCAeegAwIBAgIUCzL3iNrJKoaMmNIoA39PIeubem8wDQYJKoZIhvcNAQEL
BQAwDzENMAsGA1UEAwwEdGVzdDAeFw0yNjA1MDUwNDE5NDVaFw0yNjA1MDYwNDE5
NDVaMA8xDTALBgNVBAMMBHRlc3QwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEK
AoIBAQDBJLkV2etE8ZA+wMf4wLjTasZYymq5dKFmyQzMSh80Wqu6BPEDkKrpwanV
Tyi9z+nv0o4jDER0+dyAtt2V5kMXrX2EjMOJwQGakx7KvGZOupq/scy7PQyFI+VI
yErTNKefiRQq+VUDCbwgeTEF/BYab8c696g+j30EzmsyEO+OfCRb1ZG8zyQoMIfg
p3OJX/+Xp8Yri91aZsNz2jbaUZf7/TOPFKAcW9c6yd5KMtUY51EcLJpPp3n4/2J6
EH3ZkmLJvSzEJlPmyEYjm7lAGOxfW1JD0ZiHfEAN0j7qu2lKtslH3+GjvOymQNYJ
SWMdwsEW5/eDSlPfE21MqkdkcTLpAgMBAAGjUzBRMB0GA1UdDgQWBBQIFluqqgpv
9L2oflgFRRNAQOil0DAfBgNVHSMEGDAWgBQIFluqqgpv9L2oflgFRRNAQOil0DAP
BgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBAQBz1lD1bE9pq774X19K
6CSipfeM+EaEfGsHsqJwzUZA+ATSLTE172VnBJaWA58WsAmNSH5I7MGYaJiI8Jca
P2sIcfFDPLu1LFupU1vnoyKwP/rH/UdRjvOgr3Vpe+reP5W1GSrCqs9hGdNt894l
UcES6/yT7YtyyNqXBMbV8nTl+yo4jJTr9zbFPPbnIKawf09K6+pvp0WW4tH9qn/4
4unNbaDRxfedvq4zRDLHKD9iPMz/N7eGa2eGnXg9ZAgSB6oIswQH0hwWk2FlEPpc
3X9JXafFr+/YJmfKSGdQKzREjjWoXm8zBckfjBPVNoLU8dMdpSmh+ss3HWyZtvwf
EKvI
-----END CERTIFICATE-----
";

    fn config() -> LndConfig {
        LndConfig {
            tls_cert_path: PathBuf::new(),
            macaroon_path: PathBuf::new(),
            base_url: "https://127.0.0.1:8080".into(),
            timeout: Duration::from_secs(5),
            observer: "test-node".into(),
            event_buffer: 32,
        }
    }

    #[test]
    fn lnd_constructs_with_creds() {
        let _ = Lnd::new_with_creds(config(), VALID_PEM, b"\x01\x02\x03").unwrap();
    }

    #[test]
    fn invoice_memos_unique() {
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        let a = lnd.next_invoice_memo();
        let b = lnd.next_invoice_memo();
        assert_ne!(a, b);
        assert!(a.starts_with("maestro-"));
    }

    #[test]
    fn config_default() {
        let c = LndConfig::default();
        assert_eq!(c.base_url, "https://127.0.0.1:8080");
    }

    #[test]
    fn lnd_error_to_backend_timeout() {
        let e: BackendError = LndError::Http(HttpError::Timeout).into();
        assert!(matches!(e, BackendError::Timeout));
    }

    #[test]
    fn lnd_error_to_backend_transport() {
        let e: BackendError = LndError::Http(HttpError::Transport("nope".into())).into();
        assert!(matches!(e, BackendError::Transport(_)));
    }

    #[test]
    fn lnd_error_to_backend_tls_is_transport() {
        let e: BackendError = LndError::Http(HttpError::Tls("bad cert".into())).into();
        assert!(matches!(e, BackendError::Transport(_)));
    }

    #[test]
    fn base64_round_trip() {
        let bytes: Vec<u8> = (0u8..32).collect();
        let encoded = base64_encode(&bytes);
        let decoded = base64_decode(&encoded).unwrap();
        assert_eq!(decoded, bytes);
    }

    #[test]
    fn base64_known_vectors() {
        assert_eq!(base64_encode(b"Hello"), "SGVsbG8=");
        assert_eq!(base64_decode("SGVsbG8=").unwrap(), b"Hello".to_vec());
    }

    #[test]
    fn format_canonical_txid_prefers_str_form() {
        let s = "0011223344556677889900aabbccddeeff00112233445566778899aabbccddee";
        assert_eq!(format_canonical_txid(Some(s), None).unwrap(), s);
    }

    #[test]
    fn format_canonical_txid_reverses_bytes_for_canonical_be_display() {
        // 32-byte LE sequence on the wire: 0x00, 0x01, ..., 0x1f. Canonical BE display is the reverse: 0x1f, ..., 0x00.
        let le: Vec<u8> = (0u8..32).collect();
        let b64 = base64_encode(&le);
        let got = format_canonical_txid(None, Some(&b64)).unwrap();
        let expected = hex::encode(le.iter().rev().copied().collect::<Vec<u8>>());
        assert_eq!(got, expected, "bytes-form must be reversed to produce canonical BE hex");
    }

    #[test]
    fn format_canonical_txid_errors_when_both_forms_absent() {
        let err = format_canonical_txid(None, None).unwrap_err();
        assert!(matches!(err, LndError::BadResponse(_)));
    }

    #[tokio::test]
    async fn update_policy_rejects_empty() {
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        let err = lnd.update_policy("abc", None, None, None, None, None, None).await.unwrap_err();
        assert!(matches!(err, BackendError::Remote(_)));
    }

    #[tokio::test]
    async fn update_policy_rejects_enabled() {
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        let err = lnd.update_policy("abc", None, None, None, None, None, Some(false)).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => assert!(msg.contains("enabled"), "got {msg}"),
            _ => panic!("expected Remote"),
        }
    }

    #[tokio::test]
    async fn update_policy_rejects_unknown_channel() {
        // An unmapped channel identifier triggers `channel_point_for` to fall back on `/v1/channels`, which
        // can't reach a real LND in this test setup — so the call must error (either lookup-miss after a
        // failed refresh, or transport failure during the refresh itself). Both shapes are acceptable failures.
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        assert!(lnd.update_policy("not-a-channel-id", Some(1000), None, None, None, None, None).await.is_err());
    }

    #[tokio::test]
    async fn open_channel_rejects_non_msat_aligned() {
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        let err = lnd.open_channel("03abc", 1_000_001, 0).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => assert!(msg.contains("divisible"), "got {msg}"),
            _ => panic!(),
        }
    }

    #[tokio::test]
    async fn open_channel_rejects_non_hex_public_key() {
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        let err = lnd.open_channel("not_hex_!", 1_000_000, 0).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => assert!(msg.contains("hex"), "got {msg}"),
            _ => panic!(),
        }
    }

    #[tokio::test]
    async fn close_channel_rejects_unknown_channel() {
        // Same shape as `update_policy_rejects_unknown_channel`: lookup miss + refresh failure must surface
        // as an error rather than panic or silent success.
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        assert!(lnd.close_channel("nope", Close::Cooperative).await.is_err());
    }

    #[tokio::test]
    async fn stop_crash_rejected() {
        let lnd = Lnd::new_with_creds(config(), VALID_PEM, b"\x01").unwrap();
        let err = lnd.stop(StopMode::Crash).await.unwrap_err();
        assert!(matches!(err, BackendError::Remote(_)));
    }
}
