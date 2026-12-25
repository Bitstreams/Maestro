//! Core Lightning node backend over CLNRest (plain HTTP).
//!
//! Spec divergence: `update_policy` covers `feebase/feeppm/htlcmin/htlcmax` only. `cltv_expiry_delta` (node-wide in
//! CLN) and `enabled` (gossip-level) produce `BackendError::Remote` when `Some` rather than a silent drop.

mod events;

/// Integration-test only. Not stable; don't depend on this externally.
#[doc(hidden)]
pub mod events_for_test {
    pub use crate::events::spawn;
}

mod http;
mod snapshot;
pub use snapshot::{ClnEdge, ClnState, beliefs_from_state, snapshot_state};

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use maestro_backend::{AliasMap, BackendError, NodeBackend, RawBeliefState};
use maestro_types::{Close, Implementation, Network, NetworkEvent, StopMode};
use serde::Deserialize;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::sync::OnceCell;
use tracing::warn;

pub use http::{HttpClient, HttpError};

#[derive(Debug, Clone)]
pub struct ClnConfig {
    /// CLNRest rune covering: getinfo, connect, fundchannel, xpay, invoice, close, setchannel. Easiest: unrestricted
    /// from `lightning-cli createrune`.
    pub rune: String,
    /// e.g. `http://localhost:3010`. Container needs `clnrest-protocol=http`.
    pub base_url: String,
    /// Per-call deadline. Default 30s.
    pub timeout: Duration,
    /// Local node's alias, surfaced as `observer` on peering events. Empty default leaves resolution to the engine
    /// layer.
    pub observer: String,
    /// `subscribe_events` mpsc buffer. Slow consumers backpressure into the ws loop and can trip the watchdog — tune
    /// higher for bursty workloads.
    pub event_buffer: usize,
}

impl Default for ClnConfig {
    fn default() -> Self {
        Self {
            rune: String::new(),
            base_url: "http://127.0.0.1:3010".into(),
            timeout: Duration::from_secs(30),
            observer: String::new(),
            event_buffer: 256,
        }
    }
}

#[derive(Debug, Error)]
pub enum ClnError {
    #[error(transparent)]
    Http(#[from] HttpError),
    #[error("invalid response from clnrest: {0}")]
    BadResponse(String),
    #[error("invalid argument: {0}")]
    BadArgument(String),
    #[error("policy field unsupported by CLN setchannel: {0}")]
    UnsupportedPolicyField(&'static str),
}

impl From<ClnError> for BackendError {
    fn from(e: ClnError) -> Self {
        match e {
            ClnError::Http(HttpError::Transport(msg)) => BackendError::Transport(msg),
            ClnError::Http(HttpError::Rpc { message, .. }) => BackendError::Remote(message),
            ClnError::Http(HttpError::Decode(msg)) => BackendError::Remote(msg),
            ClnError::Http(HttpError::Timeout) => BackendError::Timeout,
            ClnError::BadResponse(msg) => BackendError::Remote(msg),
            ClnError::BadArgument(msg) => BackendError::Remote(msg),
            ClnError::UnsupportedPolicyField(f) => {
                BackendError::Remote(format!("CLN: {f} not adjustable per channel via setchannel"))
            }
        }
    }
}

pub struct Cln {
    config: ClnConfig,
    http: HttpClient,
    node_identifier: OnceCell<String>,
    /// Invoice labels must be unique per node. Counter + start time also dodges collisions across reconnects.
    invoice_counter: AtomicU64,
    started_at_milliseconds: u128,
    /// Set on first `subscribe_events`; `reconcile()` no-ops while `None`.
    reconcile_sender: tokio::sync::Mutex<Option<tokio::sync::mpsc::Sender<()>>>,
}

impl Cln {
    pub fn new(config: ClnConfig) -> Result<Self, ClnError> {
        let http = HttpClient::new(&config.base_url, config.rune.clone(), config.timeout)?;
        let started_at_milliseconds = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0);
        Ok(Self {
            config,
            http,
            node_identifier: OnceCell::new(),
            invoice_counter: AtomicU64::new(0),
            started_at_milliseconds,
            reconcile_sender: tokio::sync::Mutex::new(None),
        })
    }

    /// For tests and direct inspection.
    pub fn http(&self) -> &HttpClient {
        &self.http
    }

    pub fn config(&self) -> &ClnConfig {
        &self.config
    }

    fn next_invoice_label(&self) -> String {
        let n = self.invoice_counter.fetch_add(1, Ordering::Relaxed);
        format!("maestro-{}-{}", self.started_at_milliseconds, n)
    }
}

#[async_trait]
impl NodeBackend for Cln {
    async fn stop(&self, mode: StopMode) -> Result<(), BackendError> {
        match mode {
            StopMode::Graceful => {
                // CLN exposes a `stop` RPC that performs a graceful shutdown. It returns "Shutdown complete" as a
                // string, then closes the connection — both 200 with body and a transport error are acceptable
                // post-conditions, so we do not fail on transport.
                match self.http.call::<serde_json::Value>("stop", json!({})).await {
                    Ok(_) => Ok(()),
                    Err(HttpError::Transport(_)) => Ok(()),
                    Err(e) => Err(ClnError::Http(e).into()),
                }
            }
            StopMode::Crash => {
                // No clnrest verb self-SIGKILLs. Container layer's job — fail loud rather than pretend success.
                Err(BackendError::Remote("CLN: StopMode::Crash must be performed by container layer (SIGKILL)".into()))
            }
        }
    }

    async fn identifier(&self) -> Result<String, BackendError> {
        let identifier = self
            .node_identifier
            .get_or_try_init(|| async {
                let info: GetInfo = self.http.call("getinfo", json!({})).await.map_err(ClnError::Http)?;
                Ok::<_, ClnError>(info.identifier)
            })
            .await
            .map_err(BackendError::from)?;
        Ok(identifier.clone())
    }

    async fn new_address(&self) -> Result<String, BackendError> {
        // bech32 (segwit) — channel funding is segwit-only.
        #[derive(serde::Deserialize)]
        struct NewAddr {
            bech32: String,
        }
        let response: NewAddr = self.http.call("newaddr", json!({})).await.map_err(ClnError::Http)?;
        Ok(response.bech32)
    }

    async fn wallet_balance(&self) -> Result<u64, BackendError> {
        // Sum confirmed, non-reserved outputs from `listfunds`. Reserved outputs back a pending channel open — already
        // spoken for.
        //
        // `amount_msat`: string `"123msat"` (old CLN) or JSON int (24.x+); `AmountMsat` takes either.
        #[derive(serde::Deserialize)]
        struct ListFunds {
            #[serde(default)]
            outputs: Vec<FundOutput>,
        }
        #[derive(serde::Deserialize)]
        struct FundOutput {
            #[serde(default)]
            status: String,
            #[serde(default)]
            reserved: bool,
            #[serde(default)]
            amount_msat: Option<AmountMsat>,
        }
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum AmountMsat {
            Int(u64),
            Str(String),
        }
        impl AmountMsat {
            fn to_msat(&self) -> u64 {
                match self {
                    AmountMsat::Int(n) => *n,
                    AmountMsat::Str(s) => s.trim_end_matches("msat").parse().unwrap_or(0),
                }
            }
        }
        let response: ListFunds = self.http.call("listfunds", json!({})).await.map_err(ClnError::Http)?;
        let total = response
            .outputs
            .iter()
            .filter(|o| o.status == "confirmed" && !o.reserved)
            .filter_map(|o| o.amount_msat.as_ref().map(AmountMsat::to_msat))
            .fold(0u64, u64::saturating_add);
        Ok(total)
    }

    async fn connect_peer(&self, peer: &str, addr: &str) -> Result<(), BackendError> {
        // Accepts "host:port" or bare "host" (default 9735). IPv6 must be bracketed `[::1]:9735` — brackets stripped
        // before forwarding.
        let (host, port) = parse_host_port(addr).map_err(ClnError::BadArgument)?;
        let _: serde_json::Value = self
            .http
            .call(
                "connect",
                json!({
                    "id": peer,
                    "host": host,
                    "port": port,
                }),
            )
            .await
            .map_err(ClnError::Http)?;
        Ok(())
    }

    async fn open_channel(&self, peer: &str, capacity: u64, push: u64) -> Result<String, BackendError> {
        // Channels are sat-granular at funding; reject non-multiples of 1000 msat rather than silently round.
        if !capacity.is_multiple_of(1000) {
            return Err(ClnError::BadArgument(format!(
                "channel capacity {capacity} msat is not divisible by 1000 (sat-granular at funding)"
            ))
            .into());
        }
        if push > capacity {
            return Err(ClnError::BadArgument(format!("push {push} exceeds capacity {capacity}")).into());
        }
        let amount_str = format!("{}msat", capacity);
        // `minconf: 0` lets us spend unconfirmed change from the previous fundchannel. Without it, back-to-back opens
        // off one UTXO fail because CLN's default minconf=1 won't touch the change output.
        let mut body = json!({
            "id": peer,
            "amount": amount_str,
            "minconf": 0,
        });
        if push > 0 {
            // `push_msat` is CLN's RPC field name; we send msat as a `"<n>msat"` string.
            body.as_object_mut().unwrap().insert("push_msat".into(), json!(format!("{}msat", push)));
        }
        // Retry the transient `funding failed due to internal error` (a stale funding handshake) to a deadline. See SPEC §10.3.
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        let mut delay = Duration::from_millis(500);
        let response: FundChannel = loop {
            match self.http.call("fundchannel", body.clone()).await {
                Ok(r) => break r,
                Err(e) => {
                    let transient = matches!(&e, HttpError::Rpc { message, .. } if message.contains("funding failed due to internal error"));
                    if transient && std::time::Instant::now() < deadline {
                        tokio::time::sleep(delay).await;
                        delay = (delay * 2).min(Duration::from_secs(5));
                    } else {
                        return Err(ClnError::Http(e).into());
                    }
                }
            }
        };
        Ok(response.channel_identifier)
    }

    async fn pay_invoice(&self, invoice: &str) -> Result<u64, BackendError> {
        // xpay (not `pay`/`renepay`) reports each attempt's outcome back to askrene, so it's the only command
        // that populates the learned-liquidity layer our belief snapshot reads. See SPEC §9.4.
        // It returns only on full success — failure surfaces as an RPC error — and carries no `status` field.
        let response: XpayResult =
            self.http.call("xpay", json!({ "invstring": invoice })).await.map_err(ClnError::Http)?;
        let fees = response.amount_sent_msat.checked_sub(response.amount_msat).ok_or_else(|| {
            ClnError::BadResponse("xpay: amount_sent_msat < amount_msat (impossible per spec)".into())
        })?;
        Ok(fees)
    }

    async fn new_invoice(&self, amount: u64) -> Result<String, BackendError> {
        let label = self.next_invoice_label();
        let response: InvoiceResult = self
            .http
            .call(
                "invoice",
                json!({
                    "amount_msat": amount,
                    "label": label,
                    "description": "maestro experiment payment",
                }),
            )
            .await
            .map_err(ClnError::Http)?;
        Ok(response.bolt11)
    }

    async fn close_channel(&self, channel: &str, kind: Close) -> Result<(), BackendError> {
        // Unilateral: 1s mutual-close grace then force on-chain (CLN has no "force-now" verb).
        let params = match kind {
            Close::Cooperative => json!({ "id": channel }),
            Close::Unilateral => json!({ "id": channel, "unilateraltimeout": 1 }),
        };
        let _: serde_json::Value = self.http.call("close", params).await.map_err(ClnError::Http)?;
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
        if cltv_expiry_delta.is_some() {
            return Err(ClnError::UnsupportedPolicyField("cltv_expiry_delta").into());
        }
        if enabled.is_some() {
            return Err(ClnError::UnsupportedPolicyField("enabled").into());
        }
        if fee_base.is_none() && fee_per_million.is_none() && htlc_minimum.is_none() && htlc_maximum.is_none() {
            return Err(BackendError::Remote("update_policy called with no fields set".into()));
        }

        let mut params = serde_json::Map::new();
        params.insert("id".into(), json!(channel));
        if let Some(v) = fee_base {
            params.insert("feebase".into(), json!(v));
        }
        if let Some(v) = fee_per_million {
            params.insert("feeppm".into(), json!(v));
        }
        if let Some(v) = htlc_minimum {
            params.insert("htlcmin".into(), json!(v));
        }
        if let Some(v) = htlc_maximum {
            params.insert("htlcmax".into(), json!(v));
        }
        let response: serde_json::Value =
            self.http.call("setchannel", serde_json::Value::Object(params)).await.map_err(ClnError::Http)?;
        // CLN moves an HTLC limit it will not take to its own bound and says so in a warning of a successful reply.
        let set = &response["channels"][0];
        if let Some(warning) = set.get("warning_htlcmin_too_low").or(set.get("warning_htlcmax_too_high")) {
            return Err(ClnError::Http(HttpError::Rpc { code: -1, message: warning.to_string() }).into());
        }
        Ok(())
    }

    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        // Socket.IO subscriber drains CLNRest notifications into an mpsc; see `crate::events`.
        if self.config.observer.is_empty() {
            warn!("Cln::subscribe_events called with empty observer alias; peer events will be unattributed");
        }

        let (rx, reconcile_sender) = events::spawn(
            &self.config.base_url,
            &self.config.rune,
            self.config.observer.clone(),
            self.config.event_buffer,
            self.http.clone(),
        )
        .await
        .map_err(|e| BackendError::Transport(format!("clnrest events: {e}")))?;

        // Replacing an existing trigger drops the prior one; old subscriber task exits when its tx is gone.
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
        let n = events::transport::count_normal_channels(&self.http).await.map_err(ClnError::Http)?;
        Ok(n)
    }

    async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError> {
        let entries = events::transport::list_peer_channels(&self.http).await.map_err(ClnError::Http)?;
        Ok(entries.into_iter().map(|e| (e.channel_id, e.balance)).collect())
    }

    async fn snapshot_state(&self, network: &Network, aliases: &AliasMap) -> Result<RawBeliefState, BackendError> {
        let state = snapshot::snapshot_state(&self.http, network, aliases).await?;
        let json =
            serde_json::to_string(&state).map_err(|e| BackendError::Remote(format!("serialize clnstate: {e}")))?;
        Ok(RawBeliefState { implementation: Implementation::Cln, json })
    }
}

// --- response shapes ------------------------------------------------------

#[derive(Deserialize)]
struct GetInfo {
    #[serde(rename = "id")]
    identifier: String,
}

#[derive(Deserialize)]
struct FundChannel {
    #[serde(rename = "channel_id")]
    channel_identifier: String,
}

// xpay returns only on full success (failure is an RPC error), so there's no `status` to check; we read the
// delivered/sent amounts to derive the fee. Extra fields (preimage, parts) are ignored.
#[derive(Deserialize)]
struct XpayResult {
    amount_msat: u64,
    amount_sent_msat: u64,
}

#[derive(Deserialize)]
struct InvoiceResult {
    bolt11: String,
}

// --- helpers --------------------------------------------------------------

/// Parse an "addr" string into (host, port). Accepts:
///  - `host:port`
///  - `host` (defaults to BOLT-conventional 9735)
///  - `[v6:literal]:port`
///  - `[v6:literal]` (defaults to 9735)
fn parse_host_port(addr: &str) -> Result<(String, u16), String> {
    const DEFAULT: u16 = 9735;
    let s = addr.trim();
    if s.is_empty() {
        return Err("addr is empty".into());
    }
    if let Some(rest) = s.strip_prefix('[') {
        // bracketed IPv6
        let close = rest.find(']').ok_or_else(|| format!("malformed bracketed addr: {addr}"))?;
        let host = &rest[..close];
        let after = &rest[close + 1..];
        let port = if after.is_empty() {
            DEFAULT
        } else {
            let p = after.strip_prefix(':').ok_or_else(|| format!("expected ':<port>' after ']' in {addr}"))?;
            p.parse::<u16>().map_err(|e| format!("bad port in {addr}: {e}"))?
        };
        return Ok((host.to_string(), port));
    }
    // hostname or v4. Split on the LAST colon to allow for unfortunate hostnames containing colons (rare but legal).
    if let Some((host, port_s)) = s.rsplit_once(':') {
        // Heuristic: if there's another colon, it's probably bare v6.
        if host.contains(':') {
            return Ok((s.to_string(), DEFAULT));
        }
        let port = port_s.parse::<u16>().map_err(|e| format!("bad port in {addr}: {e}"))?;
        Ok((host.to_string(), port))
    } else {
        Ok((s.to_string(), DEFAULT))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ClnConfig {
        ClnConfig {
            rune: "test-rune".into(),
            base_url: "http://127.0.0.1:3010".into(),
            timeout: Duration::from_secs(5),
            observer: "test-node".into(),
            event_buffer: 32,
        }
    }

    #[test]
    fn cln_constructs() {
        let _ = Cln::new(config()).unwrap();
    }

    #[test]
    fn invoice_labels_are_unique_and_well_formed() {
        let cln = Cln::new(config()).unwrap();
        let a = cln.next_invoice_label();
        let b = cln.next_invoice_label();
        assert_ne!(a, b);
        assert!(a.starts_with("maestro-"));
        // shape: "maestro-<millis>-<n>"
        assert_eq!(a.matches('-').count(), 2);
    }

    #[test]
    fn parse_host_port_default() {
        assert_eq!(parse_host_port("alice").unwrap(), ("alice".into(), 9735));
        assert_eq!(parse_host_port("10.0.0.1").unwrap(), ("10.0.0.1".into(), 9735));
    }

    #[test]
    fn parse_host_port_explicit() {
        assert_eq!(parse_host_port("alice:1234").unwrap(), ("alice".into(), 1234));
        assert_eq!(parse_host_port("10.0.0.1:9735").unwrap(), ("10.0.0.1".into(), 9735));
    }

    #[test]
    fn parse_host_port_v6_bracketed() {
        assert_eq!(parse_host_port("[::1]:1234").unwrap(), ("::1".into(), 1234));
        assert_eq!(parse_host_port("[::1]").unwrap(), ("::1".into(), 9735));
        assert_eq!(parse_host_port("[fe80::1234]:9735").unwrap(), ("fe80::1234".into(), 9735));
    }

    #[test]
    fn parse_host_port_v6_bare() {
        // bare v6 literal: multiple colons → treat as host with default port
        let (h, p) = parse_host_port("::1").unwrap();
        assert_eq!(h, "::1");
        assert_eq!(p, 9735);
    }

    #[test]
    fn parse_host_port_rejects_empty() {
        assert!(parse_host_port("").is_err());
        assert!(parse_host_port("   ").is_err());
    }

    #[test]
    fn parse_host_port_rejects_bad_port() {
        assert!(parse_host_port("alice:notaport").is_err());
        assert!(parse_host_port("alice:99999").is_err()); // > u16::MAX
        assert!(parse_host_port("[::1]:notaport").is_err());
    }

    #[test]
    fn parse_host_port_rejects_unclosed_bracket() {
        assert!(parse_host_port("[::1").is_err());
    }

    #[test]
    fn cln_error_to_backend_error_unsupported_field() {
        let e: BackendError = ClnError::UnsupportedPolicyField("cltv_expiry_delta").into();
        match e {
            BackendError::Remote(msg) => {
                assert!(msg.contains("cltv_expiry_delta"));
                assert!(msg.contains("CLN"));
            }
            _ => panic!("expected Remote"),
        }
    }

    #[test]
    fn cln_error_to_backend_error_timeout() {
        let e: BackendError = ClnError::Http(HttpError::Timeout).into();
        assert!(matches!(e, BackendError::Timeout));
    }

    #[test]
    fn cln_error_to_backend_error_transport() {
        let e: BackendError = ClnError::Http(HttpError::Transport("connection refused".into())).into();
        match e {
            BackendError::Transport(msg) => assert!(msg.contains("connection refused")),
            _ => panic!("expected Transport"),
        }
    }

    #[test]
    fn config_default_uses_localhost() {
        let c = ClnConfig::default();
        assert_eq!(c.base_url, "http://127.0.0.1:3010");
        assert_eq!(c.timeout, Duration::from_secs(30));
    }

    #[tokio::test]
    async fn update_policy_rejects_cltv_expiry_delta() {
        let cln = Cln::new(config()).unwrap();
        let err = cln.update_policy("123x1x1", None, None, None, None, Some(40), None).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => {
                assert!(msg.contains("cltv_expiry_delta"), "got {msg}");
            }
            _ => panic!("expected Remote"),
        }
    }

    #[tokio::test]
    async fn update_policy_rejects_enabled() {
        let cln = Cln::new(config()).unwrap();
        let err = cln.update_policy("123x1x1", None, None, None, None, None, Some(false)).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => assert!(msg.contains("enabled"), "got {msg}"),
            _ => panic!("expected Remote"),
        }
    }

    #[tokio::test]
    async fn update_policy_rejects_empty() {
        let cln = Cln::new(config()).unwrap();
        let err = cln.update_policy("123x1x1", None, None, None, None, None, None).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => assert!(msg.contains("no fields"), "got {msg}"),
            _ => panic!("expected Remote"),
        }
    }

    #[tokio::test]
    async fn open_channel_rejects_non_msat_aligned_capacity() {
        let cln = Cln::new(config()).unwrap();
        let err = cln.open_channel("03abc", 1_000_001, 0).await.unwrap_err();
        match err {
            BackendError::Remote(msg) => assert!(msg.contains("divisible"), "got {msg}"),
            _ => panic!("expected Remote, got {err:?}"),
        }
    }

    #[tokio::test]
    async fn subscribe_events_fails_when_no_server() {
        // Port 1 is reliably nothing; we expect a Transport error.
        let config = ClnConfig {
            rune: "test-rune".into(),
            base_url: "http://127.0.0.1:1".into(),
            timeout: Duration::from_secs(1),
            observer: "alice".into(),
            event_buffer: 16,
        };
        let cln = Cln::new(config).unwrap();
        match cln.subscribe_events().await {
            Err(BackendError::Transport(_)) => {}
            Err(other) => panic!("expected Transport error, got {other:?}"),
            Ok(_) => panic!("expected error, got Ok"),
        }
    }
}
