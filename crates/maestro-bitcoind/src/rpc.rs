//! Minimal JSON-RPC 1.0 client for Bitcoin Core. Wallet routing: `Some(wallet)` POSTs to `<url>/wallet/<wallet>`.
//! Cookie auth is read once at `new`; rotation on restart not handled.

use crate::BitcoindAuth;
use reqwest::Client;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::trace;

pub use crate::BitcoindAuth as RpcAuth;

// Generous: a mine/poll RPC can queue behind the post-mine sync storm. See SPEC §10.3.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);

/// `Rpc` = bitcoind's error envelope. `Transport` = anything below (DNS/TCP/TLS/HTTP). `Decode` = body didn't parse or
/// `result` mismatched the caller's `T`. `Timeout` = deadline.
#[derive(Debug, Clone, Error)]
pub enum RpcError {
    #[error("transport error: {0}")]
    Transport(String),
    #[error("rpc error {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("decode error: {0}")]
    Decode(String),
    #[error("rpc call timed out")]
    Timeout,
}

/// `Arc`-wrapped, shared connection pool. Cheap to clone, `Send + Sync`.
#[derive(Clone)]
pub struct RpcClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for RpcClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Omits password by design.
        f.debug_struct("RpcClient")
            .field("url", &self.inner.url)
            .field("wallet", &self.inner.wallet)
            .field("user", &self.inner.user)
            .finish()
    }
}

struct Inner {
    http: Client,
    url: String,
    wallet: Option<String>,
    user: String,
    password: String,
}

impl RpcClient {
    /// 30s per-call timeout.
    pub fn new(url: &str, auth: BitcoindAuth, wallet: Option<String>) -> Result<Self, RpcError> {
        Self::with_timeout(url, auth, wallet, DEFAULT_TIMEOUT)
    }

    /// Timeout covers the full request lifetime: connect + send + receive.
    pub fn with_timeout(
        url: &str,
        auth: BitcoindAuth,
        wallet: Option<String>,
        timeout: Duration,
    ) -> Result<Self, RpcError> {
        let (user, password) = resolve_auth(&auth)?;
        let url = url.trim_end_matches('/').to_string();
        let http = Client::builder().timeout(timeout).build().map_err(|e| RpcError::Transport(e.to_string()))?;
        Ok(Self { inner: Arc::new(Inner { http, url, wallet, user, password }) })
    }

    /// Fully-qualified endpoint (`<url>` or `<url>/wallet/<wallet>`).
    pub(crate) fn endpoint(&self) -> String {
        match &self.inner.wallet {
            Some(w) => format!("{}/wallet/{}", self.inner.url, w),
            None => self.inner.url.clone(),
        }
    }

    /// `params` is array (positional) or object (by-name) — bitcoind takes both. `T` deserializes the envelope's
    /// `result`; pass `Value` to stay untyped.
    pub async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T, RpcError> {
        let body = RpcRequest { jsonrpc: "1.0", identifier: "maestro", method, params };
        trace!(method, "rpc call");

        let response = self
            .inner
            .http
            .post(self.endpoint())
            .basic_auth(&self.inner.user, Some(&self.inner.password))
            .json(&body)
            .send()
            .await
            .map_err(map_reqwest_error)?;

        // RPC errors come back as HTTP 500 but with a usable error envelope — read body before classifying.
        let status = response.status();
        let bytes = response.bytes().await.map_err(map_reqwest_error)?;

        let envelope: RpcEnvelope = match serde_json::from_slice(&bytes) {
            Ok(e) => e,
            Err(e) => {
                let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
                return Err(RpcError::Decode(format!(
                    "http {status}: failed to parse rpc envelope: {e}; body prefix: {preview}"
                )));
            }
        };

        if let Some(err) = envelope.error {
            return Err(RpcError::Rpc { code: err.code, message: err.message });
        }

        let result =
            envelope.result.ok_or_else(|| RpcError::Decode("rpc envelope has neither result nor error".into()))?;
        serde_json::from_value(result).map_err(|e| RpcError::Decode(e.to_string()))
    }
}

fn map_reqwest_error(e: reqwest::Error) -> RpcError {
    if e.is_timeout() { RpcError::Timeout } else { RpcError::Transport(e.to_string()) }
}

#[derive(Serialize)]
struct RpcRequest<'a> {
    jsonrpc: &'a str,
    #[serde(rename = "id")]
    identifier: &'a str,
    method: &'a str,
    params: Value,
}

#[derive(Deserialize)]
struct RpcEnvelope {
    result: Option<Value>,
    error: Option<RpcErrorBody>,
}

#[derive(Deserialize)]
struct RpcErrorBody {
    code: i64,
    message: String,
}

fn resolve_auth(auth: &BitcoindAuth) -> Result<(String, String), RpcError> {
    match auth {
        BitcoindAuth::UserPass(u, p) => Ok((u.clone(), p.clone())),
        BitcoindAuth::Cookie(path) => read_cookie(path),
    }
}

fn read_cookie(path: &Path) -> Result<(String, String), RpcError> {
    let s =
        fs::read_to_string(path).map_err(|e| RpcError::Transport(format!("cookie file {}: {e}", path.display())))?;
    parse_cookie(&s).ok_or_else(|| RpcError::Transport(format!("cookie file {} malformed", path.display())))
}

/// `.cookie` is one line `<user>:<password>` (user is `__cookie__`). Only first line — future-proofing if bitcoind ever
/// appends.
fn parse_cookie(s: &str) -> Option<(String, String)> {
    let line = s.lines().next()?.trim();
    let (u, p) = line.split_once(':')?;
    if u.is_empty() || p.is_empty() {
        return None;
    }
    Some((u.to_string(), p.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn parse_cookie_well_formed() {
        let (u, p) = parse_cookie("__cookie__:abcdef").unwrap();
        assert_eq!(u, "__cookie__");
        assert_eq!(p, "abcdef");
    }

    #[test]
    fn parse_cookie_with_trailing_newline() {
        let (u, p) = parse_cookie("__cookie__:abcdef\n").unwrap();
        assert_eq!(u, "__cookie__");
        assert_eq!(p, "abcdef");
    }

    #[test]
    fn parse_cookie_takes_first_line_only() {
        let (u, p) = parse_cookie("__cookie__:secret\nignored").unwrap();
        assert_eq!(u, "__cookie__");
        assert_eq!(p, "secret");
    }

    #[test]
    fn parse_cookie_rejects_malformed() {
        assert!(parse_cookie("__cookie__:").is_none());
        assert!(parse_cookie(":pw").is_none());
        assert!(parse_cookie("nocolon").is_none());
        assert!(parse_cookie("").is_none());
        assert!(parse_cookie("\n").is_none());
    }

    #[test]
    fn parse_cookie_password_can_contain_colons() {
        // split_once stops at the first colon; the rest is the password.
        let (u, p) = parse_cookie("__cookie__:has:colons:in:it").unwrap();
        assert_eq!(u, "__cookie__");
        assert_eq!(p, "has:colons:in:it");
    }

    #[test]
    fn rpc_client_constructs_with_userpass() {
        let auth = BitcoindAuth::UserPass("u".into(), "p".into());
        let c = RpcClient::new("http://127.0.0.1:18443/", auth, Some("default".into())).unwrap();
        assert_eq!(c.inner.url, "http://127.0.0.1:18443");
        assert_eq!(c.inner.user, "u");
        assert_eq!(c.inner.password, "p");
        assert_eq!(c.inner.wallet.as_deref(), Some("default"));
    }

    #[test]
    fn endpoint_with_wallet() {
        let c = RpcClient::new(
            "http://127.0.0.1:18443",
            BitcoindAuth::UserPass("u".into(), "p".into()),
            Some("default".into()),
        )
        .unwrap();
        assert_eq!(c.endpoint(), "http://127.0.0.1:18443/wallet/default");
    }

    #[test]
    fn endpoint_without_wallet() {
        let c = RpcClient::new("http://127.0.0.1:18443", BitcoindAuth::UserPass("u".into(), "p".into()), None).unwrap();
        assert_eq!(c.endpoint(), "http://127.0.0.1:18443");
    }

    #[test]
    fn url_trailing_slashes_normalized() {
        let c = RpcClient::new(
            "http://127.0.0.1:18443////",
            BitcoindAuth::UserPass("u".into(), "p".into()),
            Some("w".into()),
        )
        .unwrap();
        assert_eq!(c.endpoint(), "http://127.0.0.1:18443/wallet/w");
    }

    #[test]
    fn cookie_auth_missing_file() {
        let auth = BitcoindAuth::Cookie(PathBuf::from("/nonexistent/maestro/cookie"));
        let err = RpcClient::new("http://127.0.0.1:18443", auth, None).unwrap_err();
        assert!(matches!(err, RpcError::Transport(_)));
    }

    #[test]
    fn cookie_auth_reads_file() {
        let tmp = std::env::temp_dir().join("maestro_test_cookie_ok");
        std::fs::write(&tmp, "__cookie__:hunter2\n").unwrap();
        let auth = BitcoindAuth::Cookie(tmp.clone());
        let c = RpcClient::new("http://127.0.0.1:18443", auth, None).unwrap();
        assert_eq!(c.inner.user, "__cookie__");
        assert_eq!(c.inner.password, "hunter2");
        let _ = std::fs::remove_file(&tmp);
    }

    #[test]
    fn cookie_auth_malformed_file() {
        let tmp = std::env::temp_dir().join("maestro_test_cookie_bad");
        std::fs::write(&tmp, "no_colon_in_here\n").unwrap();
        let auth = BitcoindAuth::Cookie(tmp.clone());
        let err = RpcClient::new("http://127.0.0.1:18443", auth, None).unwrap_err();
        assert!(matches!(err, RpcError::Transport(_)));
        let _ = std::fs::remove_file(&tmp);
    }

    #[test]
    fn rpc_envelope_decodes_success() {
        let json = br#"{"result":42,"error":null,"id":"maestro"}"#;
        let env: RpcEnvelope = serde_json::from_slice(json).unwrap();
        assert_eq!(env.result, Some(Value::from(42)));
        assert!(env.error.is_none());
    }

    #[test]
    fn rpc_envelope_decodes_error() {
        let json = br#"{"result":null,"error":{"code":-8,"message":"out of range"},"id":"x"}"#;
        let env: RpcEnvelope = serde_json::from_slice(json).unwrap();
        assert!(env.result.is_none() || env.result == Some(Value::Null));
        let err = env.error.unwrap();
        assert_eq!(err.code, -8);
        assert_eq!(err.message, "out of range");
    }

    #[test]
    fn rpc_request_serializes_with_v1_envelope() {
        let request = RpcRequest {
            jsonrpc: "1.0",
            identifier: "maestro",
            method: "getblockcount",
            params: serde_json::json!([]),
        };
        let s = serde_json::to_string(&request).unwrap();
        // Field order is the struct declaration order under serde.
        assert!(s.contains(r#""jsonrpc":"1.0""#));
        assert!(s.contains(r#""id":"maestro""#));
        assert!(s.contains(r#""method":"getblockcount""#));
        assert!(s.contains(r#""params":[]"#));
    }

    #[test]
    fn rpc_client_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RpcClient>();
    }

    #[test]
    fn rpc_error_is_clone() {
        let e = RpcError::Rpc { code: -1, message: "x".into() };
        let _ = e.clone();
    }

    #[test]
    fn rpc_auth_alias_resolves() {
        // Confirms `RpcAuth` is usable as the same type as `BitcoindAuth`.
        let _: RpcAuth = BitcoindAuth::UserPass("u".into(), "p".into());
    }
}
