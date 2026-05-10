//! Minimal HTTP client for CLNRest. `POST /v1/<method>` with `Rune: <token>` header. Plain HTTP — lightningd
//! is launched with `clnrest-protocol=http`. CLNRest is inconsistent about status codes (500-with-JSON or
//! 200-with-error-object); we parse body first, status only as fallback.

use reqwest::Client;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::trace;

#[derive(Debug, Clone, Error)]
pub enum HttpError {
    #[error("transport error: {0}")]
    Transport(String),
    #[error("clnrest error {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("decode error: {0}")]
    Decode(String),
    #[error("clnrest call timed out")]
    Timeout,
}

/// `Arc`-wrapped reqwest client; shared connection pool across clones.
#[derive(Clone)]
pub struct HttpClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpClient")
            .field("base", &self.inner.base)
            // intentionally omit rune
            .finish()
    }
}

struct Inner {
    http: Client,
    base: String,
    rune: String,
}

impl HttpClient {
    pub fn new(base: &str, rune: String, timeout: Duration) -> Result<Self, HttpError> {
        let base = base.trim_end_matches('/').to_string();
        if rune.is_empty() {
            return Err(HttpError::Transport("rune is empty".into()));
        }
        let http = Client::builder().timeout(timeout).build().map_err(|e| HttpError::Transport(e.to_string()))?;
        Ok(Self { inner: Arc::new(Inner { http, base, rune }) })
    }

    /// Endpoint URL for a given CLNRest method, exposed for tests/logging.
    pub(crate) fn endpoint(&self, method: &str) -> String {
        format!("{}/v1/{}", self.inner.base, method)
    }

    /// Issue a CLNRest call. `params` is the by-name parameter object; pass `serde_json::json!({})` for parameter-free
    /// calls.
    pub async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T, HttpError> {
        // CLNRest expects an object body. Arrays are valid JSON but the server treats anything non-object as an error.
        let body = match &params {
            Value::Object(_) => params,
            Value::Null => Value::Object(Default::default()),
            _ => return Err(HttpError::Decode("clnrest expects an object as request body".into())),
        };
        trace!(method, "clnrest call");

        let response = self
            .inner
            .http
            .post(self.endpoint(method))
            .header("Rune", &self.inner.rune)
            .header("Content-Type", "application/json")
            .json(&body)
            .send()
            .await
            .map_err(map_reqwest_error)?;

        let status = response.status();
        let bytes = response.bytes().await.map_err(map_reqwest_error)?;

        // Try to parse as an error envelope first. CLNRest errors look like {"code": -32000, "message": "..."};
        // sometimes wrapped one level deeper as {"error": {"code": ..., "message": ...}}.
        if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(&bytes) {
            if let Some(err) = env.error {
                return Err(HttpError::Rpc { code: err.code, message: err.message });
            }
            if let (Some(code), Some(message)) = (env.code, env.message) {
                return Err(HttpError::Rpc { code, message });
            }
        }

        if !status.is_success() {
            let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
            return Err(HttpError::Rpc { code: status.as_u16() as i64, message: format!("http {status}: {preview}") });
        }

        serde_json::from_slice::<T>(&bytes).map_err(|e| {
            let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
            HttpError::Decode(format!("{e}; body prefix: {preview}"))
        })
    }
}

fn map_reqwest_error(e: reqwest::Error) -> HttpError {
    if e.is_timeout() { HttpError::Timeout } else { HttpError::Transport(e.to_string()) }
}

/// Lenient: all fields optional so success payloads also deserialize. Populated `error` (or top-level `code`) marks
/// the body as an error envelope.
#[derive(Deserialize, Debug, Default)]
struct ErrorEnvelope {
    error: Option<ErrorBody>,
    code: Option<i64>,
    message: Option<String>,
}

#[derive(Deserialize, Debug)]
struct ErrorBody {
    code: i64,
    message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builder_rejects_empty_rune() {
        let err = HttpClient::new("http://localhost:3010", "".into(), Duration::from_secs(30)).unwrap_err();
        assert!(matches!(err, HttpError::Transport(_)));
    }

    #[test]
    fn endpoint_construction() {
        let c = HttpClient::new("http://localhost:3010", "rune".into(), Duration::from_secs(30)).unwrap();
        assert_eq!(c.endpoint("getinfo"), "http://localhost:3010/v1/getinfo");
        assert_eq!(c.endpoint("pay"), "http://localhost:3010/v1/pay");
    }

    #[test]
    fn endpoint_strips_trailing_slashes() {
        let c = HttpClient::new("http://localhost:3010///", "rune".into(), Duration::from_secs(30)).unwrap();
        assert_eq!(c.endpoint("getinfo"), "http://localhost:3010/v1/getinfo");
    }

    #[test]
    fn error_envelope_parses_top_level() {
        let json = br#"{"code":-32600,"message":"bad request"}"#;
        let env: ErrorEnvelope = serde_json::from_slice(json).unwrap();
        assert_eq!(env.code, Some(-32600));
        assert_eq!(env.message.as_deref(), Some("bad request"));
        assert!(env.error.is_none());
    }

    #[test]
    fn error_envelope_parses_nested() {
        let json = br#"{"error":{"code":-1,"message":"oops"}}"#;
        let env: ErrorEnvelope = serde_json::from_slice(json).unwrap();
        let inner = env.error.unwrap();
        assert_eq!(inner.code, -1);
        assert_eq!(inner.message, "oops");
    }

    #[test]
    fn error_envelope_tolerates_success_body() {
        // a typical getinfo success payload — code/message both absent
        let json = br#"{"id":"03abc","alias":"foo"}"#;
        let env: ErrorEnvelope = serde_json::from_slice(json).unwrap();
        assert!(env.error.is_none());
        assert!(env.code.is_none());
        assert!(env.message.is_none());
    }

    #[test]
    fn http_client_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<HttpClient>();
    }

    #[test]
    fn http_error_clone() {
        let e = HttpError::Rpc { code: -1, message: "x".into() };
        let _ = e.clone();
    }

    #[test]
    fn debug_omits_rune() {
        let c = HttpClient::new("http://localhost:3010", "secret-rune-value".into(), Duration::from_secs(30)).unwrap();
        let s = format!("{c:?}");
        assert!(!s.contains("secret-rune-value"), "got {s}");
        assert!(s.contains("localhost:3010"));
    }
}
