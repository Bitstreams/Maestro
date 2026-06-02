//! Macaroon + pinned-TLS HTTP client for LND's REST API.
//!
//! vs CLN: TLS is mandatory (LND has no plain-HTTP mode), pinned via `Certificate::from_pem` as an extra root. Auth is
//! `Grpc-Metadata-macaroon: <hex>`. Errors arrive as 200-with-body or 4xx/5xx-with-body — we handle both. Untyped
//! `Value` in, callers pick `T`.

use reqwest::{Certificate, Client, Method, Response};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::trace;

#[derive(Debug, Clone, Error)]
pub enum HttpError {
    #[error("transport error: {0}")]
    Transport(String),
    #[error("lnd rest error {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("decode error: {0}")]
    Decode(String),
    #[error("lnd rest call timed out")]
    Timeout,
    #[error("tls cert: {0}")]
    Tls(String),
}

/// `Arc`-wrapped REST client. Cheap to clone.
#[derive(Clone)]
pub struct HttpClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Omits macaroon by design.
        f.debug_struct("HttpClient").field("base", &self.inner.base).finish()
    }
}

struct Inner {
    /// Used for unary calls. Has `timeout` applied to the whole request including body read.
    http: Client,
    /// Used for streaming subscriptions (`/v1/channels/subscribe`, `/v2/router/htlcevents`, etc.). The `timeout` from
    /// `new` is applied at connect-time only — body reads run for the lifetime of the stream. Without this split, a
    /// 30s `timeout` chops every NDJSON subscription at 30s and reqwest surfaces it as `error decoding response body`.
    http_stream: Client,
    base: String,
    macaroon_hex: String,
}

impl HttpClient {
    /// `tls_cert_pem`: LND's `tls.cert` (PEM). `macaroon_bytes`: raw bytes, hex-encoded internally for the auth header.
    pub fn new(base: &str, tls_cert_pem: &[u8], macaroon_bytes: &[u8], timeout: Duration) -> Result<Self, HttpError> {
        if macaroon_bytes.is_empty() {
            return Err(HttpError::Transport("macaroon is empty".into()));
        }

        // Parsed twice because `reqwest::Certificate` isn't `Clone` and `add_root_certificate` consumes it; cheap once
        // at construction time.
        let parse_cert =
            || Certificate::from_pem(tls_cert_pem).map_err(|e| HttpError::Tls(format!("invalid PEM: {e}")));
        let build_client = |for_stream: bool| -> Result<Client, HttpError> {
            let mut b = Client::builder()
                .add_root_certificate(parse_cert()?)
                // We deliberately do NOT set danger_accept_invalid_certs. The pinned cert above is the trust anchor.
                .connect_timeout(timeout);
            if !for_stream {
                b = b.timeout(timeout);
            }
            b.build().map_err(|e| HttpError::Transport(e.to_string()))
        };
        let http = build_client(false)?;
        let http_stream = build_client(true)?;

        Ok(Self {
            inner: Arc::new(Inner {
                http,
                http_stream,
                base: base.trim_end_matches('/').to_string(),
                macaroon_hex: hex::encode(macaroon_bytes),
            }),
        })
    }

    /// No-auth client (`danger_accept_invalid_certs`, no macaroon) for LND run with `--no-macaroons`. See SPEC §10.3.
    pub fn insecure(base: &str, timeout: Duration) -> Result<Self, HttpError> {
        let build_client = |for_stream: bool| -> Result<Client, HttpError> {
            let mut b = Client::builder().danger_accept_invalid_certs(true).connect_timeout(timeout);
            if !for_stream {
                b = b.timeout(timeout);
            }
            b.build().map_err(|e| HttpError::Transport(e.to_string()))
        };
        Ok(Self {
            inner: Arc::new(Inner {
                http: build_client(false)?,
                http_stream: build_client(true)?,
                base: base.trim_end_matches('/').to_string(),
                macaroon_hex: String::new(),
            }),
        })
    }

    /// Convenience: read PEM and macaroon from disk.
    pub fn from_paths(
        base: &str,
        tls_cert_path: &Path,
        macaroon_path: &Path,
        timeout: Duration,
    ) -> Result<Self, HttpError> {
        let pem = fs::read(tls_cert_path)
            .map_err(|e| HttpError::Tls(format!("read cert {}: {e}", tls_cert_path.display())))?;
        let mac = fs::read(macaroon_path)
            .map_err(|e| HttpError::Transport(format!("read macaroon {}: {e}", macaroon_path.display())))?;
        Self::new(base, &pem, &mac, timeout)
    }

    /// Endpoint URL for a path like `/v1/getinfo`. Path must start with `/`. Visible to the parent crate for
    /// tests/logging.
    pub(crate) fn url(&self, path: &str) -> String {
        debug_assert!(path.starts_with('/'));
        format!("{}{}", self.inner.base, path)
    }

    /// Build a request with the macaroon header pre-set, using the unary client (timeout applies to body read).
    pub(crate) fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let rb = self.inner.http.request(method, self.url(path));
        if self.inner.macaroon_hex.is_empty() {
            rb
        } else {
            rb.header("Grpc-Metadata-macaroon", &self.inner.macaroon_hex)
        }
    }

    /// Like `request`, but uses the streaming client (no body-read timeout). For long-lived NDJSON subscriptions.
    pub(crate) fn request_stream(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        let rb = self.inner.http_stream.request(method, self.url(path));
        if self.inner.macaroon_hex.is_empty() {
            rb
        } else {
            rb.header("Grpc-Metadata-macaroon", &self.inner.macaroon_hex)
        }
    }

    /// Issue a unary call (POST or GET) and deserialize the result.
    pub async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<T, HttpError> {
        trace!(?method, path, "lnd call");

        let mut request = self.request(method, path);
        if let Some(b) = body {
            request = request.json(&b);
        }
        let response = request.send().await.map_err(map_reqwest_error)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(map_reqwest_error)?;

        // LND error envelopes can show up with either 4xx/5xx + JSON body, or — for gRPC-gateway shaped errors — even
        // with 200 and an `error` field. Try the error shape first.
        if let Ok(env) = serde_json::from_slice::<ErrorEnvelope>(&bytes)
            && env.is_error()
        {
            return Err(HttpError::Rpc {
                code: env.code.unwrap_or(status.as_u16() as i64),
                message: env.message.or(env.error).unwrap_or_default(),
            });
        }

        if !status.is_success() {
            let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
            return Err(HttpError::Rpc { code: status.as_u16() as i64, message: format!("http {status}: {preview}") });
        }

        serde_json::from_slice(&bytes).map_err(|e| {
            let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
            HttpError::Decode(format!("{e}; body prefix: {preview}"))
        })
    }

    /// Issue a request that returns a streaming response. The caller is responsible for line-by-line consumption.
    pub(crate) async fn stream_request(&self, method: Method, path: &str) -> Result<Response, HttpError> {
        let response = self.request_stream(method, path).send().await.map_err(map_reqwest_error)?;

        let status = response.status();
        if !status.is_success() {
            // Try to read the body briefly for a useful error.
            let bytes = response.bytes().await.unwrap_or_default();
            let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(200)]);
            return Err(HttpError::Rpc { code: status.as_u16() as i64, message: format!("http {status}: {preview}") });
        }
        Ok(response)
    }
}

fn map_reqwest_error(e: reqwest::Error) -> HttpError {
    if e.is_timeout() { HttpError::Timeout } else { HttpError::Transport(e.to_string()) }
}

/// Lenient error envelope. Matches both:
///  - `{"code":..., "message":"..."}` (most LND errors)
///  - `{"error":"..."}` (occasional)
///  - `{"error":{"code":...,"message":"..."}}` (gRPC-gateway shape; nested code/message)
#[derive(Debug, Deserialize)]
struct ErrorEnvelope {
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default, deserialize_with = "deserialize_error_field")]
    error: Option<String>,
}

impl ErrorEnvelope {
    fn is_error(&self) -> bool {
        // Some success payloads like `{"channels":[...]}` deserialize cleanly into ErrorEnvelope with all fields None —
        // we only treat it as an error if at least one indicative field is populated.
        self.code.is_some() || self.message.is_some() || self.error.is_some()
    }
}

/// Custom deserializer: `error` may be a string or an object. We squash the object form into a JSON-stringified preview
/// so callers can still see what came back.
fn deserialize_error_field<'de, D>(deser: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Value> = Option::deserialize(deser)?;
    Ok(opt.map(|v| match v {
        Value::String(s) => s,
        other => other.to_string(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real self-signed cert generated for tests. We don't open TLS connections in unit tests — only verify the
    /// constructor accepts well-formed PEM and rejects malformed.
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

    #[test]
    fn rejects_empty_macaroon() {
        let err = HttpClient::new("https://localhost:8080", VALID_PEM, b"", Duration::from_secs(5)).unwrap_err();
        assert!(matches!(err, HttpError::Transport(_)));
    }

    #[test]
    fn from_pem_is_lenient() {
        // reqwest's Certificate::from_pem is intentionally lenient: it accepts arbitrary input and defers validation to
        // the TLS handshake. So we don't get a constructor-time error for garbage. This is documented here so a future
        // contributor doesn't try to "fix" the constructor to be stricter.
        let result = HttpClient::new("https://localhost:8080", b"not a cert", b"\x01\x02", Duration::from_secs(5));
        // Either Ok (lenient) or Err(Tls) is acceptable; what we explicitly want to assert is that we never get a
        // panic.
        match result {
            Ok(_) | Err(HttpError::Tls(_)) => {}
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }

    #[test]
    fn url_appends_path() {
        let c = HttpClient::new("https://localhost:8080", VALID_PEM, b"\x01\x02\x03", Duration::from_secs(5)).unwrap();
        assert_eq!(c.url("/v1/getinfo"), "https://localhost:8080/v1/getinfo");
    }

    #[test]
    fn url_strips_trailing_slashes() {
        let c = HttpClient::new("https://localhost:8080///", VALID_PEM, b"\x01", Duration::from_secs(5)).unwrap();
        assert_eq!(c.url("/v1/x"), "https://localhost:8080/v1/x");
    }

    #[test]
    fn macaroon_is_hex_encoded() {
        let c =
            HttpClient::new("https://localhost:8080", VALID_PEM, &[0xab, 0xcd, 0xef], Duration::from_secs(5)).unwrap();
        assert_eq!(c.inner.macaroon_hex, "abcdef");
    }

    #[test]
    fn debug_omits_macaroon() {
        let c =
            HttpClient::new("https://localhost:8080", VALID_PEM, b"\xde\xad\xbe\xef", Duration::from_secs(5)).unwrap();
        let s = format!("{c:?}");
        assert!(!s.contains("deadbeef"), "{s}");
        assert!(s.contains("localhost:8080"));
    }

    #[test]
    fn http_client_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<HttpClient>();
    }

    #[test]
    fn error_envelope_top_level_code_message() {
        let env: ErrorEnvelope = serde_json::from_str(r#"{"code":2,"message":"bad request"}"#).unwrap();
        assert_eq!(env.code, Some(2));
        assert_eq!(env.message.as_deref(), Some("bad request"));
        assert!(env.is_error());
    }

    #[test]
    fn error_envelope_string_error_field() {
        let env: ErrorEnvelope = serde_json::from_str(r#"{"error":"oops"}"#).unwrap();
        assert_eq!(env.error.as_deref(), Some("oops"));
        assert!(env.is_error());
    }

    #[test]
    fn error_envelope_object_error_field() {
        // Some gateways produce {"error":{...}}; we capture as JSON string.
        let env: ErrorEnvelope = serde_json::from_str(r#"{"error":{"code":2,"message":"x"}}"#).unwrap();
        assert!(env.is_error());
        assert!(env.error.unwrap().contains("\"code\""));
    }

    #[test]
    fn error_envelope_success_payload_not_error() {
        // A normal getinfo response has none of the error fields.
        let env: ErrorEnvelope = serde_json::from_str(r#"{"identity_public_key":"03abc","alias":"foo"}"#).unwrap();
        assert!(!env.is_error());
    }

    #[test]
    fn error_envelope_handles_unrelated_fields() {
        let env: ErrorEnvelope = serde_json::from_str(r#"{"code":7,"message":"x","extra":1}"#).unwrap();
        assert!(env.is_error());
        assert_eq!(env.code, Some(7));
    }
}
