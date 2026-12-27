//! Minimal gRPC client for LDK Server: `POST /api.LightningNode/<method>` over HTTP/2, the body one length-prefixed
//! protobuf message. Every request carries the node's macaroon bound to that request. TLS verification is skipped:
//! LDK Server's certificate is self-signed and the API is reached on loopback. See SPEC §10.3.

use futures::stream::{BoxStream, StreamExt};
use hmac::{Hmac, Mac};
use percent_encoding::percent_decode_str;
use prost::Message;
use reqwest::{Client, RequestBuilder, Response};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tracing::trace;

use crate::proto::EventEnvelope;

#[derive(Debug, Clone, Error)]
pub enum GrpcError {
    #[error("transport error: {0}")]
    Transport(String),
    #[error("ldk-server error {code}: {message}")]
    Rpc { code: u32, message: String },
    #[error("decode error: {0}")]
    Decode(String),
    #[error("ldk-server call timed out")]
    Timeout,
}

#[derive(Clone)]
pub struct GrpcClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for GrpcClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcClient")
            .field("base", &self.inner.base)
            // intentionally omit macaroon
            .finish()
    }
}

struct Inner {
    http: Client,
    base: String,
    macaroon: Vec<u8>,
    timeout: Duration,
}

/// End of a v2 macaroon's caveats, then the header of its 32-byte signature.
const SIGNATURE_HEADER: [u8; 3] = [0, 6, 32];

impl GrpcClient {
    /// `macaroon` is the content of LDK Server's `admin.macaroon` file (hex).
    pub fn new(base: &str, macaroon: &str, timeout: Duration) -> Result<Self, GrpcError> {
        let macaroon =
            hex::decode(macaroon.trim()).map_err(|e| GrpcError::Transport(format!("macaroon is not hex: {e}")))?;
        if !macaroon.len().checked_sub(32).is_some_and(|end| macaroon[..end].ends_with(&SIGNATURE_HEADER)) {
            return Err(GrpcError::Transport("macaroon is not a v2 macaroon".into()));
        }
        let http = Client::builder()
            .danger_accept_invalid_certs(true)
            .http2_prior_knowledge()
            .connect_timeout(timeout)
            .build()
            .map_err(|e| GrpcError::Transport(e.to_string()))?;
        Ok(Self { inner: Arc::new(Inner { http, base: base.trim_end_matches('/').to_string(), macaroon, timeout }) })
    }

    /// Issue a unary call. Pass `&()` for a request without fields.
    pub async fn call<T: Message + Default>(&self, method: &str, request: &impl Message) -> Result<T, GrpcError> {
        trace!(method, "ldk-server call");
        let response = open(self.request(method, request).timeout(self.inner.timeout)).await?;
        let bytes = response.bytes().await.map_err(map_reqwest_error)?;
        let message = bytes.get(5..).ok_or_else(|| GrpcError::Decode(format!("{method}: empty response")))?;
        T::decode(message).map_err(|e| GrpcError::Decode(format!("{method}: {e}")))
    }

    /// The node's event stream, from now on. It ends when LDK Server closes it or after the first error.
    pub async fn subscribe(&self) -> Result<BoxStream<'static, Result<EventEnvelope, GrpcError>>, GrpcError> {
        let response = open(self.request("SubscribeEvents", &())).await?;
        let events = futures::stream::unfold(Some((response, Vec::new())), |state| async move {
            let (mut response, mut buffer) = state?;
            loop {
                if let Some(length) = buffer.get(1..5) {
                    let end = 5 + u32::from_be_bytes(length.try_into().expect("four bytes")) as usize;
                    if buffer.len() >= end {
                        let event =
                            EventEnvelope::decode(&buffer[5..end]).map_err(|e| GrpcError::Decode(e.to_string()));
                        buffer.drain(..end);
                        return Some((event, Some((response, buffer))));
                    }
                }
                match response.chunk().await {
                    Ok(Some(chunk)) => buffer.extend_from_slice(&chunk),
                    Ok(None) => return None,
                    Err(e) => return Some((Err(map_reqwest_error(e)), None)),
                }
            }
        });
        Ok(events.boxed())
    }

    fn request(&self, method: &str, message: &impl Message) -> RequestBuilder {
        let body = frame(message);
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        self.inner
            .http
            .post(format!("{}/api.LightningNode/{method}", self.inner.base))
            .header("content-type", "application/grpc+proto")
            .header("te", "trailers")
            .header("macaroon", bind(&self.inner.macaroon, method, &body, timestamp))
            .body(body)
    }
}

/// Send a request and return its response unless the headers carry an error. LDK Server answers a failed call with
/// HTTP 200 and the error in the `grpc-status` and `grpc-message` headers.
async fn open(request: RequestBuilder) -> Result<Response, GrpcError> {
    let response = request.send().await.map_err(map_reqwest_error)?;
    let header = |name: &str| response.headers().get(name).and_then(|value| value.to_str().ok());
    if let Some(code) = header("grpc-status").and_then(|code| code.parse::<u32>().ok()).filter(|code| *code != 0) {
        let message = percent_decode_str(header("grpc-message").unwrap_or_default()).decode_utf8_lossy().into_owned();
        return Err(GrpcError::Rpc { code, message });
    }
    if !response.status().is_success() {
        return Err(GrpcError::Transport(format!("http {}", response.status())));
    }
    Ok(response)
}

/// A gRPC body: a zero byte (not compressed), the message length as four big-endian bytes, the message.
fn frame(message: &impl Message) -> Vec<u8> {
    let mut body = vec![0];
    body.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    body.extend_from_slice(&message.encode_to_vec());
    body
}

/// The macaroon LDK Server accepts for one request: `macaroon` with a caveat naming the time, the method and the
/// SHA-256 of the body, signed with the previous signature as the HMAC key. Returned as hex.
fn bind(macaroon: &[u8], method: &str, body: &[u8], timestamp: u64) -> String {
    let (caveats, signature) = macaroon.split_at(macaroon.len() - 32);
    let caveat = format!("request = {timestamp} {method} {}", hex::encode(Sha256::digest(body)));
    let mut signer = Hmac::<Sha256>::new_from_slice(signature).expect("HMAC takes a key of any length");
    signer.update(caveat.as_bytes());

    let mut bound = caveats[..caveats.len() - SIGNATURE_HEADER.len()].to_vec();
    bound.push(2);
    prost::encoding::encode_varint(caveat.len() as u64, &mut bound);
    bound.extend_from_slice(caveat.as_bytes());
    bound.push(0);
    bound.extend_from_slice(&SIGNATURE_HEADER);
    bound.extend_from_slice(&signer.finalize().into_bytes());
    hex::encode(bound)
}

fn map_reqwest_error(e: reqwest::Error) -> GrpcError {
    if e.is_timeout() { GrpcError::Timeout } else { GrpcError::Transport(e.to_string()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// LDK Server's own vectors (`ldk-server-macaroons/tests/data/macaroons-v2.txt`): a macaroon, and the same macaroon
    /// bound to `GetNodeInfo` with an empty request at time 1800000000.
    const MACAROON: &str = "0201000207746573742d69640002177065726d697373696f6e73203d206e6f64653a7265616400000620fcd6db26ff34eca9\
                            1e70ec1822ebb0e5ebb0ba3968cdb6544b900d9142a57659";
    const BOUND: &str = "0201000207746573742d69640002177065726d697373696f6e73203d206e6f64653a7265616400026172657175657374203d\
                         2031383030303030303030204765744e6f6465496e666f203838353535303861616465313665633537336432316536613438\
                         3564666430613736323430383563316131346235656364643634383564653063363833396134000006206553a4b4f42f654b\
                         01b195823008752c41d0cff8247b77fbb77e4860debcc7e2";

    #[test]
    fn bind_matches_ldk_server_vector() {
        assert_eq!(bind(&hex::decode(MACAROON).unwrap(), "GetNodeInfo", &frame(&()), 1_800_000_000), BOUND);
    }

    #[test]
    fn frame_prefixes_flag_and_length() {
        assert_eq!(frame(&()), [0, 0, 0, 0, 0]);
        let request = crate::proto::Bolt11SendRequest { invoice: "ln".into() };
        assert_eq!(frame(&request), [0, 0, 0, 0, 4, 10, 2, b'l', b'n']);
    }

    #[test]
    fn builder_rejects_bad_macaroon() {
        for macaroon in ["", "zz", "0201", &MACAROON[..MACAROON.len() - 2]] {
            let err = GrpcClient::new("https://127.0.0.1:3536", macaroon, Duration::from_secs(30)).unwrap_err();
            assert!(matches!(err, GrpcError::Transport(_)), "{macaroon}");
        }
    }

    #[test]
    fn debug_omits_macaroon() {
        let client = GrpcClient::new("https://127.0.0.1:3536/", MACAROON, Duration::from_secs(30)).unwrap();
        let s = format!("{client:?}");
        assert!(!s.contains("fcd6db26"), "got {s}");
        assert!(s.contains("https://127.0.0.1:3536\""));
    }
}
