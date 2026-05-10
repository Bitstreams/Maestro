//! Chunked NDJSON over LND's REST gateway. One JSON object per line, each wrapped in `{"result": ...}` — we strip and
//! yield the inner.
//!
//! Mid-stream errors arrive as `{"error": {grpc_code, message}}` or `{"error": "<string>"}` (older). Both surface as
//! `StreamError::Server`.

use crate::http::{HttpClient, HttpError};
use futures::stream::{Stream, StreamExt};
use reqwest::Method;
use serde_json::Value;
use std::pin::Pin;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StreamError {
    #[error("transport: {0}")]
    Transport(String),
    #[error("server error: {0}")]
    Server(String),
    #[error("decode: {0}")]
    Decode(String),
}

impl From<HttpError> for StreamError {
    fn from(e: HttpError) -> Self {
        match e {
            HttpError::Transport(s) | HttpError::Tls(s) => StreamError::Transport(s),
            HttpError::Rpc { message, .. } => StreamError::Server(message),
            HttpError::Decode(s) => StreamError::Decode(s),
            HttpError::Timeout => StreamError::Transport("timeout".into()),
        }
    }
}

/// Yields one unwrapped JSON per line. Stream ends on connection close; mid-stream errors surface as
/// `StreamError::Server`, not termination.
pub async fn open(
    http: &HttpClient,
    path: &str,
) -> Result<Pin<Box<dyn Stream<Item = Result<Value, StreamError>> + Send>>, StreamError> {
    let response = http.stream_request(Method::GET, path).await?;

    // bytes_stream() chunks are arbitrary; LineStream rebuffers per newline.
    let stream = LineStream::new(response.bytes_stream());
    Ok(Box::pin(stream.map(|line| match line {
        Ok(buf) => parse_chunk(&buf),
        Err(e) => Err(StreamError::Transport(e.to_string())),
    })))
}

/// Strips `result` wrapper, surfaces error envelopes as `Server`.
pub(crate) fn parse_chunk(buf: &[u8]) -> Result<Value, StreamError> {
    // Chunked encoding sometimes emits blank lines.
    let trimmed = trim_ascii_whitespace(buf);
    if trimmed.is_empty() {
        return Ok(Value::Null);
    }

    let raw: Value = serde_json::from_slice(trimmed)
        .map_err(|e| StreamError::Decode(format!("{e}: {}", String::from_utf8_lossy(trimmed))))?;

    if let Some(err) = raw.get("error") {
        let message = match err {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        return Err(StreamError::Server(message));
    }

    // Some endpoints (block notifier) skip the `result` wrap; tolerate both.
    let inner = match raw {
        Value::Object(mut map) => match map.remove("result") {
            Some(v) => v,
            None => Value::Object(map),
        },
        other => other,
    };
    Ok(inner)
}

fn trim_ascii_whitespace(b: &[u8]) -> &[u8] {
    let start = b.iter().position(|c| !c.is_ascii_whitespace()).unwrap_or(b.len());
    if start == b.len() {
        return &b[..0];
    }
    let end = b.iter().rposition(|c| !c.is_ascii_whitespace()).map(|i| i + 1).unwrap_or(start);
    &b[start..end]
}

/// Byte-chunks → complete-lines adapter. Drops trailing partial at EOF. Lines >16 MiB error out (defensive; no LND
/// payload comes close).
pub(crate) struct LineStream<S> {
    inner: S,
    buf: Vec<u8>,
    finished: bool,
}

impl<S> LineStream<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self { inner, buf: Vec::with_capacity(8192), finished: false }
    }
}

impl<S, E> Stream for LineStream<S>
where
    S: Stream<Item = Result<bytes::Bytes, E>> + Unpin + Send,
    E: std::fmt::Display + Send,
{
    type Item = Result<Vec<u8>, String>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;

        loop {
            // Already buffered a complete line?
            if let Some(idx) = self.buf.iter().position(|b| *b == b'\n') {
                let mut line: Vec<u8> = self.buf.drain(..=idx).collect();
                // strip trailing CR/LF
                while matches!(line.last(), Some(b'\r' | b'\n')) {
                    line.pop();
                }
                return Poll::Ready(Some(Ok(line)));
            }
            if self.finished {
                return Poll::Ready(None);
            }
            match Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.finished = true;
                    // Discard partial trailing line; well-formed NDJSON ends with \n.
                    self.buf.clear();
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(e))) => {
                    self.finished = true;
                    return Poll::Ready(Some(Err(e.to_string())));
                }
                Poll::Ready(Some(Ok(bytes))) => {
                    if self.buf.len() + bytes.len() > 16 * 1024 * 1024 {
                        self.buf.clear();
                        self.finished = true;
                        return Poll::Ready(Some(Err("ndjson line exceeded 16 MiB limit".into())));
                    }
                    self.buf.extend_from_slice(&bytes);
                    // loop and look for newline again
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;

    #[test]
    fn parse_chunk_unwraps_result() {
        let line = br#"{"result":{"foo":1}}"#;
        let v = parse_chunk(line).unwrap();
        assert_eq!(v, serde_json::json!({"foo": 1}));
    }

    #[test]
    fn parse_chunk_passes_through_unwrapped() {
        // block notifier emits raw events without {"result": ...}
        let line = br#"{"hash":"abc","height":42}"#;
        let v = parse_chunk(line).unwrap();
        assert_eq!(v, serde_json::json!({"hash": "abc", "height": 42}));
    }

    #[test]
    fn parse_chunk_surfaces_string_error() {
        let line = br#"{"error":"unauthorized"}"#;
        match parse_chunk(line) {
            Err(StreamError::Server(s)) => assert_eq!(s, "unauthorized"),
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn parse_chunk_surfaces_object_error() {
        let line = br#"{"error":{"grpc_code":16,"message":"perm denied"}}"#;
        match parse_chunk(line) {
            Err(StreamError::Server(s)) => assert!(s.contains("grpc_code")),
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn parse_chunk_empty_line_is_null() {
        assert_eq!(parse_chunk(b"").unwrap(), Value::Null);
        assert_eq!(parse_chunk(b"   \n  ").unwrap(), Value::Null);
    }

    #[test]
    fn parse_chunk_rejects_garbage() {
        match parse_chunk(b"not json") {
            Err(StreamError::Decode(_)) => {}
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn parse_chunk_handles_trailing_whitespace() {
        let line = b"{\"result\":1}\r\n  ";
        let v = parse_chunk(line).unwrap();
        assert_eq!(v, serde_json::json!(1));
    }

    #[tokio::test]
    async fn line_stream_yields_complete_lines() {
        let chunks = vec![
            Ok::<_, std::io::Error>(bytes::Bytes::from(r#"{"a":1}"#)),
            Ok(bytes::Bytes::from("\n")),
            Ok(bytes::Bytes::from("{\"b\":")),
            Ok(bytes::Bytes::from("2}\n")),
        ];
        let s = LineStream::new(stream::iter(chunks));
        let lines: Vec<Vec<u8>> = s.map(|r| r.unwrap()).collect().await;
        assert_eq!(lines.len(), 2);
        assert_eq!(&lines[0], br#"{"a":1}"#);
        assert_eq!(&lines[1], br#"{"b":2}"#);
    }

    #[tokio::test]
    async fn line_stream_handles_multi_line_chunk() {
        let chunks = vec![Ok::<_, std::io::Error>(bytes::Bytes::from("a\nb\nc\n"))];
        let s = LineStream::new(stream::iter(chunks));
        let lines: Vec<Vec<u8>> = s.map(|r| r.unwrap()).collect().await;
        assert_eq!(lines, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    }

    #[tokio::test]
    async fn line_stream_drops_partial_trailing_line() {
        // No trailing newline: last partial line is discarded.
        let chunks = vec![Ok::<_, std::io::Error>(bytes::Bytes::from("complete\npartial"))];
        let s = LineStream::new(stream::iter(chunks));
        let lines: Vec<Vec<u8>> = s.map(|r| r.unwrap()).collect().await;
        assert_eq!(lines, vec![b"complete".to_vec()]);
    }

    #[tokio::test]
    async fn line_stream_propagates_error() {
        let chunks: Vec<Result<bytes::Bytes, std::io::Error>> =
            vec![Ok(bytes::Bytes::from("ok\n")), Err(std::io::Error::new(std::io::ErrorKind::Other, "boom"))];
        let s = LineStream::new(stream::iter(chunks));
        let mut s = std::pin::pin!(s);
        let first = s.next().await.unwrap().unwrap();
        assert_eq!(&first, b"ok");
        let second = s.next().await.unwrap();
        assert!(second.is_err());
    }

    #[tokio::test]
    async fn line_stream_handles_crlf() {
        let chunks = vec![Ok::<_, std::io::Error>(bytes::Bytes::from("foo\r\nbar\r\n"))];
        let s = LineStream::new(stream::iter(chunks));
        let lines: Vec<Vec<u8>> = s.map(|r| r.unwrap()).collect().await;
        assert_eq!(lines, vec![b"foo".to_vec(), b"bar".to_vec()]);
    }
}
