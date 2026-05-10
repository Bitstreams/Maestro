//! Socket.IO v5 packet layer (lives inside an Engine.IO `4` frame).
//!
//! Body format: `<type><namespace?><ack_identifier?><json?>`. Examples: `2["forward_event", {...}]`,
//! `2/admin,123["foo", {...}]`, `0{"sid":"..."}`.
//!
//! Subset only: default namespace `/`, no binary, no acks. Anything else becomes `Unsupported` rather than silently
//! mis-parsed.
//!
//! Spec: <https://github.com/socketio/socket.io-protocol> (rev 5).

use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum SocketPacket {
    /// `0[<sid_payload>]` — connect (server grant or client request).
    Connect(Option<Value>),
    /// `1` — disconnect.
    Disconnect,
    /// `2` — event with name + optional data.
    Event { name: String, data: Vec<Value> },
    /// `3` — ack. We don't issue acks; harmless if it shows up.
    Ack { identifier: u64, data: Vec<Value> },
    /// `4` — server-side rejection with reason.
    ConnectError(Value),
    /// `5`/`6` (BINARY_*). CLNRest doesn't use these; surface for logging.
    Unsupported(char),
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum SocketIoError {
    #[error("empty socket.io packet")]
    Empty,
    #[error("unknown socket.io packet type: {0:?}")]
    UnknownType(char),
    #[error("event packet missing or non-array payload: {0}")]
    BadEvent(String),
    #[error("event payload first element is not a string")]
    EventNameNotString,
    #[error("malformed ack id: {0}")]
    BadAckIdentifier(String),
    #[error("malformed json payload: {0}")]
    BadJson(String),
}

/// `body` is what's after the engine.io `4` wrapper.
pub fn parse(body: &str) -> Result<SocketPacket, SocketIoError> {
    let mut chars = body.chars();
    let kind = chars.next().ok_or(SocketIoError::Empty)?;
    let rest = &body[kind.len_utf8()..];

    match kind {
        '0' => Ok(SocketPacket::Connect(parse_connect_body(rest))),
        '1' => Ok(SocketPacket::Disconnect),
        '2' => parse_event(rest),
        '3' => parse_ack(rest),
        '4' => {
            let json: Value = serde_json::from_str(rest.trim_start_matches(|c: char| {
                // strip optional namespace and ack-id prefix
                c != '{' && c != '['
            }))
            .unwrap_or(Value::Null);
            Ok(SocketPacket::ConnectError(json))
        }
        c @ ('5' | '6') => Ok(SocketPacket::Unsupported(c)),
        c => Err(SocketIoError::UnknownType(c)),
    }
}

/// Empty (no sid yet) or JSON `{"sid":"..."}`, optionally preceded by `<namespace>,` (we strip and ignore — we're on
/// `/` only).
fn parse_connect_body(body: &str) -> Option<Value> {
    let trimmed = strip_namespace(body);
    if trimmed.is_empty() { None } else { serde_json::from_str(trimmed).ok() }
}

/// Parse a `2` event. Format: `[<namespace>,][<ack_identifier>]<json_array>`.
fn parse_event(body: &str) -> Result<SocketPacket, SocketIoError> {
    let after_ns = strip_namespace(body);
    let (json_start, _ack_id) = split_ack_identifier(after_ns)?;

    let arr: Vec<Value> =
        serde_json::from_str(&after_ns[json_start..]).map_err(|e| SocketIoError::BadJson(e.to_string()))?;

    let mut iter = arr.into_iter();
    let name = match iter.next() {
        Some(Value::String(s)) => s,
        Some(_) => return Err(SocketIoError::EventNameNotString),
        None => return Err(SocketIoError::BadEvent("empty array".into())),
    };
    let data = iter.collect();
    Ok(SocketPacket::Event { name, data })
}

/// Parse a `3` ack. Format: `[<namespace>,]<ack_identifier><json_array>`. Ack id is mandatory for type 3.
fn parse_ack(body: &str) -> Result<SocketPacket, SocketIoError> {
    let after_ns = strip_namespace(body);
    let (json_start, ack_identifier) = split_ack_identifier(after_ns)?;
    let identifier = ack_identifier.ok_or_else(|| SocketIoError::BadAckIdentifier("ack missing id".into()))?;

    let arr: Vec<Value> =
        serde_json::from_str(&after_ns[json_start..]).map_err(|e| SocketIoError::BadJson(e.to_string()))?;
    Ok(SocketPacket::Ack { identifier, data: arr })
}

/// If `s` starts with `/<ns>,` strip that prefix. Otherwise return as-is. CLNRest only uses the default namespace `/`,
/// so this is mostly defensive.
fn strip_namespace(s: &str) -> &str {
    if !s.starts_with('/') {
        return s;
    }
    if let Some(comma_idx) = s.find(',') {
        // Only strip if there's no `{` or `[` between `/` and `,` (which would mean the comma is inside JSON, not a
        // namespace separator).
        let prefix = &s[..comma_idx];
        if !prefix.contains('{') && !prefix.contains('[') {
            return &s[comma_idx + 1..];
        }
    }
    s
}

/// Split off the leading run of digits as an optional ack id. Returns `(byte_index_where_payload_starts, Some(id))` or
/// `(0, None)` if no digits lead.
fn split_ack_identifier(s: &str) -> Result<(usize, Option<u64>), SocketIoError> {
    let digit_end = s.bytes().take_while(|b| b.is_ascii_digit()).count();
    if digit_end == 0 {
        return Ok((0, None));
    }
    let identifier: u64 =
        s[..digit_end].parse().map_err(|e: std::num::ParseIntError| SocketIoError::BadAckIdentifier(e.to_string()))?;
    Ok((digit_end, Some(identifier)))
}

/// Encode `40` — CONNECT to default namespace. Sent immediately after engine.io handshake completes.
pub fn encode_connect() -> &'static str {
    "0"
}

/// Convenience: just the JSON body for an event we want to emit. Not used in v1 since CLNRest is server→client only,
/// but supplied for symmetry and tests.
#[cfg(test)]
pub fn encode_event(name: &str, data: &[Value]) -> String {
    let mut arr = vec![Value::String(name.to_string())];
    arr.extend_from_slice(data);
    let body = serde_json::to_string(&arr).expect("array always serializes");
    format!("2{body}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_event_default_namespace() {
        let p = parse(r#"2["forward_event",{"in_msatoshi":1000}]"#).unwrap();
        match p {
            SocketPacket::Event { name, data } => {
                assert_eq!(name, "forward_event");
                assert_eq!(data.len(), 1);
                assert_eq!(data[0]["in_msatoshi"], 1000);
            }
            _ => panic!("got {p:?}"),
        }
    }

    #[test]
    fn parse_event_with_two_payload_args() {
        // Some socket.io emitters send multiple arguments.
        let p = parse(r#"2["test","arg1",{"x":1}]"#).unwrap();
        match p {
            SocketPacket::Event { name, data } => {
                assert_eq!(name, "test");
                assert_eq!(data, vec![json!("arg1"), json!({"x": 1})]);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn parse_event_with_ack_identifier() {
        let p = parse(r#"212["foo",{}]"#).unwrap();
        match p {
            SocketPacket::Event { name, data } => {
                assert_eq!(name, "foo");
                assert_eq!(data, vec![json!({})]);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn parse_event_with_namespace_and_ack_identifier() {
        let p = parse(r#"2/admin,42["foo"]"#).unwrap();
        match p {
            SocketPacket::Event { name, .. } => assert_eq!(name, "foo"),
            _ => panic!(),
        }
    }

    #[test]
    fn parse_event_rejects_non_array_payload() {
        let err = parse(r#"2{"foo":"bar"}"#).unwrap_err();
        assert!(matches!(err, SocketIoError::BadJson(_)));
    }

    #[test]
    fn parse_event_rejects_non_string_name() {
        let err = parse(r#"2[42,{"x":1}]"#).unwrap_err();
        assert!(matches!(err, SocketIoError::EventNameNotString));
    }

    #[test]
    fn parse_event_rejects_empty_array() {
        let err = parse(r#"2[]"#).unwrap_err();
        assert!(matches!(err, SocketIoError::BadEvent(_)));
    }

    #[test]
    fn parse_connect_no_payload() {
        let p = parse("0").unwrap();
        assert_eq!(p, SocketPacket::Connect(None));
    }

    #[test]
    fn parse_connect_with_sid_payload() {
        let p = parse(r#"0{"sid":"abc-123"}"#).unwrap();
        match p {
            SocketPacket::Connect(Some(v)) => {
                assert_eq!(v["sid"], "abc-123");
            }
            _ => panic!("got {p:?}"),
        }
    }

    #[test]
    fn parse_connect_with_namespace_then_payload() {
        // `0/admin,{"sid":"..."}` — namespace and payload
        let p = parse(r#"0/admin,{"sid":"x"}"#).unwrap();
        match p {
            SocketPacket::Connect(Some(v)) => assert_eq!(v["sid"], "x"),
            _ => panic!(),
        }
    }

    #[test]
    fn parse_disconnect() {
        assert_eq!(parse("1").unwrap(), SocketPacket::Disconnect);
    }

    #[test]
    fn parse_ack() {
        let p = parse(r#"31["result"]"#).unwrap();
        match p {
            SocketPacket::Ack { identifier, data } => {
                assert_eq!(identifier, 1);
                assert_eq!(data, vec![json!("result")]);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn parse_connect_error_with_message() {
        let p = parse(r#"4{"message":"unauthorized"}"#).unwrap();
        match p {
            SocketPacket::ConnectError(v) => assert_eq!(v["message"], "unauthorized"),
            _ => panic!(),
        }
    }

    #[test]
    fn parse_binary_event_returns_unsupported() {
        let p = parse(r#"51-["foo",{"_placeholder":true}]"#).unwrap();
        assert_eq!(p, SocketPacket::Unsupported('5'));
    }

    #[test]
    fn parse_rejects_empty() {
        assert!(matches!(parse(""), Err(SocketIoError::Empty)));
    }

    #[test]
    fn parse_rejects_unknown_type() {
        match parse("9foo") {
            Err(SocketIoError::UnknownType('9')) => {}
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn encode_connect_default_ns() {
        assert_eq!(encode_connect(), "0");
    }

    #[test]
    fn encode_event_basic() {
        let s = encode_event("hello", &[json!({"x": 1})]);
        assert_eq!(s, r#"2["hello",{"x":1}]"#);
    }

    #[test]
    fn strip_namespace_handles_default() {
        assert_eq!(strip_namespace("foo"), "foo");
        assert_eq!(strip_namespace("/admin,foo"), "foo");
        assert_eq!(strip_namespace("/x,"), "");
    }

    #[test]
    fn strip_namespace_does_not_eat_json_with_slashes() {
        // Defensive: a JSON payload like {"path":"/api"} has no leading slash so strip_namespace must not be confused.
        assert_eq!(strip_namespace(r#"{"path":"/api"}"#), r#"{"path":"/api"}"#);
    }

    #[test]
    fn split_ack_identifier_no_digits() {
        let (start, identifier) = split_ack_identifier("[\"foo\"]").unwrap();
        assert_eq!(start, 0);
        assert_eq!(identifier, None);
    }

    #[test]
    fn split_ack_identifier_extracts_number() {
        let (start, identifier) = split_ack_identifier("42[\"foo\"]").unwrap();
        assert_eq!(start, 2);
        assert_eq!(identifier, Some(42));
    }
}
