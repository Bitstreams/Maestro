//! Engine.IO v4 (text frames only).
//!
//! One packet per WS text frame: first char = type digit `0`-`6`, rest is raw text payload. WS-only: no long-polling or
//! binary frames (CLNRest is localhost regtest, that machinery is overkill).
//!
//! Spec: <https://github.com/socketio/engine.io-protocol/tree/v4>

use serde::Deserialize;

#[derive(Debug, Clone, PartialEq)]
pub enum EnginePacket {
    /// `0<json>` — server handshake.
    Open(OpenPayload),
    /// `1` — close. Either side; treated as hangup.
    Close,
    /// `2` — server ping. (v4 flipped from v3: server pings, client pongs.)
    Ping,
    /// `3` — pong, our reply to `Ping`.
    Pong,
    /// `4<text>` — Socket.IO packet body.
    Message(String),
    /// `5` — polling→ws upgrade. Shouldn't appear (we open ws directly); ignore.
    Upgrade,
    /// `6` — noop, used to flush a poll. Ignore.
    Noop,
}

/// Subset of the `0` handshake payload we care about.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct OpenPayload {
    #[serde(rename = "sid")]
    pub session_identifier: String,
    /// ms; server pings after this much idle.
    #[serde(rename = "pingInterval")]
    pub ping_interval: u64,
    /// ms; pong deadline from server's perspective (and our watchdog bound).
    #[serde(rename = "pingTimeout")]
    pub ping_timeout: u64,
}

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum EngineIoError {
    #[error("empty engine.io frame")]
    Empty,
    #[error("unknown engine.io packet type: {0:?}")]
    UnknownType(char),
    #[error("malformed open payload: {0}")]
    BadOpen(String),
}

/// One packet per WS frame; polling-mode `\x1e` separator doesn't apply.
pub fn parse(frame: &str) -> Result<EnginePacket, EngineIoError> {
    let mut chars = frame.chars();
    let kind = chars.next().ok_or(EngineIoError::Empty)?;
    let body = &frame[kind.len_utf8()..];
    match kind {
        '0' => {
            let payload: OpenPayload = serde_json::from_str(body).map_err(|e| EngineIoError::BadOpen(e.to_string()))?;
            Ok(EnginePacket::Open(payload))
        }
        '1' => Ok(EnginePacket::Close),
        '2' => Ok(EnginePacket::Ping),
        '3' => Ok(EnginePacket::Pong),
        '4' => Ok(EnginePacket::Message(body.to_string())),
        '5' => Ok(EnginePacket::Upgrade),
        '6' => Ok(EnginePacket::Noop),
        c => Err(EngineIoError::UnknownType(c)),
    }
}

/// We only ever send `3` (pong) and a wrapped Socket.IO `40` (connect).
pub fn encode_pong() -> &'static str {
    "3"
}

/// Wrap a Socket.IO payload as an Engine.IO message frame.
pub fn encode_message(socket_io_body: &str) -> String {
    format!("4{socket_io_body}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_open_with_well_formed_payload() {
        let frame = r#"0{"sid":"abc","upgrades":[],"pingInterval":25000,"pingTimeout":20000}"#;
        let p = parse(frame).unwrap();
        let EnginePacket::Open(payload) = p else {
            panic!("expected Open");
        };
        assert_eq!(payload.session_identifier, "abc");
        assert_eq!(payload.ping_interval, 25000);
        assert_eq!(payload.ping_timeout, 20000);
    }

    #[test]
    fn parse_open_tolerates_extra_fields() {
        // CLNRest may add fields we don't model.
        let frame = r#"0{"sid":"abc","upgrades":["polling"],"pingInterval":1000,"pingTimeout":500,"maxPayload":1000000,"future":"unknown"}"#;
        match parse(frame).unwrap() {
            EnginePacket::Open(p) => assert_eq!(p.session_identifier, "abc"),
            _ => panic!(),
        }
    }

    #[test]
    fn parse_open_rejects_bad_json() {
        let frame = r#"0{not json"#;
        let err = parse(frame).unwrap_err();
        assert!(matches!(err, EngineIoError::BadOpen(_)));
    }

    #[test]
    fn parse_simple_packet_types() {
        assert_eq!(parse("1").unwrap(), EnginePacket::Close);
        assert_eq!(parse("2").unwrap(), EnginePacket::Ping);
        assert_eq!(parse("3").unwrap(), EnginePacket::Pong);
        assert_eq!(parse("5").unwrap(), EnginePacket::Upgrade);
        assert_eq!(parse("6").unwrap(), EnginePacket::Noop);
    }

    #[test]
    fn parse_message_extracts_payload() {
        let p = parse(r#"42["hello",{"x":1}]"#).unwrap();
        match p {
            EnginePacket::Message(s) => assert_eq!(s, r#"2["hello",{"x":1}]"#),
            _ => panic!(),
        }
    }

    #[test]
    fn parse_message_with_empty_body() {
        // 4 alone is "message with empty payload" — degenerate but legal.
        let p = parse("4").unwrap();
        match p {
            EnginePacket::Message(s) => assert_eq!(s, ""),
            _ => panic!(),
        }
    }

    #[test]
    fn parse_rejects_empty_frame() {
        assert!(matches!(parse(""), Err(EngineIoError::Empty)));
    }

    #[test]
    fn parse_rejects_unknown_type() {
        // '7' is not assigned in v4
        match parse("7whatever") {
            Err(EngineIoError::UnknownType('7')) => {}
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn encode_pong_is_single_three() {
        assert_eq!(encode_pong(), "3");
    }

    #[test]
    fn encode_message_prefixes_with_four() {
        assert_eq!(encode_message("0/"), "40/");
        assert_eq!(encode_message(r#"2["hi"]"#), r#"42["hi"]"#);
    }

    #[test]
    fn parse_handles_unicode_in_message() {
        let p = parse(r#"42["hello","🚀"]"#).unwrap();
        match p {
            EnginePacket::Message(s) => assert_eq!(s, r#"2["hello","🚀"]"#),
            _ => panic!(),
        }
    }
}
