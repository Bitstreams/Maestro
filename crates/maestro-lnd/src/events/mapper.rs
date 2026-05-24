//! LND notification → [`NetworkEvent`].
//!
//! `(observer, source, payload) -> Vec<NetworkEvent>`. `source` resolves shape ambiguity (e.g. `chan_id` lives in both
//! channel and HTLC events).
//!
//! | source     | endpoint                              | maps to                         |
//! |------------|---------------------------------------|---------------------------------|
//! | `Channels` | `/v1/channels/subscribe`              | `ChannelOpened`, `ChannelClosed`|
//! | `Peers`    | `/v1/peers/subscribe`                 | `PeerConnected`/`-Disconnected` |
//! | `Blocks`   | `/v2/chainnotifier/register/blocks`   | `BlockMined`                    |
//!
//! Balance events come from transport's refresh path, not here. Daemon IDs pass through unchanged — alias resolution is
//! the engine's job. ACTIVE/INACTIVE are link-state, not lifecycle; dropped silently.

use crate::bolt2;
use crate::events::htlc_tracker::{HtlcKind, HtlcTracker, InFlight};
use crate::events::resolver::ChannelIdResolver;
use maestro_types::NetworkEvent;
use serde_json::Value;

/// Translate LND's funding outpoint (`transaction_identifier:output_index`) into the BOLT 2 channel
/// identifier — the form CLN uses natively and the one Maestro's alias map binds against. If the input isn't a
/// valid outpoint, fall back to the raw string so an unresolved event still surfaces (the engine's
/// `translate()` then passes it through). Used everywhere this mapper emits a `channel` field on a
/// `NetworkEvent`.
fn channel_field_from_outpoint(channel_point: &str) -> String {
    bolt2::channel_identifier_from_channel_point(channel_point).unwrap_or_else(|_| channel_point.to_string())
}

#[derive(Debug, Clone, Copy)]
pub enum Source {
    Channels,
    Peers,
    Blocks,
}

pub fn map(observer: &str, source: Source, payload: &Value, resolver: &ChannelIdResolver) -> Vec<NetworkEvent> {
    match source {
        Source::Channels => map_channel_event(observer, payload, resolver),
        Source::Peers => map_peer_event(observer, payload),
        Source::Blocks => map_block_event(observer, payload),
    }
}

/// Discriminated union: `{type: "OPEN_CHANNEL"|"CLOSED_CHANNEL"|...,
/// <key matching type>: {...}}`.
fn map_channel_event(observer: &str, payload: &Value, resolver: &ChannelIdResolver) -> Vec<NetworkEvent> {
    let kind = payload.get("type").and_then(Value::as_str).unwrap_or("");
    match kind {
        "OPEN_CHANNEL" => map_open_channel(observer, payload.get("open_channel"), resolver),
        "CLOSED_CHANNEL" => map_closed_channel(observer, payload.get("closed_channel"), resolver),
        "FULLY_RESOLVED_CHANNEL" => map_fully_resolved_channel(payload.get("fully_resolved_channel")),
        _ => {
            // ACTIVE/INACTIVE/PENDING_OPEN are link state, not lifecycle.
            tracing::trace!(kind, "lnd channel event ignored");
            Vec::new()
        }
    }
}

fn map_open_channel(observer: &str, channel: Option<&Value>, resolver: &ChannelIdResolver) -> Vec<NetworkEvent> {
    let Some(c) = channel else { return Vec::new() };
    // `chan_id` (string-uint64), `remote_pubkey` (hex), `capacity` (string-sat).
    let short_channel_identifier = c.get("chan_id").and_then(Value::as_str);
    let channel_point = c.get("channel_point").and_then(Value::as_str);
    let peer = c.get("remote_pubkey").and_then(Value::as_str);
    let capacity_sat =
        c.get("capacity").and_then(|v| v.as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v.as_u64()));

    // Learn the (LND `chan_id` ↔ `channel_point`) mapping if both are present.
    if let (Some(short_channel_identifier), Some(channel_point)) = (short_channel_identifier, channel_point) {
        resolver.record(short_channel_identifier, channel_point);
    }

    // Resolve to `channel_point` (canonical funding outpoint), then derive the BOLT 2 `channel_id` — the
    // cross-backend shape the engine's AliasMap is keyed by. Emitting any other shape would force-leak the
    // daemon's native identifier into events.jsonl.
    let outpoint = channel_point
        .map(str::to_string)
        .or_else(|| short_channel_identifier.map(|s| resolver.resolve(s)));

    let (Some(outpoint), Some(peer), Some(capacity_sat)) = (outpoint, peer, capacity_sat) else {
        return Vec::new();
    };
    let capacity_msat = capacity_sat.saturating_mul(1000);

    vec![NetworkEvent::ChannelOpened {
        observer: observer.to_string(),
        channel: channel_field_from_outpoint(&outpoint),
        // Source public_key filled by engine's alias map.
        source: String::new(),
        destination: peer.to_string(),
        capacity: capacity_msat,
    }]
}

fn map_closed_channel(observer: &str, summary: Option<&Value>, resolver: &ChannelIdResolver) -> Vec<NetworkEvent> {
    let Some(s) = summary else { return Vec::new() };
    // Prefer `channel_point` (canonical). Fall back to LND's `chan_id` resolved via the cache.
    let outpoint = s
        .get("channel_point")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| s.get("chan_id").and_then(Value::as_str).map(|c| resolver.resolve(c)));
    let Some(outpoint) = outpoint else { return Vec::new() };
    vec![NetworkEvent::ChannelClosed {
        observer: observer.to_string(),
        channel: channel_field_from_outpoint(&outpoint),
    }]
}

fn map_fully_resolved_channel(point: Option<&Value>) -> Vec<NetworkEvent> {
    // CLOSED_CHANNEL already emitted ChannelClosed; resolution is on-chain dust handling we don't model. Skip.
    let _ = point;
    Vec::new()
}

/// `{type: "PEER_ONLINE"|"PEER_OFFLINE", pub_key: "03..."}`.
///
/// Output-only: not read by engine state ([`maestro_types::Network`] no-ops these). Emitted to events.jsonl for
/// offline analysis of peer-visibility timing across observers.
fn map_peer_event(observer: &str, payload: &Value) -> Vec<NetworkEvent> {
    let kind = payload.get("type").and_then(Value::as_str).unwrap_or("");
    let Some(peer) = payload.get("pub_key").and_then(Value::as_str) else {
        return Vec::new();
    };
    match kind {
        "PEER_ONLINE" => vec![NetworkEvent::PeerConnected { observer: observer.to_string(), peer: peer.to_string() }],
        "PEER_OFFLINE" => {
            vec![NetworkEvent::PeerDisconnected { observer: observer.to_string(), peer: peer.to_string() }]
        }
        _ => {
            tracing::trace!(kind, "lnd peer event ignored");
            Vec::new()
        }
    }
}

/// `{hash: "<base64>", height: <int>}`. LND emits base64 for `bytes` fields over REST; we hex-encode for output to
/// match Maestro convention.
///
/// Output-only: not read by engine state ([`maestro_types::Network`] no-ops these). Emitted alongside bitcoind's
/// `BlockMined` so per-node chain-tip propagation timing can be analyzed offline.
fn map_block_event(observer: &str, payload: &Value) -> Vec<NetworkEvent> {
    let hash_b64 = payload.get("hash").and_then(Value::as_str);
    let height = payload.get("height").and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())));
    match (hash_b64, height) {
        (Some(b64), Some(h)) => {
            let hash_hex = base64_to_hex(b64).unwrap_or_else(|| b64.to_string());
            vec![NetworkEvent::BlockMined { observer: observer.to_string(), hash: hash_hex, height: h }]
        }
        _ => Vec::new(),
    }
}

/// Process one LND HtlcEvent from `/v2/router/htlcevents`. Stateful: `forward_event`s populate `tracker`,
/// `settle_event`s drain `tracker` and emit signed `BalanceDelta`s, fail events evict without emitting.
///
/// Event-type semantics:
/// - **Forward** (route through us): emit `+incoming_amt` on inbound channel AND `-outgoing_amt` on outbound.
/// - **Send** (we originated): emit `-outgoing_amt` on outbound (the inbound side isn't our channel).
/// - **Receive** (we're the destination): emit `+incoming_amt` on inbound.
pub(crate) fn map_htlc_event(
    observer: &str,
    payload: &Value,
    resolver: &ChannelIdResolver,
    tracker: &HtlcTracker,
) -> Vec<NetworkEvent> {
    let incoming_channel = payload.get("incoming_channel_id").and_then(Value::as_str);
    let incoming_htlc_identifier = payload.get("incoming_htlc_id").and_then(Value::as_str);
    let outgoing_channel = payload.get("outgoing_channel_id").and_then(Value::as_str);
    let kind = match payload.get("event_type").and_then(Value::as_str).unwrap_or("") {
        "SEND" => HtlcKind::Send,
        "RECEIVE" => HtlcKind::Receive,
        "FORWARD" => HtlcKind::Forward,
        _ => return Vec::new(),
    };

    if let Some(info) = payload.get("forward_event").and_then(|fe| fe.get("info")) {
        let in_amt = parse_msat(info.get("incoming_amt_msat"));
        let out_amt = parse_msat(info.get("outgoing_amt_msat"));
        let (Some(in_ch), Some(incoming_htlc_identifier), Some(out_ch), Some(in_amt), Some(out_amt)) =
            (incoming_channel, incoming_htlc_identifier, outgoing_channel, in_amt, out_amt)
        else {
            return Vec::new();
        };
        tracker.record(InFlight {
            kind,
            incoming_channel: in_ch.to_string(),
            outgoing_channel: out_ch.to_string(),
            incoming_amt_msat: in_amt,
            outgoing_amt_msat: out_amt,
            incoming_htlc_id: incoming_htlc_identifier.to_string(),
        });
        return Vec::new();
    }

    if payload.get("settle_event").is_some() {
        let (Some(in_ch), Some(incoming_htlc_identifier)) = (incoming_channel, incoming_htlc_identifier) else {
            return Vec::new();
        };
        let Some(in_flight) = tracker.settle(in_ch, incoming_htlc_identifier) else {
            // Missed forward_event. Reconcile will fix; drop silently.
            tracing::debug!(
                in_ch,
                incoming_htlc_identifier,
                "settle_event without cached forward — relying on reconcile"
            );
            return Vec::new();
        };
        return emit_deltas(observer, &in_flight, resolver);
    }

    if payload.get("link_fail_event").is_some() || payload.get("forward_fail_event").is_some() {
        if let (Some(in_ch), Some(incoming_htlc_identifier)) = (incoming_channel, incoming_htlc_identifier) {
            tracker.drop_failed(in_ch, incoming_htlc_identifier);
        }
        return Vec::new();
    }

    Vec::new()
}

fn emit_deltas(observer: &str, in_flight: &InFlight, resolver: &ChannelIdResolver) -> Vec<NetworkEvent> {
    // Resolver translates LND's `chan_id` (event-side) to `channel_point` (funding outpoint), then we derive
    // the BOLT 2 `channel_id` for the cross-backend identifier.
    let in_ch = channel_field_from_outpoint(&resolver.resolve(&in_flight.incoming_channel));
    let out_ch = channel_field_from_outpoint(&resolver.resolve(&in_flight.outgoing_channel));
    let in_delta = i64::try_from(in_flight.incoming_amt_msat).unwrap_or(i64::MAX);
    let out_delta = i64::try_from(in_flight.outgoing_amt_msat).unwrap_or(i64::MAX);

    match in_flight.kind {
        HtlcKind::Forward => vec![
            NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: in_ch, delta: in_delta },
            NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: out_ch, delta: -out_delta },
        ],
        HtlcKind::Send => {
            vec![NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: out_ch, delta: -out_delta }]
        }
        HtlcKind::Receive => {
            vec![NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: in_ch, delta: in_delta }]
        }
    }
}

fn parse_msat(v: Option<&Value>) -> Option<u64> {
    v.and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
}

/// Standard base64 (padded or not) → lowercase hex. Hand-rolled since we only need it for 32-byte block hashes; not
/// worth a `base64` dep.
fn base64_to_hex(s: &str) -> Option<String> {
    let bytes = decode_base64(s)?;
    Some(hex::encode(bytes))
}

fn decode_base64(s: &str) -> Option<Vec<u8>> {
    const TABLE: [i8; 256] = {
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
        let v = TABLE[c as usize];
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Most mapper tests don't care about `chan_id` translation — they pass an empty resolver so identifiers
    /// pass through unchanged. Tests that exercise the `chan_id` → `channel_point` path construct a resolver
    /// and pre-record.
    fn empty_resolver() -> ChannelIdResolver {
        ChannelIdResolver::new()
    }

    #[test]
    fn open_channel_emits_with_msat_conversion() {
        let p = json!({
            "type": "OPEN_CHANNEL",
            "open_channel": {
                "chan_id": "12345",
                "remote_pubkey": "03peer",
                "capacity": "1000",
                "local_balance": "500",
            }
        });
        let evs = map("alice", Source::Channels, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::ChannelOpened { channel, destination, capacity, .. } => {
                assert_eq!(channel, "12345");
                assert_eq!(destination, "03peer");
                assert_eq!(*capacity, 1_000_000); // sat → msat
            }
            _ => panic!(),
        }
    }

    #[test]
    fn open_channel_handles_numeric_capacity() {
        // some LND versions / fields emit capacity as number not string
        let p = json!({
            "type": "OPEN_CHANNEL",
            "open_channel": {"chan_id": "1", "remote_pubkey": "p", "capacity": 5000}
        });
        let evs = map("alice", Source::Channels, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::ChannelOpened { capacity, .. } => assert_eq!(*capacity, 5_000_000),
            _ => panic!(),
        }
    }

    #[test]
    fn open_channel_prefers_channel_point_over_chan_id() {
        // When LND includes channel_point in the OPEN_CHANNEL notification, the emitted event keys on the
        // BOLT 2 `channel_id` derived from the funding outpoint — that's the cross-backend identifier the
        // engine's AliasMap is bound on. The raw outpoint never reaches NetworkEvent.
        let p = json!({
            "type": "OPEN_CHANNEL",
            "open_channel": {
                "chan_id": "12345",
                "channel_point": "0011223344556677889900aabbccddeeff00112233445566778899aabbccddee:1",
                "remote_pubkey": "03peer",
                "capacity": "1000",
            }
        });
        let evs = map("alice", Source::Channels, &p, &empty_resolver());
        match &evs[0] {
            NetworkEvent::ChannelOpened { channel, .. } => {
                // Reverse the `funding_txid` bytes (display BE → internal LE), then XOR last 2 with
                // `output_index`=1 big-endian (low byte 0x00→0x01).
                assert_eq!(channel, "eeddccbbaa99887766554433221100ffeeddccbbaa0099887766554433221101");
            }
            _ => panic!(),
        }
    }

    #[test]
    fn open_channel_records_chan_id_to_channel_point_mapping() {
        // After an OPEN_CHANNEL with both, a later event keyed by `chan_id` (e.g. an HTLC event) should resolve.
        let r = ChannelIdResolver::new();
        let p = json!({
            "type": "OPEN_CHANNEL",
            "open_channel": {
                "chan_id": "12345",
                "channel_point": "deadbeef:0",
                "remote_pubkey": "03peer",
                "capacity": "1000",
            }
        });
        let _ = map("alice", Source::Channels, &p, &r);
        assert_eq!(r.resolve("12345"), "deadbeef:0");
    }

    #[test]
    fn open_channel_missing_field_emits_nothing() {
        let p = json!({
            "type": "OPEN_CHANNEL",
            "open_channel": {"chan_id": "1"}
        });
        assert!(map("a", Source::Channels, &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn closed_channel_uses_chan_identifier() {
        let p = json!({
            "type": "CLOSED_CHANNEL",
            "closed_channel": {"chan_id": "12345"}
        });
        let evs = map("a", Source::Channels, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::ChannelClosed { channel, .. } => assert_eq!(channel, "12345"),
            _ => panic!(),
        }
    }

    #[test]
    fn closed_channel_falls_back_to_channel_point() {
        let p = json!({
            "type": "CLOSED_CHANNEL",
            "closed_channel": {"channel_point": "abc:0"}
        });
        let evs = map("a", Source::Channels, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
    }

    #[test]
    fn active_inactive_channel_silenced() {
        for kind in &["ACTIVE_CHANNEL", "INACTIVE_CHANNEL", "PENDING_OPEN_CHANNEL"] {
            let p = json!({"type": *kind, "active_channel": {"funding_txid_str": "x"}});
            assert!(map("a", Source::Channels, &p, &empty_resolver()).is_empty(), "kind={kind}");
        }
    }

    #[test]
    fn fully_resolved_silenced() {
        let p = json!({
            "type": "FULLY_RESOLVED_CHANNEL",
            "fully_resolved_channel": {"funding_txid_str": "x", "output_index": 0}
        });
        assert!(map("a", Source::Channels, &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn unknown_channel_type_silenced() {
        let p = json!({"type": "WHATEVER_CHANNEL", "some_channel": {}});
        assert!(map("a", Source::Channels, &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn peer_online_emits_peer_connected() {
        let p = json!({"type": "PEER_ONLINE", "pub_key": "03peer"});
        let evs = map("alice", Source::Peers, &p, &empty_resolver());
        assert_eq!(evs, vec![NetworkEvent::PeerConnected { observer: "alice".into(), peer: "03peer".into() }]);
    }

    #[test]
    fn peer_offline_emits_peer_disconnected() {
        let p = json!({"type": "PEER_OFFLINE", "pub_key": "03peer"});
        let evs = map("alice", Source::Peers, &p, &empty_resolver());
        match &evs[0] {
            NetworkEvent::PeerDisconnected { peer, .. } => assert_eq!(peer, "03peer"),
            _ => panic!(),
        }
    }

    #[test]
    fn peer_event_missing_public_key_emits_nothing() {
        let p = json!({"type": "PEER_ONLINE"});
        assert!(map("a", Source::Peers, &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn block_event_decodes_base64_hash() {
        // 32 bytes of 0x00..1f, base64-encoded
        let bytes: Vec<u8> = (0u8..32).collect();
        use base64_test_helper::encode as b64encode;
        let b64 = b64encode(&bytes);
        let p = json!({"hash": b64, "height": 100});
        let evs = map("a", Source::Blocks, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::BlockMined { hash, height, .. } => {
                assert_eq!(*height, 100);
                assert_eq!(hash, &hex::encode(&bytes));
            }
            _ => panic!(),
        }
    }

    #[test]
    fn block_event_handles_string_height() {
        let p = json!({"hash": "AA==", "height": "42"});
        let evs = map("a", Source::Blocks, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::BlockMined { height, .. } => assert_eq!(*height, 42),
            _ => panic!(),
        }
    }

    #[test]
    fn block_event_passes_through_invalid_base64() {
        // If we can't decode, fall back to the original string so downstream still sees something distinguishable.
        let p = json!({"hash": "not!base64!", "height": 1});
        let evs = map("a", Source::Blocks, &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::BlockMined { hash, .. } => assert_eq!(hash, "not!base64!"),
            _ => panic!(),
        }
    }

    #[test]
    fn block_event_missing_field_emits_nothing() {
        assert!(map("a", Source::Blocks, &json!({"hash": "AA=="}), &empty_resolver()).is_empty());
        assert!(map("a", Source::Blocks, &json!({"height": 1}), &empty_resolver()).is_empty());
    }

    #[test]
    fn decode_base64_basic() {
        assert_eq!(decode_base64("AA=="), Some(vec![0]));
        assert_eq!(decode_base64("AAA="), Some(vec![0, 0]));
        assert_eq!(decode_base64("AAAA"), Some(vec![0, 0, 0]));
        // "Hello"
        assert_eq!(decode_base64("SGVsbG8="), Some(b"Hello".to_vec()));
    }

    #[test]
    fn decode_base64_rejects_invalid() {
        assert!(decode_base64("not!").is_none());
        assert!(decode_base64("aa@").is_none());
    }

    /// Test-only base64 encoder so we don't depend on a base64 crate just to round-trip in tests.
    mod base64_test_helper {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

        pub fn encode(data: &[u8]) -> String {
            let mut out = String::new();
            for chunk in data.chunks(3) {
                let b0 = chunk[0];
                let b1 = chunk.get(1).copied().unwrap_or(0);
                let b2 = chunk.get(2).copied().unwrap_or(0);
                out.push(ALPHABET[(b0 >> 2) as usize] as char);
                out.push(ALPHABET[((b0 & 0b11) << 4 | b1 >> 4) as usize] as char);
                if chunk.len() >= 2 {
                    out.push(ALPHABET[((b1 & 0b1111) << 2 | b2 >> 6) as usize] as char);
                } else {
                    out.push('=');
                }
                if chunk.len() >= 3 {
                    out.push(ALPHABET[(b2 & 0b111111) as usize] as char);
                } else {
                    out.push('=');
                }
            }
            out
        }
    }
}
