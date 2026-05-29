//! CLN notification → [`NetworkEvent`]. `observer` is the local node alias.
//!
//! | event                     | mapping                                                                  |
//! |---------------------------|--------------------------------------------------------------------------|
//! | `connect` / `disconnect`  | `PeerConnected` / `PeerDisconnected`                                     |
//! | `channel_opened`          | `ChannelOpened`                                                          |
//! | `channel_state_changed`   | `ChannelClosed` (terminal states only)                                   |
//! | `block_added`             | `BlockMined`                                                             |
//! | `forward_event` (settled) | two `BalanceDelta`s (debit in, credit out) — **iff bookkeeper is OFF**   |
//! | `coin_movement` (channel) | one `BalanceDelta` per channel-account — **iff bookkeeper is ON**        |
//!
//! `invoice_payment`/`sendpay_*` are ignored: `coin_movement` covers them when bookkeeper is on; without bookkeeper
//! they'd duplicate `forward_event`'s incomplete picture.

use crate::events::resolver::ChannelIdentifierResolver;
use maestro_types::NetworkEvent;
use serde_json::Value;

pub fn map(observer: &str, name: &str, payload: &Value, resolver: &ChannelIdentifierResolver) -> Vec<NetworkEvent> {
    match name {
        "connect" => map_connect(observer, payload),
        "disconnect" => map_disconnect(observer, payload),
        "channel_opened" => map_channel_opened(observer, payload, resolver),
        "channel_state_changed" => map_channel_state_changed(observer, payload, resolver),
        "block_added" => map_block_added(observer, payload),
        "forward_event" => {
            // Bookkeeper's `coin_movement` covers this forward in both directions, so emitting here would
            // double-count balance state and inflate channels beyond capacity.
            if resolver.bookkeeper_active() { Vec::new() } else { map_forward_event(observer, payload, resolver) }
        }
        "coin_movement" => {
            // Without bookkeeper the daemon shouldn't emit this at all; suppress defensively so a
            // misconfigured daemon can't sneak past the detection probe.
            if resolver.bookkeeper_active() { map_coin_movement(observer, payload, resolver) } else { Vec::new() }
        }
        _ => {
            tracing::trace!(name, "cln notification ignored (unmapped)");
            Vec::new()
        }
    }
}

fn map_connect(observer: &str, payload: &Value) -> Vec<NetworkEvent> {
    let Some(peer) = payload.get("id").and_then(Value::as_str) else {
        return Vec::new();
    };
    vec![NetworkEvent::PeerConnected { observer: observer.to_string(), peer: peer.to_string() }]
}

fn map_disconnect(observer: &str, payload: &Value) -> Vec<NetworkEvent> {
    let Some(peer) = payload.get("id").and_then(Value::as_str) else {
        return Vec::new();
    };
    vec![NetworkEvent::PeerDisconnected { observer: observer.to_string(), peer: peer.to_string() }]
}

fn map_channel_opened(observer: &str, payload: &Value, resolver: &ChannelIdentifierResolver) -> Vec<NetworkEvent> {
    let peer = payload.get("id").and_then(Value::as_str);
    let channel_identifier = payload.get("channel_id").and_then(Value::as_str);
    let funding_transaction_identifier = payload.get("funding_txid").and_then(Value::as_str);
    // Learn any identifier-pair the payload exposes. CLN's notification typically carries `channel_id`
    // (canonical, what `fundchannel` returned and what the engine bound) plus `funding_txid`, and sometimes
    // `short_channel_id` once gossip has confirmed.
    if let Some(channel_identifier) = channel_identifier {
        if let Some(short_channel_identifier) = payload.get("short_channel_id").and_then(Value::as_str) {
            resolver.record(short_channel_identifier, channel_identifier);
        }
        if let Some(funding_transaction_identifier) = funding_transaction_identifier {
            resolver.record(funding_transaction_identifier, channel_identifier);
        }
    }
    let capacity =
        payload.get("funding_msat").or_else(|| payload.get("amount")).and_then(Value::as_u64).or_else(|| {
            payload
                .get("funding_msat")
                .or_else(|| payload.get("amount"))
                .and_then(Value::as_str)
                .and_then(parse_msat_string)
        });

    // Prefer the canonical `channel_id` (matches the alias map). Fall back to `funding_txid` resolved
    // through the cache, then to the raw `funding_txid` as a last resort. Either way, the engine's
    // `translate()` then maps this to the bound user alias and drops the event (ChannelOpened from a daemon
    // is already covered by the synthetic event bring-up emits with full source/destination).
    let identifier =
        channel_identifier.map(str::to_string).or_else(|| funding_transaction_identifier.map(|t| resolver.resolve(t)));
    let (Some(peer), Some(identifier), Some(capacity)) = (peer, identifier, capacity) else {
        return Vec::new();
    };

    vec![NetworkEvent::ChannelOpened {
        observer: observer.to_string(),
        channel: identifier,
        // Source filled in by engine's alias map.
        source: String::new(),
        destination: peer.to_string(),
        capacity,
    }]
}

fn map_channel_state_changed(
    observer: &str,
    payload: &Value,
    resolver: &ChannelIdentifierResolver,
) -> Vec<NetworkEvent> {
    // Cache the alternate-shape → canonical mapping whenever the payload carries both identifiers, regardless
    // of state. This is the most reliable population path for the resolver: every channel passes through
    // CHANNELD_NORMAL (and later states) and the payload then carries both shapes.
    if let (Some(short_channel_identifier), Some(channel_identifier)) =
        (payload.get("short_channel_id").and_then(Value::as_str), payload.get("channel_id").and_then(Value::as_str))
    {
        resolver.record(short_channel_identifier, channel_identifier);
    }

    let Some(new_state) = payload.get("new_state").and_then(Value::as_str) else {
        return Vec::new();
    };
    let is_terminal = matches!(new_state, "ONCHAIN" | "CLOSED" | "FUNDING_SPEND_SEEN" | "AWAITING_UNILATERAL");
    if !is_terminal {
        return Vec::new();
    }

    // Prefer the channel identifier (canonical, what we bound). Fall back to `short_channel_id` resolved
    // through the cache.
    let identifier = payload
        .get("channel_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| payload.get("short_channel_id").and_then(Value::as_str).map(|s| resolver.resolve(s)));

    let Some(identifier) = identifier else { return Vec::new() };
    vec![NetworkEvent::ChannelClosed { observer: observer.to_string(), channel: identifier }]
}

/// Output-only: not read by engine state ([`maestro_types::Network`] no-ops these). Emitted alongside bitcoind's
/// `BlockMined` so per-node chain-tip propagation timing can be analyzed offline.
fn map_block_added(observer: &str, payload: &Value) -> Vec<NetworkEvent> {
    let hash = payload.get("hash").and_then(Value::as_str);
    let height = payload.get("height").and_then(Value::as_u64);
    match (hash, height) {
        (Some(h), Some(n)) => {
            vec![NetworkEvent::BlockMined { observer: observer.to_string(), hash: h.to_string(), height: n }]
        }
        _ => Vec::new(),
    }
}

/// Settled `forward_event`: from our perspective, balance on `in_channel` goes UP by `in_msat`, balance on
/// `out_channel` goes DOWN by `out_msat`. (`fee_msat = in_msat - out_msat`.) Sample payload:
///
/// ```json
/// { "payment_hash": "...", "in_channel": "103x2x1", "out_channel": "103x1x1",
///  "in_msat": 100001001, "out_msat": 100000000, "fee_msat": 1001,
///  "status": "settled", "resolved_time": 1560696342.556 }
/// ```
fn map_forward_event(observer: &str, payload: &Value, resolver: &ChannelIdentifierResolver) -> Vec<NetworkEvent> {
    // CLN sometimes wraps under the event name, sometimes not.
    let inner = payload.get("forward_event").unwrap_or(payload);

    let status = inner.get("status").and_then(Value::as_str);
    if status != Some("settled") {
        // offered/local_failed/failed: no real delta.
        return Vec::new();
    }

    let in_channel = inner.get("in_channel").and_then(Value::as_str);
    let out_channel = inner.get("out_channel").and_then(Value::as_str);
    let in_msat = msat_field(inner.get("in_msat"));
    let out_msat = msat_field(inner.get("out_msat"));

    let (Some(in_ch), Some(out_ch), Some(in_msat), Some(out_msat)) = (in_channel, out_channel, in_msat, out_msat)
    else {
        return Vec::new();
    };

    // CLN's `forward_event` keys channels by `short_channel_id`, but the engine bound the channel identifier
    // at open. Translate before emitting so the alias map resolves cleanly.
    let in_ch = resolver.resolve(in_ch);
    let out_ch = resolver.resolve(out_ch);

    // Saturate absurd msat values to i64::MAX rather than panic.
    let in_delta = i64::try_from(in_msat).unwrap_or(i64::MAX);
    let out_delta = i64::try_from(out_msat).unwrap_or(i64::MAX);

    vec![
        NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: in_ch, delta: in_delta },
        NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: out_ch, delta: -out_delta },
    ]
}

/// Bookkeeper plugin event. `channel_mvt` only (skip `chain_mvt`, that's the on-chain wallet). One `BalanceDelta` per
/// event with `delta = credit - debit`. Sample payload:
///
/// ```json
/// { "type": "channel_mvt", "account_id": "<scid|channel_id>",
///  "credit_msat": 1000, "debit_msat": 0, "primary_tag": "routed",
///  "timestamp": 1700000000 }
/// ```
fn map_coin_movement(observer: &str, payload: &Value, resolver: &ChannelIdentifierResolver) -> Vec<NetworkEvent> {
    let kind = payload.get("type").and_then(Value::as_str);
    if kind != Some("channel_mvt") {
        return Vec::new();
    }

    let Some(account) = payload.get("account_id").and_then(Value::as_str) else {
        return Vec::new();
    };
    // `account_id` may be the scid or the channel identifier depending on CLN's state. Normalize to the
    // canonical channel identifier.
    let account = resolver.resolve(account);
    let credit = msat_field(payload.get("credit_msat")).unwrap_or(0);
    let debit = msat_field(payload.get("debit_msat")).unwrap_or(0);

    let credit_i = i64::try_from(credit).unwrap_or(i64::MAX);
    let debit_i = i64::try_from(debit).unwrap_or(i64::MAX);
    let delta = credit_i.saturating_sub(debit_i);
    if delta == 0 {
        return Vec::new();
    }

    vec![NetworkEvent::BalanceDelta { observer: observer.to_string(), channel: account, delta }]
}

fn msat_field(v: Option<&Value>) -> Option<u64> {
    v.and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(parse_msat_string)))
}

fn parse_msat_string(s: &str) -> Option<u64> {
    s.strip_suffix("msat").unwrap_or(s).parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Test helper: most tests don't care about resolver behavior — they pass an empty one so any identifier
    /// passes through unchanged. The few tests that exercise the `short_channel_id` → channel-identifier
    /// translation
    /// construct their own resolver with pre-recorded mappings.
    ///
    /// Default has `bookkeeper_active = false`, which exercises the `forward_event` path. Tests that probe
    /// `coin_movement` behavior use [`bookkeeper_on_resolver`] instead.
    fn empty_resolver() -> ChannelIdentifierResolver {
        ChannelIdentifierResolver::new()
    }

    /// Test helper for tests that exercise the `coin_movement` path — flips `bookkeeper_active` to true so the
    /// gate in `map` lets the dispatch through.
    fn bookkeeper_on_resolver() -> ChannelIdentifierResolver {
        let r = ChannelIdentifierResolver::new();
        r.set_bookkeeper_active(true);
        r
    }

    #[test]
    fn connect_emits_peer_connected() {
        let p = json!({"id": "03abc", "direction": "in"});
        let evs = map("alice", "connect", &p, &empty_resolver());
        assert_eq!(evs, vec![NetworkEvent::PeerConnected { observer: "alice".into(), peer: "03abc".into() }]);
    }

    #[test]
    fn connect_without_id_emits_nothing() {
        assert!(map("alice", "connect", &json!({"direction": "in"}), &empty_resolver()).is_empty());
    }

    #[test]
    fn disconnect_emits_peer_disconnected() {
        let p = json!({"id": "03abc"});
        let evs = map("alice", "disconnect", &p, &empty_resolver());
        match &evs[0] {
            NetworkEvent::PeerDisconnected { peer, .. } => assert_eq!(peer, "03abc"),
            _ => panic!(),
        }
    }

    #[test]
    fn channel_opened_prefers_channel_id_over_funding_txid() {
        // Modern CLN includes both. The engine's AliasMap is bound to channel_id (what `fundchannel` returned),
        // so the event must key on `channel_id` or it'll create a ghost record in Network.
        let p = json!({
            "id": "03peer",
            "funding_msat": 1_000_000_u64,
            "funding_txid": "deadbeef",
            "channel_id": "cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe",
        });
        let evs = map("alice", "channel_opened", &p, &empty_resolver());
        match &evs[0] {
            NetworkEvent::ChannelOpened { channel, destination, capacity, .. } => {
                assert_eq!(channel, "cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe");
                assert_eq!(destination, "03peer");
                assert_eq!(*capacity, 1_000_000);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn channel_opened_falls_back_to_funding_txid_when_channel_id_absent() {
        // Older CLN payloads omit `channel_id` at open time. Without a resolver hit, we have to use `funding_txid`
        // and accept the engine will treat it as unresolved.
        let p = json!({
            "id": "03peer",
            "funding_msat": 1_000_000_u64,
            "funding_txid": "deadbeef",
        });
        let evs = map("alice", "channel_opened", &p, &empty_resolver());
        match &evs[0] {
            NetworkEvent::ChannelOpened { channel, destination, capacity, .. } => {
                assert_eq!(channel, "deadbeef");
                assert_eq!(destination, "03peer");
                assert_eq!(*capacity, 1_000_000);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn channel_opened_resolves_funding_txid_via_cache_when_channel_id_absent() {
        // `funding_txid` alone in payload, but resolver already knows the (`funding_txid` → `channel_id`)
        // mapping from an earlier event. Must emit keyed by `channel_id`.
        let r = ChannelIdentifierResolver::new();
        r.record("deadbeef", "cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe");
        let p = json!({
            "id": "03peer",
            "funding_msat": 1_000_000_u64,
            "funding_txid": "deadbeef",
        });
        let evs = map("alice", "channel_opened", &p, &r);
        match &evs[0] {
            NetworkEvent::ChannelOpened { channel, .. } => {
                assert_eq!(channel, "cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe");
            }
            _ => panic!(),
        }
    }

    #[test]
    fn channel_opened_records_txid_to_channel_id_mapping_for_future_events() {
        // After a `channel_opened` with both identifiers, a later `forward_event` keyed by `funding_txid`
        // should resolve.
        let r = ChannelIdentifierResolver::new();
        let p = json!({
            "id": "03peer",
            "funding_msat": 1_000_000_u64,
            "funding_txid": "deadbeef",
            "channel_id": "cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe",
        });
        let _ = map("alice", "channel_opened", &p, &r);
        assert_eq!(r.resolve("deadbeef"), "cafebabecafebabecafebabecafebabecafebabecafebabecafebabecafebabe");
    }

    #[test]
    fn channel_opened_with_string_msat() {
        let p = json!({
            "id": "03peer",
            "funding_msat": "1000msat",
            "funding_txid": "feedface",
        });
        let evs = map("alice", "channel_opened", &p, &empty_resolver());
        match &evs[0] {
            NetworkEvent::ChannelOpened { capacity, .. } => assert_eq!(*capacity, 1000),
            _ => panic!(),
        }
    }

    #[test]
    fn channel_state_changed_terminal_states() {
        for state in &["ONCHAIN", "CLOSED", "FUNDING_SPEND_SEEN", "AWAITING_UNILATERAL"] {
            let p = json!({"short_channel_id": "100x1x0", "new_state": *state});
            let evs = map("alice", "channel_state_changed", &p, &empty_resolver());
            assert_eq!(evs.len(), 1, "state {state}");
        }
    }

    #[test]
    fn channel_state_changed_non_terminal() {
        for state in &["CHANNELD_NORMAL", "OPENINGD"] {
            let p = json!({"short_channel_id": "100x1x0", "new_state": *state});
            assert!(map("a", "channel_state_changed", &p, &empty_resolver()).is_empty());
        }
    }

    #[test]
    fn block_added_emits() {
        let p = json!({"hash": "00abcd", "height": 142});
        let evs = map("a", "block_added", &p, &empty_resolver());
        assert_eq!(evs.len(), 1);
    }

    #[test]
    fn forward_event_settled_emits_two_deltas() {
        let p = json!({
            "payment_hash": "deadbeef",
            "in_channel": "100x1x0",
            "out_channel": "200x1x0",
            "in_msat": 100_001_001_u64,
            "out_msat": 100_000_000_u64,
            "fee_msat": 1001,
            "status": "settled",
            "resolved_time": 1700000000.5,
        });
        let evs = map("alice", "forward_event", &p, &empty_resolver());
        assert_eq!(evs.len(), 2);

        // First: in_channel credit
        match &evs[0] {
            NetworkEvent::BalanceDelta { channel, delta, .. } => {
                assert_eq!(channel, "100x1x0");
                assert_eq!(*delta, 100_001_001);
            }
            _ => panic!("e0={:?}", evs[0]),
        }
        // Second: out_channel debit
        match &evs[1] {
            NetworkEvent::BalanceDelta { channel, delta, .. } => {
                assert_eq!(channel, "200x1x0");
                assert_eq!(*delta, -100_000_000);
            }
            _ => panic!("e1={:?}", evs[1]),
        }
    }

    #[test]
    fn forward_event_settled_unwraps_outer_envelope() {
        // CLN's notification typically wraps the payload as {"forward_event": {...}}. The mapper accepts both.
        let p = json!({
            "forward_event": {
                "payment_hash": "abc",
                "in_channel": "1x1x1",
                "out_channel": "2x2x2",
                "in_msat": 1000,
                "out_msat": 999,
                "status": "settled",
                "resolved_time": 1.0,
            }
        });
        let evs = map("alice", "forward_event", &p, &empty_resolver());
        assert_eq!(evs.len(), 2);
    }

    #[test]
    fn forward_event_offered_emits_nothing() {
        let p = json!({
            "payment_hash": "x",
            "in_channel": "a",
            "out_channel": "b",
            "in_msat": 100,
            "out_msat": 99,
            "status": "offered",
        });
        assert!(map("alice", "forward_event", &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn forward_event_failed_emits_nothing() {
        for status in &["failed", "local_failed"] {
            let p = json!({
                "payment_hash": "x",
                "in_channel": "a",
                "out_channel": "b",
                "in_msat": 100,
                "out_msat": 99,
                "status": *status,
            });
            assert!(map("alice", "forward_event", &p, &empty_resolver()).is_empty(), "status={status}");
        }
    }

    #[test]
    fn forward_event_handles_msat_strings() {
        let p = json!({
            "payment_hash": "ph",
            "in_channel": "a",
            "out_channel": "b",
            "in_msat": "1000msat",
            "out_msat": "999msat",
            "status": "settled",
            "resolved_time": 1.0,
        });
        let evs = map("alice", "forward_event", &p, &empty_resolver());
        assert_eq!(evs.len(), 2);
    }

    #[test]
    fn forward_event_missing_field_emits_nothing() {
        // missing in_channel
        let p = json!({
            "payment_hash": "ph",
            "out_channel": "b",
            "in_msat": 100,
            "out_msat": 99,
            "status": "settled",
        });
        assert!(map("alice", "forward_event", &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn coin_movement_channel_emits_delta() {
        let p = json!({
            "type": "channel_mvt",
            "account_id": "100x1x0",
            "credit_msat": 5_000_u64,
            "debit_msat": 0,
            "primary_tag": "routed",
            "timestamp": 1700000000_u64,
        });
        let evs = map("alice", "coin_movement", &p, &bookkeeper_on_resolver());
        assert_eq!(evs.len(), 1);
        match &evs[0] {
            NetworkEvent::BalanceDelta { channel, delta, .. } => {
                assert_eq!(channel, "100x1x0");
                assert_eq!(*delta, 5_000);
            }
            _ => panic!(),
        }
    }

    #[test]
    fn coin_movement_debit_only_emits_negative_delta() {
        let p = json!({
            "type": "channel_mvt",
            "account_id": "100x1x0",
            "credit_msat": 0,
            "debit_msat": 1_000_u64,
            "primary_tag": "routed",
            "timestamp": 1,
        });
        let evs = map("a", "coin_movement", &p, &bookkeeper_on_resolver());
        match &evs[0] {
            NetworkEvent::BalanceDelta { delta, .. } => assert_eq!(*delta, -1_000),
            _ => panic!(),
        }
    }

    #[test]
    fn coin_movement_zero_net_delta_emits_nothing() {
        let p = json!({
            "type": "channel_mvt",
            "account_id": "x",
            "credit_msat": 5,
            "debit_msat": 5,
            "primary_tag": "x",
            "timestamp": 1,
        });
        assert!(map("a", "coin_movement", &p, &bookkeeper_on_resolver()).is_empty());
    }

    #[test]
    fn coin_movement_chain_mvt_ignored() {
        // chain_mvt is on-chain wallet, not channel — skip.
        let p = json!({
            "type": "chain_mvt",
            "account_id": "wallet",
            "credit_msat": 100,
            "debit_msat": 0,
            "primary_tag": "deposit",
        });
        assert!(map("a", "coin_movement", &p, &bookkeeper_on_resolver()).is_empty());
    }

    // ---------- bookkeeper-active gating: prevents double-counting of forwarded HTLCs ----------

    /// When bookkeeper is on, `coin_movement` is authoritative and `forward_event` would double-count;
    /// the gate in `map` suppresses `forward_event` mapping.
    #[test]
    fn forward_event_suppressed_when_bookkeeper_active() {
        let p = json!({
            "payment_hash": "deadbeef",
            "in_channel": "100x1x0",
            "out_channel": "200x1x0",
            "in_msat": 100_001_001_u64,
            "out_msat": 100_000_000_u64,
            "fee_msat": 1001,
            "status": "settled",
            "resolved_time": 1700000000.5,
        });
        assert!(map("alice", "forward_event", &p, &bookkeeper_on_resolver()).is_empty());
    }

    /// Complement: when bookkeeper is off, the daemon shouldn't be emitting `coin_movement` at all, but if it
    /// somehow does (misconfiguration, plugin loaded mid-run), the gate suppresses it. Belt and braces.
    #[test]
    fn coin_movement_suppressed_when_bookkeeper_inactive() {
        let p = json!({
            "type": "channel_mvt",
            "account_id": "100x1x0",
            "credit_msat": 5_000_u64,
            "debit_msat": 0,
            "primary_tag": "routed",
            "timestamp": 1700000000_u64,
        });
        assert!(map("alice", "coin_movement", &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn invoice_payment_emits_nothing() {
        // Mapper deliberately ignores; coin_movement covers receives.
        let p = json!({"label":"l","preimage":"abcd","msat": 50_000});
        assert!(map("a", "invoice_payment", &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn sendpay_success_emits_nothing() {
        let p = json!({"payment_hash": "x", "amount_msat": 1000, "amount_sent_msat": 1001});
        assert!(map("a", "sendpay_success", &p, &empty_resolver()).is_empty());
    }

    #[test]
    fn unknown_event_emits_nothing() {
        assert!(map("a", "some_future_event", &json!({"x": 1}), &empty_resolver()).is_empty());
    }

    #[test]
    fn parse_msat_string_helper() {
        assert_eq!(parse_msat_string("1000msat"), Some(1000));
        assert_eq!(parse_msat_string("1000"), Some(1000));
        assert_eq!(parse_msat_string("nope"), None);
    }
}
