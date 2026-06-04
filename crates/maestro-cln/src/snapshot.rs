//! Belief snapshots for CLN. [`snapshot_state`] captures askrene's learned `(floor, ceiling)` bounds and resolves
//! them to topology channel aliases; [`beliefs_from_state`] later expands each into a `P(success | amount)` curve
//! under askrene's uniform-prior model. `listchannels` gives per-direction edges; `askrene-listlayers` gives the
//! learned bounds from the `xpay` layer(s) — the only askrene layers our payments (sent via `xpay`) populate, since
//! `pay`/`renepay` keep their knowledge out of askrene. A channel direction can carry several constraints across
//! attempts, so we keep the tightest: floor = max of minimums, ceiling = min of maximums. Missing entry (no
//! learning yet, or older CLN without askrene) defaults bounds to `[0, capacity]`. See `docs/SPEC.md` §9.4.

use maestro_backend::{AliasMap, BackendError, ChannelBeliefs, ProbabilitySample, SAMPLE_COUNT, linear_sweep};
use maestro_types::Network;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;

use crate::ClnError;
use crate::http::HttpClient;

/// One row from `listchannels`. CLN returns one entry per direction.
#[derive(Deserialize)]
struct ListChannelsEntry {
    short_channel_id: String,
    /// BOLT 7 direction bit: 0 if `source` < `destination` lex on pubkey, else 1.
    direction: u8,
    source: String,      // pubkey hex
    destination: String, // pubkey hex
    #[serde(default)]
    amount_msat: Option<u64>,
}

#[derive(Deserialize)]
struct ListChannelsResponse {
    channels: Vec<ListChannelsEntry>,
}

/// Raw belief state for one CLN observer: per-edge askrene `(floor, ceiling)` bounds keyed by topology channel
/// alias. Serialized to `<observer>.clnstate` — alias-keyed, so it's self-contained for offline analysis. See
/// SPEC §8.2.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ClnState {
    pub edges: Vec<ClnEdge>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ClnEdge {
    /// Topology channel alias, resolved from the daemon's endpoint pubkeys at capture.
    pub channel: String,
    pub capacity_msat: u64,
    /// askrene learned bounds from the `xpay` layer (msat); default `[0, capacity]` when unlearned.
    pub floor: u64,
    pub ceiling: u64,
}

/// Fetch raw state (`listchannels` + the `xpay` learned layer) and resolve it to topology aliases — no per-edge
/// curve compute. See SPEC §8.2.
pub async fn snapshot_state(
    http: &HttpClient,
    network: &Network,
    aliases: &AliasMap,
) -> Result<ClnState, BackendError> {
    let listing: ListChannelsResponse = http.call("listchannels", json!({})).await.map_err(ClnError::Http)?;
    // List every layer (no filter): xpay's learned constraints live in the persistent `xpay` layer plus any
    // per-payment `xpay-<id>` layers. askrene-listlayers may not exist on older CLN — treat any RPC error as
    // "no learned bounds".
    let bounds = match http.call::<Value>("askrene-listlayers", json!({})).await {
        Ok(v) => parse_xpay_layers(&v),
        Err(_) => HashMap::new(),
    };
    Ok(ClnState { edges: resolve_edges(listing.channels, bounds, network, aliases) })
}

/// Join the daemon's `listchannels` edges + askrene bounds to topology channel aliases — one [`ClnEdge`] per directed
/// channel, bounds defaulting to `[0, capacity]` when unlearned. Edges whose endpoints don't resolve to a topology
/// channel are skipped. Pure (no I/O), so it's unit-testable.
fn resolve_edges(
    channels: Vec<ListChannelsEntry>,
    bounds: HashMap<String, (u64, u64)>,
    network: &Network,
    aliases: &AliasMap,
) -> Vec<ClnEdge> {
    let by_endpoints: HashMap<(&str, &str), &str> =
        network.channels.iter().map(|(id, c)| ((c.source.as_str(), c.destination.as_str()), id.as_str())).collect();

    let mut edges = Vec::with_capacity(channels.len());
    for e in &channels {
        let Some(capacity_msat) = e.amount_msat else {
            continue;
        };
        let (Some(source), Some(destination)) = (aliases.alias_of(&e.source), aliases.alias_of(&e.destination)) else {
            continue;
        };
        let Some(&channel) = by_endpoints.get(&(source.as_str(), destination.as_str())) else {
            continue;
        };
        // A learned bound can leave one side unset (floor `0` / ceiling `u64::MAX`) or exceed capacity; clamp into
        // `[0, capacity]` and keep floor ≤ ceiling so the expanded curve stays well-formed.
        let (floor, ceiling) = match bounds.get(&format!("{}/{}", e.short_channel_id, e.direction)) {
            Some(&(f, c)) => {
                let ceiling = c.min(capacity_msat);
                (f.min(ceiling), ceiling)
            }
            None => (0, capacity_msat),
        };
        edges.push(ClnEdge { channel: channel.to_string(), capacity_msat, floor, ceiling });
    }
    edges
}

/// Expand a captured [`ClnState`] into per-channel curves. Pure; runs post-teardown. See SPEC §8.2.
pub fn beliefs_from_state(state: &ClnState) -> ChannelBeliefs {
    let mut beliefs: ChannelBeliefs = HashMap::with_capacity(state.edges.len());
    for edge in &state.edges {
        let probabilities = linear_sweep(edge.capacity_msat, SAMPLE_COUNT)
            .into_iter()
            .map(|amount| ProbabilitySample {
                amount,
                probability: askrene_p_success(edge.floor, edge.ceiling, amount),
            })
            .collect();
        beliefs.insert(edge.channel.clone(), probabilities);
    }
    beliefs
}

/// `P(success | amount)` under askrene's uniform-prior model over `[floor, ceiling]`.
pub(crate) fn askrene_p_success(floor: u64, ceiling: u64, amount: u64) -> f64 {
    if amount <= floor {
        1.0
    } else if amount >= ceiling || ceiling == floor {
        0.0
    } else {
        (ceiling - amount) as f64 / (ceiling - floor) as f64
    }
}

/// Merge learned constraints from xpay's askrene layers — the persistent `xpay` layer (public channels) plus any
/// per-payment `xpay-<id>` layers (local/unannounced). A channel direction can carry several constraints across
/// attempts, so we keep the tightest bound on each side: floor = max of minimums, ceiling = min of maximums.
fn parse_xpay_layers(value: &Value) -> HashMap<String, (u64, u64)> {
    let mut out: HashMap<String, (u64, u64)> = HashMap::new();
    let Some(layers) = value.get("layers").and_then(Value::as_array) else { return out };
    for layer in layers {
        let is_xpay =
            layer.get("layer").and_then(Value::as_str).is_some_and(|name| name == "xpay" || name.starts_with("xpay-"));
        if !is_xpay {
            continue;
        }
        let Some(constraints) = layer.get("constraints").and_then(Value::as_array) else { continue };
        for c in constraints {
            let Some(k) = key_of(c) else { continue };
            let min_msat = c.get("minimum_msat").and_then(Value::as_u64).unwrap_or(0);
            let max_msat = c.get("maximum_msat").and_then(Value::as_u64).unwrap_or(u64::MAX);
            out.entry(k)
                .and_modify(|(floor, ceiling)| {
                    *floor = (*floor).max(min_msat);
                    *ceiling = (*ceiling).min(max_msat);
                })
                .or_insert((min_msat, max_msat));
        }
    }
    out
}

fn key_of(c: &Value) -> Option<String> {
    if let Some(s) = c.get("short_channel_id_dir").and_then(Value::as_str) {
        return Some(s.to_string());
    }
    let scid = c.get("short_channel_id").and_then(Value::as_str)?;
    let dir = c.get("direction").and_then(Value::as_u64)?;
    Some(format!("{scid}/{dir}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_edges_keys_by_topology_channel_alias() {
        use maestro_types::{Channel, ChannelPolicy};

        let policy = ChannelPolicy {
            fee_base: 0,
            fee_per_million: 0,
            htlc_minimum: 0,
            htlc_maximum: 0,
            cltv_expiry_delta: 0,
            enabled: true,
            max_accepted_htlcs: 483,
            max_htlc_value_in_flight: 0,
        };
        let channel = |id: &str, src: &str, dst: &str| Channel {
            identifier: id.into(),
            source: src.into(),
            destination: dst.into(),
            capacity: 0,
            balance: 0,
            forwards_count: 0,
            closed: false,
            policy: policy.clone(),
            metadata: HashMap::new(),
        };
        let mut network = Network::default();
        network.channels.insert("ab_f".into(), channel("ab_f", "alice", "bob"));
        network.channels.insert("ab_b".into(), channel("ab_b", "bob", "alice"));

        let aliases = AliasMap::new();
        aliases.bind_node("alice", "pk-alice").unwrap();
        aliases.bind_node("bob", "pk-bob").unwrap();

        let channels = vec![
            ListChannelsEntry {
                short_channel_id: "100x1x0".into(),
                direction: 0,
                source: "pk-alice".into(),
                destination: "pk-bob".into(),
                amount_msat: Some(1_000_000),
            },
            ListChannelsEntry {
                short_channel_id: "100x1x0".into(),
                direction: 1,
                source: "pk-bob".into(),
                destination: "pk-alice".into(),
                amount_msat: Some(1_000_000),
            },
        ];
        let mut bounds = HashMap::new();
        bounds.insert("100x1x0/0".to_string(), (200_000u64, 800_000u64));

        let edges = resolve_edges(channels, bounds, &network, &aliases);
        let by_channel: HashMap<&str, &ClnEdge> = edges.iter().map(|e| (e.channel.as_str(), e)).collect();
        assert_eq!(edges.len(), 2);
        assert_eq!(by_channel["ab_f"].capacity_msat, 1_000_000);
        assert_eq!((by_channel["ab_f"].floor, by_channel["ab_f"].ceiling), (200_000, 800_000));
        assert_eq!((by_channel["ab_b"].floor, by_channel["ab_b"].ceiling), (0, 1_000_000));
    }

    #[test]
    fn askrene_p_success_endpoints() {
        // Below floor → certainty.
        assert_eq!(askrene_p_success(100, 1000, 50), 1.0);
        // Exactly at floor → still certain.
        assert_eq!(askrene_p_success(100, 1000, 100), 1.0);
        // Above ceiling → impossible.
        assert_eq!(askrene_p_success(100, 1000, 1500), 0.0);
        // Exactly at ceiling → impossible (we've seen this fail).
        assert_eq!(askrene_p_success(100, 1000, 1000), 0.0);
    }

    #[test]
    fn askrene_p_success_interpolates_linearly() {
        // floor=0, ceiling=1000: P at amount=250 is 0.75.
        let p = askrene_p_success(0, 1000, 250);
        assert!((p - 0.75).abs() < 1e-9, "got {p}");
        // floor=200, ceiling=1000: P at amount=600 = (1000-600)/(1000-200) = 0.5.
        let p = askrene_p_success(200, 1000, 600);
        assert!((p - 0.5).abs() < 1e-9, "got {p}");
    }

    #[test]
    fn askrene_p_success_handles_collapsed_bounds() {
        // floor == ceiling: known-exact liquidity. Routing ≤ 500 succeeds, > 500 fails.
        assert_eq!(askrene_p_success(500, 500, 500), 1.0);
        assert_eq!(askrene_p_success(500, 500, 501), 0.0);
        assert_eq!(askrene_p_success(500, 500, 499), 1.0);
    }

    #[test]
    fn parse_xpay_layers_combined_key() {
        let v = serde_json::json!({
            "layers": [{
                "layer": "xpay",
                "constraints": [
                    { "short_channel_id_dir": "100x1x0/0", "minimum_msat": 50, "maximum_msat": 500 },
                    { "short_channel_id_dir": "100x1x0/1", "minimum_msat": 100 }
                ]
            }]
        });
        let m = parse_xpay_layers(&v);
        assert_eq!(m.get("100x1x0/0"), Some(&(50, 500)));
        assert_eq!(m.get("100x1x0/1"), Some(&(100, u64::MAX)));
    }

    #[test]
    fn parse_xpay_layers_split_key() {
        let v = serde_json::json!({
            "layers": [{
                "layer": "xpay",
                "constraints": [
                    { "short_channel_id": "100x1x0", "direction": 0, "minimum_msat": 50, "maximum_msat": 500 }
                ]
            }]
        });
        let m = parse_xpay_layers(&v);
        assert_eq!(m.get("100x1x0/0"), Some(&(50, 500)));
    }

    #[test]
    fn parse_xpay_layers_ignores_non_xpay_layers() {
        // The ephemeral `auto.*` layers and any `user` layer are not our learned-liquidity source.
        let v = serde_json::json!({
            "layers": [
                { "layer": "auto.localchans", "constraints": [{ "short_channel_id_dir": "1x1x1/0", "minimum_msat": 1 }] },
                { "layer": "xpay", "constraints": [] }
            ]
        });
        assert!(parse_xpay_layers(&v).is_empty());
    }

    #[test]
    fn parse_xpay_layers_merges_tightest_bounds() {
        // Several attempts inform the same channel-direction: a success raised the floor, a later failure lowered
        // the ceiling, and a looser earlier failure is superseded. Keep max-of-mins, min-of-maxes.
        let v = serde_json::json!({
            "layers": [{
                "layer": "xpay",
                "constraints": [
                    { "short_channel_id_dir": "100x1x0/0", "minimum_msat": 50 },
                    { "short_channel_id_dir": "100x1x0/0", "maximum_msat": 900 },
                    { "short_channel_id_dir": "100x1x0/0", "minimum_msat": 200, "maximum_msat": 800 }
                ]
            }]
        });
        let m = parse_xpay_layers(&v);
        assert_eq!(m.get("100x1x0/0"), Some(&(200, 800)));
    }

    #[test]
    fn parse_xpay_layers_reads_private_per_payment_layer() {
        // Local/unannounced channels land in a per-payment `xpay-<id>` layer; merge those too.
        let v = serde_json::json!({
            "layers": [
                { "layer": "xpay-abc123", "constraints": [{ "short_channel_id_dir": "100x1x0/0", "minimum_msat": 70 }] }
            ]
        });
        let m = parse_xpay_layers(&v);
        assert_eq!(m.get("100x1x0/0"), Some(&(70, u64::MAX)));
    }

    #[test]
    fn resolve_edges_clamps_unset_ceiling_to_capacity() {
        use maestro_types::{Channel, ChannelPolicy};

        let policy = ChannelPolicy {
            fee_base: 0,
            fee_per_million: 0,
            htlc_minimum: 0,
            htlc_maximum: 0,
            cltv_expiry_delta: 0,
            enabled: true,
            max_accepted_htlcs: 483,
            max_htlc_value_in_flight: 0,
        };
        let mut network = Network::default();
        network.channels.insert(
            "ab_f".into(),
            Channel {
                identifier: "ab_f".into(),
                source: "alice".into(),
                destination: "bob".into(),
                capacity: 0,
                balance: 0,
                forwards_count: 0,
                closed: false,
                policy,
                metadata: HashMap::new(),
            },
        );
        let aliases = AliasMap::new();
        aliases.bind_node("alice", "pk-alice").unwrap();
        aliases.bind_node("bob", "pk-bob").unwrap();

        let channels = vec![ListChannelsEntry {
            short_channel_id: "100x1x0".into(),
            direction: 0,
            source: "pk-alice".into(),
            destination: "pk-bob".into(),
            amount_msat: Some(1_000_000),
        }];
        // Only a floor learned (a success); ceiling defaults to `u64::MAX` and must clamp to capacity.
        let mut bounds = HashMap::new();
        bounds.insert("100x1x0/0".to_string(), (300_000u64, u64::MAX));

        let edges = resolve_edges(channels, bounds, &network, &aliases);
        assert_eq!(edges.len(), 1);
        assert_eq!((edges[0].floor, edges[0].ceiling), (300_000, 1_000_000));
    }
}
