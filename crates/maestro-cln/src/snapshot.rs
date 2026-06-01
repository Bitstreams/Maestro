//! `snapshot()` for CLN: per-edge probability curves driven by askrene's learned `(floor, ceiling)` bounds.
//! `listchannels` gives per-direction edges; `askrene-listlayers` gives bounds in the `auto` layer. Missing askrene
//! entry (or older CLN without askrene) defaults bounds to `[0, capacity]`. See `docs/SPEC.md` §9.4.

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

/// Raw belief state for one CLN observer: `listchannels` edges + askrene `auto`-layer bounds. Serialized to
/// `<observer>.clnstate`. See SPEC §8.2.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct ClnState {
    pub edges: Vec<ClnEdge>,
    /// askrene `auto`-layer bounds, keyed `"{scid}/{direction}"` → `(floor, ceiling)` msat; absent → `[0, capacity]` prior.
    pub bounds: HashMap<String, (u64, u64)>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ClnEdge {
    pub short_channel_id: String,
    pub direction: u8,
    pub source: String,
    pub destination: String,
    pub amount_msat: Option<u64>,
}

/// Fetch raw state (`listchannels` + the `auto` layer) — no curve compute. See SPEC §8.2.
pub async fn snapshot_state(http: &HttpClient) -> Result<ClnState, BackendError> {
    let edges: ListChannelsResponse = http.call("listchannels", json!({})).await.map_err(ClnError::Http)?;
    // askrene-listlayers may not exist on older CLN. Treat any RPC error as "no learned bounds".
    let bounds = match http.call::<Value>("askrene-listlayers", json!({"layer": "auto"})).await {
        Ok(v) => parse_auto_layer(&v),
        Err(_) => HashMap::new(),
    };
    let edges = edges
        .channels
        .into_iter()
        .map(|e| ClnEdge {
            short_channel_id: e.short_channel_id,
            direction: e.direction,
            source: e.source,
            destination: e.destination,
            amount_msat: e.amount_msat,
        })
        .collect();
    Ok(ClnState { edges, bounds })
}

/// Expand a captured [`ClnState`] into per-edge curves. Pure; runs post-teardown. See SPEC §8.2.
pub fn beliefs_from_state(state: &ClnState, network: &Network, aliases: &AliasMap) -> ChannelBeliefs {
    let by_endpoints: HashMap<(String, String), String> =
        network.channels.values().map(|c| ((c.source.clone(), c.destination.clone()), c.identifier.clone())).collect();

    let mut beliefs: ChannelBeliefs = HashMap::with_capacity(state.edges.len());
    for edge in &state.edges {
        let Some(capacity) = edge.amount_msat else {
            continue;
        };
        let Some(source_alias) = aliases.alias_of(&edge.source) else {
            continue;
        };
        let Some(destination_alias) = aliases.alias_of(&edge.destination) else {
            continue;
        };
        let Some(channel_identifier) = by_endpoints.get(&(source_alias, destination_alias)).cloned() else {
            continue;
        };
        let (floor, ceiling) = state
            .bounds
            .get(&format!("{}/{}", edge.short_channel_id, edge.direction))
            .copied()
            .unwrap_or((0, capacity));
        let probabilities = linear_sweep(capacity, SAMPLE_COUNT)
            .into_iter()
            .map(|amount| ProbabilitySample { amount, probability: askrene_p_success(floor, ceiling, amount) })
            .collect();
        beliefs.insert(channel_identifier, probabilities);
    }
    beliefs
}

pub(crate) async fn compose(
    http: &HttpClient,
    network: &Network,
    aliases: &AliasMap,
) -> Result<ChannelBeliefs, BackendError> {
    let state = snapshot_state(http).await?;
    Ok(beliefs_from_state(&state, network, aliases))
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

fn parse_auto_layer(value: &Value) -> HashMap<String, (u64, u64)> {
    let mut out = HashMap::new();
    let Some(layers) = value.get("layers").and_then(Value::as_array) else { return out };
    for layer in layers {
        if layer.get("layer").and_then(Value::as_str) != Some("auto") {
            continue;
        }
        let Some(constraints) = layer.get("constraints").and_then(Value::as_array) else { continue };
        for c in constraints {
            let key = key_of(c);
            let min_msat = c.get("minimum_msat").and_then(Value::as_u64).unwrap_or(0);
            let max_msat = c.get("maximum_msat").and_then(Value::as_u64).unwrap_or(u64::MAX);
            if let Some(k) = key {
                out.insert(k, (min_msat, max_msat));
            }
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
    fn parse_auto_layer_combined_key() {
        let v = serde_json::json!({
            "layers": [{
                "layer": "auto",
                "constraints": [
                    { "short_channel_id_dir": "100x1x0/0", "minimum_msat": 50, "maximum_msat": 500 },
                    { "short_channel_id_dir": "100x1x0/1", "minimum_msat": 100 }
                ]
            }]
        });
        let m = parse_auto_layer(&v);
        assert_eq!(m.get("100x1x0/0"), Some(&(50, 500)));
        assert_eq!(m.get("100x1x0/1"), Some(&(100, u64::MAX)));
    }

    #[test]
    fn parse_auto_layer_split_key() {
        let v = serde_json::json!({
            "layers": [{
                "layer": "auto",
                "constraints": [
                    { "short_channel_id": "100x1x0", "direction": 0, "minimum_msat": 50, "maximum_msat": 500 }
                ]
            }]
        });
        let m = parse_auto_layer(&v);
        assert_eq!(m.get("100x1x0/0"), Some(&(50, 500)));
    }

    #[test]
    fn parse_auto_layer_ignores_other_layers() {
        let v = serde_json::json!({
            "layers": [
                { "layer": "user", "constraints": [{ "short_channel_id_dir": "1x1x1/0", "minimum_msat": 1 }] },
                { "layer": "auto", "constraints": [] }
            ]
        });
        assert!(parse_auto_layer(&v).is_empty());
    }
}
