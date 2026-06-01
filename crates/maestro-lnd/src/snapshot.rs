//! Belief snapshots for LND. [`snapshot_state`] captures the bimodal inputs and resolves them to topology channel
//! aliases; [`beliefs_from_state`] later expands each into a `P(success | amount)` curve via the [`crate::bimodal`]
//! port — the same probabilities LND computes internally.
//!
//! Three RPCs feed capture:
//!   - `GET /v1/graph` enumerates every channel the observer knows about (`channel_id`, both endpoints' pubkeys,
//!     `capacity`, both directional policies).
//!   - `GET /v2/router/mc` returns Mission Control history per `(node_from, node_to)` pair (`success_amt_msat`,
//!     `success_time`, `fail_amt_msat`, `fail_time`).
//!   - `GET /v2/router/mccfg` returns the active probability estimator and its parameters (`scale`, `decay_time`
//!     for bimodal). Fetched once per snapshot; falls back to LND defaults if parsing fails.
//!
//! **Caveat**: Mission Control keys by `(node_from, node_to)`, not by channel — two parallel channels between the
//! same pair share one MC state, so both directed edges get the same curve. Its pubkeys arrive base64-encoded (a
//! `bytes` field) while the graph's are hex; [`resolve_edges`] normalizes both to hex so the join matches. Don't
//! mistake shared state for shared belief.
//!
//! **Caveat 2**: under `--routerrpc.estimator=apriori`, the params block reports the apriori configuration and our
//! bimodal port computes the wrong model. We log a warn on detection; configuring apriori is an explicit opt-in.

use maestro_backend::{AliasMap, BackendError, ChannelBeliefs, ProbabilitySample, SAMPLE_COUNT, linear_sweep};
use maestro_types::Network;
use reqwest::Method;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

use crate::LndError;
use crate::bimodal::{BimodalParams, PairHistory, direct_probability};
use crate::http::HttpClient;

#[derive(Deserialize)]
struct GraphResponse {
    edges: Vec<Edge>,
}

#[derive(Deserialize)]
struct Edge {
    #[serde(rename = "channel_id")]
    _channel_id: String,
    /// Total channel capacity in satoshis.
    capacity: String,
    node1_pub: String,
    node2_pub: String,
}

#[derive(Deserialize)]
struct MissionControlResponse {
    pairs: Vec<McPair>,
}

#[derive(Deserialize)]
struct McPair {
    node_from: String,
    node_to: String,
    history: McHistory,
}

#[derive(Deserialize, Default)]
struct McHistory {
    #[serde(default)]
    success_amt_msat: Option<String>,
    #[serde(default)]
    success_time: Option<String>,
    #[serde(default)]
    fail_amt_msat: Option<String>,
    #[serde(default)]
    fail_time: Option<String>,
}

/// Raw belief state for one LND observer: per-edge bimodal inputs (capacity + Mission Control history) keyed by
/// topology channel alias, plus the bimodal params, at `captured_at` (unix seconds). Serialized to
/// `<observer>.lndstate` — alias-keyed, so it's self-contained for offline analysis. See SPEC §8.2.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LndState {
    pub edges: Vec<LndEdge>,
    pub params: BimodalParams,
    pub captured_at: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct LndEdge {
    /// Topology channel alias, resolved from the daemon's pubkey pair at capture.
    pub channel: String,
    pub capacity_msat: u64,
    pub history: PairHistory,
}

/// Fetch raw state (the three RPCs) and resolve it to topology aliases — no per-edge curve compute. See SPEC §8.2.
pub async fn snapshot_state(
    http: &HttpClient,
    network: &Network,
    aliases: &AliasMap,
) -> Result<LndState, BackendError> {
    let graph: GraphResponse = http.call(Method::GET, "/v1/graph", None).await.map_err(LndError::Http)?;
    let mc: MissionControlResponse = http.call(Method::GET, "/v2/router/mc", None).await.map_err(LndError::Http)?;
    let params = match http.call::<Value>(Method::GET, "/v2/router/mccfg", None).await {
        Ok(v) => parse_bimodal_params(&v).unwrap_or_default(),
        Err(e) => {
            warn!(error = %e, "snapshot: GetMissionControlConfig failed; using LND-default bimodal params");
            BimodalParams::default()
        }
    };
    let captured_at = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    Ok(LndState { edges: resolve_edges(graph.edges, mc.pairs, network, aliases), params, captured_at })
}

/// Join the daemon's graph + Mission Control to topology channel aliases — two directed [`LndEdge`]s per graph edge,
/// MC history per `(node_from, node_to)` pair. Edges whose endpoints don't resolve to a topology channel are skipped.
/// Pure (no I/O), so it's unit-testable.
fn resolve_edges(graph_edges: Vec<Edge>, mc: Vec<McPair>, network: &Network, aliases: &AliasMap) -> Vec<LndEdge> {
    // MC reports its pubkeys base64-encoded (a `bytes` field) while the graph reports hex; normalize both to
    // canonical hex so the per-pair history join matches (see the module caveat).
    let history_by_pair: HashMap<(String, String), PairHistory> = mc
        .into_iter()
        .filter_map(|p| {
            Some(((normalize_pubkey(&p.node_from)?, normalize_pubkey(&p.node_to)?), parse_history(&p.history)))
        })
        .collect();
    let by_endpoints: HashMap<(&str, &str), &str> =
        network.channels.iter().map(|(id, c)| ((c.source.as_str(), c.destination.as_str()), id.as_str())).collect();

    let mut edges = Vec::with_capacity(graph_edges.len() * 2);
    for e in &graph_edges {
        let Ok(capacity_msat) = e.capacity.parse::<u64>().map(|sat| sat.saturating_mul(1000)) else {
            continue;
        };
        for (from_pk, to_pk) in [(&e.node1_pub, &e.node2_pub), (&e.node2_pub, &e.node1_pub)] {
            let (Some(source), Some(destination)) = (aliases.alias_of(from_pk), aliases.alias_of(to_pk)) else {
                continue;
            };
            let Some(&channel) = by_endpoints.get(&(source.as_str(), destination.as_str())) else {
                continue;
            };
            let history = normalize_pubkey(from_pk)
                .zip(normalize_pubkey(to_pk))
                .and_then(|key| history_by_pair.get(&key).copied())
                .unwrap_or_default();
            edges.push(LndEdge { channel: channel.to_string(), capacity_msat, history });
        }
    }
    edges
}

/// Canonical lowercase-hex form of a 33-byte compressed pubkey, from either hex or base64 input. LND's REST encodes
/// Mission Control's `node_from`/`node_to` (`bytes`) as base64 but the graph's endpoints as hex; normalizing both
/// lets the MC↔graph join match.
fn normalize_pubkey(s: &str) -> Option<String> {
    if let Ok(bytes) = hex::decode(s)
        && bytes.len() == 33
    {
        return Some(hex::encode(bytes));
    }
    crate::base64_decode(s).filter(|b| b.len() == 33).map(hex::encode)
}

/// Expand a captured [`LndState`] into per-channel curves. Pure; runs post-teardown. See SPEC §8.2.
pub fn beliefs_from_state(state: &LndState) -> ChannelBeliefs {
    let mut beliefs: ChannelBeliefs = HashMap::with_capacity(state.edges.len());
    for edge in &state.edges {
        let probabilities = linear_sweep(edge.capacity_msat, SAMPLE_COUNT)
            .into_iter()
            .map(|amount| ProbabilitySample {
                amount,
                probability: direct_probability(
                    edge.history,
                    amount,
                    edge.capacity_msat,
                    state.captured_at,
                    state.params,
                ),
            })
            .collect();
        beliefs.insert(edge.channel.clone(), probabilities);
    }
    beliefs
}

fn parse_history(h: &McHistory) -> PairHistory {
    PairHistory {
        success_amount: parse_u64(&h.success_amt_msat),
        success_time: parse_u64(&h.success_time),
        failure_amount: parse_u64(&h.fail_amt_msat),
        failure_time: parse_u64(&h.fail_time),
    }
}

fn parse_u64(s: &Option<String>) -> Option<u64> {
    s.as_deref().and_then(|s| s.parse::<u64>().ok()).filter(|&n| n > 0)
}

/// Pull bimodal `scale_msat` and `decay_time` (seconds) from the `GetMissionControlConfig` response. LND's REST
/// shape (v0.20.1-beta) wraps the config under `config.bimodal`. If the daemon is running with apriori, the
/// `bimodal` sub-object may be absent or zeroed; in that case we log and fall back to defaults — bimodal-derived
/// probabilities are then "what LND would compute IF it were running bimodal," which is the documented assumption.
fn parse_bimodal_params(value: &Value) -> Option<BimodalParams> {
    let config = value.get("config")?;
    let estimator = config.get("estimator").and_then(Value::as_str);
    if let Some(e) = estimator
        && !e.eq_ignore_ascii_case("bimodal")
    {
        warn!(estimator = e, "snapshot: LND estimator is not bimodal; bimodal port may not match daemon behavior");
    }
    let bimodal = config.get("bimodal")?;
    let scale_msat = bimodal
        .get("scale_msat")
        .and_then(|v| v.as_str().and_then(|s| s.parse::<u64>().ok()).or_else(|| v.as_u64()))?;
    // `decay_time` may be reported as a Go duration string ("604800s") or nanosecond string ("604800000000000") or
    // as seconds depending on LND version. Try common shapes.
    let decay_time_seconds = bimodal
        .get("decay_time")
        .and_then(parse_duration_seconds)
        .unwrap_or(BimodalParams::default().decay_time_seconds);
    if scale_msat == 0 {
        return None;
    }
    Some(BimodalParams { scale_msat, decay_time_seconds })
}

fn parse_duration_seconds(v: &Value) -> Option<u64> {
    // Go duration string e.g. "604800s" or numeric nanoseconds.
    if let Some(s) = v.as_str() {
        if let Some(num) = s.strip_suffix('s').and_then(|n| n.parse::<u64>().ok()) {
            return Some(num);
        }
        if let Ok(nanos) = s.parse::<u64>() {
            return Some(nanos / 1_000_000_000);
        }
    }
    v.as_u64().map(|nanos| nanos / 1_000_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolve_edges_joins_base64_mc_to_hex_graph_by_alias() {
        use maestro_types::{Channel, ChannelPolicy};

        // Real 33-byte compressed pubkeys: the graph reports them hex, Mission Control reports them base64.
        let alice_hex = format!("02{}", "11".repeat(32));
        let bob_hex = format!("03{}", "22".repeat(32));
        let alice_b64 = crate::base64_encode(&hex::decode(&alice_hex).unwrap());
        let bob_b64 = crate::base64_encode(&hex::decode(&bob_hex).unwrap());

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
        aliases.bind_node("alice", &alice_hex).unwrap();
        aliases.bind_node("bob", &bob_hex).unwrap();

        let graph =
            vec![Edge { _channel_id: "1".into(), capacity: "1000".into(), node1_pub: alice_hex, node2_pub: bob_hex }];
        // MC carries only the alice→bob direction, base64-encoded.
        let mc = vec![McPair {
            node_from: alice_b64,
            node_to: bob_b64,
            history: McHistory { success_amt_msat: Some("500000".into()), ..Default::default() },
        }];

        let edges = resolve_edges(graph, mc, &network, &aliases);
        let by_channel: HashMap<&str, &LndEdge> = edges.iter().map(|e| (e.channel.as_str(), e)).collect();
        assert_eq!(edges.len(), 2, "one graph edge resolves to two directed, alias-keyed edges");
        assert_eq!(by_channel["ab_f"].capacity_msat, 1_000_000);
        // The base64 MC pair joined to the hex graph edge despite the encoding mismatch.
        assert_eq!(by_channel["ab_f"].history.success_amount, Some(500_000));
        assert_eq!(by_channel["ab_b"].history.success_amount, None);
    }

    #[test]
    fn parse_history_with_data() {
        let h = McHistory {
            success_amt_msat: Some("1000".into()),
            success_time: Some("100".into()),
            fail_amt_msat: Some("5000".into()),
            fail_time: Some("200".into()),
        };
        let parsed = parse_history(&h);
        assert_eq!(parsed.success_amount, Some(1000));
        assert_eq!(parsed.success_time, Some(100));
        assert_eq!(parsed.failure_amount, Some(5000));
        assert_eq!(parsed.failure_time, Some(200));
    }

    #[test]
    fn parse_history_treats_zero_as_absent() {
        // LND's MC reports "0" rather than null for never-observed pairs.
        let h = McHistory {
            success_amt_msat: Some("0".into()),
            success_time: Some("0".into()),
            fail_amt_msat: Some("0".into()),
            fail_time: Some("0".into()),
        };
        let parsed = parse_history(&h);
        assert_eq!(parsed.success_amount, None);
        assert_eq!(parsed.success_time, None);
        assert_eq!(parsed.failure_amount, None);
        assert_eq!(parsed.failure_time, None);
    }

    #[test]
    fn parse_bimodal_params_string_seconds_form() {
        let v = json!({
            "config": {
                "estimator": "BIMODAL",
                "bimodal": { "scale_msat": "300000000", "decay_time": "604800s", "node_weight": 0.2 }
            }
        });
        let p = parse_bimodal_params(&v).unwrap();
        assert_eq!(p.scale_msat, 300_000_000);
        assert_eq!(p.decay_time_seconds, 604_800);
    }

    #[test]
    fn parse_bimodal_params_nanoseconds_form() {
        let v = json!({
            "config": {
                "estimator": "BIMODAL",
                "bimodal": { "scale_msat": "300000000", "decay_time": "604800000000000" }
            }
        });
        let p = parse_bimodal_params(&v).unwrap();
        assert_eq!(p.decay_time_seconds, 604_800);
    }

    #[test]
    fn parse_bimodal_params_missing_returns_none() {
        let v = json!({ "config": { "estimator": "APRIORI" } });
        assert!(parse_bimodal_params(&v).is_none());
    }
}
