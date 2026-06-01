//! `snapshot()` for LND: per-edge probability curves driven by Mission Control + the bimodal model.
//!
//! Three RPCs feed the composition:
//!   - `GET /v1/graph` enumerates every channel the observer knows about (`channel_id`, both endpoints' pubkeys,
//!     `capacity`, both directional policies).
//!   - `GET /v2/router/mc` returns Mission Control history per `(node_from, node_to)` pair (`success_amt_msat`,
//!     `success_time`, `fail_amt_msat`, `fail_time`).
//!   - `GET /v2/router/mccfg` returns the active probability estimator and its parameters (`scale`, `decay_time`
//!     for bimodal). Fetched once per snapshot; falls back to LND defaults if parsing fails.
//!
//! The local [`crate::bimodal`] port produces the same `P(success | amount)` LND would compute internally.
//!
//! **Caveat**: Mission Control keys by `(node_from, node_to)`, not by channel. Two parallel channels between the
//! same pair share one MC state — both directed edges get the same probability curve. Don't mistake shared state
//! for shared belief.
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

/// Raw belief state for one LND observer: graph + Mission Control history + bimodal params at `captured_at` (unix
/// seconds). Serialized to `<observer>.lndstate`. See SPEC §8.2.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LndState {
    pub edges: Vec<LndEdge>,
    pub mc: Vec<LndMcPair>,
    pub params: BimodalParams,
    pub captured_at: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct LndEdge {
    /// Total channel capacity in satoshis, as LND reports it.
    pub capacity: String,
    pub node1_pub: String,
    pub node2_pub: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct LndMcPair {
    pub node_from: String,
    pub node_to: String,
    pub history: PairHistory,
}

/// Fetch raw state (the three RPCs) — no curve compute. See SPEC §8.2.
pub async fn snapshot_state(http: &HttpClient) -> Result<LndState, BackendError> {
    let graph: GraphResponse = http.call(Method::GET, "/v1/graph", None).await.map_err(LndError::Http)?;
    let mc: MissionControlResponse = http.call(Method::GET, "/v2/router/mc", None).await.map_err(LndError::Http)?;
    let params = match http.call::<Value>(Method::GET, "/v2/router/mccfg", None).await {
        Ok(v) => parse_bimodal_params(&v).unwrap_or_default(),
        Err(e) => {
            warn!(error = %e, "snapshot: GetMissionControlConfig failed; using LND-default bimodal params");
            BimodalParams::default()
        }
    };
    let edges = graph
        .edges
        .into_iter()
        .map(|e| LndEdge { capacity: e.capacity, node1_pub: e.node1_pub, node2_pub: e.node2_pub })
        .collect();
    let mc = mc
        .pairs
        .into_iter()
        .map(|p| LndMcPair { node_from: p.node_from, node_to: p.node_to, history: parse_history(&p.history) })
        .collect();
    let captured_at = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    Ok(LndState { edges, mc, params, captured_at })
}

/// Expand a captured [`LndState`] into per-edge curves. Pure; runs post-teardown. See SPEC §8.2.
pub fn beliefs_from_state(state: &LndState, network: &Network, aliases: &AliasMap) -> ChannelBeliefs {
    let history_by_pair: HashMap<(String, String), PairHistory> =
        state.mc.iter().map(|p| ((p.node_from.clone(), p.node_to.clone()), p.history)).collect();

    let by_endpoints: HashMap<(String, String), (String, u64)> = network
        .channels
        .values()
        .map(|c| ((c.source.clone(), c.destination.clone()), (c.identifier.clone(), c.capacity)))
        .collect();

    // Two directed beliefs per edge; capacity shared, MC history per (from, to) pair.
    let mut beliefs: ChannelBeliefs = HashMap::with_capacity(state.edges.len() * 2);
    for edge in &state.edges {
        let Ok(capacity_msat) = edge.capacity.parse::<u64>().map(|sat| sat.saturating_mul(1000)) else {
            continue;
        };
        for (from_pk, to_pk) in [(&edge.node1_pub, &edge.node2_pub), (&edge.node2_pub, &edge.node1_pub)] {
            let Some(source_alias) = aliases.alias_of(from_pk) else {
                continue;
            };
            let Some(destination_alias) = aliases.alias_of(to_pk) else {
                continue;
            };
            let Some((channel_identifier, _cap)) = by_endpoints.get(&(source_alias, destination_alias)).cloned() else {
                continue;
            };
            let history = history_by_pair.get(&(from_pk.clone(), to_pk.clone())).copied().unwrap_or_default();
            let probabilities = linear_sweep(capacity_msat, SAMPLE_COUNT)
                .into_iter()
                .map(|amount| ProbabilitySample {
                    amount,
                    probability: direct_probability(history, amount, capacity_msat, state.captured_at, state.params),
                })
                .collect();
            beliefs.insert(channel_identifier, probabilities);
        }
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
