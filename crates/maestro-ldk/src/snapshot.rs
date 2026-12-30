//! Belief snapshots for LDK. [`snapshot_state`] captures the scorer LDK Server exports and the channels of the node's
//! network graph, resolved to topology channel aliases; [`beliefs_from_state`] later hands both to rust-lightning's
//! own scorer, the code LDK runs, for each `P(success | amount)`: its historical estimate with LDK's default
//! parameters, which comes from the channel's liquidity history, or from its live bounds where it has none.
//! See `docs/SPEC.md` §8.2.

use lightning::bitcoin::Network as Chain;
use lightning::bitcoin::constants::ChainHash;
use lightning::ln::msgs::UnsignedChannelUpdate;
use lightning::routing::gossip::{NetworkGraph, NodeId};
use lightning::routing::scoring::{
    ChannelLiquidities, ProbabilisticScorer, ProbabilisticScoringDecayParameters, ProbabilisticScoringFeeParameters,
};
use lightning::types::features::ChannelFeatures;
use lightning::util::logger::{Logger, Record};
use lightning::util::ser::Readable;
use maestro_backend::{AliasMap, BackendError, ChannelBeliefs, ProbabilitySample, SAMPLE_COUNT, linear_sweep};
use maestro_types::Network;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

use crate::LdkError;
use crate::grpc::{GrpcClient, GrpcError};
use crate::proto::{
    ExportPathfindingScoresResponse, GraphChannel, GraphGetChannelRequest, GraphGetChannelResponse,
    GraphListChannelsResponse,
};

/// Raw belief state for one LDK observer: its scorer and the channels of its graph, keyed by topology channel alias.
/// Serialized to `<observer>.ldkstate` — alias-keyed, so it's self-contained for offline analysis. See SPEC §8.2.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct LdkState {
    /// rust-lightning's serialized `ChannelLiquidities` as `ExportPathfindingScores` returns it, hex. Empty until LDK
    /// first saves its scorer.
    pub scores: String,
    pub edges: Vec<LdkEdge>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct LdkEdge {
    /// Topology channel alias, resolved from the daemon's endpoint pubkeys at capture.
    pub channel: String,
    /// The scorer's key for the channel.
    pub short_channel_identifier: u64,
    /// Pubkey hex. The scorer files a channel's two bounds by the order of its endpoints' pubkeys.
    pub source: String,
    pub destination: String,
    /// On-chain capacity as LDK's graph holds it, msat.
    pub capacity: u64,
}

/// Fetch raw state (the scorer export + the graph's channels) and resolve it to topology aliases — no per-edge curve
/// compute. See SPEC §8.2.
pub async fn snapshot_state(
    grpc: &GrpcClient,
    network: &Network,
    aliases: &AliasMap,
) -> Result<LdkState, BackendError> {
    let scores = match grpc.call::<ExportPathfindingScoresResponse>("ExportPathfindingScores", &()).await {
        Ok(response) => response.scores,
        // LDK Server's answer until LDK has saved its scorer for the first time.
        Err(GrpcError::Rpc { message, .. }) if message.contains("Failed to persist data") => Vec::new(),
        Err(e) => return Err(LdkError::Grpc(e).into()),
    };
    let listing: GraphListChannelsResponse = grpc.call("GraphListChannels", &()).await.map_err(LdkError::Grpc)?;
    // One read per channel, one at a time: LDK Server has no call that returns every channel, and it refuses a
    // client's third request at once.
    let mut channels = Vec::with_capacity(listing.short_channel_identifiers.len());
    for short_channel_identifier in listing.short_channel_identifiers {
        let request = GraphGetChannelRequest { short_channel_identifier };
        match grpc.call::<GraphGetChannelResponse>("GraphGetChannel", &request).await {
            Ok(response) => channels.push((short_channel_identifier, response.channel.unwrap_or_default())),
            // The channel left the graph after the listing.
            Err(GrpcError::Rpc { message, .. }) if message.contains("not found in the network graph") => {}
            Err(e) => return Err(LdkError::Grpc(e).into()),
        }
    }
    Ok(LdkState { scores: hex::encode(scores), edges: resolve_edges(channels, network, aliases) })
}

/// Join the daemon's graph channels to topology channel aliases — two directed [`LdkEdge`]s per channel. Skipped: a
/// channel LDK cannot route over (a direction without a `channel_update`), one it holds no on-chain capacity for, and
/// endpoints that don't resolve to a topology channel. Pure (no I/O), so it's unit-testable.
fn resolve_edges(channels: Vec<(u64, GraphChannel)>, network: &Network, aliases: &AliasMap) -> Vec<LdkEdge> {
    let by_endpoints: HashMap<(&str, &str), &str> = network
        .channels
        .iter()
        .map(|(identifier, channel)| ((channel.source.as_str(), channel.destination.as_str()), identifier.as_str()))
        .collect();

    let mut edges = Vec::with_capacity(channels.len() * 2);
    for (short_channel_identifier, channel) in &channels {
        let (Some(capacity), Some(()), Some(())) = (channel.capacity_sats, channel.one_to_two, channel.two_to_one)
        else {
            continue;
        };
        for (from, to) in [(&channel.node_one, &channel.node_two), (&channel.node_two, &channel.node_one)] {
            let (Some(source), Some(destination)) = (aliases.alias_of(from), aliases.alias_of(to)) else {
                continue;
            };
            let Some(&alias) = by_endpoints.get(&(source.as_str(), destination.as_str())) else {
                continue;
            };
            edges.push(LdkEdge {
                channel: alias.to_string(),
                short_channel_identifier: *short_channel_identifier,
                source: from.clone(),
                destination: to.clone(),
                capacity: capacity * 1000,
            });
        }
    }
    edges
}

/// Expand a captured [`LdkState`] into per-channel curves. Runs post-teardown. See SPEC §8.2.
pub fn beliefs_from_state(state: &LdkState) -> ChannelBeliefs {
    let graph = graph_of(&state.edges);
    let mut scorer = ProbabilisticScorer::new(ProbabilisticScoringDecayParameters::default(), &graph, Silent);
    if !state.scores.is_empty() {
        let scores =
            hex::decode(&state.scores).ok().and_then(|bytes| ChannelLiquidities::read(&mut bytes.as_slice()).ok());
        let Some(scores) = scores else {
            warn!("snapshot: LDK scores unreadable; skipping");
            return ChannelBeliefs::new();
        };
        scorer.set_scores(scores);
    }

    let parameters = ProbabilisticScoringFeeParameters::default();
    let mut beliefs: ChannelBeliefs = HashMap::with_capacity(state.edges.len());
    for edge in &state.edges {
        let Ok(destination) = edge.destination.parse::<NodeId>() else {
            continue;
        };
        let probabilities = linear_sweep(edge.capacity, SAMPLE_COUNT)
            .into_iter()
            .filter_map(|amount| {
                let probability = scorer.historical_estimated_payment_success_probability(
                    edge.short_channel_identifier,
                    &destination,
                    amount,
                    &parameters,
                    true,
                )?;
                Some(ProbabilitySample { amount, probability })
            })
            .collect();
        beliefs.insert(edge.channel.clone(), probabilities);
    }
    beliefs
}

/// The channels of `edges` as a rust-lightning graph, where its scorer reads a channel's endpoints and capacity.
fn graph_of(edges: &[LdkEdge]) -> NetworkGraph<Silent> {
    let graph = NetworkGraph::new(Chain::Regtest, Silent);
    let chain_hash = ChainHash::using_genesis_block(Chain::Regtest);
    // The graph refuses a `channel_update` that is not recent; the scorer does not read its time.
    let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| elapsed.as_secs() as u32);
    for edge in edges {
        let (Ok(source), Ok(destination)) = (edge.source.parse::<NodeId>(), edge.destination.parse::<NodeId>()) else {
            continue;
        };
        // A channel's second edge finds all of this in the graph already.
        let _ = graph.add_channel_from_partial_announcement(
            edge.short_channel_identifier,
            Some(edge.capacity / 1000),
            0,
            ChannelFeatures::empty(),
            source,
            destination,
        );
        // The scorer answers for a channel with a `channel_update` from both ends; bit 0 of `channel_flags` is the end.
        for channel_flags in [0, 1] {
            let _ = graph.update_channel_unsigned(&UnsignedChannelUpdate {
                chain_hash,
                short_channel_id: edge.short_channel_identifier,
                timestamp,
                message_flags: 1,
                channel_flags,
                cltv_expiry_delta: 0,
                htlc_minimum_msat: 0,
                htlc_maximum_msat: edge.capacity,
                fee_base_msat: 0,
                fee_proportional_millionths: 0,
                excess_data: Vec::new(),
            });
        }
    }
    graph
}

/// Drops what rust-lightning logs.
struct Silent;

impl Logger for Silent {
    fn log(&self, _record: Record) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use lightning::bitcoin::secp256k1::PublicKey;
    use lightning::routing::router::{Path, RouteHop};
    use lightning::routing::scoring::ScoreUpdate;
    use lightning::types::features::NodeFeatures;
    use lightning::util::ser::Writeable;
    use maestro_types::{Channel, ChannelPolicy};
    use std::time::Duration;

    const ALICE: &str = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
    const BOB: &str = "02c6047f9441ed7d6d3045406e95c07cd85c778e4b8cef3ca7abac09b95c709ee5";
    const CAPACITY: u64 = 1_000_000_000;

    fn topology() -> (Network, AliasMap) {
        let channel = |identifier: &str, source: &str, destination: &str| Channel {
            identifier: identifier.into(),
            source: source.into(),
            destination: destination.into(),
            capacity: CAPACITY,
            balance: 0,
            forwards_count: 0,
            closed: false,
            policy: ChannelPolicy {
                fee_base: 0,
                fee_per_million: 0,
                htlc_minimum: 0,
                htlc_maximum: 0,
                cltv_expiry_delta: 0,
                enabled: true,
                max_accepted_htlcs: 483,
                max_htlc_value_in_flight: 0,
            },
            metadata: HashMap::new(),
        };
        let mut network = Network::default();
        network.channels.insert("ab_f".into(), channel("ab_f", "alice", "bob"));
        network.channels.insert("ab_b".into(), channel("ab_b", "bob", "alice"));

        let aliases = AliasMap::new();
        aliases.bind_node("alice", ALICE).unwrap();
        aliases.bind_node("bob", BOB).unwrap();
        (network, aliases)
    }

    fn graph_channel() -> GraphChannel {
        GraphChannel {
            node_one: ALICE.into(),
            node_two: BOB.into(),
            capacity_sats: Some(CAPACITY / 1000),
            one_to_two: Some(()),
            two_to_one: Some(()),
        }
    }

    fn edges() -> Vec<LdkEdge> {
        let (network, aliases) = topology();
        resolve_edges(vec![(42, graph_channel())], &network, &aliases)
    }

    #[test]
    fn resolve_edges_keys_by_topology_channel_alias() {
        let edges = edges();
        let by_channel: HashMap<&str, &LdkEdge> = edges.iter().map(|edge| (edge.channel.as_str(), edge)).collect();
        assert_eq!(edges.len(), 2);
        assert_eq!((by_channel["ab_f"].source.as_str(), by_channel["ab_f"].destination.as_str()), (ALICE, BOB));
        assert_eq!((by_channel["ab_b"].source.as_str(), by_channel["ab_b"].destination.as_str()), (BOB, ALICE));
        assert_eq!(by_channel["ab_f"].short_channel_identifier, 42);
        assert_eq!(by_channel["ab_f"].capacity, CAPACITY);
    }

    #[test]
    fn resolve_edges_skips_channels_ldk_cannot_score() {
        let (network, aliases) = topology();
        let half_announced = GraphChannel { two_to_one: None, ..graph_channel() };
        let no_capacity = GraphChannel { capacity_sats: None, ..graph_channel() };
        assert!(resolve_edges(vec![(42, half_announced), (43, no_capacity)], &network, &aliases).is_empty());
    }

    #[test]
    fn beliefs_from_state_gives_an_unlearned_channel_the_prior() {
        let beliefs = beliefs_from_state(&LdkState { scores: String::new(), edges: edges() });
        for channel in ["ab_f", "ab_b"] {
            let curve = &beliefs[channel];
            assert_eq!(curve.len(), SAMPLE_COUNT);
            assert!(curve.windows(2).all(|pair| pair[0].probability >= pair[1].probability), "not monotone");
            assert!(curve[0].probability > curve[SAMPLE_COUNT - 1].probability);
        }
    }

    #[test]
    fn beliefs_from_state_reads_what_the_scorer_learned() {
        let edges = edges();
        // A scorer of rust-lightning's own sees a quarter of the capacity fail from alice to bob.
        let graph = graph_of(&edges);
        let mut scorer = ProbabilisticScorer::new(ProbabilisticScoringDecayParameters::default(), &graph, Silent);
        let path = Path {
            hops: vec![RouteHop {
                pubkey: BOB.parse::<PublicKey>().unwrap(),
                node_features: NodeFeatures::empty(),
                short_channel_id: 42,
                channel_features: ChannelFeatures::empty(),
                fee_msat: CAPACITY / 4,
                cltv_expiry_delta: 0,
                maybe_announced_channel: true,
            }],
            blinded_tail: None,
        };
        scorer.payment_path_failed(&path, 42, Duration::from_secs(1));

        let learned = beliefs_from_state(&LdkState { scores: hex::encode(scorer.scores().encode()), edges });
        let prior = beliefs_from_state(&LdkState { scores: String::new(), edges: self::edges() });
        // Half the capacity: above what failed towards bob, and below what bob's side must then hold.
        let half = SAMPLE_COUNT / 2;
        assert!(learned["ab_f"][half].probability < prior["ab_f"][half].probability);
        assert!(learned["ab_b"][half].probability > prior["ab_b"][half].probability);
    }

    #[test]
    fn beliefs_from_state_skips_unreadable_scores() {
        assert!(beliefs_from_state(&LdkState { scores: "zz".into(), edges: edges() }).is_empty());
    }
}
