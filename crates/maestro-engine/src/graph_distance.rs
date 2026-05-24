//! Undirected adjacency + BFS over `Network.channels`. Used by the snapshot action to record, for each
//! (observer, edge) pair, the hop distance from the observer to the channel — defined as
//! `min(hops(obs, source), hops(obs, destination))`.
//!
//! The graph is built from every channel in `network.channels` regardless of `closed` or endpoint
//! `online` status; the snapshot's Brier-score scope treats closed/offline channels as real edges and
//! distance must remain defined for them.

use maestro_types::Network;
use std::collections::{HashMap, VecDeque};

/// Borrows node identifiers directly from the `Network` to avoid cloning on a 1k-node graph. Caller
/// must keep the `Network` alive for the lifetime of the `Adjacency`.
pub struct Adjacency<'a> {
    neighbors: HashMap<&'a str, Vec<&'a str>>,
}

impl<'a> Adjacency<'a> {
    pub fn build(network: &'a Network) -> Self {
        let mut neighbors: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
        for node_identifier in network.nodes.keys() {
            neighbors.entry(node_identifier.as_str()).or_default();
        }
        for channel in network.channels.values() {
            neighbors.entry(channel.source.as_str()).or_default().push(channel.destination.as_str());
            neighbors.entry(channel.destination.as_str()).or_default().push(channel.source.as_str());
        }
        Self { neighbors }
    }

    /// Hop distance from `start` to every reachable node. Nodes absent from the returned map are
    /// unreachable (different connected component, or no edges incident to them).
    pub fn bfs_from(&self, start: &str) -> HashMap<&'a str, u32> {
        let mut distances: HashMap<&'a str, u32> = HashMap::new();
        let Some((&start_key, _)) = self.neighbors.get_key_value(start) else {
            return distances;
        };
        distances.insert(start_key, 0);
        let mut queue: VecDeque<&'a str> = VecDeque::from([start_key]);
        while let Some(node) = queue.pop_front() {
            let d = distances[node];
            for &neighbor in self.neighbors.get(node).into_iter().flatten() {
                if !distances.contains_key(neighbor) {
                    distances.insert(neighbor, d + 1);
                    queue.push_back(neighbor);
                }
            }
        }
        distances
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_types::{Channel, ChannelPolicy, Implementation, Network, Node};
    use std::collections::HashMap as HMap;

    fn node(id: &str) -> Node {
        Node { identifier: id.into(), implementation: Implementation::Cln, online: true, metadata: HMap::new() }
    }

    fn channel(id: &str, src: &str, dst: &str) -> Channel {
        Channel {
            identifier: id.into(),
            source: src.into(),
            destination: dst.into(),
            capacity: 1_000_000,
            balance: 500_000,
            forwards_count: 0,
            closed: false,
            policy: ChannelPolicy {
                fee_base: 0,
                fee_per_million: 0,
                htlc_minimum: 1,
                htlc_maximum: 0,
                cltv_expiry_delta: 40,
                enabled: true,
                max_accepted_htlcs: 483,
                max_htlc_value_in_flight: 0,
            },
            metadata: HMap::new(),
        }
    }

    /// A — B — C — D, plus an isolated node E. From A: A=0, B=1, C=2, D=3, E absent.
    fn linear_chain_with_isolated() -> Network {
        let mut n = Network::new();
        for id in ["a", "b", "c", "d", "e"] {
            n.nodes.insert(id.into(), node(id));
        }
        n.channels.insert("ab".into(), channel("ab", "a", "b"));
        n.channels.insert("bc".into(), channel("bc", "b", "c"));
        n.channels.insert("cd".into(), channel("cd", "c", "d"));
        n
    }

    #[test]
    fn bfs_returns_hop_counts() {
        let net = linear_chain_with_isolated();
        let adj = Adjacency::build(&net);
        let d = adj.bfs_from("a");
        assert_eq!(d.get("a"), Some(&0));
        assert_eq!(d.get("b"), Some(&1));
        assert_eq!(d.get("c"), Some(&2));
        assert_eq!(d.get("d"), Some(&3));
        assert_eq!(d.get("e"), None, "isolated node must be unreachable");
    }

    #[test]
    fn bfs_is_symmetric() {
        let net = linear_chain_with_isolated();
        let adj = Adjacency::build(&net);
        assert_eq!(adj.bfs_from("d").get("a"), Some(&3));
        assert_eq!(adj.bfs_from("a").get("d"), Some(&3));
    }

    #[test]
    fn bfs_from_unknown_start_is_empty() {
        let net = linear_chain_with_isolated();
        let adj = Adjacency::build(&net);
        assert!(adj.bfs_from("nope").is_empty());
    }

    #[test]
    fn bfs_from_isolated_node_returns_only_self() {
        let net = linear_chain_with_isolated();
        let adj = Adjacency::build(&net);
        let d = adj.bfs_from("e");
        assert_eq!(d.len(), 1);
        assert_eq!(d.get("e"), Some(&0));
    }

    #[test]
    fn build_treats_closed_channels_as_edges() {
        let mut net = linear_chain_with_isolated();
        net.channels.get_mut("bc").unwrap().closed = true;
        let adj = Adjacency::build(&net);
        // bc is closed but still in the topology — distance must remain defined across it.
        assert_eq!(adj.bfs_from("a").get("d"), Some(&3));
    }

    #[test]
    fn parallel_edges_do_not_break_bfs() {
        let mut net = linear_chain_with_isolated();
        // Add the reverse-direction record for ab (real Lightning channels have two records sharing endpoints).
        net.channels.insert("ab_rev".into(), channel("ab_rev", "b", "a"));
        let adj = Adjacency::build(&net);
        assert_eq!(adj.bfs_from("a").get("b"), Some(&1));
    }
}
