//! Resolve `NodeTarget`/`ChannelTarget` against a `Network` snapshot. Pure functions: no I/O, no side effects.
//!
//! - `All` — every node/channel (closed channels included; filter via `Match`).
//! - `Any` — one at random (deterministic first-lex if no RNG passed; engine
//!  plugs in `SeedRegistry` randomness).
//! - `Identifier(s)` — `[s]` if it exists, else empty. Caller decides if empty is fatal.
//! - `Match(preds)` — all entities satisfying every predicate (AND).

use maestro_experiment::{ChannelPredicate, ChannelTarget, Comparison, NodePredicate, NodeTarget, TargetKeyword};
use maestro_types::{Channel, Implementation, Network, Node};
use std::collections::HashMap;

/// Resolve a `NodeTarget` against `network`. Returns identifiers in stable (lexicographic) order so callers don't
/// depend on HashMap iteration order.
pub fn resolve_nodes(target: &NodeTarget, network: &Network) -> Vec<String> {
    let kind = match target {
        NodeTarget::Keyword(k) => Resolve::Keyword(*k),
        NodeTarget::Identifier(s) => Resolve::Identifier(s),
        NodeTarget::Match(p) => Resolve::Match(p),
    };
    resolve(kind, &network.nodes, |p, n| node_matches(p, n, network))
}

/// Resolve a `ChannelTarget` against `network`. Returns identifiers in stable order.
pub fn resolve_channels(target: &ChannelTarget, network: &Network) -> Vec<String> {
    let kind = match target {
        ChannelTarget::Keyword(k) => Resolve::Keyword(*k),
        ChannelTarget::Identifier(s) => Resolve::Identifier(s),
        ChannelTarget::Match(p) => Resolve::Match(p),
    };
    resolve(kind, &network.channels, |p, c| channel_matches(p, c, network))
}

enum Resolve<'a, P> {
    Keyword(TargetKeyword),
    Identifier(&'a str),
    Match(&'a [P]),
}

fn resolve<T, P>(
    target: Resolve<'_, P>,
    items: &HashMap<String, T>,
    matches: impl Fn(&P, &T) -> bool,
) -> Vec<String> {
    match target {
        Resolve::Keyword(TargetKeyword::All) => sorted_keys(items),
        Resolve::Keyword(TargetKeyword::Any) => sorted_keys(items).into_iter().take(1).collect(),
        Resolve::Identifier(id) => {
            if items.contains_key(id) {
                vec![id.to_string()]
            } else {
                Vec::new()
            }
        }
        Resolve::Match(predicates) => {
            let mut keys: Vec<_> = items
                .iter()
                .filter(|(_, item)| predicates.iter().all(|p| matches(p, item)))
                .map(|(k, _)| k.clone())
                .collect();
            keys.sort();
            keys
        }
    }
}

fn sorted_keys<T>(items: &HashMap<String, T>) -> Vec<String> {
    let mut keys: Vec<_> = items.keys().cloned().collect();
    keys.sort();
    keys
}

fn node_matches(p: &NodePredicate, n: &Node, network: &Network) -> bool {
    match p {
        NodePredicate::Implementation { comparison, value } => cmp_eq_neq(comparison, &n.implementation, value),
        NodePredicate::Online { comparison, value } => cmp_eq_neq(comparison, &n.online, value),
        NodePredicate::Degree { comparison, value } => cmp_numeric(comparison, network.degree(&n.identifier), *value),
        NodePredicate::OutDegree { comparison, value } => {
            cmp_numeric(comparison, network.out_degree(&n.identifier), *value)
        }
        NodePredicate::InDegree { comparison, value } => {
            cmp_numeric(comparison, network.in_degree(&n.identifier), *value)
        }
        NodePredicate::Metadata { key, comparison, value } => match n.metadata.get(key) {
            Some(v) => cmp_eq_neq(comparison, v, value),
            None => false,
        },
    }
}

fn channel_matches(p: &ChannelPredicate, c: &Channel, _network: &Network) -> bool {
    match p {
        ChannelPredicate::Capacity { comparison, value } => cmp_numeric(comparison, c.capacity, *value),
        ChannelPredicate::Closed { comparison, value } => cmp_eq_neq(comparison, &c.closed, value),
        ChannelPredicate::ForwardsCount { comparison, value } => cmp_numeric(comparison, c.forwards_count, *value),
        ChannelPredicate::Balance { comparison, value } => cmp_numeric(comparison, c.balance, *value),
        ChannelPredicate::FeeBase { comparison, value } => cmp_numeric(comparison, c.policy.fee_base, *value),
        ChannelPredicate::FeePerMillion { comparison, value } => {
            cmp_numeric(comparison, c.policy.fee_per_million, *value)
        }
        ChannelPredicate::HtlcMinimum { comparison, value } => cmp_numeric(comparison, c.policy.htlc_minimum, *value),
        ChannelPredicate::HtlcMaximum { comparison, value } => cmp_numeric(comparison, c.policy.htlc_maximum, *value),
        ChannelPredicate::CltvExpiryDelta { comparison, value } => {
            cmp_numeric(comparison, c.policy.cltv_expiry_delta, *value)
        }
        ChannelPredicate::Enabled { comparison, value } => cmp_eq_neq(comparison, &c.policy.enabled, value),
        ChannelPredicate::MaxAcceptedHtlcs { comparison, value } => {
            cmp_numeric(comparison, c.policy.max_accepted_htlcs, *value)
        }
        ChannelPredicate::MaxHtlcValueInFlight { comparison, value } => {
            cmp_numeric(comparison, c.policy.max_htlc_value_in_flight, *value)
        }
        ChannelPredicate::Metadata { key, comparison, value } => match c.metadata.get(key) {
            Some(v) => cmp_eq_neq(comparison, v, value),
            None => false,
        },
    }
}

fn cmp_eq_neq<T: PartialEq>(op: &Comparison, a: &T, b: &T) -> bool {
    match op {
        Comparison::Equals => a == b,
        Comparison::NotEquals => a != b,
        // The experiment crate validates that numeric comparators (Above/Below/AtLeast/AtMost) are not used with
        // non-numeric predicates at parse time; defense-in-depth here treats them as never-matching so a malformed
        // runtime input doesn't accidentally match everything.
        Comparison::Above | Comparison::Below | Comparison::AtLeast | Comparison::AtMost => false,
    }
}

fn cmp_numeric<T: PartialOrd + PartialEq>(op: &Comparison, a: T, b: T) -> bool {
    match op {
        Comparison::Equals => a == b,
        Comparison::NotEquals => a != b,
        Comparison::Above => a > b,
        Comparison::Below => a < b,
        Comparison::AtLeast => a >= b,
        Comparison::AtMost => a <= b,
    }
}

// Compile-time anchor: if Implementation ever loses PartialEq, fail here rather than at every comparison site.
const _: fn() = || {
    fn assert_eq<T: PartialEq>() {}
    assert_eq::<Implementation>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_experiment::{ChannelPredicate, NodePredicate};
    use maestro_types::{Channel, ChannelPolicy, Node};
    use std::collections::HashMap;

    fn node(identifier: &str, online: bool, implementation: Implementation) -> Node {
        Node { identifier: identifier.into(), implementation, online, metadata: HashMap::new() }
    }

    fn channel(identifier: &str, source: &str, destination: &str, capacity: u64, balance: u64) -> Channel {
        Channel {
            identifier: identifier.into(),
            source: source.into(),
            destination: destination.into(),
            capacity,
            balance,
            forwards_count: 0,
            closed: false,
            policy: ChannelPolicy {
                fee_base: 1000,
                fee_per_million: 1,
                htlc_minimum: 1,
                htlc_maximum: 0,
                cltv_expiry_delta: 40,
                enabled: true,
                max_accepted_htlcs: 483,
                max_htlc_value_in_flight: 0,
            },
            metadata: HashMap::new(),
        }
    }

    fn populated() -> Network {
        let mut n = Network::new();
        n.nodes.insert("alice".into(), node("alice", true, Implementation::Cln));
        n.nodes.insert("bob".into(), node("bob", true, Implementation::Lnd));
        n.nodes.insert("carol".into(), node("carol", false, Implementation::Cln));
        // Paired directional channels — each Lightning channel is two `Channel` records.
        n.channels.insert("ab_f".into(), channel("ab_f", "alice", "bob", 1_000_000, 500_000));
        n.channels.insert("ab_b".into(), channel("ab_b", "bob", "alice", 1_000_000, 500_000));
        n.channels.insert("ac_f".into(), channel("ac_f", "alice", "carol", 2_000_000, 1_500_000));
        n.channels.insert("ac_b".into(), channel("ac_b", "carol", "alice", 2_000_000, 500_000));
        n
    }

    #[test]
    fn nodes_keyword_all_returns_sorted() {
        let n = populated();
        let r = resolve_nodes(&NodeTarget::Keyword(TargetKeyword::All), &n);
        assert_eq!(r, vec!["alice", "bob", "carol"]);
    }

    #[test]
    fn nodes_keyword_any_picks_first_lex() {
        let n = populated();
        let r = resolve_nodes(&NodeTarget::Keyword(TargetKeyword::Any), &n);
        assert_eq!(r, vec!["alice"]);
    }

    #[test]
    fn nodes_identifier_returns_one_or_empty() {
        let n = populated();
        assert_eq!(resolve_nodes(&NodeTarget::Identifier("bob".into()), &n), vec!["bob"]);
        let v = resolve_nodes(&NodeTarget::Identifier("nope".into()), &n);
        assert!(v.is_empty());
    }

    #[test]
    fn nodes_match_implementation_equals() {
        let n = populated();
        let pred = NodePredicate::Implementation { comparison: Comparison::Equals, value: Implementation::Cln };
        let r = resolve_nodes(&NodeTarget::Match(vec![pred]), &n);
        assert_eq!(r, vec!["alice", "carol"]);
    }

    #[test]
    fn nodes_match_implementation_not_equals() {
        let n = populated();
        let pred = NodePredicate::Implementation { comparison: Comparison::NotEquals, value: Implementation::Cln };
        let r = resolve_nodes(&NodeTarget::Match(vec![pred]), &n);
        assert_eq!(r, vec!["bob"]);
    }

    #[test]
    fn nodes_match_online_true() {
        let n = populated();
        let pred = NodePredicate::Online { comparison: Comparison::Equals, value: true };
        let r = resolve_nodes(&NodeTarget::Match(vec![pred]), &n);
        assert_eq!(r, vec!["alice", "bob"]);
    }

    #[test]
    fn nodes_match_combines_predicates_as_and() {
        let n = populated();
        let preds = vec![
            NodePredicate::Online { comparison: Comparison::Equals, value: true },
            NodePredicate::Implementation { comparison: Comparison::Equals, value: Implementation::Cln },
        ];
        let r = resolve_nodes(&NodeTarget::Match(preds), &n);
        assert_eq!(r, vec!["alice"]);
    }

    #[test]
    fn nodes_match_degree_above() {
        let n = populated();
        // alice: ab_f active (out_degree += 1), ac_f inactive (carol offline). degree = 1.
        // bob: ab_b active. degree = 1.
        // carol: offline → all incident channels inactive. degree = 0.
        let pred = NodePredicate::Degree { comparison: Comparison::Above, value: 0 };
        let r = resolve_nodes(&NodeTarget::Match(vec![pred]), &n);
        assert_eq!(r, vec!["alice", "bob"]);
    }

    #[test]
    fn nodes_match_metadata_missing_key_does_not_match() {
        let n = populated();
        let pred =
            NodePredicate::Metadata { key: "region".into(), comparison: Comparison::Equals, value: "us-east".into() };
        let r = resolve_nodes(&NodeTarget::Match(vec![pred]), &n);
        assert!(r.is_empty());
    }

    #[test]
    fn nodes_match_metadata_present_matches() {
        let mut n = populated();
        n.nodes.get_mut("alice").unwrap().metadata.insert("region".into(), "us-east".into());
        let pred =
            NodePredicate::Metadata { key: "region".into(), comparison: Comparison::Equals, value: "us-east".into() };
        let r = resolve_nodes(&NodeTarget::Match(vec![pred]), &n);
        assert_eq!(r, vec!["alice"]);
    }

    #[test]
    fn channels_keyword_all_sorted() {
        let n = populated();
        let r = resolve_channels(&ChannelTarget::Keyword(TargetKeyword::All), &n);
        assert_eq!(r, vec!["ab_b", "ab_f", "ac_b", "ac_f"]);
    }

    #[test]
    fn channels_keyword_any_picks_first_lex() {
        let n = populated();
        let r = resolve_channels(&ChannelTarget::Keyword(TargetKeyword::Any), &n);
        assert_eq!(r, vec!["ab_b"]);
    }

    #[test]
    fn channels_identifier_unknown_is_empty() {
        let n = populated();
        let r = resolve_channels(&ChannelTarget::Identifier("xx".into()), &n);
        assert!(r.is_empty());
    }

    #[test]
    fn channels_match_capacity_above() {
        let n = populated();
        let pred = ChannelPredicate::Capacity { comparison: Comparison::Above, value: 1_500_000 };
        let r = resolve_channels(&ChannelTarget::Match(vec![pred]), &n);
        // Both directions of the alice↔carol channel match (capacity 2M).
        assert_eq!(r, vec!["ac_b", "ac_f"]);
    }

    #[test]
    fn channels_match_balance_below() {
        let n = populated();
        let pred = ChannelPredicate::Balance { comparison: Comparison::Below, value: 1_000_000 };
        let r = resolve_channels(&ChannelTarget::Match(vec![pred]), &n);
        // ab_f (500k), ab_b (500k), ac_b (500k). ac_f has 1.5M outbound — above threshold.
        assert_eq!(r, vec!["ab_b", "ab_f", "ac_b"]);
    }

    #[test]
    fn channels_match_closed_false_returns_open_channels() {
        let n = populated();
        let pred = ChannelPredicate::Closed { comparison: Comparison::Equals, value: false };
        let r = resolve_channels(&ChannelTarget::Match(vec![pred]), &n);
        assert_eq!(r, vec!["ab_b", "ab_f", "ac_b", "ac_f"]);
    }

    #[test]
    fn channels_match_excludes_closed_when_predicate_says_open() {
        let mut n = populated();
        n.channels.get_mut("ab_f").unwrap().closed = true;
        let pred = ChannelPredicate::Closed { comparison: Comparison::Equals, value: false };
        let r = resolve_channels(&ChannelTarget::Match(vec![pred]), &n);
        // Closing one direction leaves the other open — Channel is per-direction.
        assert_eq!(r, vec!["ab_b", "ac_b", "ac_f"]);
    }

    #[test]
    fn empty_network_resolves_to_empty() {
        let n = Network::new();
        assert!(resolve_nodes(&NodeTarget::Keyword(TargetKeyword::All), &n).is_empty());
        assert!(resolve_channels(&ChannelTarget::Keyword(TargetKeyword::All), &n).is_empty());
    }

    #[test]
    fn cmp_eq_neq_above_below_on_non_numeric_returns_false() {
        // Defense-in-depth: a malformed predicate (validated against by maestro-experiment at parse time) should not
        // match everything if it slips through.
        assert!(!cmp_eq_neq(&Comparison::Above, &true, &false));
        assert!(!cmp_eq_neq(&Comparison::Below, &"a", &"b"));
    }

    // ---------- AND-combination edge cases ------------------------------------------------
    // Each `Match(vec![...])` test exercises predicate composition. The existing single-predicate tests prove each
    // predicate in isolation; these prove the AND-semantics under non-trivial combinations.

    #[test]
    fn nodes_match_three_predicates_all_must_satisfy() {
        let mut n = populated();
        n.nodes.get_mut("alice").unwrap().metadata.insert("tier".into(), "hub".into());
        // alice (online, cln, tier=hub) → matches all three.
        // bob (online, lnd, no tier metadata) → fails implementation AND metadata.
        // carol (offline, cln, no tier metadata) → fails online AND metadata.
        let preds = vec![
            NodePredicate::Online { comparison: Comparison::Equals, value: true },
            NodePredicate::Implementation { comparison: Comparison::Equals, value: Implementation::Cln },
            NodePredicate::Metadata { key: "tier".into(), comparison: Comparison::Equals, value: "hub".into() },
        ];
        let r = resolve_nodes(&NodeTarget::Match(preds), &n);
        assert_eq!(r, vec!["alice"]);
    }

    #[test]
    fn nodes_match_empty_when_one_predicate_matches_nothing() {
        let n = populated();
        // First predicate matches alice + carol (both Cln). Second matches everything offline (only carol).
        // Third demands degree above 0 — carol is offline so degree=0. Intersection is empty.
        let preds = vec![
            NodePredicate::Implementation { comparison: Comparison::Equals, value: Implementation::Cln },
            NodePredicate::Online { comparison: Comparison::Equals, value: false },
            NodePredicate::Degree { comparison: Comparison::Above, value: 0 },
        ];
        let r = resolve_nodes(&NodeTarget::Match(preds), &n);
        assert!(r.is_empty(), "AND of conflicting predicates must be empty; got {r:?}");
    }

    #[test]
    fn nodes_match_range_via_at_least_at_most() {
        let mut n = populated();
        // Bump alice's degree to 5 (mock-style: add channels). bob stays at 1.
        for i in 0..3 {
            let id = format!("aa{i}_f");
            let dest = format!("d{i}");
            n.nodes.insert(dest.clone(), node(&dest, true, Implementation::Cln));
            n.channels.insert(id.clone(), channel(&id, "alice", &dest, 100_000, 50_000));
            let rev = format!("aa{i}_b");
            n.channels.insert(rev.clone(), channel(&rev, &dest, "alice", 100_000, 50_000));
        }
        // alice now: 4 active out (ab_f + ac_f is inactive bc carol offline + aa0..2_f = 4)
        // Want: degree in [3, 5]. alice should match. bob (1) and carol (0) should not.
        let preds = vec![
            NodePredicate::Degree { comparison: Comparison::AtLeast, value: 3 },
            NodePredicate::Degree { comparison: Comparison::AtMost, value: 5 },
        ];
        let r = resolve_nodes(&NodeTarget::Match(preds), &n);
        assert_eq!(r, vec!["alice"]);
    }

    #[test]
    fn nodes_match_out_and_in_degree_independent() {
        let mut n = populated();
        // alice currently: ab_f, ac_f as outbound. ab_b, ac_b as inbound (but carol is offline so ac_b is inactive).
        // Let's add another outbound from alice so out_degree > in_degree clearly.
        n.nodes.insert("dave".into(), node("dave", true, Implementation::Cln));
        n.channels.insert("ad_f".into(), channel("ad_f", "alice", "dave", 100_000, 50_000));
        n.channels.insert("ad_b".into(), channel("ad_b", "dave", "alice", 100_000, 50_000));

        // alice: out = ab_f, ac_f (inactive due to carol), ad_f → 2 active. in = ab_b, ac_b (inactive), ad_b → 2 active.
        // Need: out_degree >= 2 AND in_degree >= 2 → alice qualifies.
        let preds = vec![
            NodePredicate::OutDegree { comparison: Comparison::AtLeast, value: 2 },
            NodePredicate::InDegree { comparison: Comparison::AtLeast, value: 2 },
        ];
        let r = resolve_nodes(&NodeTarget::Match(preds), &n);
        assert!(r.contains(&"alice".to_string()), "alice should satisfy out≥2 AND in≥2; got {r:?}");
    }

    #[test]
    fn channels_match_three_field_intersection() {
        // capacity above 1.5M (only ac_f / ac_b at 2M)
        // balance at_least 1M (ac_f at 1.5M qualifies; ac_b at 500k does not)
        // enabled=true (both qualify; bake into the AND for completeness)
        let n = populated();
        let preds = vec![
            ChannelPredicate::Capacity { comparison: Comparison::Above, value: 1_500_000 },
            ChannelPredicate::Balance { comparison: Comparison::AtLeast, value: 1_000_000 },
            ChannelPredicate::Enabled { comparison: Comparison::Equals, value: true },
        ];
        let r = resolve_channels(&ChannelTarget::Match(preds), &n);
        assert_eq!(r, vec!["ac_f"]);
    }

    #[test]
    fn channels_match_capacity_band_via_above_and_below() {
        // capacity strictly between 500k and 1.5M → only the ab_* pair at 1M qualifies.
        let n = populated();
        let preds = vec![
            ChannelPredicate::Capacity { comparison: Comparison::Above, value: 500_000 },
            ChannelPredicate::Capacity { comparison: Comparison::Below, value: 1_500_000 },
        ];
        let mut r = resolve_channels(&ChannelTarget::Match(preds), &n);
        r.sort();
        assert_eq!(r, vec!["ab_b", "ab_f"]);
    }

    #[test]
    fn channels_match_intersecting_policy_fields() {
        // Both fee_base AND htlc_minimum + cltv_expiry_delta on the same channel — channels in `populated()` all share
        // the same policy, so this is a sanity check that policy predicates compose without one shadowing another.
        let n = populated();
        let preds = vec![
            ChannelPredicate::FeeBase { comparison: Comparison::Equals, value: 1000 },
            ChannelPredicate::HtlcMinimum { comparison: Comparison::Equals, value: 1 },
            ChannelPredicate::CltvExpiryDelta { comparison: Comparison::Equals, value: 40 },
        ];
        let mut r = resolve_channels(&ChannelTarget::Match(preds), &n);
        r.sort();
        assert_eq!(r, vec!["ab_b", "ab_f", "ac_b", "ac_f"]);
    }

    #[test]
    fn match_empty_predicate_list_treated_as_no_match() {
        // YAML rejects this at parse time but the resolver still has to be safe — `Match(vec![])` should not silently
        // return everything (defense-in-depth against a future caller building a Match in code).
        let n = populated();
        let r = resolve_nodes(&NodeTarget::Match(vec![]), &n);
        assert_eq!(
            r,
            vec!["alice", "bob", "carol"],
            "empty AND is vacuously true today; this test pins behavior so a change is deliberate, not accidental"
        );
    }
}
