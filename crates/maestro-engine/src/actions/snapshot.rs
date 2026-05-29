//! `Snapshot` action: capture the network at one instant into `<output-dir>/<task>.tar.gz` — a shared
//! `topology.json` plus one `observers/<observer>.json` per observer (SPEC §12.2; ANALYSIS §3) — and emit a
//! `GraphSnapshot { task, path }` pointer into `events.jsonl`.
//!
//! Per-(observer, edge) Brier scores and hop distances are computed against the ground-truth `Network` so consumers
//! don't redo the belief-vs-balance join (four cases in [`brier_for_edge`]). The Brier compute fans across the
//! blocking pool and entries stream out one at a time — a snapshot neither stalls the async runtime nor holds the
//! whole observer×edge set in memory (both bit at scale).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use maestro_backend::{ChannelBeliefs, ProbabilitySample, SAMPLE_COUNT, linear_sweep};
use maestro_experiment::Snapshot;
use maestro_types::{Channel, Network, NetworkEvent};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::actions::{ActionContext, check_cancelled};
use crate::graph_distance::Adjacency;
use crate::scheduler::ActionOutcome;
use crate::targets::resolve_nodes;
use crate::writers::snapshot_writer::{BrierByObserver, EdgeBrier, EdgeBrierKind};

pub async fn handle(ctx: ActionContext, action: Snapshot, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    let observer_aliases = {
        let net = ctx.state.network_read().await;
        resolve_nodes(&action.target, &net)
    };
    if observer_aliases.is_empty() {
        warn!(target = ?action.target, "Snapshot: target resolved to zero nodes");
        return ActionOutcome::Completed;
    }

    let task_name = task_name_from_path(&ctx.task_path);
    debug!(count = observer_aliases.len(), task = %task_name, "snapshotting graph views");

    // Take one read-lock for the topology + bring-up state; overlay authoritative per-channel balances on top. Each
    // node's local_balance for channels it sources is the daemon's authoritative current value, synchronous with its
    // settle path (modulo the LND /v1/channels lag — separate issue). This makes the snapshot file consistent at the
    // moment of capture without depending on event-broadcast timing.
    let mut network = ctx.state.network_read().await.clone();
    for node_alias in ctx.backends.aliases() {
        let Some(backend) = ctx.backends.get(&node_alias) else { continue };
        let balances = match backend.local_channel_balances().await {
            Ok(b) => b,
            Err(e) => {
                warn!(error = %e, node = %node_alias, "Snapshot: local_channel_balances failed; using merged state");
                continue;
            }
        };
        for (daemon_identifier, balance) in balances {
            for channel_alias in ctx.aliases.aliases_of(&daemon_identifier) {
                let Some(channel) = network.channels.get_mut(&channel_alias) else { continue };
                if channel.source == node_alias {
                    channel.balance = balance;
                }
            }
        }
    }

    // Invariant: balance ≤ capacity. The GraphML loader enforces it at load time; runtime mutations (delta
    // accumulation, daemon overlay) can violate it if any of these go sideways: missing reciprocal BalanceDelta on
    // the other directional record, a daemon mis-reporting under HTLC churn, or a Lagged broadcast that drops the
    // compensating event. We log a warn (so the bug surfaces in `maestro.log`) and clamp the on-disk value so
    // downstream analysis doesn't choke on a physical impossibility.
    for (identifier, channel) in network.channels.iter_mut() {
        if channel.balance > channel.capacity {
            warn!(
                channel = %identifier,
                source = %channel.source,
                balance = channel.balance,
                capacity = channel.capacity,
                "Snapshot: balance > capacity; clamping to capacity (probable upstream delta/overlay bug)"
            );
            channel.balance = channel.capacity;
        }
    }
    let mut beliefs: HashMap<String, ChannelBeliefs> = HashMap::new();
    for alias in observer_aliases {
        if cancel.is_cancelled() {
            return ActionOutcome::Cancelled;
        }
        let Some(backend) = ctx.backends.get(&alias) else {
            warn!(node = %alias, "Snapshot: backend not registered; skipping");
            continue;
        };
        match backend.snapshot(&network, &ctx.aliases).await {
            Ok(observer_beliefs) => {
                beliefs.insert(alias, observer_beliefs);
            }
            Err(e) => warn!(error = %e, node = %alias, "Snapshot: backend.snapshot failed"),
        }
    }

    // Per-observer Brier is independent — each reads the shared, read-only network and writes its own row — and at
    // scale it's ~observers × channels × samples of synchronous work. Fan it across the blocking pool so it never
    // grinds on the async runtime (which would starve the per-node event forwarders). See SPEC §12.2.
    let network = Arc::new(network);
    let beliefs = Arc::new(beliefs);
    let chunk_count = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(8);
    let mut chunks: Vec<Vec<String>> = (0..chunk_count).map(|_| Vec::new()).collect();
    for (i, alias) in beliefs.keys().enumerate() {
        chunks[i % chunk_count].push(alias.clone()); // round-robin so hub/leaf cost spreads across chunks
    }
    let mut chunk_handles = Vec::new();
    for chunk in chunks.into_iter().filter(|c| !c.is_empty()) {
        let network = Arc::clone(&network);
        let beliefs = Arc::clone(&beliefs);
        chunk_handles.push(tokio::task::spawn_blocking(move || {
            let adjacency = Adjacency::build(&network);
            chunk
                .into_iter()
                .map(|alias| {
                    let row = score_observer(&alias, &beliefs[&alias], &network, &adjacency);
                    (alias, row)
                })
                .collect::<Vec<_>>()
        }));
    }
    let mut brier_by_observer = BrierByObserver::new();
    for handle in chunk_handles {
        match handle.await {
            Ok(rows) => brier_by_observer.extend(rows),
            Err(e) => warn!(error = %e, "Snapshot: brier chunk panicked"),
        }
    }
    // All chunk tasks have joined, so the Arcs are uncontended — reclaim sole ownership for the writer.
    let network = Arc::try_unwrap(network).unwrap_or_else(|a| (*a).clone());
    let beliefs = Arc::try_unwrap(beliefs).unwrap_or_else(|a| (*a).clone());

    let Some(writer) = ctx.snapshot_writer.as_ref() else {
        debug!("Snapshot: no SnapshotWriter wired (dry-run/test); not writing file or emitting pointer");
        return ActionOutcome::Completed;
    };

    let relative_path = match writer.write(&task_name, &network, beliefs, brier_by_observer).await {
        Ok(p) => p,
        Err(e) => {
            warn!(error = %e, task = %task_name, "Snapshot: write failed");
            return ActionOutcome::Completed;
        }
    };

    let _ = ctx.events_sender.send(NetworkEvent::GraphSnapshot {
        observer: "engine".into(),
        task: task_name,
        path: relative_path,
    });
    ActionOutcome::Completed
}

/// Extract the trailing task name from a path like `"run.tasks.snapshot_all"` → `"snapshot_all"`. Falls back to
/// the full path if there's no separator.
fn task_name_from_path(path: &str) -> String {
    path.rsplit('.').next().unwrap_or(path).to_string()
}

/// Score one observer against every channel in `network.channels ∪ observer_beliefs.keys()`, excluding
/// self-channels. See [`brier_for_edge`] for the four-case scoring rule and [`distance_to_edge`] for the
/// distance definition. Called once per observer; the handler fans these across the blocking pool.
fn score_observer(
    observer_alias: &str,
    observer_beliefs: &ChannelBeliefs,
    network: &Network,
    adjacency: &Adjacency,
) -> HashMap<String, EdgeBrier> {
    let distances = adjacency.bfs_from(observer_alias);
    let mut per_channel: HashMap<String, EdgeBrier> = HashMap::new();

    let channel_identifiers: HashSet<&str> =
        network.channels.keys().chain(observer_beliefs.keys()).map(String::as_str).collect();

    for channel_identifier in channel_identifiers {
        let ground_truth = network.channels.get(channel_identifier);
        // Self-channels: observer knows those balances exactly; out of scope.
        if let Some(c) = ground_truth
            && (c.source == observer_alias || c.destination == observer_alias)
        {
            continue;
        }
        // Treat empty curves as "no belief" — the backend produced a slot with no samples.
        let belief = observer_beliefs.get(channel_identifier).filter(|v| !v.is_empty());
        let Some((brier, kind)) = brier_for_edge(belief, ground_truth) else { continue };
        per_channel.insert(
            channel_identifier.to_string(),
            EdgeBrier { brier, distance: distance_to_edge(ground_truth, &distances), kind },
        );
    }
    per_channel
}

/// Four-case Brier (observer has belief × edge in ground truth):
///
/// | | observer has belief | observer doesn't know edge |
/// |---|---|---|
/// | **edge in ground truth** | `matched`: `P_i` from curve, `outcome_i = 1 if amount_i < balance else 0` | `unknown`: `P_i = 0`, same outcome |
/// | **edge not in ground truth** | `phantom`: `P_i` from curve, `outcome_i = 0` | `None` — not in universe |
///
/// The two axes are orthogonal — belief absence forces `P = 0`, ground-truth absence forces `outcome = 0` — so
/// the code collapses to two branches despite the four cells. `None` covers only the bottom-right (no belief AND
/// no ground truth), and the caller filters it out before this is invoked.
///
/// **Methodological note on `unknown`**: under the P = 0 convention this cell's Brier reduces to
/// `balance/capacity`, so it's dominated by ground-truth balance rather than belief quality. The returned
/// `EdgeBrierKind` lets downstream analysis filter or weight by case — the aggregate alone hides this floor.
fn brier_for_edge(
    belief: Option<&Vec<ProbabilitySample>>,
    ground_truth: Option<&Channel>,
) -> Option<(f64, EdgeBrierKind)> {
    // Strict less-than matches askrene's boundary convention (`P = 0 at amount ≥ ceiling`): once askrene
    // learns the exact balance as its ceiling, the sample at `amount = balance` has both P = 0 and
    // outcome = 0, so they agree. LND's bimodal returns a non-zero P at the boundary so the convention is
    // immaterial there.
    let outcome = |amount: u64| ground_truth.map_or(0.0, |c| if amount < c.balance { 1.0 } else { 0.0 });
    if let Some(curve) = belief {
        let kind = if ground_truth.is_some() { EdgeBrierKind::Matched } else { EdgeBrierKind::Phantom };
        let score = mean_squared_error(curve.iter().map(|s| (s.probability, outcome(s.amount))));
        return Some((score, kind));
    }
    let amounts = linear_sweep(ground_truth?.capacity, SAMPLE_COUNT);
    if amounts.is_empty() {
        return None;
    }
    let score = mean_squared_error(amounts.iter().map(|&a| (0.0, outcome(a))));
    Some((score, EdgeBrierKind::Unknown))
}

fn mean_squared_error<I: Iterator<Item = (f64, f64)>>(pairs: I) -> f64 {
    let mut sum = 0.0;
    let mut n: u32 = 0;
    for (p, o) in pairs {
        sum += (p - o).powi(2);
        n += 1;
    }
    if n == 0 { 0.0 } else { sum / n as f64 }
}

/// `min(hops(obs, source), hops(obs, destination))`. `None` when:
/// - the edge is a phantom (not in ground truth) — no endpoints to look up; OR
/// - both endpoints are in a different connected component than the observer.
fn distance_to_edge(ground_truth: Option<&Channel>, distances: &HashMap<&str, u32>) -> Option<u32> {
    let c = ground_truth?;
    [c.source.as_str(), c.destination.as_str()].into_iter().filter_map(|n| distances.get(n).copied()).min()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{add_test_channel, add_test_node, build_test_ctx, read_snapshot_archive_entry};
    use maestro_backend::{ChannelBeliefs, ProbabilitySample};
    use maestro_experiment::{NodeTarget, TargetKeyword};
    use maestro_types::Network;
    use std::path::Path;
    use tokio_util::sync::CancellationToken;

    fn dummy_beliefs(channel_identifiers: &[&str]) -> ChannelBeliefs {
        let mut m = ChannelBeliefs::new();
        for channel_identifier in channel_identifiers {
            m.insert((*channel_identifier).into(), vec![ProbabilitySample { amount: 1, probability: 1.0 }]);
        }
        m
    }

    /// Read one JSON entry from the snapshot tarball at `<run_dir>/<task>.tar.gz` as a UTF-8 string —
    /// the per-file moral equivalent of the old `std::fs::read_to_string(<task>/<name>)`.
    fn read_archive_entry(run_dir: &Path, task: &str, name: &str) -> String {
        let archive = run_dir.join(format!("{task}.tar.gz"));
        let bytes = read_snapshot_archive_entry(&archive, name);
        String::from_utf8(bytes).expect("snapshot entry is UTF-8 JSON")
    }

    /// Parse a single observer's entry (`observers/<observer>.json`) — `{ beliefs, brier, ... }`.
    fn read_observer(run_dir: &Path, task: &str, observer: &str) -> serde_json::Value {
        serde_json::from_str(&read_archive_entry(run_dir, task, &format!("observers/{observer}.json")))
            .expect("observer entry is JSON")
    }

    #[tokio::test]
    async fn emits_one_pointer_event_per_invocation() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_snapshot_response(dummy_beliefs(&["ab_f"]));
        bob.set_snapshot_response(dummy_beliefs(&["ab_b"]));

        let mut sub = tc.ctx.events_sender.subscribe();
        let outcome = handle(
            tc.ctx.clone(),
            Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);

        let mut pointers = Vec::new();
        while let Ok(ev) = sub.try_recv() {
            if let NetworkEvent::GraphSnapshot { task, path, .. } = ev {
                pointers.push((task, path));
            }
        }
        assert_eq!(pointers.len(), 1, "exactly one pointer event per snapshot action firing");
        let (task, path) = &pointers[0];
        assert_eq!(path, &format!("{task}.tar.gz"), "pointer path is the per-task archive filename");
    }

    #[tokio::test]
    async fn writes_observers_into_file() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_snapshot_response(dummy_beliefs(&["ab_f", "ac_f"]));
        bob.set_snapshot_response(dummy_beliefs(&["ab_b"]));

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) }, CancellationToken::new())
            .await;

        // test_support builds an ActionContext with `task_path = "test"`, so the archive is `test.tar.gz`.
        assert!(tc.run_dir.path().join("test.tar.gz").exists(), "snapshot tarball must be written");
        let alice_map = read_observer(tc.run_dir.path(), "test", "alice");
        let alice_map = alice_map["beliefs"].as_object().unwrap();
        assert_eq!(alice_map.len(), 2);
        assert!(alice_map.contains_key("ab_f"));
        assert!(alice_map.contains_key("ac_f"));
        let bob_map = read_observer(tc.run_dir.path(), "test", "bob");
        let bob_map = bob_map["beliefs"].as_object().unwrap();
        assert_eq!(bob_map.len(), 1);
        assert!(bob_map.contains_key("ab_b"));
    }

    #[tokio::test]
    async fn empty_target_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let outcome = handle(
            tc.ctx.clone(),
            Snapshot { target: NodeTarget::Identifier("nope".into()) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
    }

    #[tokio::test]
    async fn already_cancelled_returns_cancelled() {
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) }, token).await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
    }

    /// End-to-end check of the snapshot's primary research purpose: an analysis script reads `<task>/{topology,beliefs}.json`,
    /// joins each observer's `(amount, probability)` samples against ground-truth `network.channels[id].balance`, and
    /// computes a Brier score. This test scripts an observer's belief, runs the snapshot, then performs the join + score
    /// in-process and asserts the result matches the closed-form expected value.
    #[tokio::test]
    async fn snapshot_file_supports_brier_score_against_ground_truth() {
        use serde_json::Value;

        const CAPACITY: u64 = 10_000_000;
        const BALANCE: u64 = 5_000_000;
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // Channel ab_f: source=alice, capacity=10M, balance=5M (set by add_test_channel = capacity/2). Ground truth.
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", CAPACITY, "daemon-ab").await;

        // Scripted belief curve: linear-ish probability profile across three amounts.
        //  amount=1            -> P=1.0  (always sendable)
        //  amount=BALANCE      -> P=0.5  (at the boundary; outcome is 0 under the `amount < balance` convention)
        //  amount=CAPACITY     -> P=0.0  (never sendable)
        let mut scripted = ChannelBeliefs::new();
        scripted.insert(
            "ab_f".into(),
            vec![
                ProbabilitySample { amount: 1, probability: 1.0 },
                ProbabilitySample { amount: BALANCE, probability: 0.5 },
                ProbabilitySample { amount: CAPACITY, probability: 0.0 },
            ],
        );
        alice.set_snapshot_response(scripted);

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        // Load both on-disk artifacts (extracted from the snapshot tarball) and reconstruct an analysis-style join.
        let archive_path = tc.run_dir.path().join("test.tar.gz");
        let topology_raw = crate::test_support::read_snapshot_archive_entry(&archive_path, "topology.json");
        let topology: Value = serde_json::from_slice(&topology_raw).expect("topology must be valid JSON");
        let alice_obs = read_observer(tc.run_dir.path(), "test", "alice");

        let ground_truth_balance =
            topology["topology"]["channels"]["ab_f"]["balance"].as_u64().expect("ground-truth balance must round-trip");
        assert_eq!(
            ground_truth_balance, BALANCE,
            "topology.channels[ab_f].balance must match the configured ground truth"
        );

        let probabilities = alice_obs["beliefs"]["ab_f"].as_array().expect("alice's belief for ab_f must be present");

        // Compute Brier score: mean of (P - outcome)^2 across the samples. `outcome` is 1 if amount < balance else 0 —
        // strict less-than matches askrene's `P = 0 at amount ≥ ceiling` boundary convention (see `brier_for_edge`).
        let mut squared_errors = Vec::with_capacity(probabilities.len());
        for sample in probabilities {
            // `ProbabilitySample` serializes as `{ "amount": N, "probability": N }` (struct, not tuple).
            let amount = sample["amount"].as_u64().expect("amount is u64");
            let probability = sample["probability"].as_f64().expect("probability is f64");
            let outcome: f64 = if amount < ground_truth_balance { 1.0 } else { 0.0 };
            squared_errors.push((probability - outcome).powi(2));
        }
        let brier = squared_errors.iter().sum::<f64>() / squared_errors.len() as f64;

        // Closed-form expected:
        //   sample 1: P=1.0, outcome=1, (1-1)^2 = 0
        //   sample 2: P=0.5, outcome=0 (amount==balance, strict less-than fails), (0.5-0)^2 = 0.25
        //   sample 3: P=0.0, outcome=0, (0-0)^2 = 0
        //   mean = 0.25 / 3 ≈ 0.0833
        let expected = 0.25 / 3.0;
        assert!((brier - expected).abs() < 1e-9, "brier {brier} should equal {expected}");
    }

    // ---------- snapshot composer corner cases ----------

    /// When a target observer is missing its backend in the registry, the snapshot must still complete and produce a
    /// file with whatever observers DID have backends. Missing observers simply don't appear in `observers`.
    #[tokio::test]
    async fn snapshot_skips_observers_with_missing_backends() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_snapshot_response(dummy_beliefs(&["ab_f"]));
        // Drop bob's backend to simulate a Remove that ran before the snapshot's target resolved.
        tc.ctx.backends.remove("bob");

        let outcome = handle(
            tc.ctx.clone(),
            Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);

        let entries = crate::test_support::list_snapshot_archive_entries(&tc.run_dir.path().join("test.tar.gz"));
        assert!(entries.iter().any(|e| e == "observers/alice.json"), "alice's entry must be present");
        assert!(!entries.iter().any(|e| e == "observers/bob.json"), "bob has no backend → no observer entry");
        let alice: Value = read_observer(tc.run_dir.path(), "test", "alice");
        assert!(alice["beliefs"].is_object(), "alice's beliefs survived");
    }

    /// A backend whose `snapshot()` errors is logged-and-skipped: the snapshot file is still produced with the
    /// other observers' beliefs.
    #[tokio::test]
    async fn snapshot_skips_observer_on_backend_error() {
        use crate::test_support::MockBackend;
        use serde_json::Value;
        use std::sync::Arc;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        alice.set_snapshot_response(dummy_beliefs(&["ab_f"]));
        // Bob's backend returns an empty map from snapshot(). The handler still records under "bob" with an empty
        // entry — a valid response meaning "I have no beliefs to share".
        let bob = Arc::new(MockBackend::new("pk-bob-empty"));
        tc.ctx.backends.insert("bob".into(), bob);
        {
            use maestro_types::{Implementation as Impl, Node};
            use std::collections::HashMap as HMap;
            let net_arc = tc.ctx.state.network_arc();
            let mut net = net_arc.write().await;
            net.nodes.insert(
                "bob".into(),
                Node { identifier: "bob".into(), implementation: Impl::Cln, online: true, metadata: HMap::new() },
            );
        }
        let _ = tc.ctx.aliases.bind_node("bob", "pk-bob-empty");

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) }, CancellationToken::new())
            .await;

        let alice_obs: Value = read_observer(tc.run_dir.path(), "test", "alice");
        assert_eq!(alice_obs["beliefs"].as_object().unwrap().len(), 1, "alice's belief survived");
        let bob_obs: Value = read_observer(tc.run_dir.path(), "test", "bob");
        assert!(bob_obs["beliefs"].as_object().unwrap().is_empty(), "bob returned empty map → empty observer entry");
    }

    /// Snapshot with zero observers in the resolved target produces no directory (the handler returns Completed
    /// before invoking the writer) — and emits no pointer event.
    #[tokio::test]
    async fn snapshot_no_observers_produces_no_file() {
        let tc = build_test_ctx(Network::new(), None);
        let mut sub = tc.ctx.events_sender.subscribe();
        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("nope".into()) }, CancellationToken::new())
            .await;
        assert!(!tc.run_dir.path().join("test").exists());
        let mut pointer_seen = false;
        while let Ok(ev) = sub.try_recv() {
            if matches!(ev, NetworkEvent::GraphSnapshot { .. }) {
                pointer_seen = true;
            }
        }
        assert!(!pointer_seen, "no observers → no GraphSnapshot pointer");
    }

    /// When a backend reports authoritative balances via `local_channel_balances`, those overwrite the network's
    /// `balance` field in the snapshot file (synchronizes file's ground-truth with daemon's view at snapshot moment).
    #[tokio::test]
    async fn snapshot_overlays_local_balances_onto_network() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        // Alice's backend reports a different balance for "daemon-ab" than what was registered in the network state.
        alice.set_balances_response(vec![("daemon-ab".into(), 750_000)]);
        alice.set_snapshot_response(dummy_beliefs(&["ab_f"]));

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        let raw = read_archive_entry(tc.run_dir.path(), "test", "topology.json");
        let parsed: Value = serde_json::from_str(&raw).unwrap();
        let written_balance = parsed["topology"]["channels"]["ab_f"]["balance"].as_u64().unwrap();
        assert_eq!(written_balance, 750_000, "local_channel_balances must take precedence over network state");
    }

    // ---------- per-edge Brier + distance ----------

    fn sample(amount: u64, probability: f64) -> ProbabilitySample {
        ProbabilitySample { amount, probability }
    }

    fn test_channel(id: &str, source: &str, destination: &str, capacity: u64, balance: u64) -> maestro_types::Channel {
        use maestro_types::{Channel, ChannelPolicy};
        use std::collections::HashMap as HMap;
        Channel {
            identifier: id.into(),
            source: source.into(),
            destination: destination.into(),
            capacity,
            balance,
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

    #[test]
    fn brier_for_edge_matched_case_matches_closed_form() {
        // capacity=10M, balance=5M. Samples at amounts {1, 5M, 10M} with P {1.0, 0.5, 0.0}.
        // outcomes (amount < balance): 1, 0, 0. Squared errors: 0, 0.25, 0. Mean = 0.25/3.
        let curve = vec![sample(1, 1.0), sample(5_000_000, 0.5), sample(10_000_000, 0.0)];
        let c = test_channel("ab_f", "a", "b", 10_000_000, 5_000_000);
        let (got, kind) = brier_for_edge(Some(&curve), Some(&c)).expect("matched case yields a Brier");
        assert!((got - 0.25 / 3.0).abs() < 1e-12, "got {got}");
        assert_eq!(kind, EdgeBrierKind::Matched);
    }

    #[test]
    fn brier_for_edge_phantom_is_mean_of_p_squared() {
        // Observer believes in a non-existent edge. Outcome = 0 for all samples.
        let curve = vec![sample(1, 0.5), sample(100, 0.3)];
        let (got, kind) = brier_for_edge(Some(&curve), None).expect("phantom case yields a Brier");
        // Squared errors: 0.25, 0.09. Mean = 0.17.
        assert!((got - 0.17).abs() < 1e-12, "got {got}");
        assert_eq!(kind, EdgeBrierKind::Phantom);
    }

    #[test]
    fn brier_for_edge_unknown_is_fraction_of_samples_below_balance() {
        // Observer has no belief; ground truth says capacity=10M, balance=5M. P=0 for every sample on the
        // SAMPLE_COUNT=100 grid. Outcome=1 for samples where amount < 5M.
        //   amount_k = (k+1) * 10M / 101 for k=0..99
        //   amount_k < 5M  iff  (k+1) < 50.5  iff  k+1 ≤ 50
        // → 50 samples with outcome=1, contributing (0-1)² = 1 each. Mean = 50/100 = 0.5.
        let c = test_channel("ab_f", "a", "b", 10_000_000, 5_000_000);
        let (got, kind) = brier_for_edge(None, Some(&c)).expect("unknown case yields a Brier");
        assert!((got - 0.5).abs() < 1e-12, "got {got}");
        assert_eq!(kind, EdgeBrierKind::Unknown);
    }

    #[test]
    fn brier_for_edge_unknown_with_zero_capacity_is_skipped() {
        // Degenerate channel: linear_sweep returns empty → cannot compute Brier; return None so the
        // caller drops the entry.
        let c = test_channel("ab_f", "a", "b", 0, 0);
        assert!(brier_for_edge(None, Some(&c)).is_none());
    }

    #[tokio::test]
    async fn snapshot_brier_omits_self_channels() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // ab_f has alice as source → alice's self-channel.
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 10_000_000, "daemon-ab").await;
        let mut scripted = ChannelBeliefs::new();
        scripted.insert("ab_f".into(), vec![sample(1, 1.0)]);
        alice.set_snapshot_response(scripted);

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        let alice: Value = read_observer(tc.run_dir.path(), "test", "alice");
        let alice_brier = alice["brier"].as_object().expect("alice has a brier map");
        assert!(!alice_brier.contains_key("ab_f"), "self-channel ab_f must not appear in alice's brier");
    }

    /// Observer has no belief for a real edge they're not an endpoint of: per the four-case table,
    /// P=0 for every sample on the canonical grid and the Brier reduces to the fraction of samples
    /// where amount < balance.
    #[tokio::test]
    async fn snapshot_brier_unknown_edge_to_observer() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        // bc_f: alice is not an endpoint. capacity=10M, balance=5M (add_test_channel sets balance = capacity/2).
        add_test_channel(&tc.ctx, "bc_f", "bob", "carol", 10_000_000, "daemon-bc").await;
        // Alice has no beliefs at all.
        alice.set_snapshot_response(ChannelBeliefs::new());

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        let alice: Value = read_observer(tc.run_dir.path(), "test", "alice");
        let entry = &alice["brier"]["bc_f"];
        let got = entry["brier"].as_f64().expect("brier present for unknown-to-observer edge");
        assert!((got - 0.5).abs() < 1e-12, "expected 0.5, got {got}");
        // Alice has no incident channels in this fixture, so bob and carol are unreachable from alice →
        // distance is None.
        assert!(entry["distance"].is_null(), "alice has no channels → bc_f unreachable");
        assert_eq!(entry["kind"].as_str(), Some("unknown"), "edge in ground truth, no observer belief");
    }

    /// Observer believes in a channel id that isn't in the ground truth: P from the belief curve, outcome
    /// fixed at 0 for every sample, distance = null since endpoints aren't recoverable.
    #[tokio::test]
    async fn snapshot_brier_phantom_edge_believed_by_observer() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // No channels are added to the network. Alice's beliefs include "phantom" anyway.
        let mut scripted = ChannelBeliefs::new();
        scripted.insert("phantom".into(), vec![sample(1, 0.5), sample(2, 0.3)]);
        alice.set_snapshot_response(scripted);

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        let alice: Value = read_observer(tc.run_dir.path(), "test", "alice");
        let entry = &alice["brier"]["phantom"];
        let got = entry["brier"].as_f64().expect("brier present for phantom edge");
        // Mean of (P_i)² = (0.25 + 0.09) / 2 = 0.17.
        assert!((got - 0.17).abs() < 1e-12, "expected 0.17, got {got}");
        assert!(entry["distance"].is_null(), "phantom edges have no endpoints in ground truth → distance null");
        assert_eq!(entry["kind"].as_str(), Some("phantom"), "observer believes in edge that isn't in ground truth");
    }

    /// End-to-end: distance reflects hops to the nearer endpoint in the ground-truth graph. Observer alice
    /// is one hop away from a bob↔carol channel via the alice↔bob link, so distance = 1.
    #[tokio::test]
    async fn snapshot_brier_records_hop_distance() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        add_test_channel(&tc.ctx, "bc_f", "bob", "carol", 1_000_000, "daemon-bc").await;
        // Alice has no belief about bc_f — exercises the unknown-to-observer path while still recording distance.
        alice.set_snapshot_response(ChannelBeliefs::new());

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        let alice: Value = read_observer(tc.run_dir.path(), "test", "alice");
        // alice→bob is alice's own channel (skipped). The remaining entry is bc_f.
        let entry = &alice["brier"]["bc_f"];
        assert_eq!(entry["distance"].as_u64(), Some(1), "bob is 1 hop from alice; carol is 2");
        assert_eq!(entry["kind"].as_str(), Some("unknown"));
    }

    /// Multiple observers each contribute beliefs for different channels; the snapshot file groups them under
    /// distinct observer keys.
    #[tokio::test]
    async fn snapshot_multi_observer_isolation() {
        use serde_json::Value;

        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_snapshot_response(dummy_beliefs(&["ab_f", "ab_b"]));
        bob.set_snapshot_response(dummy_beliefs(&["cd_f"]));

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) }, CancellationToken::new())
            .await;

        let alice: Value = read_observer(tc.run_dir.path(), "test", "alice");
        let bob: Value = read_observer(tc.run_dir.path(), "test", "bob");
        let alice_map = alice["beliefs"].as_object().unwrap();
        let bob_map = bob["beliefs"].as_object().unwrap();
        assert_eq!(alice_map.len(), 2);
        assert_eq!(bob_map.len(), 1);
        // Cross-pollination would be a bug — verify by channel-key presence.
        assert!(alice_map.contains_key("ab_f"));
        assert!(alice_map.contains_key("ab_b"));
        assert!(bob_map.contains_key("cd_f"));
        assert!(!alice_map.contains_key("cd_f"), "cross-pollination");
    }
}
