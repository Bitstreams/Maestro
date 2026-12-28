//! `Snapshot` action: capture ground truth + each observer's raw belief state at one instant into `<output-dir>/<task>/`.
//! Belief curves and Brier scores are derived post-teardown by [`crate::beliefs`]. See SPEC §7.11, §12.2; ANALYSIS §3.

use maestro_backend::RawBeliefState;
use maestro_experiment::Snapshot;
use maestro_types::NetworkEvent;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::actions::{ActionContext, check_cancelled};
use crate::scheduler::ActionOutcome;
use crate::targets::resolve_nodes;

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
    debug!(count = observer_aliases.len(), task = %task_name, "capturing snapshot state");

    // Ground truth: clone the bring-up state and overlay each daemon's authoritative balances, so the capture is
    // self-consistent at the moment without depending on event-broadcast timing. See SPEC §12.2.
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
    // Invariant: balance ≤ capacity. Clamp violations with a warn rather than emit a physical impossibility.
    for (identifier, channel) in network.channels.iter_mut() {
        if channel.balance > channel.capacity {
            warn!(
                channel = %identifier, source = %channel.source, balance = channel.balance, capacity = channel.capacity,
                "Snapshot: balance > capacity; clamping (probable upstream delta/overlay bug)"
            );
            channel.balance = channel.capacity;
        }
    }

    // Capture each observer's raw belief state — no curve compute; that's deferred to post-teardown (SPEC §12.2).
    let captures = observer_aliases.into_iter().map(|alias| {
        let (ctx, network) = (&ctx, &network);
        async move {
            let Some(backend) = ctx.backends.get(&alias) else {
                warn!(node = %alias, "Snapshot: backend not registered; skipping");
                return None;
            };
            match backend.snapshot_state(network, &ctx.aliases).await {
                Ok(state) => Some((alias, state)),
                Err(e) => {
                    warn!(error = %e, node = %alias, "Snapshot: snapshot_state failed; skipping");
                    None
                }
            }
        }
    });
    let states: Vec<(String, RawBeliefState)> = tokio::select! {
        biased;
        _ = cancel.cancelled() => return ActionOutcome::Cancelled,
        captured = futures::future::join_all(captures) => captured.into_iter().flatten().collect(),
    };

    let Some(writer) = ctx.snapshot_writer.as_ref() else {
        debug!("Snapshot: no SnapshotWriter wired (dry-run/test); not writing");
        return ActionOutcome::Completed;
    };
    let relative_path = match writer.write_capture(&task_name, &network, states).await {
        Ok(p) => p,
        Err(e) => {
            warn!(error = %e, task = %task_name, "Snapshot: capture write failed");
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

/// `"run.tasks.snapshot_all"` → `"snapshot_all"`. Falls back to the full path if there's no separator.
fn task_name_from_path(path: &str) -> String {
    path.rsplit('.').next().unwrap_or(path).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{add_test_channel, add_test_node, build_test_ctx};
    use maestro_experiment::{NodeTarget, TargetKeyword};
    use maestro_types::Implementation;
    use maestro_types::Network;
    use std::path::Path;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn read_json(path: &Path) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(path).unwrap()).expect("valid JSON")
    }

    /// Extract one entry from a `<task>.tar.gzip` archive as raw text.
    fn read_archived_text(archive: &Path, entry: &str) -> String {
        use std::io::Read;
        let decoder = flate2::read::GzDecoder::new(std::fs::File::open(archive).unwrap());
        for e in tar::Archive::new(decoder).entries().unwrap() {
            let mut e = e.unwrap();
            if e.path().unwrap().to_string_lossy() == entry {
                let mut body = String::new();
                e.read_to_string(&mut body).unwrap();
                return body;
            }
        }
        panic!("entry {entry} not found in {}", archive.display());
    }

    /// Extract and parse one JSON entry from a `<task>.tar.gzip` archive.
    fn read_archived_json(archive: &Path, entry: &str) -> serde_json::Value {
        serde_json::from_str(&read_archived_text(archive, entry)).expect("valid JSON")
    }

    async fn snapshot_all(ctx: &ActionContext) -> ActionOutcome {
        handle(ctx.clone(), Snapshot { target: NodeTarget::Keyword(TargetKeyword::All) }, CancellationToken::new())
            .await
    }

    #[tokio::test]
    async fn emits_one_pointer_event_pointing_at_the_archive() {
        let tc = build_test_ctx(Network::new(), None);
        add_test_node(&tc.ctx, "alice", "pk-alice").await;
        add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let mut sub = tc.ctx.events_sender.subscribe();
        assert_eq!(snapshot_all(&tc.ctx).await, ActionOutcome::Completed);

        let mut pointers = Vec::new();
        while let Ok(ev) = sub.try_recv() {
            if let NetworkEvent::GraphSnapshot { task, path, .. } = ev {
                pointers.push((task, path));
            }
        }
        assert_eq!(pointers.len(), 1, "exactly one pointer per firing");
        let (task, path) = &pointers[0];
        assert_eq!(task, "test", "event carries the task name");
        assert_eq!(path, "test.tar.gzip", "pointer path is the per-task archive");
    }

    #[tokio::test]
    async fn writes_topology_and_one_state_file_per_observer() {
        let tc = build_test_ctx(Network::new(), None);
        add_test_node(&tc.ctx, "alice", "pk-alice").await;
        add_test_node(&tc.ctx, "bob", "pk-bob").await;
        snapshot_all(&tc.ctx).await;

        let task_dir = tc.run_dir.path().join("test");
        assert!(task_dir.join("topology.json").is_file());
        // MockBackend defaults to a CLN state.
        assert!(task_dir.join("state/alice.clnstate").is_file());
        assert!(task_dir.join("state/bob.clnstate").is_file());
        // No beliefs are computed live — `beliefs/` + `brier_scores.jsonl` are filled only by the post-teardown pass.
        assert!(!task_dir.join("beliefs").exists());
        assert!(!task_dir.join("brier_scores.jsonl").exists());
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
        assert!(!tc.run_dir.path().join("test").exists());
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

    #[tokio::test]
    async fn overlays_local_balances_onto_topology() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        alice.set_balances_response(vec![("daemon-ab".into(), 750_000)]);

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;

        let parsed = read_json(&tc.run_dir.path().join("test/topology.json"));
        assert_eq!(parsed["topology"]["channels"]["ab_f"]["balance"].as_u64(), Some(750_000));
    }

    #[tokio::test]
    async fn skips_observers_with_missing_backends() {
        let tc = build_test_ctx(Network::new(), None);
        add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        tc.ctx.backends.remove("bob");

        assert_eq!(snapshot_all(&tc.ctx).await, ActionOutcome::Completed);
        let state_dir = tc.run_dir.path().join("test/state");
        assert!(state_dir.join("alice.clnstate").is_file());
        assert!(!state_dir.join("bob.clnstate").exists(), "removed backend → no state file");
    }

    /// Two observers that each take a second to answer are captured in less than two.
    #[tokio::test(start_paused = true)]
    async fn asks_all_observers_at_the_same_time() {
        let tc = build_test_ctx(Network::new(), None);
        for (alias, public_key) in [("alice", "pk-alice"), ("bob", "pk-bob")] {
            add_test_node(&tc.ctx, alias, public_key).await.set_snapshot_state_delay(Duration::from_secs(1));
        }
        let started = tokio::time::Instant::now();
        assert_eq!(snapshot_all(&tc.ctx).await, ActionOutcome::Completed);
        assert!(started.elapsed() < Duration::from_secs(2));
        let state_dir = tc.run_dir.path().join("test/state");
        assert!(state_dir.join("alice.clnstate").is_file() && state_dir.join("bob.clnstate").is_file());
    }

    #[tokio::test]
    async fn no_observers_produces_no_dir_and_no_pointer() {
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
        assert!(!pointer_seen);
    }

    /// Full path: capture raw state live, then the post-teardown pass expands it into `beliefs/<o>.json` + a
    /// `brier_scores.jsonl` line. Alice observes a bob↔carol channel she isn't an endpoint of.
    #[tokio::test]
    async fn capture_then_compute_writes_observer_beliefs() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "bc_f", "bob", "carol", 1_000_000, "daemon-bc").await;
        // Alice's askrene view: one edge bob→carol (channel bc_f), no learned bounds → `[0, capacity]` prior.
        alice.set_snapshot_state(maestro_backend::RawBeliefState {
            implementation: Implementation::Cln,
            json: r#"{"edges":[{"channel":"bc_f","capacity_msat":1000000,"floor":0,"ceiling":1000000}]}"#.into(),
        });

        handle(tc.ctx.clone(), Snapshot { target: NodeTarget::Identifier("alice".into()) }, CancellationToken::new())
            .await;
        let writer = tc.ctx.snapshot_writer.as_ref().unwrap();
        crate::beliefs::compute_pending(writer).await;

        // The task dir was packed into `test.tar.gzip` and removed; read the belief file back out of the archive.
        let archive = tc.run_dir.path().join("test.tar.gzip");
        assert!(archive.is_file(), "snapshot archived to a tarball");
        assert!(!tc.run_dir.path().join("test").exists(), "directory removed after archiving");
        let beliefs = read_archived_json(&archive, "test/beliefs/alice.json");
        assert_eq!(beliefs["observer"], "alice");
        assert!(beliefs["beliefs"]["bc_f"].is_array(), "alice has a belief curve for bc_f");

        // Brier lives in brier_scores.jsonl — one {observer, brier} object per line.
        let brier_jsonl = read_archived_text(&archive, "test/brier_scores.jsonl");
        let alice_brier: serde_json::Value =
            serde_json::from_str(brier_jsonl.lines().next().expect("one Brier line")).unwrap();
        assert_eq!(alice_brier["observer"], "alice");
        assert_eq!(alice_brier["brier"]["bc_f"]["kind"].as_str(), Some("matched"));
    }
}
