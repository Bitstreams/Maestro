//! Node lifecycle: `AddNode`, `RemoveNode`, `StartNode`, `StopNode`. Goes through [`NodeFactory`] — image tags /
//! templates / port allocation live in `engine.rs` with the CLI options.
//!
//! `StopMode::Crash`: backend `stop()` returns Remote per spec, then the handler calls `factory.crash()` which SIGKILLs
//! the container. Only place the action layer touches container infra (via the factory abstraction).

use std::sync::Arc;

use async_trait::async_trait;
use maestro_experiment::{AddNode, RemoveNode, StartNode, StopNode};
use maestro_types::{Implementation, NetworkEvent, StopMode};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use crate::actions::{ActionContext, check_cancelled};
use crate::backends::DynBackend;
use crate::scheduler::ActionOutcome;
use crate::targets::resolve_nodes;

#[async_trait]
pub trait NodeFactory: Send + Sync {
    /// AddNode: create a fresh container + daemon + backend for a node that doesn't exist yet. Node state lives in the
    /// container's data volume, which persists across stop/start.
    async fn provision(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>>;

    /// StartNode: resume a previously-stopped node by starting its existing container and reconnecting the backend.
    /// Falls back to `provision` if no container exists for the alias (never added, or decommissioned).
    async fn start(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>>;

    /// StopNode (graceful): stop the daemon's container but KEEP it (and its volume) so `start` can resume. Caller
    /// stops the daemon first via `backend.stop(Graceful)`. Idempotent.
    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// RemoveNode: remove the container AND its volume — the node ceases to exist. Idempotent.
    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;

    /// StopNode (crash): SIGKILL the container but KEEP it (and its volume) so `start` can recover. Idempotent.
    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

pub type FactoryHandle = Arc<dyn NodeFactory>;

fn factory(ctx: &ActionContext) -> Option<FactoryHandle> {
    ctx.factory.clone()
}

pub async fn handle_add_node(ctx: ActionContext, action: AddNode, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    let Some(f) = factory(&ctx) else {
        error!("AddNode: no NodeFactory wired into engine");
        return ActionOutcome::Completed;
    };

    debug!(alias = %action.identifier, implementation = ?action.implementation, "provisioning node");
    let backend = match f.provision(&action.identifier, action.implementation).await {
        Ok(b) => b,
        Err(e) => {
            error!(error = %e, "AddNode: factory.provision failed");
            return ActionOutcome::Completed;
        }
    };

    // Bind the user alias to the backend's reported public_key.
    match backend.identifier().await {
        Ok(public_key) => {
            if let Err(e) = ctx.aliases.bind_node(&action.identifier, &public_key) {
                warn!(error = %e, "AddNode: alias binding rejected");
            }
        }
        Err(e) => warn!(error = %e, "AddNode: backend.identifier() failed"),
    }

    ctx.backends.insert(action.identifier.clone(), backend);
    ActionOutcome::Completed
}

pub async fn handle_remove_node(ctx: ActionContext, action: RemoveNode, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    let Some(f) = factory(&ctx) else {
        error!("RemoveNode: no NodeFactory wired into engine");
        return ActionOutcome::Completed;
    };

    let net = ctx.state.network_read().await;
    let aliases = resolve_nodes(&action.target, &net);
    drop(net);

    if aliases.is_empty() {
        warn!(target = ?action.target, "RemoveNode: target resolved to zero nodes");
        return ActionOutcome::Completed;
    }

    for alias in aliases {
        if cancel.is_cancelled() {
            return ActionOutcome::Cancelled;
        }
        debug!(node = %alias, "removing node");
        ctx.backends.remove(&alias);
        if let Err(e) = f.decommission(&alias).await {
            warn!(error = %e, node = %alias, "RemoveNode: factory.decommission failed");
        }
        // Flag offline so target resolution / payment pool stop picking the removed node. The node entry stays in
        // Network.nodes (no NodeRemoved event variant in v1); the offline flag is sufficient for filtering.
        let _ = ctx.events_sender.send(NetworkEvent::NodeWentOffline { observer: alias.clone(), node: alias });
    }
    ActionOutcome::Completed
}

pub async fn handle_start_node(ctx: ActionContext, action: StartNode, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    let Some(f) = factory(&ctx) else {
        error!("StartNode: no NodeFactory wired into engine");
        return ActionOutcome::Completed;
    };

    // Resolve target. We need each alias's implementation to re-provision — read from the network's Node entries.
    let net = ctx.state.network_read().await;
    let aliases = resolve_nodes(&action.target, &net);
    let impls: Vec<(String, Implementation)> =
        aliases.iter().filter_map(|a| net.nodes.get(a).map(|n| (a.clone(), n.implementation))).collect();
    drop(net);

    if impls.is_empty() {
        warn!(target = ?action.target, "StartNode: target resolved to zero nodes");
        return ActionOutcome::Completed;
    }

    for (alias, implementation) in impls {
        if cancel.is_cancelled() {
            return ActionOutcome::Cancelled;
        }
        if ctx.backends.get(&alias).is_some() {
            // Already running — StartNode on a running node is a no-op. (User can't tell whether it was already running
            // or just provisioned; both end states are identical.)
            debug!(node = %alias, "StartNode: already running");
            continue;
        }
        debug!(node = %alias, ?implementation, "StartNode: starting");
        match f.start(&alias, implementation).await {
            Ok(backend) => {
                // Re-bind alias if public_key is reachable. The public_key should be stable across restarts (same
                // volume dir).
                match backend.identifier().await {
                    Ok(public_key) => {
                        if let Err(e) = ctx.aliases.bind_node(&alias, &public_key) {
                            // Already bound to the same public_key is fine.
                            debug!(error = %e, node = %alias, "StartNode: alias bind (idempotent if same)");
                        }
                    }
                    Err(e) => warn!(error = %e, node = %alias, "StartNode: identifier() failed"),
                }
                ctx.backends.insert(alias.clone(), backend);
                // Flip Network.nodes[alias].online = true so target resolution / payment pool sees the node as
                // routable. `Network::apply(NodeCameOnline)` is a no-op if the node isn't already in the topology
                // (start_node only operates on existing nodes — add_node is a separate handler).
                let _ = ctx.events_sender.send(NetworkEvent::NodeCameOnline { observer: alias.clone(), node: alias });
            }
            Err(e) => {
                error!(error = %e, node = %alias, "StartNode: factory.provision failed");
            }
        }
    }
    ActionOutcome::Completed
}

pub async fn handle_stop_node(ctx: ActionContext, action: StopNode, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    let net = ctx.state.network_read().await;
    let aliases = resolve_nodes(&action.target, &net);
    drop(net);

    let Some(f) = factory(&ctx) else {
        error!("StopNode: no NodeFactory wired into engine");
        return ActionOutcome::Completed;
    };

    for alias in aliases {
        if cancel.is_cancelled() {
            return ActionOutcome::Cancelled;
        }
        // Take the backend out of the registry so further actions on this alias fail fast. Held locally for the stop
        // call below.
        let backend = ctx.backends.remove(&alias);
        match action.mode {
            StopMode::Graceful => {
                // First ask the daemon to shut itself down via RPC. The container exits when the daemon does.
                if let Some(b) = backend {
                    if let Err(e) = b.stop(StopMode::Graceful).await {
                        warn!(error = %e, node = %alias, "StopNode graceful: backend.stop RPC failed");
                    }
                } else {
                    warn!(node = %alias, "StopNode graceful: no backend registered (already stopped?)");
                }
                // Then have the factory remove the container artifact. Volume dir stays so a future StartNode resumes
                // state.
                if let Err(e) = f.graceful_stop(&alias).await {
                    warn!(error = %e, node = %alias, "StopNode graceful: factory.graceful_stop failed");
                }
                debug!(node = %alias, "StopNode (graceful): daemon stopped, container kept (stopped) for a future start");
            }
            StopMode::Crash => {
                // SIGKILL straight to the container — no RPC, no clean shutdown. The backend (if any) is just dropped.
                drop(backend);
                if let Err(e) = f.crash(&alias).await {
                    warn!(error = %e, node = %alias, "StopNode crash: factory.crash failed");
                }
                debug!(node = %alias, "StopNode (crash): container killed");
            }
        }
        // Flip Network.nodes[alias].online = false. Pair with the StartNode emission so target resolution and
        // payment-pool filtering see live truth. Idempotent on replay: NodeWentOffline only mutates an existing
        // node's `online` field; missing nodes are silently ignored.
        let _ = ctx.events_sender.send(NetworkEvent::NodeWentOffline { observer: alias.clone(), node: alias });
    }
    ActionOutcome::Completed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{MockFactory, add_test_node, build_test_ctx};
    use maestro_experiment::{NodeTarget, TargetKeyword};
    use maestro_types::Network;
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    // ---------- handle_add_node -----------------------------------------

    #[tokio::test]
    async fn add_node_provisions_binds_and_registers() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));

        let outcome = handle_add_node(
            tc.ctx.clone(),
            AddNode { identifier: "alice".into(), implementation: Implementation::Cln },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);

        // Backend registered.
        assert!(tc.ctx.backends.get("alice").is_some());
        // Alias bound to factory's synthetic public_key "pk-alice".
        assert_eq!(tc.ctx.aliases.node_identifier_of("alice").as_deref(), Some("pk-alice"));
        // Factory recorded the provision.
        assert!(factory.get_backend("alice").is_some());
    }

    #[tokio::test]
    async fn add_node_without_factory_completes_without_panic() {
        let tc = build_test_ctx(Network::new(), None);
        // Strip the factory.
        let mut ctx = tc.ctx.clone();
        ctx.factory = None;

        let outcome = handle_add_node(
            ctx,
            AddNode { identifier: "alice".into(), implementation: Implementation::Cln },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert!(tc.ctx.backends.get("alice").is_none());
    }

    #[tokio::test]
    async fn add_node_already_cancelled_short_circuits() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle_add_node(
            tc.ctx.clone(),
            AddNode { identifier: "alice".into(), implementation: Implementation::Cln },
            token,
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert!(factory.get_backend("alice").is_none());
    }

    // ---------- handle_remove_node --------------------------------------

    #[tokio::test]
    async fn remove_node_decommissions_and_drops_backend() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        assert!(tc.ctx.backends.get("alice").is_some());

        handle_remove_node(
            tc.ctx.clone(),
            RemoveNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;

        assert!(tc.ctx.backends.get("alice").is_none());
        assert_eq!(factory.decommissioned(), vec!["alice".to_string()]);
    }

    #[tokio::test]
    async fn remove_node_target_zero_resolved_completes() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        // No nodes in network → target Identifier("alice") resolves to [].
        let outcome = handle_remove_node(
            tc.ctx.clone(),
            RemoveNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert!(factory.decommissioned().is_empty());
    }

    #[tokio::test]
    async fn remove_node_keyword_all_decommissions_each() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _ = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _ = add_test_node(&tc.ctx, "carol", "pk-carol").await;

        handle_remove_node(
            tc.ctx.clone(),
            RemoveNode { target: NodeTarget::Keyword(TargetKeyword::All) },
            CancellationToken::new(),
        )
        .await;

        let mut decom = factory.decommissioned();
        decom.sort();
        assert_eq!(decom, vec!["alice", "bob", "carol"]);
        assert_eq!(tc.ctx.backends.len(), 0);
    }

    // ---------- handle_start_node ---------------------------------------

    #[tokio::test]
    async fn start_node_on_running_node_is_noop() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        // Alice is "already running" (registered in backends).
        let outcome = handle_start_node(
            tc.ctx.clone(),
            StartNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        // No factory provision: handler short-circuits when backend is already registered.
        assert_eq!(factory.provision_count("alice"), 0);
    }

    #[tokio::test]
    async fn start_node_after_stop_re_provisions() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        // Stop alice gracefully first.
        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Graceful },
            CancellationToken::new(),
        )
        .await;
        assert!(tc.ctx.backends.get("alice").is_none());

        // Now StartNode should re-provision and re-register.
        let outcome = handle_start_node(
            tc.ctx.clone(),
            StartNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert!(tc.ctx.backends.get("alice").is_some());
        assert_eq!(factory.provision_count("alice"), 1);
    }

    #[tokio::test]
    async fn start_node_target_zero_resolved_completes() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let outcome = handle_start_node(
            tc.ctx.clone(),
            StartNode { target: NodeTarget::Identifier("nope".into()) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(factory.provision_count("nope"), 0);
    }

    #[tokio::test]
    async fn start_node_without_factory_completes_without_panic() {
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        // Wipe ctx.factory.
        let mut ctx = tc.ctx.clone();
        ctx.factory = None;
        let outcome = handle_start_node(
            ctx,
            StartNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
    }

    // ---------- handle_stop_node ----------------------------------------

    #[tokio::test]
    async fn stop_node_graceful_invokes_backend_stop_and_factory() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;

        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Graceful },
            CancellationToken::new(),
        )
        .await;

        // Backend deregistered.
        assert!(tc.ctx.backends.get("alice").is_none());
        // Daemon RPC stop was called.
        assert_eq!(alice.calls().stop_count, 1);
        // Factory graceful_stop was called (container teardown).
        assert_eq!(factory.graceful_stopped(), vec!["alice".to_string()]);
        // Crash and decommission were NOT.
        assert!(factory.crashed().is_empty());
        assert!(factory.decommissioned().is_empty());
    }

    #[tokio::test]
    async fn stop_node_crash_calls_factory_crash_not_backend_stop() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;

        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Crash },
            CancellationToken::new(),
        )
        .await;

        assert!(tc.ctx.backends.get("alice").is_none());
        // Crash bypasses daemon RPC.
        assert_eq!(alice.calls().stop_count, 0);
        assert_eq!(factory.crashed(), vec!["alice".to_string()]);
        // Graceful path was NOT taken.
        assert!(factory.graceful_stopped().is_empty());
    }

    #[tokio::test]
    async fn stop_then_start_round_trips_cleanly() {
        let factory = Arc::new(MockFactory::new());
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;

        // Stop graceful.
        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Graceful },
            CancellationToken::new(),
        )
        .await;
        assert!(tc.ctx.backends.get("alice").is_none());

        // Start again.
        handle_start_node(
            tc.ctx.clone(),
            StartNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;
        assert!(tc.ctx.backends.get("alice").is_some());
        assert_eq!(factory.provision_count("alice"), 1);

        // Identity preserved: public_key is the same one MockFactory minted when add_test_node ran (which doesn't touch
        // the factory). The provision'd backend has public_key "pk-alice" — the factory assigns names from alias.
        let restored = tc.ctx.backends.get("alice").unwrap();
        assert_eq!(restored.identifier().await.unwrap(), "pk-alice");
    }

    // ---------- additional lifecycle coverage ----------

    /// AddNode: when the factory's `provision` errors, the handler must NOT register a backend and must NOT bind the
    /// alias. Currently the handler logs error and returns Completed — that's the contract.
    #[tokio::test]
    async fn add_node_provision_failure_does_not_register() {
        let factory = Arc::new(MockFactory::new());
        factory.fail_provision_after(0); // every provision fails
        let tc = build_test_ctx(Network::new(), Some(factory.clone()));

        let outcome = handle_add_node(
            tc.ctx.clone(),
            AddNode { identifier: "alice".into(), implementation: Implementation::Cln },
            CancellationToken::new(),
        )
        .await;

        assert_eq!(outcome, ActionOutcome::Completed, "errors are non-fatal");
        assert!(tc.ctx.backends.get("alice").is_none(), "no backend on failed provision");
        assert!(tc.ctx.aliases.node_identifier_of("alice").is_none(), "no alias binding on failed provision");
    }

    /// AddNode invoked twice for the same alias: first add registers; second should be observable as either
    /// idempotent (the existing backend remains) or replaced (factory reprovisions, identity preserved by mock).
    /// The current contract is "factory caches by alias → same backend handed back; backend re-registered." Pin it.
    #[tokio::test]
    async fn add_node_duplicate_alias_is_idempotent_identity() {
        let tc = build_test_ctx(Network::new(), None);

        handle_add_node(
            tc.ctx.clone(),
            AddNode { identifier: "alice".into(), implementation: Implementation::Cln },
            CancellationToken::new(),
        )
        .await;
        let first_pk = tc.ctx.backends.get("alice").unwrap().identifier().await.unwrap();

        handle_add_node(
            tc.ctx.clone(),
            AddNode { identifier: "alice".into(), implementation: Implementation::Cln },
            CancellationToken::new(),
        )
        .await;
        let second_pk = tc.ctx.backends.get("alice").unwrap().identifier().await.unwrap();

        assert_eq!(first_pk, second_pk, "duplicate add must keep the same identity");
        assert_eq!(
            tc.factory.provision_count("alice"),
            2,
            "factory is called twice but returns the same cached backend"
        );
    }

    /// RemoveNode on an unknown alias is a silent no-op — must not panic, must not touch other backends.
    #[tokio::test]
    async fn remove_node_unknown_alias_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;

        handle_remove_node(
            tc.ctx.clone(),
            RemoveNode { target: NodeTarget::Identifier("nope".into()) },
            CancellationToken::new(),
        )
        .await;

        assert!(tc.ctx.backends.get("alice").is_some(), "alice's backend must be intact");
        assert!(tc.factory.decommissioned().is_empty(), "factory must not decommission unknown alias");
    }

    /// StopNode + Crash mode: the factory's `crash` is the one that fires, NOT graceful_stop. Pin the asymmetry.
    #[tokio::test]
    async fn stop_node_crash_does_not_invoke_graceful_stop() {
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;

        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Crash },
            CancellationToken::new(),
        )
        .await;

        assert_eq!(tc.factory.crashed(), vec!["alice".to_string()]);
        assert!(tc.factory.graceful_stopped().is_empty(), "graceful_stop must NOT fire under StopMode::Crash");
    }

    /// StopNode already-cancelled returns Cancelled, makes no backend / factory calls.
    #[tokio::test]
    async fn stop_node_already_cancelled_returns_cancelled() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let token = CancellationToken::new();
        token.cancel();

        let outcome = handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Graceful },
            token,
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(alice.calls().stop_count, 0, "no backend stop on cancellation");
        assert!(tc.factory.graceful_stopped().is_empty(), "no factory call on cancellation");
    }

    /// RemoveNode keyword:Any decommissions exactly one node (Any picks one — not all).
    #[tokio::test]
    async fn remove_node_any_decommissions_exactly_one() {
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _ = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _ = add_test_node(&tc.ctx, "carol", "pk-carol").await;

        handle_remove_node(
            tc.ctx.clone(),
            RemoveNode { target: NodeTarget::Keyword(TargetKeyword::Any) },
            CancellationToken::new(),
        )
        .await;

        let decommissioned = tc.factory.decommissioned();
        assert_eq!(decommissioned.len(), 1, "Any picks exactly one node; got {decommissioned:?}");
        // Two of the three backends are still registered.
        let remaining: usize = ["alice", "bob", "carol"].iter().filter(|a| tc.ctx.backends.get(a).is_some()).count();
        assert_eq!(remaining, 2);
    }

    // ---------- lifecycle online-state event emission ------------------------------------------
    //
    // The events are how `Network.nodes[id].online` stays consistent with the backend registry. Without them
    // `target` resolution and the streaming-payment pool keep selecting nodes whose backend has been removed,
    // producing benign-but-noisy "destination backend not registered" warnings.

    #[tokio::test]
    async fn stop_node_emits_node_went_offline() {
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let mut sub = tc.ctx.events_sender.subscribe();

        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Graceful },
            CancellationToken::new(),
        )
        .await;

        let mut saw_offline_for_alice = false;
        while let Ok(ev) = sub.try_recv() {
            if let NetworkEvent::NodeWentOffline { node, .. } = ev
                && node == "alice"
            {
                saw_offline_for_alice = true;
            }
        }
        assert!(saw_offline_for_alice, "stop_node must emit NodeWentOffline so Network.online tracks reality");
    }

    #[tokio::test]
    async fn stop_node_crash_emits_node_went_offline() {
        // Both stop modes must emit the same event — payment-pool filtering and target predicates rely on it.
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let mut sub = tc.ctx.events_sender.subscribe();

        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Crash },
            CancellationToken::new(),
        )
        .await;

        let mut saw = false;
        while let Ok(ev) = sub.try_recv() {
            if matches!(ev, NetworkEvent::NodeWentOffline { ref node, .. } if node == "alice") {
                saw = true;
            }
        }
        assert!(saw, "crash mode must also emit NodeWentOffline");
    }

    #[tokio::test]
    async fn start_node_emits_node_came_online_after_provision() {
        // Stop first so the start path actually re-provisions (start on an already-running node is a no-op and
        // — by design — wouldn't emit an Online event either).
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        handle_stop_node(
            tc.ctx.clone(),
            StopNode { target: NodeTarget::Identifier("alice".into()), mode: StopMode::Graceful },
            CancellationToken::new(),
        )
        .await;
        // Drain the events emitted up to here so we only assert on what start_node produces.
        let mut sub = tc.ctx.events_sender.subscribe();

        // Seed the network's node entry so start_node can read the implementation back out.
        {
            use std::collections::HashMap as HMap;
            let net_arc = tc.ctx.state.network_arc();
            let mut net = net_arc.write().await;
            net.nodes.insert(
                "alice".into(),
                maestro_types::Node {
                    identifier: "alice".into(),
                    implementation: Implementation::Cln,
                    online: false,
                    metadata: HMap::new(),
                },
            );
        }

        handle_start_node(
            tc.ctx.clone(),
            StartNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;

        let mut saw_online_for_alice = false;
        while let Ok(ev) = sub.try_recv() {
            if matches!(ev, NetworkEvent::NodeCameOnline { ref node, .. } if node == "alice") {
                saw_online_for_alice = true;
            }
        }
        assert!(saw_online_for_alice, "start_node must emit NodeCameOnline after successful provision");
    }

    #[tokio::test]
    async fn remove_node_emits_node_went_offline() {
        let tc = build_test_ctx(Network::new(), None);
        let _ = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let mut sub = tc.ctx.events_sender.subscribe();

        handle_remove_node(
            tc.ctx.clone(),
            RemoveNode { target: NodeTarget::Identifier("alice".into()) },
            CancellationToken::new(),
        )
        .await;

        let mut saw = false;
        while let Ok(ev) = sub.try_recv() {
            if matches!(ev, NetworkEvent::NodeWentOffline { ref node, .. } if node == "alice") {
                saw = true;
            }
        }
        assert!(saw, "remove_node must emit NodeWentOffline so payment-pool filtering picks it up");
    }
}
