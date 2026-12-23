//! Channel handlers: `OpenChannel`, `CloseChannel`, `SetChannelPolicy`. Each dispatches to the right backend and keeps
//! the alias map in sync.
//!
//! A Lightning channel is two directional `Channel` records (`{source}→{destination}` and `{destination}→{source}`).
//! `OpenChannel` calls `backend.open_channel` once on the funder side, then synthesizes aliases + `ChannelOpened`
//! events for *both* directions so the engine's in-memory `Network` carries both halves. `CloseChannel` takes one
//! alias, closes via the owner's backend once, then emits `ChannelClosed` for both halves.
//!
//! `SetChannelPolicy` is per-direction — `resolve_channels` returns directional matches; one backend call per match,
//! one `PolicyChanged` per success. Per-channel errors log but don't fail the action.

use crate::actions::{ActionContext, check_cancelled};
use crate::scheduler::ActionOutcome;
use crate::targets::resolve_channels;
use maestro_experiment::{CloseChannel, OpenChannel, SetChannelPolicy};
use maestro_types::{ChannelPolicy, NetworkEvent};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

pub async fn handle_open(ctx: ActionContext, action: OpenChannel, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }

    let Some(backend) = ctx.backends.get(&action.source) else {
        error!(source = %action.source, "OpenChannel: source backend not registered");
        return ActionOutcome::Completed;
    };
    let Some(destination_public_key) = ctx.aliases.node_identifier_of(&action.destination) else {
        error!(
            destination = %action.destination,
            "OpenChannel: destination has no public_key binding"
        );
        return ActionOutcome::Completed;
    };

    debug!(
        source = %action.source,
        destination = %action.destination,
        capacity = action.capacity,
        "opening channel"
    );

    // Auto-fund: bring-up only funded topology sources. Mid-run opens may target a depleted source or a brand-new one.
    // Top up to the same target bring-up uses so CLI funding flags apply uniformly.
    let target = crate::funding::target_msat(action.capacity, &ctx.funding);
    let have = backend.wallet_balance().await.unwrap_or(0);
    if have < target {
        let topup = target.saturating_sub(have);
        match crate::funding::top_up(&action.source, &backend, &ctx.settlement, topup).await {
            Ok(_) => {
                if let Err(e) = ctx.settlement.mine_blocks(6, None).await {
                    warn!(error = %e, "OpenChannel: mine confirmation blocks failed");
                }
                crate::funding::wait_for_balance(&backend, target).await;
            }
            Err(e) => {
                warn!(error = %e, source = %action.source, "OpenChannel: auto-fund failed; trying open anyway");
            }
        }
    }

    // Runtime `OpenChannel` action doesn't carry a push field; counterparty starts with zero outbound. Adding a
    // `push` knob on the action is a future change.
    let daemon_identifier = match backend.open_channel(&destination_public_key, action.capacity, 0).await {
        Ok(identifier) => identifier,
        Err(e) => {
            error!(error = %e, "OpenChannel: backend rejected");
            return ActionOutcome::Completed;
        }
    };

    // One Lightning channel = two directional `Channel` records sharing the same daemon-side channel
    // identifier. Bind aliases and emit `ChannelOpened` for each direction.
    let forward_alias = format!("{}->{}", action.source, action.destination);
    let reverse_alias = format!("{}->{}", action.destination, action.source);
    if let Err(e) = ctx.aliases.bind_channel(&forward_alias, &daemon_identifier) {
        warn!(error = %e, alias = %forward_alias, "OpenChannel: forward alias binding rejected");
    }
    if let Err(e) = ctx.aliases.bind_channel(&reverse_alias, &daemon_identifier) {
        warn!(error = %e, alias = %reverse_alias, "OpenChannel: reverse alias binding rejected");
    }

    let _ = ctx.events_sender.send(NetworkEvent::ChannelOpened {
        observer: action.source.clone(),
        channel: forward_alias,
        source: action.source.clone(),
        destination: action.destination.clone(),
        capacity: action.capacity,
    });
    let _ = ctx.events_sender.send(NetworkEvent::ChannelOpened {
        observer: action.destination.clone(),
        channel: reverse_alias,
        source: action.destination.clone(),
        destination: action.source.clone(),
        capacity: action.capacity,
    });

    ActionOutcome::Completed
}

pub async fn handle_close(ctx: ActionContext, action: CloseChannel, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }

    let Some(daemon_identifier) = ctx.aliases.channel_identifier_of(&action.identifier) else {
        error!(channel = %action.identifier, "CloseChannel: unknown channel alias");
        return ActionOutcome::Completed;
    };

    // Locate this direction's record + its sibling. Closing a Lightning channel terminates both directional
    // records — we emit `ChannelClosed` for each.
    let net = ctx.state.network_read().await;
    let Some(this) = net.channels.get(&action.identifier).cloned() else {
        drop(net);
        error!(channel = %action.identifier, "CloseChannel: channel not in network state");
        return ActionOutcome::Completed;
    };
    let partner_alias = net
        .channels
        .values()
        .find(|c| c.source == this.destination && c.destination == this.source)
        .map(|c| c.identifier.clone());
    drop(net);

    let Some(backend) = ctx.backends.get(&this.source) else {
        error!(node = %this.source, "CloseChannel: owner backend not registered");
        return ActionOutcome::Completed;
    };

    debug!(channel = %action.identifier, kind = ?action.kind, "closing channel");
    if let Err(e) = backend.close_channel(&daemon_identifier, action.kind).await {
        error!(error = %e, "CloseChannel: backend rejected");
        return ActionOutcome::Completed;
    }

    // Emit ChannelClosed for both directions. The alias binding stays — closed channels don't get new events
    // from the daemon, and `Network::apply(ChannelClosed)` flips the `closed` flag so analysis can filter.
    let _ = ctx
        .events_sender
        .send(NetworkEvent::ChannelClosed { observer: this.source.clone(), channel: action.identifier.clone() });
    if let Some(partner_alias) = partner_alias {
        let _ = ctx
            .events_sender
            .send(NetworkEvent::ChannelClosed { observer: this.destination.clone(), channel: partner_alias.clone() });
    }
    ActionOutcome::Completed
}

pub async fn handle_set_policy(
    ctx: ActionContext,
    action: SetChannelPolicy,
    cancel: CancellationToken,
) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    if !action.has_any_field() {
        warn!("SetChannelPolicy: no fields to update; treating as no-op");
        return ActionOutcome::Completed;
    }

    let net = ctx.state.network_read().await;
    let channels = resolve_channels(&action.target, &net);
    let owners: Vec<(String, String, ChannelPolicy)> = channels
        .iter()
        .filter_map(|identifier| {
            let channel = net.channels.get(identifier)?;
            Some((identifier.clone(), channel.source.clone(), action.overlay(&channel.policy)))
        })
        .collect();
    drop(net);

    if owners.is_empty() {
        warn!(target = ?action.target, "SetChannelPolicy: target resolved to zero channels");
        return ActionOutcome::Completed;
    }

    for (channel_alias, owner_alias, policy) in owners {
        if cancel.is_cancelled() {
            return ActionOutcome::Cancelled;
        }
        let Some(daemon_identifier) = ctx.aliases.channel_identifier_of(&channel_alias) else {
            warn!(channel = %channel_alias, "SetChannelPolicy: no daemon-id binding; skipping");
            continue;
        };
        let Some(backend) = ctx.backends.get(&owner_alias) else {
            warn!(node = %owner_alias, "SetChannelPolicy: owner backend not registered; skipping");
            continue;
        };
        let push = backend.update_policy(
            &daemon_identifier,
            action.fee_base,
            action.fee_per_million,
            action.htlc_minimum,
            action.htlc_maximum,
            action.cltv_expiry_delta,
            action.enabled,
        );
        match push.await {
            Ok(()) => {
                let _ = ctx.events_sender.send(NetworkEvent::PolicyChanged {
                    observer: owner_alias,
                    channel: channel_alias,
                    policy,
                });
            }
            Err(e) => warn!(error = %e, channel = %channel_alias, "SetChannelPolicy: backend rejected"),
        }
    }

    ActionOutcome::Completed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{add_test_channel, add_test_node, build_test_ctx};
    use maestro_experiment::{ChannelTarget, Comparison, TargetKeyword};
    use maestro_types::{Close, Network, NetworkEvent};
    use tokio_util::sync::CancellationToken;

    // ---------- handle_open ---------------------------------------------

    #[tokio::test]
    async fn open_dispatches_to_source_with_destination_public_key() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_open_channel_identifier("daemon-id-42");

        let action = OpenChannel { source: "alice".into(), destination: "bob".into(), capacity: 1_000_000 };
        let outcome = handle_open(tc.ctx.clone(), action, CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);

        let calls = alice.calls();
        assert_eq!(calls.open_channel.len(), 1);
        assert_eq!(calls.open_channel[0], ("pk-bob".into(), 1_000_000));
    }

    #[tokio::test]
    async fn open_binds_alias_after_success() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_open_channel_identifier("daemon-id-42");

        handle_open(
            tc.ctx.clone(),
            OpenChannel { source: "alice".into(), destination: "bob".into(), capacity: 1_000_000 },
            CancellationToken::new(),
        )
        .await;

        // Both directional aliases bound to the same daemon-id.
        assert_eq!(tc.ctx.aliases.channel_identifier_of("alice->bob").as_deref(), Some("daemon-id-42"));
        assert_eq!(tc.ctx.aliases.channel_identifier_of("bob->alice").as_deref(), Some("daemon-id-42"));
    }

    #[tokio::test]
    async fn open_emits_channel_opened_for_each_direction() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.set_open_channel_identifier("daemon-id-7");

        let mut sub = tc.ctx.state.subscribe();

        handle_open(
            tc.ctx.clone(),
            OpenChannel { source: "alice".into(), destination: "bob".into(), capacity: 500_000 },
            CancellationToken::new(),
        )
        .await;

        // Two synthetic events: one per direction.
        let mut forward = false;
        let mut reverse = false;
        for _ in 0..2 {
            let ev = tokio::time::timeout(std::time::Duration::from_secs(1), sub.recv())
                .await
                .expect("timeout waiting for event")
                .expect("recv ok");
            match ev {
                NetworkEvent::ChannelOpened { channel, source, destination, capacity, .. } => {
                    if channel == "alice->bob" && source == "alice" && destination == "bob" {
                        assert_eq!(capacity, 500_000);
                        forward = true;
                    } else if channel == "bob->alice" && source == "bob" && destination == "alice" {
                        assert_eq!(capacity, 500_000);
                        reverse = true;
                    }
                }
                other => panic!("expected ChannelOpened, got {other:?}"),
            }
        }
        assert!(forward && reverse);
    }

    #[tokio::test]
    async fn open_with_unknown_source_logs_and_completes() {
        let tc = build_test_ctx(Network::new(), None);
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // alice not registered.
        let outcome = handle_open(
            tc.ctx.clone(),
            OpenChannel { source: "alice".into(), destination: "bob".into(), capacity: 100_000 },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        // No channel alias bound.
        assert!(tc.ctx.aliases.channel_identifier_of("alice->bob").is_none());
    }

    #[tokio::test]
    async fn open_with_unknown_destination_public_key_does_not_dispatch() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        // bob registered as backend but no public_key alias binding... add_test_node does both, so simulate by removing
        // the binding. Instead: only add alice; refer to bob in destination.
        let outcome = handle_open(
            tc.ctx.clone(),
            OpenChannel { source: "alice".into(), destination: "ghost".into(), capacity: 100_000 },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().open_channel.len(), 0);
    }

    #[tokio::test]
    async fn open_when_backend_errors_does_not_bind() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        alice.force_next_error();

        let outcome = handle_open(
            tc.ctx.clone(),
            OpenChannel { source: "alice".into(), destination: "bob".into(), capacity: 100_000 },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert!(tc.ctx.aliases.channel_identifier_of("alice->bob").is_none());
    }

    #[tokio::test]
    async fn open_already_cancelled_short_circuits() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle_open(
            tc.ctx.clone(),
            OpenChannel { source: "alice".into(), destination: "bob".into(), capacity: 100_000 },
            token,
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(alice.calls().open_channel.len(), 0);
    }

    // ---------- handle_close --------------------------------------------

    #[tokio::test]
    async fn close_dispatches_through_owner_backend() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;

        let outcome = handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);

        let calls = alice.calls();
        assert_eq!(calls.close_channel.len(), 1);
        assert_eq!(calls.close_channel[0].0, "daemon-ab");
        assert_eq!(calls.close_channel[0].1, Close::Cooperative);
    }

    #[tokio::test]
    async fn close_emits_event_for_both_directions() {
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        add_test_channel(&tc.ctx, "ab_b", "bob", "alice", 1_000_000, "daemon-ab").await;

        let mut sub = tc.ctx.state.subscribe();
        handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;

        // Both directional ChannelClosed events emitted.
        let mut forward = false;
        let mut reverse = false;
        for _ in 0..2 {
            let ev = tokio::time::timeout(std::time::Duration::from_secs(1), sub.recv())
                .await
                .expect("timeout")
                .expect("recv");
            if let NetworkEvent::ChannelClosed { channel, .. } = ev {
                if channel == "ab_f" {
                    forward = true;
                }
                if channel == "ab_b" {
                    reverse = true;
                }
            }
        }
        assert!(forward && reverse);
    }

    #[tokio::test]
    async fn close_unknown_alias_completes_without_dispatch() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let outcome = handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "nope".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().close_channel.len(), 0);
    }

    #[tokio::test]
    async fn close_already_cancelled_returns_cancelled() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        let token = CancellationToken::new();
        token.cancel();
        let outcome =
            handle_close(tc.ctx.clone(), CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative }, token)
                .await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(alice.calls().close_channel.len(), 0, "cancelled close must not dispatch");
    }

    #[tokio::test]
    async fn close_unilateral_kind_passes_through_to_backend() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;

        handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Unilateral },
            CancellationToken::new(),
        )
        .await;
        let calls = alice.calls();
        assert_eq!(calls.close_channel.len(), 1);
        assert_eq!(calls.close_channel[0].1, Close::Unilateral, "kind must reach backend unchanged");
    }

    #[tokio::test]
    async fn close_backend_error_does_not_emit_closed_event() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        alice.force_next_error();

        let mut sub = tc.ctx.state.subscribe();
        let outcome = handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;
        // Action still completes (errors are non-fatal); no ChannelClosed event emitted.
        assert_eq!(outcome, ActionOutcome::Completed);
        let mut received_closed = false;
        while let Ok(ev) = sub.try_recv() {
            if matches!(ev, NetworkEvent::ChannelClosed { .. }) {
                received_closed = true;
            }
        }
        assert!(!received_closed, "ChannelClosed must not be emitted when backend errored");
    }

    #[tokio::test]
    async fn close_owner_backend_missing_completes_without_dispatch() {
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        // Remove alice's backend AFTER the channel was created — simulates the race where a `RemoveNode` ran before
        // the schedule got to its `CloseChannel`.
        tc.ctx.backends.remove("alice");

        let outcome = handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
    }

    #[tokio::test]
    async fn close_channel_missing_from_network_completes_without_dispatch() {
        // Alias map binds the channel, but the network state has been mutated (e.g. by a prior ChannelClosed apply) so
        // the channel is no longer in `network.channels`. handle_close must not panic and must not dispatch.
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // Bind only the alias, do NOT call add_test_channel — so network.channels is empty.
        let _ = tc.ctx.aliases.bind_channel("ab_f", "daemon-ab");

        let outcome = handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().close_channel.len(), 0, "no dispatch without a network record to drive routing");
    }

    #[tokio::test]
    async fn close_unidirectional_channel_only_emits_one_event() {
        // Single directional record (no partner edge). The handler still closes and emits, but only the one direction.
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;
        // Note: NO partner ab_b channel added. This is a pathological topology but the handler must cope.

        let mut sub = tc.ctx.state.subscribe();
        handle_close(
            tc.ctx.clone(),
            CloseChannel { identifier: "ab_f".into(), kind: Close::Cooperative },
            CancellationToken::new(),
        )
        .await;
        let mut count = 0;
        while let Ok(ev) = sub.try_recv() {
            if matches!(ev, NetworkEvent::ChannelClosed { .. }) {
                count += 1;
            }
        }
        assert_eq!(count, 1, "missing partner edge → exactly one ChannelClosed event");
    }

    // ---------- handle_set_policy ---------------------------------------

    #[tokio::test]
    async fn set_policy_no_fields_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab_f", "alice", "bob", 1_000_000, "daemon-ab").await;

        let outcome = handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy {
                target: ChannelTarget::Identifier("ab_f".into()),
                fee_base: None,
                fee_per_million: None,
                htlc_minimum: None,
                htlc_maximum: None,
                cltv_expiry_delta: None,
                enabled: None,
            },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().update_policy.len(), 0);
    }

    #[tokio::test]
    async fn set_policy_dispatches_per_resolved_channel() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        add_test_channel(&tc.ctx, "bc", "bob", "carol", 2_000_000, "d-bc").await;

        let outcome = handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy {
                target: ChannelTarget::Keyword(TargetKeyword::All),
                fee_base: Some(2000),
                fee_per_million: None,
                htlc_minimum: None,
                htlc_maximum: None,
                cltv_expiry_delta: None,
                enabled: None,
            },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);

        // ab is owned by alice → alice's backend gets the call.
        let alice_calls = alice.calls();
        assert_eq!(alice_calls.update_policy.len(), 1);
        assert_eq!(alice_calls.update_policy[0].channel, "d-ab");
        assert_eq!(alice_calls.update_policy[0].fee_base, Some(2000));

        // bc is owned by bob → bob's backend.
        let bob_calls = bob.calls();
        assert_eq!(bob_calls.update_policy.len(), 1);
        assert_eq!(bob_calls.update_policy[0].channel, "d-bc");
    }

    #[tokio::test]
    async fn set_policy_target_resolves_zero_completes() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        // No channels added.
        let outcome = handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy {
                target: ChannelTarget::Match(vec![maestro_experiment::ChannelPredicate::Capacity {
                    comparison: Comparison::Above,
                    value: u64::MAX - 1,
                }]),
                fee_base: Some(1),
                fee_per_million: None,
                htlc_minimum: None,
                htlc_maximum: None,
                cltv_expiry_delta: None,
                enabled: None,
            },
            CancellationToken::new(),
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().update_policy.len(), 0);
    }

    #[tokio::test]
    async fn set_policy_per_channel_error_does_not_abort() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        add_test_channel(&tc.ctx, "bc", "bob", "carol", 2_000_000, "d-bc").await;
        // First update on alice fails, but bc on bob should still go.
        alice.force_next_error();

        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy {
                target: ChannelTarget::Keyword(TargetKeyword::All),
                fee_base: Some(2000),
                fee_per_million: None,
                htlc_minimum: None,
                htlc_maximum: None,
                cltv_expiry_delta: None,
                enabled: None,
            },
            CancellationToken::new(),
        )
        .await;

        // alice was called once (and errored); bob was still called.
        assert_eq!(alice.calls().update_policy.len(), 1);
        assert_eq!(bob.calls().update_policy.len(), 1);
    }

    /// Builds a `SetChannelPolicy` with `target` set and every other field None. Test helper for the per-field tests
    /// below — each test sets exactly one field via destructuring.
    fn empty_set_policy(target: ChannelTarget) -> SetChannelPolicy {
        SetChannelPolicy {
            target,
            fee_base: None,
            fee_per_million: None,
            htlc_minimum: None,
            htlc_maximum: None,
            cltv_expiry_delta: None,
            enabled: None,
        }
    }

    #[tokio::test]
    async fn set_policy_each_field_routes_through_to_backend() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;

        // Each policy field gets its own one-off action so we can verify the per-field wiring in isolation. If somebody
        // wires fee_base into the htlc_minimum slot, exactly one of these will catch it.
        let actions = vec![
            SetChannelPolicy { fee_base: Some(2_000), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
            SetChannelPolicy { fee_per_million: Some(50), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
            SetChannelPolicy { htlc_minimum: Some(1_500), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
            SetChannelPolicy {
                htlc_maximum: Some(900_000),
                ..empty_set_policy(ChannelTarget::Identifier("ab".into()))
            },
            SetChannelPolicy {
                cltv_expiry_delta: Some(72),
                ..empty_set_policy(ChannelTarget::Identifier("ab".into()))
            },
            SetChannelPolicy { enabled: Some(false), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
        ];
        for a in actions {
            handle_set_policy(tc.ctx.clone(), a, CancellationToken::new()).await;
        }
        let calls = alice.calls();
        assert_eq!(calls.update_policy.len(), 6, "each of the six fields produced one call");
        // Each call should have set exactly its named field — all others None.
        let by_field: Vec<_> = calls.update_policy.iter().collect();
        assert_eq!(by_field[0].fee_base, Some(2_000));
        assert!(by_field[0].fee_per_million.is_none() && by_field[0].htlc_minimum.is_none());
        assert_eq!(by_field[1].fee_per_million, Some(50));
        assert_eq!(by_field[2].htlc_minimum, Some(1_500));
        assert_eq!(by_field[3].htlc_maximum, Some(900_000));
        assert_eq!(by_field[4].cltv_expiry_delta, Some(72));
        assert_eq!(by_field[5].enabled, Some(false));
    }

    #[tokio::test]
    async fn set_policy_composite_update_passes_all_fields_together() {
        // Some daemons accept a multi-field update in one call. The handler must pass every set field to the backend
        // in a single `update_policy` invocation, not split into N calls.
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;

        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy {
                target: ChannelTarget::Identifier("ab".into()),
                fee_base: Some(500),
                fee_per_million: Some(20),
                htlc_minimum: Some(1),
                htlc_maximum: Some(100_000),
                cltv_expiry_delta: Some(40),
                enabled: Some(true),
            },
            CancellationToken::new(),
        )
        .await;

        let calls = alice.calls();
        assert_eq!(calls.update_policy.len(), 1, "composite update is one backend call, not many");
        let call = &calls.update_policy[0];
        assert_eq!(call.fee_base, Some(500));
        assert_eq!(call.fee_per_million, Some(20));
        assert_eq!(call.htlc_minimum, Some(1));
        assert_eq!(call.htlc_maximum, Some(100_000));
        assert_eq!(call.cltv_expiry_delta, Some(40));
        assert_eq!(call.enabled, Some(true));
    }

    #[tokio::test]
    async fn set_policy_any_target_dispatches_to_exactly_one_channel() {
        // `Any` is a single-channel pick. Even with N channels available, exactly one backend call should fire.
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        add_test_channel(&tc.ctx, "bc", "bob", "carol", 2_000_000, "d-bc").await;

        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy { fee_base: Some(123), ..empty_set_policy(ChannelTarget::Keyword(TargetKeyword::Any)) },
            CancellationToken::new(),
        )
        .await;

        let total = alice.calls().update_policy.len() + bob.calls().update_policy.len();
        assert_eq!(total, 1, "Any picks exactly one channel; saw {total} total update_policy calls");
    }

    #[tokio::test]
    async fn set_policy_predicate_target_picks_matching_channels_only() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 500_000, "d-ab").await; // capacity 500k
        add_test_channel(&tc.ctx, "bc", "bob", "carol", 2_000_000, "d-bc").await; // capacity 2M

        // Match channels with capacity above 1M — only bc should match.
        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy {
                fee_base: Some(777),
                ..empty_set_policy(ChannelTarget::Match(vec![maestro_experiment::ChannelPredicate::Capacity {
                    comparison: Comparison::Above,
                    value: 1_000_000,
                }]))
            },
            CancellationToken::new(),
        )
        .await;

        assert_eq!(
            alice.calls().update_policy.len(),
            0,
            "ab's capacity is below threshold — alice should not be touched"
        );
        let bob_calls = bob.calls();
        assert_eq!(bob_calls.update_policy.len(), 1);
        assert_eq!(bob_calls.update_policy[0].channel, "d-bc");
        assert_eq!(bob_calls.update_policy[0].fee_base, Some(777));
    }

    #[tokio::test]
    async fn set_policy_already_cancelled_returns_cancelled() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy { fee_base: Some(1), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
            token,
        )
        .await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(alice.calls().update_policy.len(), 0);
    }

    #[tokio::test]
    async fn set_policy_skips_channels_without_daemon_binding() {
        // Channel exists in the network state but its daemon-id was never bound (alias.bind_channel was never called).
        // The handler must silently skip rather than panic, and must still process other channels.
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        // Insert bc into network state but DON'T bind its daemon-id.
        {
            use maestro_types::{Channel, ChannelPolicy};
            use std::collections::HashMap as HMap;
            let net_arc = tc.ctx.state.network_arc();
            let mut net = net_arc.write().await;
            net.channels.insert(
                "bc".into(),
                Channel {
                    identifier: "bc".into(),
                    source: "bob".into(),
                    destination: "carol".into(),
                    capacity: 1_000_000,
                    balance: 500_000,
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
                    metadata: HMap::new(),
                },
            );
        }

        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy { fee_base: Some(42), ..empty_set_policy(ChannelTarget::Keyword(TargetKeyword::All)) },
            CancellationToken::new(),
        )
        .await;

        // ab was processed; bc skipped silently.
        assert_eq!(alice.calls().update_policy.len(), 1);
        assert_eq!(bob.calls().update_policy.len(), 0, "bob's bc has no daemon-id binding → must be skipped");
    }

    #[tokio::test]
    async fn set_policy_skips_channels_whose_owner_backend_missing() {
        // Owner alias is in the topology but its backend was removed (e.g. a prior RemoveNode action). handle_set_policy
        // must skip these channels silently.
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let _carol = add_test_node(&tc.ctx, "carol", "pk-carol").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        add_test_channel(&tc.ctx, "bc", "bob", "carol", 1_000_000, "d-bc").await;
        tc.ctx.backends.remove("alice"); // alice owns ab.

        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy { fee_base: Some(7), ..empty_set_policy(ChannelTarget::Keyword(TargetKeyword::All)) },
            CancellationToken::new(),
        )
        .await;

        // alice's backend is gone, so ab is skipped. bc is processed.
        let bob_calls = bob.calls();
        assert_eq!(bob_calls.update_policy.len(), 1);
        assert_eq!(bob_calls.update_policy[0].channel, "d-bc");
    }

    #[tokio::test]
    async fn set_policy_success_emits_policy_changed_and_updates_state() {
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        let before = tc.ctx.state.network_read().await.channels["ab"].policy.clone();

        let mut sub = tc.ctx.state.subscribe();
        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy { fee_base: Some(2_000), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
            CancellationToken::new(),
        )
        .await;

        // Keyed by the directional alias, observed by its owner; only the set field moves.
        let policy = ChannelPolicy { fee_base: 2_000, ..before };
        assert_eq!(
            sub.try_recv().expect("one PolicyChanged"),
            NetworkEvent::PolicyChanged { observer: "alice".into(), channel: "ab".into(), policy: policy.clone() }
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(tc.ctx.state.network_read().await.channels["ab"].policy, policy);
    }

    #[tokio::test]
    async fn set_policy_backend_error_emits_nothing_and_leaves_state() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        add_test_channel(&tc.ctx, "ab", "alice", "bob", 1_000_000, "d-ab").await;
        let before = tc.ctx.state.network_read().await.channels["ab"].policy.clone();
        alice.force_next_error();

        let mut sub = tc.ctx.state.subscribe();
        handle_set_policy(
            tc.ctx.clone(),
            SetChannelPolicy { fee_base: Some(2_000), ..empty_set_policy(ChannelTarget::Identifier("ab".into())) },
            CancellationToken::new(),
        )
        .await;

        assert_eq!(alice.calls().update_policy.len(), 1, "the push was attempted");
        assert!(sub.try_recv().is_err(), "a rejected push must not emit PolicyChanged");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(tc.ctx.state.network_read().await.channels["ab"].policy, before);
    }
}
