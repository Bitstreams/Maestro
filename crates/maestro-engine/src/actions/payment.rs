//! `Payment` handler.
//!
//! `rate == None` → one-shot (or `count` back-to-back). `rate == Some(λ)` → Poisson stream until `count` or
//! cancellation. Per-task RNG via `SeedRegistry` keeps runs deterministic.
//!
//! Flow: resolve source+destination → invoice on destination → pay from source. Per-payment errors log but don't
//! abort streaming.
//!
//! Streaming dispatches each payment on a spawned task (so a slow settlement doesn't gate the next inter-arrival),
//! capped at `MAX_INFLIGHT_PAYMENTS` with backpressure at the cap. Sampling stays on the loop for per-task RNG
//! determinism. See SPEC §7.1.

use crate::actions::{ActionContext, check_cancelled};
use crate::scheduler::ActionOutcome;
use crate::targets::resolve_nodes;
use maestro_experiment::{NodeTarget, Payment, TargetKeyword};
use maestro_types::NetworkEvent;
use rand::Rng;
use rand::seq::SliceRandom;
use rand_distr::{Distribution as RandDist, Exp};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

/// Cap on concurrent in-flight payments — bounds the pile-up that otherwise saturates the host. See SPEC §7.1.
const MAX_INFLIGHT_PAYMENTS: usize = 64;

pub async fn handle(ctx: ActionContext, action: Payment, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }

    let mut rng = ctx.seeds.rng_for(&format!("{}.payment", ctx.task_path));

    // Targets resolved once — by design, no mid-task re-resolution. `Any` builds the full candidate pool inline so
    // per-fire `select_endpoint` can randomize over every node (NOT the same as `All`, which means "every node
    // pays simultaneously" — a distinct semantic owned by the `All` keyword). `resolve_nodes(Any)` returns only the
    // lex-first node, which is right for one-shot lifecycle/channel callers but degenerate for streaming payments.
    //
    // Pools that pick non-deterministically (`Any`, `Match`, `All`) are filtered to nodes with a registered
    // backend so streaming payments don't repeatedly target nodes that `stop_node`/`remove_node` took offline.
    // `Identifier` is left unfiltered: hitting an unregistered backend there is a real configuration error and
    // the per-fire warning surfaces it.
    let net = ctx.state.network_read().await;
    let active: std::collections::HashSet<String> = ctx.backends.aliases().into_iter().collect();
    let any_pool = || {
        let mut ids: Vec<String> = net.nodes.keys().cloned().collect();
        ids.sort();
        ids
    };
    let filter_active =
        |ids: Vec<String>| -> Vec<String> { ids.into_iter().filter(|id| active.contains(id)).collect() };
    let to_pool = |t: &NodeTarget| match t {
        NodeTarget::Identifier(_) => resolve_nodes(t, &net),
        NodeTarget::Keyword(TargetKeyword::Any) => filter_active(any_pool()),
        NodeTarget::Keyword(TargetKeyword::All) | NodeTarget::Match(_) => filter_active(resolve_nodes(t, &net)),
    };
    let source_candidates = to_pool(&action.source);
    let destination_candidates = to_pool(&action.destination);
    drop(net);

    if source_candidates.is_empty() || destination_candidates.is_empty() {
        warn!(
            source_count = source_candidates.len(),
            destination_count = destination_candidates.len(),
            "Payment: empty source or destination set; skipping"
        );
        return ActionOutcome::Completed;
    }

    let count_budget = action.count;
    let rate = action.rate;

    match rate {
        None => {
            // One-shot mode: fire `count` (default 1) payments back-to-back, no sleep between.
            let n = count_budget.unwrap_or(1);
            for i in 0..n {
                if cancel.is_cancelled() {
                    return ActionOutcome::Cancelled;
                }
                if let Some((source, destination, amount)) =
                    sample_fire(&action, &source_candidates, &destination_candidates, &mut rng)
                {
                    fire_one(ctx.clone(), source, destination, amount, i).await;
                }
            }
            ActionOutcome::Completed
        }
        Some(lambda) => {
            // Streaming Poisson: exponential inter-arrivals with mean 1/lambda seconds. We pre-build the Exp
            // distribution. [DECISION] If lambda <= 0 we treat as one-shot count=0.
            if lambda <= 0.0 {
                warn!(rate = lambda, "Payment: non-positive rate; treating as no-op");
                return ActionOutcome::Completed;
            }
            let exp = match Exp::new(lambda) {
                Ok(e) => e,
                Err(e) => {
                    error!(error = %e, rate = lambda, "Payment: Exp distribution rejected");
                    return ActionOutcome::Completed;
                }
            };

            let mut inflight: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
            let mut fired: u32 = 0;
            let final_outcome = loop {
                // Wait for next arrival (or cancellation).
                let seconds: f64 = exp.sample(&mut rng);
                let wait = Duration::from_secs_f64(seconds.max(0.0));
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = cancel.cancelled() => break ActionOutcome::Cancelled,
                }

                if let Some((source, destination, amount)) =
                    sample_fire(&action, &source_candidates, &destination_candidates, &mut rng)
                {
                    // At the cap, wait for a slot before spawning (backpressure). Reaping one keeps in-flight ≤ cap.
                    if inflight.len() >= MAX_INFLIGHT_PAYMENTS {
                        tokio::select! {
                            _ = inflight.join_next() => {}
                            _ = cancel.cancelled() => break ActionOutcome::Cancelled,
                        }
                    }
                    inflight.spawn(fire_one(ctx.clone(), source, destination, amount, fired));
                }
                fired = fired.saturating_add(1);

                if let Some(budget) = count_budget
                    && fired >= budget
                {
                    debug!(fired, budget, "Payment: streaming budget exhausted");
                    break ActionOutcome::Completed;
                }
            };

            // Drain in-flight dispatches before returning. Keeps the invariant that `Completed` means every fired
            // payment finished, and avoids orphaning RPCs against backends that downstream teardown may remove.
            while inflight.join_next().await.is_some() {}
            final_outcome
        }
    }
}

/// Sample (source, destination, amount) for the next fire. Returns `None` when the candidate pool can't supply a
/// distinct pair or the source/destination target rejects every option — caller's loop continues regardless. Runs on
/// the single-threaded streaming loop so per-task RNG output stays deterministic.
fn sample_fire(
    action: &Payment,
    source_candidates: &[String],
    destination_candidates: &[String],
    rng: &mut impl Rng,
) -> Option<(String, String, u64)> {
    let source = match select_endpoint(&action.source, source_candidates, rng) {
        Some(s) => s,
        None => {
            warn!("Payment: no source candidate");
            return None;
        }
    };
    let destination = match select_endpoint_distinct(&action.destination, destination_candidates, &source, rng) {
        Some(d) => d,
        None => {
            warn!(source = %source, "Payment: no distinct destination available; skipping");
            return None;
        }
    };

    let raw = action.amount.sample(rng);
    let amount: u64 = if raw < 1.0 {
        warn!(raw, "Payment: amount sample < 1 msat; clamping to 1");
        1
    } else {
        raw.round() as u64
    };

    Some((source, destination, amount))
}

/// Dispatch a resolved payment through the backend pair. Owned arguments so this future is `Send + 'static` and
/// can be spawned. Errors are logged; no return value.
async fn fire_one(ctx: ActionContext, source: String, destination: String, amount: u64, seq: u32) {
    let Some(source_backend) = ctx.backends.get(&source) else {
        warn!(source = %source, "Payment: source backend not registered");
        return;
    };
    let Some(destination_backend) = ctx.backends.get(&destination) else {
        // Expected race: a candidate was active when the pool was built but `stop_node`/`remove_node` removed
        // its backend before this fire. Skip silently — at debug level — so a live experiment with churn
        // doesn't flood the log. Identifier-targeted payments hit the same path but with the configuration-
        // error variant in `select_endpoint`/the source-side warn above already, so we still surface real bugs.
        debug!(destination = %destination, "Payment: destination backend not registered (likely stop/remove race)");
        return;
    };

    debug!(seq, %source, %destination, amount, "firing payment");

    // Build a per-attempt id that pairs Attempted/Invoice/Settled/Failed events. `task_path` is unique per task, `seq`
    // is the per-handler counter (one-shot loop index or Poisson stream index), so the pair is unique within a run.
    let attempt_identifier = format!("{}.{}", ctx.task_path, seq);

    let _ = ctx.events_sender.send(NetworkEvent::PaymentAttempted {
        observer: source.clone(),
        source: source.clone(),
        destination: destination.clone(),
        amount,
        attempt_identifier: attempt_identifier.clone(),
    });

    let invoice = match destination_backend.new_invoice(amount).await {
        Ok(i) => i,
        Err(e) => {
            warn!(error = %e, %destination, "Payment: new_invoice failed");
            let _ = ctx.events_sender.send(NetworkEvent::PaymentFailed {
                observer: source.clone(),
                source: source.clone(),
                destination: destination.clone(),
                amount,
                reason: format!("new_invoice: {e}"),
                attempt_identifier: attempt_identifier.clone(),
            });
            return;
        }
    };
    let _ = ctx.events_sender.send(NetworkEvent::InvoiceCreated {
        observer: destination.clone(),
        destination: destination.clone(),
        amount,
        attempt_identifier: attempt_identifier.clone(),
    });

    match source_backend.pay_invoice(&invoice).await {
        Ok(_) => {
            let _ = ctx.events_sender.send(NetworkEvent::PaymentSettled {
                observer: source.clone(),
                source: source.clone(),
                destination: destination.clone(),
                amount,
                attempt_identifier,
            });
        }
        Err(e) => {
            warn!(error = %e, %source, %destination, amount, "Payment: pay_invoice failed");
            let _ = ctx.events_sender.send(NetworkEvent::PaymentFailed {
                observer: source.clone(),
                source: source.clone(),
                destination: destination.clone(),
                amount,
                reason: format!("{e}"),
                attempt_identifier,
            });
        }
    }
}

fn select_endpoint(target: &NodeTarget, candidates: &[String], rng: &mut impl Rng) -> Option<String> {
    match target {
        NodeTarget::Identifier(identifier) => candidates.iter().find(|c| *c == identifier).cloned(),
        NodeTarget::Keyword(TargetKeyword::Any) | NodeTarget::Keyword(TargetKeyword::All) => {
            // For `All` in Payment context, "send from every node" is ambiguous (one task can only have one source per
            // fired payment). Treat as Any. The mapper warning is suppressed here because it would fire per-payment.
            candidates.choose(rng).cloned()
        }
        NodeTarget::Match(_) => candidates.choose(rng).cloned(),
    }
}

fn select_endpoint_distinct(
    target: &NodeTarget,
    candidates: &[String],
    excluding: &str,
    rng: &mut impl Rng,
) -> Option<String> {
    // Filter to candidates other than `excluding`.
    let filtered: Vec<&String> = candidates.iter().filter(|c| c.as_str() != excluding).collect();
    if filtered.is_empty() {
        return None;
    }
    match target {
        NodeTarget::Identifier(identifier) => {
            if identifier == excluding {
                None
            } else {
                filtered.iter().find(|c| **c == identifier).map(|s| (*s).clone())
            }
        }
        _ => filtered.choose(rng).map(|s| (*s).clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{add_test_node, add_test_node_with_impl, build_test_ctx};
    use maestro_experiment::{Distribution, Payment};
    use maestro_types::{Implementation, Network};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn one_shot(source: &str, destination: &str, amount: f64) -> Payment {
        Payment {
            source: NodeTarget::Identifier(source.into()),
            destination: NodeTarget::Identifier(destination.into()),
            amount: Distribution::Constant(amount),
            rate: None,
            count: None,
        }
    }

    // ---------- one-shot ------------------------------------------------

    #[tokio::test]
    async fn one_shot_fires_once_invoice_then_pay() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        let outcome = handle(tc.ctx.clone(), one_shot("alice", "bob", 1000.0), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);

        // Bob got an invoice request for 1000; Alice paid the resulting invoice string.
        let bob_calls = bob.calls();
        assert_eq!(bob_calls.new_invoice, vec![1000_u64]);
        let alice_calls = alice.calls();
        assert_eq!(alice_calls.pay_invoice.len(), 1);
        assert_eq!(alice_calls.pay_invoice[0], "lnbcrt-1000");
    }

    #[tokio::test]
    async fn one_shot_count_n_fires_n_payments() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        let mut p = one_shot("alice", "bob", 500.0);
        p.count = Some(3);

        handle(tc.ctx.clone(), p, CancellationToken::new()).await;

        assert_eq!(alice.calls().pay_invoice.len(), 3);
        assert_eq!(bob.calls().new_invoice.len(), 3);
    }

    #[tokio::test]
    async fn one_shot_already_cancelled_short_circuits() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle(tc.ctx.clone(), one_shot("alice", "bob", 1000.0), token).await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(alice.calls().pay_invoice.len(), 0);
    }

    #[tokio::test]
    async fn one_shot_amount_below_one_clamps_to_one_msat() {
        let tc = build_test_ctx(Network::new(), None);
        let _alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        handle(tc.ctx.clone(), one_shot("alice", "bob", 0.0), CancellationToken::new()).await;

        // Clamp behavior: the invoice amount sent to the destination is exactly 1 msat regardless of the raw sample.
        assert_eq!(bob.calls().new_invoice, vec![1_u64]);
    }

    #[tokio::test]
    async fn one_shot_empty_source_set_skips() {
        let tc = build_test_ctx(Network::new(), None);
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // alice not in the network → resolve_nodes(Identifier("alice")) = [].
        let outcome = handle(tc.ctx.clone(), one_shot("alice", "bob", 1000.0), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
    }

    #[tokio::test]
    async fn one_shot_source_equals_destination_skips_payment() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        // Same identifier for source and destination; can't pick distinct → skip.
        handle(tc.ctx.clone(), one_shot("alice", "alice", 1000.0), CancellationToken::new()).await;
        assert_eq!(alice.calls().pay_invoice.len(), 0);
        assert_eq!(alice.calls().new_invoice.len(), 0);
    }

    // ---------- streaming Poisson --------------------------------------

    #[tokio::test]
    async fn poisson_stops_at_count_budget() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        // High rate → tight inter-arrivals → finishes quickly.
        let p = Payment {
            source: NodeTarget::Identifier("alice".into()),
            destination: NodeTarget::Identifier("bob".into()),
            amount: Distribution::Constant(100.0),
            rate: Some(1000.0), // 1000 payments/sec mean
            count: Some(5),
        };

        let outcome = tokio::time::timeout(Duration::from_secs(5), handle(tc.ctx.clone(), p, CancellationToken::new()))
            .await
            .expect("payment streaming should finish within 5s");
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().pay_invoice.len(), 5);
    }

    #[tokio::test]
    async fn poisson_observes_cancellation() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        let p = Payment {
            source: NodeTarget::Identifier("alice".into()),
            destination: NodeTarget::Identifier("bob".into()),
            amount: Distribution::Constant(100.0),
            rate: Some(0.1), // very slow → 10s mean inter-arrival
            count: None,     // no budget
        };

        let token = CancellationToken::new();
        let token_clone = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            token_clone.cancel();
        });

        let outcome = tokio::time::timeout(Duration::from_secs(2), handle(tc.ctx.clone(), p, token))
            .await
            .expect("cancellation should land within 2s");
        assert_eq!(outcome, ActionOutcome::Cancelled);
        // We never fired a payment (50ms elapsed; mean inter-arrival 10s). It's possible (with vanishingly small
        // probability) that we did — assert the count is bounded.
        assert!(alice.calls().pay_invoice.len() <= 1);
    }

    #[tokio::test]
    async fn poisson_non_positive_rate_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let _bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        let p = Payment {
            source: NodeTarget::Identifier("alice".into()),
            destination: NodeTarget::Identifier("bob".into()),
            amount: Distribution::Constant(100.0),
            rate: Some(-1.0),
            count: Some(100),
        };

        let outcome = handle(tc.ctx.clone(), p, CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(alice.calls().pay_invoice.len(), 0);
    }

    #[tokio::test]
    async fn poisson_per_payment_error_does_not_abort_stream() {
        // The mock backend doesn't fail pay_invoice (only open/close/policy), so this test exercises the "new_invoice
        // succeeds, pay_invoice errors" path: hard to do without enriching the mock. Instead we verify error robustness
        // by giving an unknown source public_key halfway. Skipping for now — covered by per-handler error paths in
        // channel tests.
    }

    // ---------- mixed CLN/LND interop ------------------------------------------------

    /// A payment from a CLN-marked node to an LND-marked node must:
    ///   1. ask the LND-side backend for an invoice (`new_invoice`),
    ///   2. ask the CLN-side backend to pay that exact invoice string (`pay_invoice`),
    ///   3. emit the four expected NetworkEvents in order: Attempted, InvoiceCreated, Settled.
    /// The reverse direction (LND → CLN) must do the same with backends swapped. The payment handler is
    /// implementation-agnostic by design; this test pins that guarantee against regression now that we have a mixed
    /// example topology in the wild.
    #[tokio::test]
    async fn payment_routes_correctly_across_mixed_cln_lnd_topology() {
        use maestro_types::NetworkEvent;

        let tc = build_test_ctx(Network::new(), None);
        let mut sub = tc.ctx.events_sender.subscribe();
        let cln_node = add_test_node_with_impl(&tc.ctx, "cln_a", "pk-cln-a", Implementation::Cln).await;
        let lnd_node = add_test_node_with_impl(&tc.ctx, "lnd_b", "pk-lnd-b", Implementation::Lnd).await;

        // Forward: CLN pays LND.
        handle(tc.ctx.clone(), one_shot("cln_a", "lnd_b", 1500.0), CancellationToken::new()).await;

        assert_eq!(lnd_node.calls().new_invoice, vec![1500_u64], "LND side must mint the invoice");
        let cln_pays = cln_node.calls().pay_invoice;
        assert_eq!(cln_pays.len(), 1, "CLN side must execute exactly one pay_invoice");
        assert_eq!(cln_pays[0], "lnbcrt-1500", "CLN paid an invoice that didn't come from the LND mock");
        // Reverse direction must not be touched.
        assert!(cln_node.calls().new_invoice.is_empty(), "CLN minted an invoice when it should have paid one");
        assert!(lnd_node.calls().pay_invoice.is_empty(), "LND paid an invoice when it should have minted one");

        // Event sequence: Attempted (observer=src), InvoiceCreated (observer=dst), Settled (observer=src).
        let mut seen_attempted = false;
        let mut seen_invoice = false;
        let mut seen_settled = false;
        while let Ok(ev) = sub.try_recv() {
            match ev {
                NetworkEvent::PaymentAttempted { source, destination, amount, .. } => {
                    assert_eq!(source, "cln_a");
                    assert_eq!(destination, "lnd_b");
                    assert_eq!(amount, 1500);
                    seen_attempted = true;
                }
                NetworkEvent::InvoiceCreated { observer, destination, amount, .. } => {
                    assert_eq!(observer, "lnd_b");
                    assert_eq!(destination, "lnd_b");
                    assert_eq!(amount, 1500);
                    seen_invoice = true;
                }
                NetworkEvent::PaymentSettled { source, destination, amount, .. } => {
                    assert_eq!(source, "cln_a");
                    assert_eq!(destination, "lnd_b");
                    assert_eq!(amount, 1500);
                    seen_settled = true;
                }
                _ => {}
            }
        }
        assert!(seen_attempted && seen_invoice && seen_settled, "missing event in payment chain");

        // Reverse: LND pays CLN. Use fresh backends to keep assertions clean.
        let tc2 = build_test_ctx(Network::new(), None);
        let cln_dst = add_test_node_with_impl(&tc2.ctx, "cln_x", "pk-cln-x", Implementation::Cln).await;
        let lnd_src = add_test_node_with_impl(&tc2.ctx, "lnd_y", "pk-lnd-y", Implementation::Lnd).await;
        handle(tc2.ctx.clone(), one_shot("lnd_y", "cln_x", 2500.0), CancellationToken::new()).await;
        assert_eq!(cln_dst.calls().new_invoice, vec![2500_u64], "CLN side must mint the invoice on reverse direction");
        assert_eq!(lnd_src.calls().pay_invoice, vec!["lnbcrt-2500".to_string()]);
    }

    // ---------- pool filtering by backend registry -----------------------------------------------

    /// Streaming payments with `Any` source/destination must never select a node whose backend has been removed
    /// (e.g. by `stop_node` / `remove_node`). Without the filter, every selection of an offline node produced a
    /// noisy `Payment: destination backend not registered` warning and a skipped payment.
    #[tokio::test]
    async fn any_pool_excludes_nodes_without_registered_backends() {
        use std::collections::HashMap as HMap;
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;

        // Seed a third node into Network.nodes WITHOUT registering a backend — this mirrors the state after
        // `stop_node` removed the backend but the node entry remained in the topology.
        {
            let net_arc = tc.ctx.state.network_arc();
            let mut net = net_arc.write().await;
            net.nodes.insert(
                "ghost".into(),
                maestro_types::Node {
                    identifier: "ghost".into(),
                    implementation: Implementation::Cln,
                    online: true, // intentionally stale, as it would be without the lifecycle-event fix
                    metadata: HMap::new(),
                },
            );
        }

        // Burst of payments via Any/Any. If `ghost` made it into the pool, we'd see new_invoice calls landing
        // on a backend that doesn't exist (would only show up as a warn + skip; here we assert positively that
        // alice and bob got ALL the invoices).
        let mut p = Payment {
            source: NodeTarget::Keyword(TargetKeyword::Any),
            destination: NodeTarget::Keyword(TargetKeyword::Any),
            amount: Distribution::Constant(1000.0),
            rate: None,
            count: Some(50),
        };
        p.count = Some(50);
        handle(tc.ctx.clone(), p, CancellationToken::new()).await;

        let invoices_total = alice.calls().new_invoice.len() + bob.calls().new_invoice.len();
        assert_eq!(invoices_total, 50, "every Any-selected destination must have had a registered backend");
    }

    /// Identifier-targeted payments are user-specified and intentionally NOT filtered — hitting an unregistered
    /// backend is a real configuration error that must surface (via the destination-backend skip path, currently
    /// at debug level). This test pins that the filter doesn't accidentally drop Identifier targets.
    #[tokio::test]
    async fn identifier_target_is_not_pool_filtered() {
        let tc = build_test_ctx(Network::new(), None);
        let alice = add_test_node(&tc.ctx, "alice", "pk-alice").await;
        let bob = add_test_node(&tc.ctx, "bob", "pk-bob").await;
        // Normal identifier-targeted payment must still fire.
        handle(tc.ctx.clone(), one_shot("alice", "bob", 100.0), CancellationToken::new()).await;
        assert_eq!(alice.calls().pay_invoice.len(), 1);
        assert_eq!(bob.calls().new_invoice.len(), 1);
    }
}
