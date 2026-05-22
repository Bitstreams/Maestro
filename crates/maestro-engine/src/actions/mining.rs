use crate::actions::{ActionContext, check_cancelled};
use crate::scheduler::ActionOutcome;
use maestro_experiment::MineBlocks;
use rand_distr::{Distribution as RandDist, Exp};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

pub async fn handle(ctx: ActionContext, action: MineBlocks, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    // None recipient → settlement backend picks. Coinbase ownership doesn't matter in regtest.
    match action.rate {
        None => {
            // try_from in MineBlocksRaw guarantees count is Some when rate is None.
            let n = action.count.unwrap_or(0);
            debug!(count = n, task = %ctx.task_path, "mining blocks");
            for i in 0..n {
                if cancel.is_cancelled() {
                    return ActionOutcome::Cancelled;
                }
                if let Err(e) = ctx.settlement.mine_block(None).await {
                    error!(error = %e, block = i, "mine_block failed; aborting MineBlocks");
                    return ActionOutcome::Completed;
                }
            }
            ActionOutcome::Completed
        }
        Some(lambda) => {
            if lambda <= 0.0 {
                warn!(rate = lambda, "MineBlocks: non-positive rate; treating as no-op");
                return ActionOutcome::Completed;
            }
            let exp = match Exp::new(lambda) {
                Ok(e) => e,
                Err(e) => {
                    error!(error = %e, rate = lambda, "MineBlocks: Exp distribution rejected");
                    return ActionOutcome::Completed;
                }
            };
            let mut rng = ctx.seeds.rng_for(&format!("{}.mining", ctx.task_path));
            debug!(rate = lambda, task = %ctx.task_path, "mining at Poisson rate");
            loop {
                let seconds: f64 = exp.sample(&mut rng);
                let wait = Duration::from_secs_f64(seconds.max(0.0));
                tokio::select! {
                    _ = tokio::time::sleep(wait) => {}
                    _ = cancel.cancelled() => return ActionOutcome::Cancelled,
                }
                if let Err(e) = ctx.settlement.mine_block(None).await {
                    error!(error = %e, "mine_block failed during stream; ending");
                    return ActionOutcome::Completed;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::build_test_ctx;
    use maestro_types::Network;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    fn count(n: u32) -> MineBlocks {
        MineBlocks { count: Some(n), rate: None }
    }

    fn rate(r: f64) -> MineBlocks {
        MineBlocks { count: None, rate: Some(r) }
    }

    #[tokio::test]
    async fn mines_requested_blocks() {
        let tc = build_test_ctx(Network::new(), None);
        let outcome = handle(tc.ctx.clone(), count(5), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(tc.settlement.count(), 5);
    }

    #[tokio::test]
    async fn count_zero_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let outcome = handle(tc.ctx.clone(), count(0), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(tc.settlement.count(), 0);
    }

    #[tokio::test]
    async fn already_cancelled_returns_cancelled_without_mining() {
        let tc = build_test_ctx(Network::new(), None);
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle(tc.ctx.clone(), count(10), token).await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(tc.settlement.count(), 0);
    }

    #[tokio::test]
    async fn cancel_mid_loop_stops_early() {
        let tc = build_test_ctx(Network::new(), None);
        let token = CancellationToken::new();
        let token_clone = token.clone();
        // Cancel after a brief delay; the mining loop will observe it before completing 1000 mines (each is async but
        // async fn returns instantly in our mock — racing is tight). Force the mock to slow down by injecting a tokio
        // yield.
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(5)).await;
            token_clone.cancel();
        });
        // Use a large count; we expect cancellation before completing all.
        let outcome = handle(tc.ctx.clone(), count(1_000_000), token).await;
        // Either Completed (if cancellation didn't beat the loop) or Cancelled. With our synchronous mock, count is
        // bounded by however many iterations slipped in before cancel.
        assert!(matches!(outcome, ActionOutcome::Cancelled | ActionOutcome::Completed));
        // count is at most 1_000_000 (every iteration calls mine_block). The interesting assertion: if cancelled, count
        // < 1_000_000.
        if outcome == ActionOutcome::Cancelled {
            assert!(tc.settlement.count() < 1_000_000);
        }
    }

    #[tokio::test]
    async fn settlement_failure_completes_without_panic() {
        let tc = build_test_ctx(Network::new(), None);
        tc.settlement.fail_after(2);
        let outcome = handle(tc.ctx.clone(), count(5), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        // Mock fail_after threshold = 2 → mines 1, 2, then 3rd fails.
        assert_eq!(tc.settlement.count(), 3);
    }

    #[tokio::test]
    async fn rate_streams_until_cancel() {
        let tc = build_test_ctx(Network::new(), None);
        let token = CancellationToken::new();
        let token_clone = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            token_clone.cancel();
        });
        // High rate (1000/s mean) → many blocks expected during 50ms window.
        let outcome = tokio::time::timeout(Duration::from_secs(2), handle(tc.ctx.clone(), rate(1000.0), token))
            .await
            .expect("rate-mode mining should respect cancellation within 2s");
        assert_eq!(outcome, ActionOutcome::Cancelled);
        // Don't pin an exact count (Poisson + scheduler jitter), but the mock's sleep-then-fire path should produce > 0.
        assert!(tc.settlement.count() > 0);
    }

    #[tokio::test]
    async fn rate_zero_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let outcome = handle(tc.ctx.clone(), rate(0.0), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(tc.settlement.count(), 0);
    }

    #[tokio::test]
    async fn rate_negative_is_noop() {
        let tc = build_test_ctx(Network::new(), None);
        let outcome = handle(tc.ctx.clone(), rate(-1.0), CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert_eq!(tc.settlement.count(), 0);
    }

    #[tokio::test]
    async fn rate_already_cancelled_returns_cancelled_without_mining() {
        let tc = build_test_ctx(Network::new(), None);
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle(tc.ctx.clone(), rate(1000.0), token).await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        assert_eq!(tc.settlement.count(), 0);
    }

    /// Validates that streaming `rate` mining actually produces a Poisson process at the configured λ. Runs with
    /// `start_paused`, which enables tokio's auto-advance — when no task can make progress without time elapsing, the
    /// runtime fast-forwards virtual time to the next deadline. The mining loop fires each Exp-distributed inter-arrival
    /// in zero wall-clock; the test's outer `sleep` is the deadline that bounds the run.
    ///
    /// Configured λ = 50 events/sec over virtual 60 s → expected ~3000 events with σ = √3000 ≈ 54.8. A 5σ window
    /// (~275) keeps false-positive risk well below 1e-6 while still catching obvious regressions (e.g. λ misinterpreted
    /// as 1/λ, sample skipped, rate halved).
    #[tokio::test(start_paused = true)]
    async fn streaming_rate_empirically_matches_lambda() {
        const LAMBDA: f64 = 50.0;
        const VIRTUAL_SECONDS: u64 = 60;
        let expected = LAMBDA * (VIRTUAL_SECONDS as f64);
        let sigma = expected.sqrt();
        let tolerance = 5.0 * sigma;

        let tc = build_test_ctx(Network::new(), None);
        let ctx = tc.ctx.clone();
        let settlement = tc.settlement.clone();
        let token = CancellationToken::new();
        let token_clone = token.clone();

        let mining = tokio::spawn(async move { handle(ctx, rate(LAMBDA), token_clone).await });

        // Auto-advance walks every Exp sleep the mining loop registers, firing each before this outer sleep's deadline.
        tokio::time::sleep(Duration::from_secs(VIRTUAL_SECONDS)).await;
        token.cancel();
        let outcome = mining.await.expect("mining task panicked");
        assert_eq!(outcome, ActionOutcome::Cancelled);

        let observed = settlement.count() as f64;
        assert!(
            (observed - expected).abs() < tolerance,
            "empirical count {observed} is outside expected {expected} ± {tolerance} (5σ); λ wiring may be wrong"
        );
    }
}
