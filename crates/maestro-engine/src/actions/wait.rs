use crate::actions::{ActionContext, check_cancelled};
use crate::scheduler::ActionOutcome;
use maestro_experiment::Wait;
use tokio_util::sync::CancellationToken;
use tracing::debug;

pub async fn handle(ctx: ActionContext, action: Wait, cancel: CancellationToken) -> ActionOutcome {
    if let Some(o) = check_cancelled(&cancel) {
        return o;
    }
    debug!(duration = ?action.duration, task = %ctx.task_path, "waiting");
    tokio::select! {
        _ = tokio::time::sleep(action.duration) => ActionOutcome::Completed,
        _ = cancel.cancelled() => ActionOutcome::Cancelled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::build_test_ctx;
    use maestro_types::Network;
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn completes_after_sleep() {
        let tc = build_test_ctx(Network::new(), None);
        let start = std::time::Instant::now();
        let outcome =
            handle(tc.ctx.clone(), Wait { duration: Duration::from_millis(20) }, CancellationToken::new()).await;
        assert_eq!(outcome, ActionOutcome::Completed);
        assert!(start.elapsed() >= Duration::from_millis(20));
    }

    #[tokio::test]
    async fn already_cancelled_returns_cancelled() {
        let tc = build_test_ctx(Network::new(), None);
        let token = CancellationToken::new();
        token.cancel();
        let outcome = handle(tc.ctx.clone(), Wait { duration: Duration::from_secs(60) }, token).await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
    }

    #[tokio::test]
    async fn cancel_mid_sleep_stops_early() {
        let tc = build_test_ctx(Network::new(), None);
        let token = CancellationToken::new();
        let token_clone = token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            token_clone.cancel();
        });
        let start = std::time::Instant::now();
        let outcome = handle(tc.ctx.clone(), Wait { duration: Duration::from_secs(60) }, token).await;
        assert_eq!(outcome, ActionOutcome::Cancelled);
        // Should return promptly after cancel, well before the 60s sleep would have ended.
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}
