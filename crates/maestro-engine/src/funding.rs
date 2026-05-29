//! Funding helpers shared by bring-up and the `OpenChannel` action. Compute target from capacity, send deficit from
//! settlement, wait for the daemon's wallet to see the UTXO. All amounts are msat.

use std::time::{Duration, Instant};

use maestro_backend::{BackendError, NodeBackend, SettlementBackend, TransactionIdentifier};
use std::sync::Arc;
use tracing::{debug, info, warn};

/// 2× total sourced capacity — covers reserves + on-chain fees with margin.
pub const DEFAULT_MULTIPLIER: f64 = 2.0;

/// 100k sat. Floor for tiny nodes where the multiplied amount won't cover dust + fees.
pub const DEFAULT_FLOOR: u64 = 100_000_000;

/// Per-source settle cap, polled concurrently across sources (see `startup.rs`). Sized for large
/// topologies where wallets sync hundreds of freshly-mined funding blocks (the old 30s assumed ~6).
pub const SETTLE_DEADLINE: Duration = Duration::from_secs(180);

pub const SETTLE_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Per node, fund `max(capacity * multiplier, floor)`.
#[derive(Debug, Clone, Copy)]
pub struct FundingParams {
    pub multiplier: f64,
    pub floor: u64,
}

impl Default for FundingParams {
    fn default() -> Self {
        Self { multiplier: DEFAULT_MULTIPLIER, floor: DEFAULT_FLOOR }
    }
}

pub fn target_msat(capacity_msat: u64, params: &FundingParams) -> u64 {
    let scaled = (capacity_msat as f64 * params.multiplier) as u64;
    scaled.max(params.floor)
}

/// Caller computes the deficit. Returns the broadcast transaction identifier; mining is the caller's job.
pub async fn top_up(
    alias: &str,
    backend: &Arc<dyn NodeBackend>,
    settlement: &Arc<dyn SettlementBackend>,
    amount: u64,
) -> Result<TransactionIdentifier, BackendError> {
    let address = backend.new_address().await?;
    info!(alias, amount, %address, "funding node from settlement");
    let transaction_identifier = settlement.send_to_address(&address, amount).await?;
    info!(alias, transaction_identifier = %transaction_identifier.0, "funding tx broadcast");
    Ok(transaction_identifier)
}

/// Polls until `target_msat` reached or `SETTLE_DEADLINE` elapses. Deadline returns `false` — non-fatal: `fundchannel`
/// may still succeed since CLN's internal UTXO view can lead its `listfunds`.
pub async fn wait_for_balance(backend: &Arc<dyn NodeBackend>, target_msat: u64) -> bool {
    let deadline = Instant::now() + SETTLE_DEADLINE;
    loop {
        let bal = backend.wallet_balance().await.unwrap_or(0);
        if bal >= target_msat {
            debug!(bal, target_msat, "wallet_balance reached target");
            return true;
        }
        if Instant::now() >= deadline {
            warn!(bal, target_msat, "funding-scan timeout; proceeding anyway");
            return false;
        }
        tokio::time::sleep(SETTLE_POLL_INTERVAL).await;
    }
}
