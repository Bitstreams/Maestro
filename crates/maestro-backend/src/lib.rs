//! Backend traits. Implementations live in `maestro-bitcoind`, `maestro-cln`, `maestro-lnd`.

mod alias;
pub use alias::{AliasError, AliasMap};

use async_trait::async_trait;
use futures::stream::BoxStream;
use maestro_types::{Close, Implementation, Network, NetworkEvent, StopMode};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use thiserror::Error;

/// One sample on a per-edge probability curve: `P(success | amount)` at `amount`. See `docs/ANALYSIS.md` §3.2 for the
/// snapshot artifact layout and scoring conventions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProbabilitySample {
    pub amount: u64,
    pub probability: f64,
}

/// One observer's view: per-channel probability curves keyed by the same alias used in `Network.channels`, so the
/// analysis layer joins directly.
pub type ChannelBeliefs = HashMap<String, Vec<ProbabilitySample>>;

/// One observer's raw belief state — implementation tag + JSON of the backend's own state type. See SPEC §8.2.
#[derive(Debug, Clone)]
pub struct RawBeliefState {
    pub implementation: Implementation,
    pub json: String,
}

/// Linear-uniform amount sweep across `(0, capacity)`. The k-th sample lands at `(k + 1) · capacity / (count + 1)`
/// for `k ∈ 0..count`. Endpoints `0` and `capacity` are excluded (structurally saturated; sampling them would inflate
/// apparent calibration). See `docs/SPEC.md` §13.1.
///
/// Degenerate cases:
/// - `capacity == 0` or `count == 0`: empty `Vec`.
/// - `capacity < count + 1`: integer spacing rounds below 1 msat per step; samples collide and the result has fewer
///   than `count` unique ascending amounts.
pub fn linear_sweep(capacity: u64, count: usize) -> Vec<u64> {
    if capacity == 0 || count == 0 {
        return Vec::new();
    }
    let mut amounts = BTreeSet::new();
    for k in 0..count {
        let amount = (((k + 1) as u128) * (capacity as u128) / ((count + 1) as u128)) as u64;
        if amount > 0 && amount < capacity {
            amounts.insert(amount);
        }
    }
    amounts.into_iter().collect()
}

/// Default `count` for [`linear_sweep`]. Deliberately algorithm-agnostic: tuning per-model would bias cross-model
/// comparisons. Raise uniformly if you want finer resolution — never per-algorithm.
pub const SAMPLE_COUNT: usize = 100;

#[derive(Debug, Clone, Error)]
pub enum BackendError {
    #[error("startup error: {0}")]
    Startup(String),
    #[error("remote error: {0}")]
    Remote(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("operation timed out")]
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BlockHash(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransactionIdentifier(pub String);

#[async_trait]
pub trait SettlementBackend: Send + Sync {
    async fn start(&mut self) -> Result<(), BackendError>;
    async fn stop(&mut self) -> Result<(), BackendError>;
    async fn mine_block(&self, to: Option<&str>) -> Result<BlockHash, BackendError>;
    /// Default loops; backends should override with batched RPCs where available (bitcoind's `generatetoaddress n` is
    /// one round trip, not n).
    async fn mine_blocks(&self, n: u32, to: Option<&str>) -> Result<(), BackendError> {
        for _ in 0..n {
            self.mine_block(to).await?;
        }
        Ok(())
    }
    async fn send_to_address(&self, addr: &str, amount: u64) -> Result<TransactionIdentifier, BackendError>;
    /// Fund many addresses in one tx (msat). Default loops `send_to_address`; batch backends override. See SPEC §10.3.
    async fn send_many(&self, outputs: &[(String, u64)]) -> Result<(), BackendError> {
        for (addr, amount) in outputs {
            self.send_to_address(addr, *amount).await?;
        }
        Ok(())
    }
    async fn block_height(&self) -> Result<u64, BackendError>;
    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError>;
}

#[async_trait]
pub trait NodeBackend: Send + Sync {
    /// `Graceful` issues the daemon's RPC stop (CLN `stop`, LND `stop`); the container exits with the daemon (PID 1).
    ///
    /// `Crash` is the container layer's job — daemons don't self-SIGKILL. Backends MUST return
    /// `BackendError::Remote(...)`; the engine SIGKILLs out of band.
    ///
    /// `&self` because the RPC client is internally synced and the daemon, not the struct, is what's gone post-stop.
    async fn stop(&self, mode: StopMode) -> Result<(), BackendError>;

    /// Daemon-reported public_key (hex).
    async fn identifier(&self) -> Result<String, BackendError>;

    /// Fresh wallet address for funding during bring-up.
    async fn new_address(&self) -> Result<String, BackendError>;

    /// Confirmed on-chain balance (msat). Polled to detect UTXO visibility after `send_to_address` + mine (CLN's bcli
    /// polls bitcoind ~5s).
    async fn wallet_balance(&self) -> Result<u64, BackendError>;

    async fn connect_peer(&self, peer: &str, addr: &str) -> Result<(), BackendError>;

    /// Returns the daemon-assigned channel identifier. `push` is how much of `capacity` the funder gives the
    /// counterparty at open (LN protocol's `push` field); 0 = funder keeps everything (LN default).
    async fn open_channel(&self, peer: &str, capacity: u64, push: u64) -> Result<String, BackendError>;

    /// Pay a BOLT-11 invoice. Returns fees paid (msat).
    async fn pay_invoice(&self, invoice: &str) -> Result<u64, BackendError>;

    /// Issue a new BOLT-11 invoice for `amount` msat.
    async fn new_invoice(&self, amount: u64) -> Result<String, BackendError>;

    async fn close_channel(&self, channel: &str, kind: Close) -> Result<(), BackendError>;

    /// `Some` fields update atomically in one RPC; `None` leaves the field untouched. Caller must skip the call when
    /// every field is `None`.
    // Signature mirrors BOLT 7 `channel_update`: base fee, ppm fee, htlc min/max, cltv delta, enabled.
    #[allow(clippy::too_many_arguments)]
    async fn update_policy(
        &self,
        channel: &str,
        fee_base: Option<u32>,
        fee_per_million: Option<u32>,
        htlc_minimum: Option<u64>,
        htlc_maximum: Option<u64>,
        cltv_expiry_delta: Option<u16>,
        enabled: Option<bool>,
    ) -> Result<(), BackendError>;

    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError>;

    /// Re-push `BalanceSet` for every channel into the active subscription. Called on broadcast `Lagged` — missed
    /// deltas are gone, only absolutes are honest. No-op if no subscription is active.
    async fn reconcile(&self) -> Result<(), BackendError>;

    /// Each channel's local_balance straight from the daemon's authoritative state. Keys are daemon-side identifiers
    /// (CLN's funding-txid hash / scid, LND's `chan_id`); the engine maps them to user aliases via the alias map.
    /// Snapshot uses this to compose a self-consistent point-in-time view without depending on event-broadcast timing.
    async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError>;

    /// Channels ready to route (CLN `CHANNELD_NORMAL`, LND open). Polled by bring-up. See SPEC §10.3. Default errs.
    async fn channels_ready(&self) -> Result<usize, BackendError> {
        Err(BackendError::Remote("channels_ready not implemented for this backend".into()))
    }

    /// Capture this observer's raw learned routing model as JSON — no per-edge curve compute. Backends translate
    /// daemon-side identifiers (pubkeys, scids) to topology channel aliases via `network` and `aliases`, so the
    /// serialized state is self-contained for offline analysis; [`ChannelBeliefs`] are expanded from it later. Default
    /// errors; non-belief backends are skipped. See SPEC §8.2.
    async fn snapshot_state(&self, network: &Network, aliases: &AliasMap) -> Result<RawBeliefState, BackendError> {
        let _ = (network, aliases);
        Err(BackendError::Remote("snapshot_state not implemented for this backend".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_hash_round_trips() {
        let h = BlockHash("abc123".into());
        let s = serde_json::to_string(&h).unwrap();
        let back: BlockHash = serde_json::from_str(&s).unwrap();
        assert_eq!(h, back);
    }

    #[test]
    fn linear_sweep_typical_capacity() {
        // c=1B msat, count=30: spacing = 1B / 31 = 32_258_064 remainder 16. Samples are k·(1B/31) for k=1..30
        // with integer arithmetic, so consecutive gaps alternate between 32_258_064 and 32_258_065.
        let amounts = linear_sweep(1_000_000_000, 30);
        assert_eq!(amounts.len(), 30);
        assert_eq!(amounts[0], 32_258_064);
        assert_eq!(amounts[29], 967_741_935);
        for w in amounts.windows(2) {
            assert!(w[1] > w[0], "non-monotonic at {:?}", w);
            let gap = w[1] - w[0];
            assert!(gap == 32_258_064 || gap == 32_258_065, "unexpected gap {gap} at {:?}", w);
        }
    }

    #[test]
    fn linear_sweep_never_contains_capacity_or_zero() {
        for cap in [3u64, 100, 1_000_000_000, 5_000_000_000_000, u64::MAX] {
            let s = linear_sweep(cap, 30);
            assert!(!s.contains(&0), "0 found for cap={cap}");
            assert!(!s.contains(&cap), "capacity {cap} found in sweep");
        }
    }

    #[test]
    fn linear_sweep_empty_for_zero_capacity() {
        assert!(linear_sweep(0, 30).is_empty());
    }

    #[test]
    fn linear_sweep_empty_for_zero_count() {
        assert!(linear_sweep(1_000_000_000, 0).is_empty());
    }

    #[test]
    fn linear_sweep_degenerates_for_tiny_capacity() {
        // c=10, count=30: integer spacing rounds below 1, so most consecutive k's collide via the BTreeSet.
        // floor((k+1)·10/31) for k=0..29 takes each value in {0..9} three times; after dropping 0 and
        // dedup, we get exactly [1, 2, …, 9].
        assert_eq!(linear_sweep(10, 30), vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }

    #[test]
    fn linear_sweep_capacity_one_is_empty() {
        // c=1, count=30: every (k+1)·1/31 floors to 0, all excluded. The only candidate amount is 1 itself
        // (= capacity, excluded). Result is empty.
        assert!(linear_sweep(1, 30).is_empty());
    }

    #[test]
    fn linear_sweep_handles_u64_max() {
        // u128 intermediate avoids overflow on (count+1) · u64::MAX.
        let amounts = linear_sweep(u64::MAX, 30);
        assert_eq!(amounts.len(), 30);
        let expected_first = (u64::MAX as u128 / 31) as u64;
        assert_eq!(amounts[0], expected_first);
        assert!(*amounts.last().unwrap() < u64::MAX);
    }
}
