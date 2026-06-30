//! Bitcoin Core (regtest) `SettlementBackend` over JSON-RPC.

mod rpc;

use async_trait::async_trait;
use futures::stream::{self, BoxStream, StreamExt};
use maestro_backend::{BackendError, BlockHash, SettlementBackend, TransactionIdentifier};
use maestro_types::NetworkEvent;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::debug;

pub use rpc::{RpcAuth, RpcClient, RpcError};

#[derive(Debug, Clone)]
pub enum BitcoindAuth {
    UserPass(String, String),
    Cookie(PathBuf),
}

#[derive(Debug, Clone)]
pub struct BitcoindConfig {
    pub rpc_url: String,
    pub auth: BitcoindAuth,
    /// Default wallet for wallet RPCs (defaults to `"default"`).
    pub wallet: Option<String>,
    /// Coinbase target when `mine_block` gets no explicit address.
    pub default_mining_address: Option<String>,
    /// Tip-poll cadence for `subscribe_events` (no ZMQ).
    pub poll_interval: Duration,
}

impl Default for BitcoindConfig {
    fn default() -> Self {
        Self {
            rpc_url: "http://127.0.0.1:18443".into(),
            auth: BitcoindAuth::UserPass("user".into(), "pass".into()),
            wallet: Some("default".into()),
            default_mining_address: None,
            poll_interval: Duration::from_secs(1),
        }
    }
}

pub struct Bitcoind {
    rpc: RpcClient,
    config: BitcoindConfig,
    last_height: Arc<Mutex<u64>>,
}

#[derive(Debug, Error)]
pub enum BitcoindError {
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error("invalid response from bitcoind: {0}")]
    BadResponse(String),
}

impl From<BitcoindError> for BackendError {
    fn from(e: BitcoindError) -> Self {
        match e {
            BitcoindError::Rpc(RpcError::Transport(msg)) => BackendError::Transport(msg),
            BitcoindError::Rpc(RpcError::Rpc { message, .. }) => BackendError::Remote(message),
            BitcoindError::Rpc(RpcError::Decode(msg)) => BackendError::Remote(msg),
            BitcoindError::Rpc(RpcError::Timeout) => BackendError::Timeout,
            BitcoindError::BadResponse(msg) => BackendError::Remote(msg),
        }
    }
}

impl Bitcoind {
    pub fn new(config: BitcoindConfig) -> Result<Self, BitcoindError> {
        let rpc = RpcClient::new(&config.rpc_url, config.auth.clone(), config.wallet.clone())?;
        Ok(Self { rpc, config, last_height: Arc::new(Mutex::new(0)) })
    }

    /// For tests and direct inspection.
    pub fn rpc(&self) -> &RpcClient {
        &self.rpc
    }

    /// Fresh wallet address for coinbase-driven node funding.
    pub async fn new_address(&self) -> Result<String, BitcoindError> {
        let res: serde_json::Value = self.rpc.call("getnewaddress", serde_json::json!([])).await?;
        res.as_str()
            .map(|s| s.to_string())
            .ok_or_else(|| BitcoindError::BadResponse("getnewaddress returned non-string".into()))
    }

    /// Mining-address fallback: caller → config default → fresh wallet address.
    async fn resolve_mining_target(&self, to: Option<&str>) -> Result<String, BackendError> {
        match to {
            Some(addr) => Ok(addr.to_string()),
            None => match &self.config.default_mining_address {
                Some(a) => Ok(a.clone()),
                None => self.new_address().await.map_err(BackendError::from),
            },
        }
    }
}

#[async_trait]
impl SettlementBackend for Bitcoind {
    async fn start(&mut self) -> Result<(), BackendError> {
        let _ = self.block_height().await?;
        debug!("bitcoind responsive");
        // Snapshot tip so subscribe_events doesn't replay existing blocks.
        let mut last = self.last_height.lock().await;
        *last = self.block_height().await?;
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), BackendError> {
        // Container lifecycle is the engine's concern; bitcoind stays up while channels still depend on it.
        Ok(())
    }

    async fn mine_block(&self, to: Option<&str>) -> Result<BlockHash, BackendError> {
        let target = self.resolve_mining_target(to).await?;
        let res: Vec<String> =
            self.rpc.call("generatetoaddress", serde_json::json!([1, target])).await.map_err(BitcoindError::from)?;
        let hash = res
            .into_iter()
            .next()
            .ok_or_else(|| BitcoindError::BadResponse("generatetoaddress returned empty".into()))?;
        Ok(BlockHash(hash))
    }

    async fn mine_blocks(&self, n: u32, to: Option<&str>) -> Result<(), BackendError> {
        if n == 0 {
            return Ok(());
        }
        let target = self.resolve_mining_target(to).await?;
        let _: Vec<String> =
            self.rpc.call("generatetoaddress", serde_json::json!([n, target])).await.map_err(BitcoindError::from)?;
        Ok(())
    }

    async fn send_to_address(&self, addr: &str, amount: u64) -> Result<TransactionIdentifier, BackendError> {
        // Maestro speaks msat; bitcoind takes BTC (1 msat = 1e-11 BTC).
        let btc = msat_to_btc(amount);
        let res: serde_json::Value =
            self.rpc.call("sendtoaddress", serde_json::json!([addr, btc])).await.map_err(BitcoindError::from)?;
        let transaction_identifier = res
            .as_str()
            .ok_or_else(|| BitcoindError::BadResponse("sendtoaddress returned non-string".into()))?
            .to_string();
        Ok(TransactionIdentifier(transaction_identifier))
    }

    async fn send_many(&self, outputs: &[(String, u64)]) -> Result<(), BackendError> {
        if outputs.is_empty() {
            return Ok(());
        }
        // One sendmany; msat→BTC. See SPEC §10.3.
        let amounts: serde_json::Map<String, serde_json::Value> =
            outputs.iter().map(|(addr, msat)| (addr.clone(), serde_json::json!(msat_to_btc(*msat)))).collect();
        let _: serde_json::Value =
            self.rpc.call("sendmany", serde_json::json!(["", amounts])).await.map_err(BitcoindError::from)?;
        Ok(())
    }

    async fn block_height(&self) -> Result<u64, BackendError> {
        let res: serde_json::Value =
            self.rpc.call("getblockcount", serde_json::json!([])).await.map_err(BitcoindError::from)?;
        let h = res.as_u64().ok_or_else(|| BitcoindError::BadResponse("getblockcount returned non-integer".into()))?;
        Ok(h)
    }

    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        let rpc = self.rpc.clone();
        let interval = self.config.poll_interval;
        let last_height = self.last_height.clone();

        // Poll the tip every `interval`; emit `BlockMined` per new block.
        let stream = stream::unfold((rpc, interval, last_height), move |(rpc, interval, last_height)| async move {
            tokio::time::sleep(interval).await;
            let height_res: Result<serde_json::Value, _> = rpc.call("getblockcount", serde_json::json!([])).await;
            let mut state = last_height.lock().await;
            let prev = *state;
            let cur = match height_res.ok().and_then(|v| v.as_u64()) {
                Some(h) => h,
                None => return Some((Vec::new(), (rpc, interval, last_height.clone()))),
            };
            let mut events = Vec::new();
            if cur > prev {
                for h in (prev + 1)..=cur {
                    let hash_res: Result<serde_json::Value, _> = rpc.call("getblockhash", serde_json::json!([h])).await;
                    let Some(hash) = hash_res.ok().and_then(|v| v.as_str().map(String::from)) else {
                        // Advance only past emitted blocks: skipping a failed `getblockhash` would drop that
                        // height's `BlockMined` forever; leaving `state` at the last success retries it next poll.
                        break;
                    };
                    events.push(NetworkEvent::BlockMined { observer: "settlement".into(), hash, height: h });
                    *state = h;
                }
            }
            drop(state);
            Some((events, (rpc, interval, last_height.clone())))
        })
        .flat_map(|events| stream::iter(events.into_iter()));

        Ok(stream.boxed())
    }
}

/// 1 msat = 1e-11 BTC.
fn msat_to_btc(msat: u64) -> f64 {
    msat as f64 / 100_000_000_000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn msat_btc_conversion() {
        assert_eq!(msat_to_btc(0), 0.0);
        assert_eq!(msat_to_btc(100_000_000_000), 1.0);
        assert!((msat_to_btc(50_000) - 5e-7).abs() < 1e-12);
    }

    #[test]
    fn config_defaults() {
        let c = BitcoindConfig::default();
        assert_eq!(c.poll_interval, Duration::from_secs(1));
        assert_eq!(c.wallet.as_deref(), Some("default"));
    }
}
