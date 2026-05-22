//! Launch bitcoind regtest, prime wallet, hand back `Arc<Bitcoind>` plus a container handle for teardown.
//!
//! Container: host network (avoids managing a Docker network), `-regtest -txindex=1 -fallbackfee=0.0002`. `txindex=1`
//! is required for LND's funding lookups. Wallet: `default`, with a coinbase target address and 101 pre-mined blocks.
//! Readiness: `bitcoin-cli getblockchaininfo` succeeds.

use std::sync::Arc;
use std::time::Duration;

use maestro_bitcoind::{Bitcoind, BitcoindAuth, BitcoindConfig};
use maestro_container::{Container, ContainerManager, ContainerSpec, PortMapping, PortProtocol, ReadinessProbe};
use serde_json::json;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::host::net::{CONTAINER_NAME_PREFIX, HostConfig};

#[derive(Debug, Error)]
pub enum SettlementSetupError {
    #[error("launch bitcoind container: {0}")]
    Container(#[from] maestro_container::ContainerError),
    #[error("bitcoind client construction: {0}")]
    Client(#[from] maestro_bitcoind::BitcoindError),
    #[error("bitcoind setup RPC failed: {0}")]
    Setup(String),
}

/// CLI-owned for teardown. `shutdown` is idempotent.
pub struct BitcoindContainer {
    container: Mutex<Option<Container>>,
}

impl BitcoindContainer {
    pub async fn shutdown(&self) {
        let container = self.container.lock().await.take();
        if let Some(c) = container {
            if let Err(e) = c.stop(Some(Duration::from_secs(10))).await {
                warn!(error = %e, "bitcoind container stop failed");
            }
            if let Err(e) = c.remove().await {
                warn!(error = %e, "bitcoind container remove failed");
            }
        }
    }
}

/// Launch bitcoind regtest, prime its wallet, return an `Arc<Bitcoind>` and the container handle.
///
/// `instance_index` is added to each base port to support multiple settlement backends on the same host (rare but
/// supported).
pub async fn launch(
    cm: &ContainerManager,
    host_config: &HostConfig,
    instance_index: u16,
) -> Result<(Arc<Bitcoind>, BitcoindContainer), SettlementSetupError> {
    let rpc_port = host_config.bitcoind_rpc_base_port + instance_index;
    let zmq_block_port = host_config.bitcoind_zmq_block_base_port + instance_index;
    let zmq_tx_port = host_config.bitcoind_zmq_tx_base_port + instance_index;
    let user = &host_config.bitcoind_rpc_user;
    let password = &host_config.bitcoind_rpc_password;

    let spec = ContainerSpec {
        image: host_config.bitcoind_image.clone(),
        name: format!("{CONTAINER_NAME_PREFIX}bitcoind-{instance_index}"),
        command: vec![
            "bitcoind".into(),
            "-regtest=1".into(),
            "-server=1".into(),
            format!("-rpcuser={user}"),
            format!("-rpcpassword={password}"),
            "-rpcbind=0.0.0.0".into(),
            "-rpcallowip=0.0.0.0/0".into(),
            format!("-rpcport={rpc_port}"),
            // Defaults (16 / 4) overflow when 50+ LND nodes each call `getblockheader`/`getrawtransaction` on every
            // mined block while we're also driving funding RPCs from the engine. 503 "Work queue depth exceeded"
            // surfaces as a `fund nXX` failure mid-bring-up. Raising both gives headroom for the full topology.
            "-rpcworkqueue=1024".into(),
            "-rpcthreads=16".into(),
            // Bring-up opens channels sequentially with `minconf=0`, so each `fundchannel` spends the previous open's
            // unconfirmed change. Defaults (25 count / 101 kvB size) trip "too-long-mempool-chain" once a single
            // source has 26+ outgoing channels. Sized for pathological hub-and-spoke topologies at the upper end of
            // the target scale (~70k directed edges = 35k channels, all from one source ≈ 9 MB chain). Bitcoind
            // enforces `-maxmempool >= -limitdescendantsize × 40`, so 20 MB descendant size requires raising
            // `-maxmempool` to 1 GB (cap, not pre-allocation — small topologies still use only a few MB).
            "-limitancestorcount=100000".into(),
            "-limitancestorsize=20000".into(),
            "-limitdescendantcount=100000".into(),
            "-limitdescendantsize=20000".into(),
            "-maxmempool=1000".into(),
            "-fallbackfee=0.0002".into(),
            "-txindex=1".into(),
            format!("-zmqpubrawblock=tcp://0.0.0.0:{zmq_block_port}"),
            format!("-zmqpubrawtx=tcp://0.0.0.0:{zmq_tx_port}"),
        ],
        environment: vec![],
        mounts: vec![],
        ports: vec![
            PortMapping { container_port: rpc_port, host_port: rpc_port, protocol: PortProtocol::Tcp },
            PortMapping { container_port: zmq_block_port, host_port: zmq_block_port, protocol: PortProtocol::Tcp },
            PortMapping { container_port: zmq_tx_port, host_port: zmq_tx_port, protocol: PortProtocol::Tcp },
        ],
        readiness: Some(ReadinessProbe {
            command: vec![
                "bitcoin-cli".into(),
                "-regtest".into(),
                format!("-rpcuser={user}"),
                format!("-rpcpassword={password}"),
                format!("-rpcport={rpc_port}"),
                "getblockchaininfo".into(),
            ],
            interval: Duration::from_millis(500),
            timeout: Duration::from_secs(60),
        }),
        network_mode: Some("host".into()),
    };
    info!(image = %spec.image, name = %spec.name, "launching bitcoind container");
    let container = cm.launch(&spec).await?;

    let rpc_url = format!("http://127.0.0.1:{rpc_port}");
    let config = BitcoindConfig {
        rpc_url,
        auth: BitcoindAuth::UserPass(user.clone(), password.clone()),
        wallet: Some("default".into()),
        default_mining_address: None,
        poll_interval: Duration::from_secs(1),
    };
    let bitcoind = Bitcoind::new(config)?;

    // createwallet errors on existing names; we tolerate it (idempotent intent).
    match bitcoind.rpc().call::<serde_json::Value>("createwallet", json!(["default"])).await {
        Ok(_) => info!("bitcoind: created wallet `default`"),
        Err(e) => warn!(error = %e, "bitcoind: createwallet returned error (likely exists)"),
    }

    // 101 blocks = 100-block coinbase maturity + 1 spendable.
    let address: String =
        bitcoind.new_address().await.map_err(|e| SettlementSetupError::Setup(format!("getnewaddress: {e}")))?;
    let _: serde_json::Value = bitcoind
        .rpc()
        .call("generatetoaddress", json!([101, address]))
        .await
        .map_err(|e| SettlementSetupError::Setup(format!("generatetoaddress: {e}")))?;

    Ok((Arc::new(bitcoind), BitcoindContainer { container: Mutex::new(Some(container)) }))
}
