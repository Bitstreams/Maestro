//! `NodeFactory` for LND. One container + work dir per node; reads `tls.cert` and `admin.macaroon` after `lncli
//! getinfo` becomes ready, then builds an `Lnd` client via `new_with_creds`.
//!
//! Multi-LND on host net works only because the readiness probe pins `--rpcserver` per container — otherwise every LND
//! past the first dials the first's gRPC and rejects the cert.
//!
//! Macaroon lands at `data/chain/bitcoin/regtest/admin.macaroon` after wallet init; we wait up to 5s.
//!
//! `--noseedbackup` lets lnd auto-init the wallet (fine for regtest); without it, lnd blocks on `lncli create`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_container::{Container, ContainerManager, ContainerSpec, Mount, PortMapping, PortProtocol, ReadinessProbe};
use maestro_lnd::{Lnd, LndConfig};
use maestro_types::Implementation;
use std::sync::Mutex as SyncMutex;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::actions::lifecycle::NodeFactory;
use crate::backends::DynBackend;
use crate::host::net::{CONTAINER_NAME_PREFIX, HostConfig, PortAllocator};

#[derive(Debug, Error)]
pub enum LndFactoryError {
    #[error("filesystem: {0}")]
    Io(#[from] std::io::Error),
    #[error("container: {0}")]
    Container(#[from] maestro_container::ContainerError),
    #[error("lnd credential file did not appear within {0:?}")]
    CredentialTimeout(Duration),
    #[error("client: {0}")]
    Client(#[from] maestro_lnd::LndError),
    #[error("wrong implementation requested: factory only supports LND, got {0:?}")]
    WrongImpl(Implementation),
}

struct NodeHandle {
    container: Container,
}

pub struct LndFactory {
    cm: Arc<ContainerManager>,
    host_config: HostConfig,
    rest_alloc: PortAllocator,
    grpc_alloc: PortAllocator,
    p2p_alloc: PortAllocator,
    work_root: PathBuf,
    containers: Arc<Mutex<HashMap<String, NodeHandle>>>,
    /// Sticky across stop/start (see `ClnFactory::p2p_ports`).
    p2p_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    rest_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    grpc_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    bitcoin_rpc_port: u16,
    zmq_block_port: u16,
    zmq_tx_port: u16,
}

impl LndFactory {
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig, work_root: PathBuf) -> Self {
        let rest_alloc = PortAllocator::new(host_config.lnd_rest_base_port);
        let grpc_alloc = PortAllocator::new(host_config.lnd_grpc_base_port);
        let p2p_alloc = PortAllocator::new(host_config.lnd_p2p_base_port);
        let bitcoin_rpc_port = host_config.bitcoind_rpc_base_port;
        let zmq_block_port = host_config.bitcoind_zmq_block_base_port;
        let zmq_tx_port = host_config.bitcoind_zmq_tx_base_port;
        Self {
            cm,
            host_config,
            rest_alloc,
            grpc_alloc,
            p2p_alloc,
            work_root,
            containers: Arc::new(Mutex::new(HashMap::new())),
            p2p_ports: Arc::new(SyncMutex::new(HashMap::new())),
            rest_ports: Arc::new(SyncMutex::new(HashMap::new())),
            grpc_ports: Arc::new(SyncMutex::new(HashMap::new())),
            bitcoin_rpc_port,
            zmq_block_port,
            zmq_tx_port,
        }
    }

    /// `None` for unknown alias (CLN or unprovisioned).
    pub fn p2p_port_for(&self, alias: &str) -> Option<u16> {
        self.p2p_ports.lock().ok()?.get(alias).copied()
    }
}

#[async_trait]
impl NodeFactory for LndFactory {
    async fn provision(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        if implementation != Implementation::Lnd {
            return Err(Box::new(LndFactoryError::WrongImpl(implementation)));
        }
        let (rest_port, grpc_port, p2p_port) = {
            let mut p2p = self.p2p_ports.lock().expect("p2p_ports poisoned");
            let mut rest = self.rest_ports.lock().expect("rest_ports poisoned");
            let mut grpc = self.grpc_ports.lock().expect("grpc_ports poisoned");
            match (rest.get(alias).copied(), grpc.get(alias).copied(), p2p.get(alias).copied()) {
                (Some(r), Some(g), Some(p)) => (r, g, p),
                _ => {
                    let r = self.rest_alloc.next_free();
                    let g = self.grpc_alloc.next_free();
                    let p = self.p2p_alloc.next_free();
                    rest.insert(alias.into(), r);
                    grpc.insert(alias.into(), g);
                    p2p.insert(alias.into(), p);
                    (r, g, p)
                }
            }
        };

        let node_dir = self.work_root.join(alias);
        tokio::fs::create_dir_all(&node_dir).await.map_err(LndFactoryError::Io)?;

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.bitcoin_rpc_port;
        let zmq_block = self.zmq_block_port;
        let zmq_tx = self.zmq_tx_port;
        // [DECISION] noseedbackup auto-inits the wallet. tlsextraip ensures the cert is valid for 127.0.0.1 (host-side
        // access).
        let config_text = format!(
            r#"# Generated by maestro
[Application Options]
debuglevel=info
maxpendingchannels=10
alias={alias}
listen=0.0.0.0:{p2p_port}
rpclisten=0.0.0.0:{grpc_port}
restlisten=0.0.0.0:{rest_port}
tlsextraip=127.0.0.1
noseedbackup=1
accept-keysend=1

[protocol]
# Wumbo: allow channels above the BOLT 0.168 BTC cap.
protocol.wumbo-channels=true

[Bitcoin]
bitcoin.active=1
bitcoin.regtest=1
bitcoin.node=bitcoind

[Bitcoind]
bitcoind.rpchost=127.0.0.1:{bitcoin_port}
bitcoind.rpcuser={bitcoin_user}
bitcoind.rpcpass={bitcoin_password}
bitcoind.zmqpubrawblock=tcp://127.0.0.1:{zmq_block}
bitcoind.zmqpubrawtx=tcp://127.0.0.1:{zmq_tx}
"#
        );
        tokio::fs::write(node_dir.join("lnd.conf"), config_text).await.map_err(LndFactoryError::Io)?;

        let spec = ContainerSpec {
            image: self.host_config.lnd_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}lnd-{alias}"),
            command: vec!["lnd".into(), "--configfile=/root/.lnd/lnd.conf".into()],
            environment: vec![],
            mounts: vec![Mount {
                host_path: node_dir.clone(),
                container_path: PathBuf::from("/root/.lnd"),
                read_only: false,
            }],
            ports: vec![
                PortMapping { container_port: rest_port, host_port: rest_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: grpc_port, host_port: grpc_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: p2p_port, host_port: p2p_port, protocol: PortProtocol::Tcp },
            ],
            readiness: Some(ReadinessProbe {
                // Pin --rpcserver per node; lncli's default 10009 collides across multi-LND on host net (wrong cert →
                // ECDSA fail).
                command: vec![
                    "lncli".into(),
                    format!("--rpcserver=localhost:{grpc_port}"),
                    "--network=regtest".into(),
                    "getinfo".into(),
                ],
                interval: Duration::from_secs(1),
                timeout: Duration::from_secs(180),
            }),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %grpc_port, %p2p_port, "launching LND container");
        let container = self.cm.launch(&spec).await.map_err(LndFactoryError::Container)?;

        // tls.cert is written early; admin.macaroon waits on wallet init (noseedbackup is fast but not instant).
        let tls_path = node_dir.join("tls.cert");
        let macaroon_path = node_dir.join("data/chain/bitcoin/regtest/admin.macaroon");
        wait_for_file(&tls_path, Duration::from_secs(30)).await?;
        wait_for_file(&macaroon_path, Duration::from_secs(30)).await?;

        let config = LndConfig {
            tls_cert_path: tls_path,
            macaroon_path,
            base_url: format!("https://127.0.0.1:{rest_port}"),
            timeout: Duration::from_secs(30),
            observer: alias.to_string(),
            event_buffer: 256,
        };
        let lnd = Lnd::new(config).map_err(LndFactoryError::Client)?;

        self.containers.lock().await.insert(alias.to_string(), NodeHandle { container });

        Ok(Arc::new(lnd))
    }

    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Daemon-side stop (`backend.stop(Graceful)` -> POST /v1/stop) has already been issued; the container will exit
        // on its own. We just clean up the artifact. Volume preserved for a future provision().
        let mut g = self.containers.lock().await;
        if let Some(handle) = g.remove(alias) {
            if let Err(e) = handle.container.stop(Some(Duration::from_secs(10))).await {
                warn!(error = %e, alias, "LND graceful_stop: container.stop returned (often benign if daemon already exited)");
            }
            if let Err(e) = handle.container.remove().await {
                warn!(error = %e, alias, "LND graceful_stop: container.remove failed");
            }
        }
        Ok(())
    }

    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut g = self.containers.lock().await;
        if let Some(handle) = g.remove(alias) {
            if let Err(e) = handle.container.stop(Some(Duration::from_secs(10))).await {
                warn!(error = %e, alias, "LND stop failed");
            }
            if let Err(e) = handle.container.remove().await {
                warn!(error = %e, alias, "LND remove failed");
            }
        }
        // Final teardown: remove the host volume too.
        let node_dir = self.work_root.join(alias);
        if node_dir.exists() {
            if let Err(e) = tokio::fs::remove_dir_all(&node_dir).await {
                warn!(error = %e, alias, dir = %node_dir.display(), "LND volume cleanup failed");
            }
        }
        Ok(())
    }

    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut g = self.containers.lock().await;
        match g.remove(alias) {
            Some(handle) => {
                if let Err(e) = handle.container.kill().await {
                    warn!(error = %e, alias, "LND kill failed");
                    return Err(Box::new(LndFactoryError::Container(e)));
                }
            }
            _ => {
                warn!(alias, "LND crash: no container registered");
            }
        }
        Ok(())
    }
}

/// Poll for `path` to become a non-empty file. Used to wait for lnd to write `tls.cert` and `admin.macaroon`. Just
/// attempts the read each tick — `tokio::fs::read` returns `NotFound`/`Other` for missing-or-not-yet-readable paths,
/// and treats partially-flushed (empty) reads the same as missing.
async fn wait_for_file(path: &Path, timeout: Duration) -> Result<(), LndFactoryError> {
    let start = std::time::Instant::now();
    loop {
        if let Ok(bytes) = tokio::fs::read(path).await {
            if !bytes.is_empty() {
                return Ok(());
            }
        }
        if start.elapsed() > timeout {
            return Err(LndFactoryError::CredentialTimeout(timeout));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn wait_for_file_returns_when_file_appears() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("hello");
        let path2 = path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            tokio::fs::write(&path2, b"hello").await.unwrap();
        });
        wait_for_file(&path, Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn wait_for_file_times_out_when_file_never_appears() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("missing");
        let err = wait_for_file(&path, Duration::from_millis(200)).await.unwrap_err();
        assert!(matches!(err, LndFactoryError::CredentialTimeout(_)));
    }

    #[tokio::test]
    async fn wait_for_file_skips_empty_files() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("file");
        tokio::fs::write(&path, b"").await.unwrap();
        let path2 = path.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            tokio::fs::write(&path2, b"data").await.unwrap();
        });
        wait_for_file(&path, Duration::from_secs(2)).await.unwrap();
    }
}
