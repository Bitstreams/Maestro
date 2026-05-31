//! `NodeFactory` for LND. Container model — config as flags, data in a named volume, in-memory creds, no bind
//! mounts — is in SPEC §10.5.
//!
//! One gotcha: multi-LND on host net works only because the readiness probe pins `--rpcserver` per container —
//! otherwise every LND past the first dials the first's gRPC and rejects the cert.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_container::{
    Container, ContainerManager, ContainerSpec, Mount, MountSource, PortMapping, PortProtocol, ReadinessProbe,
};
use maestro_lnd::{Lnd, LndConfig};
use maestro_types::Implementation;
use std::sync::Mutex as SyncMutex;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::actions::lifecycle::NodeFactory;
use crate::backends::DynBackend;
use crate::host::net::{CONTAINER_NAME_PREFIX, HostConfig, PortAllocator};

#[derive(Debug, Error)]
pub enum LndFactoryError {
    #[error("container: {0}")]
    Container(#[from] maestro_container::ContainerError),
    #[error("read tls cert via exec failed: {0}")]
    TlsRead(String),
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
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig, _work_root: PathBuf) -> Self {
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

    /// Read the PEM cert via exec + build the in-memory `Lnd` client (--no-macaroons → empty macaroon bytes). Split
    /// out so `provision` can tear the node fully down on any post-launch failure (SPEC §10.5).
    async fn build_client(&self, container: &Container, alias: &str, rest_port: u16) -> Result<Lnd, LndFactoryError> {
        let cert = container.exec(&["cat", "/root/.lnd/tls.cert"]).await.map_err(LndFactoryError::Container)?;
        if cert.exit_code != 0 {
            return Err(LndFactoryError::TlsRead(format!("exit={} stderr={}", cert.exit_code, cert.stderr.trim())));
        }
        let config = LndConfig {
            tls_cert_path: PathBuf::new(),
            macaroon_path: PathBuf::new(),
            base_url: format!("https://127.0.0.1:{rest_port}"),
            // Generous: a single open can stall on post-mine bitcoind contention at scale (see SPEC §10.3).
            timeout: Duration::from_secs(120),
            observer: alias.to_string(),
            event_buffer: 256,
        };
        Lnd::new_with_creds(config, cert.stdout.as_bytes(), &[]).map_err(LndFactoryError::Client)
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
        let (rest_port, grpc_port, p2p_port, first_provision) = {
            let mut p2p = self.p2p_ports.lock().expect("p2p_ports poisoned");
            let mut rest = self.rest_ports.lock().expect("rest_ports poisoned");
            let mut grpc = self.grpc_ports.lock().expect("grpc_ports poisoned");
            match (rest.get(alias).copied(), grpc.get(alias).copied(), p2p.get(alias).copied()) {
                (Some(r), Some(g), Some(p)) => (r, g, p, false),
                _ => {
                    let r = self.rest_alloc.next_free();
                    let g = self.grpc_alloc.next_free();
                    let p = self.p2p_alloc.next_free();
                    rest.insert(alias.into(), r);
                    grpc.insert(alias.into(), g);
                    p2p.insert(alias.into(), p);
                    (r, g, p, true)
                }
            }
        };

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.bitcoin_rpc_port;
        let zmq_block = self.zmq_block_port;
        let zmq_tx = self.zmq_tx_port;
        let spec = ContainerSpec {
            image: self.host_config.lnd_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}lnd-{alias}"),
            // Config as flags; data in the named volume below; in-memory creds. See SPEC §10.5.
            command: vec![
                "lnd".into(),
                "--debuglevel=info".into(),
                "--maxpendingchannels=10".into(),
                format!("--alias={alias}"),
                format!("--listen=0.0.0.0:{p2p_port}"),
                format!("--rpclisten=127.0.0.1:{grpc_port}"),
                format!("--restlisten=127.0.0.1:{rest_port}"),
                "--tlsextraip=127.0.0.1".into(),
                "--noseedbackup".into(),
                "--accept-keysend".into(),
                "--no-macaroons".into(),
                "--protocol.wumbo-channels".into(),
                "--bitcoin.active".into(),
                "--bitcoin.regtest".into(),
                "--bitcoin.node=bitcoind".into(),
                format!("--bitcoind.rpchost=127.0.0.1:{bitcoin_port}"),
                format!("--bitcoind.rpcuser={bitcoin_user}"),
                format!("--bitcoind.rpcpass={bitcoin_password}"),
                format!("--bitcoind.zmqpubrawblock=tcp://127.0.0.1:{zmq_block}"),
                format!("--bitcoind.zmqpubrawtx=tcp://127.0.0.1:{zmq_tx}"),
            ],
            environment: vec![],
            // Named volume — persists stop/start, reclaimed at decommission (SPEC §10.5).
            mounts: vec![Mount {
                source: MountSource::Volume(format!("{CONTAINER_NAME_PREFIX}lnd-{alias}")),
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
                    format!("--rpcserver=127.0.0.1:{grpc_port}"),
                    "--network=regtest".into(),
                    "--no-macaroons".into(),
                    "getinfo".into(),
                ],
                interval: Duration::from_secs(1),
                timeout: Duration::from_secs(180),
            }),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %grpc_port, %p2p_port, "launching LND container");
        // Transactional: any failure tears the node fully down (container + volume) so a half-initialized volume
        // can't poison a retry (SPEC §10.5).
        let volume = format!("{CONTAINER_NAME_PREFIX}lnd-{alias}");
        // First provision resets the volume — bitcoind is ephemeral per run, so stale chain state/channels from a
        // prior run are invalid against the fresh chain. StartNode re-provisions keep it. See SPEC §10.5.
        if first_provision && let Err(e) = self.cm.remove_volume(&volume).await {
            debug!(error = %e, alias, "no stale LND volume to reclaim");
        }
        let container = match self.cm.launch(&spec).await {
            Ok(c) => c,
            // launch already removed its own container; reclaim the volume.
            Err(e) => {
                if let Err(ve) = self.cm.remove_volume(&volume).await {
                    warn!(error = %ve, alias, "LND provision cleanup: volume remove failed");
                }
                return Err(Box::new(LndFactoryError::Container(e)));
            }
        };
        match self.build_client(&container, alias, rest_port).await {
            Ok(lnd) => {
                self.containers.lock().await.insert(alias.to_string(), NodeHandle { container });
                Ok(Arc::new(lnd))
            }
            Err(e) => {
                if let Err(re) = container.remove().await {
                    warn!(error = %re, alias, "LND provision cleanup: container remove failed");
                }
                if let Err(ve) = self.cm.remove_volume(&volume).await {
                    warn!(error = %ve, alias, "LND provision cleanup: volume remove failed");
                }
                Err(Box::new(e))
            }
        }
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
            // Force-remove, no graceful stop (see SPEC §10.2).
            if let Err(e) = handle.container.remove().await {
                warn!(error = %e, alias, "LND remove failed");
            }
        }
        // The container's `rm -v` only drops anonymous volumes; reclaim the named data volume explicitly.
        if let Err(e) = self.cm.remove_volume(&format!("{CONTAINER_NAME_PREFIX}lnd-{alias}")).await {
            warn!(error = %e, alias, "LND volume remove failed");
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
