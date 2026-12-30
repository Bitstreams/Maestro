//! `NodeFactory` for LND: one container per node, config as CLI args, data in an anonymous Docker volume at
//! `/root/.lnd`, no-auth client (`--no-macaroons` + TLS-skipping) on loopback-bound APIs. See SPEC §10.3.
//!
//! Multi-LND on host net needs the readiness probe to pin `--rpcserver` per container, else later nodes dial the first.
//!
//! Lifecycle: `start` resumes a stopped container (`docker start` + readiness + reconnect); `graceful_stop`/`crash`
//! stop/kill but KEEP the container + volume so `start` can resume; `decommission` removes the container + volume.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_container::{Container, ContainerManager, ContainerSpec, PortMapping, PortProtocol, ReadinessProbe};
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
    #[error("container: {0}")]
    Container(#[from] maestro_container::ContainerError),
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
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig) -> Self {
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

    /// Build the `Lnd` client config. With `Lnd::new_insecure` the cred paths are unused (TLS skipped, no macaroon).
    fn lnd_config(&self, alias: &str, rest_port: u16) -> LndConfig {
        LndConfig {
            tls_cert_path: PathBuf::new(),
            macaroon_path: PathBuf::new(),
            base_url: format!("https://127.0.0.1:{rest_port}"),
            // Generous: a single open can stall on post-mine bitcoind contention at scale (see SPEC §10.3).
            timeout: Duration::from_secs(120),
            observer: alias.to_string(),
            event_buffer: 256,
        }
    }

    /// The readiness probe (`lncli state` reporting `SERVER_ACTIVE`, `--rpcserver` pinned per node), reused by launch
    /// and resume.
    fn lnd_readiness(grpc_port: u16) -> ReadinessProbe {
        ReadinessProbe {
            // Pin --rpcserver per node; lncli's default 10009 collides across multi-LND on host net. `--no-macaroons`
            // matches the daemon (run without macaroons); lncli still uses the in-container TLS cert.
            // `lncli state` exits 0 in every state, so grep for the one that means LND has finished starting.
            command: vec![
                "sh".into(),
                "-c".into(),
                format!(
                    "lncli --rpcserver=localhost:{grpc_port} --network=regtest --no-macaroons state \
                     | grep -q SERVER_ACTIVE"
                ),
            ],
            interval: Duration::from_secs(1),
            timeout: Duration::from_secs(180),
        }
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

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.bitcoin_rpc_port;
        let zmq_block = self.zmq_block_port;
        let zmq_tx = self.zmq_tx_port;
        // See SPEC §10.3. `--noseedbackup` auto-inits the wallet; without it lnd blocks on `lncli create`.
        let command = vec![
            "lnd".into(),
            "--debuglevel=info".into(),
            "--maxpendingchannels=10".into(),
            format!("--alias={alias}"),
            format!("--listen=0.0.0.0:{p2p_port}"),
            format!("--rpclisten=127.0.0.1:{grpc_port}"),
            format!("--restlisten=127.0.0.1:{rest_port}"),
            "--noseedbackup".into(),
            "--accept-keysend".into(),
            "--no-macaroons".into(),
            // Wumbo: allow channels above the BOLT 0.168 BTC cap.
            "--protocol.wumbo-channels".into(),
            // Bimodal: the estimator the belief snapshot computes its curves with. LND defaults to apriori.
            "--routerrpc.estimator=bimodal".into(),
            "--bitcoin.active".into(),
            "--bitcoin.regtest".into(),
            "--bitcoin.node=bitcoind".into(),
            format!("--bitcoind.rpchost=127.0.0.1:{bitcoin_port}"),
            format!("--bitcoind.rpcuser={bitcoin_user}"),
            format!("--bitcoind.rpcpass={bitcoin_password}"),
            format!("--bitcoind.zmqpubrawblock=tcp://127.0.0.1:{zmq_block}"),
            format!("--bitcoind.zmqpubrawtx=tcp://127.0.0.1:{zmq_tx}"),
        ];

        let spec = ContainerSpec {
            image: self.host_config.lnd_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}lnd-{alias}"),
            command,
            // lnd defaults GOMAXPROCS to the host core count; at scale the per-node thread pools (cores × nodes)
            // thrash the scheduler until daemons crash. Pin it low — a regtest node needs next to no parallelism.
            environment: vec![("GOMAXPROCS".into(), "2".into())],
            mounts: vec![],
            ports: vec![
                PortMapping { container_port: rest_port, host_port: rest_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: grpc_port, host_port: grpc_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: p2p_port, host_port: p2p_port, protocol: PortProtocol::Tcp },
            ],
            readiness: Some(Self::lnd_readiness(grpc_port)),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %grpc_port, %p2p_port, "launching LND container");
        let container = self.cm.launch(&spec).await.map_err(LndFactoryError::Container)?;

        // No chown, no cred read: data is in a Docker volume and the client is no-auth (loopback + `--no-macaroons`).
        // Keep the container so a later `start` resumes this node.
        self.containers.lock().await.insert(alias.to_string(), NodeHandle { container });

        let lnd = Lnd::new_insecure(self.lnd_config(alias, rest_port)).map_err(LndFactoryError::Client)?;
        Ok(Arc::new(lnd))
    }

    async fn start(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        if implementation != Implementation::Lnd {
            return Err(Box::new(LndFactoryError::WrongImpl(implementation)));
        }
        // Resume the kept (stopped) container if we have one; otherwise this is a first start → provision fresh.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        let Some(container) = container else {
            return self.provision(alias, implementation).await;
        };
        let ports = {
            let rest = self.rest_ports.lock().expect("rest_ports poisoned").get(alias).copied();
            let grpc = self.grpc_ports.lock().expect("grpc_ports poisoned").get(alias).copied();
            rest.zip(grpc)
        };
        let Some((rest_port, grpc_port)) = ports else {
            return self.provision(alias, implementation).await;
        };
        info!(alias, "LND start: resuming stopped container");
        container.start().await.map_err(LndFactoryError::Container)?;
        container.await_ready(&Self::lnd_readiness(grpc_port)).await.map_err(LndFactoryError::Container)?;
        let lnd = Lnd::new_insecure(self.lnd_config(alias, rest_port)).map_err(LndFactoryError::Client)?;
        Ok(Arc::new(lnd))
    }

    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Caller already issued `backend.stop(Graceful)`. Stop the container but KEEP it (and its volume/handle) so a
        // later `start` resumes the same node. Clone out of the lock so the await doesn't block other ops.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        if let Some(c) = container
            && let Err(e) = c.stop(Some(Duration::from_secs(10))).await
        {
            warn!(error = %e, alias, "LND graceful_stop: container.stop returned (often benign if daemon already exited)");
        }
        Ok(())
    }

    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Force-remove the container; `docker rm -v` reclaims its anonymous data volume. No host dir to clean.
        let handle = self.containers.lock().await.remove(alias);
        if let Some(handle) = handle
            && let Err(e) = handle.container.remove().await
        {
            warn!(error = %e, alias, "LND remove failed");
        }
        Ok(())
    }

    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // SIGKILL but KEEP the container (and its volume/handle) so a later `start` can recover from its DB.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        match container {
            Some(c) => {
                if let Err(e) = c.kill().await {
                    warn!(error = %e, alias, "LND kill failed");
                    return Err(Box::new(LndFactoryError::Container(e)));
                }
            }
            None => warn!(alias, "LND crash: no container registered"),
        }
        Ok(())
    }
}
