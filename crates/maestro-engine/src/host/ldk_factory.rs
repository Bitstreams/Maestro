//! `NodeFactory` for LDK (LDK Server): one container per node, config as CLI args, data in the container at
//! `/root/.ldk-server`, client authenticated with the node's admin macaroon on a loopback-bound API. See SPEC §10.3.
//!
//! Lifecycle: `start` resumes a stopped container (`docker start` + readiness + reconnect); `graceful_stop`/`crash`
//! stop/kill but KEEP the container so `start` can resume; `decommission` removes the container.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_container::{Container, ContainerManager, ContainerSpec, PortMapping, PortProtocol, ReadinessProbe};
use maestro_ldk::{Ldk, LdkConfig};
use maestro_types::Implementation;
use std::sync::Mutex as SyncMutex;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::actions::lifecycle::NodeFactory;
use crate::backends::DynBackend;
use crate::host::net::{CONTAINER_NAME_PREFIX, HostConfig, PortAllocator};

/// Where LDK Server writes its admin macaroon on regtest.
const MACAROON_PATH: &str = "/root/.ldk-server/regtest/macaroons/admin.macaroon";

#[derive(Debug, Error)]
pub enum LdkFactoryError {
    #[error("container: {0}")]
    Container(#[from] maestro_container::ContainerError),
    #[error("client: {0}")]
    Client(#[from] maestro_ldk::LdkError),
    #[error("reading the admin macaroon failed: {0}")]
    Macaroon(String),
    #[error("wrong implementation requested: factory only supports LDK, got {0:?}")]
    WrongImpl(Implementation),
}

struct NodeHandle {
    container: Container,
    /// Read at provision; reused by `start`.
    macaroon: String,
}

pub struct LdkFactory {
    cm: Arc<ContainerManager>,
    host_config: HostConfig,
    grpc_alloc: PortAllocator,
    p2p_alloc: PortAllocator,
    containers: Arc<Mutex<HashMap<String, NodeHandle>>>,
    /// Sticky across stop/start (see `ClnFactory::p2p_ports`).
    p2p_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    grpc_ports: Arc<SyncMutex<HashMap<String, u16>>>,
}

impl LdkFactory {
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig) -> Self {
        let grpc_alloc = PortAllocator::new(host_config.ldk_grpc_base_port);
        let p2p_alloc = PortAllocator::new(host_config.ldk_p2p_base_port);
        Self {
            cm,
            host_config,
            grpc_alloc,
            p2p_alloc,
            containers: Arc::new(Mutex::new(HashMap::new())),
            p2p_ports: Arc::new(SyncMutex::new(HashMap::new())),
            grpc_ports: Arc::new(SyncMutex::new(HashMap::new())),
        }
    }

    /// `None` for unknown alias (another implementation or unprovisioned).
    pub fn p2p_port_for(&self, alias: &str) -> Option<u16> {
        self.p2p_ports.lock().ok()?.get(alias).copied()
    }

    fn ldk_config(&self, alias: &str, grpc_port: u16, macaroon: String) -> LdkConfig {
        LdkConfig {
            macaroon,
            base_url: format!("https://127.0.0.1:{grpc_port}"),
            // Generous: a single open can stall on post-mine bitcoind contention at scale (see SPEC §10.3).
            timeout: Duration::from_secs(120),
            observer: alias.to_string(),
            event_buffer: 256,
        }
    }

    /// The readiness probe (`ldk-server-cli get-node-info`, address and macaroon pinned per node), reused by launch
    /// and resume.
    fn ldk_readiness(grpc_port: u16) -> ReadinessProbe {
        ReadinessProbe {
            // Without a config file the CLI looks for the macaroon under `bitcoin/`, so pass the regtest one.
            command: vec![
                "sh".into(),
                "-c".into(),
                format!("ldk-server-cli -b 127.0.0.1:{grpc_port} -m \"$(cat {MACAROON_PATH})\" get-node-info"),
            ],
            interval: Duration::from_secs(1),
            timeout: Duration::from_secs(180),
        }
    }
}

#[async_trait]
impl NodeFactory for LdkFactory {
    async fn provision(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        if implementation != Implementation::Ldk {
            return Err(Box::new(LdkFactoryError::WrongImpl(implementation)));
        }
        let (grpc_port, p2p_port) = {
            let mut p2p = self.p2p_ports.lock().expect("p2p_ports poisoned");
            let mut grpc = self.grpc_ports.lock().expect("grpc_ports poisoned");
            match (grpc.get(alias).copied(), p2p.get(alias).copied()) {
                (Some(g), Some(p)) => (g, p),
                _ => {
                    let g = self.grpc_alloc.next_free();
                    let p = self.p2p_alloc.next_free();
                    grpc.insert(alias.into(), g);
                    p2p.insert(alias.into(), p);
                    (g, p)
                }
            }
        };

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.host_config.bitcoind_rpc_base_port;
        // See SPEC §10.3. The image's entrypoint is `ldk-server`; these are its arguments.
        let command = vec![
            "--node-network=regtest".into(),
            // LDK announces channels only when it has an alias and a listening address.
            format!("--node-alias={alias}"),
            format!("--node-listening-addresses=0.0.0.0:{p2p_port}"),
            format!("--node-announcement-addresses=127.0.0.1:{p2p_port}"),
            format!("--node-grpc-service-address=127.0.0.1:{grpc_port}"),
            // Maestro funds channel sources only; with the default reserve an unfunded node refuses every channel.
            "--node-anchor-per-channel-reserve-sats=0".into(),
            format!("--bitcoind-rpc-address=127.0.0.1:{bitcoin_port}"),
            format!("--bitcoind-rpc-user={bitcoin_user}"),
            format!("--bitcoind-rpc-password={bitcoin_password}"),
        ];

        let spec = ContainerSpec {
            image: self.host_config.ldk_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}ldk-{alias}"),
            command,
            environment: vec![],
            mounts: vec![],
            ports: vec![
                PortMapping { container_port: grpc_port, host_port: grpc_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: p2p_port, host_port: p2p_port, protocol: PortProtocol::Tcp },
            ],
            readiness: Some(Self::ldk_readiness(grpc_port)),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %grpc_port, %p2p_port, "launching LDK container");
        let container = self.cm.launch(&spec).await.map_err(LdkFactoryError::Container)?;

        let exec_out = container.exec(&["cat", MACAROON_PATH]).await.map_err(LdkFactoryError::Container)?;
        if exec_out.exit_code != 0 {
            return Err(Box::new(LdkFactoryError::Macaroon(format!(
                "cat exited {} stderr={}",
                exec_out.exit_code, exec_out.stderr
            ))));
        }
        let macaroon = exec_out.stdout;

        // Keep the container + macaroon so a later `start` resumes this node.
        self.containers.lock().await.insert(alias.to_string(), NodeHandle { container, macaroon: macaroon.clone() });

        let ldk = Ldk::new(self.ldk_config(alias, grpc_port, macaroon)).map_err(LdkFactoryError::Client)?;
        Ok(Arc::new(ldk))
    }

    async fn start(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        if implementation != Implementation::Ldk {
            return Err(Box::new(LdkFactoryError::WrongImpl(implementation)));
        }
        // Resume the kept (stopped) container if we have one; otherwise this is a first start → provision fresh.
        let resume = {
            let g = self.containers.lock().await;
            g.get(alias).map(|h| (h.container.clone(), h.macaroon.clone()))
        };
        let Some((container, macaroon)) = resume else {
            return self.provision(alias, implementation).await;
        };
        let grpc_port = self.grpc_ports.lock().expect("grpc_ports poisoned").get(alias).copied();
        let Some(grpc_port) = grpc_port else {
            return self.provision(alias, implementation).await;
        };
        info!(alias, "LDK start: resuming stopped container");
        container.start().await.map_err(LdkFactoryError::Container)?;
        container.await_ready(&Self::ldk_readiness(grpc_port)).await.map_err(LdkFactoryError::Container)?;
        let ldk = Ldk::new(self.ldk_config(alias, grpc_port, macaroon)).map_err(LdkFactoryError::Client)?;
        Ok(Arc::new(ldk))
    }

    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Stop the container but KEEP it (and its handle) so a later `start` resumes the same node. Clone out of the
        // lock so the await doesn't block other ops.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        if let Some(c) = container
            && let Err(e) = c.stop(Some(Duration::from_secs(10))).await
        {
            warn!(error = %e, alias, "LDK graceful_stop: container.stop returned (often benign if daemon already exited)");
        }
        Ok(())
    }

    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let handle = self.containers.lock().await.remove(alias);
        if let Some(handle) = handle
            && let Err(e) = handle.container.remove().await
        {
            warn!(error = %e, alias, "LDK remove failed");
        }
        Ok(())
    }

    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // SIGKILL but KEEP the container (and its handle) so a later `start` can recover from its storage.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        match container {
            Some(c) => {
                if let Err(e) = c.kill().await {
                    warn!(error = %e, alias, "LDK kill failed");
                    return Err(Box::new(LdkFactoryError::Container(e)));
                }
            }
            None => warn!(alias, "LDK crash: no container registered"),
        }
        Ok(())
    }
}
