//! `NodeFactory` for LND. One container + work dir per node; `provision` reads `tls.cert` and `admin.macaroon` from
//! the data dir after `lncli getinfo` becomes ready, then builds an `Lnd` client from those paths.
//!
//! Multi-LND on host net works only because the readiness probe pins `--rpcserver` per container — otherwise every LND
//! past the first dials the first's gRPC and rejects the cert.
//!
//! lnd inside the container runs as root and writes `tls.cert` (mode 644) and `admin.macaroon` (mode 640
//! root:root) under the bind-mounted data dir. On a host where maestro runs as a non-root user, the macaroon
//! is unreadable. Post-launch `docker exec chown -R <host-uid>:<host-gid> /root/.lnd` makes the credentials
//! loadable by the LndClient on the host and the volume cleanable at decommission.
//!
//! `--noseedbackup` lets lnd auto-init the wallet (fine for regtest); without it, lnd blocks on `lncli create`.
//!
//! Lifecycle: `start` resumes a stopped container (`docker start` + readiness + re-read creds); `graceful_stop`/`crash`
//! stop/kill but KEEP the container + work dir so `start` can resume; `decommission` removes the container + work dir.

use std::collections::HashMap;
use std::path::PathBuf;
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
    #[error("chown of lnd data dir to host user failed: {0}")]
    ChownFailed(String),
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

    /// Build the `Lnd` client config from the (persistent) bind-mounted cred paths. Shared by `provision` and `start`.
    fn lnd_config(&self, alias: &str, rest_port: u16) -> LndConfig {
        let node_dir = self.work_root.join(alias);
        LndConfig {
            tls_cert_path: node_dir.join("tls.cert"),
            macaroon_path: node_dir.join("data/chain/bitcoin/regtest/admin.macaroon"),
            base_url: format!("https://127.0.0.1:{rest_port}"),
            // Generous: a single open can stall on post-mine bitcoind contention at scale (see SPEC §10.3).
            timeout: Duration::from_secs(120),
            observer: alias.to_string(),
            event_buffer: 256,
        }
    }

    /// The readiness probe (`lncli getinfo`, `--rpcserver` pinned per node), reused by launch and resume.
    fn lnd_readiness(grpc_port: u16) -> ReadinessProbe {
        ReadinessProbe {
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
            readiness: Some(Self::lnd_readiness(grpc_port)),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %grpc_port, %p2p_port, "launching LND container");
        let container = self.cm.launch(&spec).await.map_err(LndFactoryError::Container)?;

        // Readiness probe (`lncli getinfo`) only succeeds once the daemon has written both `tls.cert` and
        // `admin.macaroon` AND unlocked the wallet — so by the time `cm.launch` returns, both files exist.
        // The remaining problem is *readability*: lnd runs as root inside the container and writes the macaroon
        // with mode 640 root:root. The host-side maestro process (running as a non-root user) then can't read
        // it. Chown the data dir to the host uid:gid via docker exec so the macaroon and TLS cert are loadable
        // by the LndClient on the host, and the volume can be cleaned up at decommission time.
        chown_data_dir_to_host(&container, "/root/.lnd").await?;

        // Keep the container so a later `start` resumes this node; creds are re-read from the (persistent) data dir.
        self.containers.lock().await.insert(alias.to_string(), NodeHandle { container });

        let lnd = Lnd::new(self.lnd_config(alias, rest_port)).map_err(LndFactoryError::Client)?;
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
        let lnd = Lnd::new(self.lnd_config(alias, rest_port)).map_err(LndFactoryError::Client)?;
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
        let mut g = self.containers.lock().await;
        if let Some(handle) = g.remove(alias) {
            // Force-remove, no graceful stop (see SPEC §10.2).
            if let Err(e) = handle.container.remove().await {
                warn!(error = %e, alias, "LND remove failed");
            }
        }
        // Final teardown: remove the host volume too.
        let node_dir = self.work_root.join(alias);
        if node_dir.exists()
            && let Err(e) = tokio::fs::remove_dir_all(&node_dir).await
        {
            warn!(error = %e, alias, dir = %node_dir.display(), "LND volume cleanup failed");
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

/// `chown -R <host-uid>:<host-gid> <path>` inside the container. Files written by the daemon (which runs as root
/// inside the image) become readable + deletable by the maestro host process. Caller invokes this once per node,
/// right after `cm.launch` returns.
async fn chown_data_dir_to_host(container: &Container, path: &str) -> Result<(), LndFactoryError> {
    let uid = nix::unistd::Uid::current().as_raw();
    let gid = nix::unistd::Gid::current().as_raw();
    let owner = format!("{uid}:{gid}");
    let out = container.exec(&["chown", "-R", &owner, path]).await.map_err(LndFactoryError::Container)?;
    if out.exit_code != 0 {
        return Err(LndFactoryError::ChownFailed(format!("exit={} stderr={}", out.exit_code, out.stderr.trim())));
    }
    Ok(())
}
