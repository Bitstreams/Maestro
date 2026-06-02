//! `NodeFactory` for Core Lightning. One container per node with its own work dir, config, and a freshly-minted rune
//! for CLNRest auth.
//!
//! `cln-grpc` is disabled — multiple CLN nodes would collide on its fixed port 9736 and we use CLNRest exclusively
//! anyway.
//!
//! Per node, `provision`: alloc ports → write config → launch (mount work dir as `/root/.lightning`) → wait
//! `lightning-cli getinfo` → `createrune` via exec → build `Cln` client.
//!
//! Lifecycle: `start` resumes a stopped container (`docker start` + readiness + reconnect, reusing the kept rune);
//! `graceful_stop`/`crash` stop/kill but KEEP the container + work dir so `start` can resume; `decommission` removes
//! the container and the work dir.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_cln::{Cln, ClnConfig};
use maestro_container::{Container, ContainerManager, ContainerSpec, Mount, PortMapping, PortProtocol, ReadinessProbe};
use maestro_types::Implementation;
use std::sync::Mutex as SyncMutex;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::actions::lifecycle::NodeFactory;
use crate::backends::DynBackend;
use crate::host::net::{CONTAINER_NAME_PREFIX, HostConfig, PortAllocator};

#[derive(Debug, Error)]
pub enum ClnFactoryError {
    #[error("filesystem: {0}")]
    Io(#[from] std::io::Error),
    #[error("container: {0}")]
    Container(#[from] maestro_container::ContainerError),
    #[error("createrune exec failed: {0}")]
    Rune(String),
    #[error("chown of cln data dir to host user failed: {0}")]
    ChownFailed(String),
    #[error("client: {0}")]
    Client(#[from] maestro_cln::ClnError),
    #[error("wrong implementation requested: factory only supports CLN, got {0:?}")]
    WrongImpl(Implementation),
}

struct NodeHandle {
    container: Container,
    /// CLNRest rune minted at provision; reused by `start` so a resumed node doesn't mint a fresh rune every restart.
    rune: String,
}

pub struct ClnFactory {
    cm: Arc<ContainerManager>,
    host_config: HostConfig,
    rest_alloc: PortAllocator,
    p2p_alloc: PortAllocator,
    work_root: PathBuf,
    containers: Arc<Mutex<HashMap<String, NodeHandle>>>,
    /// Sticky across stop/start so peer_address stays stable.
    p2p_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    /// Sticky too — `Cln` holds a base_url with the port baked in.
    rest_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    bitcoin_rpc_port: u16,
}

impl ClnFactory {
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig, work_root: PathBuf) -> Self {
        let rest_alloc = PortAllocator::new(host_config.cln_rest_base_port);
        let p2p_alloc = PortAllocator::new(host_config.cln_p2p_base_port);
        let bitcoin_rpc_port = host_config.bitcoind_rpc_base_port;
        Self {
            cm,
            host_config,
            rest_alloc,
            p2p_alloc,
            work_root,
            containers: Arc::new(Mutex::new(HashMap::new())),
            p2p_ports: Arc::new(SyncMutex::new(HashMap::new())),
            rest_ports: Arc::new(SyncMutex::new(HashMap::new())),
            bitcoin_rpc_port,
        }
    }

    /// `None` for unknown alias (LND or unprovisioned). Sync mutex; no async.
    pub fn p2p_port_for(&self, alias: &str) -> Option<u16> {
        self.p2p_ports.lock().ok()?.get(alias).copied()
    }

    /// Build the `Cln` client config. Shared by `provision` and `start` so reconnect stays identical to first connect.
    fn cln_config(&self, alias: &str, rest_port: u16, rune: String) -> ClnConfig {
        ClnConfig {
            rune,
            base_url: format!("http://127.0.0.1:{rest_port}"),
            // Generous: a single open can stall on post-mine bitcoind contention at scale (see SPEC §10.3).
            timeout: Duration::from_secs(120),
            observer: alias.to_string(),
            event_buffer: 256,
        }
    }

    /// The readiness probe (`lightning-cli getinfo`), reused by `provision`'s launch and `start`'s resume.
    fn cln_readiness() -> ReadinessProbe {
        ReadinessProbe {
            command: vec!["lightning-cli".into(), "--regtest".into(), "getinfo".into()],
            interval: Duration::from_millis(500),
            timeout: Duration::from_secs(120),
        }
    }
}

#[async_trait]
impl NodeFactory for ClnFactory {
    async fn provision(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        if implementation != Implementation::Cln {
            return Err(Box::new(ClnFactoryError::WrongImpl(implementation)));
        }
        // Reuse ports across stop/start so peer_address stays stable and existing ClnConfig references don't go stale.
        let (rest_port, p2p_port) = {
            let mut p2p = self.p2p_ports.lock().expect("p2p_ports poisoned");
            let mut rest = self.rest_ports.lock().expect("rest_ports poisoned");
            match (rest.get(alias).copied(), p2p.get(alias).copied()) {
                (Some(r), Some(p)) => (r, p),
                _ => {
                    let r = self.rest_alloc.next_free();
                    let p = self.p2p_alloc.next_free();
                    rest.insert(alias.into(), r);
                    p2p.insert(alias.into(), p);
                    (r, p)
                }
            }
        };

        let node_dir = self.work_root.join(alias);
        tokio::fs::create_dir_all(&node_dir).await.map_err(ClnFactoryError::Io)?;

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.bitcoin_rpc_port;
        let config = format!(
            r#"# Generated by maestro
network=regtest
bitcoin-rpcuser={bitcoin_user}
bitcoin-rpcpassword={bitcoin_password}
bitcoin-rpcconnect=127.0.0.1
bitcoin-rpcport={bitcoin_port}
addr=0.0.0.0:{p2p_port}
clnrest-host=0.0.0.0
clnrest-port={rest_port}
clnrest-protocol=http
# cln-grpc binds a fixed port (9736) — collides across nodes on host net.
# We use clnrest only, so disable.
disable-plugin=cln-grpc
alias={alias}
developer
log-level=info
"#
        );
        // developer mode = 1-block channel confirmation (vs 6).
        tokio::fs::write(node_dir.join("config"), config).await.map_err(ClnFactoryError::Io)?;

        let spec = ContainerSpec {
            image: self.host_config.cln_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}cln-{alias}"),
            // Entrypoint: `lightningd --network=$LIGHTNINGD_NETWORK "$@"`. Pin to regtest or it defaults to mainnet and
            // overrides our config.
            command: vec![],
            environment: vec![("LIGHTNINGD_NETWORK".into(), "regtest".into())],
            mounts: vec![Mount {
                host_path: node_dir.clone(),
                container_path: PathBuf::from("/root/.lightning"),
                read_only: false,
            }],
            ports: vec![
                PortMapping { container_port: rest_port, host_port: rest_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: p2p_port, host_port: p2p_port, protocol: PortProtocol::Tcp },
            ],
            readiness: Some(Self::cln_readiness()),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %p2p_port, "launching CLN container");
        let container = self.cm.launch(&spec).await.map_err(ClnFactoryError::Container)?;

        // lightningd runs as root inside the container and writes its data dir mode 700 root:root; the host
        // (non-root) maestro process can't read, traverse, or remove anything inside. Chown to the host
        // uid:gid via docker exec so volume cleanup at decommission works and host-side tooling can inspect.
        // CLN doesn't currently expose any on-disk credentials to the host (auth is via in-memory rune), but
        // this also future-proofs that.
        chown_data_dir_to_host(&container, "/root/.lightning").await?;

        // `createrune` returns `{rune, unique_id}` JSON.
        let exec_out =
            container.exec(&["lightning-cli", "--regtest", "createrune"]).await.map_err(ClnFactoryError::Container)?;
        if exec_out.exit_code != 0 {
            return Err(Box::new(ClnFactoryError::Rune(format!(
                "createrune exited {} stderr={}",
                exec_out.exit_code, exec_out.stderr
            ))));
        }
        let rune = parse_rune(&exec_out.stdout)
            .ok_or_else(|| ClnFactoryError::Rune(format!("could not parse rune from: {}", exec_out.stdout)))?;
        info!(alias, "CLN rune created");

        // Keep the container + rune so a later `start` resumes this node without minting a new rune.
        self.containers.lock().await.insert(alias.to_string(), NodeHandle { container, rune: rune.clone() });

        let cln = Cln::new(self.cln_config(alias, rest_port, rune)).map_err(ClnFactoryError::Client)?;
        Ok(Arc::new(cln))
    }

    async fn start(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        if implementation != Implementation::Cln {
            return Err(Box::new(ClnFactoryError::WrongImpl(implementation)));
        }
        // Resume the kept (stopped) container if we have one; otherwise this is a first start → provision fresh.
        let resume = {
            let g = self.containers.lock().await;
            g.get(alias).map(|h| (h.container.clone(), h.rune.clone()))
        };
        let Some((container, rune)) = resume else {
            return self.provision(alias, implementation).await;
        };
        let Some(rest_port) = self.rest_ports.lock().expect("rest_ports poisoned").get(alias).copied() else {
            return self.provision(alias, implementation).await;
        };
        info!(alias, "CLN start: resuming stopped container");
        container.start().await.map_err(ClnFactoryError::Container)?;
        container.await_ready(&Self::cln_readiness()).await.map_err(ClnFactoryError::Container)?;
        let cln = Cln::new(self.cln_config(alias, rest_port, rune)).map_err(ClnFactoryError::Client)?;
        Ok(Arc::new(cln))
    }

    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Caller already issued `backend.stop(Graceful)`. Stop the container but KEEP it (and its volume/handle) so a
        // later `start` resumes the same node. Clone out of the lock so the stop's await doesn't block other ops.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        if let Some(c) = container
            && let Err(e) = c.stop(Some(Duration::from_secs(10))).await
        {
            warn!(error = %e, alias, "CLN graceful_stop: container.stop returned (often benign if daemon already exited)");
        }
        Ok(())
    }

    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut g = self.containers.lock().await;
        if let Some(handle) = g.remove(alias) {
            // Force-remove, no graceful stop (see SPEC §10.2).
            if let Err(e) = handle.container.remove().await {
                warn!(error = %e, alias, "CLN remove failed");
            }
        }
        // Final teardown — remove the volume too (graceful_stop preserves it).
        let node_dir = self.work_root.join(alias);
        if node_dir.exists()
            && let Err(e) = tokio::fs::remove_dir_all(&node_dir).await
        {
            warn!(error = %e, alias, dir = %node_dir.display(), "CLN volume cleanup failed");
        }
        Ok(())
    }

    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // SIGKILL but KEEP the container (and its volume/handle) so a later `start` can recover from its DB.
        let container = self.containers.lock().await.get(alias).map(|h| h.container.clone());
        match container {
            Some(c) => {
                if let Err(e) = c.kill().await {
                    warn!(error = %e, alias, "CLN kill failed");
                    return Err(Box::new(ClnFactoryError::Container(e)));
                }
            }
            None => warn!(alias, "CLN crash: no container registered"),
        }
        Ok(())
    }
}

/// Pulls `rune` out of `lightning-cli createrune` JSON.
fn parse_rune(stdout: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(stdout).ok()?;
    v.get("rune")?.as_str().map(String::from)
}

/// `chown -R <host-uid>:<host-gid> <path>` inside the container. Files written by lightningd (which runs as
/// root inside the image) become readable + deletable by the maestro host process. Caller invokes this once per
/// node, right after `cm.launch` returns.
async fn chown_data_dir_to_host(container: &Container, path: &str) -> Result<(), ClnFactoryError> {
    let uid = nix::unistd::Uid::current().as_raw();
    let gid = nix::unistd::Gid::current().as_raw();
    let owner = format!("{uid}:{gid}");
    let out = container.exec(&["chown", "-R", &owner, path]).await.map_err(ClnFactoryError::Container)?;
    if out.exit_code != 0 {
        return Err(ClnFactoryError::ChownFailed(format!("exit={} stderr={}", out.exit_code, out.stderr.trim())));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_rune_extracts_field() {
        let stdout = r#"{"rune":"abc123==","unique_id":"0"}"#;
        assert_eq!(parse_rune(stdout), Some("abc123==".to_string()));
    }

    #[test]
    fn parse_rune_with_whitespace_and_extra_keys() {
        let stdout = r#"
            {
              "rune": "xyz==",
              "unique_id": "1",
              "warning_unrestricted_rune": "be careful"
            }
        "#;
        assert_eq!(parse_rune(stdout), Some("xyz==".to_string()));
    }

    #[test]
    fn parse_rune_missing_field_returns_none() {
        let stdout = r#"{"unique_id":"0"}"#;
        assert_eq!(parse_rune(stdout), None);
    }

    #[test]
    fn parse_rune_invalid_json_returns_none() {
        assert_eq!(parse_rune("not json"), None);
        assert_eq!(parse_rune(""), None);
    }

    #[test]
    fn parse_rune_non_string_value_returns_none() {
        let stdout = r#"{"rune":123}"#;
        assert_eq!(parse_rune(stdout), None);
    }
}
