//! `NodeFactory` for Core Lightning: one container per node, config as CLI args, data in an anonymous Docker volume,
//! CLNRest auth via an in-memory rune. Storage, config, auth, and lifecycle: see SPEC §10.3 and §7.5–7.7.
//!
//! `cln-grpc` is disabled: multiple nodes collide on its fixed port 9736, and we use CLNRest exclusively.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_cln::{Cln, ClnConfig};
use maestro_container::{Container, ContainerManager, ContainerSpec, PortMapping, PortProtocol, ReadinessProbe};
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
    #[error("container: {0}")]
    Container(#[from] maestro_container::ContainerError),
    #[error("createrune exec failed: {0}")]
    Rune(String),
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
    containers: Arc<Mutex<HashMap<String, NodeHandle>>>,
    /// Sticky across stop/start so peer_address stays stable.
    p2p_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    /// Sticky too — `Cln` holds a base_url with the port baked in.
    rest_ports: Arc<SyncMutex<HashMap<String, u16>>>,
    bitcoin_rpc_port: u16,
}

impl ClnFactory {
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig) -> Self {
        let rest_alloc = PortAllocator::new(host_config.cln_rest_base_port);
        let p2p_alloc = PortAllocator::new(host_config.cln_p2p_base_port);
        let bitcoin_rpc_port = host_config.bitcoind_rpc_base_port;
        Self {
            cm,
            host_config,
            rest_alloc,
            p2p_alloc,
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

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.bitcoin_rpc_port;
        // Args append to the entrypoint `lightningd --network=$LIGHTNINGD_NETWORK "$@"`. See SPEC §10.3.
        // `--developer` gives 1-block channel confirmation (vs 6).
        let command = vec![
            format!("--bitcoin-rpcuser={bitcoin_user}"),
            format!("--bitcoin-rpcpassword={bitcoin_password}"),
            "--bitcoin-rpcconnect=127.0.0.1".into(),
            format!("--bitcoin-rpcport={bitcoin_port}"),
            format!("--addr=0.0.0.0:{p2p_port}"),
            "--clnrest-host=127.0.0.1".into(),
            format!("--clnrest-port={rest_port}"),
            "--clnrest-protocol=http".into(),
            // cln-grpc binds fixed port 9736 — collides across nodes on host net; we use clnrest only.
            "--disable-plugin=cln-grpc".into(),
            format!("--alias={alias}"),
            "--developer".into(),
            "--log-level=info".into(),
            // Autoclean trims old forwards/pays/invoices to bound DB size — matters when the volume is RAM-backed. See SPEC §10.3.
            "--autoclean-cycle=60".into(),
            "--autoclean-succeededforwards-age=60".into(),
            "--autoclean-failedforwards-age=60".into(),
            "--autoclean-succeededpays-age=60".into(),
            "--autoclean-failedpays-age=60".into(),
            "--autoclean-paidinvoices-age=60".into(),
            "--autoclean-expiredinvoices-age=60".into(),
        ];

        let spec = ContainerSpec {
            image: self.host_config.cln_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}cln-{alias}"),
            // Entrypoint pins `--network=regtest`; our flags follow as "$@".
            command,
            environment: vec![("LIGHTNINGD_NETWORK".into(), "regtest".into())],
            mounts: vec![],
            ports: vec![
                PortMapping { container_port: rest_port, host_port: rest_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: p2p_port, host_port: p2p_port, protocol: PortProtocol::Tcp },
            ],
            readiness: Some(Self::cln_readiness()),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %p2p_port, "launching CLN container");
        let container = self.cm.launch(&spec).await.map_err(ClnFactoryError::Container)?;

        // No chown: data is in a Docker volume, not a host bind, and CLN auth is the in-memory rune (read via exec
        // below, not off disk). `createrune` returns `{rune, unique_id}` JSON.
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
        // Force-remove the container; `docker rm -v` reclaims its anonymous data volume. No host dir to clean.
        let handle = self.containers.lock().await.remove(alias);
        if let Some(handle) = handle
            && let Err(e) = handle.container.remove().await
        {
            warn!(error = %e, alias, "CLN remove failed");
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
