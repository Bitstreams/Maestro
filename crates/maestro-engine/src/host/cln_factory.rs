//! `NodeFactory` for Core Lightning. Container model — config as flags, data in a named volume, in-memory rune,
//! no bind mounts — is in SPEC §10.5.
//!
//! `cln-grpc` is disabled — multiple CLN nodes would collide on its fixed port 9736 and we use CLNRest exclusively.
//!
//! Per node: alloc ports → launch with config flags → wait `lightning-cli getinfo` → `createrune` via exec →
//! build `Cln` client.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use maestro_cln::{Cln, ClnConfig};
use maestro_container::{
    Container, ContainerManager, ContainerSpec, Mount, MountSource, PortMapping, PortProtocol, ReadinessProbe,
};
use maestro_types::Implementation;
use std::sync::Mutex as SyncMutex;
use thiserror::Error;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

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
    pub fn new(cm: Arc<ContainerManager>, host_config: HostConfig, _work_root: PathBuf) -> Self {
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

    /// `createrune` + build the `Cln` client. Split out so `provision` can tear the node fully down on any
    /// post-launch failure (SPEC §10.5).
    async fn build_client(&self, container: &Container, alias: &str, rest_port: u16) -> Result<Cln, ClnFactoryError> {
        // Auth is the in-memory rune; no on-disk creds. `createrune` returns `{rune, unique_id}` JSON.
        let exec_out =
            container.exec(&["lightning-cli", "--regtest", "createrune"]).await.map_err(ClnFactoryError::Container)?;
        if exec_out.exit_code != 0 {
            return Err(ClnFactoryError::Rune(format!(
                "createrune exited {} stderr={}",
                exec_out.exit_code, exec_out.stderr
            )));
        }
        let rune = parse_rune(&exec_out.stdout)
            .ok_or_else(|| ClnFactoryError::Rune(format!("could not parse rune from: {}", exec_out.stdout)))?;
        info!(alias, "CLN rune created");
        let config = ClnConfig {
            rune,
            base_url: format!("http://127.0.0.1:{rest_port}"),
            // Generous: a single open can stall on post-mine bitcoind contention at scale (see SPEC §10.3).
            timeout: Duration::from_secs(120),
            observer: alias.to_string(),
            event_buffer: 256,
        };
        Cln::new(config).map_err(ClnFactoryError::Client)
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
        let (rest_port, p2p_port, first_provision) = {
            let mut p2p = self.p2p_ports.lock().expect("p2p_ports poisoned");
            let mut rest = self.rest_ports.lock().expect("rest_ports poisoned");
            match (rest.get(alias).copied(), p2p.get(alias).copied()) {
                (Some(r), Some(p)) => (r, p, false),
                _ => {
                    let r = self.rest_alloc.next_free();
                    let p = self.p2p_alloc.next_free();
                    rest.insert(alias.into(), r);
                    p2p.insert(alias.into(), p);
                    (r, p, true)
                }
            }
        };

        let bitcoin_user = &self.host_config.bitcoind_rpc_user;
        let bitcoin_password = &self.host_config.bitcoind_rpc_password;
        let bitcoin_port = self.bitcoin_rpc_port;

        let spec = ContainerSpec {
            image: self.host_config.cln_image.clone(),
            name: format!("{CONTAINER_NAME_PREFIX}cln-{alias}"),
            // Flags appended to the entrypoint, which pins --network=regtest. `developer` = 1-block channel
            // confirmation (vs 6); cln-grpc binds a fixed port that collides on host net. See SPEC §10.5.
            command: vec![
                format!("--bitcoin-rpcuser={bitcoin_user}"),
                format!("--bitcoin-rpcpassword={bitcoin_password}"),
                "--bitcoin-rpcconnect=127.0.0.1".into(),
                format!("--bitcoin-rpcport={bitcoin_port}"),
                format!("--addr=0.0.0.0:{p2p_port}"),
                "--clnrest-host=0.0.0.0".into(),
                format!("--clnrest-port={rest_port}"),
                "--clnrest-protocol=http".into(),
                "--disable-plugin=cln-grpc".into(),
                format!("--alias={alias}"),
                "--developer".into(),
                "--log-level=info".into(),
            ],
            environment: vec![("LIGHTNINGD_NETWORK".into(), "regtest".into())],
            mounts: vec![Mount {
                source: MountSource::Volume(format!("{CONTAINER_NAME_PREFIX}cln-{alias}")),
                container_path: PathBuf::from("/root/.lightning"),
                read_only: false,
            }],
            ports: vec![
                PortMapping { container_port: rest_port, host_port: rest_port, protocol: PortProtocol::Tcp },
                PortMapping { container_port: p2p_port, host_port: p2p_port, protocol: PortProtocol::Tcp },
            ],
            readiness: Some(ReadinessProbe {
                command: vec!["lightning-cli".into(), "--regtest".into(), "getinfo".into()],
                interval: Duration::from_millis(500),
                timeout: Duration::from_secs(120),
            }),
            network_mode: Some("host".into()),
        };
        info!(name = %spec.name, %rest_port, %p2p_port, "launching CLN container");
        // Transactional: any failure tears the node fully down (container + volume) so a half-initialized volume
        // can't poison a retry (SPEC §10.5).
        let volume = format!("{CONTAINER_NAME_PREFIX}cln-{alias}");
        // First provision resets the volume — bitcoind is ephemeral per run, so a stale volume from a prior run
        // makes CLN abort ("bitcoind has gone backwards"). StartNode re-provisions keep it. See SPEC §10.5.
        if first_provision && let Err(e) = self.cm.remove_volume(&volume).await {
            debug!(error = %e, alias, "no stale CLN volume to reclaim");
        }
        let container = match self.cm.launch(&spec).await {
            Ok(c) => c,
            // launch already removed its own container; reclaim the volume.
            Err(e) => {
                if let Err(ve) = self.cm.remove_volume(&volume).await {
                    warn!(error = %ve, alias, "CLN provision cleanup: volume remove failed");
                }
                return Err(Box::new(ClnFactoryError::Container(e)));
            }
        };
        match self.build_client(&container, alias, rest_port).await {
            Ok(cln) => {
                self.containers.lock().await.insert(alias.to_string(), NodeHandle { container });
                Ok(Arc::new(cln))
            }
            Err(e) => {
                if let Err(re) = container.remove().await {
                    warn!(error = %re, alias, "CLN provision cleanup: container remove failed");
                }
                if let Err(ve) = self.cm.remove_volume(&volume).await {
                    warn!(error = %ve, alias, "CLN provision cleanup: volume remove failed");
                }
                Err(Box::new(e))
            }
        }
    }

    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Caller has already issued `backend.stop(Graceful)`; remove the container artifact. Volume dir stays for
        // `provision` to resume.
        let mut g = self.containers.lock().await;
        if let Some(handle) = g.remove(alias) {
            if let Err(e) = handle.container.stop(Some(Duration::from_secs(10))).await {
                warn!(error = %e, alias, "CLN graceful_stop: container.stop returned (often benign if daemon already exited)");
            }
            if let Err(e) = handle.container.remove().await {
                warn!(error = %e, alias, "CLN graceful_stop: container.remove failed");
            }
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
        // The container's `rm -v` only drops anonymous volumes; reclaim the named data volume explicitly.
        if let Err(e) = self.cm.remove_volume(&format!("{CONTAINER_NAME_PREFIX}cln-{alias}")).await {
            warn!(error = %e, alias, "CLN volume remove failed");
        }
        Ok(())
    }

    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut g = self.containers.lock().await;
        match g.remove(alias) {
            Some(handle) => {
                if let Err(e) = handle.container.kill().await {
                    warn!(error = %e, alias, "CLN kill failed");
                    return Err(Box::new(ClnFactoryError::Container(e)));
                }
            }
            _ => {
                warn!(alias, "CLN crash: no container registered");
            }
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
