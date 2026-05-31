//! Bollard wrapper. Pure container plumbing — no Lightning/Bitcoin concerns.

use bollard::Docker;
use bollard::container::{
    Config as BollardConfig, CreateContainerOptions, KillContainerOptions, ListContainersOptions, LogOutput,
    LogsOptions, RemoveContainerOptions, StartContainerOptions, StopContainerOptions,
};
use bollard::errors::Error as BollardError;
use bollard::exec::{CreateExecOptions, StartExecResults};
use bollard::image::CreateImageOptions;
use bollard::models::{HostConfig, Mount as BollardMount, MountTypeEnum, PortBinding};
use bollard::volume::RemoveVolumeOptions;
use futures_util::StreamExt;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, info, warn};

#[derive(Debug, Error)]
pub enum ContainerError {
    #[error("docker connect error: {0}")]
    Connect(#[source] BollardError),
    #[error("image pull error: {0}")]
    Pull(#[source] BollardError),
    #[error("container create error: {0}")]
    Create(#[source] BollardError),
    #[error("container start error: {0}")]
    Start(#[source] BollardError),
    #[error("container stop error: {0}")]
    Stop(#[source] BollardError),
    #[error("container remove error: {0}")]
    Remove(#[source] BollardError),
    #[error("volume remove error: {0}")]
    RemoveVolume(#[source] BollardError),
    #[error("exec error: {0}")]
    Exec(#[source] BollardError),
    #[error("readiness probe failed: {0}")]
    Readiness(String),
    #[error("readiness probe timed out after {timeout:?}; last attempt: {last}")]
    ReadinessTimeout { timeout: Duration, last: String },
    #[error("logs error: {0}")]
    Logs(#[source] BollardError),
    #[error("invalid configuration: {0}")]
    Config(String),
}

/// Where a mount's data lives: a host bind path, or a named Docker volume (survives container removal,
/// reclaimed via [`ContainerManager::remove_volume`]).
#[derive(Debug, Clone)]
pub enum MountSource {
    Host(PathBuf),
    Volume(String),
}

#[derive(Debug, Clone)]
pub struct Mount {
    pub source: MountSource,
    pub container_path: PathBuf,
    pub read_only: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortProtocol {
    Tcp,
    Udp,
}

impl PortProtocol {
    fn as_str(self) -> &'static str {
        match self {
            PortProtocol::Tcp => "tcp",
            PortProtocol::Udp => "udp",
        }
    }
}

#[derive(Debug, Clone)]
pub struct PortMapping {
    pub container_port: u16,
    pub host_port: u16,
    pub protocol: PortProtocol,
}

/// Polls `command` inside the container every `interval` until exit 0 or `timeout`.
#[derive(Debug, Clone)]
pub struct ReadinessProbe {
    pub command: Vec<String>,
    pub interval: Duration,
    pub timeout: Duration,
}

impl ReadinessProbe {
    pub fn new(command: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            command: command.into_iter().map(Into::into).collect(),
            interval: Duration::from_millis(500),
            timeout: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ContainerSpec {
    /// Image with tag (e.g. `bitcoin/bitcoin:25.0`).
    pub image: String,
    pub name: String,
    /// Empty → image default.
    pub command: Vec<String>,
    pub environment: Vec<(String, String)>,
    pub mounts: Vec<Mount>,
    pub ports: Vec<PortMapping>,
    pub readiness: Option<ReadinessProbe>,
    /// e.g. `host`. `None` → default bridge.
    pub network_mode: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LogLine {
    pub stream: LogStream,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogStream {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone)]
pub struct ExecOutput {
    pub exit_code: i64,
    pub stdout: String,
    pub stderr: String,
}

/// Handle to a running container. Drop does NOT stop — call `stop` + `remove`.
pub struct Container {
    docker: Docker,
    pub identifier: String,
    pub name: String,
}

impl Container {
    /// Stop with timeout; container lingers in `docker ps -a` until `remove`.
    pub async fn stop(&self, timeout: Option<Duration>) -> Result<(), ContainerError> {
        let opts = timeout.map(|d| StopContainerOptions { t: d.as_secs() as i64 });
        self.docker.stop_container(&self.identifier, opts).await.map_err(ContainerError::Stop)?;
        info!(container = %self.name, "stopped");
        Ok(())
    }

    /// SIGKILL.
    pub async fn kill(&self) -> Result<(), ContainerError> {
        self.docker
            .kill_container(&self.identifier, Some(KillContainerOptions { signal: "SIGKILL" }))
            .await
            .map_err(ContainerError::Stop)?;
        info!(container = %self.name, "killed");
        Ok(())
    }

    /// Force-remove (even if running).
    pub async fn remove(self) -> Result<(), ContainerError> {
        self.docker
            .remove_container(
                &self.identifier,
                Some(RemoveContainerOptions { force: true, v: true, ..Default::default() }),
            )
            .await
            .map_err(ContainerError::Remove)?;
        info!(container = %self.name, "removed");
        Ok(())
    }

    /// `docker exec`, capturing stdout + stderr + exit code.
    pub async fn exec(&self, command: &[&str]) -> Result<ExecOutput, ContainerError> {
        let exec = self
            .docker
            .create_exec(
                &self.identifier,
                CreateExecOptions {
                    cmd: Some(command.iter().map(|s| s.to_string()).collect()),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    ..Default::default()
                },
            )
            .await
            .map_err(ContainerError::Exec)?;

        let mut stdout = String::new();
        let mut stderr = String::new();
        match self.docker.start_exec(&exec.id, None).await.map_err(ContainerError::Exec)? {
            StartExecResults::Attached { mut output, .. } => {
                while let Some(item) = output.next().await {
                    match item.map_err(ContainerError::Exec)? {
                        LogOutput::StdOut { message } => {
                            stdout.push_str(&String::from_utf8_lossy(&message));
                        }
                        LogOutput::StdErr { message } => {
                            stderr.push_str(&String::from_utf8_lossy(&message));
                        }
                        _ => {}
                    }
                }
            }
            StartExecResults::Detached => {}
        }

        let inspect = self.docker.inspect_exec(&exec.id).await.map_err(ContainerError::Exec)?;
        let exit_code = inspect.exit_code.unwrap_or(-1);

        Ok(ExecOutput { exit_code, stdout, stderr })
    }
}

/// Connects to Docker and launches containers per [`ContainerSpec`].
#[derive(Debug, Clone)]
pub struct ContainerManager {
    docker: Docker,
}

impl ContainerManager {
    /// Connect via local Docker socket.
    pub fn connect_local() -> Result<Self, ContainerError> {
        let docker = Docker::connect_with_local_defaults().map_err(ContainerError::Connect)?;
        Ok(Self { docker })
    }

    /// Best-effort cleanup after SIGINT / panic / partial startup. Errors logged, never propagated.
    pub async fn purge_by_name_prefix(&self, prefix: &str) {
        let mut filters = std::collections::HashMap::new();
        filters.insert("name".to_string(), vec![prefix.to_string()]);
        let opts = ListContainersOptions::<String> { all: true, filters, ..Default::default() };
        let containers = match self.docker.list_containers(Some(opts)).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "purge: list_containers failed");
                return;
            }
        };
        for c in containers {
            let identifier = match c.id {
                Some(s) => s,
                None => continue,
            };
            let name = c.names.as_ref().and_then(|v| v.first().cloned()).unwrap_or_else(|| identifier.clone());
            match self
                .docker
                .remove_container(
                    &identifier,
                    Some(RemoveContainerOptions { force: true, v: true, ..Default::default() }),
                )
                .await
            {
                Err(e) => {
                    warn!(error = %e, container = %name, "purge: remove_container failed");
                }
                _ => {
                    info!(container = %name, "purge: removed");
                }
            }
        }
    }

    /// Remove a named volume. `force` so a stale volume from a crashed run doesn't block re-creation. Named
    /// volumes survive container removal, so this is the explicit reclaim at decommission.
    pub async fn remove_volume(&self, name: &str) -> Result<(), ContainerError> {
        self.docker
            .remove_volume(name, Some(RemoveVolumeOptions { force: true }))
            .await
            .map_err(ContainerError::RemoveVolume)
    }

    /// Pull, create, start, await readiness.
    pub async fn launch(&self, spec: &ContainerSpec) -> Result<Container, ContainerError> {
        self.ensure_image(&spec.image).await?;

        let host_config = build_host_config(spec)?;
        let exposed_ports = exposed_ports_map(&spec.ports);

        let environment: Vec<String> = spec.environment.iter().map(|(k, v)| format!("{k}={v}")).collect();

        let command = if spec.command.is_empty() { None } else { Some(spec.command.clone()) };

        let create_options = CreateContainerOptions { name: spec.name.clone(), platform: None };

        let body = BollardConfig {
            image: Some(spec.image.clone()),
            cmd: command,
            env: if environment.is_empty() { None } else { Some(environment) },
            host_config: Some(host_config),
            exposed_ports,
            ..Default::default()
        };

        // Docker Desktop's bind-mount sync race: a freshly-`mkdir`'d host path may not yet be visible to the Linux VM.
        // 500ms pause does it.
        let created = match self.docker.create_container(Some(create_options.clone()), body.clone()).await {
            Ok(c) => c,
            Err(e) if format!("{e}").contains("bind source path does not exist") => {
                warn!(
                    container = %spec.name,
                    "bind source not yet visible to Docker VM; retrying after 500ms"
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
                self.docker.create_container(Some(create_options), body).await.map_err(ContainerError::Create)?
            }
            Err(e) => return Err(ContainerError::Create(e)),
        };

        debug!(container = %spec.name, id = %created.id, "created");

        // Transactional from here: any start/readiness failure removes the container, so a failed launch never leaks
        // one. Named volumes stay the caller's to reclaim (`v: true` drops only anonymous volumes).
        let container = Container { docker: self.docker.clone(), identifier: created.id, name: spec.name.clone() };

        // Empty-body errors here are almost always Docker's plain-text "port already allocated" failing to parse as
        // bollard's JSON envelope. Structural fix lives in `PortAllocator::next_free`; this is the residual safety net
        // for transient hiccups. Short budget — a persistent failure means the port really is wedged and retrying the
        // same container ID won't recover.
        let mut start_attempts = 0u32;
        loop {
            match self.docker.start_container(&container.identifier, None::<StartContainerOptions<String>>).await {
                Ok(()) => break,
                Err(e) if start_attempts < 4 && format!("{e}").contains("expected value at line 1 column 1") => {
                    let backoff_ms = 200u64 << start_attempts;
                    start_attempts += 1;
                    warn!(
                        container = %spec.name,
                        attempt = start_attempts,
                        backoff_ms,
                        "Docker daemon returned empty body on container start; backing off"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                }
                Err(e) => {
                    let _ = self
                        .docker
                        .remove_container(
                            &container.identifier,
                            Some(RemoveContainerOptions { force: true, v: true, ..Default::default() }),
                        )
                        .await;
                    return Err(ContainerError::Start(e));
                }
            }
        }

        info!(container = %spec.name, id = %container.identifier, "started");

        if let Some(probe) = &spec.readiness
            && let Err(e) = run_readiness_probe(&container, probe).await
        {
            if let Err(re) = container.remove().await {
                warn!(container = %spec.name, error = %re, "cleanup: remove after readiness failure failed");
            }
            return Err(e);
        }

        Ok(container)
    }

    async fn ensure_image(&self, image: &str) -> Result<(), ContainerError> {
        if self.docker.inspect_image(image).await.is_ok() {
            debug!(image, "image already present");
            return Ok(());
        }
        info!(image, "pulling image");
        let mut stream = self.docker.create_image(
            Some(CreateImageOptions { from_image: image.to_string(), ..Default::default() }),
            None,
            None,
        );
        while let Some(item) = stream.next().await {
            match item {
                Ok(_) => {}
                Err(e) => return Err(ContainerError::Pull(e)),
            }
        }
        Ok(())
    }
}

fn build_host_config(spec: &ContainerSpec) -> Result<HostConfig, ContainerError> {
    let mounts: Vec<BollardMount> = spec
        .mounts
        .iter()
        .map(|m| {
            let (typ, source) = match &m.source {
                MountSource::Host(p) => (MountTypeEnum::BIND, p.to_string_lossy().into_owned()),
                MountSource::Volume(name) => (MountTypeEnum::VOLUME, name.clone()),
            };
            BollardMount {
                target: Some(m.container_path.to_string_lossy().into_owned()),
                source: Some(source),
                typ: Some(typ),
                read_only: Some(m.read_only),
                ..Default::default()
            }
        })
        .collect();

    let port_bindings = port_bindings_map(&spec.ports);

    Ok(HostConfig {
        mounts: if mounts.is_empty() { None } else { Some(mounts) },
        port_bindings: if port_bindings.is_empty() { None } else { Some(port_bindings) },
        network_mode: spec.network_mode.clone(),
        ..Default::default()
    })
}

fn exposed_ports_map(ports: &[PortMapping]) -> Option<HashMap<String, HashMap<(), ()>>> {
    if ports.is_empty() {
        return None;
    }
    let m: HashMap<String, HashMap<(), ()>> =
        ports.iter().map(|p| (format!("{}/{}", p.container_port, p.protocol.as_str()), HashMap::new())).collect();
    Some(m)
}

fn port_bindings_map(ports: &[PortMapping]) -> HashMap<String, Option<Vec<PortBinding>>> {
    ports
        .iter()
        .map(|p| {
            (
                format!("{}/{}", p.container_port, p.protocol.as_str()),
                Some(vec![PortBinding { host_ip: Some("0.0.0.0".into()), host_port: Some(p.host_port.to_string()) }]),
            )
        })
        .collect()
}

async fn run_readiness_probe(container: &Container, probe: &ReadinessProbe) -> Result<(), ContainerError> {
    let started = std::time::Instant::now();
    // Keep the last failure so a timeout reports the real cause, not just the elapsed time.
    let mut last = String::from("no probe attempt completed");
    loop {
        if started.elapsed() > probe.timeout {
            // Capture the daemon's own output before the caller removes the container — the probe's "connection
            // refused" says nothing about *why* it never came up (e.g. stuck syncing or waiting on bitcoind).
            let tail = tail_container_logs(container, 40).await;
            let last = format!("{last}\n  --- {} last output ---\n{tail}", container.name);
            return Err(ContainerError::ReadinessTimeout { timeout: probe.timeout, last });
        }
        let command: Vec<&str> = probe.command.iter().map(String::as_str).collect();
        match container.exec(&command).await {
            Ok(out) if out.exit_code == 0 => {
                debug!(container = %container.name, "ready");
                return Ok(());
            }
            Ok(out) => {
                let stderr = out.stderr.trim();
                last = if stderr.is_empty() {
                    format!("probe exit {}", out.exit_code)
                } else {
                    format!("probe exit {}: {stderr}", out.exit_code)
                };
                debug!(container = %container.name, exit = out.exit_code, "not yet ready");
            }
            Err(e) => {
                // Container exited (409): fail fast with its captured output. See SPEC §10.3.
                if matches!(&e, ContainerError::Exec(BollardError::DockerResponseServerError { status_code, .. }) if *status_code == 409)
                {
                    let tail = tail_container_logs(container, 20).await;
                    return Err(ContainerError::Readiness(format!(
                        "{} exited during bring-up; last output:\n{tail}",
                        container.name
                    )));
                }
                last = format!("{e}");
                warn!(container = %container.name, error = %e, "readiness probe error");
            }
        }
        tokio::time::sleep(probe.interval).await;
    }
}

/// Best-effort tail of a container's buffered stdout/stderr (readable post-exit; no host log file).
async fn tail_container_logs(container: &Container, max_lines: usize) -> String {
    let stream = match follow_logs(container, false).await {
        Ok(s) => s,
        Err(e) => return format!("(could not read container logs: {e})"),
    };
    let chunks: Vec<String> = stream.filter_map(|r| async move { r.ok().map(|l| l.text) }).collect().await;
    let joined = chunks.concat();
    let tail: Vec<&str> = joined.lines().rev().take(max_lines).collect();
    if tail.is_empty() { "(no container output)".into() } else { tail.into_iter().rev().collect::<Vec<_>>().join("\n") }
}

pub async fn follow_logs(
    container: &Container,
    follow: bool,
) -> Result<impl futures_util::Stream<Item = Result<LogLine, ContainerError>> + 'static + use<>, ContainerError> {
    let stream = container.docker.logs::<String>(
        &container.identifier,
        Some(LogsOptions { follow, stdout: true, stderr: true, ..Default::default() }),
    );
    Ok(stream.map(|item| {
        item.map_err(ContainerError::Logs).map(|chunk| match chunk {
            LogOutput::StdOut { message } => {
                LogLine { stream: LogStream::Stdout, text: String::from_utf8_lossy(&message).into_owned() }
            }
            LogOutput::StdErr { message } => {
                LogLine { stream: LogStream::Stderr, text: String::from_utf8_lossy(&message).into_owned() }
            }
            LogOutput::StdIn { message } | LogOutput::Console { message } => {
                LogLine { stream: LogStream::Stdout, text: String::from_utf8_lossy(&message).into_owned() }
            }
        })
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_probe_default_intervals() {
        let p = ReadinessProbe::new(["echo", "ready"]);
        assert_eq!(p.command, vec!["echo".to_string(), "ready".to_string()]);
        assert_eq!(p.interval, Duration::from_millis(500));
        assert_eq!(p.timeout, Duration::from_secs(60));
    }

    #[test]
    fn exposed_ports_map_empty_returns_none() {
        // bollard expects `None`, not `Some({})`, when no ports are exposed — pinning this keeps us from accidentally
        // sending an empty `ExposedPorts` map that some daemon versions treat as a default-overriding signal.
        assert!(exposed_ports_map(&[]).is_none());
    }

    #[test]
    fn exposed_ports_map_distinct_protocols_keep_separate_keys() {
        // Same numeric port on TCP and UDP must produce two distinct entries.
        let ports = vec![
            PortMapping { container_port: 5000, host_port: 15000, protocol: PortProtocol::Tcp },
            PortMapping { container_port: 5000, host_port: 15000, protocol: PortProtocol::Udp },
        ];
        let m = exposed_ports_map(&ports).unwrap();
        assert_eq!(m.len(), 2);
        assert!(m.contains_key("5000/tcp"));
        assert!(m.contains_key("5000/udp"));
    }

    #[test]
    fn port_bindings_map_emits_one_binding_per_port() {
        let ports = vec![
            PortMapping { container_port: 8080, host_port: 18080, protocol: PortProtocol::Tcp },
            PortMapping { container_port: 9090, host_port: 19090, protocol: PortProtocol::Tcp },
        ];
        let m = port_bindings_map(&ports);
        assert_eq!(m.len(), 2);
        let b1 = m.get("8080/tcp").unwrap().as_ref().unwrap();
        assert_eq!(b1.len(), 1);
        assert_eq!(b1[0].host_port.as_deref(), Some("18080"));
        assert_eq!(b1[0].host_ip.as_deref(), Some("0.0.0.0"));
    }

    #[test]
    fn readiness_probe_timeout_error_carries_duration() {
        // The ContainerError::ReadinessTimeout variant carries the configured timeout and the last failure
        // detail so operators can see what was exceeded and why. Confirm Display surfaces both.
        let err = ContainerError::ReadinessTimeout {
            timeout: Duration::from_secs(45),
            last: "exec error: too many open files".into(),
        };
        let s = format!("{err}");
        assert!(s.contains("45"), "ReadinessTimeout display must mention the duration; got `{s}`");
        assert!(s.contains("too many open files"), "ReadinessTimeout display must mention the last attempt; got `{s}`");
    }
}
