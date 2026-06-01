//! Top-level engine. Entry point: [`Engine::run`].
//!
//! Lifecycle: load YAML + graphml → raise `RLIMIT_NOFILE` → spawn state + writer → `bring_up` → run schedule
//! (race against `max_duration`) → `tear_down` → close writer. See `docs/SPEC.md` §10.2 for the phase contract.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use maestro_backend::SettlementBackend;
use maestro_container::ContainerManager;
use maestro_experiment::{Experiment, SeedRegistry};
use maestro_types::Network;
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::actions::lifecycle::FactoryHandle;
use crate::actions::{ActionContext, dispatch as dispatch_action};
use crate::backends::BackendRegistry;
use crate::scheduler::{ActionHandler, Schedule};
use crate::startup::{StartupError, bring_up};
use crate::state::{EngineState, ReconcileRequest, StateConfig};
use crate::teardown::tear_down;
use crate::writers::event_writer::EventWriter;
use maestro_backend::AliasMap;

/// What the experiment YAML can't carry: paths, runtime caps, factory hooks.
pub struct EngineConfig {
    pub experiment_path: PathBuf,
    /// Hard cap on wall-clock. `None` = no cap.
    pub max_duration: Option<Duration>,
    /// `None` for tests/dry-run. Currently only reaches ActionContext; lifecycle uses the factory.
    pub container: Option<Arc<ContainerManager>>,
    /// Already started.
    pub settlement: Arc<dyn SettlementBackend>,
    pub factory: FactoryHandle,
    /// `alias -> host:port` for inter-container peer connect during bring-up.
    pub peer_address: Arc<dyn Fn(&str) -> String + Send + Sync>,
    /// Confirmations after channel open. Default 6.
    pub confirmation_blocks: u32,
    /// `None` → `<output.root>/<experiment.name>/<iso8601>/events.jsonl`.
    pub events_path_override: Option<PathBuf>,
    pub state: StateConfig,
    /// Funding per channel-source: `max(total_capacity * mult, floor)`. Defaults in [`crate::funding`].
    pub fund_multiplier: f64,
    pub fund_floor: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("loading experiment {path:?}: {source}")]
    LoadExperiment {
        path: PathBuf,
        #[source]
        source: maestro_experiment::LoadError,
    },
    #[error("loading topology {path:?}: {source}")]
    LoadTopology {
        path: PathBuf,
        #[source]
        source: maestro_graph::LoadError,
    },
    #[error("opening events.jsonl: {0}")]
    Output(#[from] crate::writers::event_writer::EventWriterError),
    #[error("compiling schedule: {0}")]
    Schedule(#[from] crate::scheduler::ScheduleError),
    #[error("bring-up: {0}")]
    Startup(#[from] StartupError),
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub events_jsonl: PathBuf,
    pub lines_written: u64,
    pub task_finishes: Vec<crate::scheduler::TaskFinish>,
    pub timed_out: bool,
}

/// Resolve `topology.source` from an experiment YAML to an on-disk path. Order:
/// 1. Absolute: use verbatim.
/// 2. Relative to the experiment YAML's parent dir (canonical co-location).
/// 3. Fallback to `topologies/<source>` relative to CWD (so split layouts work without `..` paths).
/// 4. Otherwise return form (2) so the loader's "not found" error names the most likely intent.
pub fn resolve_topology_path(experiment_path: &Path, source: &Path) -> PathBuf {
    if source.is_absolute() {
        return source.to_path_buf();
    }
    let parent_relative = experiment_path.parent().unwrap_or_else(|| Path::new(".")).join(source);
    if parent_relative.exists() {
        return parent_relative;
    }
    let in_topologies = Path::new("topologies").join(source);
    if in_topologies.exists() {
        return in_topologies;
    }
    parent_relative
}

/// Loaded artifacts; work happens in `run()`.
pub struct Engine {
    pub experiment: Experiment,
    pub topology: Network,
    pub config: EngineConfig,
}

impl Engine {
    pub fn load(config: EngineConfig) -> Result<Self, EngineError> {
        let experiment = Experiment::from_file(&config.experiment_path)
            .map_err(|source| EngineError::LoadExperiment { path: config.experiment_path.clone(), source })?;
        let topology_path = resolve_topology_path(&config.experiment_path, &experiment.topology.source);
        let topology = maestro_graph::load_file(&topology_path)
            .map_err(|source| EngineError::LoadTopology { path: topology_path, source })?;
        Ok(Self { experiment, topology, config })
    }

    /// Where `events.jsonl` lands. Either the override or `<output_root>/<exp_name>/<utc-ts>/events.jsonl`. Also
    /// creates the parent dir; failure is logged, not fatal (the writer-open call below surfaces it).
    fn resolve_events_path(&self) -> PathBuf {
        let path = self.config.events_path_override.clone().unwrap_or_else(|| {
            let ts = chrono::Utc::now().format("%Y-%m-%dT%H-%M-%SZ").to_string();
            self.experiment.output.root.join(&self.experiment.name).join(ts).join("events.jsonl")
        });
        if let Some(parent) = path.parent()
            && let Err(e) = std::fs::create_dir_all(parent)
        {
            warn!(error = %e, ?parent, "could not create output dir; writer will fail");
        }
        path
    }

    pub async fn run(self) -> Result<RunSummary, EngineError> {
        raise_fd_limit();

        let events_path = self.resolve_events_path();
        let aliases = AliasMap::new();
        let driver = EngineState::spawn_with_network(self.topology.clone(), aliases.clone(), self.config.state.clone());
        let writer = EventWriter::open(&events_path).await?;
        let snapshot_writer = open_snapshot_writer(&events_path);

        spawn_writer_pump(driver.state.subscribe(), writer.sender(), aliases.clone(), driver.state.network_arc());

        let backends = BackendRegistry::new();
        let events_sender = driver.state.events_sender();

        // Anchor the timeline: first event in events.jsonl marks engine ready.
        let _ = events_sender.send(maestro_types::NetworkEvent::ExperimentStarted {
            observer: "engine".into(),
            name: self.experiment.name.clone(),
            seed: self.experiment.seed,
        });

        let peer_address_fn = self.config.peer_address.clone();
        let forwarder_handles = match bring_up(
            &self.topology,
            self.config.factory.clone(),
            backends.clone(),
            aliases.clone(),
            self.config.settlement.clone(),
            events_sender.clone(),
            move |alias| (peer_address_fn)(alias),
            self.config.confirmation_blocks,
            crate::startup::FundingParams { multiplier: self.config.fund_multiplier, floor: self.config.fund_floor },
        )
        .await
        {
            Ok(h) => h,
            Err(e) => {
                // Tear down partially-provisioned containers so the user doesn't have to `docker rm -f` to retry.
                warn!(error = %e, "bring-up failed; tearing down provisioned nodes");
                tear_down(self.config.factory.clone(), backends.clone()).await;
                // Parallel bring-up edge: an in-flight `factory.provision` future cancelled when a sibling failed may
                // have started a container that the factory's internal handle map never recorded, so `tear_down`
                // skips it. Sweep by name prefix as a backstop. No-op when no ContainerManager (test/dry-run).
                if let Some(cm) = &self.config.container {
                    cm.purge_by_name_prefix(crate::host::net::CONTAINER_NAME_PREFIX).await;
                }
                return Err(e.into());
            }
        };

        // Bring-up succeeded: anchor the experiment-phase boundary. `topology.channels` carries two directional
        // records per Lightning channel; the event reports the Lightning-channel count.
        let _ = events_sender.send(maestro_types::NetworkEvent::BringUpComplete {
            observer: "engine".into(),
            nodes: self.topology.nodes.len() as u32,
            channels: (self.topology.channels.len() / 2) as u32,
        });

        let reconcile_handle = spawn_reconcile_consumer(backends.clone(), driver.reconcile_receiver);

        let seeds = SeedRegistry::new(self.experiment.seed);
        let schedule = Schedule::compile(self.experiment.run.tasks.clone())?;
        let master_token = schedule.master_token();

        // Base context shared across all tasks; the handler clones it per call and stamps `task_path`.
        let base_ctx = ActionContext {
            state: driver.state.clone(),
            aliases: aliases.clone(),
            backends: backends.clone(),
            settlement: self.config.settlement.clone(),
            container: self.config.container.clone(),
            seeds,
            task_path: String::new(),
            events_sender: events_sender.clone(),
            factory: Some(self.config.factory.clone()),
            funding: crate::funding::FundingParams {
                multiplier: self.config.fund_multiplier,
                floor: self.config.fund_floor,
            },
            snapshot_writer: snapshot_writer.clone(),
        };
        let handler: ActionHandler = {
            let base_ctx = base_ctx.clone();
            Arc::new(move |name, action, cancel| {
                let mut ctx = base_ctx.clone();
                ctx.task_path = format!("run.tasks.{name}");
                Box::pin(dispatch_action(ctx, action, cancel))
            })
        };

        let handle = schedule.run(handler, Some(events_sender.clone()));
        let (task_finishes, timed_out) = race_schedule_against_timeout(handle, self.config.max_duration).await;

        // Anchor the experiment-end boundary before teardown side effects pollute the timeline.
        let _ = events_sender.send(maestro_types::NetworkEvent::ExperimentStopped {
            observer: "engine".into(),
            reason: if timed_out { "max_duration".into() } else { "completed".into() },
        });

        tear_down(self.config.factory.clone(), backends.clone()).await;

        // Beliefs are computed now, post-teardown: daemons are gone, so the snapshot's deferred per-edge expansion
        // runs with full RAM and no contention, streaming one observer at a time. See SPEC §12.2.
        if let Some(writer) = &snapshot_writer {
            crate::beliefs::compute_pending(writer, &aliases).await;
        }

        // Drop driver.state to close the reconcile rx.
        drop(driver.state);
        reconcile_handle.abort();
        // Drop master last so its cancellation doesn't fire post-teardown.
        drop(master_token);

        // CRITICAL ORDERING: close the broadcast BEFORE awaiting the writer.
        // The pump exits only when the broadcast closes, which needs every
        // Sender clone dropped:
        //  - local `events_sender`
        //  - `base_ctx.events_sender` (held by the handler closure)
        //  - per-backend forwarder tasks (LND keeps its Arc'd backend
        //    stream alive forever — abort them to drop their `tx`)
        //  - per-handler captures (already gone; tasks were joined)
        for h in forwarder_handles {
            h.abort();
        }
        drop(events_sender);
        drop(base_ctx);

        // Pump now sees RecvError::Closed, drops writer_sender, writer drains.
        let result = writer.close().await;
        Ok(RunSummary { events_jsonl: result.path, lines_written: result.lines_written, task_finishes, timed_out })
    }
}

/// SnapshotWriter writes `<run-dir>/<task>.json`. Anchor `t0` to "now" so file timestamps align with `events.jsonl`,
/// which is opened at the same moment. `None` when no run-dir is available or initialization fails — the `snapshot`
/// action then just skips writing.
fn open_snapshot_writer(events_path: &std::path::Path) -> Option<Arc<crate::writers::snapshot_writer::SnapshotWriter>> {
    let run_dir = events_path.parent()?;
    match crate::writers::snapshot_writer::SnapshotWriter::new(run_dir, std::time::Instant::now()) {
        Ok(w) => Some(Arc::new(w)),
        Err(e) => {
            warn!(error = %e, ?run_dir, "could not initialize SnapshotWriter; snapshot action will skip writing");
            None
        }
    }
}

/// Pump: broadcast → translate → writer. Translation swaps daemon channel_ids for the user aliases bound at open
/// time, drops the redundant daemon-emitted `ChannelOpened`, and fans `ChannelClosed` out per directional alias —
/// the same shape the state task applies to `Network`, so events.jsonl mirrors state mutations. Lagged → log and
/// keep going (we drop events but stay alive). Closed → exit so the writer can drain.
fn spawn_writer_pump(
    mut subscription: broadcast::Receiver<maestro_types::NetworkEvent>,
    writer_sender: tokio::sync::mpsc::Sender<maestro_types::NetworkEvent>,
    aliases: AliasMap,
    network: Arc<tokio::sync::RwLock<Network>>,
) {
    tokio::spawn(async move {
        loop {
            match subscription.recv().await {
                Ok(ev) => {
                    let translated = {
                        let g = network.read().await;
                        crate::state::translate(&ev, &aliases, &g)
                    };
                    for out in translated {
                        if writer_sender.send(out).await.is_err() {
                            return;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(skipped = n, "output writer lagged");
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => return,
            }
        }
    });
}

/// Listens for `ReconcileRequest`s from the state task. Currently only `LaggedBroadcast` (engine path) which calls
/// `reconcile()` on every backend.
fn spawn_reconcile_consumer(
    backends: BackendRegistry,
    mut receiver: tokio::sync::mpsc::Receiver<ReconcileRequest>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(req) = receiver.recv().await {
            match req {
                ReconcileRequest::LaggedBroadcast => {
                    info!("engine: reconciling all backends after broadcast lag");
                    for alias in backends.aliases() {
                        if let Some(b) = backends.get(&alias)
                            && let Err(e) = b.reconcile().await
                        {
                            warn!(error = %e, %alias, "reconcile failed");
                        }
                    }
                }
            }
        }
    })
}

/// Wait for the schedule to finish, optionally bounded by `max_duration`. Returns `(finishes, timed_out)`. Timer
/// abort vs join is sequenced so the bool reliably reports the winner.
async fn race_schedule_against_timeout(
    handle: crate::scheduler::ScheduleHandle,
    max_duration: Option<Duration>,
) -> (Vec<crate::scheduler::TaskFinish>, bool) {
    let Some(max) = max_duration else {
        return (handle.join().await, false);
    };
    let cancel_handle = handle.master_token();
    let timer = tokio::spawn(async move {
        tokio::time::sleep(max).await;
        info!(?max, "engine: max_duration reached; cancelling");
        cancel_handle.cancel();
        true
    });
    let finishes = handle.join().await;
    let timed_out = if timer.is_finished() {
        timer.await.unwrap_or(false)
    } else {
        timer.abort();
        false
    };
    (finishes, timed_out)
}

/// Raise `RLIMIT_NOFILE` so a large run doesn't exhaust fds mid-bring-up. Best-effort. See SPEC §10.2.
fn raise_fd_limit() {
    use nix::sys::resource::{Resource, getrlimit, setrlimit};
    const DESIRED: u64 = 1_048_576;
    let (_soft, hard) = match getrlimit(Resource::RLIMIT_NOFILE) {
        Ok(limits) => limits,
        Err(e) => {
            warn!(error = %e, "getrlimit failed; not raising fd limit");
            return;
        }
    };
    // Raising the hard cap needs CAP_SYS_RESOURCE (root); fall back to soft-up-to-hard otherwise.
    let want = DESIRED.max(hard);
    if setrlimit(Resource::RLIMIT_NOFILE, want, want).is_ok() {
        info!(soft = want, hard = want, "RLIMIT_NOFILE raised");
        return;
    }
    let soft = DESIRED.min(hard);
    match setrlimit(Resource::RLIMIT_NOFILE, soft, hard) {
        Ok(()) => {
            info!(soft, hard, "RLIMIT_NOFILE soft limit raised to hard cap");
            if hard < DESIRED {
                warn!(
                    hard,
                    approx_node_ceiling = hard / 3,
                    "raise the hard fd cap for larger experiments (see SPEC §10.2)"
                );
            }
        }
        Err(e) => warn!(error = %e, soft, hard, "could not raise RLIMIT_NOFILE"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raise_fd_limit_does_not_panic() {
        raise_fd_limit();
    }

    #[test]
    fn engine_error_display() {
        let e = EngineError::Output(crate::writers::event_writer::EventWriterError::Open {
            path: PathBuf::from("/nope"),
            source: std::io::Error::new(std::io::ErrorKind::PermissionDenied, "x"),
        });
        assert!(e.to_string().contains("events.jsonl"));
    }
}
