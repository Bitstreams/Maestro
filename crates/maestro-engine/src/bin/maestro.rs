//! `maestro` CLI binary.
//!
//! Subcommands:
//!   - `conduct` — parse an experiment YAML, bring up Docker-based settlement (bitcoind regtest) and node factories
//!     (CLN, LND), and hand control to the engine. `--dry-run` validates the experiment + topology without launching.
//!   - `reprise` — finish belief snapshots a crashed run left unarchived: offline, no Docker. See SPEC §12.2.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use maestro_backend::SettlementBackend;
use maestro_container::ContainerManager;
use maestro_engine::actions::lifecycle::NodeFactory;
use maestro_engine::host::bitcoind::BitcoindContainer;
use maestro_engine::host::cln_factory::ClnFactory;
use maestro_engine::host::lnd_factory::LndFactory;
use maestro_engine::host::net::{CONTAINER_NAME_PREFIX, HostConfig};
use maestro_engine::host::router::FactoryRouter;
use maestro_engine::{Engine, EngineConfig, StateConfig, resolve_topology_path};
use maestro_experiment::deserialize_duration;
use tracing::info;

/// Version derived from the commit history + git commit, stamped by build.rs, e.g. `0.8.0 (a1b2c3d-dirty)`.
const VERSION: &str = env!("MAESTRO_VERSION");

#[derive(Parser, Debug)]
#[command(name = "maestro", version = VERSION, about = "Maestro — payment-channel-network experiment orchestrator")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Bring up the network and run an experiment.
    Conduct(ConductArgs),
    /// Finish belief snapshots a crashed run left unarchived (offline; no Docker). See SPEC §12.2.
    Reprise(RepriseArgs),
}

#[derive(Args, Debug)]
struct ConductArgs {
    /// Path to the experiment YAML file.
    experiment: PathBuf,

    /// Maximum total run wall-clock duration. Cancels everything when reached. Examples: 30s, 5m, 1h.
    #[arg(long)]
    max_duration: Option<String>,

    /// Override the experiment's output root.
    #[arg(long)]
    output_root: Option<PathBuf>,

    /// Number of confirmation blocks to mine after channel opens. Default: 6.
    #[arg(long, default_value_t = 6)]
    confirmation_blocks: u32,

    /// Multiplier applied to a node's total channel-source capacity when computing initial funding (per node) at
    /// bring-up. Also applied by the runtime `OpenChannel` auto-fund path.
    #[arg(long, default_value_t = maestro_engine::funding::DEFAULT_MULTIPLIER)]
    fund_multiplier: f64,

    /// Minimum per-node funding amount in millisatoshi. Floor for nodes whose scaled total capacity is too small to
    /// cover reserves + on-chain fees.
    #[arg(long, default_value_t = maestro_engine::funding::DEFAULT_FLOOR)]
    fund_floor: u64,

    /// Per-run working directory for container volumes (CLN data dir, LND data dir, etc.). If omitted, uses a tempdir
    /// under `/tmp/maestro-<seconds>`.
    #[arg(long)]
    work_root: Option<PathBuf>,

    /// Override the bitcoind image. Default `bitcoin/bitcoin:27.0`.
    #[arg(long)]
    bitcoind_image: Option<String>,
    /// Override the CLN image. Default `elementsproject/lightningd:v25.05`.
    #[arg(long)]
    cln_image: Option<String>,
    /// Override the LND image. Default `lightninglabs/lnd:v0.20.1-beta`.
    #[arg(long)]
    lnd_image: Option<String>,

    /// Validate the experiment and topology, but do not run.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args, Debug)]
struct RepriseArgs {
    /// Run directory to finish — the one holding `events.jsonl` and the snapshot `<task>/` directories.
    run_dir: PathBuf,
}

/// Bare experiment names resolve under `experiments/` so users can pass a bare `foo.yaml` from the repo root.
/// Explicit relative paths (existing as-given) and absolute paths are left untouched. If neither location exists,
/// returns the input verbatim so the loader can surface the original "not found" error.
fn resolve_experiment_path(path: &Path) -> PathBuf {
    if path.is_absolute() || path.exists() {
        return path.to_path_buf();
    }
    let in_experiments = Path::new("experiments").join(path);
    if in_experiments.exists() {
        return in_experiments;
    }
    path.to_path_buf()
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("could not create tokio runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    runtime.block_on(async move {
        match cli.command {
            Command::Conduct(args) => conduct(args).await,
            Command::Reprise(args) => reprise(args).await,
        }
    })
}

/// Install a tracing subscriber that fans out to stdout and `maestro.log` in the per-run dir. Returns the dir so the
/// caller can stamp the events.jsonl path against the same timestamp. File writes block the runtime through a
/// `Mutex<File>`; INFO-level volume is low enough that this hasn't been an issue.
fn init_run_logging(experiment: &maestro_experiment::Experiment, output_root_override: Option<&PathBuf>) -> PathBuf {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    use tracing_subscriber::{EnvFilter, fmt};

    let root = output_root_override.cloned().unwrap_or_else(|| experiment.output.root.clone());
    let ts = chrono::Utc::now().format("%Y-%m-%dT%H-%M-%SZ").to_string();
    let run_dir = root.join(&experiment.name).join(ts);
    if let Err(e) = std::fs::create_dir_all(&run_dir) {
        eprintln!("could not create run dir {}: {e}", run_dir.display());
    }

    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let log_path = run_dir.join("maestro.log");
    let registry = tracing_subscriber::registry().with(env_filter).with(fmt::layer());
    match std::fs::File::create(&log_path) {
        Ok(file) => {
            registry.with(fmt::layer().with_ansi(false).with_writer(std::sync::Mutex::new(file))).init();
        }
        Err(e) => {
            eprintln!("could not open log file {}: {e}; logs will go to stdout only", log_path.display());
            registry.init();
        }
    }
    run_dir
}

fn run_dry(args: &ConductArgs) -> ExitCode {
    let experiment = match maestro_experiment::Experiment::from_file(args.experiment.clone()) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("load experiment failed: {e}");
            return ExitCode::FAILURE;
        }
    };
    let topology_path = resolve_topology_path(&args.experiment, &experiment.topology.source);
    let topology = match maestro_graph::load_file(&topology_path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("load topology failed ({}): {e}", topology_path.display());
            return ExitCode::FAILURE;
        }
    };
    println!(
        "experiment {:?} valid; topology has {} nodes, {} channels; {} tasks scheduled",
        experiment.name,
        topology.nodes.len(),
        topology.channels.len() / 2,
        experiment.run.tasks.len(),
    );
    ExitCode::SUCCESS
}

async fn conduct(mut args: ConductArgs) -> ExitCode {
    args.experiment = resolve_experiment_path(&args.experiment);

    let max_duration = match args.max_duration.as_ref() {
        None => None,
        Some(s) => match parse_duration(s) {
            Ok(d) => Some(d),
            Err(e) => {
                eprintln!("invalid --max-duration {s:?}: {e}");
                return ExitCode::FAILURE;
            }
        },
    };

    if args.dry_run {
        return run_dry(&args);
    }

    // 0. Load the experiment YAML once up front so we can stamp the run dir against the experiment name and a single
    //    timestamp; the engine reloads it inside `Engine::load`. Tracing is initialized AFTER this so its file appender
    //    points into the same per-run dir as `events.jsonl`.
    let experiment = match maestro_experiment::Experiment::from_file(&args.experiment) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("load experiment failed: {e}");
            return ExitCode::FAILURE;
        }
    };
    let run_dir = init_run_logging(&experiment, args.output_root.as_ref());
    info!(version = VERSION, "maestro starting");
    println!("run dir: {}", run_dir.display());

    // 1. Connect to Docker.
    let cm = match ContainerManager::connect_local() {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("could not connect to docker: {e}");
            return ExitCode::FAILURE;
        }
    };

    // 2. Build host configuration with CLI overrides.
    let mut host_config = HostConfig::default();
    if let Some(img) = args.bitcoind_image.clone() {
        host_config.bitcoind_image = img;
    }
    if let Some(img) = args.cln_image.clone() {
        host_config.cln_image = img;
    }
    if let Some(img) = args.lnd_image.clone() {
        host_config.lnd_image = img;
    }

    // 3. Working directory.
    let work_root = args.work_root.clone().unwrap_or_else(|| {
        std::env::temp_dir().join(format!(
            "{CONTAINER_NAME_PREFIX}{}",
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
        ))
    });
    if let Err(e) = tokio::fs::create_dir_all(&work_root).await {
        eprintln!("could not create work_root {}: {e}", work_root.display());
        return ExitCode::FAILURE;
    }

    // 4. Launch bitcoind.
    println!("launching bitcoind ({})...", host_config.bitcoind_image);
    let (bitcoind, bitcoind_container) = match maestro_engine::host::bitcoind::launch(&cm, &host_config, 0).await {
        Ok(pair) => pair,
        Err(e) => {
            eprintln!("bitcoind launch failed: {e}");
            return ExitCode::FAILURE;
        }
    };
    let settlement: Arc<dyn SettlementBackend> = bitcoind;

    // 5. Build CLN and LND factories. Concrete Arcs are also kept locally for `peer_address`, which calls the
    //    impl-specific `p2p_port_for` not on the `NodeFactory` trait.
    let cln_factory = Arc::new(ClnFactory::new(cm.clone(), host_config.clone(), work_root.join("cln")));
    let lnd_factory = Arc::new(LndFactory::new(cm.clone(), host_config.clone(), work_root.join("lnd")));
    let cln_for_peer = cln_factory.clone();
    let lnd_for_peer = lnd_factory.clone();
    let factory: Arc<dyn NodeFactory> = Arc::new(FactoryRouter::new(HashMap::from([
        (maestro_types::Implementation::Cln, cln_factory as Arc<dyn NodeFactory>),
        (maestro_types::Implementation::Lnd, lnd_factory as Arc<dyn NodeFactory>),
    ])));

    // 6. Run the engine.
    let config = EngineConfig {
        experiment_path: args.experiment.clone(),
        max_duration,
        container: Some(cm.clone()),
        settlement,
        factory,
        // alias → `host:port` for the local daemon to dial. Host network ⇒ 127.0.0.1; port is the alias's allocated p2p
        // port. Ask both factories — the matching impl returns Some. Unprovisioned alias gets a clearly-marked sentinel
        // string.
        peer_address: Arc::new(move |alias: &str| {
            if let Some(p) = cln_for_peer.p2p_port_for(alias) {
                return format!("127.0.0.1:{p}");
            }
            if let Some(p) = lnd_for_peer.p2p_port_for(alias) {
                return format!("127.0.0.1:{p}");
            }
            // Surfaces as a parse error inside connect_peer — loudest failure mode short of panicking on bad topology.
            format!("127.0.0.1:0 (UNRESOLVED alias {alias})")
        }),
        confirmation_blocks: args.confirmation_blocks,
        events_path_override: Some(run_dir.join("events.jsonl")),
        state: StateConfig::default(),
        fund_multiplier: args.fund_multiplier,
        fund_floor: args.fund_floor,
    };

    let engine = match Engine::load(config) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("load failed: {e}");
            shutdown(&bitcoind_container).await;
            return ExitCode::FAILURE;
        }
    };

    // Race engine vs SIGINT. The per-alias teardown only sees aliases still in the BackendRegistry, so anything
    // that drained the registry without also removing its container (e.g. `mode: crash`, partial-failure paths)
    // would leak. We always sweep `maestro-*` containers at the end as the catch-all — idempotent on a clean run.
    let result: Option<Result<maestro_engine::RunSummary, maestro_engine::EngineError>> = tokio::select! {
        r = engine.run() => Some(r),
        _ = tokio::signal::ctrl_c() => {
            eprintln!("\ninterrupted; cleaning up");
            None
        }
    };
    shutdown(&bitcoind_container).await;
    cm.purge_by_name_prefix(CONTAINER_NAME_PREFIX).await;

    match result {
        None => ExitCode::FAILURE,
        Some(Ok(summary)) => {
            println!(
                "run complete: {} events written → {}; {} tasks finished{}",
                summary.lines_written,
                summary.events_jsonl.display(),
                summary.task_finishes.len(),
                if summary.timed_out { " (timed out at max_duration)" } else { "" },
            );
            ExitCode::SUCCESS
        }
        Some(Err(e)) => {
            eprintln!("run failed: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Offline: finish belief snapshots a crashed run left unarchived. No Docker, no engine — just the post-teardown
/// belief pass + archive over the run dir's orphan `<task>/` directories (§12.2).
async fn reprise(args: RepriseArgs) -> ExitCode {
    // A stderr subscriber so the recovery pass's progress + warnings surface; ignore if one is already set.
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_writer(std::io::stderr).with_env_filter(filter).try_init();
    match maestro_engine::beliefs::recover(&args.run_dir).await {
        Ok(n) => {
            println!("reprise: finished {n} snapshot(s) under {}", args.run_dir.display());
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("reprise failed ({}): {e}", args.run_dir.display());
            ExitCode::FAILURE
        }
    }
}

async fn shutdown(bitcoind_container: &BitcoindContainer) {
    println!("tearing down bitcoind container...");
    bitcoind_container.shutdown().await;
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    let yaml = format!("\"{s}\"");
    #[derive(serde::Deserialize)]
    struct Wrap {
        #[serde(deserialize_with = "deserialize_duration")]
        d: Duration,
    }
    let wrapped = format!("d: {yaml}\n");
    let de = serde_yaml::from_str::<Wrap>(&wrapped).map_err(|e| e.to_string())?;
    Ok(de.d)
}
