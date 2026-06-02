//! End-to-end engine tests. Cargo compiles each file under `tests/` as its own integration-test binary that
//! depends on `maestro-engine` like an external consumer — visible API is the crate's public surface only.
//! Mocks needed for the runtime (factory + backend) are defined inline below; the rest of the engine's mock
//! scaffolding lives in `src/test_support.rs` and is reserved for in-crate unit tests.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use maestro_backend::{AliasMap, BackendError, BlockHash, NodeBackend, SettlementBackend, TransactionIdentifier};
use maestro_engine::actions::lifecycle::NodeFactory;
use maestro_engine::backends::DynBackend;
use maestro_engine::{Engine, EngineConfig, EngineError, StateConfig};
use maestro_types::{Close, Implementation, Network, NetworkEvent, StopMode};
use tempfile::tempdir;

/// Hands back a no-op backend per provisioned alias. Tests in this file only need bring-up to not blow up — they
/// don't inspect provisioning calls.
#[derive(Default)]
struct StubFactory;

#[async_trait]
impl NodeFactory for StubFactory {
    async fn provision(
        &self,
        alias: &str,
        _impl_: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Arc::new(StubBackend { public_key: format!("pk-{alias}") }))
    }
    async fn start(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        self.provision(alias, implementation).await
    }
    async fn graceful_stop(&self, _alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn decommission(&self, _alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn crash(&self, _alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
}

/// Minimal `NodeBackend` for end-to-end coverage — every method returns Ok with a deterministic placeholder.
struct StubBackend {
    public_key: String,
}

#[async_trait]
impl NodeBackend for StubBackend {
    async fn stop(&self, _: StopMode) -> Result<(), BackendError> {
        Ok(())
    }
    async fn identifier(&self) -> Result<String, BackendError> {
        Ok(self.public_key.clone())
    }
    async fn new_address(&self) -> Result<String, BackendError> {
        Ok(format!("bcrt1q-{}", self.public_key))
    }
    async fn wallet_balance(&self) -> Result<u64, BackendError> {
        Ok(u64::MAX / 2)
    }
    async fn connect_peer(&self, _: &str, _: &str) -> Result<(), BackendError> {
        Ok(())
    }
    async fn open_channel(&self, _: &str, capacity: u64, _: u64) -> Result<String, BackendError> {
        Ok(format!("daemon-ch-{capacity}"))
    }
    async fn pay_invoice(&self, _: &str) -> Result<u64, BackendError> {
        Ok(0)
    }
    async fn new_invoice(&self, amount: u64) -> Result<String, BackendError> {
        Ok(format!("lnbcrt-{amount}"))
    }
    async fn close_channel(&self, _: &str, _: Close) -> Result<(), BackendError> {
        Ok(())
    }
    async fn update_policy(
        &self,
        _: &str,
        _: Option<u32>,
        _: Option<u32>,
        _: Option<u64>,
        _: Option<u64>,
        _: Option<u16>,
        _: Option<bool>,
    ) -> Result<(), BackendError> {
        Ok(())
    }
    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        Ok(Box::pin(futures::stream::empty()))
    }
    async fn reconcile(&self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError> {
        Ok(Vec::new())
    }
    async fn snapshot_state(&self, _: &Network, _: &AliasMap) -> Result<maestro_backend::RawBeliefState, BackendError> {
        Ok(maestro_backend::RawBeliefState {
            implementation: maestro_types::Implementation::Cln,
            json: "{\"edges\":[]}".into(),
        })
    }
}

/// Counts mine_block calls; nothing else.
#[derive(Default)]
struct CountingSettlement {
    mined: Mutex<u32>,
}

#[async_trait]
impl SettlementBackend for CountingSettlement {
    async fn start(&mut self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn stop(&mut self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn mine_block(&self, _: Option<&str>) -> Result<BlockHash, BackendError> {
        let mut g = self.mined.lock().unwrap();
        *g += 1;
        Ok(BlockHash(format!("blk-{}", *g)))
    }
    async fn send_to_address(&self, _: &str, _: u64) -> Result<TransactionIdentifier, BackendError> {
        Ok(TransactionIdentifier("tx".into()))
    }
    async fn block_height(&self) -> Result<u64, BackendError> {
        Ok(*self.mined.lock().unwrap() as u64)
    }
    async fn subscribe_events(&self) -> Result<futures::stream::BoxStream<'static, NetworkEvent>, BackendError> {
        Ok(Box::pin(futures::stream::empty()))
    }
}

/// Empty topology — bring_up does no daemon work.
const EMPTY_GRAPHML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
  </graph>
</graphml>"#;

/// Two nodes, no channels — for tests that need resolvable aliases without channel work during bring_up.
const TWO_NODE_GRAPHML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"><data key="impl">cln</data></node>
    <node id="bob"><data key="impl">lnd</data></node>
  </graph>
</graphml>"#;

fn write_files(dir: &std::path::Path, experiment_yaml: &str, topology_xml: &str) -> std::path::PathBuf {
    let exp_path = dir.join("experiment.yaml");
    let topo_path = dir.join("topology.graphml");
    std::fs::write(&topo_path, topology_xml).unwrap();
    std::fs::write(&exp_path, experiment_yaml).unwrap();
    exp_path
}

fn empty_factory() -> Arc<StubFactory> {
    Arc::new(StubFactory)
}

#[tokio::test]
async fn end_to_end_mine_blocks_writes_no_events() {
    let dir = tempdir().unwrap();
    let yaml = format!(
        r#"
schema_version: 1
name: mine_test
seed: 1
output: {{ root: {root:?} }}
topology: {{ source: {topo:?} }}
run:
  tasks:
    - name: mining
      action:
        mine_blocks:
          count: 3
"#,
        root = dir.path().to_string_lossy(),
        topo = dir.path().join("topology.graphml").to_string_lossy(),
    );
    let exp_path = write_files(dir.path(), &yaml, EMPTY_GRAPHML);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        max_duration: Some(Duration::from_secs(10)),
        container: None,
        settlement: settlement.clone(),
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let engine = Engine::load(config).expect("load");
    let summary = engine.run().await.expect("run");

    // Mining emits no NetworkEvents from the mock backend, but the engine still writes lifecycle markers:
    // ExperimentStarted, BringUpComplete, TaskStarted("mining"), TaskStopped("mining"), ExperimentStopped → 5 lines.
    assert!(summary.events_jsonl.exists());
    assert_eq!(summary.lines_written, 5);
    assert_eq!(summary.task_finishes.len(), 1);
    assert_eq!(summary.task_finishes[0].name, "mining");
    assert!(!summary.timed_out);
    assert_eq!(*settlement.mined.lock().unwrap(), 3);
}

#[tokio::test]
async fn end_to_end_max_duration_times_out_long_task() {
    let dir = tempdir().unwrap();
    let topo = TWO_NODE_GRAPHML;
    let yaml = format!(
        r#"
schema_version: 1
name: timeout_test
seed: 1
output: {{ root: {root:?} }}
topology: {{ source: {topo_path:?} }}
run:
  tasks:
    - name: long_runner
      action:
        payment:
          source: alice
          destination: bob
          amount: {{ constant: 1000 }}
          rate: 0.1 per 1s
          count: 100000
"#,
        root = dir.path().to_string_lossy(),
        topo_path = dir.path().join("topology.graphml").to_string_lossy(),
    );
    let exp_path = write_files(dir.path(), &yaml, topo);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        // Cap << task's natural duration.
        max_duration: Some(Duration::from_millis(200)),
        container: None,
        settlement,
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let engine = Engine::load(config).expect("load");

    let start = std::time::Instant::now();
    let summary = engine.run().await.expect("run");
    let elapsed = start.elapsed();

    // Stream rate 0.1 per 1s ~10s between fires; 200ms cancel beats it easily.
    assert!(elapsed < Duration::from_secs(2), "max_duration should bound elapsed, got {elapsed:?}");
    assert!(summary.timed_out, "expected timed_out to be true");
}

#[tokio::test]
async fn end_to_end_natural_completion_clears_timer() {
    let dir = tempdir().unwrap();
    let yaml = format!(
        r#"
schema_version: 1
name: natural_test
seed: 1
output: {{ root: {root:?} }}
topology: {{ source: {topo:?} }}
run:
  tasks:
    - name: short
      action:
        mine_blocks:
          count: 1
"#,
        root = dir.path().to_string_lossy(),
        topo = dir.path().join("topology.graphml").to_string_lossy(),
    );
    let exp_path = write_files(dir.path(), &yaml, EMPTY_GRAPHML);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        max_duration: Some(Duration::from_secs(60)),
        container: None,
        settlement,
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let engine = Engine::load(config).expect("load");

    let start = std::time::Instant::now();
    let summary = engine.run().await.expect("run");
    let elapsed = start.elapsed();

    // Should not wait the full 60s.
    assert!(elapsed < Duration::from_secs(2), "natural completion should not wait timer, got {elapsed:?}");
    assert!(!summary.timed_out);
}

#[tokio::test]
async fn end_to_end_load_invalid_experiment_returns_error() {
    let dir = tempdir().unwrap();
    // Missing required fields → load error.
    let yaml = "name: bad\n";
    let exp_path = write_files(dir.path(), yaml, EMPTY_GRAPHML);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        max_duration: None,
        container: None,
        settlement,
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let err = match Engine::load(config) {
        Ok(_) => panic!("expected load error"),
        Err(e) => e,
    };
    assert!(matches!(err, EngineError::LoadExperiment { .. }));
}

// ---------- additional engine integration coverage ----------

/// Two snapshot actions in one run must each produce their own `<task>.tar.gzip` archive plus one `GraphSnapshot`
/// event each. Pins the contract that snapshot is per-task, not per-experiment.
#[tokio::test]
async fn end_to_end_two_snapshots_produce_two_files() {
    let dir = tempdir().unwrap();
    let yaml = format!(
        r#"
schema_version: 1
name: two_snapshots
seed: 1
output: {{ root: {root:?} }}
topology: {{ source: {topo:?} }}
run:
  tasks:
    - name: first_snap
      action:
        snapshot:
          target: all
    - name: second_snap
      start: {{ after: first_snap }}
      action:
        snapshot:
          target: all
"#,
        root = dir.path().to_string_lossy(),
        topo = dir.path().join("topology.graphml").to_string_lossy(),
    );
    let exp_path = write_files(dir.path(), &yaml, TWO_NODE_GRAPHML);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        max_duration: Some(Duration::from_secs(10)),
        container: None,
        settlement,
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let summary = Engine::load(config).unwrap().run().await.unwrap();

    let run_dir = summary.events_jsonl.parent().unwrap();
    for task in ["first_snap", "second_snap"] {
        let archive = run_dir.join(format!("{task}.tar.gzip"));
        assert!(archive.is_file(), "{task} must be archived to {archive:?}");
        assert!(!run_dir.join(task).exists(), "{task} directory removed after archiving");
    }

    // events.jsonl must have two `graph_snapshot` records (one pointer per snapshot action firing).
    let jsonl = std::fs::read_to_string(&summary.events_jsonl).unwrap();
    let pointer_count = jsonl.lines().filter(|l| l.contains("\"kind\":\"graph_snapshot\"")).count();
    assert_eq!(pointer_count, 2, "expected 2 graph_snapshot pointers in events.jsonl, got {pointer_count}");
}

/// `max_duration` set HIGHER than the natural task duration: tasks finish normally, timer is aborted, `timed_out`
/// must be false. Complement to the existing `end_to_end_natural_completion_clears_timer` test, with an explicit
/// race check.
#[tokio::test]
async fn end_to_end_max_duration_higher_than_task_finishes_normally() {
    let dir = tempdir().unwrap();
    let yaml = format!(
        r#"
schema_version: 1
name: under_budget
seed: 1
output: {{ root: {root:?} }}
topology: {{ source: {topo:?} }}
run:
  tasks:
    - name: brief
      action:
        mine_blocks:
          count: 2
"#,
        root = dir.path().to_string_lossy(),
        topo = dir.path().join("topology.graphml").to_string_lossy(),
    );
    let exp_path = write_files(dir.path(), &yaml, EMPTY_GRAPHML);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        max_duration: Some(Duration::from_secs(30)), // generous; brief task finishes in ms
        container: None,
        settlement,
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let start = std::time::Instant::now();
    let summary = Engine::load(config).unwrap().run().await.unwrap();
    let elapsed = start.elapsed();

    assert!(!summary.timed_out, "task completed within budget — timed_out must be false");
    assert!(elapsed < Duration::from_secs(5), "must not wait for max_duration: {elapsed:?}");
}

/// Two-task experiment with `Stop::After`: each task gets its own TaskStarted + TaskStopped event written to
/// events.jsonl, in the engine's expected order.
#[tokio::test]
async fn end_to_end_lifecycle_events_written_in_order() {
    let dir = tempdir().unwrap();
    let yaml = format!(
        r#"
schema_version: 1
name: lifecycle_order
seed: 1
output: {{ root: {root:?} }}
topology: {{ source: {topo:?} }}
run:
  tasks:
    - name: first
      stop: {{ after: 30ms }}
      action:
        mine_blocks:
          rate: 100 per 1s
    - name: second
      start: {{ after: first }}
      stop: {{ after: 30ms }}
      action:
        mine_blocks:
          rate: 100 per 1s
"#,
        root = dir.path().to_string_lossy(),
        topo = dir.path().join("topology.graphml").to_string_lossy(),
    );
    let exp_path = write_files(dir.path(), &yaml, EMPTY_GRAPHML);
    let settlement = Arc::new(CountingSettlement::default());

    let config = EngineConfig {
        experiment_path: exp_path,
        max_duration: Some(Duration::from_secs(10)),
        container: None,
        settlement,
        factory: empty_factory(),
        peer_address: Arc::new(|alias: &str| format!("{alias}:9735")),
        confirmation_blocks: 0,
        events_path_override: None,
        state: StateConfig::default(),
        fund_multiplier: maestro_engine::funding::DEFAULT_MULTIPLIER,
        fund_floor: maestro_engine::funding::DEFAULT_FLOOR,
    };
    let summary = Engine::load(config).unwrap().run().await.unwrap();

    let jsonl = std::fs::read_to_string(&summary.events_jsonl).unwrap();
    let lines: Vec<&str> = jsonl.lines().collect();
    // Filter to just task lifecycle events to make ordering checks robust against other emitted events.
    let task_evs: Vec<&&str> = lines
        .iter()
        .filter(|l| l.contains("\"kind\":\"task_started\"") || l.contains("\"kind\":\"task_stopped\""))
        .collect();
    // Expect: first→started, first→stopped, second→started, second→stopped.
    assert_eq!(task_evs.len(), 4, "expected 4 task lifecycle events, got {}", task_evs.len());
    assert!(task_evs[0].contains("\"task_started\"") && task_evs[0].contains("\"first\""));
    assert!(task_evs[1].contains("\"task_stopped\"") && task_evs[1].contains("\"first\""));
    assert!(task_evs[2].contains("\"task_started\"") && task_evs[2].contains("\"second\""));
    assert!(task_evs[3].contains("\"task_stopped\"") && task_evs[3].contains("\"second\""));
}
