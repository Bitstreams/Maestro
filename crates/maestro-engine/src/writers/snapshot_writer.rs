//! Writes per-task snapshot artifacts to `<run-dir>/<task>/{topology,beliefs,brier}.json`.
//!
//! Each snapshot captures three views at the same instant — ground truth, raw observer beliefs, and computed
//! Brier+distance per (observer, edge) — into three sibling files inside `<task>/`. All three share a `task` and
//! `timestamp` header so each one is self-describing. The `events.jsonl` `GraphSnapshot { task, path }` pointer
//! references the directory (path relative to the run dir). Snapshot actions are one-shot, and task names are
//! unique within an experiment.

use maestro_backend::ChannelBeliefs;
use maestro_types::Network;
use serde::Serialize;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Debug)]
pub struct SnapshotWriter {
    /// Absolute path to the run directory (the same directory that holds `events.jsonl`).
    dir: PathBuf,
    /// Anchors `timestamp` to the same `t = 0` reference as `events.jsonl`.
    t0: Instant,
}

/// One Brier score and one hop-distance for a (observer, edge) pair. `distance` is `None` when the edge's
/// endpoints are unreachable from the observer in the ground-truth graph, or when the edge exists only in the
/// observer's beliefs (phantom — endpoints not recoverable from `ChannelBeliefs`).
///
/// `kind` disaggregates the score by source: `matched` measures belief quality, `unknown` measures gossip
/// coverage (under the P = 0 convention its Brier is ~`balance/capacity`, regardless of inference quality).
/// Mixing the two in one average conflates them — filter by `kind` downstream.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EdgeBrier {
    pub brier: f64,
    pub distance: Option<u32>,
    pub kind: EdgeBrierKind,
}

/// Which cell of the four-case Brier table produced this entry. See `brier_for_edge` for the formula per case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeBrierKind {
    /// Observer returned a belief AND the edge exists in the ground truth. The Brier measures `(P, outcome)` agreement
    /// — the most direct signal of belief quality.
    Matched,
    /// Observer returned a belief for an edge that doesn't exist in the ground truth. Outcome is 0 everywhere; the
    /// Brier reduces to the mean of `P²` on the observer's curve.
    Phantom,
    /// Edge exists in the ground truth but observer has no belief about it (its gossip hasn't reached this observer or
    /// the daemon's snapshot returned no curve for it). Under the P=0 convention, Brier ≈ `balance/capacity` — so
    /// this cell is dominated by ground-truth balance, not by belief quality.
    Unknown,
}

/// Per-observer Brier table. Outer key is observer alias; inner key is channel identifier. Self-channels
/// (the observer is an endpoint) are omitted entirely. Type alias so callers can build the map without
/// re-stating its shape.
pub type BrierByObserver = HashMap<String, HashMap<String, EdgeBrier>>;

#[derive(Serialize)]
struct TopologyFile<'a> {
    task: &'a str,
    timestamp: f64,
    topology: &'a Network,
}

#[derive(Serialize)]
struct BeliefsFile<'a> {
    task: &'a str,
    timestamp: f64,
    beliefs: HashMap<String, ChannelBeliefs>,
}

#[derive(Serialize)]
struct BrierFile<'a> {
    task: &'a str,
    timestamp: f64,
    brier: BrierByObserver,
}

impl SnapshotWriter {
    /// Ensures `run_dir` exists. `t0` should be the same instant `events.jsonl` was anchored to so snapshot
    /// timestamps align with event timestamps.
    pub fn new(run_dir: &Path, t0: Instant) -> io::Result<Self> {
        std::fs::create_dir_all(run_dir)?;
        Ok(Self { dir: run_dir.to_path_buf(), t0 })
    }

    /// Write `<task>/{topology,beliefs,brier}.json`. The three files share a single `timestamp` so they
    /// are unambiguously the same snapshot. Returns the directory name relative to the run dir (e.g.
    /// `"snapshot_all"`) — consumers append `/<file>.json` to locate the parts.
    pub async fn write(
        &self,
        task: &str,
        topology: &Network,
        beliefs: HashMap<String, ChannelBeliefs>,
        brier: BrierByObserver,
    ) -> io::Result<String> {
        let task_dir = self.dir.join(task);
        tokio::fs::create_dir_all(&task_dir).await?;
        let timestamp = self.t0.elapsed().as_secs_f64();

        write_json_pretty(&task_dir.join("topology.json"), &TopologyFile { task, timestamp, topology }).await?;
        write_json_pretty(&task_dir.join("beliefs.json"), &BeliefsFile { task, timestamp, beliefs }).await?;
        write_json_pretty(&task_dir.join("brier.json"), &BrierFile { task, timestamp, brier }).await?;

        Ok(task.to_string())
    }
}

async fn write_json_pretty<T: Serialize>(path: &Path, body: &T) -> io::Result<()> {
    let json = serde_json::to_vec_pretty(body).map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
    tokio::fs::write(path, json).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_backend::{ChannelBeliefs, ProbabilitySample};
    use maestro_types::Network;
    use tempfile::tempdir;

    fn empty_network() -> Network {
        Network::new()
    }

    fn dummy_beliefs() -> ChannelBeliefs {
        let mut m = ChannelBeliefs::new();
        m.insert("ab_f".into(), vec![ProbabilitySample { amount: 1, probability: 1.0 }]);
        m
    }

    #[tokio::test]
    async fn writes_three_files_under_task_dir() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let mut observed = HashMap::new();
        observed.insert("alice".into(), dummy_beliefs());
        let relative_path =
            writer.write("snap1", &empty_network(), observed, BrierByObserver::new()).await.unwrap();
        assert_eq!(relative_path, "snap1", "relative path is the directory name, not a single file");
        let task_dir = dir.path().join(&relative_path);
        assert!(task_dir.is_dir());
        for name in ["topology.json", "beliefs.json", "brier.json"] {
            assert!(task_dir.join(name).exists(), "{name} must exist under {relative_path}/");
        }
        let topology = serde_json::from_str::<serde_json::Value>(
            &std::fs::read_to_string(task_dir.join("topology.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(topology["task"], "snap1");
        assert!(topology["topology"].is_object());
        let beliefs = serde_json::from_str::<serde_json::Value>(
            &std::fs::read_to_string(task_dir.join("beliefs.json")).unwrap(),
        )
        .unwrap();
        assert!(beliefs["beliefs"]["alice"]["ab_f"].is_array());
        let brier = serde_json::from_str::<serde_json::Value>(
            &std::fs::read_to_string(task_dir.join("brier.json")).unwrap(),
        )
        .unwrap();
        assert!(brier["brier"].is_object());
    }

    #[tokio::test]
    async fn second_write_for_same_task_overwrites() {
        // Snapshot actions are one-shot and names unique, but defend against accidental re-use.
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        writer.write("snap1", &empty_network(), HashMap::new(), BrierByObserver::new()).await.unwrap();
        writer.write("snap1", &empty_network(), HashMap::new(), BrierByObserver::new()).await.unwrap();
        let task_dir = dir.path().join("snap1");
        assert!(task_dir.is_dir());
        for name in ["topology.json", "beliefs.json", "brier.json"] {
            assert!(task_dir.join(name).exists());
        }
    }

    #[tokio::test]
    async fn timestamp_shared_across_files() {
        let t0 = Instant::now();
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), t0).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer.write("snap1", &empty_network(), HashMap::new(), BrierByObserver::new()).await.unwrap();
        let task_dir = dir.path().join("snap1");
        let read_ts = |name: &str| -> f64 {
            let raw = std::fs::read_to_string(task_dir.join(name)).unwrap();
            serde_json::from_str::<serde_json::Value>(&raw).unwrap()["timestamp"].as_f64().unwrap()
        };
        let ts_top = read_ts("topology.json");
        let ts_bel = read_ts("beliefs.json");
        let ts_bri = read_ts("brier.json");
        assert!(ts_top >= 0.05, "expected ≥ 0.05s elapsed, got {ts_top}");
        // All three files share the single captured timestamp.
        assert_eq!(ts_top, ts_bel);
        assert_eq!(ts_top, ts_bri);
    }

    #[tokio::test]
    async fn brier_serializes_with_expected_shape() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let mut brier = BrierByObserver::new();
        let mut alice_rows = HashMap::new();
        alice_rows
            .insert("ab_f".into(), EdgeBrier { brier: 0.25, distance: Some(1), kind: EdgeBrierKind::Matched });
        alice_rows
            .insert("phantom".into(), EdgeBrier { brier: 0.81, distance: None, kind: EdgeBrierKind::Phantom });
        brier.insert("alice".into(), alice_rows);
        writer.write("snap1", &empty_network(), HashMap::new(), brier).await.unwrap();
        let raw = std::fs::read_to_string(dir.path().join("snap1").join("brier.json")).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed["brier"]["alice"]["ab_f"]["brier"].as_f64(), Some(0.25));
        assert_eq!(parsed["brier"]["alice"]["ab_f"]["distance"].as_u64(), Some(1));
        assert_eq!(parsed["brier"]["alice"]["ab_f"]["kind"].as_str(), Some("matched"));
        assert_eq!(parsed["brier"]["alice"]["phantom"]["brier"].as_f64(), Some(0.81));
        assert!(parsed["brier"]["alice"]["phantom"]["distance"].is_null());
        assert_eq!(parsed["brier"]["alice"]["phantom"]["kind"].as_str(), Some("phantom"));
    }
}
