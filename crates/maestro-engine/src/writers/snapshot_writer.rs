//! Snapshot artifact writer. Per task it writes a `<task>/` directory: `topology.json` + `state/<observer>.{lnd,cln}state`
//! live (instant, no compute), then `observers/<observer>.json` post-teardown, and finally packs it into a single
//! `<task>.tar.gzip` archive (removing the directory). See SPEC §12.2 and ANALYSIS §3.

use maestro_backend::{ChannelBeliefs, RawBeliefState};
use maestro_types::{Implementation, Network};
use serde::Serialize;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Debug)]
pub struct SnapshotWriter {
    /// Absolute path to the output directory (the same directory that holds `events.jsonl`).
    dir: PathBuf,
    /// Anchors `timestamp` to the same `t = 0` reference as `events.jsonl`.
    t0: Instant,
    /// Task dirs captured live, awaiting the post-teardown belief pass (§12.2).
    pending: Mutex<Vec<PathBuf>>,
}

/// One Brier score and one hop-distance for a (observer, edge) pair. `distance` is `None` when the edge's endpoints
/// are unreachable from the observer, or when the edge is a phantom. `kind` disaggregates the score by source. See
/// SPEC §13.2.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EdgeBrier {
    pub brier: f64,
    pub distance: Option<u32>,
    pub kind: EdgeBrierKind,
}

/// Which cell of the four-case Brier table produced this entry. See `brier_for_edge`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeBrierKind {
    /// Belief AND edge in ground truth — the most direct belief-quality signal.
    Matched,
    /// Belief for an edge not in ground truth — `outcome = 0`, Brier is the mean of `P²`.
    Phantom,
    /// Edge in ground truth but no belief — under `P = 0`, Brier ≈ `balance/capacity` (gossip coverage, not quality).
    Unknown,
}

#[derive(Serialize)]
struct TopologyFile<'a> {
    task: &'a str,
    timestamp: f64,
    topology: &'a Network,
}

#[derive(Serialize)]
struct ObserverFile<'a> {
    task: &'a str,
    timestamp: f64,
    observer: &'a str,
    beliefs: &'a ChannelBeliefs,
    brier: &'a HashMap<String, EdgeBrier>,
}

fn state_extension(implementation: Implementation) -> &'static str {
    match implementation {
        Implementation::Lnd => "lndstate",
        Implementation::Cln => "clnstate",
    }
}

impl SnapshotWriter {
    /// Ensures the output directory exists. `t0` should match the instant `events.jsonl` was anchored to.
    pub fn new(output_dir: &Path, t0: Instant) -> io::Result<Self> {
        std::fs::create_dir_all(output_dir)?;
        Ok(Self { dir: output_dir.to_path_buf(), t0, pending: Mutex::new(Vec::new()) })
    }

    /// Write `<task>/topology.json` + `<task>/state/<observer>.{lnd,cln}state` and record the dir for the
    /// post-teardown belief pass, which packs it into `<task>.tar.gzip`. Returns that archive name — the
    /// `GraphSnapshot` pointer. See SPEC §12.2.
    pub async fn write_capture(
        &self,
        task: &str,
        topology: &Network,
        states: Vec<(String, RawBeliefState)>,
    ) -> io::Result<String> {
        let timestamp = self.t0.elapsed().as_secs_f64();
        let topology_json =
            serde_json::to_vec_pretty(&TopologyFile { task, timestamp, topology }).map_err(io::Error::other)?;
        let files: Vec<(String, Vec<u8>)> = states
            .into_iter()
            .map(|(observer, s)| (format!("{observer}.{}", state_extension(s.implementation)), s.json.into_bytes()))
            .collect();

        let task_dir = self.dir.join(task);
        let write_dir = task_dir.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let state_dir = write_dir.join("state");
            std::fs::create_dir_all(&state_dir)?;
            std::fs::write(write_dir.join("topology.json"), &topology_json)?;
            for (filename, body) in files {
                std::fs::write(state_dir.join(filename), body)?;
            }
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(format!("snapshot capture write join: {e}")))??;

        self.pending.lock().expect("pending lock poisoned").push(task_dir);
        Ok(format!("{task}.tar.gzip"))
    }

    /// Drain the task dirs captured since the last call — the post-teardown pass's worklist.
    pub fn pending_captures(&self) -> Vec<PathBuf> {
        std::mem::take(&mut self.pending.lock().expect("pending lock poisoned"))
    }

    /// Write `<task_dir>/observers/<observer>.json` (beliefs + Brier). Called post-teardown, one observer at a time.
    pub async fn write_observer(
        &self,
        task_dir: &Path,
        observer: &str,
        timestamp: f64,
        beliefs: &ChannelBeliefs,
        brier: &HashMap<String, EdgeBrier>,
    ) -> io::Result<()> {
        let task = task_dir.file_name().and_then(|s| s.to_str()).unwrap_or_default();
        let body = serde_json::to_vec_pretty(&ObserverFile { task, timestamp, observer, beliefs, brier })
            .map_err(io::Error::other)?;
        let observers_dir = task_dir.join("observers");
        let path = observers_dir.join(format!("{observer}.json"));
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            std::fs::create_dir_all(&observers_dir)?;
            std::fs::write(path, body)?;
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(format!("snapshot observer write join: {e}")))??;
        Ok(())
    }

    /// Pack `<task_dir>/` into a sibling `<task>.tar.gzip` and remove the directory — the snapshot's final artifact.
    /// Called once `observers/` is written (post-teardown). See SPEC §12.2.
    pub async fn archive_task(&self, task_dir: &Path) -> io::Result<()> {
        let task = task_dir.file_name().and_then(|s| s.to_str()).unwrap_or_default().to_string();
        let archive_path = self.dir.join(format!("{task}.tar.gzip"));
        let task_dir = task_dir.to_path_buf();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let file = std::fs::File::create(&archive_path)?;
            let encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
            let mut builder = tar::Builder::new(encoder);
            builder.append_dir_all(&task, &task_dir)?;
            builder.into_inner()?.finish()?;
            std::fs::remove_dir_all(&task_dir)
        })
        .await
        .map_err(|e| io::Error::other(format!("snapshot archive join: {e}")))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_backend::ProbabilitySample;
    use tempfile::tempdir;

    fn empty_network() -> Network {
        Network::new()
    }

    fn raw(implementation: Implementation, json: &str) -> RawBeliefState {
        RawBeliefState { implementation, json: json.into() }
    }

    fn read(path: &Path) -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(path).unwrap()).expect("entry must parse as JSON")
    }

    #[tokio::test]
    async fn write_capture_lays_out_topology_and_state_files() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let states = vec![
            (
                "alice".into(),
                raw(
                    Implementation::Lnd,
                    "{\"edges\":[],\"params\":{\"scale_msat\":1,\"decay_time_seconds\":1},\"captured_at\":0}",
                ),
            ),
            ("bob".into(), raw(Implementation::Cln, "{\"edges\":[],\"bounds\":{}}")),
        ];
        let rel = writer.write_capture("snap1", &empty_network(), states).await.unwrap();
        assert_eq!(rel, "snap1.tar.gzip");

        let task_dir = dir.path().join("snap1");
        assert!(task_dir.join("topology.json").is_file());
        assert!(task_dir.join("state/alice.lndstate").is_file());
        assert!(task_dir.join("state/bob.clnstate").is_file());
        assert_eq!(read(&task_dir.join("topology.json"))["task"], "snap1");
        // The capture is recorded for the post-teardown pass, then drained.
        assert_eq!(writer.pending_captures(), vec![task_dir]);
        assert!(writer.pending_captures().is_empty(), "second drain is empty");
    }

    #[tokio::test]
    async fn write_observer_writes_per_observer_belief_file() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let task_dir = dir.path().join("snap1");
        std::fs::create_dir_all(&task_dir).unwrap();
        let mut beliefs = ChannelBeliefs::new();
        beliefs.insert("ab_f".into(), vec![ProbabilitySample { amount: 1, probability: 1.0 }]);
        let mut brier = HashMap::new();
        brier.insert("ab_f".into(), EdgeBrier { brier: 0.25, distance: Some(1), kind: EdgeBrierKind::Matched });

        writer.write_observer(&task_dir, "alice", 1.5, &beliefs, &brier).await.unwrap();

        let parsed = read(&task_dir.join("observers/alice.json"));
        assert_eq!(parsed["observer"], "alice");
        assert_eq!(parsed["timestamp"].as_f64(), Some(1.5));
        assert!(parsed["beliefs"]["ab_f"].is_array());
        assert_eq!(parsed["brier"]["ab_f"]["brier"].as_f64(), Some(0.25));
        assert_eq!(parsed["brier"]["ab_f"]["kind"].as_str(), Some("matched"));
    }

    #[tokio::test]
    async fn capture_timestamp_is_nonzero_after_elapsed() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer.write_capture("snap1", &empty_network(), vec![]).await.unwrap();
        let ts = read(&dir.path().join("snap1/topology.json"))["timestamp"].as_f64().unwrap();
        assert!(ts >= 0.05, "expected ≥ 0.05s elapsed, got {ts}");
    }

    #[tokio::test]
    async fn archive_task_packs_and_removes_directory() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let task_dir = dir.path().join("snap1");
        std::fs::create_dir_all(task_dir.join("state")).unwrap();
        std::fs::create_dir_all(task_dir.join("observers")).unwrap();
        std::fs::write(task_dir.join("topology.json"), b"{}").unwrap();
        std::fs::write(task_dir.join("observers/alice.json"), br#"{"observer":"alice"}"#).unwrap();

        writer.archive_task(&task_dir).await.unwrap();

        let archive = dir.path().join("snap1.tar.gzip");
        assert!(archive.is_file(), "tarball created");
        assert!(!task_dir.exists(), "source directory removed");

        // The archive unpacks back to the same layout under `snap1/`.
        let decoder = flate2::read::GzDecoder::new(std::fs::File::open(&archive).unwrap());
        let entries: Vec<String> = tar::Archive::new(decoder)
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect();
        assert!(entries.iter().any(|p| p == "snap1/topology.json"), "got {entries:?}");
        assert!(entries.iter().any(|p| p == "snap1/observers/alice.json"), "got {entries:?}");
    }
}
