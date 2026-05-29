//! Snapshot artifact writer. See SPEC §12.2 and ANALYSIS §3 for the on-disk shape, naming, and
//! consumption guide. This module just builds the in-memory JSON for each entry and emits the
//! gzipped tarball.

use flate2::Compression;
use flate2::write::GzEncoder;
use maestro_backend::ChannelBeliefs;
use maestro_types::Network;
use serde::Serialize;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Debug)]
pub struct SnapshotWriter {
    /// Absolute path to the output directory (the same directory that holds `events.jsonl`).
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

/// One per-observer archive entry — that observer's belief curves and its Brier row — written as
/// `observers/<observer>.json`. One file per node, so the full observer×edge belief set is never
/// serialized into a single blob (that combined blob OOM'd maestro at scale).
#[derive(Serialize)]
struct ObserverFile<'a> {
    task: &'a str,
    timestamp: f64,
    observer: &'a str,
    beliefs: ChannelBeliefs,
    brier: HashMap<String, EdgeBrier>,
}

impl SnapshotWriter {
    /// Ensures the output directory exists. `t0` should be the same instant `events.jsonl` was anchored to
    /// so snapshot timestamps align with event timestamps.
    pub fn new(output_dir: &Path, t0: Instant) -> io::Result<Self> {
        std::fs::create_dir_all(output_dir)?;
        Ok(Self { dir: output_dir.to_path_buf(), t0 })
    }

    /// Write `<output-dir>/<task>.tar.gz`. Returns the archive filename. See ANALYSIS §3.
    pub async fn write(
        &self,
        task: &str,
        topology: &Network,
        mut beliefs: HashMap<String, ChannelBeliefs>,
        mut brier: BrierByObserver,
    ) -> io::Result<String> {
        let timestamp = self.t0.elapsed().as_secs_f64();
        let task = task.to_string();
        let topology = topology.clone();

        // Serialize + tar + gzip on the blocking pool, one tar entry at a time. The shared ground truth goes in
        // once; then one entry per observer, serialized + appended + dropped in turn — so the full observer×edge
        // belief set is never held as a single blob (that blob OOM'd maestro at scale).
        let archive_name = format!("{task}.tar.gz");
        let archive_path = self.dir.join(&archive_name);
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let file = std::fs::File::create(&archive_path)?;
            let mut tar = tar::Builder::new(GzEncoder::new(file, Compression::default()));
            append_json(&mut tar, "topology.json", &TopologyFile { task: &task, timestamp, topology: &topology })?;
            // One entry per observer with beliefs and/or a Brier row. In the real flow they share keys (Brier is
            // computed from beliefs); the union is defensive so a brier-only observer is never silently dropped.
            let mut observers: std::collections::HashSet<String> = beliefs.keys().cloned().collect();
            observers.extend(brier.keys().cloned());
            for observer in observers {
                let observer_beliefs = beliefs.remove(&observer).unwrap_or_default();
                let observer_brier = brier.remove(&observer).unwrap_or_default();
                append_json(
                    &mut tar,
                    &format!("observers/{observer}.json"),
                    &ObserverFile {
                        task: &task,
                        timestamp,
                        observer: &observer,
                        beliefs: observer_beliefs,
                        brier: observer_brier,
                    },
                )?;
            }
            tar.into_inner()?.finish()?;
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(format!("snapshot write join: {e}")))??;

        Ok(archive_name)
    }
}

/// Serialize `value` as compact JSON and append it to `tar` under `name`. tar wants the entry size up front,
/// so each (small, per-observer) entry is serialized to bytes and appended in turn — never one giant document.
fn append_json<W: std::io::Write, T: Serialize>(tar: &mut tar::Builder<W>, name: &str, value: &T) -> io::Result<()> {
    let body = serde_json::to_vec(value).map_err(io::Error::other)?;
    let mut header = tar::Header::new_gnu();
    header.set_size(body.len() as u64);
    header.set_mode(0o644);
    header.set_mtime(0);
    header.set_cksum();
    tar.append_data(&mut header, name, body.as_slice())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{list_snapshot_archive_entries, read_snapshot_archive_entry};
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

    fn parse_entry(archive: &Path, name: &str) -> serde_json::Value {
        let bytes = read_snapshot_archive_entry(archive, name);
        serde_json::from_slice(&bytes).expect("entry must parse as JSON")
    }

    #[tokio::test]
    async fn writes_topology_and_per_observer_entries() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let mut observed = HashMap::new();
        observed.insert("alice".into(), dummy_beliefs());
        let archive_name = writer.write("snap1", &empty_network(), observed, BrierByObserver::new()).await.unwrap();
        assert_eq!(archive_name, "snap1.tar.gz");
        let archive_path = dir.path().join(&archive_name);
        assert!(archive_path.is_file(), "archive must exist at {archive_path:?}");

        // Shared ground truth plus one entry per observer: `observers/<observer>.json`.
        let entries = list_snapshot_archive_entries(&archive_path);
        let mut sorted = entries.clone();
        sorted.sort();
        assert_eq!(sorted, vec!["observers/alice.json", "topology.json"]);

        let topology = parse_entry(&archive_path, "topology.json");
        assert_eq!(topology["task"], "snap1");
        assert!(topology["topology"].is_object());
        let alice = parse_entry(&archive_path, "observers/alice.json");
        assert_eq!(alice["observer"], "alice");
        assert!(alice["beliefs"]["ab_f"].is_array());
        assert!(alice["brier"].is_object());
    }

    #[tokio::test]
    async fn second_write_for_same_task_overwrites() {
        // Snapshot actions are one-shot and names unique, but defend against accidental re-use.
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        writer.write("snap1", &empty_network(), HashMap::new(), BrierByObserver::new()).await.unwrap();
        writer.write("snap1", &empty_network(), HashMap::new(), BrierByObserver::new()).await.unwrap();
        let archive_path = dir.path().join("snap1.tar.gz");
        assert!(archive_path.is_file());
        // Re-listing the entries on the rewritten archive succeeds — overwrite produced a complete archive,
        // not a partial/corrupt one.
        let entries = list_snapshot_archive_entries(&archive_path);
        assert_eq!(entries, vec!["topology.json"], "empty beliefs → topology only; rewrite is complete, not partial");
    }

    #[tokio::test]
    async fn timestamp_shared_across_files() {
        let t0 = Instant::now();
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), t0).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let mut observed = HashMap::new();
        observed.insert("alice".into(), dummy_beliefs());
        writer.write("snap1", &empty_network(), observed, BrierByObserver::new()).await.unwrap();
        let archive_path = dir.path().join("snap1.tar.gz");
        let read_ts = |name: &str| -> f64 { parse_entry(&archive_path, name)["timestamp"].as_f64().unwrap() };
        let ts_top = read_ts("topology.json");
        let ts_obs = read_ts("observers/alice.json");
        assert!(ts_top >= 0.05, "expected ≥ 0.05s elapsed, got {ts_top}");
        // topology and every observer entry share the single captured timestamp.
        assert_eq!(ts_top, ts_obs);
    }

    #[tokio::test]
    async fn brier_serializes_with_expected_shape() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let mut brier = BrierByObserver::new();
        let mut alice_rows = HashMap::new();
        alice_rows.insert("ab_f".into(), EdgeBrier { brier: 0.25, distance: Some(1), kind: EdgeBrierKind::Matched });
        alice_rows.insert("phantom".into(), EdgeBrier { brier: 0.81, distance: None, kind: EdgeBrierKind::Phantom });
        brier.insert("alice".into(), alice_rows);
        writer.write("snap1", &empty_network(), HashMap::new(), brier).await.unwrap();
        let archive_path = dir.path().join("snap1.tar.gz");
        let alice = parse_entry(&archive_path, "observers/alice.json");
        assert_eq!(alice["brier"]["ab_f"]["brier"].as_f64(), Some(0.25));
        assert_eq!(alice["brier"]["ab_f"]["distance"].as_u64(), Some(1));
        assert_eq!(alice["brier"]["ab_f"]["kind"].as_str(), Some("matched"));
        assert_eq!(alice["brier"]["phantom"]["brier"].as_f64(), Some(0.81));
        assert!(alice["brier"]["phantom"]["distance"].is_null());
        assert_eq!(alice["brier"]["phantom"]["kind"].as_str(), Some("phantom"));
    }
}
