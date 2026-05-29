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
        beliefs: HashMap<String, ChannelBeliefs>,
        brier: BrierByObserver,
    ) -> io::Result<String> {
        let timestamp = self.t0.elapsed().as_secs_f64();
        let task = task.to_string();
        let topology = topology.clone();

        // Serialize + tar + gzip all on the blocking pool. `beliefs`/`brier` grow as observers × channels, so the
        // serde pass (not just the I/O) would stall the async runtime at scale if run inline.
        let archive_name = format!("{task}.tar.gz");
        let archive_path = self.dir.join(&archive_name);
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let topology_json =
                serde_json::to_vec_pretty(&TopologyFile { task: &task, timestamp, topology: &topology })
                    .map_err(io::Error::other)?;
            let beliefs_json = serde_json::to_vec_pretty(&BeliefsFile { task: &task, timestamp, beliefs })
                .map_err(io::Error::other)?;
            let brier_json =
                serde_json::to_vec_pretty(&BrierFile { task: &task, timestamp, brier }).map_err(io::Error::other)?;
            let file = std::fs::File::create(&archive_path)?;
            let encoder = GzEncoder::new(file, Compression::default());
            let mut tar = tar::Builder::new(encoder);
            for (filename, body) in
                [("topology.json", topology_json), ("beliefs.json", beliefs_json), ("brier.json", brier_json)]
            {
                let mut header = tar::Header::new_gnu();
                header.set_size(body.len() as u64);
                header.set_mode(0o644);
                header.set_mtime(0);
                header.set_cksum();
                tar.append_data(&mut header, filename, body.as_slice())?;
            }
            tar.into_inner()?.finish()?;
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(format!("snapshot tar+gzip join: {e}")))??;

        Ok(archive_name)
    }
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
    async fn writes_tar_gz_archive_with_three_json_entries() {
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), Instant::now()).unwrap();
        let mut observed = HashMap::new();
        observed.insert("alice".into(), dummy_beliefs());
        let archive_name = writer.write("snap1", &empty_network(), observed, BrierByObserver::new()).await.unwrap();
        assert_eq!(archive_name, "snap1.tar.gz");
        let archive_path = dir.path().join(&archive_name);
        assert!(archive_path.is_file(), "archive must exist at {archive_path:?}");

        // Archive contains exactly the three JSON files at the top level (the .tar.gz already
        // carries the task name so there's no redundant inner directory).
        let entries = list_snapshot_archive_entries(&archive_path);
        let mut sorted = entries.clone();
        sorted.sort();
        assert_eq!(sorted, vec!["beliefs.json", "brier.json", "topology.json"]);

        let topology = parse_entry(&archive_path, "topology.json");
        assert_eq!(topology["task"], "snap1");
        assert!(topology["topology"].is_object());
        let beliefs = parse_entry(&archive_path, "beliefs.json");
        assert!(beliefs["beliefs"]["alice"]["ab_f"].is_array());
        let brier = parse_entry(&archive_path, "brier.json");
        assert!(brier["brier"].is_object());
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
        assert_eq!(entries.len(), 3, "rewritten archive must still contain all three entries");
    }

    #[tokio::test]
    async fn timestamp_shared_across_files() {
        let t0 = Instant::now();
        let dir = tempdir().unwrap();
        let writer = SnapshotWriter::new(dir.path(), t0).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        writer.write("snap1", &empty_network(), HashMap::new(), BrierByObserver::new()).await.unwrap();
        let archive_path = dir.path().join("snap1.tar.gz");
        let read_ts = |name: &str| -> f64 { parse_entry(&archive_path, name)["timestamp"].as_f64().unwrap() };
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
        alice_rows.insert("ab_f".into(), EdgeBrier { brier: 0.25, distance: Some(1), kind: EdgeBrierKind::Matched });
        alice_rows.insert("phantom".into(), EdgeBrier { brier: 0.81, distance: None, kind: EdgeBrierKind::Phantom });
        brier.insert("alice".into(), alice_rows);
        writer.write("snap1", &empty_network(), HashMap::new(), brier).await.unwrap();
        let archive_path = dir.path().join("snap1.tar.gz");
        let parsed = parse_entry(&archive_path, "brier.json");
        assert_eq!(parsed["brier"]["alice"]["ab_f"]["brier"].as_f64(), Some(0.25));
        assert_eq!(parsed["brier"]["alice"]["ab_f"]["distance"].as_u64(), Some(1));
        assert_eq!(parsed["brier"]["alice"]["ab_f"]["kind"].as_str(), Some("matched"));
        assert_eq!(parsed["brier"]["alice"]["phantom"]["brier"].as_f64(), Some(0.81));
        assert!(parsed["brier"]["alice"]["phantom"]["distance"].is_null());
        assert_eq!(parsed["brier"]["alice"]["phantom"]["kind"].as_str(), Some("phantom"));
    }
}
