//! Post-teardown belief computation. The snapshot action captures raw daemon state live (§8.2); here we expand it
//! into per-edge curves and Brier-score them against ground truth, one observer at a time so peak memory stays
//! bounded. Runs after teardown, when the daemons are gone and their RAM is free. See SPEC §12.2.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use maestro_backend::{ChannelBeliefs, ProbabilitySample, SAMPLE_COUNT, linear_sweep};
use maestro_types::{Channel, Network};
use serde::Deserialize;
use tracing::{info, warn};

use crate::graph_distance::Adjacency;
use crate::writers::snapshot_writer::{EdgeBrier, EdgeBrierKind, SnapshotWriter};

/// Reader view of a captured `topology.json` (the writer adds a `task` field we ignore here).
#[derive(Deserialize)]
struct TopologyFile {
    timestamp: f64,
    topology: Network,
}

/// Heartbeat cadence for the otherwise-silent per-task belief compute (a task can hold hundreds of observers).
const PROGRESS_INTERVAL: Duration = Duration::from_secs(15);

/// Expand every captured snapshot into per-observer belief + Brier files, streaming one observer at a time.
pub async fn compute_pending(writer: &SnapshotWriter) {
    for dir in writer.pending_captures() {
        if let Err(e) = compute_dir(&dir, writer).await {
            warn!(error = %e, dir = %dir.display(), "snapshot: belief computation failed");
        }
    }
}

/// Offline recovery (`maestro reprise`): finish belief snapshots a crashed run left unarchived. Scans `run_dir` for
/// orphan `<task>/` directories (those still holding a `topology.json`) and runs the same belief pass + archive over
/// each — reusing [`compute_dir`], so there's no duplicated compute. Returns the number finished. See SPEC §12.2.
pub async fn recover(run_dir: &Path) -> std::io::Result<usize> {
    let writer = SnapshotWriter::new(run_dir, Instant::now())?;
    let mut orphans = Vec::new();
    let mut entries = tokio::fs::read_dir(run_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if entry.file_type().await?.is_dir() && path.join("topology.json").is_file() {
            orphans.push(path);
        }
    }
    orphans.sort();
    let total = orphans.len();
    info!(total, dir = %run_dir.display(), "reprise: found unfinished snapshot(s)");
    let mut finished = 0;
    for (i, dir) in orphans.iter().enumerate() {
        let task = dir.file_name().and_then(|s| s.to_str()).unwrap_or("?");
        info!(task, "reprise: finishing snapshot {}/{}", i + 1, total);
        match compute_dir(dir, &writer).await {
            Ok(()) => finished += 1,
            Err(e) => warn!(error = %e, task, "reprise: failed to finish snapshot"),
        }
    }
    info!(finished, total, "reprise: done");
    Ok(finished)
}

async fn compute_dir(dir: &Path, writer: &SnapshotWriter) -> std::io::Result<()> {
    let task = dir.file_name().and_then(|s| s.to_str()).unwrap_or("?");
    let topology_raw = tokio::fs::read(dir.join("topology.json")).await?;
    let TopologyFile { timestamp, topology } = serde_json::from_slice(&topology_raw).map_err(std::io::Error::other)?;
    let adjacency = Adjacency::build(&topology);

    let mut entries = tokio::fs::read_dir(dir.join("state")).await?;
    // Start the per-task Brier file fresh before the streaming appends, so an offline `reprise` re-run of a crashed
    // task doesn't append onto a partial file.
    writer.reset_brier(dir).await?;
    let mut done = 0usize;
    let mut last_log = Instant::now();
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let (Some(observer), Some(ext)) = (
            path.file_stem().and_then(|s| s.to_str()).map(str::to_string),
            path.extension().and_then(|s| s.to_str()).map(str::to_string),
        ) else {
            continue;
        };
        let json = match tokio::fs::read_to_string(&path).await {
            Ok(j) => j,
            Err(e) => {
                warn!(error = %e, observer, "snapshot: read state failed; skipping");
                continue;
            }
        };
        let Some(beliefs) = expand(&ext, &json, &observer) else { continue };
        let brier = score_observer(&observer, &beliefs, &topology, &adjacency);
        writer.write_beliefs(dir, &observer, timestamp, &beliefs).await?;
        writer.append_brier(dir, &observer, &brier).await?;
        // `beliefs` and `brier` drop here — freed before the next observer is read.
        done += 1;
        if last_log.elapsed() >= PROGRESS_INTERVAL {
            info!(task, observers = done, "snapshot: computing beliefs");
            last_log = Instant::now();
        }
    }
    // All observers written — pack the task into `<task>.tar.gzip` and drop the directory. See SPEC §12.2.
    writer.archive_task(dir).await?;
    Ok(())
}

/// Deserialize one `.{lnd,cln,ldk}state` and expand it to curves via the backend's own `beliefs_from_state`. `None` on
/// a bad parse or unknown extension (logged).
fn expand(ext: &str, json: &str, observer: &str) -> Option<ChannelBeliefs> {
    match ext {
        "lndstate" => match serde_json::from_str::<maestro_lnd::LndState>(json) {
            Ok(s) => Some(maestro_lnd::beliefs_from_state(&s)),
            Err(e) => {
                warn!(error = %e, observer, "snapshot: parse lndstate failed; skipping");
                None
            }
        },
        "clnstate" => match serde_json::from_str::<maestro_cln::ClnState>(json) {
            Ok(s) => Some(maestro_cln::beliefs_from_state(&s)),
            Err(e) => {
                warn!(error = %e, observer, "snapshot: parse clnstate failed; skipping");
                None
            }
        },
        "ldkstate" => match serde_json::from_str::<maestro_ldk::LdkState>(json) {
            Ok(s) => Some(maestro_ldk::beliefs_from_state(&s)),
            Err(e) => {
                warn!(error = %e, observer, "snapshot: parse ldkstate failed; skipping");
                None
            }
        },
        other => {
            warn!(ext = other, observer, "snapshot: unknown state extension; skipping");
            None
        }
    }
}

/// Brier-score one observer against every channel in `network.channels ∪ beliefs.keys()`, excluding self-channels.
/// See [`brier_for_edge`] for the four-case rule and [`distance_to_edge`] for the distance definition. See SPEC §13.2.
fn score_observer(
    observer_alias: &str,
    beliefs: &ChannelBeliefs,
    network: &Network,
    adjacency: &Adjacency,
) -> HashMap<String, EdgeBrier> {
    let distances = adjacency.bfs_from(observer_alias);
    let mut per_channel: HashMap<String, EdgeBrier> = HashMap::new();
    let channel_identifiers: HashSet<&str> =
        network.channels.keys().chain(beliefs.keys()).map(String::as_str).collect();

    for channel_identifier in channel_identifiers {
        let ground_truth = network.channels.get(channel_identifier);
        // Self-channels: observer knows those balances exactly; out of scope.
        if let Some(c) = ground_truth
            && (c.source == *observer_alias || c.destination == *observer_alias)
        {
            continue;
        }
        let belief = beliefs.get(channel_identifier).filter(|v| !v.is_empty());
        let Some((brier, kind)) = brier_for_edge(belief, ground_truth) else { continue };
        per_channel.insert(
            channel_identifier.to_string(),
            EdgeBrier { brier, distance: distance_to_edge(ground_truth, &distances), kind },
        );
    }
    per_channel
}

/// Four-case Brier (observer has belief × edge in ground truth). `matched`: `P` from curve, `outcome = 1 if
/// amount < balance`. `phantom`: belief but no edge → `outcome = 0`. `unknown`: edge but no belief → `P = 0`. `None`
/// is the no-belief-and-no-edge cell. See SPEC §13.2.
fn brier_for_edge(
    belief: Option<&Vec<ProbabilitySample>>,
    ground_truth: Option<&Channel>,
) -> Option<(f64, EdgeBrierKind)> {
    // Strict less-than matches askrene's `P = 0 at amount ≥ ceiling` boundary; immaterial for LND's bimodal.
    let outcome = |amount: u64| ground_truth.map_or(0.0, |c| if amount < c.balance { 1.0 } else { 0.0 });
    if let Some(curve) = belief {
        let kind = if ground_truth.is_some() { EdgeBrierKind::Matched } else { EdgeBrierKind::Phantom };
        let score = mean_squared_error(curve.iter().map(|s| (s.probability, outcome(s.amount))));
        return Some((score, kind));
    }
    let amounts = linear_sweep(ground_truth?.capacity, SAMPLE_COUNT);
    if amounts.is_empty() {
        return None;
    }
    let score = mean_squared_error(amounts.iter().map(|&a| (0.0, outcome(a))));
    Some((score, EdgeBrierKind::Unknown))
}

fn mean_squared_error<I: Iterator<Item = (f64, f64)>>(pairs: I) -> f64 {
    let mut sum = 0.0;
    let mut n: u32 = 0;
    for (p, o) in pairs {
        sum += (p - o).powi(2);
        n += 1;
    }
    if n == 0 { 0.0 } else { sum / n as f64 }
}

/// `min(hops(obs, source), hops(obs, destination))`. `None` for phantom edges or endpoints in another component.
fn distance_to_edge(ground_truth: Option<&Channel>, distances: &HashMap<&str, u32>) -> Option<u32> {
    let c = ground_truth?;
    [c.source.as_str(), c.destination.as_str()].into_iter().filter_map(|n| distances.get(n).copied()).min()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(amount: u64, probability: f64) -> ProbabilitySample {
        ProbabilitySample { amount, probability }
    }

    fn test_channel(id: &str, source: &str, destination: &str, capacity: u64, balance: u64) -> Channel {
        use maestro_types::ChannelPolicy;
        use std::collections::HashMap as HMap;
        Channel {
            identifier: id.into(),
            source: source.into(),
            destination: destination.into(),
            capacity,
            balance,
            forwards_count: 0,
            closed: false,
            policy: ChannelPolicy {
                fee_base: 0,
                fee_per_million: 0,
                htlc_minimum: 1,
                htlc_maximum: 0,
                cltv_expiry_delta: 40,
                enabled: true,
                max_accepted_htlcs: 483,
                max_htlc_value_in_flight: 0,
            },
            metadata: HMap::new(),
        }
    }

    #[test]
    fn brier_for_edge_matched_case_matches_closed_form() {
        let curve = vec![sample(1, 1.0), sample(5_000_000, 0.5), sample(10_000_000, 0.0)];
        let c = test_channel("ab_f", "a", "b", 10_000_000, 5_000_000);
        let (got, kind) = brier_for_edge(Some(&curve), Some(&c)).expect("matched case yields a Brier");
        assert!((got - 0.25 / 3.0).abs() < 1e-12, "got {got}");
        assert_eq!(kind, EdgeBrierKind::Matched);
    }

    #[test]
    fn brier_for_edge_phantom_is_mean_of_p_squared() {
        let curve = vec![sample(1, 0.5), sample(100, 0.3)];
        let (got, kind) = brier_for_edge(Some(&curve), None).expect("phantom case yields a Brier");
        assert!((got - 0.17).abs() < 1e-12, "got {got}");
        assert_eq!(kind, EdgeBrierKind::Phantom);
    }

    #[test]
    fn brier_for_edge_unknown_is_fraction_of_samples_below_balance() {
        let c = test_channel("ab_f", "a", "b", 10_000_000, 5_000_000);
        let (got, kind) = brier_for_edge(None, Some(&c)).expect("unknown case yields a Brier");
        assert!((got - 0.5).abs() < 1e-12, "got {got}");
        assert_eq!(kind, EdgeBrierKind::Unknown);
    }

    #[test]
    fn brier_for_edge_unknown_with_zero_capacity_is_skipped() {
        let c = test_channel("ab_f", "a", "b", 0, 0);
        assert!(brier_for_edge(None, Some(&c)).is_none());
    }

    #[tokio::test]
    async fn recover_finishes_orphan_snapshot_dirs() {
        use tempfile::tempdir;
        let dir = tempdir().unwrap();
        let task_dir = dir.path().join("snap1");
        std::fs::create_dir_all(task_dir.join("state")).unwrap();
        std::fs::write(
            task_dir.join("topology.json"),
            br#"{"task":"snap1","timestamp":0.0,"topology":{"nodes":{},"channels":{}}}"#,
        )
        .unwrap();
        std::fs::write(task_dir.join("state/alice.clnstate"), br#"{"edges":[]}"#).unwrap();

        let finished = recover(dir.path()).await.unwrap();

        assert_eq!(finished, 1);
        assert!(dir.path().join("snap1.tar.gzip").is_file(), "orphan archived");
        assert!(!task_dir.exists(), "orphan directory removed");
    }
}
