//! End-to-end belief-snapshot test: a multi-hop run must leave each observer with learned liquidity about a remote
//! edge — one the observer is not an endpoint of.
//!
//! The fixture (`tests/fixtures/learned_liquidity/`) is a 5-node line with a tight central `n2-n3` bottleneck, so
//! 800k-sat payments to the far end can only fail AT that remote hop — populating LND Mission Control (sender `n0`)
//! and CLN askrene (sender `n1`) with a bound on an edge neither sender is an endpoint of.
//!
//! Gated behind `#[ignore]`: it needs Docker (bitcoind + LND + CLN) and takes minutes. Run with
//! `cargo test -p maestro -- --ignored`.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

const FIXTURE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/learned_liquidity/experiment.yaml");

#[test]
#[ignore = "requires Docker (bitcoind + LND + CLN); run with `cargo test -p maestro -- --ignored`"]
fn snapshot_captures_remote_learning() {
    let out = tempfile::tempdir().expect("tempdir");

    let status = Command::new(env!("CARGO_BIN_EXE_maestro"))
        .arg("conduct")
        .arg(FIXTURE)
        .arg("--output")
        .arg(out.path())
        .status()
        .expect("spawn maestro");
    assert!(status.success(), "`maestro conduct` exited with {status}");

    // <output>/learned_liquidity/<timestamp>/snapshot_after.tar.gzip
    let run_dir = sole_child(&out.path().join("learned_liquidity"));
    let snap = unpack(&run_dir.join("snapshot_after.tar.gzip"), out.path());
    let endpoints = channel_endpoints(&snap.join("topology.json"));

    // n0 (LND) sent to n4 and failed at the remote n2-n3 hop -> a Mission Control bound on an edge n0 doesn't own.
    assert!(
        lnd_learned_remote_edge(&snap.join("state/n0.lndstate"), "n0", &endpoints),
        "n0 (LND) Mission Control carries no learned bound on a remote edge — the zero-fee-limit regression"
    );
    // n1 (CLN) likewise -> an askrene ceiling tightened below capacity on an edge n1 doesn't own.
    assert!(
        cln_learned_remote_edge(&snap.join("state/n1.clnstate"), "n1", &endpoints),
        "n1 (CLN) askrene carries no learned bound on a remote edge — the zero-fee-limit regression"
    );
}

/// The single timestamped run directory under `<output>/<experiment>/`.
fn sole_child(dir: &Path) -> PathBuf {
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_dir())
        .collect();
    assert_eq!(dirs.len(), 1, "expected one run dir under {}, found {dirs:?}", dir.display());
    dirs.pop().unwrap()
}

/// Unpack `<task>.tar.gzip` under `dest`; the archive stores everything beneath a `<task>/` prefix, so return that.
fn unpack(archive: &Path, dest: &Path) -> PathBuf {
    let f = File::open(archive).unwrap_or_else(|e| panic!("open {}: {e}", archive.display()));
    let unpack_dir = dest.join("unpacked");
    tar::Archive::new(flate2::read::GzDecoder::new(f)).unpack(&unpack_dir).expect("unpack snapshot archive");
    let task = archive.file_name().unwrap().to_str().unwrap().trim_end_matches(".tar.gzip");
    unpack_dir.join(task)
}

/// `channel id -> (source node, destination node)` from the captured topology.
fn channel_endpoints(topology_json: &Path) -> HashMap<String, (String, String)> {
    let v: Value = serde_json::from_reader(File::open(topology_json).expect("open topology.json")).expect("parse");
    v["topology"]["channels"]
        .as_object()
        .expect("topology.channels object")
        .iter()
        .map(|(id, c)| {
            let s = c["source"].as_str().expect("channel.source").to_string();
            let d = c["destination"].as_str().expect("channel.destination").to_string();
            (id.clone(), (s, d))
        })
        .collect()
}

/// Is `channel` remote to `observer` — i.e. the observer is neither of its endpoints?
fn is_remote(channel: &str, observer: &str, endpoints: &HashMap<String, (String, String)>) -> bool {
    endpoints.get(channel).is_some_and(|(s, d)| s != observer && d != observer)
}

/// True iff the LND observer's Mission Control recorded a success or failure on an edge it is not an endpoint of.
fn lnd_learned_remote_edge(state: &Path, observer: &str, endpoints: &HashMap<String, (String, String)>) -> bool {
    let v: Value = serde_json::from_reader(File::open(state).expect("open lndstate")).expect("parse lndstate");
    v["edges"].as_array().expect("lndstate.edges").iter().any(|e| {
        let h = &e["history"];
        let learned = !h["success_amount"].is_null() || !h["failure_amount"].is_null();
        learned && is_remote(e["channel"].as_str().expect("edge.channel"), observer, endpoints)
    })
}

/// True iff the CLN observer's askrene bounds tightened from `[0, capacity]` on an edge it is not an endpoint of.
fn cln_learned_remote_edge(state: &Path, observer: &str, endpoints: &HashMap<String, (String, String)>) -> bool {
    let v: Value = serde_json::from_reader(File::open(state).expect("open clnstate")).expect("parse clnstate");
    v["edges"].as_array().expect("clnstate.edges").iter().any(|e| {
        let floor = e["floor"].as_u64().expect("edge.floor");
        let ceiling = e["ceiling"].as_u64().expect("edge.ceiling");
        let capacity = e["capacity_msat"].as_u64().expect("edge.capacity_msat");
        let learned = floor > 0 || ceiling < capacity;
        learned && is_remote(e["channel"].as_str().expect("edge.channel"), observer, endpoints)
    })
}
