# Maestro — Reproducibility

What to archive alongside a result, and how to re-run from the archive. Audience: future-you at defense time, reviewers who ask "can you reproduce that?"

A Maestro run is reproducible by construction — but only if you record every input. The cost of recording is small; the cost of not recording is a result you cannot defend.

---

## 1. The bundle

For every run that backs a published or claimed result, archive these eight items into a single directory:

| # | File | Source |
|---|---|---|
| 1 | `<experiment_name>.yaml` | The experiment YAML |
| 2 | `<topology_name>.graphml` | The topology file the YAML referenced |
| 3 | `manifest.json` | Hand-written; see §3 |
| 4 | `events.jsonl` | From the run directory |
| 5 | `maestro.log` | From the run directory |
| 6 | `<snapshot_task>/{topology,beliefs,brier}.json` (each) | From the run directory |
| 7 | `commit.txt` | Output of `git rev-parse HEAD` at run time |
| 8 | `images.txt` | Output of the manifest's `docker inspect` block (§3) |

The bundle is self-contained. Anyone with the bundle, a machine running Docker, and the Rust toolchain at the recorded version can re-run it (§4).

---

## 2. Why each piece

| # | Why it's necessary |
|---|---|
| 1 | The experiment definition. RNG seed, action sequence, predicates — everything the engine consumed. |
| 2 | The topology. Node aliases, channel pairs, initial balances, policies, metadata. |
| 3 | The cross-references that don't live in (1) or (2): commit hash, image digests, CLI flag values, host info. |
| 4 | The primary result. Every fact the engine observed, in time order. |
| 5 | Diagnostic context. `info`/`warn`/`error` from the run; useful when the bundle is re-examined and a behavior needs explanation. |
| 6 | Belief snapshots. Cannot be re-derived from `events.jsonl` because the backends' belief state (askrene bounds, Mission Control history) is daemon-internal and not persisted to events. |
| 7 | The exact code revision. `Cargo.toml` versions are pinned but the workspace evolves; the commit hash is the single fact that disambiguates. |
| 8 | The exact daemon binaries. Docker tags are mutable (`lightninglabs/lnd:v0.20.1-beta` can be overwritten upstream); image **digests** (`sha256:…`) are content-addressed and immutable. |

---

## 3. manifest.json

Hand-written before or right after the run. Minimum shape:

```json
{
  "experiment_name": "ba_topology_mixed_evolution",
  "experiment_file": "ba_topology_mixed_evolution.yaml",
  "topology_file":   "ba_topology.graphml",
  "seed":            29,
  "commit":          "<output of git rev-parse HEAD>",
  "cli": {
    "max_duration":        "4h",
    "confirmation_blocks": 6,
    "fund_multiplier":     2.0,
    "fund_floor":          100000000
  },
  "images": {
    "bitcoind": "bitcoin/bitcoin@sha256:<digest>",
    "cln":      "elementsproject/lightningd@sha256:<digest>",
    "lnd":      "lightninglabs/lnd@sha256:<digest>"
  },
  "host": {
    "os":            "Darwin 24.2.0",
    "docker":        "Docker version 27.3.1",
    "rustc":         "1.95.0",
    "cpu":           "Apple M-series, 14 cores",
    "ram_gib":       64
  },
  "started_at": "2026-05-21T19:16:36Z"
}
```

Get image digests with:

```bash
for tag in bitcoin/bitcoin:27.0 elementsproject/lightningd:v25.05 lightninglabs/lnd:v0.20.1-beta; do
  digest=$(docker inspect --format='{{index .RepoDigests 0}}' "$tag")
  echo "$tag  →  $digest"
done
```

Run this **after** the engine has pulled the images (the first run pulls them; subsequent ones cache locally). The digest is what guarantees reproducibility, not the tag.

---

## 4. Re-running from a bundle

```bash
# 1. Check out the recorded commit
git checkout $(cat commit.txt)

# 2. Pull the exact image digests
docker pull bitcoin/bitcoin@sha256:<digest>
docker pull elementsproject/lightningd@sha256:<digest>
docker pull lightninglabs/lnd@sha256:<digest>

# Re-tag locally so Maestro's --*-image flags can name them
docker tag bitcoin/bitcoin@sha256:<digest>        bitcoin/bitcoin:reproduce
docker tag elementsproject/lightningd@sha256:<...> elementsproject/lightningd:reproduce
docker tag lightninglabs/lnd@sha256:<...>          lightninglabs/lnd:reproduce

# 3. Re-run with the recorded flags
cargo run --release --bin maestro -- conduct \
    <experiment_file> \
    --max-duration 4h \
    --confirmation-blocks 6 \
    --fund-multiplier 2.0 \
    --fund-floor 100000000 \
    --bitcoind-image bitcoin/bitcoin:reproduce \
    --cln-image elementsproject/lightningd:reproduce \
    --lnd-image lightninglabs/lnd:reproduce
```

The output directory will carry a fresh `<utc_iso8601>`; the file contents should match the archived `events.jsonl` and snapshot triples up to the caveats in §5.

---

## 5. Known sources of non-determinism

A run that re-executes the same bundle on a different machine may diverge for reasons outside Maestro's control. Treat these as honest variance, not as a reproducibility failure.

**Wall-clock latency.** Poisson streams sample inter-arrivals deterministically from the seed-derived RNG, but the actual `pay_invoice` RPC latency depends on host CPU, Docker scheduling, and daemon internals. Two runs that issue the same payment at deterministic experiment-time `t = 1.234s` may settle at `t = 1.451s` on one machine and `t = 1.612s` on another. Effect: `payment_settled.timestamp` and downstream balance-event timestamps drift.

**Daemon-internal randomness.** CLN and LND use their own RNGs for nonces, channel IDs, and key derivations. Channel and node *aliases* (user-facing) are reproducible; daemon *identifiers* (channel_point, scid hash) are not. Effect: the daemon-identifier strings in `balance_delta.channel` differ across runs; user-facing channel aliases match.

**Container network NAT.** Docker assigns dynamic ports for daemon RPC endpoints. Functionally invisible (translation is internal), but cosmetic differences may appear in `maestro.log`.

**Gossip convergence.** Backends learn about each other through gossip. With identical inputs the convergence order is deterministic up to RPC ordering, but small timing differences can change which `channel_announcement` arrives first at any given observer. Effect: in early `events.jsonl` the order of `channel_opened` events from a single backend may differ; the set is identical.

**Docker host kernel.** Resource limits, scheduler quanta, and TCP behavior differ between macOS Docker Desktop and Linux native Docker. Effect: timing drift only, not topology or payment outcomes.

The reproducibility guarantee is: **same bundle, same code revision, same image digests → same set of attempted payments with the same source/destination/amount triples, same channel topology, same Brier *kind* assignments, and Brier scores within numerical noise.** Timestamps and daemon-side identifier strings will differ.

---

## 6. What not to archive

Keep the bundle minimal. Skip:

- The full `target/` directory (rebuildable from the commit).
- Node data volumes from the run (anonymous Docker volumes of scratch daemon state, reclaimed by `docker rm -v` on tear-down).
- Cached Docker images (re-pulled by digest).
- Cargo lock files separate from the commit (the commit pins them already).
- The full `results/` directory if it contains other unrelated runs — copy only the one timestamped subdirectory.

---

## 7. Suggested archive layout

```
result-bundle-<short-name>/
├── manifest.json
├── commit.txt
├── images.txt
├── ba_topology_mixed_evolution.yaml          # experiment
├── ba_topology.graphml                       # topology
└── run/
    ├── events.jsonl
    ├── maestro.log
    ├── snapshot_0/{topology,beliefs,brier}.json
    ├── snapshot_30m/{topology,beliefs,brier}.json
    ├── snapshot_60m/{topology,beliefs,brier}.json
    └── ...
```

Tarball it. `result-bundle-<short-name>.tar.zst` keeps well; Zstandard compresses `events.jsonl` aggressively (often 10× — repetitive JSON keys).

---

## 8. When to bundle

- Every run that backs a number in a paper, thesis chapter, or talk.
- Every run referenced in a discussion with supervisors.
- Every run you'd be embarrassed to have to re-derive from memory.

For exploratory runs, the timestamp directory under `results/` is enough. Bundles take ~30 seconds to assemble; pay it for results that matter.
