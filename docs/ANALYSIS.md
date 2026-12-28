# Maestro — Analysis

How to read Maestro's run output. Audience: anyone consuming `events.jsonl` and the snapshot triple — supervisors, collaborators, future-you. Assumes you know the SPEC vocabulary; see [`GLOSSARY.md`](GLOSSARY.md) for terms.

---

## 1. Where output lives

Per run, in the **output directory**:

```
<output.root>/<experiment_name>/<utc_iso8601>/
├── events.jsonl
├── maestro.log
└── <snapshot_task>/            # one directory per snapshot action
```

`output.root` defaults to `./output`. Each `snapshot` action writes one **`<snapshot_task>.tar.gzip`** archive at the top level of the output directory — `topology.json` + `state/` captured live, `beliefs/` + `brier_scores.jsonl` added after teardown, then the lot packed into the archive; see §3. `maestro.log` is `tracing` output, diagnostic, not for analysis.

---

## 2. events.jsonl

One JSON object per line. Full shape and producer rules in SPEC §12.1 and §4.6. Practical reminders:

- `timestamp` is `f64` seconds since experiment start. Use it as the only clock.
- Events appear in arrival order, **not sorted by timestamp**. Backend forwarders fan in concurrently. Sort before time-windowing:

  ```bash
  jq -c '.' events.jsonl | sort -t: -k2 -n   # crude but works since timestamp is first
  # or, robust:
  jq -s 'sort_by(.timestamp) | .[]' events.jsonl
  ```

- The bring-up phase (`bring_up_complete`) is the natural "t = 0 for measurement." Anything before it is provisioning noise.

### 2.1 Kind reference for analysis

Catalog of what each `kind` means in research terms, not how it's produced. Producer-side detail is in SPEC §4.6 and §10.2.

| Kind | Reading |
|---|---|
| `experiment_started` / `experiment_stopped` | Run boundary. `reason` distinguishes natural completion from `--max-duration` cutoff. |
| `bring_up_complete` | All nodes up, all topology channels open, initial policies pushed. Use as measurement t = 0. |
| `task_started` / `task_stopped` | Task windowing for subsetting. `outcome ∈ {completed, cancelled}`; `reason ∈ {natural, duration, with, master}`. |
| `block_mined` | One **per observer node**, same `(hash, height)`. Dedupe by `hash` for "blocks mined"; keep all for gossip-propagation measurement. |
| `channel_opened` / `channel_closed` | Topology delta. Engine synthesizes per-direction `channel_opened` at bring-up and at `open_channel`; backends emit further ones via gossip. |
| `peer_connected` / `peer_disconnected` | TCP-level peer events. Useful as a proxy for outage windows after `stop_node mode: crash`. |
| `balance_delta` | Signed change to outbound liquidity at `observer`'s side of `channel`. Carries `event_identifier` (CLN-side dedup key); use it to dedupe if you replay. |
| `balance_set` | Absolute outbound liquidity. Emitted on subscription startup and on reconciliation (SPEC §11.4). If you need an absolute balance trajectory, this is your anchor. |
| `policy_changed` | A `set_channel_policy` update the backend accepted for `observer`'s side of `channel`. `policy` is the full resulting policy as requested, not a gossip observation. Bring-up's initial push emits none; the graphml is the baseline. |
| `payment_attempted` → (`payment_settled` \| `payment_failed`) | One pair per attempt. Join on `attempt_identifier` (format: `run.tasks.<task>.<index>`). |
| `invoice_created` | Precedes the attempt. Indicates the destination minted an invoice for that attempt. |
| `payment_failed.reason` | Free-text, backend-specific string. Not a closed enum. Categorize by substring match. |
| `payment_settled.amount` | Settled amount, **not** amount + fees. Fees from `pay_invoice` are dropped at the event boundary; the trait return is the only source. |
| `node_went_offline` | Emitted on `stop_node` (both modes) and `remove_node` — the node's container was stopped, killed, or removed. A real outage window. |
| `node_came_online` | Emitted on `start_node`, once the resumed daemon passes its readiness probe. Pairs with `node_went_offline` to bracket a stop→start outage. |
| `graph_snapshot` | Pointer record: `{task, path}` where `path` is the `<task>` directory (relative to the output directory). Use to align Brier results with the events timeline. |

### 2.2 Common aggregates

Below, `EVENTS=path/to/events.jsonl`.

**Payment success rate.**

```bash
jq -s '[.[] | select(.kind == "payment_settled")] | length as $ok
     | [.[]  | select(.kind == "payment_attempted")] | length as $tried
     | { ok: $ok, tried: $tried, rate: ($ok / $tried) }' $EVENTS
```

**Failure reason buckets** (the free-text `reason` field; categorize by substring):

```bash
jq -r 'select(.kind == "payment_failed") | .reason' $EVENTS \
  | sed -E 's/.*FAILURE_REASON_([A-Z_]+).*/\1/; t; s/.*/OTHER/' \
  | sort | uniq -c | sort -rn
```

**Throughput per 60 s window** (settled payments only):

```bash
jq -r 'select(.kind == "payment_settled") | (.timestamp / 60 | floor)' $EVENTS \
  | sort -n | uniq -c
```

**Per-source success rate** (which nodes are getting payments through):

```bash
jq -s '
  map(select(.kind | IN("payment_attempted","payment_settled")))
  | group_by(.source)
  | map({
      source: .[0].source,
      tried: map(select(.kind == "payment_attempted")) | length,
      ok:    map(select(.kind == "payment_settled"))   | length,
    })
  | map(. + {rate: (.ok / .tried)})
' $EVENTS
```

**Payment latency** (attempted → settled, by `attempt_identifier`):

```bash
jq -s '
  map(select(.kind | IN("payment_attempted","payment_settled")))
  | group_by(.attempt_identifier)
  | map(select(length == 2))
  | map({attempt_identifier: .[0].attempt_identifier,
         latency: ((map(select(.kind == "payment_settled"))[0].timestamp) -
                   (map(select(.kind == "payment_attempted"))[0].timestamp))})
' $EVENTS
```

**Channel activity** (deltas applied per channel):

```bash
jq -r 'select(.kind == "balance_delta") | .channel' $EVENTS \
  | sort | uniq -c | sort -rn | head -20
```

### 2.3 Absolute balance trajectory

`balance_delta` accumulates; `balance_set` is absolute. To reconstruct a channel's outbound balance at any time `t`:

1. Find the most recent `balance_set` for `(observer, channel)` with `timestamp ≤ t`. Call its value `B₀` at time `t₀`.
2. Sum `balance_delta.delta` for `(observer, channel)` events in `(t₀, t]`.
3. The reconstructed balance is `B₀ + Σ deltas`.

If no `balance_set` exists for a channel in the events stream, the events file alone is insufficient. Two fallbacks:

- Read absolute balance from the nearest `topology.json` snapshot (its `channels[id].balance`).
- Force a reconciliation by inserting a `wait` + a subsequent task that triggers backend activity — reconciliations are not on-demand from the user side.

In runs where backends don't emit an initial `balance_set` at subscription (SPEC §8.2 contract, occasionally not honored in practice), expect to rely on the topology snapshot for an anchor.

### 2.4 Aligning events with snapshots

Each `snapshot` action emits a `graph_snapshot { task, path }` record. Use `task` (the action's task name) as the join key. The snapshot triple shares a `timestamp` header equal to (or within milliseconds of) the `graph_snapshot` event's `timestamp`.

Typical alignment:

```bash
# All snapshot pointers, in order
jq -c 'select(.kind == "graph_snapshot") | {task, timestamp, path}' $EVENTS
```

Then for each `task`, unpack `<output-dir>/<task>.tar.gzip` (see §3 for layout: `topology.json`, `beliefs/<observer>.json`, `brier_scores.jsonl`, and the raw `state/` files).

---

## 3. Snapshot archive

For each `snapshot` action, a gzipped tarball `<output-dir>/<task>.tar.gzip` that unpacks to:

```
<task>/
├── topology.json                   # ground truth at capture time
├── state/
│   └── <observer>.{lnd,cln,ldk}state  # raw learned model per observer, alias-keyed (the compact generator)
├── beliefs/
│   └── <observer>.json             # per-observer belief curves (the large half)
└── brier_scores.jsonl              # one {observer, brier} object per line (the small half)
```

`topology.json` and `state/` are written live at capture (instant, no per-edge compute). `beliefs/` and `brier_scores.jsonl` are filled **after teardown** — the engine expands each `.{lnd,cln,ldk}state` into curves and Brier-scores it then, streaming one observer at a time so memory stays bounded (SPEC §12.2). Once they're written, the whole `<task>/` directory is packed into `<task>.tar.gzip` and the directory is removed. `topology.json` and the per-observer `beliefs/` files carry `task` and `timestamp` headers from the same `Instant`; `brier_scores.jsonl` lines omit them (shared, in `topology.json`).

That post-teardown pass runs once, after the whole experiment — so a crash at any point leaves every snapshot captured so far as a bare `<task>/` directory (no `<task>.tar.gzip` beside it); recover those offline with `maestro reprise` (see §3.7).

### 3.0 Reading the archive

Unpack first, then read any file:

```bash
tar xzf <task>.tar.gzip            # → <task>/{topology.json,state/,beliefs/,brier_scores.jsonl}
jq '.beliefs | keys | length' <task>/beliefs/<observer>.json
```

In Python, read straight from the archive — no temp files:

```python
import json, tarfile
with tarfile.open(f"{task}.tar.gzip") as t:
    # beliefs are per-observer (large) — read just the one you need
    beliefs = json.load(t.extractfile(f"{task}/beliefs/{observer}.json"))["beliefs"]
    # brier_scores.jsonl is small — one {observer, brier} per line; read them all at once
    brier_by_observer = {r["observer"]: r["brier"]
                         for r in map(json.loads, t.extractfile(f"{task}/brier_scores.jsonl"))}
brier = brier_by_observer[observer]
```

The raw `.{lnd,cln,ldk}state` files are retained inside the archive and keyed by topology channel alias, so after unpacking the curves can be re-derived offline with the same functions (`maestro_lnd::beliefs_from_state` / `maestro_cln::beliefs_from_state` / `maestro_ldk::beliefs_from_state`) and joined straight to `topology.json` — no alias map, no re-running the fleet. `state/` is the irreducible capture; `beliefs/` and `brier_scores.jsonl` are derived.

### 3.1 topology.json

```json
{
  "task": "<task>",
  "timestamp": <f64>,
  "topology": {
    "nodes":    { "<alias>": { "implementation": ..., "online": ..., "<metadata>": ... } },
    "channels": { "<alias>": { "source": ..., "destination": ..., "capacity": ...,
                               "balance": ..., "closed": ..., "policy": {...},
                               "<metadata>": ... } }
  }
}
```

`balance` is the **authoritative** value at capture time — the snapshot action overlays `local_channel_balances()` from every backend onto the engine's cached `Network`. If you see `balance > capacity`, the engine clamped to `capacity` and logged a warning (SPEC §7.11); treat the warning, not the file, as the signal.

Each Lightning channel is two `channels` entries; the partner is the unique one with swapped `source`/`destination`.

### 3.2 beliefs/&lt;observer&gt;.json

One file per observer — the belief curves, the large half of the snapshot (kept per-observer so you load only the ones you need):

```json
{
  "task": "<task>",
  "timestamp": <f64>,
  "observer": "<observer>",
  "beliefs": {
    "<channel>": [
      { "amount": <u64>, "probability": <f64> },
      ...                            // 100 samples per channel
    ]
  }
}
```

`beliefs`: 100 amounts per channel on the shared linear sweep (SPEC §13.1); endpoints (`0`, `capacity`) are excluded as structurally saturated. CLN curves come from askrene's per-direction `(floor, ceiling)` bounds, LND from the bimodal estimator over Mission Control history, LDK from rust-lightning's scorer over the scores LDK Server exports — all on the same grid, so cross-implementation comparison is by sample index.

### 3.3 brier_scores.jsonl

One JSON object per line, one line per observer — the small half, aggregated into a single file so you read every observer's scores in one extraction (and `jq` streams it natively). `task`/`timestamp` are shared and live in `topology.json`.

```json
{ "observer": "<observer>", "brier": { "<channel>": { "brier": <f64>, "distance": <u32|null>, "kind": "matched|phantom|unknown" } } }
```

`brier`: mean squared error over the 100-sample grid. `distance` is hop count from observer to the nearer endpoint, BFS over **all** channels (closed included) — survives `close_channel`. `kind` partitions the (has-curve × edge-exists) table; see SPEC §13.2.

### 3.4 Brier interpretation

**Filter to `matched` for belief quality.** That's the only kind that measures whether the observer's curves track ground truth. Mean Brier across `matched` entries is the headline "how well do observers estimate liquidity?" number.

**`phantom` measures gossip noise.** Observer has a curve for a channel that doesn't exist in ground truth. Brier reduces to `mean P²`; high `phantom` Brier means the observer is confident about non-existent edges.

**`unknown` is a gossip-coverage metric, not a belief metric.** Observer has no curve for an existing channel. Under the `P = 0` convention, Brier reduces to ≈ `balance / capacity` — dominated by ground-truth balance, not by observer accuracy. **Do not average `unknown` Brier across channels with different balance distributions.** Count `unknown` entries instead.

**Do not average across kinds without holding the mix constant.** A run with more `phantom` entries will look worse on overall mean Brier even if `matched` quality is identical.

### 3.5 Brier-over-time series

For a `Wait` + `Snapshot` loop producing N snapshots:

```bash
# brier_scores.jsonl already has one line per observer, so jq streams it directly (per task):
jq -c '{
  observer: .observer,
  mean_matched: ([.brier[] | select(.kind == "matched") | .brier] | add / length),
  n_matched:    [.brier[] | select(.kind == "matched")] | length,
  n_phantom:    [.brier[] | select(.kind == "phantom")] | length,
  n_unknown:    [.brier[] | select(.kind == "unknown")] | length,
}' <task>/brier_scores.jsonl | jq -s '.'
# Over time: repeat per task and tag each row with that task's `timestamp` from its topology.json.
```

Bucketed by `(timestamp, observer)`, this gives you the drift trajectory. Hold the kind mix constant when comparing across snapshots — if the topology changed between snapshots (`open_channel`, `close_channel`, `add_node`), the mix moves and the headline number drifts for reasons other than belief quality.

### 3.6 Joining beliefs with ground truth

For one `(observer, channel)`:

- `beliefs/<observer>.json` `.beliefs[channel]` gives `[(amount_k, P_k)]_{k=0..99}`.
- `topology.json.channels[channel].balance` gives ground-truth `B`.
- Outcome at sample `k`: `1 if amount_k < B else 0` (strict less-than matches askrene's `P = 0 at amount ≥ ceiling` boundary).
- Brier per sample: `(P_k - outcome_k)²`. Mean over `k` = the channel's `brier` on that observer's line in `brier_scores.jsonl`.

The strict inequality matters at the boundary. If you re-derive Brier from beliefs + topology, use `<` not `≤`.

### 3.7 Recovering an interrupted run

Belief curves are computed and archived only after the *whole* experiment finishes — the post-teardown pass (SPEC §12.2). So a run that crashes, OOMs, or is killed at any point leaves every snapshot it captured on disk as a bare `<task>/` directory, never compressed. Finish them offline — no Docker, no re-run of the experiment:

```bash
maestro reprise <run-dir>
```

Point it at the **run directory** — `<output.root>/<experiment>/<timestamp>/`, the one holding `events.jsonl` — not the output root. It scans that directory's immediate children, treats every `<task>/` that still holds a `topology.json` as unfinished (a finished task is a `<task>.tar.gzip` with no directory beside it), and replays the same belief pass + archive over each, logging discovery, per-task progress, and a `finished=N total=M` summary. Pointing it one level too high finds nothing and reports `total=0`.

It is safe to re-run. A `<task>/` directory is removed only after its archive is fully written, so if `reprise` itself is interrupted, run it again: it picks up the directories still present and overwrites any half-written archive.

---

## 4. Pitfalls

**Event ordering.** Sort by `timestamp` before any windowed analysis. Arrival order is concurrent fan-in, not monotonic.

**Block deduplication.** `block_mined` appears once per observer. To count blocks, dedupe by `hash`. To measure propagation lag, keep all and group by `hash`.

**Payment fees.** `payment_settled` carries `amount` (the requested amount), not amount + fees. If you need fees, the only source today is the `tracing` log at `info` level. Surfacing fees as an event field is an open issue; until then, do not compute fee statistics from `events.jsonl`.

**Cancellation outcome.** A `task_stopped` with `outcome: cancelled, reason: master` means the run hit `--max-duration`. Cancelled streaming actions have published partial output; don't drop their events.

**Balance set absent.** Some runs contain zero `balance_set` events because reconciliation never fired (no broadcast lag observed) and the subscription-startup `BalanceSet` was lost or never emitted. If you need an absolute anchor and none exists, fall back to the nearest snapshot's `topology.json`.

**Snapshot mix instability.** Brier kind distribution depends on the topology and on each observer's gossip view at capture time. If you take snapshots before and after a topology mutation, the kind mix shifts. Always report `(matched_count, phantom_count, unknown_count)` alongside any aggregate Brier number.

**`attempt_identifier` is engine-side.** The format `run.tasks.<task>.<index>` is stable for a single run but not across runs. Don't use it as a primary key in cross-run analyses; join on `(run_id, attempt_identifier)` if pooling.
