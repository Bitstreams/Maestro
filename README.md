# Maestro

<p align="center">
  <a href="https://github.com/Bitstreams/Maestro/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Bitstreams/Maestro/ci.yml?branch=main&label=CI&logo=githubactions&logoColor=white&style=flat-square" alt="CI"></a>
  <a href="https://github.com/Bitstreams/Maestro/actions/workflows/audit.yml"><img src="https://img.shields.io/github/actions/workflow/status/Bitstreams/Maestro/audit.yml?label=audit&logo=rust&style=flat-square" alt="Audit"></a>
  <a href="https://github.com/Bitstreams/Maestro/releases/latest"><img src="https://img.shields.io/github/v/release/Bitstreams/Maestro?logo=semver&logoColor=white&style=flat-square" alt="Release"></a>
  <img src="https://img.shields.io/github/license/Bitstreams/Maestro?logo=opensourceinitiative&logoColor=white&style=flat-square" alt="License">
</p>

Lightning Network experiment orchestrator. Spins up containerized CLN, LND and LDK nodes against a regtest bitcoind, drives them through a YAML-defined sequence of actions, and writes a structured event log for offline analysis.

Built for payment-channel-network research at small-to-mid scale. Verified with a 1700-node 6000-channel topology. 

## Architecture

| Crate | Role |
|---|---|
| `maestro-types`     | Core data: `Network`, `Node`, `Channel`, `ChannelPolicy`, `NetworkEvent`. Money is msat; time is `std::time::Duration`; rates are events/sec (f64). |
| `maestro-backend`   | Trait surface: `NodeBackend` (LN daemons) and `SettlementBackend` (chain). Pure traits — no impls. |
| `maestro-container` | Bollard wrapper. Plain container plumbing; no Lightning/Bitcoin knowledge. |
| `maestro-bitcoind`  | `SettlementBackend` over Bitcoin Core JSON-RPC. |
| `maestro-cln`       | `NodeBackend` for Core Lightning, over CLNRest (HTTP + Socket.IO). |
| `maestro-lnd`       | `NodeBackend` for LND, over REST/TLS + macaroon. |
| `maestro-ldk`       | `NodeBackend` for LDK, over LDK Server's gRPC API (HTTP/2 + TLS + macaroon). |
| `maestro-graph`     | GraphML → `Network` loader. Each Lightning channel is encoded as a pair of directed edges; both must be present, agree on capacity, and have balances summing to it. |
| `maestro-experiment`| YAML schema + parser + validation. Entry: `Experiment::from_file`. |
| `maestro-engine`    | Orchestration: state task, scheduler, action dispatch, alias map, container lifecycle, event log. The orchestration library the `maestro` binary drives. |
| `maestro`           | The `maestro` CLI binary — a thin `clap` wrapper exposing the `conduct` and `reprise` subcommands over `maestro-engine`. |

Backends fan events into one broadcast channel. The state task applies them to a merged `Network`; the writer drains the same stream into `events.jsonl`.

## Quick start

**Prerequisites:** Rust (recent stable), Docker. The CLI pulls these images on demand:

```
bitcoin/bitcoin:27.0
elementsproject/lightningd:v25.05
lightninglabs/lnd:v0.20.1-beta
```

(All overridable via `--bitcoind-image` / `--cln-image` / `--lnd-image`.)

LDK nodes run [LDK Server](https://github.com/lightningdevkit/ldk-server), which publishes no image. A topology with `ldk` nodes needs one built locally first (override the tag with `--ldk-image`):

```
docker build -t ldk-server:3dd35e8 https://github.com/lightningdevkit/ldk-server.git#3dd35e86bfbdec0e8485a8ab8569d7bfd83f14a6
```

Validate an experiment without spinning anything up:

```
cargo run --release --bin maestro -- conduct crates/maestro/tests/fixtures/learned_liquidity/experiment.yaml --dry-run
```

Run for real with a wall-clock cap:

```
cargo run --release --bin maestro -- conduct \
    crates/maestro/tests/fixtures/learned_liquidity/experiment.yaml \
    --max-duration 15m
```

Output lands in `./output/<experiment-name>/<utc-timestamp>/{events.jsonl, maestro.log}`.

Snapshots are computed and archived only after the run ends, so a crash leaves every one captured so far as a raw `<task>/` directory. Finish them offline — no Docker, no re-run:

```
cargo run --release --bin maestro -- reprise ./output/<experiment-name>/<utc-timestamp>/
```

## Experiment YAML

Full vocabulary in [`docs/EXPERIMENTS.md`](./docs/EXPERIMENTS.md). The shape:

```yaml
schema_version: 1
name: <identifier>
description: ...        # optional
tags: [...]             # optional
seed: <u64>
output:
  root: ./output       # optional, default shown

topology:
  source: topology.graphml

run:
  tasks:
    - name: <identifier>
      start: immediately            # or sub-map `at: <duration>` / `after: <task>`
      stop: on_completion           # or sub-map `after: <duration>` / `with: <task>`
      action:
        <action_kind>:
          # action-specific fields
```

### Actions

| Action | What it does | Required | Optional |
|---|---|---|---|
| `payment`           | One-shot if no `rate`; streaming if `rate` is set. | `source`, `destination`, `amount` (distribution) | `rate`, `count` (cap) |
| `mine_blocks`       | Mines on the settlement backend. | exactly one of `count` or `rate` | — |
| `wait`              | Sleep, honoring cancellation. | `duration` | — |
| `add_node`          | Provision a new node at runtime. | `identifier`, `implementation` | — |
| `remove_node`       | Decommission a node (container removed). | `target` | — |
| `start_node`        | Resume a stopped node — its container is kept and restarted. | `target` | — |
| `stop_node`         | `graceful` = clean daemon shutdown; `crash` = SIGKILL the container. | `target` | `mode` |
| `open_channel`      | Open a channel between two aliases. | `source`, `destination`, `capacity` | — |
| `close_channel`     | `cooperative` = mutual close; `unilateral` = force-close. | `identifier` | `kind` |
| `set_channel_policy`| Update fees/CLTV/HTLC bounds/enabled on matched channels. | `target`, exactly one policy field | — |
| `snapshot`          | Capture ground truth, per-observer probability curves, and per-(observer, edge) Brier + hop distance into a `<task>.tar.gzip` archive (`topology.json`, `state/`, `beliefs/`, `brier_scores.jsonl`); drops a `graph_snapshot` pointer into `events.jsonl`. | `target` | — |

### Targets

Anywhere a `target:` (or `source:` / `destination:`) appears:

```yaml
target: all                  # every node/channel
target: any                  # one at random (seeded)
target: alice                # specific bound alias
target:                      # AND of predicates — one entry per attribute
  implementation: cln
  degree: above 5
  capacity: between 1000000 5000000
```

### Comparison operators (in predicates)

| YAML | Relation | Applies to |
|---|---|---|
| _(implicit)_      | `x = N`               | any type |
| `equals N`        | `x = N`               | any type |
| `not N`           | `x ≠ N`               | any type |
| `above N`         | `x > N`               | numeric only |
| `below N`         | `x < N`               | numeric only |
| `at_least N`      | `x ≥ N`               | numeric only |
| `at_most N`       | `x ≤ N`               | numeric only |
| `between L H`     | `L ≤ x ≤ H`           | numeric only (sugar — expands to `at_least L` AND `at_most H`) |

### Time and rate

- **Durations** (`wait.duration`, `start.at`, `stop.after`) use [humantime](https://docs.rs/humantime): `5s`, `100ms`, `1h30m`, `1d`. Anything humantime accepts.
- **Rates** (`payment.rate`, `mine_blocks.rate`) are `<count> per <duration>`: `2 per 1s`, `30 per 1m`, `1 per 100ms`, `6 per 1h30m`. Reuses humantime for the period.

### Distributions (for `payment.amount`)

| Variant | Fields |
|---|---|
| `constant`    | (number) |
| `normal`      | `mean`, `std_dev` |
| `log_normal`  | `mu`, `sigma` |
| `uniform`     | `min`, `max` (half-open `[min, max)`) |

### Predicate attribute keys

**`NodePredicate`**: `implementation` (cln/lnd/ldk), `online` (bool), `degree`, `out_degree`, `in_degree`, `metadata` (special form — a sub-map with `key`, `value`, and optional `operator: equals|not`).

**`ChannelPredicate`**: `capacity`, `closed`, `forwards_count`, `balance`, `fee_base`, `fee_per_million`, `htlc_minimum`, `htlc_maximum`, `cltv_expiry_delta`, `enabled`, `max_accepted_htlcs`, `max_htlc_value_in_flight`, `metadata`.

## Topology (GraphML)

Each Lightning channel is two directed edges; the loader keeps them as two `Channel` records, one per direction (BOLT 7's `channel_update` is per-direction, and so is local outbound balance). Each direction needs a reverse partner; the pair must agree on `capacity` and have `balance` values summing to it. Every node carries `implementation: cln | lnd | ldk`. See [`learned_liquidity/topology.graphml`](./crates/maestro/tests/fixtures/learned_liquidity/topology.graphml) for the end-to-end test fixture; realistic topologies are generated by a separate project.

Edge attributes (loader keys): `capacity`, `balance`, `fee_base`, `fee_per_million`, `htlc_minimum`, `htlc_maximum`, `cltv_expiry_delta`, `enabled`.

## Output

`events.jsonl` is one JSON record per line; each record carries `timestamp` (seconds since experiment start, sub-second precision) flattened with the event payload tagged by `"kind": "<snake_case_name>"`.

| Event kind | Source |
|---|---|
| `experiment_started` / `experiment_stopped` | engine lifecycle |
| `bring_up_complete`                         | bring-up phase finished |
| `task_started` / `task_stopped`             | scheduler |
| `node_went_offline` / `node_came_online`    | not currently emitted; reserved |
| `channel_opened` / `channel_closed`         | backends (mappers) and engine-synthesized at bring-up |
| `balance_delta`                             | CLN settlement events; LDK balance changes between two reads of its channel list |
| `balance_set`                               | LND `local_balance` diffs + reconciliations; LDK's first read of a channel |
| `peer_connected` / `peer_disconnected`      | LND peer events |
| `policy_changed`                            | `SetChannelPolicy` action handler — one per channel the backend accepted |
| `block_mined`                               | bitcoind chain notifications |
| `graph_snapshot`                            | `Snapshot` action — pointer (`task`, `path`) to the per-task `<task>.tar.gzip` archive next to `events.jsonl` |
| `payment_attempted` / `payment_settled` / `payment_failed` / `invoice_created` | `Payment` action handler |

`maestro.log` carries the tracing-subscriber output (INFO + WARN + ERROR) for the same run.

## Snapshots

Each `snapshot` action captures into a `<task>/` directory next to `events.jsonl`, then packs it into a gzipped `<task>.tar.gzip` archive and removes the directory; `events.jsonl` carries a `graph_snapshot { task, path }` pointer to that archive so the timeline lines up. `topology.json` + `state/` are written live at capture (instant); `beliefs/` + `brier_scores.jsonl` are filled after teardown. Files share the same `task` + `timestamp` header (also recoverable from `topology.json`).

```
<run-dir>/
  events.jsonl
  <task>.tar.gzip            # gzipped archive — unpacks to the <task>/ tree below
<task>/
  topology.json             # ground truth: { task, timestamp, topology: Network }
  state/
    <observer>.{lnd,cln,ldk}state  # raw daemon model, alias-keyed — the compact generator of the curves
  beliefs/
    <observer>.json         # per-observer curves: { task, timestamp, observer, beliefs: { <channel>: [{amount,probability}, ...] } }
  brier_scores.jsonl        # one { observer, brier: { <channel>: { brier, distance, kind } } } per line
```

`timestamp` is seconds since experiment start (same clock as `events.jsonl`). `topology` is the engine's `Network` at capture time, with each backend's authoritative local-balance overlaid for internal consistency. `balance > capacity` violations are clamped to `capacity` with a `warn` — treat the warn, not the file, as the signal.

### Beliefs

Each `(amount, probability)` pair comes from the observer's daemon-side model:

- **CLN**: askrene's `(floor, ceiling)` bounds via `P = clamp((ceiling − amount) / (ceiling − floor), 0, 1)`.
- **LND**: Mission Control history through a local port of LND's bimodal estimator — source vendored at [`probability_bimodal.go`](crates/maestro-lnd/vendor/probability_bimodal.go) (tag `v0.20.1-beta`). Scale and decay-time are fetched once per snapshot via `GetMissionControlConfig` (defaults if the estimator is configured as apriori).
- **LDK**: the scorer LDK Server exports, evaluated over the channels of the observer's graph by rust-lightning's own scorer — the `lightning` crate at the version LDK Server locks. The value is `historical_estimated_payment_success_probability` with LDK's default parameters: from the channel's liquidity history, or from its live liquidity bounds where it has none.

Sweep is linear-uniform: 100 samples evenly spaced across `(0, capacity)`, i.e. `a_k = (k+1)·capacity / 101` for `k = 0..99`. Endpoints are structurally saturated (`P = 1` at 0, `P = 0` at `capacity`) so sampling them would be free wins.

### Brier + distance

`brier_scores.jsonl` is one JSON object per line, one line per observer: `{ observer, brier: { <channel>: { brier, distance, kind } } }` (`task`/`timestamp` are shared, in `topology.json`). Each Brier entry holds:

- **`brier`** (f64, [0,1]): mean squared error between the observer's per-amount probability and the ground-truth outcome `1 if amount < balance else 0`. Strict less-than matches askrene's `P = 0 at amount ≥ ceiling` boundary.
- **`distance`** (u32 or null): hop count to the nearer endpoint, `min(hops(observer, source), hops(observer, destination))`. BFS includes **closed channels** so distance survives `close_channel` — for the currently-routable view, re-derive from `topology.channels` filtered by `!closed`.
- **`kind`** (`matched` | `phantom` | `unknown`): which cell of the (observer has belief) × (edge in ground truth) 2×2 produced this entry. `matched` = both; `phantom` = observer believes in a non-existent edge (outcome = 0 everywhere; Brier = mean of P²); `unknown` = edge exists but observer has no curve (P = 0; Brier ≈ `balance/capacity`). The fourth cell (no belief, no edge) is just an absent entry. Self-channels are omitted.

**Caveat on `unknown`**: under the P = 0 convention this cell reduces to `balance/capacity` — ground-truth balance, not belief quality. Don't average across `kind` without holding the mix constant: filter to `matched` for belief quality, count `unknown` for gossip coverage.

## Development

```
cargo build --workspace
cargo test --workspace
cargo test -p maestro -- --ignored   # end-to-end belief-snapshot test (needs Docker)
cargo run --bin maestro -- conduct crates/maestro/tests/fixtures/learned_liquidity/experiment.yaml --dry-run
```

Commits follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) and branches are merged with `git merge --no-ff`, because the version is computed from the history. See [`docs/CONTRIBUTING.md`](./docs/CONTRIBUTING.md).

Code style: prefer terse, voice-bearing comments over verbose tutorials. Field names describe the value; units live in docstrings or the crate-level "money is msat" convention (the field `htlc_minimum` is msat, not `htlc_minimum_msat`).

## License

MIT. See [LICENSE](LICENSE).
