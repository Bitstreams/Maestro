# Maestro — Specification

Design contract for Maestro. Audience: contributors and maintainers. User-facing documentation lives in [`../README.md`](../README.md).

This document is descriptive of current code and normative of intent. Where they disagree, the disagreement is a defect — fix the code or revise the spec, not both at once. Known disagreements are tracked as GitHub issues.

---

## 1. Scope

Maestro accepts a YAML experiment definition (§5) and a GraphML topology (§6), brings up containerized BOLT-spec daemons against a regtest bitcoind, drives them through a scheduled sequence of actions (§7), and emits a structured event log plus optional belief snapshots (§12).

In scope: the domain model, both schemas, action semantics, the backend trait contract, and orchestration. Non-goals are enumerated in §14.

---

## 2. Conventions

### 2.1 Units

| Quantity | Unit | Type |
|---|---|---|
| Money | millisatoshi | `u64`; `i64` for signed deltas |
| Time | as specified | `std::time::Duration` |
| Rate | events per second | `f64` |

Field names do not carry `_msat` suffixes. The unit is documented at the crate level.

### 2.2 Identifiers

User-facing identifiers — node aliases, channel aliases, task names — match `[a-z_][a-z0-9_]*` and must not equal any reserved keyword.

Reserved keywords: `all`, `any`, `none`, `immediately`, `on_completion`.

Shape is validated at every YAML and GraphML read site through a single serde adapter.

Daemon-generated identifiers (CLN's hex `nodeid`, BOLT short-channel-ids, LND's `channel_point`) are not a typed concept above the backend layer. They are confined to `AliasMap` (§9).

### 2.3 Closed sets

`Implementation`, `Close`, `StopMode`, `Comparison`, `Distribution`, `Action`, `NodeTarget`/`ChannelTarget`, `NodePredicate`/`ChannelPredicate`, and `NetworkEvent` are closed Rust enums. Admitting unknown variants at parse time is forbidden; adding a variant is a spec change.

### 2.4 Naming

Engine-layer field names follow BOLT 2 / BOLT 7 vocabulary (minus the unit suffix). YAML field names match. Above `Node.implementation`, the user-facing schema is implementation-agnostic.

### 2.5 YAML style

Block style throughout. Flow-style mappings (`{ key: value }`) appear in no example, fixture, or generated output.

### 2.6 Determinism

All randomness derives from a single `seed: u64` in the experiment file through `SeedRegistry` (§5.7). A complete run is reproducible given the same seed, experiment, topology, and code revision (§2.7). Wall-clock dependencies (Poisson inter-arrivals) are scheduled in experiment time, not real time, where the action handler controls dispatch.

### 2.7 Versioning & build provenance

The version identifies the exact build, so any run traces back to its source revision (§2.6). It is *derived* from the commit history, never hand-edited; [`CONTRIBUTING.md`](CONTRIBUTING.md) says how commits are written and branches merged so that it comes out right.

**Derivation.** `build.rs` folds the Conventional-Commit history into a semver, oldest→newest along first parents. Each commit on that line counts once, as the biggest change among the commits it brings in (itself and, for a merge commit, the merged branch): `feat` bumps minor, `fix` bumps patch, and a breaking change (`!` after the type, or a `BREAKING CHANGE:` / `BREAKING-CHANGE:` footer) bumps major and resets the lower fields. Other types (`docs`, `chore`, `refactor`, `perf`, `style`, `ci`, …) don't move the number. This is the Conventional Commits spec's defined mapping; presets that additionally bump `perf` (e.g. semantic-release's Angular) are not followed. The manifests state no version; a build outside a git checkout reports `0.0.0`.

**Stamp.** On a branch other than the default one, the branch name is added as a SemVer pre-release, e.g. `0.8.0-ldk` (characters outside `[0-9A-Za-z-]` become `-`). The default branch is the one `refs/remotes/origin/HEAD` names; where that ref is missing or no branch is checked out, nothing is added. The short commit is appended — `-dirty` when the tracked tree differs from `HEAD` — giving e.g. `0.8.0 (a1b2c3d)`. It is reported by `maestro --version` and logged at run start (`maestro starting`), so every `maestro.log` records the build that produced it. `build.rs` runs at build time on the builder; only the resulting string ships in the binary, not the script.

**CI / deploy.** Because the derivation walks the full log, CI checks out complete history (`fetch-depth: 0`); a shallow clone emits a build warning and would otherwise undercount. On a successful deploy, CI reads the semver back out of the built binary and tags the released commit `v<semver>` (lightweight), skipping when that tag already exists (version unchanged since the last deploy). Tags are markers only — the derivation ignores them.

---

## 3. Architecture

Eleven crates, acyclic.

| Crate | Depends on |
|---|---|
| `maestro-types` | — |
| `maestro-container` | — |
| `maestro-backend` | `maestro-types` |
| `maestro-experiment` | `maestro-types` |
| `maestro-graph` | `maestro-types` |
| `maestro-bitcoind` | `maestro-types`, `maestro-backend`, `maestro-container` |
| `maestro-cln` | `maestro-types`, `maestro-backend`, `maestro-container` |
| `maestro-lnd` | `maestro-types`, `maestro-backend`, `maestro-container` |
| `maestro-ldk` | `maestro-types`, `maestro-backend` |
| `maestro-engine` | all above |
| `maestro` (CLI binary) | `maestro-engine`, `maestro-backend`, `maestro-container`, `maestro-experiment`, `maestro-graph`, `maestro-types` |

The `maestro` binary lives in its own `maestro` crate — a thin CLI wrapper (subcommands `conduct` and `reprise`) over the `maestro-engine` library.

Rust edition 2024, MSRV 1.95. Workspace dependencies are pinned to exact versions for backend reproducibility.

---

## 4. Domain model

Defined in `maestro-types`. No I/O. No async.

### 4.1 Closed enums

```rust
enum Implementation { Cln, Lnd, Ldk }
enum Close          { Cooperative, Unilateral }   // default Cooperative
enum StopMode       { Graceful, Crash }           // default Graceful
```

Adding a backend requires a new `Implementation` variant and a matching impl crate.

### 4.2 Node

```rust
struct Node {
    identifier: String,
    implementation: Implementation,
    online: bool,
    metadata: HashMap<String, String>,
}
```

Invariants:

- `identifier` is shape-valid (§2.2) and equals the key under which the `Node` is stored in `Network.nodes`.
- `metadata` keys are disjoint from the built-in attribute names `identifier`, `implementation`, `online`.

### 4.3 ChannelPolicy

```rust
struct ChannelPolicy {
    fee_base: u32,
    fee_per_million: u32,
    htlc_minimum: u64,
    htlc_maximum: u64,
    cltv_expiry_delta: u16,
    enabled: bool,                  // !(BOLT 7 disable bit)
    max_accepted_htlcs: u16,        // BOLT 2 caps at 483
    max_htlc_value_in_flight: u64,
}
```

The first six fields are mutable at runtime via `SetChannelPolicy` (§7.10); a `PolicyChange` is one of them with its new value. The last two are immutable after channel open.

### 4.4 Channel

```rust
struct Channel {
    identifier: String,
    source: String,
    destination: String,
    capacity: u64,
    balance: u64,                   // outbound liquidity at source
    forwards_count: u64,
    closed: bool,
    policy: ChannelPolicy,
    metadata: HashMap<String, String>,
}
```

A `Channel` represents **one direction** of a BOLT payment channel. A complete payment channel is two `Channel` records.

Invariants:

- `identifier` is shape-valid and equals the key under which the `Channel` is stored in `Network.channels`.
- `balance ≤ capacity`. Violations are clamped to `capacity` with a warning, not rejected.
- **Pairing.** For every `c ∈ Network.channels` there exists exactly one `c' ∈ Network.channels` with `c'.source = c.destination` and `c'.destination = c.source`.
- `c.capacity = c'.capacity`.
- At load time, `c.balance + c'.balance = c.capacity` exactly. Runtime drift via `BalanceDelta` is permitted.
- `c.policy` and `c'.policy` are independent.
- `metadata` keys are disjoint from `identifier`, `source`, `destination`, `capacity`, `balance`, `forwards_count`, `closed`, `policy`.

Pairing is by `(source, destination)` swap. No naming convention links paired identifiers.

### 4.5 Network

```rust
struct Network {
    nodes: HashMap<String, Node>,
    channels: HashMap<String, Channel>,
}
```

The **active subgraph** is the projection where every node has `online = true` and every channel has `closed = false` with both endpoints in the active node set.

Public methods:

```rust
fn is_channel_active(&self, c: &Channel) -> bool
fn out_degree(&self, node: &str) -> u32
fn in_degree(&self, node: &str)  -> u32
fn degree(&self, node: &str)     -> u32      // distinct payment channels, = out_degree under pairing
fn apply(&mut self, event: &NetworkEvent)
```

`apply` is idempotent for every variant except `BalanceDelta`. Producers may not replay deltas; consumers must tolerate redundant non-delta events.

No derived attributes are cached. Degree, active subgraph, and other projections are computed on demand.

### 4.6 NetworkEvent

Closed enum, externally tagged on serialization via `kind: <snake_case>`.

```rust
enum NetworkEvent {
    NodeWentOffline   { observer, node },
    NodeCameOnline    { observer, node },
    ChannelOpened     { observer, channel, source, destination, capacity },
    ChannelClosed     { observer, channel },
    BalanceDelta      { observer, channel, delta: i64 },
    BalanceSet        { observer, channel, balance: u64 },
    PeerConnected     { observer, peer },
    PeerDisconnected  { observer, peer },
    PolicyChanged     { observer, channel, policy },
    BlockMined        { observer, hash, height: u64 },
    GraphSnapshot     { observer, task, path },
    PaymentAttempted  { observer, source, destination, amount, attempt_identifier },
    PaymentSettled    { observer, source, destination, amount, attempt_identifier },
    PaymentFailed     { observer, source, destination, amount, reason, attempt_identifier },
    InvoiceCreated    { observer, destination, amount, attempt_identifier },
    ExperimentStarted { observer, name, seed },
    ExperimentStopped { observer, reason },
    BringUpComplete   { observer, nodes, channels },
    TaskStarted       { observer, task },
    TaskStopped       { observer, task, outcome, reason },
}
```

Contract:

- Every variant carries `observer`: the alias of the entity that reported the fact. Engine-emitted events use the literal `"engine"`.
- Every channel-bearing variant refers to exactly one direction of a payment channel.
- `BalanceSet` is absolute. `BalanceDelta` is incremental; lossy delivery is recovered through reconciliation (§11.4).
- Producers:
  - Engine: `Experiment*`, `BringUpComplete`, `Task*`, `GraphSnapshot`, `NodeWentOffline` on `RemoveNode`.
  - Backends: every channel/peer/balance/block event.
  - Action handlers: payment lifecycle events; `PolicyChanged` on `SetChannelPolicy` (§7.10).

One enum, one stream. No parallel `NodeEvent` or `Observation` type.

---

## 5. Experiment schema

Defined in `maestro-experiment`. Current schema version: `1`.

Entry point:

```rust
Experiment::from_file(path) -> Result<Experiment, LoadError>
```

`from_file` is the only public construction path.

### 5.1 Top-level

```yaml
schema_version: 1
name: <identifier>
description: <string>      # optional
tags:                      # optional
  - <string>
seed: <u64>
output:
  root: <path>             # default ./output
topology:
  source: <path>           # relative to the experiment file's directory
run:
  tasks:
    - <Task>
    - ...
```

```rust
struct Experiment {
    schema_version: u32,
    name: String,
    description: Option<String>,
    tags: Vec<String>,
    seed: u64,
    output: Output,
    topology: TopologyRef,
    run: Run,
}
```

The run output directory is `<output.root>/<name>/<utc_iso8601>/`. The timestamp is resolved at engine startup. No template placeholders are supported in paths.

### 5.2 Task

```yaml
- name: <identifier>
  start: <Start>           # default: immediately
  stop:  <Stop>            # default: on_completion
  action: <Action>
```

```rust
enum Start {
    Immediately,
    At(Duration),           // absolute experiment time
    After(String),          // task name; fires when the named task stops
}

enum Stop {
    OnCompletion,
    After(Duration),        // max-runtime cap from this task's start
    With(String),           // task name; fires when the named task stops
}
```

`Stop::After` is a cap, not a delay. For a delay before a downstream task fires, use `Start::At` on the downstream task.

Durations parse via `humantime` (`5s`, `100ms`, `1h30m`, `1d`).

### 5.3 Actions

Closed set of eleven variants.

| YAML key | Type | Summary |
|---|---|---|
| `payment` | `Payment` | HTLC payment; one-shot or Poisson stream |
| `mine_blocks` | `MineBlocks` | Block production; one-shot or Poisson stream |
| `wait` | `Wait` | Sleep, honoring cancellation |
| `add_node` | `AddNode` | Provision a new daemon at runtime |
| `remove_node` | `RemoveNode` | Decommission a daemon (volume destroyed) |
| `start_node` | `StartNode` | Resurrect a stopped daemon (volume preserved) |
| `stop_node` | `StopNode` | Stop a daemon (`graceful` or `crash`) |
| `open_channel` | `OpenChannel` | Open a directed channel |
| `close_channel` | `CloseChannel` | Close one direction; partner observes via event stream |
| `set_channel_policy` | `SetChannelPolicy` | Mutate fee/HTLC/CLTV/enabled on matched channels |
| `snapshot` | `Snapshot` | Capture ground truth + observer beliefs + Brier |

Per-action shape, YAML form, and runtime contract are in §7.

### 5.4 Targets

```rust
enum NodeTarget {
    Keyword(TargetKeyword),
    Identifier(String),
    Match(Vec<NodePredicate>),
}
// ChannelTarget has the identical shape with ChannelPredicate.

enum TargetKeyword { All, Any }
```

YAML forms:

```yaml
target: all
target: any
target: alice
target:
  degree: above 10
  implementation: cln
```

- `all` and `any` parse identically; the action handler distinguishes them (`Payment.source: any` samples one per firing; `SetChannelPolicy.target: all` applies to every match).
- `Match` is a conjunction (AND) of one predicate per attribute key. No `or`, no `not` at the map level. Disjunction is expressed by listing additional tasks.
- All target/action semantic interpretation lives in action handlers (§7), not in the schema validator.

### 5.5 Predicates

Closed enums, one variant per known attribute. Type checking is done at parse time.

```rust
enum NodePredicate {
    Implementation { comparison, value: Implementation },
    Online         { comparison, value: bool },
    Degree         { comparison, value: u32 },
    OutDegree      { comparison, value: u32 },
    InDegree       { comparison, value: u32 },
    Metadata       { key: String, comparison, value: String },
}

enum ChannelPredicate {
    Capacity, Closed, ForwardsCount, Balance,
    FeeBase, FeePerMillion, HtlcMinimum, HtlcMaximum,
    CltvExpiryDelta, Enabled, MaxAcceptedHtlcs, MaxHtlcValueInFlight,
    Metadata { key, comparison, value: String },
}

enum Comparison { Equals, NotEquals, Above, Below, AtLeast, AtMost }
```

YAML word-operator syntax (no symbols):

```yaml
- degree: above 10
- implementation: cln                # implicit equals
- enabled: true
- fee_per_million: at_least 250
- capacity: between 1000000 5000000
- metadata:
    key: region
    value: us-east
```

- `above`, `below`, `at_least`, `at_most` are valid only on numeric attributes.
- `equals` and `not` are valid on any attribute.
- `between L H` is parser sugar; it expands to two AND-joined predicates (`at_least L` and `at_most H`) on the same attribute.
- Unrecognized attribute keys fall through to `Metadata` lookup (string comparison only).

Per-direction attributes (`fee_base`, `enabled`, `balance`, etc.) need no direction qualifier; each `Channel` is already one direction. A predicate that matches both halves of a paired channel returns both as independent target entries.

### 5.6 Distributions

```rust
enum Distribution {
    Constant(f64),
    Normal     { mean: f64, std_dev: f64 },
    LogNormal  { mu: f64, sigma: f64 },
    Uniform    { min: f64, max: f64 },        // half-open [min, max)
}
```

YAML:

```yaml
amount:
  log_normal:
    mu: 16.1
    sigma: 0.5
```

`Distribution::sample` returns the raw draw. Callers that require positivity clamp at sample time.

### 5.7 Seed registry

```rust
struct SeedRegistry { master: u64 }

impl SeedRegistry {
    fn new(master: u64) -> Self;
    fn rng_for(&self, path: &str) -> impl RngCore;
}
```

Each consumer obtains a sub-RNG seeded by `BLAKE3(master_seed ‖ stable_path)`. Path strings are stable for the lifetime of a task's identity; restructuring tasks reseeds them.

### 5.8 Validation

The validator runs schema-internal consistency checks only. Action-target semantic checks that depend on runtime network state (identifier existence, predicate hit count) are deferred to action handlers.

Rules:

1. `schema_version` equals the current schema version (1).
2. Task names are pairwise distinct within `run.tasks`.
3. Task names are shape-valid.
4. Every `start.after` and `stop.with` reference names an existing task.
5. The `start.after` dependency graph is acyclic.
6. `Distribution` parameters are finite; `std_dev > 0`; `min < max` for `Uniform`.
7. `Payment`: `source` and `destination` are not `all`; `count` requires `rate`; streaming with no `count` and `Stop::OnCompletion` is forbidden.
8. `MineBlocks`: exactly one of `count` or `rate` is set.
9. `SetChannelPolicy`: exactly one policy field is set.

---

## 6. Topology schema

Defined in `maestro-graph`. GraphML, parsed via `roxmltree`. Entry point:

```rust
maestro_graph::load_file(path) -> Result<Network, LoadError>
```

### 6.1 Required attributes

- Node: `implementation` ∈ `{cln, lnd, ldk}`.
- Edge: `capacity` (`u64`).

### 6.2 Optional attributes and defaults

| Attribute | Type | Default |
|---|---|---|
| `online` (node) | bool | `true` |
| `balance` | `u64` | `capacity / 2` |
| `closed` | bool | `false` |
| `forwards_count` | `u64` | `0` |
| `fee_base` | `u32` | `1000` |
| `fee_per_million` | `u32` | `1` |
| `htlc_minimum` | `u64` | `1` |
| `htlc_maximum` | `u64` | `0` |
| `cltv_expiry_delta` | `u16` | `40` |
| `enabled` | bool | `true` |
| `max_accepted_htlcs` | `u16` | `483` |
| `max_htlc_value_in_flight` | `u64` | `0` |

Any other attribute key lands in `metadata: HashMap<String, String>`. Reserved keys that would collide with built-in fields are rejected at load time.

### 6.3 Constraints

Every Lightning channel is represented by exactly two GraphML edges, one per direction. The loader enforces:

1. No self-loops.
2. `directed="false"` edges are rejected.
3. For every edge `(s → d)` there is exactly one edge `(d → s)`.
4. Paired edges agree on `capacity`.
5. `balance(forward) + balance(reverse) = capacity` exactly.
6. `balance ≤ capacity` per edge.
7. Channel identifiers are pairwise distinct.

Dynamic-topology events nested inside GraphML entities are not parsed or acted on.

---

## 7. Action runtime contracts

For each action: the type, the YAML form, the engine's behavior when the action fires, and the events the action causes to appear in the stream. Per-action failures are logged and the action returns `Completed`; no single action failure aborts the experiment.

### 7.1 Payment

```rust
struct Payment {
    source: NodeTarget,
    destination: NodeTarget,
    amount: Distribution,
    rate: Option<f64>,
    count: Option<u32>,
}
```

```yaml
payment:
  source: any
  destination: any
  amount:
    log_normal:
      mu: 16.1
      sigma: 0.5
  rate: 1 per 1s       # optional
  count: 500           # optional
```

Behavior:

- `rate = None` → one firing.
- `rate = Some(λ)` → Poisson stream with inter-arrival `Exp(λ)`, capped by `count` (if set) and by task stop conditions.

Per firing:

1. Resolve `source` and `destination` to one node each. `any` and predicate-match sample one per firing from the active node set via the task's RNG.
2. Sample `amount` from the distribution and clamp to non-negative integer msat.
3. On the destination backend: `new_invoice(amount)`. Emit `InvoiceCreated`.
4. Emit `PaymentAttempted`.
5. On the source backend: `pay_invoice(invoice)`. Emit `PaymentSettled { fees }` on Ok, `PaymentFailed { reason }` on Err.

Per-firing errors do not interrupt the stream.

Streaming dispatches each `pay_invoice` on a spawned task so a slow settlement doesn't gate the next inter-arrival, but in-flight payments are capped (`MAX_INFLIGHT_PAYMENTS`): at the cap the dispatch loop backpressures (waits for a slot) before spawning the next. Without it, slow pays — large amounts or MPP that exhaust pathfinding to the client timeout — pile up unbounded and saturate the host: hundreds of simultaneous pathfinds stall the runtime and drop daemon event streams. Under the cap the Poisson schedule is unaffected.

### 7.2 MineBlocks

```rust
struct MineBlocks {
    count: Option<u32>,
    rate:  Option<f64>,
}
// Exactly one of count or rate is set; enforced at parse time.
```

```yaml
mine_blocks:
  count: 6
# or
mine_blocks:
  rate: 1 per 10s
```

Behavior:

- `count` → mine N blocks back-to-back via `SettlementBackend::mine_blocks(n, None)`.
- `rate` → Poisson loop of `mine_block(None)` calls until cancelled.

Each block emits a `BlockMined` event (produced by the settlement backend's polling loop, not the action handler).

### 7.3 Wait

```rust
struct Wait { duration: Duration }
```

```yaml
wait:
  duration: 30s
```

Sleeps for `duration`. Emits no events. Returns `Cancelled` on master/task cancellation.

### 7.4 AddNode

```rust
struct AddNode {
    identifier: String,
    implementation: Implementation,
}
```

```yaml
add_node:
  identifier: dave
  implementation: cln
```

Behavior:

1. `factory.provision(identifier, implementation)` → container + daemon.
2. `backend.identifier()` → daemon public key.
3. `aliases.bind_node(identifier, public_key)`.
4. Register backend; spawn its `subscribe_events` forwarder into the broadcast.

`identifier` collision with an existing node is a runtime error.

### 7.5 RemoveNode

```rust
struct RemoveNode { target: NodeTarget }
```

For each resolved target:

1. Drop the backend handle from the registry.
2. `factory.decommission(alias)` — container removed, volume destroyed.
3. Emit `NodeWentOffline { observer: alias, node: alias }`.

### 7.6 StartNode

```rust
struct StartNode { target: NodeTarget }
```

For each resolved target that is not currently registered: `factory.start(alias, implementation)` with the implementation from `Network.nodes[alias]`. `start` resumes the node's existing container — kept (stopped) by a prior `StopNode` — via `docker start`, waits for its readiness probe, and reconnects the backend, so the daemon resumes from the same on-disk state. If no container exists for the alias (never added, or removed by `RemoveNode`), `start` falls back to `provision`. On success, the alias is re-bound to its (stable) public key and `NodeCameOnline { observer: alias, node: alias }` is emitted.

### 7.7 StopNode

```rust
struct StopNode {
    target: NodeTarget,
    mode:   StopMode,            // default Graceful
}
```

For each resolved target:

- `Graceful`: `backend.stop(Graceful)` (daemon RPC stop), then `factory.graceful_stop(alias)` — **stop** the container but keep it and its volume, so a later `StartNode` resumes the same node.
- `Crash`: `backend.stop(Crash)` returns `BackendError::Remote`; the engine calls `factory.crash(alias)` — SIGKILL the container but keep it (and its volume). Peers observe TCP timeout.

The backend handle is removed from the registry after stop, and `NodeWentOffline { observer: alias, node: alias }` is emitted. The container is **not** removed — only `RemoveNode` (decommission) destroys it and its volume.

### 7.8 OpenChannel

```rust
struct OpenChannel {
    source: String,
    destination: String,
    capacity: u64,
}
```

Behavior:

1. Resolve `source` and `destination` backends; look up `destination`'s public key via `AliasMap`.
2. If `source.wallet_balance() < max(capacity × fund_multiplier, fund_floor)`, top up via settlement, mine `confirmation_blocks`, and wait until the wallet observes the deposit (subject to the funding settle deadline).
3. `source.open_channel(destination_pubkey, capacity, push=0)` → daemon channel identifier.
4. `aliases.bind_channel(forward_alias, daemon_id)` and `aliases.bind_channel(reverse_alias, daemon_id)`.
5. Emit synthetic `ChannelOpened` events for both directions.

### 7.9 CloseChannel

```rust
struct CloseChannel {
    identifier: String,
    kind: Close,                 // default Cooperative
}
```

Behavior:

1. Resolve `identifier` to a `Channel` and to its `(source, daemon_id)` pair through `AliasMap`.
2. `source.close_channel(daemon_id, kind)`.
3. Emit `ChannelClosed` for both directional aliases.

No predicate-driven close is supported.

### 7.10 SetChannelPolicy

```rust
struct SetChannelPolicy {
    target: ChannelTarget,
    change: PolicyChange,        // YAML: `fee_per_million: 50` beside `target`
}
```

For each resolved channel:

- `source.update_policy(daemon_id, change)`.
- On `Ok`, emit `PolicyChanged { observer: source, channel, policy }`: the channel's policy at target resolution with the change applied. This is the only path by which `Network` learns of a runtime policy change.

Per-channel failures are logged and emit nothing. Schema rejects requests that do not name exactly one field.

The event reports the request the backend accepted, not a gossip observation. It carries the full policy, so overlapping `SetChannelPolicy` tasks on one channel are last-writer-wins in `Network`. Bring-up's initial push (§10.3 step 10) emits none — `Network` is seeded from the topology and already holds those values.

### 7.11 Snapshot

```rust
struct Snapshot { target: NodeTarget }
```

`target` selects observer nodes. Behavior:

1. Read-lock `Network`; clone it.
2. For each registered backend, overlay `backend.local_channel_balances()` onto the clone (authoritative balances at capture time). `balance > capacity` is clamped to `capacity` with a warning.
3. For each observer alias, `backend.snapshot_state(&network, &aliases)` → `RawBeliefState` (the daemon's raw learned model, resolved to topology channel aliases — no per-edge compute). Backends that error are logged and skipped.
4. Write `<output-dir>/<task>/topology.json` + `<task>/state/<observer>.{lnd,cln,ldk}state`, then emit `GraphSnapshot { task, path }` where `path` is the `<task>.tar.gzip` archive the post-teardown pass produces.

Belief curves and Brier scores are **not** computed here. After teardown — daemons gone, their RAM free — the engine expands each alias-keyed `.{lnd,cln,ldk}state` into curves via the implementation's `beliefs_from_state` and Brier-scores it (§13) against the captured ground truth (`topology.json`), streaming one observer at a time into `<task>/beliefs/<observer>.json` (curves) and one appended line of `<task>/brier_scores.jsonl` (scores). Because the state is already alias-keyed, this pass reads only the files on disk — no live engine state. Deferring keeps the capture near-instant and bounds engine memory: the dense `observers × edges` curves never co-reside with the running fleet, and splitting the small Brier scores into their own streamed file keeps them readable without touching the large per-observer curve files. Once a task's observers are written, the engine packs its `<task>/` directory into a single gzipped `<task>.tar.gzip` and removes the directory — that archive is the snapshot's final on-disk artifact.

That pass depends on nothing but the on-disk files, so it is replayable offline: if a run ends before the pass runs — or dies partway through it — the captured `<task>/` directories are left unarchived, and `maestro reprise <run-dir>` completes them — the same `compute_dir`, fed by a filesystem scan instead of the in-memory worklist (a surviving `<task>/` directory is an unfinished task; a `<task>.tar.gzip` is a finished one). Only state that never reached disk — a crash mid-capture — is unrecoverable.

---

## 8. Backend traits

Defined in `maestro-backend`. No implementations.

### 8.1 SettlementBackend

```rust
#[async_trait]
trait SettlementBackend: Send + Sync {
    async fn start(&mut self) -> Result<(), BackendError>;
    async fn stop(&mut self)  -> Result<(), BackendError>;
    async fn mine_block(&self, to: Option<&str>) -> Result<BlockHash, BackendError>;
    async fn mine_blocks(&self, n: u32, to: Option<&str>) -> Result<(), BackendError>;
    async fn send_to_address(&self, addr: &str, amount: u64)
        -> Result<TransactionIdentifier, BackendError>;
    async fn block_height(&self) -> Result<u64, BackendError>;
    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError>;
}
```

Contract:

- One settlement backend serves the entire experiment.
- `subscribe_events` emits exactly one `BlockMined` per new tip; backends must not replay blocks observed before `start`.

### 8.2 NodeBackend

```rust
#[async_trait]
trait NodeBackend: Send + Sync {
    async fn stop(&self, mode: StopMode) -> Result<(), BackendError>;

    async fn identifier(&self)    -> Result<String, BackendError>;     // hex pubkey
    async fn new_address(&self)   -> Result<String, BackendError>;
    async fn wallet_balance(&self)-> Result<u64, BackendError>;        // msat
    async fn connect_peer(&self, peer: &str, addr: &str) -> Result<(), BackendError>;

    async fn open_channel(&self, peer: &str, capacity: u64, push: u64)
        -> Result<String, BackendError>;

    async fn pay_invoice(&self, invoice: &str) -> Result<u64, BackendError>;   // fees msat
    async fn new_invoice(&self, amount: u64)   -> Result<String, BackendError>;
    async fn close_channel(&self, channel: &str, kind: Close) -> Result<(), BackendError>;

    async fn update_policy(&self, channel: &str, change: PolicyChange)
        -> Result<(), BackendError>;

    async fn subscribe_events(&self)
        -> Result<BoxStream<'static, NetworkEvent>, BackendError>;
    async fn reconcile(&self) -> Result<(), BackendError>;
    async fn local_channel_balances(&self)
        -> Result<Vec<(String, u64)>, BackendError>;
    async fn snapshot_state(&self, network: &Network, aliases: &AliasMap)
        -> Result<RawBeliefState, BackendError>;
}
```

Contract:

- `pay_invoice` returns fees paid, in msat. Per-route attribution is not surfaced.
- `update_policy` writes the one field `change` names. `Ok` means it was written; a field the daemon cannot write per channel is `BackendError::Remote`, and nothing is written.
- `subscribe_events` may emit `BalanceDelta` (incremental) or `BalanceSet` (absolute). At least one `BalanceSet` per channel is emitted on subscription startup so that consumers can establish ground truth without prior delta history.
- `reconcile` re-emits `BalanceSet` for every channel known to the backend. Called by the engine to recover from broadcast-channel lag (§11.4).
- `local_channel_balances` returns daemon-keyed pairs; the engine translates through `AliasMap`.
- `snapshot_state` returns the observer's raw learned routing model (LND Mission Control + bimodal params, CLN askrene bounds, LDK's exported scorer + the channels of its graph), JSON-serialized and tagged by implementation (`RawBeliefState`). The backend resolves daemon-side identifiers (pubkeys, scids) to topology channel aliases via `network` and `aliases` at capture, so the state is alias-keyed and self-contained for offline analysis — no per-edge curve compute here. Curves are a pure function of this state, expanded post-teardown by each implementation's `beliefs_from_state` (§12.2): a port of the daemon's model for LND and CLN, rust-lightning's own scorer for LDK. A default impl errors; non-belief backends are logged and skipped.
- All channel arguments passed to the backend are daemon-side identifiers, never aliases.

### 8.3 BackendError

```rust
enum BackendError {
    Startup(String),         // backend failed to come up
    Remote(String),          // daemon returned an error
    Transport(String),       // network/HTTP/RPC layer failure
    Timeout,
}
```

Four variants. No `Auth`, `NotFound`, or `Unsupported`.

### 8.4 Belief samples

```rust
struct ProbabilitySample { amount: u64, probability: f64 }
type ChannelBeliefs = HashMap<String, Vec<ProbabilitySample>>;

const SAMPLE_COUNT: usize = 100;
fn linear_sweep(capacity: u64, count: usize) -> Vec<u64>;
```

`linear_sweep(capacity, n)` returns `n` ascending amounts equal to `(k+1) · capacity / (n+1)` for `k ∈ [0, n)`. Endpoints (`0`, `capacity`) are excluded — they are structurally saturated and would be free wins for any estimator.

Keys in the returned `ChannelBeliefs` are user aliases, not daemon identifiers.

---

## 9. Alias map

`AliasMap` is the single bidirectional binding between user-facing aliases and daemon-generated identifiers.

```rust
struct AliasMap { /* synchronized inner */ }

impl AliasMap {
    fn new() -> Self;

    fn bind_node(&self, alias: &str, node_id: &str) -> Result<(), AliasError>;
    fn node_identifier_of(&self, alias: &str) -> Option<String>;
    fn alias_of(&self, node_id: &str) -> Option<String>;

    fn bind_channel(&self, alias: &str, channel_id: &str) -> Result<(), AliasError>;
    fn channel_identifier_of(&self, alias: &str) -> Option<String>;
    fn aliases_of(&self, channel_id: &str) -> Vec<String>;
}

enum AliasError {
    Conflict { kind, key, existing, proposed },
}
```

Contract:

- `bind_*` is idempotent on identical re-binding. Any other binding for an already-bound key raises `Conflict`.
- A node alias maps to exactly one node identifier and vice versa.
- A channel alias maps to exactly one channel identifier. A channel identifier may map back to up to two aliases (one per direction).
- Backends never see aliases. The engine performs all translation at the boundary.

---

## 10. Orchestration

The `maestro` binary dispatches on a subcommand: `conduct` loads inputs and runs the lifecycle; `reprise` finishes a crashed run's snapshots offline, without Docker (§12.2).

### 10.1 CLI

```
maestro conduct <path>
        [--max-duration <duration>]
        [-o, --output <path>]
        [--confirmation-blocks <u32>]      # default 6
        [--fund-multiplier <f64>]          # default 2.0
        [--fund-floor <msat>]              # default 100_000_000
        [--bitcoind-image <ref>]
        [--cln-image <ref>]
        [--lnd-image <ref>]
        [--ldk-image <ref>]
        [--dry-run]

maestro reprise <run-dir>                  # finish a crashed run's snapshots (§12.2)
```

`--dry-run` validates inputs and exits without launching containers. `--max-duration` cancels the master cancellation token after the given duration; the engine reports `timed_out: true` in its return value.

### 10.2 Lifecycle

The engine executes phases in order:

1. **Initialize.** Parse CLI; raise `RLIMIT_NOFILE` (see *File descriptors* below); load experiment YAML; load topology GraphML; resolve the run directory; initialize tracing.
2. **State.** Construct `Arc<RwLock<Network>>` seeded with the topology. Spawn the state task (§11.1). Open the events writer (§12.1) and the snapshot writer. Spawn the writer pump and reconcile consumer.
3. **`ExperimentStarted`** event emitted.
4. **Bring-up** (§10.3).
5. **`BringUpComplete`** event emitted.
6. **Schedule.** Compile the task graph (§10.4). Run tasks concurrently, racing against the `--max-duration` timer.
7. **`ExperimentStopped`** event emitted with reason `completed` or `max_duration`.
8. **Tear-down.** Decommission every registered node alias concurrently (capped, to not saturate the Docker API socket at scale). `decommission` force-removes the container (SIGKILL + `rm -v`) with **no graceful stop**, reclaiming its anonymous data volume — the daemon's state is discarded, so a stop's grace period (≈10 s/container) would only dominate teardown for no benefit. The `StopNode` action's `graceful_stop` path is separate and *does* stop cleanly.
9. **Drain.** Drop all event senders; await the writer task to flush; return a `RunSummary`.

**File descriptors.** Bring-up holds ~3 fds per node (event stream, client, transient Docker `exec`), so a 1000+ node run needs tens of thousands. Initialization raises the `RLIMIT_NOFILE` soft limit to the hard cap, and lifts the hard cap to 1,048,576 when privileged (root / `CAP_SYS_RESOURCE`). Running unprivileged under a low hard cap stalls bring-up once the cap is hit — a readiness probe times out — so raise it first: `ulimit -Hn`, systemd `LimitNOFILE=`, or `docker run --ulimit nofile=`.

### 10.3 Bring-up

Before provisioning, compute each source's funding target (`max(total_outgoing_capacity × fund_multiplier, fund_floor)`) and **pre-mine the maturity blocks for the whole funding need** — bitcoind's 101-block startup leaves only ~1 spendable coinbase (~50 BTC), but the total need can be hundreds. This runs **before any node launches**: each mined block ZMQ-broadcasts to every running daemon, so mining hundreds of blocks against a live fleet stalls bitcoind behind the fleet's block-sync disk I/O — with zero nodes up it is instant. (It used to run after provisioning, and that pre-mine storm was the dominant cause of bring-up bitcoind timeouts at scale.)

For each node in the loaded topology, in arbitrary order:

1. `factory.provision(alias, implementation)` → container + daemon.
2. `backend.identifier()` → public key.
3. `aliases.bind_node(alias, public_key)`.
4. Register the backend.
5. Spawn the backend's `subscribe_events` forwarder into the broadcast channel.

After all nodes are up:

6. Fund every source node in **one settlement transaction** (`sendmany`, one output per source address), then mine 6 blocks to confirm. A single tx keeps the funding I/O to one tx + a handful of blocks rather than the O(sources) blocks (one mined per transfer) it used to cost — which dominated the bring-up bitcoind storm. All sources' wallets are then polled **concurrently** under a single settle deadline (default 180 s) — sequential per-node polling let early-checked nodes time out before syncing and proceed underfunded, which then underflowed at channel-open. Timeout is non-fatal, but a source still below target will likely fail to open its channels (logged as `sources below funding target after settle`).
7. Connect peers, deduped by sorted alias pair, fanned out concurrently (bounded) — peer connects are quick control-API calls with no chain dependency, so they parallelize cleanly.
8. For each Lightning channel (selected by canonical side, where `source < destination`), call `source.open_channel(destination_pubkey, capacity, push)`, where `push = capacity − funder_balance` realizes the topology's balance split. The opener must retain its channel reserve (~1% of capacity) + the commitment fee, so the topology's canonical-source balance must be at least that (≈ 1% + ~30 000 sat) or the open is rejected — a near-empty funder state only arises post-open via routing, not at open, so generators must floor it (see §6). Bind both directional aliases to the returned daemon identifier. Emit synthetic `ChannelOpened` events for both directions. `open_channel` retries transient failures to a deadline before giving up: the funder's wallet not yet synced to the chain tip, an LDK funder's wallet not yet counting the change of its previous open as spendable, or — under the load of many concurrent opens — a funding handshake that goes stale so the fundee's reservation lapses, which the fundee reports as `funding failed due to internal error`. A fresh attempt re-establishes the reservation.
8b. **Opens run in per-source rounds — concurrent across sources, serialized within one.** A CLN source is funded as a *single* UTXO (step 6) and opens its channels by chaining change outputs off it: open 1 spends the UTXO and yields change, open 2 spends that change (`minconf 0`), and so on. So a source's opens **must not run concurrently**, or they race for that one UTXO and all but the first fail (`Could not afford … 0 available UTXOs`). Opens are therefore grouped by source: round *r* opens the r-th channel of every source at once — distinct sources, distinct UTXOs, no contention — bounded to `OPEN_CONCURRENCY` in flight, while each source's channels span successive rounds in order, preserving its change-chain. Mine `--confirmation-blocks` and pause briefly every `OPEN_MINE_INTERVAL` opens, counted across rounds. The mine confirms the funding txs and drains them from the mempool: each open spends its source's prior change, so a source's whole run is one unconfirmed chain rooted in the single `sendmany`, and letting too many accumulate unconfirmed bogs down bitcoind and the daemons' funding bookkeeping until an open hangs past the client RPC timeout. The cadence counts **opens, not rounds** — a low-degree topology has only a handful of rounds, so a per-round cadence could fail to fire until most of the graph sat unconfirmed. Counting opens caps the unconfirmed pile at roughly one round regardless of degree distribution, with far fewer mines than a per-batch scheme, so daemons stay synced to the tip. It also keeps every node under LND's funder-side `pendingChansLimit` (`--maxpendingchannels` governs only inbound, per-peer). The deep unconfirmed change-chains this permits are safe because bitcoind runs with raised `-limitancestorcount`/`-limitdescendantcount`. The pause drains the post-mine sync storm — every daemon hits the single bitcoind to process the new blocks (hence its raised `rpcthreads`/`rpcworkqueue` and generous client RPC timeout).
9. A final mine of `--confirmation-blocks` blocks confirms any rounds opened since the last in-loop mine.
9b. **Wait for channels to activate.** Poll every node until it reports its channels in the daemon's ready-to-route state (CLN `CHANNELD_NORMAL`, LND open, LDK `is_channel_ready` — pending/awaiting-lockin excluded). Bring-up's contract is "network ready", not "funding broadcast": without this gate a follow-on task fires before the open's `channel_ready` handshake completes and fails to route ("not reachable directly"). Each node polls its own control API (not bitcoind), bounded by a deadline and non-fatal — past it, bring-up proceeds with a per-node warning.
10. For each opened channel, push the initial policy from the topology via `update_policy`, one call per field, fanned out concurrently across channels (bounded). A field the backend cannot set fails its call; bring-up logs a warning and continues.

**Readiness.** Each node's probe polls until exit 0 or timeout. If it finds the container has exited (Docker `409`), bring-up fails that node at once instead of polling a dead container, embedding the container's last buffered stdout in the error — so a daemon that crashed on startup reports *why* in the run log, with no volume left behind.

**Provisioning: storage, config & auth.** A node's container takes its whole configuration as command-line flags and keeps all on-disk state in the **anonymous Docker volume** declared by each daemon image (`/root/.lightning`, `/root/.lnd`) — never a host bind mount, so no node data lands on a host path outside Docker's own data root (which, at scale, the operator backs with `tmpfs` — see [DEPLOYMENT.md](DEPLOYMENT.md)). The volume rides with the container across `StopNode`/`StartNode` and is reclaimed by `docker rm -v` at `decommission`. CLN auth is an in-memory rune minted via `lightning-cli createrune` over `docker exec`. LND runs with `--no-macaroons` and the client skips TLS verification, its REST/gRPC control APIs bound to `127.0.0.1` — safe only because those APIs are loopback-only on a single-host regtest with throwaway funds — so the factory reads no macaroon or cert off disk and needs no `chown`. LDK Server's image declares no volume: its state (`/root/.ldk-server`) lives in the container's writable layer, which rides with the container the same way and is removed with it. LDK Server always requires its macaroon, so the factory reads the admin macaroon over `docker exec`; the client skips TLS verification on the loopback-bound gRPC API, as for LND.

### 10.4 Scheduler

Compilation:

1. Validate task name uniqueness.
2. Validate all `start.after` and `stop.with` references.
3. Detect cycles in `start.after` chains.

Execution per task:

1. Wait for `Start`:
   - `Immediately`: enter immediately.
   - `At(d)`: sleep until experiment time `d`.
   - `After(name)`: wait on the named task's `stopped` notify.
2. Emit `TaskStarted`.
3. Race action execution against:
   - Master cancellation (from `--max-duration` or engine shutdown).
   - `Stop::After(d)` timer.
   - `Stop::With(name)` notify.
4. Emit `TaskStopped { outcome, reason }`.
5. Signal the task's `started` and `stopped` notifies (with `AtomicBool` for late waiters).

Cancellation cascades via `tokio_util::sync::CancellationToken`: master cancels per-task tokens; per-task tokens cancel running actions.

---

## 11. State and event flow

### 11.1 Network ownership

The engine holds the single mutable `Network` instance as `Arc<RwLock<Network>>`. The state task is the only writer.

### 11.2 Broadcast channel

All events flow through a single `tokio::sync::broadcast::Sender<NetworkEvent>`. Capacity is fixed (default 32 768) and sized so that a slow consumer can fall up to ~2 s behind a steady-state 16k ev/s producer ceiling without lagging.

Producers:

- Each `NodeBackend::subscribe_events` and `SettlementBackend::subscribe_events` stream, forwarded by a per-backend task.
- Action handlers (payment lifecycle, `ChannelOpened`/`ChannelClosed` synthesis, `PolicyChanged` from `SetChannelPolicy`, `NodeWentOffline` from `RemoveNode`).
- The engine itself (`Experiment*`, `BringUpComplete`, `Task*`).

Consumers:

- The state task (applies events to `Network`).
- The writer pump (translates and serializes to `events.jsonl`).
- The reconcile consumer (acts on `RecvError::Lagged`).

### 11.3 Translation

The writer pump and the state task translate daemon-side channel identifiers in incoming events to user aliases via `AliasMap` before applying or emitting.

Rules:

- `ChannelOpened` from a backend stream with an empty `source` is dropped; the engine has already synthesized the per-direction events at bring-up or `OpenChannel`.
- `ChannelClosed` fans out to one event per bound alias for the affected daemon identifier (both halves of the pair).
- For events on per-direction state (`BalanceDelta`, `BalanceSet`, `PolicyChanged`), the alias whose `source = observer` is selected from the bound aliases.

### 11.4 Reconciliation

When the state task receives `broadcast::error::RecvError::Lagged(n)`, it forwards a `ReconcileRequest::LaggedBroadcast` to the reconcile consumer. The reconcile consumer calls `NodeBackend::reconcile` on every registered backend, which re-emits `BalanceSet` for every channel known to that backend.

This is the only mechanism by which `BalanceSet` is preferred over `BalanceDelta` at steady state. Backends emit deltas during normal operation because they are smaller and order-preserving; sets are the recovery mechanism.

In-flight HTLC tracker state on the LND backend is not part of reconciliation; a missed `forward_event` results in a dropped `BalanceDelta` recovered through the next set.

**Subscriber resilience.** A daemon's event subscription can drop mid-run (the CLN clnrest socket closes under load). The subscriber reconnects with capped backoff and re-runs its startup reconciliation, so the gap's missed events return as a fresh `BalanceSet` sweep rather than being lost; it stops only when the engine drops the receiver at teardown. Without this, a dropped CLN stream was permanent — the engine silently went blind to that node for the rest of the run.

---

## 12. Output

Per run: a single directory at `<output.root>/<name>/<utc_iso8601>/` containing one or more files.

### 12.1 `events.jsonl`

One JSON object per line. Shape:

```json
{ "timestamp": 0.123, "kind": "balance_delta", "observer": "alice",
  "channel": "ch_42", "delta": -100000 }
```

- `timestamp` is `f64` seconds since experiment start; sub-second precision; same clock as snapshot artifacts.
- `kind` is the snake_case variant name from §4.6.
- The variant's payload is flattened into the top-level object; `observer` is part of the payload.

There is one `events.jsonl` per run. No per-kind split. No alternative output formats.

Records are produced by a single writer task fed by an mpsc channel from the writer pump. The writer flushes on shutdown after all senders are dropped.

### 12.2 Snapshot directory

For each `Snapshot` action, a gzipped tarball `<output-dir>/<task>.tar.gzip`. The capture is written live into a `<task>/` directory (instant, no compute); the post-teardown pass fills the belief and Brier files, then packs the directory into the archive and removes it (§7.11). Paths below are entries within the archive.

| Path | When | Content |
|---|---|---|
| `topology.json` | live | `{ task, timestamp, topology: Network }` — ground truth with overlaid authoritative balances |
| `state/<observer>.{lnd,cln,ldk}state` | live | The observer's raw `RawBeliefState` JSON, keyed by topology channel alias — per-edge LND Mission Control history + bimodal params, per-edge CLN askrene `(floor, ceiling)` bounds, or LDK's exported scorer + the channels of its graph (§8.2). The compact generator of the curves. |
| `beliefs/<observer>.json` | post-teardown | `{ task, timestamp, observer, beliefs: ChannelBeliefs }` — one observer's belief curves (the large half, kept per-observer) |
| `brier_scores.jsonl` | post-teardown | One `{ observer, brier: { <channel>: { brier, distance, kind } } }` object per line — every observer's Brier scores in one file (the small half); `task`/`timestamp` shared, from `topology.json` |

The `.{lnd,cln,ldk}state` files are retained inside the archive and alias-keyed: after unpacking, the analysis layer can re-derive the curves with the same functions (`maestro_lnd::beliefs_from_state` / `maestro_cln::beliefs_from_state` / `maestro_ldk::beliefs_from_state`) and join them straight to `topology.json` — no alias map needed. `beliefs/<observer>.json` and `brier_scores.jsonl` share the `task`/`timestamp` header in `topology.json`.

`events.jsonl` carries a `graph_snapshot { task, path }` record where `path` is the `<task>.tar.gzip` archive (relative to the output directory) so the timeline aligns. Consumption guide in [ANALYSIS.md §3](ANALYSIS.md#3-snapshot-directory).

### 12.3 `maestro.log`

Tracing-subscriber output for the run at level `info` and above. Same `t0` anchor as `events.jsonl`. Volume is low; the writer is synchronous.

---

## 13. Snapshot computation

### 13.1 Sweep grid

Per channel:

```
a_k = (k + 1) · capacity / (SAMPLE_COUNT + 1)    for k ∈ [0, SAMPLE_COUNT)
SAMPLE_COUNT = 100
```

Endpoints `0` and `capacity` are excluded. The grid is identical across observers and across backends; cross-model comparison is by index.

### 13.2 Brier kinds

For each `(observer, edge)`, the kind is one cell of the table

| | observer has curve | observer has no curve |
|---|---|---|
| edge in ground truth | `matched` | `unknown` |
| edge not in ground truth | `phantom` | (absent) |

Outcome at sample `k`: `outcome_k = (a_k < edge.balance)` evaluated as `0.0` or `1.0`. The strict inequality matches the `P = 0` boundary convention used by askrene.

Per-kind Brier definition (mean squared error over the sample grid):

- `matched`: `mean_k (P_k − outcome_k)²`.
- `phantom`: ground-truth edge does not exist, so `outcome_k = 0` everywhere; reduces to `mean_k P_k²`.
- `unknown`: observer has no curve, so `P_k = 0` everywhere; reduces to `mean_k outcome_k²`, which equals the fraction of samples below `balance`.

Self-channels (observer = source or destination) are omitted from the table.

The `unknown` cell measures ground-truth balance, not belief quality. Aggregations that average across kinds must hold the kind mix constant.

### 13.3 Hop distance

Per `(observer, edge)`:

```
distance = min(hops(observer, edge.source), hops(observer, edge.destination))
```

BFS uses an undirected adjacency built from `Network.channels` including `closed = true` channels — so distance survives `CloseChannel`. For a routable-view distance, consumers re-derive from `topology.channels` filtered by `!closed`.

`distance` is `None` for `phantom` edges (endpoints absent from the ground-truth network) and for endpoints in a different connected component from the observer.

---

## 14. Non-goals

The following are deliberately excluded.

**Backends.** Eclair, Electrum.

**Schema.** Mid-experiment topology evolution from GraphML-embedded events. Cross-axis predicate targeting. A `sample` target variant. `_msat` field suffixes. String-keyed attribute maps outside `metadata`. Per-direction `Direction` qualifiers in predicates.

**Actions.** `Pause` / `Unpause`. `SetNode` for runtime per-node mutation. Node-level latency injection. HTLC-level actions.

**Events.** HTLC-level events (`HtlcAdded`, `HtlcSettled`, `HtlcRejected`). A separate `NodeEvent` or `Observation` enum parallel to `NetworkEvent`. Action handlers as the source of arbitrary network events (only payment-lifecycle and topology-synthesis events).

**Engine.** Caching of derived `Network` attributes (`ArcSwap`, `DerivedAttributes`, TTL caches). Routes returned from `pay_invoice`. Injectable clocks. ZMQ block notifications. Templates in output paths. Multiple output files per run. A separate CLI crate.

**Identifiers.** Typed newtypes for daemon identifiers above the backend layer. A typed `Duration` or `Rate` newtype.
