# Maestro — Experiment recipes

Patterns for writing experiment YAML. Audience: anyone designing a new experiment, including future-you. Assumes you've read SPEC §5 (schema) and §7 (action runtime contracts).

Recipes are tuned to the project's scale target — ~1000 nodes, ~3500 channels.

---

## 1. Anatomy

```yaml
schema_version: 1
name: <identifier>            # shape-validated; used in output path
description: ...              # optional, free-text
tags: [..., ...]              # optional, free-form
seed: <u64>                   # the only seed input; all RNGs derive from it

output:
  root: ./results             # optional, default shown

topology:
  source: <path>              # relative to this experiment file

run:
  tasks:
    - <Task>
```

The output directory is `<output.root>/<name>/<utc_iso8601>/`. The timestamp is resolved at engine startup; no template placeholders are supported.

Topology paths are resolved against the experiment file's directory first, then against `topologies/` as a fallback.

---

## 2. Smoke test

Smallest useful experiment: bring up a 2-node topology, take a snapshot, run one payment, snapshot again. Used to validate the engine end-to-end on small infrastructure changes.

```yaml
schema_version: 1
name: tiny_smoke
seed: 42

topology:
  source: tiny_topology.graphml

run:
  tasks:
    - name: snapshot_after_bringup
      action:
        snapshot:
          target: all

    - name: pay_alice_to_bob
      start:
        after: snapshot_after_bringup
      action:
        payment:
          source: alice
          destination: bob
          amount:
            constant: 100000

    - name: snapshot_after_payment
      start:
        after: pay_alice_to_bob
      action:
        snapshot:
          target: all
```

Insert a `wait` between the bring-up snapshot and the payment if you hit a "channel not ready" race — see `experiments/tiny_experiment_delay.yaml`.

---

## 3. Warm-up + measurement

A throwaway warm-up burst followed by a clean measurement window. The downstream measurement task uses `start.after` to chain off the warm-up's stop.

```yaml
run:
  tasks:
    - name: warmup
      stop:
        after: 60s                      # cap warm-up at 60s
      action:
        payment:
          source: any
          destination: any
          amount:
            log_normal:
              mu: 13.8
              sigma: 0.5
          rate: 5 per 1s

    - name: measurement
      start:
        after: warmup                   # fires when warmup stops
      stop:
        after: 10m                      # cap measurement at 10m
      action:
        payment:
          source: any
          destination: any
          amount:
            log_normal:
              mu: 13.8
              sigma: 0.5
          rate: 5 per 1s
          count: 3000
```

The two `payment` blocks are independent — different `attempt_identifier` task prefixes — so the analysis can subset to `measurement`'s task name and ignore warm-up traffic.

---

## 4. Drift series

Snapshots at regular intervals, interleaved with traffic. Use `wait` + `snapshot` pairs anchored by `start.after`.

```yaml
run:
  tasks:
    - name: traffic
      stop:
        after: 4h                       # run traffic for 4h regardless of snapshot timing
      action:
        payment:
          source: any
          destination: any
          amount:
            log_normal: { mu: 13.8, sigma: 0.5 }
          rate: 1 per 1s

    - name: snapshot_0                  # immediately after bring-up
      action:
        snapshot:
          target: all

    - name: wait_30m
      start:
        after: snapshot_0
      action:
        wait:
          duration: 30m

    - name: snapshot_30m
      start:
        after: wait_30m
      action:
        snapshot:
          target: all

    - name: wait_60m
      start:
        after: snapshot_30m
      action:
        wait:
          duration: 30m

    - name: snapshot_60m
      start:
        after: wait_60m
      action:
        snapshot:
          target: all
    # ... continue
```

Why `wait` between snapshots, not `start.at: 30m` on snapshot tasks: absolute experiment time is wall-clock from bring-up; a snapshot itself takes a few seconds, so chained delays produce a stable cadence. Use `start.at` only when you actually want absolute timing irrespective of upstream work.

`traffic` and the snapshot chain run concurrently — they have no dependency on each other.

---

## 5. CLN-vs-LND comparison

Same workload, two source populations, comparable measurements. Use predicates to scope.

```yaml
run:
  tasks:
    - name: cln_payments
      stop:
        after: 5m
      action:
        payment:
          source:
            implementation: cln
          destination: any
          amount:
            log_normal: { mu: 13.8, sigma: 0.5 }
          rate: 2 per 1s

    - name: lnd_payments
      stop:
        after: 5m
      action:
        payment:
          source:
            implementation: lnd
          destination: any
          amount:
            log_normal: { mu: 13.8, sigma: 0.5 }
          rate: 2 per 1s
```

Each task's `attempt_identifier` carries the task name; analysis groups by task. Equalize `rate` and `amount` distribution; if you also want equal *attempt count*, add `count` and drop `stop.after`.

---

## 6. Failure injection

Crash a chunk of the network mid-run; measure recovery in subsequent snapshots.

```yaml
run:
  tasks:
    - name: traffic
      stop:
        after: 30m
      action:
        payment:
          source: any
          destination: any
          amount:
            log_normal: { mu: 13.8, sigma: 0.5 }
          rate: 1 per 1s

    - name: baseline_snapshot
      action:
        snapshot:
          target: all

    - name: kill_50_nodes
      start:
        at: 5m                          # 5 minutes after bring-up
      action:
        stop_node:
          target:
            degree: at_most 3           # kill low-degree nodes
          mode: crash                   # SIGKILL; peers see TCP timeout

    - name: wait_after_kill
      start:
        after: kill_50_nodes
      action:
        wait:
          duration: 10m

    - name: post_kill_snapshot
      start:
        after: wait_after_kill
      action:
        snapshot:
          target: all
```

`stop_node mode: crash` is the only outage primitive — `graceful` is a clean RPC shutdown, indistinguishable to peers from a normal disconnect after a short grace period. Use `crash` for studying outage detection / recovery.

`target` predicates run against the engine's cached `Network` at the moment the action fires; a node's `degree` reflects its bring-up topology unless prior tasks have modified it.

---

## 7. Mass policy change

Apply the same policy to every channel matching a predicate, at a fixed offset into the run.

```yaml
run:
  tasks:
    - name: halve_fees_at_5m
      start:
        at: 5m
      action:
        set_channel_policy:
          target:
            fee_per_million: above 100
          fee_per_million: 50

    - name: disable_low_capacity_channels
      start:
        at: 10m
      action:
        set_channel_policy:
          target:
            capacity: below 1000000
          enabled: false
```

Per SPEC §15, item 3: the CLN backend rejects `Some` for `cltv_expiry_delta` and `enabled`; LND drops `enabled` silently. If your topology has CLN nodes and your policy touches those fields, expect per-channel failures in `maestro.log`; the action returns `Completed` regardless.

---

## 8. Pitfalls

### 8.1 The runaway streaming action

`payment` with `rate: <X>` and no `count`, paired with `stop: on_completion` (the default), runs forever — there's no termination condition. The validator rejects this at parse time. The fix is one of:

```yaml
# Option A: cap by duration
- name: forever_traffic
  stop:
    after: 1h
  action:
    payment: { source: any, destination: any, amount: {constant: 1000}, rate: 1 per 1s }

# Option B: cap by attempt count
- name: bounded_traffic
  action:
    payment:
      source: any
      destination: any
      amount: { constant: 1000 }
      rate: 1 per 1s
      count: 3600

# Option C: stop with another task
- name: traffic_with_kill
  stop:
    with: kill_50_nodes
  action:
    payment: { source: any, destination: any, amount: {constant: 1000}, rate: 1 per 1s }
```

### 8.2 `Stop::After` is a cap, not a delay

`stop.after: 5s` on a streaming action caps how long it runs to 5 s. It does **not** delay anything downstream. If you want "wait 5 s before the next task starts," use `Start::At` on the downstream task, or chain through a `wait` action:

```yaml
# Wrong: this caps the wait at 5s — and the wait is already 5s, so it's a no-op
- name: pause
  stop:
    after: 5s
  action:
    wait: { duration: 5s }

# Right: explicit delay
- name: pause
  action:
    wait: { duration: 5s }

- name: next
  start:
    after: pause
  action: ...
```

### 8.3 `all` as `Payment.source` / `Payment.destination`

Rejected at parse time. `all` would mean N×N concurrent payments per firing; not supported. Use `any` for "sample one per firing" or pin to a specific identifier.

### 8.4 Predicate side ambiguity in channel targets

A channel predicate that matches both directions of a Lightning channel returns both. `set_channel_policy` then writes to both halves independently; for `payment` (where the channel target isn't a thing) this isn't applicable. If you mean "the channel between A and B" rather than "this directed edge," remember that you'll be acting on two records.

### 8.5 Seeding and reseeding

`SeedRegistry` derives per-task RNGs from `BLAKE3(master_seed ‖ stable_path)` where the path embeds the task name (SPEC §5.7). **Renaming a task reseeds its RNG.** Adding a new task before existing tasks does **not** reseed the existing tasks — paths are name-based, not position-based.

Consequence: if you're A/B-testing a single parameter, change only that parameter. Renaming tasks between runs invalidates RNG comparability.

### 8.6 Reserved keywords

`all`, `any`, `none`, `immediately`, `on_completion` cannot be used as task names, node aliases, or channel aliases. The validator catches this; if you see `IdentifierError::Reserved` you've hit it.

### 8.7 Schema version mismatch

`schema_version` must equal `1`. The version constant is in `crates/maestro-experiment/src/experiment.rs` (search `CURRENT_SCHEMA_VERSION`). Don't change it casually; the field exists to flag breaking changes loudly.

### 8.8 Topology references

`topology.source` is resolved relative to the experiment YAML's directory first, then against the `topologies/` directory in the project root. Symlinks work. If the file is in a sibling directory, use `../<dir>/<file>.graphml`.

---

## 9. Validation without launching

Use `--dry-run` to validate experiment + topology and exit without touching Docker:

```bash
cargo run --release --bin maestro -- conduct \
  --experiment experiments/my_experiment.yaml \
  --dry-run
```

The validator runs the rules in SPEC §5.8. Action-target semantic checks (identifier existence, predicate hit count) are deferred to the engine; `--dry-run` doesn't catch them. For those, you need an actual run.

---

## 10. Where to put new patterns

If you arrive at a pattern that's likely to be reused, add it here rather than letting it live as a one-off `<name>.yaml`. The `experiments/` directory is for actual experiment runs; this file is for the design vocabulary. Cross-reference the experiments directory from here when a recipe has a real fixture (e.g. `tiny_experiment.yaml` is the smoke test fixture for §2).
