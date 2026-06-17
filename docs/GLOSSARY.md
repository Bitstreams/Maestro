# Maestro — Glossary

Definitions for vocabulary used in the SPEC and the other docs. Grouped by family. Definitions assume the reader knows Lightning at a working level; the SPEC's section references are included where a term has a normative shape.

---

## BOLT vocabulary

**BOLT.** Basis of Lightning Technology — the specification family for the protocol. References here cite BOLT 2 (channel management) and BOLT 7 (routing / gossip).

**channel_announcement.** BOLT 7 gossip message announcing a new public channel to the network. Carries the funding outpoint, the two node identifiers, and signatures.

**channel_update.** BOLT 7 gossip message announcing a node's policy on its side of a channel: fees, CLTV delta, HTLC bounds, enabled/disabled. One per direction, refreshed on policy change.

**CLTV (`cltv_expiry_delta`).** Relative timelock added by each hop on a payment route. A node's `channel_update` declares the minimum delta it requires for HTLCs through that channel.

**funding output / funding outpoint.** The on-chain UTXO that locks the channel's capacity. Identified by `(txid, output_index)`.

**gossip.** BOLT 7's flooding mechanism for distributing `node_announcement`, `channel_announcement`, and `channel_update` messages. Each daemon maintains its own view; views converge but are never identical at any given moment.

**HTLC (hashed time-locked contract).** The conditional payment primitive. An in-flight payment is one or more in-flight HTLCs. `max_accepted_htlcs` (BOLT 2) caps how many can be in flight on a channel at once (≤ 483).

**msat (millisatoshi).** Smallest unit of money on Lightning. 1 satoshi = 1000 msat. Maestro's money fields are in msat without the suffix.

**push (push_msat).** Initial outbound balance the channel opener gives to the peer at funding time. Maestro's `open_channel` action sets this to 0; balances start fully on the source side.

**scid (`short_channel_id`).** Compact `block:tx:output` identifier for a confirmed channel. The form gossip uses; daemons' RPC may also expose a `channel_id` derived from the funding outpoint.

---

## Lightning implementations

### Core Lightning (CLN)

**lightningd.** The CLN daemon binary.

**CLNRest.** The HTTP + Socket.IO plugin Maestro uses to talk to lightningd. Maestro authenticates with a **rune**.

**rune.** CLN's authorization token, scoped capability-style. The unrestricted rune created via `lightning-cli createrune` grants every RPC; Maestro requires this.

**askrene.** CLN's modern route-finding plugin (min-cost-flow solver). Holds per-channel `(floor, ceiling)` liquidity bounds in named *layers*, but askrene never observes payments itself — only the `xpay` command feeds outcomes back (`pay`/`renepay` keep their learning private). Maestro queries `askrene-listlayers` and reads the `xpay` layer(s) to extract bounds for the belief snapshot.

**xpay.** CLN's askrene-backed payment command (the intended successor to `pay`). Maestro sends payments via `xpay` specifically because it reports each attempt's success/failure to askrene, populating the learned bounds the CLN belief snapshot reads. Returns only on full success; failure is an RPC error.

**bookkeeper / `channelsapy`.** CLN plugin that emits a richer `coin_movement` event for accounting purposes. Maestro probes for it at startup; if absent, it falls back to deriving balance deltas from `forward_event` notifications.

**channeld.** CLN's per-channel sub-daemon. Handles HTLC accounting and BOLT 2 state transitions.

### LND

**lnd.** The LND daemon binary.

**Mission Control.** LND's per-pair payment history. Records `(success_amount, success_time, failure_amount, failure_time)` per directed pair. Queried via `GET /v2/router/mc`.

**Bimodal estimator.** LND's per-pair probability density over outbound liquidity: two end-mass peaks plus a uniform floor. Closed-form `P(success | amount)` from observed history (SPEC §10.3). Source vendored at `crates/maestro-lnd/vendor/probability_bimodal.go` (tag `v0.20.1-beta`).

**channel_point.** LND's primary channel identifier. Format: `<txid_big_endian_hex>:<output_index>`. The format Maestro uses as the daemon-side identifier in `AliasMap`.

**macaroon.** LND's authorization token; an admin macaroon grants every RPC. Maestro launches LND with `--no-macaroons` and its control APIs bound to loopback, so it presents none (SPEC §10.3).

---

## Maestro internal vocabulary

**alias.** A user-facing identifier — node alias, channel alias, task name — chosen by the experiment author and stable across runs. Shape: `[a-z_][a-z0-9_]*`. See SPEC §2.2.

**daemon identifier.** A runtime identifier minted by a daemon (CLN node ID hex, LND `channel_point`, BOLT scid). Not user-facing; lives in `AliasMap`. See SPEC §2.2 and §9.

**AliasMap.** Bidirectional binding between aliases and daemon identifiers. Backends never see aliases; the engine never emits daemon identifiers to `events.jsonl`. SPEC §9.

**observer.** The alias of the entity that reported a fact. On every `NetworkEvent`. For backend-emitted events: the local node alias. For engine-emitted events: the literal `"engine"`. SPEC §4.6.

**active subgraph.** The projection of `Network` where every node has `online = true` and every channel has `closed = false` and both endpoints in the active set. Used by `Network::degree` and predicate evaluation. SPEC §4.5.

**pairing.** The implicit `(source, destination)` swap that identifies the partner of a directional `Channel`. The graph loader enforces it (capacities equal, balances sum to capacity). SPEC §4.4.

**broadcast.** The `tokio::sync::broadcast` channel through which every backend's `subscribe_events` stream, every action handler's lifecycle event, and every engine-emitted event flow. Single fan-out point. SPEC §11.2.

**writer pump.** The task consuming the broadcast and writing to `events.jsonl` after translating daemon identifiers to aliases. SPEC §11.3.

**reconcile / reconciliation.** Recovery mechanism for broadcast lag. When the state task sees `RecvError::Lagged`, it asks every backend to re-emit absolute `BalanceSet` events per channel. SPEC §11.4.

**factory.** The engine-side abstraction that creates, resumes, stops, and destroys containerized daemons. Its surface: `provision` (create), `start` (resume a kept container), `graceful_stop` and `crash` (stop/kill but keep the container + volume), `decommission` (remove container + volume).

**master cancellation.** The top-level `CancellationToken` cascaded into every per-task token. Tripped by `--max-duration` or engine shutdown. SPEC §10.4.

**sweep grid.** The 100-amount linear sweep across `(0, capacity)` over which belief snapshots are evaluated: `a_k = (k+1) · capacity / 101`. SPEC §13.1.

**kind** (Brier). One of `matched`, `phantom`, `unknown` — three of the four cells in the (observer-has-curve × edge-in-ground-truth) grid; the fourth (no curve, edge not in ground truth) is unscored. SPEC §13.2.

**settle deadline.** The 180-second wallet-balance poll timeout during bring-up funding; all source wallets are polled concurrently under one shared deadline. Non-fatal on timeout. SPEC §10.3.

**attempt_identifier.** Identifier on payment-lifecycle events. Format: `run.tasks.<task_name>.<index>`. Stable within a run, not across runs. See [`ANALYSIS.md`](ANALYSIS.md) §4.

**bring-up.** The engine phase between `ExperimentStarted` and `BringUpComplete`. Provisions every node, funds sources, connects peers, opens channels, mines confirmations, pushes initial policies. SPEC §10.3.

**tear-down.** The engine phase between `ExperimentStopped` and process exit. Decommissions every registered node. SPEC §10.2.
