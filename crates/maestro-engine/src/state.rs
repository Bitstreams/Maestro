//! Engine state + event-apply task.
//!
//! Owns `Arc<RwLock<Network>>` and the events broadcast channel. Backends fan in via the broadcast; state task,
//! output writer, and scheduler subscribers all read it.
//!
//! Broadcast (not mpsc) because every consumer needs every event, and `tokio::sync::broadcast` gives per-consumer
//! `Lagged` detection. On state-task `Lagged(n)`: state signals via [`ReconcileRequest`] and the engine calls
//! `reconcile()` on backends. See `docs/SPEC.md` §11.2 for capacity tuning.

use maestro_backend::AliasMap;
use maestro_types::{Network, NetworkEvent};
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

#[derive(Debug, Clone)]
pub struct StateConfig {
    /// Slow consumers trigger `Lagged` when this fills.
    pub broadcast_capacity: usize,
}

impl Default for StateConfig {
    fn default() -> Self {
        Self { broadcast_capacity: 32_768 }
    }
}

/// Cheap to clone — Arc + sender clones inside.
#[derive(Clone)]
pub struct EngineState {
    network: Arc<RwLock<Network>>,
    events_sender: broadcast::Sender<NetworkEvent>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileRequest {
    /// Broadcast Lagged — state may have missed `BalanceDelta`s.
    LaggedBroadcast,
}

pub struct StateDriver {
    pub state: EngineState,
    pub task: JoinHandle<()>,
    pub reconcile_receiver: tokio::sync::mpsc::Receiver<ReconcileRequest>,
}

impl EngineState {
    /// Task lives until the broadcast has zero senders.
    pub fn spawn(config: StateConfig) -> StateDriver {
        Self::spawn_with_network(Network::new(), AliasMap::new(), config)
    }

    /// Pre-populated `Network` (graphml or test fixture).
    pub fn spawn_with_network(network: Network, aliases: AliasMap, config: StateConfig) -> StateDriver {
        let (events_sender, events_receiver) = broadcast::channel(config.broadcast_capacity);
        let (reconcile_sender, reconcile_receiver) = tokio::sync::mpsc::channel(16);
        let network = Arc::new(RwLock::new(network));

        let state = EngineState { network: Arc::clone(&network), events_sender };

        let task = tokio::spawn(run_state_task(network, aliases, events_receiver, reconcile_sender));

        StateDriver { state, task, reconcile_receiver }
    }

    pub fn events_sender(&self) -> broadcast::Sender<NetworkEvent> {
        self.events_sender.clone()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<NetworkEvent> {
        self.events_sender.subscribe()
    }

    pub async fn network_read(&self) -> tokio::sync::RwLockReadGuard<'_, Network> {
        self.network.read().await
    }

    pub fn network_arc(&self) -> Arc<RwLock<Network>> {
        Arc::clone(&self.network)
    }

    pub fn subscriber_count(&self) -> usize {
        self.events_sender.receiver_count()
    }
}

async fn run_state_task(
    network: Arc<RwLock<Network>>,
    aliases: AliasMap,
    mut events_receiver: broadcast::Receiver<NetworkEvent>,
    reconcile_sender: tokio::sync::mpsc::Sender<ReconcileRequest>,
) {
    loop {
        match events_receiver.recv().await {
            Ok(event) => {
                let mut g = network.write().await;
                for ev in translate(&event, &aliases, &g) {
                    g.apply(&ev);
                }
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                warn!(skipped = n, "state task lagged on broadcast; requesting reconciliation");
                // Best-effort; no-op if engine isn't listening.
                let _ = reconcile_sender.send(ReconcileRequest::LaggedBroadcast).await;
            }
            Err(broadcast::error::RecvError::Closed) => {
                debug!("state task: events broadcast closed; exiting");
                return;
            }
        }
    }
}

/// Backends emit channel-keyed events using their channel_identifier. Translate to the user aliases the topology
/// uses (`e0`, `e1`, ...) before applying to merged state.
///
/// One Lightning channel = two directional `Channel` records sharing one channel_identifier. Fan-out rules:
///   - `ChannelOpened` from a daemon (`source == ""`): drop unconditionally. Bring-up and the runtime
///     `OpenChannel` action both synthesize a `ChannelOpened` per directional record with `source` populated to a
///     user node alias; that's the canonical entry. The daemon's parallel emission would otherwise create a
///     ghost `network.channels` entry keyed by the raw daemon identifier whenever it races ahead of
///     `bind_channel` (e.g., under bring-up's tight open loop), leaving an orphan record with `source = ""`,
///     `destination = <pubkey>`, and balance frozen at 0 because `local_channel_balances` only updates entries
///     reachable through the alias map.
///   - `ChannelClosed`: non-directional; emit one per bound alias.
///   - Balance / policy events: directional. Pick the alias whose `source == observer`.
///
/// Backends are contracted to emit events keyed by the same channel_identifier they returned from `open_channel`
/// (see the AliasMap module docs). Non-`ChannelOpened` identifiers that don't resolve pass through unchanged —
/// usually because the binding hasn't landed yet at bring-up time; `Network::apply` noops cleanly on unknown
/// channels for those event variants.
pub(crate) fn translate(event: &NetworkEvent, aliases: &AliasMap, network: &Network) -> Vec<NetworkEvent> {
    // Daemon-emitted `ChannelOpened` is always redundant — the synthetic event from startup/`OpenChannel`
    // carries the user-aliased record. Drop it before we even hit the alias-map lookup, which races against
    // `bind_channel` and would let the daemon-keyed identifier through to `Network::apply` otherwise.
    if let NetworkEvent::ChannelOpened { source, .. } = event
        && source.is_empty()
    {
        return Vec::new();
    }

    let channel_identifier = match event {
        NetworkEvent::ChannelOpened { channel, .. }
        | NetworkEvent::ChannelClosed { channel, .. }
        | NetworkEvent::BalanceDelta { channel, .. }
        | NetworkEvent::BalanceSet { channel, .. }
        | NetworkEvent::PolicyChanged { channel, .. } => channel.clone(),
        _ => return vec![event.clone()],
    };

    let bound = aliases.aliases_of(&channel_identifier);
    if bound.is_empty() {
        return vec![event.clone()];
    }

    match event {
        NetworkEvent::ChannelOpened { .. } => Vec::new(),
        NetworkEvent::ChannelClosed { observer, .. } => bound
            .into_iter()
            .map(|alias| NetworkEvent::ChannelClosed { observer: observer.clone(), channel: alias })
            .collect(),
        NetworkEvent::BalanceDelta { observer, delta, .. } => {
            let alias = pick_observer_direction(&bound, network, observer);
            vec![NetworkEvent::BalanceDelta { observer: observer.clone(), channel: alias, delta: *delta }]
        }
        NetworkEvent::BalanceSet { observer, balance, .. } => {
            let alias = pick_observer_direction(&bound, network, observer);
            vec![NetworkEvent::BalanceSet { observer: observer.clone(), channel: alias, balance: *balance }]
        }
        NetworkEvent::PolicyChanged { observer, policy, .. } => {
            let alias = pick_observer_direction(&bound, network, observer);
            vec![NetworkEvent::PolicyChanged { observer: observer.clone(), channel: alias, policy: policy.clone() }]
        }
        _ => unreachable!(),
    }
}

fn pick_observer_direction(bound: &[String], network: &Network, observer: &str) -> String {
    bound
        .iter()
        .find(|alias| network.channels.get(*alias).map(|c| c.source == observer).unwrap_or(false))
        .cloned()
        .unwrap_or_else(|| {
            // Usually a per-direction event racing its synthetic `ChannelOpened` into `Network`. `bound` is
            // sorted, so the fallback is deterministic — but the direction is a guess; make it visible.
            warn!(observer, aliases = ?bound, "no bound alias has source == observer; using the first");
            bound[0].clone()
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_types::{Channel, ChannelPolicy, Implementation, Node};
    use std::collections::HashMap;
    use std::time::Duration;

    fn small_network() -> Network {
        let mut n = Network::new();
        n.nodes.insert(
            "alice".into(),
            Node {
                identifier: "alice".into(),
                implementation: Implementation::Cln,
                online: true,
                metadata: HashMap::new(),
            },
        );
        n.nodes.insert(
            "bob".into(),
            Node {
                identifier: "bob".into(),
                implementation: Implementation::Cln,
                online: true,
                metadata: HashMap::new(),
            },
        );
        n.channels.insert(
            "ab_f".into(),
            Channel {
                identifier: "ab_f".into(),
                source: "alice".into(),
                destination: "bob".into(),
                capacity: 1_000_000,
                balance: 500_000,
                forwards_count: 0,
                closed: false,
                policy: ChannelPolicy {
                    fee_base: 1000,
                    fee_per_million: 1,
                    htlc_minimum: 1,
                    htlc_maximum: 0,
                    cltv_expiry_delta: 40,
                    enabled: true,
                    max_accepted_htlcs: 483,
                    max_htlc_value_in_flight: 0,
                },
                metadata: HashMap::new(),
            },
        );
        n
    }

    fn small_config() -> StateConfig {
        StateConfig { broadcast_capacity: 8 }
    }

    #[tokio::test]
    async fn applies_balance_delta_to_network() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        let tx = driver.state.events_sender();

        tx.send(NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab_f".into(), delta: 100_000 })
            .unwrap();

        // Wait until the state task has had a chance to run.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        assert_eq!(net.channels.get("ab_f").unwrap().balance, 600_000);
        assert_eq!(net.channels.get("ab_f").unwrap().forwards_count, 1);
    }

    #[tokio::test]
    async fn balance_set_overrides() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        let tx = driver.state.events_sender();
        tx.send(NetworkEvent::BalanceSet { observer: "test".into(), channel: "ab_f".into(), balance: 999_999 })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let net = driver.state.network_read().await;
        assert_eq!(net.channels.get("ab_f").unwrap().balance, 999_999);
    }

    #[tokio::test]
    async fn channel_closed_marks_closed() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        let tx = driver.state.events_sender();
        tx.send(NetworkEvent::ChannelClosed { observer: "test".into(), channel: "ab_f".into() }).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let net = driver.state.network_read().await;
        assert!(net.channels.get("ab_f").unwrap().closed);
    }

    #[tokio::test]
    async fn task_exits_when_all_senders_drop() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        // Drop state → drops the last tx → task sees RecvError::Closed.
        drop(driver.state);
        tokio::time::timeout(Duration::from_secs(2), driver.task)
            .await
            .expect("task should exit promptly")
            .expect("task did not panic");
    }

    #[tokio::test]
    async fn subscribers_receive_each_event() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        let mut sub1 = driver.state.subscribe();
        let mut sub2 = driver.state.subscribe();
        let tx = driver.state.events_sender();

        let ev = NetworkEvent::BlockMined { observer: "test".into(), hash: "abc".into(), height: 1 };
        tx.send(ev.clone()).unwrap();

        let r1 = tokio::time::timeout(Duration::from_secs(1), sub1.recv()).await.unwrap().unwrap();
        let r2 = tokio::time::timeout(Duration::from_secs(1), sub2.recv()).await.unwrap().unwrap();
        assert_eq!(r1, ev);
        assert_eq!(r2, ev);
    }

    #[tokio::test]
    async fn subscriber_count_includes_state_task() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        // State task counts as one.
        assert_eq!(driver.state.subscriber_count(), 1);
        let _sub = driver.state.subscribe();
        assert_eq!(driver.state.subscriber_count(), 2);
    }

    #[tokio::test]
    async fn network_arc_shares_state() {
        let driver = EngineState::spawn_with_network(small_network(), AliasMap::new(), small_config());
        let arc = driver.state.network_arc();
        let tx = driver.state.events_sender();
        tx.send(NetworkEvent::BalanceSet { observer: "test".into(), channel: "ab_f".into(), balance: 700_000 })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let g = arc.read().await;
        assert_eq!(g.channels.get("ab_f").unwrap().balance, 700_000);
    }

    /// When the state task can't keep up with the broadcast (e.g. blocked on the network write lock while burst-events
    /// arrive), the broadcast drops the oldest entries. On the next recv the state task observes `RecvError::Lagged(n)`
    /// and signals reconcile through the mpsc. This test pins that path: hold the write lock long enough to overflow a
    /// small broadcast, then verify the reconcile request shows up.
    #[tokio::test]
    async fn broadcast_lag_emits_reconcile_request() {
        const CAPACITY: usize = 8;
        let driver = EngineState::spawn_with_network(
            small_network(),
            AliasMap::new(),
            StateConfig { broadcast_capacity: CAPACITY },
        );
        let StateDriver { state, mut reconcile_receiver, .. } = driver;
        let tx = state.events_sender();

        // Take the network write lock — the state task will block on `g.write().await` after it recv's the first event,
        // letting subsequent sends pile up in the broadcast until it overflows.
        let arc = state.network_arc();
        let lock = arc.write().await;

        // Send enough events to overflow the broadcast. The state task either reads one and blocks on the write lock
        // OR is still waiting on recv when we send the burst — either way, by the end the broadcast has dropped at least
        // one entry and the next recv will surface `Lagged`.
        for i in 0..(CAPACITY as u64 + 32) {
            // Use ChannelClosed (state-task-applicable) but the variant doesn't really matter.
            let _ = tx.send(NetworkEvent::BlockMined { observer: "burst".into(), hash: format!("h{i}"), height: i });
        }
        // Release the lock and let the state task proceed.
        drop(lock);

        // The reconcile request should arrive within a reasonable wait (state task picks it up on its next iteration).
        let req = tokio::time::timeout(Duration::from_secs(2), reconcile_receiver.recv())
            .await
            .expect("expected reconcile request within 2s")
            .expect("reconcile sender closed prematurely");
        assert_eq!(req, ReconcileRequest::LaggedBroadcast);
    }

    // ---------- translate() coverage via end-to-end ----------
    // `translate()` is private and exercised only through the state task. Each test below sets up an alias map that
    // would force translation, sends an event keyed by daemon-id, and asserts the network state mutation went through
    // the correct alias.

    /// Build a 2-node, 2-directional-channel network with both aliases (`ab_f`, `ab_b`) bound to the same daemon-id.
    fn paired_network() -> (Network, AliasMap) {
        let mut n = small_network();
        n.channels.insert(
            "ab_b".into(),
            Channel {
                identifier: "ab_b".into(),
                source: "bob".into(),
                destination: "alice".into(),
                capacity: 1_000_000,
                balance: 500_000,
                forwards_count: 0,
                closed: false,
                policy: ChannelPolicy {
                    fee_base: 1000,
                    fee_per_million: 1,
                    htlc_minimum: 1,
                    htlc_maximum: 0,
                    cltv_expiry_delta: 40,
                    enabled: true,
                    max_accepted_htlcs: 483,
                    max_htlc_value_in_flight: 0,
                },
                metadata: HashMap::new(),
            },
        );
        let aliases = AliasMap::new();
        aliases.bind_channel("ab_f", "daemon-ab").unwrap();
        aliases.bind_channel("ab_b", "daemon-ab").unwrap();
        aliases.bind_node("alice", "pk-alice").unwrap();
        aliases.bind_node("bob", "pk-bob").unwrap();
        (n, aliases)
    }

    /// Daemon-keyed `BalanceDelta` from `alice` (the source of `ab_f`) must translate to the `ab_f` alias — not `ab_b`.
    /// pick_observer_direction picks the alias whose `source == observer`.
    #[tokio::test]
    async fn translate_balance_delta_picks_direction_by_observer() {
        let (net, aliases) = paired_network();
        let driver = EngineState::spawn_with_network(net, aliases, small_config());

        driver
            .state
            .events_sender()
            .send(NetworkEvent::BalanceDelta { observer: "alice".into(), channel: "daemon-ab".into(), delta: -10_000 })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        // alice is the source of ab_f, so the delta lands on ab_f. ab_b should be untouched.
        assert_eq!(net.channels.get("ab_f").unwrap().balance, 490_000);
        assert_eq!(net.channels.get("ab_b").unwrap().balance, 500_000, "ab_b must not be touched");
    }

    /// Same daemon-id, observer is `bob` (source of `ab_b`): the delta lands on `ab_b`.
    #[tokio::test]
    async fn translate_balance_delta_reverse_direction() {
        let (net, aliases) = paired_network();
        let driver = EngineState::spawn_with_network(net, aliases, small_config());

        driver
            .state
            .events_sender()
            .send(NetworkEvent::BalanceDelta { observer: "bob".into(), channel: "daemon-ab".into(), delta: 25_000 })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        assert_eq!(net.channels.get("ab_b").unwrap().balance, 525_000);
        assert_eq!(net.channels.get("ab_f").unwrap().balance, 500_000);
    }

    /// `ChannelClosed` keyed by daemon-id must fan out to ALL bound aliases (both directional records).
    #[tokio::test]
    async fn translate_channel_closed_fans_out_to_both_directions() {
        let (net, aliases) = paired_network();
        let driver = EngineState::spawn_with_network(net, aliases, small_config());

        driver
            .state
            .events_sender()
            .send(NetworkEvent::ChannelClosed { observer: "alice".into(), channel: "daemon-ab".into() })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        assert!(net.channels.get("ab_f").unwrap().closed, "forward direction must be closed");
        assert!(net.channels.get("ab_b").unwrap().closed, "reverse direction must be closed");
    }

    /// Regression: a daemon-emitted `ChannelOpened` (recognizable by `source == ""`) must be dropped even when
    /// `aliases.aliases_of(channel)` returns empty. Without this, racing daemon notifications create ghost
    /// `network.channels` entries keyed by the raw daemon identifier (e.g. LND's `funding_txid:0` channel
    /// point or CLN's 32-byte BOLT 2 `channel_id`) before `startup`/`OpenChannel` lands its synthetic
    /// alias-keyed record.
    /// Symptoms downstream: hex-keyed entries in the Brier scores, `distance: null` (orphan endpoint pubkey not in
    /// `network.nodes`), `brier: 0.0` (balance stuck at 0 because `local_channel_balances` can only reach the
    /// alias-keyed entry).
    #[tokio::test]
    async fn translate_daemon_channel_opened_with_empty_source_is_dropped() {
        let driver = EngineState::spawn_with_network(Network::new(), AliasMap::new(), small_config());

        driver
            .state
            .events_sender()
            .send(NetworkEvent::ChannelOpened {
                observer: "alice".into(),
                channel: "ace570a6884c84e81ee2300c31c46f2075061b8666d269e4aeadb91f778027e7:0".into(),
                source: String::new(),            // ← marker for daemon-emitted ChannelOpened
                destination: "03abcdef00".into(), // peer pubkey
                capacity: 1_000_000,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        assert!(
            net.channels.is_empty(),
            "daemon ChannelOpened with empty source must not create a network.channels entry, got {:?}",
            net.channels.keys().collect::<Vec<_>>()
        );
    }

    /// Complement: a synthetic `ChannelOpened` (non-empty `source` = a user node alias) DOES create the entry,
    /// even when the alias map has no binding for `channel` yet. That's how startup populates `network.channels`
    /// at bring-up.
    #[tokio::test]
    async fn translate_synthetic_channel_opened_creates_entry() {
        let mut net = Network::new();
        use maestro_types::{Implementation, Node};
        net.nodes.insert(
            "alice".into(),
            Node {
                identifier: "alice".into(),
                implementation: Implementation::Cln,
                online: true,
                metadata: HashMap::new(),
            },
        );
        net.nodes.insert(
            "bob".into(),
            Node {
                identifier: "bob".into(),
                implementation: Implementation::Cln,
                online: true,
                metadata: HashMap::new(),
            },
        );
        let driver = EngineState::spawn_with_network(net, AliasMap::new(), small_config());

        driver
            .state
            .events_sender()
            .send(NetworkEvent::ChannelOpened {
                observer: "alice".into(),
                channel: "e0".into(),   // user alias
                source: "alice".into(), // ← non-empty: synthetic
                destination: "bob".into(),
                capacity: 1_000_000,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        assert_eq!(net.channels.get("e0").map(|c| c.capacity), Some(1_000_000));
    }

    /// An unknown daemon-id (no alias bound) passes through unchanged. The event lands keyed by the daemon-id literal,
    /// which doesn't match any network channel, so `apply()` is a no-op for the channel update — but it must not
    /// panic.
    #[tokio::test]
    async fn translate_unknown_daemon_id_passes_through_without_mutation() {
        let (net, aliases) = paired_network();
        let driver = EngineState::spawn_with_network(net, aliases, small_config());

        driver
            .state
            .events_sender()
            .send(NetworkEvent::BalanceDelta {
                observer: "alice".into(),
                channel: "unknown-daemon-id".into(),
                delta: 999_999,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let net = driver.state.network_read().await;
        // Nothing in network state changes.
        assert_eq!(net.channels.get("ab_f").unwrap().balance, 500_000);
        assert_eq!(net.channels.get("ab_b").unwrap().balance, 500_000);
    }

    /// End-to-end: the engine's reconcile consumer (spawned inside `Engine::run`) routes a `LaggedBroadcast` request to
    /// every registered backend's `reconcile()` method. We don't run the full engine here — we re-create the consumer
    /// shape against MockBackends and prove the fan-out happens.
    #[tokio::test]
    async fn reconcile_consumer_fans_out_to_every_backend() {
        use crate::backends::BackendRegistry;
        use crate::test_support::MockBackend;

        let backends = BackendRegistry::new();
        let alice = std::sync::Arc::new(MockBackend::new("pk-alice"));
        let bob = std::sync::Arc::new(MockBackend::new("pk-bob"));
        let charlie = std::sync::Arc::new(MockBackend::new("pk-charlie"));
        backends.insert("alice".into(), alice.clone());
        backends.insert("bob".into(), bob.clone());
        backends.insert("charlie".into(), charlie.clone());

        let (tx, mut rx) = tokio::sync::mpsc::channel::<ReconcileRequest>(4);
        let backends_for_task = backends.clone();
        let consumer = tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                match req {
                    ReconcileRequest::LaggedBroadcast => {
                        for alias in backends_for_task.aliases() {
                            if let Some(b) = backends_for_task.get(&alias) {
                                let _ = b.reconcile().await;
                            }
                        }
                    }
                }
            }
        });

        tx.send(ReconcileRequest::LaggedBroadcast).await.unwrap();
        drop(tx);
        tokio::time::timeout(Duration::from_secs(2), consumer).await.unwrap().unwrap();

        assert_eq!(alice.calls().reconcile_count, 1);
        assert_eq!(bob.calls().reconcile_count, 1);
        assert_eq!(charlie.calls().reconcile_count, 1);
    }
}
