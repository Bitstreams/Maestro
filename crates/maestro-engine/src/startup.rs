//! Bring-up: provision nodes, subscribe events, peer-connect, open channels, mine confirmations, apply policies.
//! `Engine::run` invokes [`bring_up`] once the state task + output writer are live.
//!
//! Caveat: bring-up doesn't wait for `channel_opened` notifications before returning, so a follow-on task can race
//! target-resolution. Workaround is `Start::At` on the follow-on. Not structurally solved in v1.

use crate::actions::lifecycle::FactoryHandle;
use crate::backends::BackendRegistry;
use futures::stream::{self, StreamExt};
use maestro_backend::AliasMap;
use maestro_backend::SettlementBackend;
use maestro_types::{Network, NetworkEvent};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error("provisioning {alias}: {source}")]
    Provision {
        alias: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("subscribe events for {alias}: {source}")]
    Subscribe {
        alias: String,
        #[source]
        source: maestro_backend::BackendError,
    },
    #[error("identifier lookup for {alias}: {source}")]
    Identifier {
        alias: String,
        #[source]
        source: maestro_backend::BackendError,
    },
    #[error("connect_peer {a} → {b}: {source}")]
    ConnectPeer {
        a: String,
        b: String,
        #[source]
        source: maestro_backend::BackendError,
    },
    #[error("fund {alias}: {source}")]
    Fund {
        alias: String,
        #[source]
        source: maestro_backend::BackendError,
    },
    #[error("open_channel {alias}: {source}")]
    OpenChannel {
        alias: String,
        #[source]
        source: maestro_backend::BackendError,
    },
    #[error("mine confirmation blocks: {0}")]
    Mine(maestro_backend::BackendError),
}

/// Brings the topology online. Returns once every node is provisioned, every channel opened, and confirmation
/// blocks mined. Returned `JoinHandle`s are the forwarder tasks; the engine must abort them at shutdown so the
/// writer-close path doesn't deadlock on the open broadcast.
///
/// `peer_address` maps an alias to the daemon's reachable `host:port` from another container's perspective (injected
/// so tests can fake it).
pub use crate::funding::FundingParams;

/// Concurrent in-flight `factory.provision` calls during bring-up — enough to keep Docker's queue busy without
/// exhausting the host's file-descriptor budget.
const BRING_UP_PARALLELISM: usize = 16;

/// Mine after every batch of opens so the per-node pending-channel count stays under LND's hardcoded limit. See
/// SPEC §10.3.
const OPEN_BATCH_SIZE: usize = 45;

/// Settle before probing so the brief pre-storm lull doesn't read as a drained queue. See SPEC §8b.
const POST_MINE_FLOOR: Duration = Duration::from_secs(1);

/// Hard cap on the adaptive drain so bring-up can't hang if the storm never clears. See SPEC §8b.
const POST_MINE_DRAIN_BUDGET: Duration = Duration::from_secs(60);

/// How long to wait for the remote daemon's wallet to catch up to the chain tip before failing an open.
const OPEN_READY_BUDGET: Duration = Duration::from_secs(120);

/// Transient open rejections worth retrying: the remote's wallet is still syncing, it's briefly unreachable
/// (transport/timeout), or the shared bitcoind's RPC work queue is momentarily saturated by the post-mine sync
/// storm — bitcoind returns HTTP 503 "Work queue depth exceeded", surfaced through the daemon's funding call as a
/// `Remote` error. Everything else is a genuine rejection. See SPEC §10.3.
fn remote_not_ready(e: &maestro_backend::BackendError) -> bool {
    use maestro_backend::BackendError;
    if matches!(e, BackendError::Transport(_) | BackendError::Timeout) {
        return true;
    }
    let msg = e.to_string();
    msg.contains("fully synced")
        || msg.contains("still syncing")
        || msg.contains("in the process of starting")
        || msg.contains("Work queue depth exceeded")
}

/// Open a channel, retrying `remote_not_ready` rejections within `OPEN_READY_BUDGET`; terminal errors fall through.
/// See SPEC §10.3.
async fn open_channel_when_ready(
    backend: &crate::backends::DynBackend,
    peer: &str,
    capacity: u64,
    push: u64,
) -> Result<String, maestro_backend::BackendError> {
    let started = std::time::Instant::now();
    let mut delay = Duration::from_millis(500);
    loop {
        match backend.open_channel(peer, capacity, push).await {
            Ok(id) => return Ok(id),
            Err(e) if started.elapsed() < OPEN_READY_BUDGET && remote_not_ready(&e) => {
                debug!(error = %e, ?delay, "open_channel: waiting for remote to catch up to chain tip");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
            }
            Err(e) => return Err(e),
        }
    }
}

/// Block until the post-mine sync storm drains: probe bitcoind until it answers within `probe_timeout` (served
/// without queuing → drained), bounded by `POST_MINE_DRAIN_BUDGET`; stragglers fall to `open_channel_when_ready`'s
/// retry. See SPEC §8b/§10.3.
async fn drain_post_mine_storm(settlement: &Arc<dyn SettlementBackend>, probe_timeout: Duration) {
    tokio::time::sleep(POST_MINE_FLOOR).await;
    let started = tokio::time::Instant::now();
    let mut delay = Duration::from_millis(200);
    loop {
        // Prompt `Ok` → served without queuing → drained. Timeout or error (e.g. 503) → still storming; keep waiting.
        if let Ok(Ok(_)) = tokio::time::timeout(probe_timeout, settlement.block_height()).await {
            return;
        }
        if started.elapsed() >= POST_MINE_DRAIN_BUDGET {
            warn!(?probe_timeout, elapsed = ?started.elapsed(), "post-mine storm still saturating bitcoind past budget; resuming opens");
            return;
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn bring_up<F>(
    topology: &Network,
    factory: FactoryHandle,
    backends: BackendRegistry,
    aliases: AliasMap,
    settlement: Arc<dyn SettlementBackend>,
    events_sender: broadcast::Sender<NetworkEvent>,
    peer_address: F,
    confirmation_blocks: u32,
    funding: FundingParams,
) -> Result<Vec<tokio::task::JoinHandle<()>>, StartupError>
where
    F: Fn(&str) -> String,
{
    // `topology.channels` is directional (2 records per Lightning channel) — report the Lightning-channel count.
    info!(nodes = topology.nodes.len(), channels = topology.channels.len() / 2, "starting bring-up");

    // Pre-mine the funding need before provisioning, while bitcoind is unloaded (SPEC §10.3). Targets sum capacity
    // on the canonical (lex-smaller-source) side; `topology.channels` is directional.
    let mut targets: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    for ch in topology.channels.values() {
        if ch.source < ch.destination {
            *targets.entry(ch.source.clone()).or_default() += ch.capacity;
        }
    }
    for amount in targets.values_mut() {
        *amount = crate::funding::target_msat(*amount, &funding);
    }
    const BTC_MSAT: u64 = 100_000_000_000;
    let total_need: u64 = targets.values().sum();
    if total_need > 50 * BTC_MSAT {
        let premine = (total_need.div_ceil(50 * BTC_MSAT) + 120) as u32; // +100 maturity lag, +20 margin
        info!(need_btc = total_need / BTC_MSAT, premine, "pre-mining mature coins to cover funding");
        settlement.mine_blocks(premine, None).await.map_err(StartupError::Mine)?;
    }

    let mut forwarder_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    // Per-node provision→register→identifier→subscribe, concurrent up to BRING_UP_PARALLELISM; bookkeeping runs in
    // completion order below. Register the backend the moment `provision` returns so a later sibling failure still
    // leaves a handle for `tear_down` (SPEC §10.5).
    let provisions = stream::iter(topology.nodes.iter().map(|(alias, node)| {
        let factory = factory.clone();
        let backends = backends.clone();
        let alias = alias.clone();
        let implementation = node.implementation;
        async move {
            debug!(alias = %alias, implementation = ?implementation, "provisioning");
            let backend = factory
                .provision(&alias, implementation)
                .await
                .map_err(|source| StartupError::Provision { alias: alias.clone(), source })?;
            backends.insert(alias.clone(), Arc::clone(&backend));
            let public_key = backend
                .identifier()
                .await
                .map_err(|source| StartupError::Identifier { alias: alias.clone(), source })?;
            let stream = backend
                .subscribe_events()
                .await
                .map_err(|source| StartupError::Subscribe { alias: alias.clone(), source })?;
            Ok::<_, StartupError>((alias, public_key, stream))
        }
    }))
    .buffer_unordered(BRING_UP_PARALLELISM);

    tokio::pin!(provisions);
    while let Some(result) = provisions.next().await {
        let (alias, public_key, mut stream) = result?;
        if let Err(e) = aliases.bind_node(&alias, &public_key) {
            warn!(error = %e, alias, "alias binding rejected during bring-up");
        }
        let tx = events_sender.clone();
        let alias_for_task = alias.clone();
        forwarder_handles.push(tokio::spawn(async move {
            while let Some(ev) = stream.next().await {
                if tx.send(ev).is_err() {
                    debug!(alias = %alias_for_task, "broadcast closed; subscriber exiting");
                    return;
                }
            }
            debug!(alias = %alias_for_task, "backend event stream ended");
        }));
    }

    // Fund every source from settlement (targets + pre-mine computed above), then confirm all txs in one mine — no
    // per-send mining (the raised mempool limits let them chain unconfirmed). See SPEC §10.3.
    for (alias, target_msat) in &targets {
        let Some(backend) = backends.get(alias) else { continue };
        crate::funding::top_up(alias, &backend, &settlement, *target_msat)
            .await
            .map_err(|source| StartupError::Fund { alias: alias.clone(), source })?;
    }
    if !targets.is_empty() {
        // One mine confirms the whole batch — 6 blocks clears CLN/LND's ≥6-conf bar for fundchannel inputs.
        settlement.mine_blocks(6, None).await.map_err(StartupError::Mine)?;
        // Drain every source's settle-wait concurrently, emitting a 15s heartbeat (settled / total) so the
        // wait isn't a silent black box — a flat count means stuck, a climbing one means progress. See SPEC §10.3.
        let mut pending: futures::stream::FuturesUnordered<_> = targets
            .iter()
            .filter_map(|(alias, target_msat)| {
                let backend = backends.get(alias)?;
                let target = *target_msat;
                Some(async move { crate::funding::wait_for_balance(&backend, target).await })
            })
            .collect();
        let total = pending.len();
        info!(total, "waiting for funding to settle");
        let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
        heartbeat.tick().await; // first tick is immediate; skip it
        let (mut done, mut short) = (0usize, 0usize);
        loop {
            tokio::select! {
                next = pending.next() => match next {
                    Some(funded) => {
                        done += 1;
                        if !funded {
                            short += 1;
                        }
                    }
                    None => break,
                },
                _ = heartbeat.tick() => info!(done, total, "funding settle progress"),
            }
        }
        if short > 0 {
            warn!(short, total, "sources below funding target after settle; their channel opens may fail");
        }
    }

    // Connect each pair once — dedup by sorted (source, destination).
    let mut peer_pairs: std::collections::HashSet<(String, String)> = std::collections::HashSet::new();
    for ch in topology.channels.values() {
        let a = &ch.source;
        let b = &ch.destination;
        let pair = if a <= b { (a.clone(), b.clone()) } else { (b.clone(), a.clone()) };
        peer_pairs.insert(pair);
    }
    for (a, b) in peer_pairs {
        let Some(backend_a) = backends.get(&a) else {
            warn!(alias = %a, "skip connect_peer: missing backend");
            continue;
        };
        let Some(b_public_key) = aliases.node_identifier_of(&b) else {
            warn!(alias = %b, "skip connect_peer: missing public_key binding");
            continue;
        };
        let address = peer_address(&b);
        if let Err(e) = backend_a.connect_peer(&b_public_key, &address).await {
            // Non-fatal: peer may already be connected.
            warn!(error = %e, %a, %b, "connect_peer warning (peer may already be connected)");
        }
    }

    // Calibrate the drain's "prompt" threshold to this host: time one cheap RPC while bitcoind is idle. See SPEC §8b.
    let probe_timeout = {
        let t = std::time::Instant::now();
        let _ = settlement.block_height().await;
        (t.elapsed() * 8).max(Duration::from_millis(200))
    };

    // Open each Lightning channel once, on the canonical side (`source < destination`). Both directional records in
    // `topology.channels` get their alias bound to the same daemon-id and a synthetic `ChannelOpened` emitted so
    // `Network::apply` keeps both Channel records around.
    let mut opens_since_mine = 0usize;
    for (channel_alias, ch) in &topology.channels {
        if ch.source >= ch.destination {
            // Reverse direction — bind + emit will happen in the canonical pass below.
            continue;
        }
        let Some(backend) = backends.get(&ch.source) else {
            return Err(StartupError::OpenChannel {
                alias: ch.source.clone(),
                source: maestro_backend::BackendError::Remote("source backend missing during open_channel".into()),
            });
        };
        let Some(destination_public_key) = aliases.node_identifier_of(&ch.destination) else {
            return Err(StartupError::OpenChannel {
                alias: ch.destination.clone(),
                source: maestro_backend::BackendError::Remote(
                    "destination public_key missing during open_channel".into(),
                ),
            });
        };
        // push = counterparty's initial outbound = capacity − funder balance. Funder must keep ≥ reserve + commit
        // fee, which the topology floors (SPEC §6).
        let push = ch.capacity.saturating_sub(ch.balance);
        let daemon_identifier = open_channel_when_ready(&backend, &destination_public_key, ch.capacity, push)
            .await
            .map_err(|source| StartupError::OpenChannel { alias: channel_alias.clone(), source })?;
        // Both directions share one daemon-side channel identifier; bind each user alias to it.
        if let Err(e) = aliases.bind_channel(channel_alias, &daemon_identifier) {
            warn!(error = %e, channel = channel_alias, "channel alias binding rejected");
        }
        let reverse_alias = topology
            .channels
            .iter()
            .find(|(_, c)| c.source == ch.destination && c.destination == ch.source)
            .map(|(a, _)| a.clone());
        if let Some(reverse_alias) = &reverse_alias
            && let Err(e) = aliases.bind_channel(reverse_alias, &daemon_identifier)
        {
            warn!(error = %e, channel = reverse_alias, "reverse channel alias binding rejected");
        }

        // One synthetic `ChannelOpened` per direction so the in-memory `Network` carries both records. Daemon's own
        // event will follow with `source = ""` and is idempotent against the canonical record.
        let _ = events_sender.send(NetworkEvent::ChannelOpened {
            observer: ch.source.clone(),
            channel: channel_alias.clone(),
            source: ch.source.clone(),
            destination: ch.destination.clone(),
            capacity: ch.capacity,
        });
        if let Some(reverse_alias) = reverse_alias {
            let _ = events_sender.send(NetworkEvent::ChannelOpened {
                observer: ch.destination.clone(),
                channel: reverse_alias,
                source: ch.destination.clone(),
                destination: ch.source.clone(),
                capacity: ch.capacity,
            });
        }

        opens_since_mine += 1;
        if opens_since_mine == OPEN_BATCH_SIZE {
            opens_since_mine = 0;
            settlement.mine_blocks(confirmation_blocks, None).await.map_err(StartupError::Mine)?;
            drain_post_mine_storm(&settlement, probe_timeout).await;
        }
    }

    debug!(count = confirmation_blocks, "mining confirmation blocks");
    settlement.mine_blocks(confirmation_blocks, None).await.map_err(StartupError::Mine)?;
    // Let daemons see the tip before policy push.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Per-channel policy. Skip CLN-incompatible fields (cltv/enabled) for CLN sources — otherwise `setchannel` returns
    // Remote.
    for (channel_alias, ch) in &topology.channels {
        let Some(backend) = backends.get(&ch.source) else {
            continue;
        };
        let Some(daemon_identifier) = aliases.channel_identifier_of(channel_alias) else {
            continue;
        };
        let is_cln = matches!(
            topology.nodes.get(&ch.source).map(|n| n.implementation),
            Some(maestro_types::Implementation::Cln)
        );
        let push = backend.update_policy(
            &daemon_identifier,
            Some(ch.policy.fee_base),
            Some(ch.policy.fee_per_million),
            Some(ch.policy.htlc_minimum),
            Some(ch.policy.htlc_maximum),
            (!is_cln).then_some(ch.policy.cltv_expiry_delta),
            (!is_cln).then_some(ch.policy.enabled),
        );
        if let Err(e) = push.await {
            warn!(error = %e, channel = channel_alias, "initial policy push warning");
        }
    }

    info!("bring-up complete");
    Ok(forwarder_handles)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::MockFactory;
    use maestro_graph::parse_graphml;

    #[test]
    fn startup_error_display() {
        let e = StartupError::Mine(maestro_backend::BackendError::Timeout);
        assert!(e.to_string().contains("mine"));
    }

    fn make_topology(graphml: &str) -> Network {
        parse_graphml(graphml).expect("parse")
    }

    fn empty_settlement() -> Arc<dyn SettlementBackend> {
        // Reuse the integration tests' CountingSettlement via a minimal re-impl here to avoid module visibility
        // juggling.
        struct Noop;
        #[async_trait::async_trait]
        impl SettlementBackend for Noop {
            async fn start(&mut self) -> Result<(), maestro_backend::BackendError> {
                Ok(())
            }
            async fn stop(&mut self) -> Result<(), maestro_backend::BackendError> {
                Ok(())
            }
            async fn mine_block(
                &self,
                _: Option<&str>,
            ) -> Result<maestro_backend::BlockHash, maestro_backend::BackendError> {
                Ok(maestro_backend::BlockHash("noop".into()))
            }
            async fn send_to_address(
                &self,
                _: &str,
                _: u64,
            ) -> Result<maestro_backend::TransactionIdentifier, maestro_backend::BackendError> {
                Ok(maestro_backend::TransactionIdentifier("tx".into()))
            }
            async fn block_height(&self) -> Result<u64, maestro_backend::BackendError> {
                Ok(0)
            }
            async fn subscribe_events(
                &self,
            ) -> Result<futures::stream::BoxStream<'static, NetworkEvent>, maestro_backend::BackendError> {
                Ok(Box::pin(futures::stream::empty()))
            }
        }
        Arc::new(Noop)
    }

    const TWO_NODES_ONE_CHANNEL: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"><data key="impl">cln</data></node>
    <node id="bob"><data key="impl">cln</data></node>
    <edge id="ab" source="alice" target="bob">
      <data key="cap">1000000</data>
    </edge>
    <edge id="ba" source="bob" target="alice">
      <data key="cap">1000000</data>
    </edge>
  </graph>
</graphml>"#;

    #[tokio::test]
    async fn empty_topology_succeeds_with_no_calls() {
        let topology = Network::new();
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, _events_receiver) = broadcast::channel(64);

        let result = bring_up(
            &topology,
            factory.clone(),
            backends.clone(),
            aliases,
            empty_settlement(),
            events_sender,
            |alias| format!("{alias}:9735"),
            0,
            FundingParams::default(),
        )
        .await;
        assert!(result.is_ok(), "got {:?}", result.err().map(|e| e.to_string()));
        assert_eq!(backends.len(), 0);
        assert!(factory.decommissioned().is_empty());
    }

    #[tokio::test]
    async fn provisions_each_node_and_binds_aliases() {
        let topology = make_topology(TWO_NODES_ONE_CHANNEL);
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, _) = broadcast::channel(64);

        bring_up(
            &topology,
            factory.clone(),
            backends.clone(),
            aliases.clone(),
            empty_settlement(),
            events_sender,
            |alias| format!("{alias}:9735"),
            0,
            FundingParams::default(),
        )
        .await
        .expect("bring_up");

        // Both nodes registered.
        assert!(backends.get("alice").is_some());
        assert!(backends.get("bob").is_some());
        // Aliases bound to factory's synthetic public_keys.
        assert_eq!(aliases.node_identifier_of("alice").as_deref(), Some("pk-alice"));
        assert_eq!(aliases.node_identifier_of("bob").as_deref(), Some("pk-bob"));
    }

    #[tokio::test]
    async fn opens_each_channel_and_binds_channel_alias() {
        let topology = make_topology(TWO_NODES_ONE_CHANNEL);
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, _) = broadcast::channel(64);

        bring_up(
            &topology,
            factory.clone(),
            backends.clone(),
            aliases.clone(),
            empty_settlement(),
            events_sender,
            |alias| format!("{alias}:9735"),
            0,
            FundingParams::default(),
        )
        .await
        .expect("bring_up");

        // Both directional aliases bound to the same daemon-id (MockBackend uses "daemon-ch-{capacity}").
        assert_eq!(aliases.channel_identifier_of("ab").as_deref(), Some("daemon-ch-1000000"));
        assert_eq!(aliases.channel_identifier_of("ba").as_deref(), Some("daemon-ch-1000000"));

        // Open only fires on the canonical (alice → bob) side; bob's backend does NOT open.
        let alice = factory.get_backend("alice").expect("alice provisioned");
        let calls = alice.calls();
        assert_eq!(calls.open_channel.len(), 1);
        assert_eq!(calls.open_channel[0], ("pk-bob".into(), 1_000_000));
        let bob = factory.get_backend("bob").expect("bob provisioned");
        assert_eq!(bob.calls().open_channel.len(), 0, "reverse direction should not call open_channel");
    }

    #[tokio::test]
    async fn emits_synthetic_channel_opened_with_source() {
        let topology = make_topology(TWO_NODES_ONE_CHANNEL);
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, mut events_receiver) = broadcast::channel(64);

        bring_up(
            &topology,
            factory,
            backends,
            aliases,
            empty_settlement(),
            events_sender,
            |alias| format!("{alias}:9735"),
            0,
            FundingParams::default(),
        )
        .await
        .expect("bring_up");

        // Both directions emit synthetic ChannelOpened — one per directional Channel record.
        let mut forward = false;
        let mut reverse = false;
        while let Ok(ev) = events_receiver.try_recv() {
            if let NetworkEvent::ChannelOpened { channel, source, destination, .. } = ev {
                if channel == "ab" && source == "alice" && destination == "bob" {
                    forward = true;
                }
                if channel == "ba" && source == "bob" && destination == "alice" {
                    reverse = true;
                }
            }
        }
        assert!(forward, "expected synthetic ChannelOpened for forward direction (ab)");
        assert!(reverse, "expected synthetic ChannelOpened for reverse direction (ba)");
    }

    #[tokio::test]
    async fn confirmation_blocks_are_mined() {
        struct Counting {
            n: std::sync::Mutex<u32>,
        }
        #[async_trait::async_trait]
        impl SettlementBackend for Counting {
            async fn start(&mut self) -> Result<(), maestro_backend::BackendError> {
                Ok(())
            }
            async fn stop(&mut self) -> Result<(), maestro_backend::BackendError> {
                Ok(())
            }
            async fn mine_block(
                &self,
                _: Option<&str>,
            ) -> Result<maestro_backend::BlockHash, maestro_backend::BackendError> {
                let mut g = self.n.lock().unwrap();
                *g += 1;
                Ok(maestro_backend::BlockHash(format!("blk-{}", *g)))
            }
            async fn send_to_address(
                &self,
                _: &str,
                _: u64,
            ) -> Result<maestro_backend::TransactionIdentifier, maestro_backend::BackendError> {
                Ok(maestro_backend::TransactionIdentifier("tx".into()))
            }
            async fn block_height(&self) -> Result<u64, maestro_backend::BackendError> {
                Ok(*self.n.lock().unwrap() as u64)
            }
            async fn subscribe_events(
                &self,
            ) -> Result<futures::stream::BoxStream<'static, NetworkEvent>, maestro_backend::BackendError> {
                Ok(Box::pin(futures::stream::empty()))
            }
        }
        let topology = make_topology(TWO_NODES_ONE_CHANNEL);
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, _) = broadcast::channel(64);
        let settle = Arc::new(Counting { n: Default::default() });

        bring_up(
            &topology,
            factory,
            backends,
            aliases,
            settle.clone(),
            events_sender,
            |alias| format!("{alias}:9735"),
            6,
            FundingParams::default(),
        )
        .await
        .expect("bring_up");

        // 6 blocks confirm the per-source funding txs (step 4.5), plus 6 confirmation blocks after channel opens.
        // Topology has one channel, so one funded source.
        assert_eq!(*settle.n.lock().unwrap(), 12);
    }

    #[tokio::test]
    async fn open_channel_failure_returns_startup_error() {
        let topology = make_topology(TWO_NODES_ONE_CHANNEL);
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, _) = broadcast::channel(64);

        // Provision happens before open. We can't pre-arm the alice MockBackend to fail because it's created inside
        // provision. Strategy: provision once via a manual setup, then call bring_up with the SAME factory — provision
        // would re-create. Instead: drop a custom factory that yields a forced-error MockBackend on first provision.
        struct FailOpen;
        #[async_trait::async_trait]
        impl crate::actions::lifecycle::NodeFactory for FailOpen {
            async fn provision(
                &self,
                alias: &str,
                _: maestro_types::Implementation,
            ) -> Result<crate::backends::DynBackend, Box<dyn std::error::Error + Send + Sync>> {
                let b = crate::test_support::MockBackend::new(&format!("pk-{alias}"));
                if alias == "alice" {
                    b.force_next_error();
                }
                Ok(Arc::new(b))
            }
            async fn graceful_stop(&self, _: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                Ok(())
            }
            async fn decommission(&self, _: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                Ok(())
            }
            async fn crash(&self, _: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                Ok(())
            }
        }

        let result = bring_up(
            &topology,
            Arc::new(FailOpen),
            backends.clone(),
            aliases,
            empty_settlement(),
            events_sender,
            |alias| format!("{alias}:9735"),
            0,
            FundingParams::default(),
        )
        .await;
        match result {
            Err(StartupError::OpenChannel { alias, .. }) => {
                assert_eq!(alias, "ab");
            }
            other => panic!("expected OpenChannel error, got {other:?}"),
        }
    }

    /// When `bring_up` aborts mid-flight (e.g. the 3rd node fails to provision after the 1st and 2nd succeeded), the
    /// engine's run path is expected to call `tear_down(factory, backends)`. This test exercises that contract: the two
    /// successfully-provisioned aliases must be decommissioned, AND no leftover backends remain in the registry.
    #[tokio::test]
    async fn partial_bring_up_failure_decommissions_provisioned_nodes() {
        use crate::teardown::tear_down;

        const THREE_NODES: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<graphml xmlns="http://graphml.graphdrawing.org/xmlns">
  <key id="impl" for="node" attr.name="implementation" attr.type="string"/>
  <key id="cap"  for="edge" attr.name="capacity" attr.type="long"/>
  <graph id="g" edgedefault="directed">
    <node id="alice"><data key="impl">cln</data></node>
    <node id="bob"><data key="impl">cln</data></node>
    <node id="charlie"><data key="impl">cln</data></node>
  </graph>
</graphml>"#;

        let topology = make_topology(THREE_NODES);
        let factory = Arc::new(MockFactory::new());
        factory.fail_provision_after(2); // alice + bob succeed; charlie fails.
        let backends = BackendRegistry::new();
        let aliases = AliasMap::new();
        let (events_sender, _) = broadcast::channel(64);

        let result = bring_up(
            &topology,
            factory.clone(),
            backends.clone(),
            aliases.clone(),
            empty_settlement(),
            events_sender,
            |alias| format!("{alias}:9735"),
            0,
            FundingParams::default(),
        )
        .await;

        assert!(matches!(result, Err(StartupError::Provision { .. })), "got {result:?}");

        // The topology has 3 nodes and we configured failure after 2; HashMap iteration order is non-deterministic, so
        // we can only assert *which two* succeeded by reading the registry — not by predicting them.
        let pre_teardown: std::collections::BTreeSet<String> = backends.aliases().into_iter().collect();
        assert_eq!(pre_teardown.len(), 2, "exactly the successful provisions registered");
        let all_aliases: std::collections::BTreeSet<String> =
            ["alice".to_string(), "bob".to_string(), "charlie".to_string()].into_iter().collect();
        assert!(
            pre_teardown.is_subset(&all_aliases),
            "registered aliases {pre_teardown:?} should be a subset of the topology"
        );

        // Engine path: bring_up failed → tear_down. After that, every registered alias is decommissioned and the
        // registry is empty.
        tear_down(factory.clone(), backends.clone()).await;
        let decommissioned: std::collections::BTreeSet<String> = factory.decommissioned().into_iter().collect();
        assert_eq!(decommissioned, pre_teardown, "every successfully-provisioned alias must be decommissioned");
        assert_eq!(backends.len(), 0, "registry must be drained after teardown");
    }

    /// Regression: a single transient bitcoind 503 during the post-mine sync storm must NOT be treated as terminal.
    /// It arrives as `Remote(...)` (not Transport/Timeout) carrying bitcoind's verbatim "Work queue depth exceeded" —
    /// the exact payload that aborted the 850-node ba_topology bring-up after edge `e226`.
    #[test]
    fn work_queue_503_is_retryable() {
        use maestro_backend::BackendError;
        // Verbatim payload an LND funding call surfaced when the shared bitcoind's RPC queue overflowed.
        let storm = BackendError::Remote("status code: 503, response: \"Work queue depth exceeded\"".into());
        assert!(remote_not_ready(&storm), "bitcoind work-queue 503 must be ridden out within the open-ready budget");

        // The other transient classes still classify as retryable.
        assert!(remote_not_ready(&BackendError::Timeout));
        assert!(remote_not_ready(&BackendError::Transport("connection reset".into())));
        assert!(remote_not_ready(&BackendError::Remote("wallet still syncing to chain".into())));

        // A genuine rejection stays terminal so real failures still abort bring-up.
        assert!(!remote_not_ready(&BackendError::Remote("channel capacity below dust limit".into())));
    }

    /// Settlement whose `block_height` reports the bitcoind RPC queue as saturated (an `Err`, like a 503) for the
    /// first `clears_after` probes, then drains (`Ok`). Models the post-mine storm subsiding.
    struct StormSettlement {
        probes: std::sync::atomic::AtomicUsize,
        clears_after: usize,
    }
    #[async_trait::async_trait]
    impl SettlementBackend for StormSettlement {
        async fn start(&mut self) -> Result<(), maestro_backend::BackendError> {
            Ok(())
        }
        async fn stop(&mut self) -> Result<(), maestro_backend::BackendError> {
            Ok(())
        }
        async fn mine_block(
            &self,
            _: Option<&str>,
        ) -> Result<maestro_backend::BlockHash, maestro_backend::BackendError> {
            Ok(maestro_backend::BlockHash("h".into()))
        }
        async fn send_to_address(
            &self,
            _: &str,
            _: u64,
        ) -> Result<maestro_backend::TransactionIdentifier, maestro_backend::BackendError> {
            Ok(maestro_backend::TransactionIdentifier("tx".into()))
        }
        async fn block_height(&self) -> Result<u64, maestro_backend::BackendError> {
            let n = self.probes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < self.clears_after {
                Err(maestro_backend::BackendError::Remote(
                    "status code: 503, response: \"Work queue depth exceeded\"".into(),
                ))
            } else {
                Ok(1)
            }
        }
        async fn subscribe_events(
            &self,
        ) -> Result<futures::stream::BoxStream<'static, NetworkEvent>, maestro_backend::BackendError> {
            Ok(Box::pin(futures::stream::empty()))
        }
    }

    /// The drain keeps probing across the saturated window and resumes only once bitcoind answers promptly again.
    #[tokio::test(start_paused = true)]
    async fn drain_loops_until_bitcoind_drains() {
        use std::sync::atomic::Ordering;
        let storm = Arc::new(StormSettlement { probes: Default::default(), clears_after: 3 });
        let settlement: Arc<dyn SettlementBackend> = storm.clone();
        drain_post_mine_storm(&settlement, Duration::from_secs(5)).await;
        // 3 saturated probes + at least one that succeeded.
        assert!(storm.probes.load(Ordering::SeqCst) >= 4, "should keep probing until the queue drains");
    }

    /// If the storm never clears, the drain must give up at the budget rather than hang bring-up forever.
    #[tokio::test(start_paused = true)]
    async fn drain_resumes_after_budget_when_storm_never_clears() {
        use std::sync::atomic::Ordering;
        let storm = Arc::new(StormSettlement { probes: Default::default(), clears_after: usize::MAX });
        let settlement: Arc<dyn SettlementBackend> = storm.clone();
        drain_post_mine_storm(&settlement, Duration::from_secs(5)).await;
        // It returned (didn't hang) and clearly retried across the budget window before resuming.
        assert!(storm.probes.load(Ordering::SeqCst) > 5, "should retry across the budget before giving up");
    }
}
