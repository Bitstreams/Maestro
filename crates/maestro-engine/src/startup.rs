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
use maestro_types::{Network, NetworkEvent, PolicyChange};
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
    #[error("batch-fund sources from settlement: {0}")]
    FundBatch(#[source] maestro_backend::BackendError),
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

/// Concurrent in-flight `factory.provision` calls during bring-up. High enough to keep Docker's request queue saturated
/// on a ~1000-node experiment (sequential at ~5-10 s/container = hours); low enough that a typical daemon serves the
/// burst without saturating either the API socket or the host's file-descriptor budget.
const BRING_UP_PARALLELISM: usize = 16;

/// Mine every `OPEN_MINE_INTERVAL` channel opens to confirm the funding txs and drain them from the mempool. Each open
/// spends its source's prior change, so a source's run is one unconfirmed chain rooted in the single funding tx; leave
/// thousands unconfirmed and bitcoind + the daemons bog down until opens time out. Counting opens (not rounds) bounds
/// the pile regardless of degree distribution, and keeps every node well under LND's ~50 `pendingChansLimit`. See SPEC §10.3.
const OPEN_MINE_INTERVAL: usize = 500;
/// Concurrent opens within a round; each hits a distinct source/daemon, so this just bounds daemon + bitcoind load.
const OPEN_CONCURRENCY: usize = 32;
const OPEN_BATCH_SETTLE_MS: u64 = 5_000;

/// Heartbeat cadence for the long, otherwise-silent bring-up phases (connect-peer, channel-open, policy push).
const PROGRESS_LOG_INTERVAL: Duration = Duration::from_secs(15);

/// Channel-activation wait: deadline + poll interval. See SPEC §10.3.
const CHANNEL_ACTIVE_DEADLINE: Duration = Duration::from_secs(120);
const CHANNEL_ACTIVE_POLL: Duration = Duration::from_secs(1);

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

    // Funding targets + pre-mine, before any node launches. Canonical (lex-smaller) side only. See SPEC §10.3.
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
        info!(need_btc = total_need / BTC_MSAT, premine, "pre-mining mature coins (before node launch)");
        settlement.mine_blocks(premine, None).await.map_err(StartupError::Mine)?;
    }

    let mut forwarder_handles: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    // Per-node work (provision → register → identifier → subscribe) runs concurrently up to BRING_UP_PARALLELISM;
    // bookkeeping (alias bind, forwarder spawn) happens in completion order on the consume side. Backends are inserted
    // into the registry the moment `provision` returns so that a later failure in this future — or cancellation when a
    // sibling future fails and `buffer_unordered` drops the stream — still leaves a handle for `tear_down` to find.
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

    // Fund all sources in one `sendmany` (addresses fetched concurrently), then confirm. See SPEC §10.3.
    let mut outputs: Vec<(String, u64)> = Vec::with_capacity(targets.len());
    let mut addr_fetches = stream::iter(targets.iter().filter_map(|(alias, target_msat)| {
        let backend = backends.get(alias)?;
        let alias = alias.clone();
        let target = *target_msat;
        Some(async move {
            backend
                .new_address()
                .await
                .map(|addr| (addr, target))
                .map_err(|source| StartupError::Fund { alias, source })
        })
    }))
    .buffer_unordered(BRING_UP_PARALLELISM);
    while let Some(result) = addr_fetches.next().await {
        outputs.push(result?);
    }
    if !outputs.is_empty() {
        let total_msat: u64 = outputs.iter().map(|(_, a)| *a).sum();
        info!(sources = outputs.len(), total_msat, "funding all sources in one batched transaction");
        settlement.send_many(&outputs).await.map_err(StartupError::FundBatch)?;
        settlement.mine_blocks(6, None).await.map_err(StartupError::Mine)?; // fundchannel input-bar confirmations
    }
    if !targets.is_empty() {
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
    let total_pairs = peer_pairs.len();
    info!(pairs = total_pairs, "connecting peers");
    let mut connects = stream::iter(peer_pairs.into_iter().filter_map(|(a, b)| {
        let Some(backend_a) = backends.get(&a) else {
            warn!(alias = %a, "skip connect_peer: missing backend");
            return None;
        };
        let Some(b_public_key) = aliases.node_identifier_of(&b) else {
            warn!(alias = %b, "skip connect_peer: missing public_key binding");
            return None;
        };
        let address = peer_address(&b);
        Some(async move {
            // Non-fatal: peer may already be connected.
            if let Err(e) = backend_a.connect_peer(&b_public_key, &address).await {
                warn!(error = %e, %a, %b, "connect_peer warning (peer may already be connected)");
            }
        })
    }))
    .buffer_unordered(BRING_UP_PARALLELISM);
    let mut connected = 0usize;
    let mut last_progress = std::time::Instant::now();
    while connects.next().await.is_some() {
        connected += 1;
        if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
            info!(connected, total = total_pairs, "connect-peer progress");
            last_progress = std::time::Instant::now();
        }
    }

    // Canonical-side opens (`source < destination`). A source's opens run sequentially — CLN funds it as one UTXO and
    // chains change outputs across its opens — while distinct sources run concurrently. Resolve the destination pubkey
    // + reverse alias up front so the open pass is pure RPC. See SPEC §10.3.
    struct OpenSpec {
        alias: String,
        reverse: Option<String>,
        src: String,
        dst: String,
        dst_key: String,
        capacity: u64,
        push: u64,
    }
    let alias_by_pair: std::collections::HashMap<(&str, &str), &str> =
        topology.channels.iter().map(|(a, ch)| ((ch.source.as_str(), ch.destination.as_str()), a.as_str())).collect();
    let mut specs: Vec<OpenSpec> = Vec::with_capacity(topology.channels.len() / 2);
    for (alias, ch) in &topology.channels {
        if ch.source >= ch.destination {
            continue;
        }
        let Some(dst_key) = aliases.node_identifier_of(&ch.destination) else {
            return Err(StartupError::OpenChannel {
                alias: ch.destination.clone(),
                source: maestro_backend::BackendError::Remote(
                    "destination public_key missing during open_channel".into(),
                ),
            });
        };
        // Counterparty's initial outbound = capacity - funder's balance; the funder side must stay ≥ reserve + commit
        // fee or the open fails (see SPEC §6).
        specs.push(OpenSpec {
            alias: alias.clone(),
            reverse: alias_by_pair.get(&(ch.destination.as_str(), ch.source.as_str())).map(|s| s.to_string()),
            src: ch.source.clone(),
            dst: ch.destination.clone(),
            dst_key,
            capacity: ch.capacity,
            push: ch.capacity.saturating_sub(ch.balance),
        });
    }
    let total_channels = specs.len();
    info!(channels = total_channels, "opening channels");
    // Group by source; round `r` opens the r-th channel of every source — distinct sources, so concurrent opens never
    // contend for a source's UTXO. Mine every OPEN_MINE_INTERVAL opens to drain the unconfirmed funding chains.
    let mut by_source: std::collections::BTreeMap<String, Vec<OpenSpec>> = std::collections::BTreeMap::new();
    for spec in specs {
        by_source.entry(spec.src.clone()).or_default().push(spec);
    }
    let rounds = by_source.values().map(Vec::len).max().unwrap_or(0);
    let mut opened = 0usize;
    let mut opens_since_mine = 0usize;
    let mut last_progress = std::time::Instant::now();
    for r in 0..rounds {
        let results = stream::iter(by_source.values().filter_map(|chans| chans.get(r)).map(|spec| {
            let backends = backends.clone();
            let alias = spec.alias.clone();
            let reverse = spec.reverse.clone();
            let src = spec.src.clone();
            let dst = spec.dst.clone();
            let dst_key = spec.dst_key.clone();
            let (capacity, push) = (spec.capacity, spec.push);
            async move {
                let backend = backends.get(&src).ok_or_else(|| StartupError::OpenChannel {
                    alias: src.clone(),
                    source: maestro_backend::BackendError::Remote("source backend missing during open_channel".into()),
                })?;
                let daemon_identifier = backend
                    .open_channel(&dst_key, capacity, push)
                    .await
                    .map_err(|source| StartupError::OpenChannel { alias: alias.clone(), source })?;
                Ok::<_, StartupError>((alias, reverse, src, dst, capacity, daemon_identifier))
            }
        }))
        .buffer_unordered(OPEN_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;

        // Both directions share one daemon-side identifier; bind each alias and emit a `ChannelOpened` per direction
        // so `Network::apply` keeps both records. The daemon's own event follows with `source = ""`, idempotent here.
        let round_size = results.len();
        for result in results {
            let (alias, reverse, src, dst, capacity, daemon_identifier) = result?;
            if let Err(e) = aliases.bind_channel(&alias, &daemon_identifier) {
                warn!(error = %e, channel = %alias, "channel alias binding rejected");
            }
            if let Some(reverse) = &reverse
                && let Err(e) = aliases.bind_channel(reverse, &daemon_identifier)
            {
                warn!(error = %e, channel = %reverse, "reverse channel alias binding rejected");
            }
            let _ = events_sender.send(NetworkEvent::ChannelOpened {
                observer: src.clone(),
                channel: alias.clone(),
                source: src.clone(),
                destination: dst.clone(),
                capacity,
            });
            if let Some(reverse) = reverse {
                let _ = events_sender.send(NetworkEvent::ChannelOpened {
                    observer: dst.clone(),
                    channel: reverse,
                    source: dst.clone(),
                    destination: src.clone(),
                    capacity,
                });
            }
        }

        opened += round_size;
        opens_since_mine += round_size;
        if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
            info!(opened, total = total_channels, "channel-open progress");
            last_progress = std::time::Instant::now();
        }
        if opens_since_mine >= OPEN_MINE_INTERVAL {
            settlement.mine_blocks(confirmation_blocks, None).await.map_err(StartupError::Mine)?;
            tokio::time::sleep(Duration::from_millis(OPEN_BATCH_SETTLE_MS)).await;
            opens_since_mine = 0;
        }
    }
    if opens_since_mine > 0 {
        settlement.mine_blocks(confirmation_blocks, None).await.map_err(StartupError::Mine)?;
        tokio::time::sleep(Duration::from_millis(OPEN_BATCH_SETTLE_MS)).await;
    }

    // Wait until every node's channels are ready to route before returning. See SPEC §10.3.
    let mut expected_channels: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for ch in topology.channels.values() {
        if ch.source < ch.destination {
            *expected_channels.entry(ch.source.clone()).or_default() += 1;
            *expected_channels.entry(ch.destination.clone()).or_default() += 1;
        }
    }
    if !expected_channels.is_empty() {
        info!(nodes = expected_channels.len(), "waiting for channels to activate");
        let deadline = std::time::Instant::now() + CHANNEL_ACTIVE_DEADLINE;
        let mut pending: futures::stream::FuturesUnordered<_> = expected_channels
            .iter()
            .filter_map(|(alias, &want)| {
                let backend = backends.get(alias)?;
                let alias = alias.clone();
                Some(async move {
                    loop {
                        if let Ok(ready) = backend.channels_ready().await
                            && ready >= want
                        {
                            return;
                        }
                        if std::time::Instant::now() >= deadline {
                            warn!(alias = %alias, want, "channels not all active before deadline; proceeding");
                            return;
                        }
                        tokio::time::sleep(CHANNEL_ACTIVE_POLL).await;
                    }
                })
            })
            .collect();
        while pending.next().await.is_some() {}
    }

    // Per-channel policy, concurrent. Skip CLN-incompatible fields (cltv/enabled) for CLN sources — otherwise
    // `setchannel` returns Remote.
    let policy_total = topology.channels.len();
    info!(channels = policy_total, "applying channel policies");
    let mut pushes = stream::iter(topology.channels.iter().filter_map(|(channel_alias, ch)| {
        let backend = backends.get(&ch.source)?;
        let daemon_identifier = aliases.channel_identifier_of(channel_alias)?;
        let is_cln = matches!(
            topology.nodes.get(&ch.source).map(|n| n.implementation),
            Some(maestro_types::Implementation::Cln)
        );
        let policy = ch.policy.clone();
        let channel_alias = channel_alias.clone();
        Some(async move {
            let changes = [
                Some(PolicyChange::FeeBase(policy.fee_base)),
                Some(PolicyChange::FeePerMillion(policy.fee_per_million)),
                Some(PolicyChange::HtlcMinimum(policy.htlc_minimum)),
                Some(PolicyChange::HtlcMaximum(policy.htlc_maximum)),
                (!is_cln).then_some(PolicyChange::CltvExpiryDelta(policy.cltv_expiry_delta)),
                // no backend writes `enabled`
            ];
            for change in changes.into_iter().flatten() {
                if let Err(e) = backend.update_policy(&daemon_identifier, change).await {
                    warn!(error = %e, channel = %channel_alias, "initial policy push warning");
                }
            }
        })
    }))
    .buffer_unordered(BRING_UP_PARALLELISM);
    let mut applied = 0usize;
    let mut last_progress = std::time::Instant::now();
    while pushes.next().await.is_some() {
        applied += 1;
        if last_progress.elapsed() >= PROGRESS_LOG_INTERVAL {
            info!(applied, total = policy_total, "policy-push progress");
            last_progress = std::time::Instant::now();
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
            async fn start(
                &self,
                alias: &str,
                implementation: maestro_types::Implementation,
            ) -> Result<crate::backends::DynBackend, Box<dyn std::error::Error + Send + Sync>> {
                self.provision(alias, implementation).await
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
}
