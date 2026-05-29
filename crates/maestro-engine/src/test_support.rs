//! Test support for action handlers.
//!
//! Provides:
//!  * [`MockBackend`] — records every call, lets tests inspect them and
//!    control return values.
//!  * [`MockSettlement`] — records mining, returns a synthetic block
//!    hash, counts calls.
//!  * [`MockFactory`] — produces `MockBackend`s on `provision`, records
//!    decommission/crash calls.
//!  * [`build_test_ctx`] — assemble an `ActionContext` with all the
//!    above pre-wired plus a populated `EngineState`.
//!
//! Gated at the parent `mod test_support;` declaration in lib.rs — only compiled under `#[cfg(test)]` or when
//! the `test-utils` feature is enabled (integration tests in `tests/` depend on it via the feature flag).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::stream::BoxStream;
use maestro_backend::{BackendError, BlockHash, ChannelBeliefs, NodeBackend, SettlementBackend, TransactionIdentifier};
use maestro_experiment::SeedRegistry;
use maestro_types::{Close, Implementation, Network, NetworkEvent, StopMode};

use crate::actions::ActionContext;
use crate::actions::lifecycle::NodeFactory;
use crate::backends::{BackendRegistry, DynBackend};
use crate::state::{EngineState, StateConfig};
use maestro_backend::AliasMap;

// ---------- MockBackend ----------------------------------------------------

/// Recorded `update_policy` call. Mirrors the trait's flat parameters so test assertions can inspect each field
/// directly.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct UpdatePolicyCall {
    pub channel: String,
    pub fee_base: Option<u32>,
    pub fee_per_million: Option<u32>,
    pub htlc_minimum: Option<u64>,
    pub htlc_maximum: Option<u64>,
    pub cltv_expiry_delta: Option<u16>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Default, Clone)]
pub struct BackendCalls {
    pub open_channel: Vec<(String, u64)>, // (peer_public_key, capacity)
    pub close_channel: Vec<(String, Close)>,
    pub update_policy: Vec<UpdatePolicyCall>,
    pub pay_invoice: Vec<String>,
    pub new_invoice: Vec<u64>,
    pub connect_peer: Vec<(String, String)>,
    pub reconcile_count: u32,
    pub identifier_count: u32,
    pub new_address_count: u32,
    pub stop_count: u32,
}

#[derive(Clone)]
pub struct MockBackend {
    pub public_key: String,
    pub calls: Arc<Mutex<BackendCalls>>,
    /// If set, `open_channel` returns this string each call.
    pub open_channel_returns: Arc<Mutex<Option<String>>>,
    /// If true, the next call to `open_channel`/`close_channel`/`update_policy` returns `BackendError::Remote("forced
    /// fault")` and clears the flag.
    pub force_next_error: Arc<Mutex<bool>>,
    /// Stub for `snapshot()`. Tests populate via `set_snapshot_response`.
    pub snapshot_returns: Arc<Mutex<ChannelBeliefs>>,
    /// Stub for `local_channel_balances()`. Tests populate via `set_balances_response`.
    pub balances_returns: Arc<Mutex<Vec<(String, u64)>>>,
}

impl MockBackend {
    pub fn new(public_key: &str) -> Self {
        Self {
            public_key: public_key.to_string(),
            calls: Arc::new(Mutex::new(BackendCalls::default())),
            open_channel_returns: Arc::new(Mutex::new(None)),
            force_next_error: Arc::new(Mutex::new(false)),
            snapshot_returns: Arc::new(Mutex::new(ChannelBeliefs::new())),
            balances_returns: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn calls(&self) -> BackendCalls {
        self.calls.lock().unwrap().clone()
    }

    pub fn set_open_channel_identifier(&self, identifier: &str) {
        *self.open_channel_returns.lock().unwrap() = Some(identifier.to_string());
    }

    pub fn set_snapshot_response(&self, beliefs: ChannelBeliefs) {
        *self.snapshot_returns.lock().unwrap() = beliefs;
    }

    pub fn set_balances_response(&self, balances: Vec<(String, u64)>) {
        *self.balances_returns.lock().unwrap() = balances;
    }

    pub fn force_next_error(&self) {
        *self.force_next_error.lock().unwrap() = true;
    }

    fn pop_force_error(&self) -> bool {
        let mut g = self.force_next_error.lock().unwrap();
        let v = *g;
        *g = false;
        v
    }
}

#[async_trait]
impl NodeBackend for MockBackend {
    async fn stop(&self, _: StopMode) -> Result<(), BackendError> {
        self.calls.lock().unwrap().stop_count += 1;
        Ok(())
    }
    async fn identifier(&self) -> Result<String, BackendError> {
        self.calls.lock().unwrap().identifier_count += 1;
        Ok(self.public_key.clone())
    }
    async fn new_address(&self) -> Result<String, BackendError> {
        self.calls.lock().unwrap().new_address_count += 1;
        Ok(format!("bcrt1q-{}", self.public_key))
    }
    async fn wallet_balance(&self) -> Result<u64, BackendError> {
        // Pretend the wallet always has plenty for tests. Tests that care about funding flow can wrap or override.
        Ok(u64::MAX / 2)
    }
    async fn connect_peer(&self, peer: &str, addr: &str) -> Result<(), BackendError> {
        self.calls.lock().unwrap().connect_peer.push((peer.into(), addr.into()));
        Ok(())
    }
    async fn open_channel(&self, peer: &str, capacity: u64, _push: u64) -> Result<String, BackendError> {
        self.calls.lock().unwrap().open_channel.push((peer.into(), capacity));
        if self.pop_force_error() {
            return Err(BackendError::Remote("forced fault".into()));
        }
        let identifier =
            self.open_channel_returns.lock().unwrap().clone().unwrap_or_else(|| format!("daemon-ch-{}", capacity));
        Ok(identifier)
    }
    async fn pay_invoice(&self, invoice: &str) -> Result<u64, BackendError> {
        self.calls.lock().unwrap().pay_invoice.push(invoice.into());
        Ok(0)
    }
    async fn new_invoice(&self, amount: u64) -> Result<String, BackendError> {
        self.calls.lock().unwrap().new_invoice.push(amount);
        Ok(format!("lnbcrt-{amount}"))
    }
    async fn close_channel(&self, channel: &str, kind: Close) -> Result<(), BackendError> {
        self.calls.lock().unwrap().close_channel.push((channel.into(), kind));
        if self.pop_force_error() {
            return Err(BackendError::Remote("forced fault".into()));
        }
        Ok(())
    }
    async fn update_policy(
        &self,
        channel: &str,
        fee_base: Option<u32>,
        fee_per_million: Option<u32>,
        htlc_minimum: Option<u64>,
        htlc_maximum: Option<u64>,
        cltv_expiry_delta: Option<u16>,
        enabled: Option<bool>,
    ) -> Result<(), BackendError> {
        self.calls.lock().unwrap().update_policy.push(UpdatePolicyCall {
            channel: channel.into(),
            fee_base,
            fee_per_million,
            htlc_minimum,
            htlc_maximum,
            cltv_expiry_delta,
            enabled,
        });
        if self.pop_force_error() {
            return Err(BackendError::Remote("forced fault".into()));
        }
        Ok(())
    }
    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        Ok(Box::pin(futures::stream::empty()))
    }
    async fn reconcile(&self) -> Result<(), BackendError> {
        self.calls.lock().unwrap().reconcile_count += 1;
        Ok(())
    }
    async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError> {
        Ok(self.balances_returns.lock().unwrap().clone())
    }
    async fn snapshot(
        &self,
        _network: &Network,
        _aliases: &maestro_backend::AliasMap,
    ) -> Result<ChannelBeliefs, BackendError> {
        Ok(self.snapshot_returns.lock().unwrap().clone())
    }
}

// ---------- MockSettlement -------------------------------------------------

#[derive(Default, Clone)]
pub struct MockSettlement {
    pub mine_count: Arc<Mutex<u32>>,
    pub fail_after: Arc<Mutex<Option<u32>>>, // start failing once mine_count > this
}

impl MockSettlement {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn count(&self) -> u32 {
        *self.mine_count.lock().unwrap()
    }
    pub fn fail_after(&self, n: u32) {
        *self.fail_after.lock().unwrap() = Some(n);
    }
}

#[async_trait]
impl SettlementBackend for MockSettlement {
    async fn start(&mut self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn stop(&mut self) -> Result<(), BackendError> {
        Ok(())
    }
    async fn mine_block(&self, _: Option<&str>) -> Result<BlockHash, BackendError> {
        let mut c = self.mine_count.lock().unwrap();
        *c += 1;
        if let Some(threshold) = *self.fail_after.lock().unwrap()
            && *c > threshold
        {
            return Err(BackendError::Remote("forced fault".into()));
        }
        Ok(BlockHash(format!("block-{c}")))
    }
    async fn send_to_address(&self, _addr: &str, _amount: u64) -> Result<TransactionIdentifier, BackendError> {
        Ok(TransactionIdentifier("tx".into()))
    }
    async fn block_height(&self) -> Result<u64, BackendError> {
        Ok(*self.mine_count.lock().unwrap() as u64)
    }
    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        Ok(Box::pin(futures::stream::empty()))
    }
}

// ---------- MockFactory ----------------------------------------------------

#[derive(Default, Clone)]
pub struct MockFactory {
    /// All provisioned backends, keyed by alias. Persists across graceful_stop / provision cycles to preserve identity.
    pub provisioned: Arc<Mutex<HashMap<String, MockBackend>>>,
    /// Counts of provisions per alias. Tests assert on this for stop/start cycles.
    pub provision_counts: Arc<Mutex<HashMap<String, u32>>>,
    pub decommissioned: Arc<Mutex<Vec<String>>>,
    pub graceful_stopped: Arc<Mutex<Vec<String>>>,
    pub crashed: Arc<Mutex<Vec<String>>>,
    /// If set to N, the (N+1)-th `provision` call returns an error. Tests use this to inject mid-bring-up failures.
    pub fail_provision_after: Arc<Mutex<Option<u32>>>,
    /// Total successful + attempted provisions across all aliases. Combined with `fail_provision_after` to decide
    /// when to fault.
    pub total_provision_attempts: Arc<Mutex<u32>>,
}

impl MockFactory {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn decommissioned(&self) -> Vec<String> {
        self.decommissioned.lock().unwrap().clone()
    }
    pub fn graceful_stopped(&self) -> Vec<String> {
        self.graceful_stopped.lock().unwrap().clone()
    }
    pub fn crashed(&self) -> Vec<String> {
        self.crashed.lock().unwrap().clone()
    }
    pub fn get_backend(&self, alias: &str) -> Option<MockBackend> {
        self.provisioned.lock().unwrap().get(alias).cloned()
    }
    pub fn provision_count(&self, alias: &str) -> u32 {
        self.provision_counts.lock().unwrap().get(alias).copied().unwrap_or(0)
    }
    /// After `n` successful provisions, the next `provision` call returns `BackendError`. Used by tests that need to
    /// exercise the engine's partial-bring-up teardown path.
    pub fn fail_provision_after(&self, n: u32) {
        *self.fail_provision_after.lock().unwrap() = Some(n);
    }
}

#[async_trait]
impl NodeFactory for MockFactory {
    async fn provision(
        &self,
        alias: &str,
        _impl_: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        // Inject configured fault before any state mutation: bring_up must observe the error without finding a
        // half-provisioned backend in the registry.
        {
            let mut total = self.total_provision_attempts.lock().unwrap();
            let fail_after = *self.fail_provision_after.lock().unwrap();
            if let Some(n) = fail_after
                && *total >= n
            {
                return Err("MockFactory: configured failure".into());
            }
            *total += 1;
        }
        // Preserve identity: if we previously provisioned this alias, hand back the same MockBackend (same public_key,
        // same recorded calls). Real factories achieve identity preservation by mounting the same data volume; the mock
        // simulates it by caching the backend.
        let mut g = self.provisioned.lock().unwrap();
        let backend = g.entry(alias.into()).or_insert_with(|| MockBackend::new(&format!("pk-{alias}"))).clone();
        drop(g);
        *self.provision_counts.lock().unwrap().entry(alias.into()).or_insert(0) += 1;
        Ok(Arc::new(backend))
    }
    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.graceful_stopped.lock().unwrap().push(alias.into());
        Ok(())
    }
    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.decommissioned.lock().unwrap().push(alias.into());
        // Also forget from provisioned map so future provision() makes a fresh backend (final teardown semantics).
        self.provisioned.lock().unwrap().remove(alias);
        Ok(())
    }
    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.crashed.lock().unwrap().push(alias.into());
        Ok(())
    }
}

// ---------- snapshot archive helpers --------------------------------------

/// Read one entry from a snapshot `.tar.gz` archive into memory. Used by writer
/// tests to verify the bundled JSON output without untaring to a temp directory.
/// `entry_suffix` matches against `path.ends_with(...)` so callers can pass just
/// the filename (e.g. `"topology.json"` or `"observers/<observer>.json"`).
pub fn read_snapshot_archive_entry(archive_path: &std::path::Path, entry_suffix: &str) -> Vec<u8> {
    let file = std::fs::File::open(archive_path).expect("snapshot archive must exist");
    let decoder = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);
    for entry in archive.entries().expect("tar entries readable") {
        let mut entry = entry.expect("tar entry readable");
        let path = entry.path().expect("path utf8").to_string_lossy().into_owned();
        if path.ends_with(entry_suffix) {
            let mut buf = Vec::new();
            std::io::copy(&mut entry, &mut buf).expect("read entry body");
            return buf;
        }
    }
    panic!("entry {entry_suffix:?} not found in archive {archive_path:?}");
}

/// Return the names of every entry inside a snapshot tarball — used to assert
/// the tarball contains exactly the three expected files.
pub fn list_snapshot_archive_entries(archive_path: &std::path::Path) -> Vec<String> {
    let file = std::fs::File::open(archive_path).expect("snapshot archive must exist");
    let decoder = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(decoder);
    archive
        .entries()
        .expect("tar entries readable")
        .map(|e| e.expect("entry").path().expect("path utf8").to_string_lossy().into_owned())
        .collect()
}

// ---------- ActionContext builder -----------------------------------------

/// Test fixture: pre-populated context + handles for inspection. `state_driver` and `factory` are kept on the struct so
/// tests that need them can grab handles; the existing tests don't all use both.
#[allow(dead_code)]
pub struct TestCtx {
    pub ctx: ActionContext,
    pub state_driver: crate::state::StateDriver,
    pub settlement: Arc<MockSettlement>,
    pub factory: Arc<MockFactory>,
    /// Owned tempdir backing the SnapshotWriter — kept alive on the struct so files persist for the test lifetime.
    pub run_dir: tempfile::TempDir,
}

/// Build a test ActionContext with optional pre-populated network.
///
/// Returns the context plus all the handles a test needs for assertions.
pub fn build_test_ctx(network: maestro_types::Network, factory: Option<Arc<MockFactory>>) -> TestCtx {
    let aliases = AliasMap::new();
    let driver = EngineState::spawn_with_network(network, aliases.clone(), StateConfig::default());
    let settlement = Arc::new(MockSettlement::new());
    let factory = factory.unwrap_or_else(|| Arc::new(MockFactory::new()));
    let run_dir = tempfile::tempdir().expect("tempdir");
    let snapshot_writer = Arc::new(
        crate::writers::snapshot_writer::SnapshotWriter::new(run_dir.path(), std::time::Instant::now()).expect("snap"),
    );

    let ctx = ActionContext {
        state: driver.state.clone(),
        aliases,
        backends: BackendRegistry::new(),
        settlement: settlement.clone(),
        container: None,
        seeds: SeedRegistry::new(42),
        task_path: "test".into(),
        events_sender: driver.state.events_sender(),
        factory: Some(factory.clone()),
        funding: crate::funding::FundingParams::default(),
        snapshot_writer: Some(snapshot_writer),
    };

    TestCtx { ctx, state_driver: driver, settlement, factory, run_dir }
}

/// Utility: insert a node into the network, alias map, AND register a fresh `MockBackend` for it. Returns the backend
/// handle for assertions.
pub async fn add_test_node(ctx: &ActionContext, alias: &str, public_key: &str) -> Arc<MockBackend> {
    add_test_node_with_impl(ctx, alias, public_key, maestro_types::Implementation::Cln).await
}

/// Same as `add_test_node` but lets the caller pick the implementation. Useful for tests that need a mixed
/// CLN/LND topology.
pub async fn add_test_node_with_impl(
    ctx: &ActionContext,
    alias: &str,
    public_key: &str,
    implementation: maestro_types::Implementation,
) -> Arc<MockBackend> {
    use maestro_types::Node;
    use std::collections::HashMap as HMap;

    let net_arc = ctx.state.network_arc();
    let mut net = net_arc.write().await;
    net.nodes
        .insert(alias.into(), Node { identifier: alias.into(), implementation, online: true, metadata: HMap::new() });
    drop(net);

    let backend = Arc::new(MockBackend::new(public_key));
    ctx.backends.insert(alias.into(), backend.clone());
    let _ = ctx.aliases.bind_node(alias, public_key);
    backend
}

/// Utility: insert a channel into the network state and bind its alias map entry.
pub async fn add_test_channel(
    ctx: &ActionContext,
    alias: &str,
    source: &str,
    destination: &str,
    capacity: u64,
    daemon_identifier: &str,
) {
    use maestro_types::{Channel, ChannelPolicy};
    use std::collections::HashMap as HMap;

    let net_arc = ctx.state.network_arc();
    let mut net = net_arc.write().await;
    net.channels.insert(
        alias.into(),
        Channel {
            identifier: alias.into(),
            source: source.into(),
            destination: destination.into(),
            capacity,
            balance: capacity / 2,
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
            metadata: HMap::new(),
        },
    );
    drop(net);
    let _ = ctx.aliases.bind_channel(alias, daemon_identifier);
}
