//! LDK node backend over LDK Server's gRPC API.
//!
//! Spec divergence: `update_policy` covers `fee_base/fee_per_million/cltv_expiry_delta` only. `htlc_minimum`,
//! `htlc_maximum` and `enabled` have no LDK Server call and produce `BackendError::Remote` rather than a silent drop.

mod events;
mod grpc;
mod proto;
mod snapshot;

use async_trait::async_trait;
use futures::stream::{BoxStream, StreamExt};
use maestro_backend::{AliasMap, BackendError, NodeBackend, RawBeliefState};
use maestro_types::{Close, Implementation, Network, NetworkEvent, PolicyChange, StopMode};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::OnceCell;

pub use grpc::{GrpcClient, GrpcError};
use proto::{
    Bolt11ReceiveRequest, Bolt11ReceiveResponse, Bolt11SendRequest, Bolt11SendResponse, Channel, ChannelConfig,
    ChannelState, CloseChannelRequest, ConnectPeerRequest, Event, EventEnvelope, GetBalancesResponse,
    GetNodeInfoResponse, ListPeersResponse, OnchainReceiveResponse, OpenChannelRequest, OpenChannelResponse,
    UpdateChannelConfigRequest,
};
pub use snapshot::{LdkEdge, LdkState, beliefs_from_state, snapshot_state};

#[derive(Debug, Clone)]
pub struct LdkConfig {
    /// Content of LDK Server's `admin.macaroon` file (hex).
    pub macaroon: String,
    /// e.g. `https://127.0.0.1:3536`.
    pub base_url: String,
    /// Per-call deadline; also how long `open_channel` retries, and how long it and `pay_invoice` wait for their
    /// outcome. Default 30s.
    pub timeout: Duration,
    /// Local node's alias, surfaced as `observer` on events.
    pub observer: String,
    /// `subscribe_events` mpsc buffer.
    pub event_buffer: usize,
}

impl Default for LdkConfig {
    fn default() -> Self {
        Self {
            macaroon: String::new(),
            base_url: "https://127.0.0.1:3536".into(),
            timeout: Duration::from_secs(30),
            observer: String::new(),
            event_buffer: 256,
        }
    }
}

#[derive(Debug, Error)]
pub enum LdkError {
    #[error(transparent)]
    Grpc(#[from] GrpcError),
    #[error("invalid argument: {0}")]
    BadArgument(String),
    #[error("policy field unsupported by LDK Server UpdateChannelConfig: {0}")]
    UnsupportedPolicyField(&'static str),
}

impl From<LdkError> for BackendError {
    fn from(e: LdkError) -> Self {
        match e {
            LdkError::Grpc(GrpcError::Transport(msg)) => BackendError::Transport(msg),
            LdkError::Grpc(GrpcError::Rpc { message, .. }) => BackendError::Remote(message),
            LdkError::Grpc(GrpcError::Decode(msg)) => BackendError::Remote(msg),
            LdkError::Grpc(GrpcError::Timeout) => BackendError::Timeout,
            LdkError::BadArgument(msg) => BackendError::Remote(msg),
            LdkError::UnsupportedPolicyField(f) => {
                BackendError::Remote(format!("LDK: {f} not adjustable via UpdateChannelConfig"))
            }
        }
    }
}

pub struct Ldk {
    config: LdkConfig,
    grpc: GrpcClient,
    node_identifier: OnceCell<String>,
    /// Set on first `subscribe_events`; `reconcile()` no-ops while `None`.
    reconcile_sender: tokio::sync::Mutex<Option<tokio::sync::mpsc::Sender<()>>>,
}

impl Ldk {
    pub fn new(config: LdkConfig) -> Result<Self, LdkError> {
        let grpc = GrpcClient::new(&config.base_url, &config.macaroon, config.timeout)?;
        Ok(Self { config, grpc, node_identifier: OnceCell::new(), reconcile_sender: tokio::sync::Mutex::new(None) })
    }

    pub fn config(&self) -> &LdkConfig {
        &self.config
    }

    /// The channel with BOLT 2 identifier `channel`. LDK Server's close and policy calls name a channel by its
    /// `user_channel_id` and peer instead.
    async fn channel(&self, channel: &str) -> Result<Channel, LdkError> {
        events::list_channels(&self.grpc)
            .await?
            .into_iter()
            .find(|entry| entry.channel_identifier == channel)
            .ok_or_else(|| LdkError::BadArgument(format!("unknown channel {channel}")))
    }

    /// The first of `events` that `pick` accepts. LDK Server answers an open or a payment at once and reports the
    /// outcome as an event, so the caller subscribes before the call.
    async fn outcome<T>(
        &self,
        mut events: BoxStream<'static, Result<EventEnvelope, GrpcError>>,
        mut pick: impl FnMut(Event) -> Option<T>,
    ) -> Result<T, BackendError> {
        let picked = async {
            while let Some(event) = events.next().await {
                if let Some(picked) = event.map_err(LdkError::Grpc)?.event.and_then(&mut pick) {
                    return Ok(picked);
                }
            }
            Err(BackendError::Transport("event stream closed by server".into()))
        };
        tokio::time::timeout(self.config.timeout, picked).await.map_err(|_| BackendError::Timeout)?
    }
}

#[async_trait]
impl NodeBackend for Ldk {
    async fn stop(&self, mode: StopMode) -> Result<(), BackendError> {
        match mode {
            // LDK Server has no stop call; it shuts down cleanly when its container is stopped.
            StopMode::Graceful => Ok(()),
            StopMode::Crash => {
                Err(BackendError::Remote("LDK: StopMode::Crash must be performed by container layer (SIGKILL)".into()))
            }
        }
    }

    async fn identifier(&self) -> Result<String, BackendError> {
        let identifier = self
            .node_identifier
            .get_or_try_init(|| async {
                let info: GetNodeInfoResponse = self.grpc.call("GetNodeInfo", &()).await?;
                Ok::<_, LdkError>(info.node_identifier)
            })
            .await?;
        Ok(identifier.clone())
    }

    async fn new_address(&self) -> Result<String, BackendError> {
        let response: OnchainReceiveResponse = self.grpc.call("OnchainReceive", &()).await.map_err(LdkError::Grpc)?;
        Ok(response.address)
    }

    async fn wallet_balance(&self) -> Result<u64, BackendError> {
        let response: GetBalancesResponse = self.grpc.call("GetBalances", &()).await.map_err(LdkError::Grpc)?;
        Ok(response.spendable_onchain_balance_sats * 1000)
    }

    async fn connect_peer(&self, peer: &str, addr: &str) -> Result<(), BackendError> {
        let request = ConnectPeerRequest { node_pubkey: peer.to_string(), address: addr.to_string() };
        Ok(self.grpc.call("ConnectPeer", &request).await.map_err(LdkError::Grpc)?)
    }

    async fn open_channel(&self, peer: &str, capacity: u64, push: u64) -> Result<String, BackendError> {
        if !capacity.is_multiple_of(1000) {
            return Err(LdkError::BadArgument(format!(
                "channel capacity {capacity} msat is not divisible by 1000 (sat-granular at funding)"
            ))
            .into());
        }
        if push > capacity {
            return Err(LdkError::BadArgument(format!("push {push} exceeds capacity {capacity}")).into());
        }
        // LDK Server takes the peer's address with every open.
        let peers: ListPeersResponse = self.grpc.call("ListPeers", &()).await.map_err(LdkError::Grpc)?;
        let address = peers
            .peers
            .into_iter()
            .find(|entry| entry.node_identifier == peer)
            .map(|entry| entry.address)
            .ok_or_else(|| LdkError::BadArgument(format!("peer {peer} is not connected")))?;

        let events = self.grpc.subscribe().await.map_err(LdkError::Grpc)?;
        let request = OpenChannelRequest {
            node_pubkey: peer.to_string(),
            address,
            channel_amount_sats: Some(capacity / 1000),
            push_to_counterparty_msat: Some(push),
            announce_channel: true,
        };
        // Retry to a deadline while the wallet cannot yet spend the change of the node's previous open. See SPEC §10.3.
        let deadline = Instant::now() + self.config.timeout;
        let opened: OpenChannelResponse = loop {
            match self.grpc.call("OpenChannel", &request).await {
                Err(GrpcError::Rpc { message, .. })
                    if message.contains("available funds are insufficient") && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                result => break result.map_err(LdkError::Grpc)?,
            }
        };
        // The BOLT 2 channel identifier exists once the channel is funded.
        let change = self
            .outcome(events, |event| match event {
                Event::ChannelStateChanged(change)
                    if change.user_channel_identifier == opened.user_channel_identifier =>
                {
                    Some(change)
                }
                _ => None,
            })
            .await?;
        match change.state() {
            ChannelState::Closed => {
                let reason = change.reason.map(|reason| reason.message).unwrap_or_default();
                Err(BackendError::Remote(format!("LDK: channel closed while opening: {reason}")))
            }
            _ => Ok(change.channel_identifier),
        }
    }

    async fn pay_invoice(&self, invoice: &str) -> Result<u64, BackendError> {
        let events = self.grpc.subscribe().await.map_err(LdkError::Grpc)?;
        let request = Bolt11SendRequest { invoice: invoice.to_string() };
        let sent: Bolt11SendResponse = self.grpc.call("Bolt11Send", &request).await.map_err(LdkError::Grpc)?;
        self.outcome(events, |event| match event {
            Event::PaymentSuccessful(payment) if payment.payment_identifier == sent.payment_identifier => {
                Some(Ok(payment.fee_paid_msat.unwrap_or(0)))
            }
            Event::PaymentFailed(payment) if payment.payment_identifier == sent.payment_identifier => {
                Some(Err(BackendError::Remote(format!("LDK: payment failed: {:?}", payment.reason()))))
            }
            _ => None,
        })
        .await?
    }

    async fn new_invoice(&self, amount: u64) -> Result<String, BackendError> {
        // LDK Server has no default expiry.
        let request = Bolt11ReceiveRequest { amount_msat: Some(amount), expiry_secs: 3600 };
        let response: Bolt11ReceiveResponse =
            self.grpc.call("Bolt11Receive", &request).await.map_err(LdkError::Grpc)?;
        Ok(response.invoice)
    }

    async fn close_channel(&self, channel: &str, kind: Close) -> Result<(), BackendError> {
        let channel = self.channel(channel).await?;
        let method = match kind {
            Close::Cooperative => "CloseChannel",
            Close::Unilateral => "ForceCloseChannel",
        };
        let request = CloseChannelRequest {
            user_channel_identifier: channel.user_channel_identifier,
            counterparty_node_identifier: channel.counterparty_node_identifier,
        };
        Ok(self.grpc.call(method, &request).await.map_err(LdkError::Grpc)?)
    }

    async fn update_policy(&self, channel: &str, change: PolicyChange) -> Result<(), BackendError> {
        let channel_config = match change {
            PolicyChange::FeeBase(value) => {
                ChannelConfig { forwarding_fee_base_msat: Some(value), ..Default::default() }
            }
            PolicyChange::FeePerMillion(value) => {
                ChannelConfig { forwarding_fee_proportional_millionths: Some(value), ..Default::default() }
            }
            PolicyChange::CltvExpiryDelta(value) => {
                ChannelConfig { cltv_expiry_delta: Some(value.into()), ..Default::default() }
            }
            PolicyChange::HtlcMinimum(_) => return Err(LdkError::UnsupportedPolicyField("htlc_minimum").into()),
            PolicyChange::HtlcMaximum(_) => return Err(LdkError::UnsupportedPolicyField("htlc_maximum").into()),
            PolicyChange::Enabled(_) => return Err(LdkError::UnsupportedPolicyField("enabled").into()),
        };
        let channel = self.channel(channel).await?;
        let request = UpdateChannelConfigRequest {
            user_channel_identifier: channel.user_channel_identifier,
            counterparty_node_identifier: channel.counterparty_node_identifier,
            channel_config: Some(channel_config),
        };
        Ok(self.grpc.call("UpdateChannelConfig", &request).await.map_err(LdkError::Grpc)?)
    }

    async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
        let (rx, reconcile_sender) =
            events::spawn(self.grpc.clone(), self.config.observer.clone(), self.config.event_buffer)
                .await
                .map_err(LdkError::Grpc)?;

        // Replacing an existing trigger drops the prior one; old subscriber task exits when its tx is gone.
        *self.reconcile_sender.lock().await = Some(reconcile_sender);

        Ok(futures::stream::unfold(rx, |mut rx| async move { rx.recv().await.map(|ev| (ev, rx)) }).boxed())
    }

    async fn reconcile(&self) -> Result<(), BackendError> {
        let g = self.reconcile_sender.lock().await;
        match &*g {
            Some(tx) => {
                tx.send(()).await.map_err(|_| BackendError::Transport("reconcile trigger closed".into()))?;
                Ok(())
            }
            None => Ok(()),
        }
    }

    async fn channels_ready(&self) -> Result<usize, BackendError> {
        let channels = events::list_channels(&self.grpc).await.map_err(LdkError::Grpc)?;
        Ok(channels.iter().filter(|channel| channel.is_channel_ready).count())
    }

    async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError> {
        let channels = events::list_channels(&self.grpc).await.map_err(LdkError::Grpc)?;
        Ok(channels
            .iter()
            .filter(|channel| channel.is_channel_ready)
            .map(|channel| (channel.channel_identifier.clone(), events::balance(channel)))
            .collect())
    }

    async fn snapshot_state(&self, network: &Network, aliases: &AliasMap) -> Result<RawBeliefState, BackendError> {
        let state = snapshot::snapshot_state(&self.grpc, network, aliases).await?;
        let json =
            serde_json::to_string(&state).map_err(|e| BackendError::Remote(format!("serialize ldkstate: {e}")))?;
        Ok(RawBeliefState { implementation: Implementation::Ldk, json })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A well-formed macaroon; no server is reached in these tests.
    const MACAROON: &str =
        "0201000207746573742d6964000006203846eea2ed59d53650493222c2380a3540668ade20044e28f9cb1e0b5b4e4429";

    fn ldk() -> Ldk {
        Ldk::new(LdkConfig { macaroon: MACAROON.into(), observer: "test-node".into(), ..Default::default() }).unwrap()
    }

    #[test]
    fn ldk_rejects_malformed_macaroon() {
        assert!(matches!(Ldk::new(LdkConfig::default()), Err(LdkError::Grpc(GrpcError::Transport(_)))));
    }

    #[tokio::test]
    async fn stop_crash_rejected() {
        let err = ldk().stop(StopMode::Crash).await.unwrap_err();
        assert!(matches!(err, BackendError::Remote(_)));
    }

    #[tokio::test]
    async fn update_policy_rejects_fields_ldk_server_cannot_set() {
        for (change, field) in [
            (PolicyChange::HtlcMinimum(1), "htlc_minimum"),
            (PolicyChange::HtlcMaximum(1), "htlc_maximum"),
            (PolicyChange::Enabled(false), "enabled"),
        ] {
            match ldk().update_policy("channel", change).await.unwrap_err() {
                BackendError::Remote(msg) => assert!(msg.contains("LDK") && msg.contains(field), "got {msg}"),
                other => panic!("expected Remote, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn open_channel_rejects_bad_amounts() {
        for (capacity, push) in [(1_000_001, 0), (1_000_000, 2_000_000)] {
            let err = ldk().open_channel("02aa", capacity, push).await.unwrap_err();
            assert!(matches!(err, BackendError::Remote(_)), "got {err:?}");
        }
    }

    #[test]
    fn ldk_error_to_backend_error() {
        assert!(matches!(BackendError::from(LdkError::Grpc(GrpcError::Timeout)), BackendError::Timeout));
        let refused = LdkError::Grpc(GrpcError::Transport("connection refused".into()));
        assert!(matches!(BackendError::from(refused), BackendError::Transport(_)));
        let failed = LdkError::Grpc(GrpcError::Rpc { code: 9, message: "channel not found".into() });
        match BackendError::from(failed) {
            BackendError::Remote(msg) => assert_eq!(msg, "channel not found"),
            other => panic!("expected Remote, got {other:?}"),
        }
    }
}
