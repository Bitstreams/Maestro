//! The LDK Server messages this backend sends and reads, written from the `.proto` files of the LDK Server commit the
//! image is built from. Only the fields in use are declared; the rest are skipped on decode. A message with no field in
//! use is `()`. Field names are the `.proto` names with `id` spelled out.

use prost::{Enumeration, Message, Oneof};

#[derive(Clone, PartialEq, Message)]
pub struct GetNodeInfoResponse {
    #[prost(string, tag = "1")]
    pub node_identifier: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct OnchainReceiveResponse {
    #[prost(string, tag = "1")]
    pub address: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetBalancesResponse {
    #[prost(uint64, tag = "2")]
    pub spendable_onchain_balance_sats: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ConnectPeerRequest {
    #[prost(string, tag = "1")]
    pub node_pubkey: String,
    #[prost(string, tag = "2")]
    pub address: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ListPeersResponse {
    #[prost(message, repeated, tag = "1")]
    pub peers: Vec<Peer>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Peer {
    #[prost(string, tag = "1")]
    pub node_identifier: String,
    #[prost(string, tag = "2")]
    pub address: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct OpenChannelRequest {
    #[prost(string, tag = "1")]
    pub node_pubkey: String,
    #[prost(string, tag = "2")]
    pub address: String,
    /// A member of the `amount` oneof, so it is sent even when zero.
    #[prost(uint64, optional, tag = "3")]
    pub channel_amount_sats: Option<u64>,
    #[prost(uint64, optional, tag = "5")]
    pub push_to_counterparty_msat: Option<u64>,
    #[prost(bool, tag = "7")]
    pub announce_channel: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct OpenChannelResponse {
    #[prost(string, tag = "1")]
    pub user_channel_identifier: String,
}

/// Request of `CloseChannel` and of `ForceCloseChannel`.
#[derive(Clone, PartialEq, Message)]
pub struct CloseChannelRequest {
    #[prost(string, tag = "1")]
    pub user_channel_identifier: String,
    #[prost(string, tag = "2")]
    pub counterparty_node_identifier: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct UpdateChannelConfigRequest {
    #[prost(string, tag = "1")]
    pub user_channel_identifier: String,
    #[prost(string, tag = "2")]
    pub counterparty_node_identifier: String,
    #[prost(message, optional, tag = "3")]
    pub channel_config: Option<ChannelConfig>,
}

/// LDK Server changes only the fields that are set.
#[derive(Clone, PartialEq, Message)]
pub struct ChannelConfig {
    #[prost(uint32, optional, tag = "1")]
    pub forwarding_fee_proportional_millionths: Option<u32>,
    #[prost(uint32, optional, tag = "2")]
    pub forwarding_fee_base_msat: Option<u32>,
    #[prost(uint32, optional, tag = "3")]
    pub cltv_expiry_delta: Option<u32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ListChannelsResponse {
    #[prost(message, repeated, tag = "1")]
    pub channels: Vec<Channel>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Channel {
    /// BOLT 2 `channel_id`.
    #[prost(string, tag = "1")]
    pub channel_identifier: String,
    #[prost(string, tag = "2")]
    pub counterparty_node_identifier: String,
    /// LDK's own name for the channel; close and policy calls take it.
    #[prost(string, tag = "4")]
    pub user_channel_identifier: String,
    /// Sat.
    #[prost(uint64, optional, tag = "5")]
    pub unspendable_punishment_reserve: Option<u64>,
    #[prost(uint64, tag = "8")]
    pub outbound_capacity_msat: u64,
    #[prost(bool, tag = "12")]
    pub is_outbound: bool,
    #[prost(bool, tag = "13")]
    pub is_channel_ready: bool,
    #[prost(message, repeated, tag = "36")]
    pub pending_inbound_htlcs: Vec<Htlc>,
    #[prost(message, repeated, tag = "37")]
    pub pending_outbound_htlcs: Vec<Htlc>,
}

/// `InboundHtlcDetails` and `OutboundHtlcDetails`.
#[derive(Clone, PartialEq, Message)]
pub struct Htlc {
    #[prost(uint64, tag = "2")]
    pub amount_msat: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct Bolt11ReceiveRequest {
    #[prost(uint64, optional, tag = "1")]
    pub amount_msat: Option<u64>,
    #[prost(uint32, tag = "3")]
    pub expiry_secs: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct Bolt11ReceiveResponse {
    #[prost(string, tag = "1")]
    pub invoice: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Bolt11SendRequest {
    #[prost(string, tag = "1")]
    pub invoice: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Bolt11SendResponse {
    #[prost(string, tag = "1")]
    pub payment_identifier: String,
}

/// One message of the `SubscribeEvents` stream. `event` is `None` for the kinds not declared in [`Event`].
#[derive(Clone, PartialEq, Message)]
pub struct EventEnvelope {
    #[prost(oneof = "Event", tags = "2, 3, 6")]
    pub event: Option<Event>,
}

#[derive(Clone, PartialEq, Oneof)]
pub enum Event {
    #[prost(message, tag = "2")]
    PaymentSuccessful(PaymentSuccessful),
    #[prost(message, tag = "3")]
    PaymentFailed(PaymentFailed),
    #[prost(message, tag = "6")]
    ChannelStateChanged(ChannelStateChanged),
}

#[derive(Clone, PartialEq, Message)]
pub struct PaymentSuccessful {
    #[prost(string, tag = "1")]
    pub payment_identifier: String,
    #[prost(uint64, optional, tag = "6")]
    pub fee_paid_msat: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PaymentFailed {
    #[prost(string, tag = "1")]
    pub payment_identifier: String,
    #[prost(enumeration = "PaymentFailureReason", optional, tag = "3")]
    pub reason: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Enumeration)]
#[repr(i32)]
pub enum PaymentFailureReason {
    Unspecified = 0,
    RecipientRejected = 1,
    UserAbandoned = 2,
    RetriesExhausted = 3,
    PaymentExpired = 4,
    RouteNotFound = 5,
    UnexpectedError = 6,
    UnknownRequiredFeatures = 7,
    InvoiceRequestExpired = 8,
    InvoiceRequestRejected = 9,
    BlindedPathCreationFailed = 10,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChannelStateChanged {
    /// BOLT 2 `channel_id` once the channel is funded.
    #[prost(string, tag = "1")]
    pub channel_identifier: String,
    #[prost(string, tag = "2")]
    pub user_channel_identifier: String,
    #[prost(enumeration = "ChannelState", tag = "4")]
    pub state: i32,
    #[prost(message, optional, tag = "6")]
    pub reason: Option<ChannelStateChangeReason>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Enumeration)]
#[repr(i32)]
pub enum ChannelState {
    Unspecified = 0,
    Pending = 1,
    Ready = 2,
    Closed = 3,
}

#[derive(Clone, PartialEq, Message)]
pub struct ChannelStateChangeReason {
    #[prost(string, tag = "2")]
    pub message: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ExportPathfindingScoresResponse {
    /// rust-lightning's serialized `ChannelLiquidities`.
    #[prost(bytes = "vec", tag = "1")]
    pub scores: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct GraphListChannelsResponse {
    #[prost(uint64, repeated, tag = "1")]
    pub short_channel_identifiers: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct GraphGetChannelRequest {
    #[prost(uint64, tag = "1")]
    pub short_channel_identifier: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct GraphGetChannelResponse {
    #[prost(message, optional, tag = "1")]
    pub channel: Option<GraphChannel>,
}

/// A channel of the node's network graph.
#[derive(Clone, PartialEq, Message)]
pub struct GraphChannel {
    /// Pubkey hex.
    #[prost(string, tag = "1")]
    pub node_one: String,
    #[prost(string, tag = "2")]
    pub node_two: String,
    /// `None` when the node has not looked the funding output up on chain.
    #[prost(uint64, optional, tag = "3")]
    pub capacity_sats: Option<u64>,
    /// A direction is `None` until its `channel_update` has arrived.
    #[prost(message, optional, tag = "4")]
    pub one_to_two: Option<()>,
    #[prost(message, optional, tag = "5")]
    pub two_to_one: Option<()>,
}
