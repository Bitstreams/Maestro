use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::event::NetworkEvent;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Implementation {
    Cln,
    Lnd,
    Ldk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Close {
    #[default]
    Cooperative,
    Unilateral,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum StopMode {
    #[default]
    Graceful,
    /// SIGKILL — peers see TCP timeout, no goodbye.
    Crash,
}

/// `identifier` is `#[serde(skip)]` (redundant with the map key); `Network`'s deserializer restores it from the key.
/// `metadata` is `#[serde(flatten)]` so user keys sit alongside the built-in fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    #[serde(skip)]
    pub identifier: String,
    pub implementation: Implementation,
    pub online: bool,
    #[serde(default, flatten)]
    pub metadata: HashMap<String, String>,
}

/// Per-direction channel policy. Field names mirror BOLT 7 `channel_update` / BOLT 2 `accept_channel`. `enabled` is
/// BOLT 7's `disable` bit, inverted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChannelPolicy {
    pub fee_base: u32,
    pub fee_per_million: u32,
    pub htlc_minimum: u64,
    pub htlc_maximum: u64,
    pub cltv_expiry_delta: u16,
    pub enabled: bool,
    /// BOLT 2 caps this at 483.
    pub max_accepted_htlcs: u16,
    pub max_htlc_value_in_flight: u64,
}

/// One [`ChannelPolicy`] value to set. Variants mirror the BOLT 7 `channel_update` fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyChange {
    FeeBase(u32),
    FeePerMillion(u32),
    HtlcMinimum(u64),
    HtlcMaximum(u64),
    CltvExpiryDelta(u16),
    Enabled(bool),
}

/// One direction of a BOLT payment channel. See `docs/SPEC.md` §4.4 for the pairing invariant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Channel {
    #[serde(skip)]
    pub identifier: String,
    pub source: String,
    pub destination: String,
    pub capacity: u64,
    pub balance: u64,
    pub forwards_count: u64,
    pub closed: bool,
    pub policy: ChannelPolicy,
    #[serde(default, flatten)]
    pub metadata: HashMap<String, String>,
}

/// Restores each value's `identifier` from its map key on deserialize — the field is `#[serde(skip)]`, so it's
/// re-filled on read to uphold the §4.2 / §4.4 "identifier equals the key" invariant.
trait KeyedById {
    fn set_identifier(&mut self, id: String);
}
impl KeyedById for Node {
    fn set_identifier(&mut self, id: String) {
        self.identifier = id;
    }
}
impl KeyedById for Channel {
    fn set_identifier(&mut self, id: String) {
        self.identifier = id;
    }
}

fn deserialize_keyed_by_id<'de, D, V>(deserializer: D) -> Result<HashMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de> + KeyedById,
{
    let mut map = HashMap::<String, V>::deserialize(deserializer)?;
    for (key, value) in map.iter_mut() {
        value.set_identifier(key.clone());
    }
    Ok(map)
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Network {
    #[serde(deserialize_with = "deserialize_keyed_by_id")]
    pub nodes: HashMap<String, Node>,
    #[serde(deserialize_with = "deserialize_keyed_by_id")]
    pub channels: HashMap<String, Channel>,
}

impl Network {
    pub fn new() -> Self {
        Self::default()
    }

    /// Both endpoints online and channel not closed.
    pub fn is_channel_active(&self, channel: &Channel) -> bool {
        if channel.closed {
            return false;
        }
        let src_online = self.nodes.get(&channel.source).is_some_and(|n| n.online);
        let dst_online = self.nodes.get(&channel.destination).is_some_and(|n| n.online);
        src_online && dst_online
    }

    /// Outbound active channels `node` sources.
    pub fn out_degree(&self, node: &str) -> u32 {
        self.channels.values().filter(|c| c.source == node && self.is_channel_active(c)).count() as u32
    }

    /// Inbound active channels targeting `node`.
    pub fn in_degree(&self, node: &str) -> u32 {
        self.channels.values().filter(|c| c.destination == node && self.is_channel_active(c)).count() as u32
    }

    /// Number of distinct Lightning channels `node` participates in. Deliberately not `out + in`; under proper pairing
    /// it equals `out_degree`.
    pub fn degree(&self, node: &str) -> u32 {
        self.out_degree(node)
    }

    /// Applied unconditionally. All variants idempotent on replay except `BalanceDelta`, which accumulates — current
    /// producers don't replay, so this is fine. If that ever changes, dedup at the producer.
    pub fn apply(&mut self, event: &NetworkEvent) {
        match event {
            NetworkEvent::NodeWentOffline { node, .. } => {
                if let Some(n) = self.nodes.get_mut(node) {
                    n.online = false;
                }
            }
            NetworkEvent::NodeCameOnline { node, .. } => {
                if let Some(n) = self.nodes.get_mut(node) {
                    n.online = true;
                }
            }
            NetworkEvent::ChannelOpened { channel, source, destination, capacity, .. } => {
                self.channels
                    .entry(channel.clone())
                    .and_modify(|c| {
                        c.source = source.clone();
                        c.destination = destination.clone();
                        c.capacity = *capacity;
                        c.closed = false;
                    })
                    .or_insert_with(|| Channel {
                        identifier: channel.clone(),
                        source: source.clone(),
                        destination: destination.clone(),
                        capacity: *capacity,
                        balance: 0,
                        forwards_count: 0,
                        closed: false,
                        policy: ChannelPolicy::default_for_implementation(),
                        metadata: HashMap::new(),
                    });
            }
            NetworkEvent::ChannelClosed { channel, .. } => {
                if let Some(c) = self.channels.get_mut(channel) {
                    c.closed = true;
                }
            }
            NetworkEvent::BalanceDelta { channel, delta, .. } => {
                if let Some(c) = self.channels.get_mut(channel) {
                    let new_balance = if *delta >= 0 {
                        c.balance.saturating_add(*delta as u64)
                    } else {
                        let abs = (-*delta) as u64;
                        c.balance.saturating_sub(abs)
                    };
                    if new_balance != c.balance {
                        c.balance = new_balance;
                        c.forwards_count = c.forwards_count.saturating_add(1);
                    }
                }
            }
            NetworkEvent::BalanceSet { channel, balance, .. } => {
                if let Some(c) = self.channels.get_mut(channel) {
                    // Reconciliation, not a forward — don't bump forwards_count.
                    c.balance = *balance;
                }
            }
            NetworkEvent::PolicyChanged { channel, policy, .. } => {
                if let Some(c) = self.channels.get_mut(channel) {
                    c.policy = policy.clone();
                }
            }
            // Output-only variants (not modeled on Network).
            NetworkEvent::PeerConnected { .. }
            | NetworkEvent::PeerDisconnected { .. }
            | NetworkEvent::BlockMined { .. }
            | NetworkEvent::GraphSnapshot { .. }
            | NetworkEvent::PaymentAttempted { .. }
            | NetworkEvent::PaymentSettled { .. }
            | NetworkEvent::PaymentFailed { .. }
            | NetworkEvent::InvoiceCreated { .. }
            | NetworkEvent::ExperimentStarted { .. }
            | NetworkEvent::ExperimentStopped { .. }
            | NetworkEvent::BringUpComplete { .. }
            | NetworkEvent::TaskStarted { .. }
            | NetworkEvent::TaskStopped { .. } => {}
        }
    }
}

impl ChannelPolicy {
    /// Stand-in until the implementation pushes its first `channel_update`.
    pub(crate) fn default_for_implementation() -> Self {
        Self {
            fee_base: 1000,
            fee_per_million: 1,
            htlc_minimum: 1,
            htlc_maximum: 0,
            cltv_expiry_delta: 40,
            enabled: true,
            max_accepted_htlcs: 483,
            max_htlc_value_in_flight: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(identifier: &str, online: bool) -> Node {
        Node {
            identifier: identifier.to_string(),
            implementation: Implementation::Cln,
            online,
            metadata: HashMap::new(),
        }
    }

    fn channel(identifier: &str, source: &str, destination: &str) -> Channel {
        Channel {
            identifier: identifier.to_string(),
            source: source.to_string(),
            destination: destination.to_string(),
            capacity: 1_000_000,
            balance: 500_000,
            forwards_count: 0,
            closed: false,
            policy: ChannelPolicy::default_for_implementation(),
            metadata: HashMap::new(),
        }
    }

    fn populated() -> Network {
        let mut n = Network::new();
        n.nodes.insert("alice".into(), node("alice", true));
        n.nodes.insert("bob".into(), node("bob", true));
        n.nodes.insert("carol".into(), node("carol", false));
        n.channels.insert("ab_f".into(), channel("ab_f", "alice", "bob"));
        n.channels.insert("ab_b".into(), channel("ab_b", "bob", "alice"));
        n.channels.insert("ac_f".into(), channel("ac_f", "alice", "carol"));
        n
    }

    #[test]
    fn is_channel_active_excludes_offline() {
        let n = populated();
        let ab = n.channels.get("ab_f").unwrap();
        let ac = n.channels.get("ac_f").unwrap();
        assert!(n.is_channel_active(ab));
        assert!(!n.is_channel_active(ac), "carol is offline");
    }

    #[test]
    fn is_channel_active_excludes_closed() {
        let mut n = populated();
        n.channels.get_mut("ab_f").unwrap().closed = true;
        let ab = n.channels.get("ab_f").unwrap();
        assert!(!n.is_channel_active(ab));
    }

    #[test]
    fn degree_counts_active_only() {
        let n = populated();
        // alice: ab_f outbound, ab_b inbound (both active); ac_f outbound but inactive (carol offline).
        assert_eq!(n.out_degree("alice"), 1);
        assert_eq!(n.in_degree("alice"), 1);
        // degree = out_degree (channels alice participates in), not out + in.
        assert_eq!(n.degree("alice"), 1);
        assert_eq!(n.degree("carol"), 0);
    }

    #[test]
    fn apply_node_offline_idempotent() {
        let mut n = populated();
        let event = NetworkEvent::NodeWentOffline { observer: "test".into(), node: "alice".into() };
        n.apply(&event);
        assert!(!n.nodes.get("alice").unwrap().online);
        n.apply(&event);
        assert!(!n.nodes.get("alice").unwrap().online);
    }

    #[test]
    fn apply_balance_delta_credits_and_bumps_forwards() {
        let mut n = populated();
        let event = NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab_f".into(), delta: 100_000 };
        n.apply(&event);
        assert_eq!(n.channels.get("ab_f").unwrap().balance, 600_000);
        assert_eq!(n.channels.get("ab_f").unwrap().forwards_count, 1);
    }

    #[test]
    fn apply_balance_delta_debits() {
        let mut n = populated();
        n.apply(&NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab_f".into(), delta: -50_000 });
        assert_eq!(n.channels.get("ab_f").unwrap().balance, 450_000);
        assert_eq!(n.channels.get("ab_f").unwrap().forwards_count, 1);
    }

    #[test]
    fn apply_balance_delta_accumulates_across_applies() {
        let mut n = populated();
        for _ in 0..5 {
            n.apply(&NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab_f".into(), delta: 1_000 });
        }
        assert_eq!(n.channels.get("ab_f").unwrap().balance, 505_000);
        assert_eq!(n.channels.get("ab_f").unwrap().forwards_count, 5);
    }

    #[test]
    fn apply_balance_delta_saturates_on_underflow() {
        let mut n = populated();
        // 500k balance, debit 1M → saturates at 0.
        n.apply(&NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab_f".into(), delta: -1_000_000 });
        assert_eq!(n.channels.get("ab_f").unwrap().balance, 0);
    }

    #[test]
    fn apply_balance_delta_zero_delta_no_forward_bump() {
        let mut n = populated();
        n.apply(&NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab_f".into(), delta: 0 });
        assert_eq!(n.channels.get("ab_f").unwrap().forwards_count, 0);
    }

    #[test]
    fn apply_balance_set_overwrites_unconditionally() {
        let mut n = populated();
        n.apply(&NetworkEvent::BalanceSet { observer: "test".into(), channel: "ab_f".into(), balance: 999_999 });
        assert_eq!(n.channels.get("ab_f").unwrap().balance, 999_999);
        // BalanceSet doesn't represent a forward.
        assert_eq!(n.channels.get("ab_f").unwrap().forwards_count, 0);
    }

    #[test]
    fn apply_balance_set_idempotent_on_replay() {
        let mut n = populated();
        let ev = NetworkEvent::BalanceSet { observer: "test".into(), channel: "ab_f".into(), balance: 700_000 };
        n.apply(&ev);
        n.apply(&ev);
        assert_eq!(n.channels.get("ab_f").unwrap().balance, 700_000);
    }

    #[test]
    fn apply_channel_closed() {
        let mut n = populated();
        let event = NetworkEvent::ChannelClosed { observer: "test".into(), channel: "ab_f".into() };
        n.apply(&event);
        assert!(n.channels.get("ab_f").unwrap().closed);
    }

    #[test]
    fn node_serializes_with_flattened_metadata_and_no_identifier() {
        let mut n = node("alice", true);
        n.metadata.insert("region".into(), "us-east".into());
        n.metadata.insert("tier".into(), "hub".into());
        let json: serde_json::Value = serde_json::to_value(&n).unwrap();
        let obj = json.as_object().expect("object");
        assert!(!obj.contains_key("identifier"), "identifier must be skipped on serialize");
        assert!(!obj.contains_key("metadata"), "metadata must be flattened, not nested");
        assert_eq!(obj.get("implementation").unwrap(), "cln");
        assert_eq!(obj.get("online").unwrap(), &serde_json::Value::Bool(true));
        assert_eq!(obj.get("region").unwrap(), "us-east");
        assert_eq!(obj.get("tier").unwrap(), "hub");
    }

    #[test]
    fn channel_serializes_with_flattened_metadata_and_no_identifier() {
        let mut c = channel("ab_f", "alice", "bob");
        c.metadata.insert("zone".into(), "core".into());
        let json: serde_json::Value = serde_json::to_value(&c).unwrap();
        let obj = json.as_object().expect("object");
        assert!(!obj.contains_key("identifier"));
        assert!(!obj.contains_key("metadata"));
        assert_eq!(obj.get("zone").unwrap(), "core");
        assert!(obj.get("policy").unwrap().is_object(), "policy still nested");
    }

    #[test]
    fn identifiers_are_restored_from_keys_on_deserialize() {
        let json = serde_json::to_string(&populated()).unwrap();
        // Serialized form omits the redundant identifier field...
        assert!(!json.contains("\"identifier\""));
        // ...but deserialization re-fills each from its map key (§4.2 / §4.4).
        let restored: Network = serde_json::from_str(&json).unwrap();
        assert!(!restored.nodes.is_empty() && !restored.channels.is_empty(), "fixture has nodes and channels");
        for (key, node) in &restored.nodes {
            assert_eq!(&node.identifier, key, "node identifier restored from key");
        }
        for (key, channel) in &restored.channels {
            assert_eq!(&channel.identifier, key, "channel identifier restored from key");
        }
    }

    #[test]
    fn apply_channel_opened_creates_entry() {
        let mut n = populated();
        n.apply(&NetworkEvent::ChannelOpened {
            observer: "test".into(),
            channel: "new_f".into(),
            source: "alice".into(),
            destination: "bob".into(),
            capacity: 2_000_000,
        });
        let c = n.channels.get("new_f").unwrap();
        assert_eq!(c.capacity, 2_000_000);
        assert!(!c.closed);
    }
}
