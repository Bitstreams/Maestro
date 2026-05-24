use serde::{Deserialize, Serialize};

use crate::network::ChannelPolicy;

/// Observed change in the network. Backends fan in to one broadcast channel that drives both `Network::apply` and the
/// output writer. Every variant carries `observer` — the reporting entity's alias, or `"engine"` for engine-synthesized
/// events. See `docs/SPEC.md` §4.6 for the variant catalog and §11 for delta/set semantics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NetworkEvent {
    NodeWentOffline {
        observer: String,
        node: String,
    },
    NodeCameOnline {
        observer: String,
        node: String,
    },
    ChannelOpened {
        observer: String,
        channel: String,
        source: String,
        destination: String,
        capacity: u64,
    },
    ChannelClosed {
        observer: String,
        channel: String,
    },
    /// Signed delta on outgoing balance.
    BalanceDelta {
        observer: String,
        channel: String,
        delta: i64,
    },
    BalanceSet {
        observer: String,
        channel: String,
        balance: u64,
    },
    PeerConnected {
        observer: String,
        peer: String,
    },
    PeerDisconnected {
        observer: String,
        peer: String,
    },
    PolicyChanged {
        observer: String,
        channel: String,
        policy: ChannelPolicy,
    },
    BlockMined {
        observer: String,
        hash: String,
        height: u64,
    },
    /// Pointer to the `<task>/` directory written by the `Snapshot` action (`topology.json` + `beliefs.json` +
    /// `brier.json`). One event per snapshot firing; keeps `events.jsonl` lightweight while the heavy artifacts live
    /// on disk.
    GraphSnapshot {
        observer: String,
        task: String,
        path: String,
    },
    // ---- Action-side: payment lifecycle (synthesized by `Payment` handler) ---------------------------------------------
    /// `pay_invoice` is about to be dispatched. Pair with `PaymentSettled`/`PaymentFailed` via `attempt_identifier` for end-to-end
    /// latency. `observer` is the source's alias.
    PaymentAttempted {
        observer: String,
        source: String,
        destination: String,
        amount: u64,
        attempt_identifier: String,
    },
    /// `pay_invoice` returned Ok.
    PaymentSettled {
        observer: String,
        source: String,
        destination: String,
        amount: u64,
        attempt_identifier: String,
    },
    /// `pay_invoice` returned Err. `reason` is the backend's error string (NO_ROUTE, INSUFFICIENT_BALANCE, etc.).
    PaymentFailed {
        observer: String,
        source: String,
        destination: String,
        amount: u64,
        reason: String,
        attempt_identifier: String,
    },
    /// Destination's `new_invoice` returned Ok. Symmetric to `PaymentAttempted`; `observer` is the destination.
    InvoiceCreated {
        observer: String,
        destination: String,
        amount: u64,
        attempt_identifier: String,
    },
    // ---- Engine-side: experiment + task lifecycle (synthesized by engine/scheduler) ------------------------------------
    /// Engine is fully initialized and tasks are about to be dispatched. `observer` is the sentinel `"engine"`.
    ExperimentStarted {
        observer: String,
        name: String,
        seed: u64,
    },
    /// Engine is shutting down. `reason` is `"completed"` (all tasks finished naturally), `"max_duration"` (CLI cap
    /// fired), or a brief error string.
    ExperimentStopped {
        observer: String,
        reason: String,
    },
    /// Bring-up phase complete: every node provisioned, every channel opened, confirmation blocks mined.
    BringUpComplete {
        observer: String,
        nodes: u32,
        channels: u32,
    },
    /// A scheduler task has begun executing its action.
    TaskStarted {
        observer: String,
        task: String,
    },
    /// A scheduler task has stopped. `outcome` is `"completed"` or `"cancelled"`. `reason` is `"natural"`, `"duration"`,
    /// `"with"`, or `"master"` (engine-wide cancel).
    TaskStopped {
        observer: String,
        task: String,
        outcome: String,
        reason: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balance_delta_round_trips() {
        let e = NetworkEvent::BalanceDelta {
            observer: "test".into(),
            channel: "ab_f".into(),
            delta: -12_345,
        };
        let s = serde_json::to_string(&e).unwrap();
        let back: NetworkEvent = serde_json::from_str(&s).unwrap();
        assert_eq!(e, back);
    }

    #[test]
    fn balance_set_round_trips() {
        let e = NetworkEvent::BalanceSet { observer: "test".into(), channel: "ab_f".into(), balance: 1_000_000 };
        let s = serde_json::to_string(&e).unwrap();
        let back: NetworkEvent = serde_json::from_str(&s).unwrap();
        assert_eq!(e, back);
    }

    #[test]
    fn event_kind_tag_uses_snake_case() {
        let e = NetworkEvent::ChannelClosed { observer: "test".into(), channel: "x".into() };
        let s = serde_json::to_string(&e).unwrap();
        assert!(s.contains("\"kind\":\"channel_closed\""), "got {s}");
    }

    #[test]
    fn balance_delta_kind_tag() {
        let e = NetworkEvent::BalanceDelta {
            observer: "test".into(),
            channel: "x".into(),
            delta: 100,
        };
        let s = serde_json::to_string(&e).unwrap();
        assert!(s.contains("\"kind\":\"balance_delta\""), "got {s}");
    }

    #[test]
    fn balance_set_kind_tag() {
        let e = NetworkEvent::BalanceSet { observer: "test".into(), channel: "x".into(), balance: 100 };
        let s = serde_json::to_string(&e).unwrap();
        assert!(s.contains("\"kind\":\"balance_set\""), "got {s}");
    }

    #[test]
    fn block_mined_round_trips() {
        let e = NetworkEvent::BlockMined { observer: "test".into(), hash: "00000000abcdef".into(), height: 42 };
        let s = serde_json::to_string(&e).unwrap();
        let back: NetworkEvent = serde_json::from_str(&s).unwrap();
        assert_eq!(e, back);
    }
}
