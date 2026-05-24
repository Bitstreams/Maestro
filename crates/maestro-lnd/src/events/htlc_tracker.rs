//! In-flight HTLC cache.
//!
//! LND's `/v2/router/htlcevents` separates HTLC offer (`forward_event`, carries amounts) from HTLC resolution
//! (`settle_event` — preimage only). We cache at `forward_event` keyed by `(incoming_channel, incoming_htlc_id)`
//! and look up at `settle_event` to emit signed balance deltas. Failures evict without emitting. A missed
//! `forward_event` drops the delta and waits for the next reconcile.

use std::collections::HashMap;
use std::sync::Mutex;

/// LND's `event_type` field on each HtlcEvent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HtlcKind {
    /// We originated the payment. Only `outgoing_channel` is one of ours.
    Send,
    /// We're the final destination. Only `incoming_channel` is ours.
    Receive,
    /// Routed through us. Both `incoming_channel` and `outgoing_channel` are ours.
    Forward,
}

#[derive(Debug, Clone)]
pub(crate) struct InFlight {
    pub kind: HtlcKind,
    /// LND's `chan_id` (the form events arrive in) for the inbound leg. Translated to `channel_point` at emit
    /// time.
    pub incoming_channel: String,
    /// LND's `chan_id` for the outbound leg.
    pub outgoing_channel: String,
    pub incoming_amt_msat: u64,
    pub outgoing_amt_msat: u64,
    /// LND's `incoming_htlc_id` wire field — half of the `(incoming_channel, incoming_htlc_id)` cache key.
    pub incoming_htlc_id: String,
}

#[derive(Default)]
pub(crate) struct HtlcTracker {
    /// Keyed by `(incoming_channel, incoming_htlc_id)` — what `settle_event` carries.
    cache: Mutex<HashMap<(String, String), InFlight>>,
}

impl HtlcTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&self, in_flight: InFlight) {
        let key = (in_flight.incoming_channel.clone(), in_flight.incoming_htlc_id.clone());
        self.cache.lock().expect("htlc tracker poisoned").insert(key, in_flight);
    }

    /// Look up + remove. Returns `None` if no matching `forward_event` was seen (a missed event after
    /// reconnect, say). Callers ignore-and-rely-on-reconcile in that case.
    pub fn settle(&self, incoming_channel: &str, incoming_htlc_id: &str) -> Option<InFlight> {
        self.cache
            .lock()
            .expect("htlc tracker poisoned")
            .remove(&(incoming_channel.to_string(), incoming_htlc_id.to_string()))
    }

    /// Drop without emitting (called on `link_fail_event` / `forward_fail_event`).
    pub fn drop_failed(&self, incoming_channel: &str, incoming_htlc_id: &str) {
        self.cache
            .lock()
            .expect("htlc tracker poisoned")
            .remove(&(incoming_channel.to_string(), incoming_htlc_id.to_string()));
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.cache.lock().expect("htlc tracker poisoned").len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(in_ch: &str, in_id: &str, kind: HtlcKind) -> InFlight {
        InFlight {
            kind,
            incoming_channel: in_ch.into(),
            outgoing_channel: "out".into(),
            incoming_amt_msat: 1000,
            outgoing_amt_msat: 999,
            incoming_htlc_id: in_id.into(),
        }
    }

    #[test]
    fn record_and_settle_returns_entry_and_removes_it() {
        let t = HtlcTracker::new();
        t.record(sample("ch1", "42", HtlcKind::Forward));
        assert_eq!(t.len(), 1);
        let resolved = t.settle("ch1", "42").expect("entry present");
        assert_eq!(resolved.kind, HtlcKind::Forward);
        assert_eq!(resolved.incoming_amt_msat, 1000);
        assert_eq!(t.len(), 0);
    }

    #[test]
    fn settle_without_record_returns_none() {
        let t = HtlcTracker::new();
        assert!(t.settle("ch1", "42").is_none());
    }

    #[test]
    fn drop_failed_evicts_without_emitting() {
        let t = HtlcTracker::new();
        t.record(sample("ch1", "42", HtlcKind::Forward));
        t.drop_failed("ch1", "42");
        assert_eq!(t.len(), 0);
        assert!(t.settle("ch1", "42").is_none());
    }

    #[test]
    fn multiple_in_flight_keyed_independently() {
        let t = HtlcTracker::new();
        t.record(sample("ch1", "1", HtlcKind::Forward));
        t.record(sample("ch1", "2", HtlcKind::Forward));
        t.record(sample("ch2", "1", HtlcKind::Forward));
        assert_eq!(t.len(), 3);
        let _ = t.settle("ch1", "1");
        assert_eq!(t.len(), 2);
        assert!(t.settle("ch1", "2").is_some());
        assert!(t.settle("ch2", "1").is_some());
        assert_eq!(t.len(), 0);
    }
}
