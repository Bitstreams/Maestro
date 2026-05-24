//! LND-side translation cache: `chan_id` → `channel_point`. Engine binds the `channel_point` from
//! `Lnd::open_channel`; LND keys subsequent events under `chan_id`. Populated from `/v1/channels`; unknown
//! identifiers pass through unchanged.

use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Default)]
pub(crate) struct ChannelIdResolver {
    /// `chan_id` → `channel_point` (`funding_txid:output_index`). Also stores `channel_point` →
    /// `channel_point` so callers can call `resolve` uniformly regardless of which shape they received.
    map: Mutex<HashMap<String, String>>,
}

impl ChannelIdResolver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&self, chan_id: &str, channel_point: &str) {
        let mut g = self.map.lock().expect("resolver poisoned");
        g.insert(channel_point.to_string(), channel_point.to_string());
        g.insert(chan_id.to_string(), channel_point.to_string());
    }

    /// Translate an identifier to channel_point. Unknown identifiers pass through unchanged.
    pub fn resolve(&self, identifier: &str) -> String {
        self.map.lock().expect("resolver poisoned").get(identifier).cloned().unwrap_or_else(|| identifier.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_passes_through() {
        let r = ChannelIdResolver::new();
        assert_eq!(r.resolve("12345"), "12345");
    }

    #[test]
    fn chan_id_resolves_to_channel_point() {
        let r = ChannelIdResolver::new();
        r.record("12345", "deadbeef:0");
        assert_eq!(r.resolve("12345"), "deadbeef:0");
        // channel_point resolves to itself.
        assert_eq!(r.resolve("deadbeef:0"), "deadbeef:0");
    }
}
