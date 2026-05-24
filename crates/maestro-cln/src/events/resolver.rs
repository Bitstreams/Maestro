//! CLN-side per-observer event-mapping state: identifier translation + bookkeeper flag.
//!
//! CLN events arrive under different identifier shapes (`channel_id`, `short_channel_id`, `account_id`) depending
//! on the event and on whether gossip has landed; the engine's alias map is keyed on the canonical `channel_id` that
//! `Cln::open_channel` returned. The resolver caches every observed shape → channel_id pair from `listpeerchannels`
//! and inline `channel_state_changed` notifications; `resolve` returns the canonical id or passes through unchanged.
//!
//! Also holds the `bookkeeper_active` flag — runtime-discovered shared state read on every `mapper::map` dispatch.
//! Default `false`: if the startup probe fails, only `forward_event` fires, so forwards still update state.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Default)]
pub(crate) struct ChannelIdentifierResolver {
    /// any-shape → canonical (channel_id from `fundchannel`).
    map: Mutex<HashMap<String, String>>,
    /// True iff the bookkeeper plugin is loaded on this observer's daemon. Set once at startup; read on every
    /// event dispatch. See module docs for the semantics.
    bookkeeper_active: AtomicBool,
}

impl ChannelIdentifierResolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `alternate` and `canonical` refer to the same channel. The canonical maps to itself too so a
    /// later `resolve(canonical)` returns canonical (not None).
    pub fn record(&self, alternate: &str, canonical: &str) {
        let mut g = self.map.lock().expect("resolver poisoned");
        g.insert(canonical.to_string(), canonical.to_string());
        g.insert(alternate.to_string(), canonical.to_string());
    }

    /// Translate an identifier of any known shape into the canonical `channel_id`. If we don't know the mapping,
    /// returns the input unchanged — the engine will then silently drop the event, and the next reconciliation
    /// query will catch up.
    pub fn resolve(&self, identifier: &str) -> String {
        self.map.lock().expect("resolver poisoned").get(identifier).cloned().unwrap_or_else(|| identifier.to_string())
    }

    /// Set the bookkeeper-plugin-active flag. Called once at startup by transport after probing the daemon.
    pub fn set_bookkeeper_active(&self, on: bool) {
        self.bookkeeper_active.store(on, Ordering::Relaxed);
    }

    /// Read the bookkeeper-plugin-active flag. Consulted by the mapper to pick the canonical delta stream and
    /// avoid double-counting.
    pub fn bookkeeper_active(&self) -> bool {
        self.bookkeeper_active.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_passes_through_unchanged() {
        let r = ChannelIdentifierResolver::new();
        assert_eq!(r.resolve("103x2x1"), "103x2x1");
    }

    #[test]
    fn recorded_pair_resolves_in_both_directions() {
        let r = ChannelIdentifierResolver::new();
        r.record("103x2x1", "deadbeef-channel-id");
        assert_eq!(r.resolve("103x2x1"), "deadbeef-channel-id");
        // The canonical resolves to itself.
        assert_eq!(r.resolve("deadbeef-channel-id"), "deadbeef-channel-id");
    }

    #[test]
    fn multiple_alternates_per_canonical() {
        let r = ChannelIdentifierResolver::new();
        let canonical = "deadbeef-channel-id";
        r.record("103x2x1", canonical);
        r.record("alt-form-2", canonical);
        assert_eq!(r.resolve("103x2x1"), canonical);
        assert_eq!(r.resolve("alt-form-2"), canonical);
    }
}
