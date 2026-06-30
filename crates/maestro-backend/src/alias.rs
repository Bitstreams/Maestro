//! Bidirectional alias map: user-facing names (`alice`, `ab_f`) ↔ daemon-side identifiers. See `docs/SPEC.md` §9.
//!
//! Nodes are 1:1. Channels are 1-to-many inbound: both directional `Channel` records of one Lightning channel
//! share one channel_identifier, so it maps to two aliases. `Arc<RwLock>`-synchronized, cheap to clone.
//! Lock-poison propagates via `.expect`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone, Default)]
pub struct AliasMap {
    inner: Arc<RwLock<Inner>>,
}

#[derive(Debug, Default)]
struct Inner {
    /// alias → node_identifier. "What node_identifier do I send for this node?"
    node_outbound: HashMap<String, String>,
    /// node_identifier → alias. "Which node alias did this come from?"
    node_inbound: HashMap<String, String>,
    /// alias → channel_identifier. "What channel_identifier do I send for this channel?" One alias has at most one
    /// outbound channel_identifier (set at open time).
    channel_outbound: HashMap<String, String>,
    /// channel_identifier → aliases the daemon may key inbound events with. Up to two aliases per channel
    /// (the directional pair). One alias can appear under multiple channel_identifier keys (e.g. LND's
    /// `chan_id` and the funding-outpoint hash both pointing at the same alias).
    channel_inbound: HashMap<String, HashSet<String>>,
}

impl AliasMap {
    pub fn new() -> Self {
        Self::default()
    }

    // -- nodes --

    /// Idempotent on the same pair; surfaces a `Conflict` if either side is already bound to a different value.
    pub fn bind_node(&self, alias: &str, node_identifier: &str) -> Result<(), AliasError> {
        let mut g = self.inner.write().expect("alias map poisoned");
        if let Some(existing) = g.node_outbound.get(alias) {
            if existing == node_identifier {
                return Ok(());
            }
            return Err(AliasError::Conflict {
                kind: "node",
                key: alias.to_string(),
                existing: existing.clone(),
                proposed: node_identifier.to_string(),
            });
        }
        if let Some(existing) = g.node_inbound.get(node_identifier) {
            if existing == alias {
                return Ok(());
            }
            return Err(AliasError::Conflict {
                kind: "node-identifier",
                key: node_identifier.to_string(),
                existing: existing.clone(),
                proposed: alias.to_string(),
            });
        }
        g.node_outbound.insert(alias.to_string(), node_identifier.to_string());
        g.node_inbound.insert(node_identifier.to_string(), alias.to_string());
        Ok(())
    }

    /// "What node_identifier do I send for this alias?"
    pub fn node_identifier_of(&self, alias: &str) -> Option<String> {
        self.inner.read().expect("alias map poisoned").node_outbound.get(alias).cloned()
    }

    /// "Which alias does this incoming node_identifier refer to?"
    pub fn alias_of(&self, node_identifier: &str) -> Option<String> {
        self.inner.read().expect("alias map poisoned").node_inbound.get(node_identifier).cloned()
    }

    // -- channels --

    /// First-time binding for a channel alias: sets the outbound channel_identifier AND registers it as a valid
    /// inbound channel_identifier. Idempotent on the same pair; surfaces a `Conflict` if the alias is already
    /// bound to a different outbound channel_identifier.
    pub fn bind_channel(&self, alias: &str, channel_identifier: &str) -> Result<(), AliasError> {
        let mut g = self.inner.write().expect("alias map poisoned");
        if let Some(existing) = g.channel_outbound.get(alias) {
            if existing == channel_identifier {
                return Ok(());
            }
            return Err(AliasError::Conflict {
                kind: "channel",
                key: alias.to_string(),
                existing: existing.clone(),
                proposed: channel_identifier.to_string(),
            });
        }
        g.channel_outbound.insert(alias.to_string(), channel_identifier.to_string());
        g.channel_inbound.entry(channel_identifier.to_string()).or_default().insert(alias.to_string());
        Ok(())
    }

    /// "What channel_identifier do I send for this alias?"
    pub fn channel_identifier_of(&self, alias: &str) -> Option<String> {
        self.inner.read().expect("alias map poisoned").channel_outbound.get(alias).cloned()
    }

    /// "Which aliases does an event keyed by this channel_identifier refer to?" Returns up to two (the directional
    /// pair), sorted — the engine fans events out in this order, so it must be stable across runs; empty if the
    /// channel_identifier was never registered.
    pub fn aliases_of(&self, channel_identifier: &str) -> Vec<String> {
        let mut aliases: Vec<String> = self
            .inner
            .read()
            .expect("alias map poisoned")
            .channel_inbound
            .get(channel_identifier)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default();
        aliases.sort();
        aliases
    }
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum AliasError {
    #[error("{kind} alias conflict: {key:?} already bound to {existing:?}, attempted {proposed:?}")]
    Conflict { kind: &'static str, key: String, existing: String, proposed: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn bind_and_lookup_node() {
        let m = AliasMap::new();
        m.bind_node("alice", "03abc").unwrap();
        assert_eq!(m.node_identifier_of("alice").as_deref(), Some("03abc"));
        assert_eq!(m.alias_of("03abc").as_deref(), Some("alice"));
    }

    #[test]
    fn bind_node_idempotent_on_same_value() {
        let m = AliasMap::new();
        m.bind_node("alice", "03abc").unwrap();
        m.bind_node("alice", "03abc").unwrap();
        assert_eq!(m.node_identifier_of("alice").as_deref(), Some("03abc"));
    }

    #[test]
    fn bind_node_conflict_on_alias() {
        let m = AliasMap::new();
        m.bind_node("alice", "03abc").unwrap();
        let err = m.bind_node("alice", "03def").unwrap_err();
        match err {
            AliasError::Conflict { kind, key, .. } => {
                assert_eq!(kind, "node");
                assert_eq!(key, "alice");
            }
        }
    }

    #[test]
    fn bind_node_conflict_on_public_key() {
        let m = AliasMap::new();
        m.bind_node("alice", "03abc").unwrap();
        let err = m.bind_node("bob", "03abc").unwrap_err();
        match err {
            AliasError::Conflict { kind, .. } => assert_eq!(kind, "node-identifier"),
        }
    }

    #[test]
    fn bind_and_lookup_channel() {
        let m = AliasMap::new();
        m.bind_channel("ab_f", "100x1x0").unwrap();
        assert_eq!(m.channel_identifier_of("ab_f").as_deref(), Some("100x1x0"));
        assert_eq!(m.aliases_of("100x1x0"), vec!["ab_f".to_string()]);
    }

    #[test]
    fn two_aliases_can_bind_same_channel_identifier() {
        // The two directional `Channel` records of one Lightning channel share one channel_identifier —
        // so two aliases.
        let m = AliasMap::new();
        m.bind_channel("ab_f", "100x1x0").unwrap();
        m.bind_channel("ab_b", "100x1x0").unwrap();
        assert_eq!(m.channel_identifier_of("ab_f").as_deref(), Some("100x1x0"));
        assert_eq!(m.channel_identifier_of("ab_b").as_deref(), Some("100x1x0"));
        let mut both = m.aliases_of("100x1x0");
        both.sort();
        assert_eq!(both, vec!["ab_b".to_string(), "ab_f".to_string()]);
    }

    #[test]
    fn clone_shares_state() {
        let m = AliasMap::new();
        let n = m.clone();
        m.bind_node("alice", "03abc").unwrap();
        assert_eq!(n.node_identifier_of("alice").as_deref(), Some("03abc"));
    }

    #[test]
    fn unknown_aliases_return_none() {
        let m = AliasMap::new();
        assert_eq!(m.node_identifier_of("nope"), None);
        assert_eq!(m.alias_of("nope"), None);
        assert_eq!(m.channel_identifier_of("nope"), None);
        assert!(m.aliases_of("nope").is_empty());
    }

    // ---------- concurrent access stress ----------

    #[test]
    fn concurrent_node_binds_all_visible_after_join() {
        use std::thread;
        const THREADS: usize = 8;
        const PER_THREAD: usize = 100;

        let m = AliasMap::new();
        let mut handles = Vec::with_capacity(THREADS);
        for t in 0..THREADS {
            let m = m.clone();
            handles.push(thread::spawn(move || {
                for i in 0..PER_THREAD {
                    let alias = format!("t{t}_n{i}");
                    let pk = format!("pk-{t}-{i}");
                    m.bind_node(&alias, &pk).expect("unique aliases, must not conflict");
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        for (t, i) in [(0, 0), (3, 50), (7, 99)] {
            let alias = format!("t{t}_n{i}");
            let pk = format!("pk-{t}-{i}");
            assert_eq!(m.node_identifier_of(&alias).as_deref(), Some(pk.as_str()));
            assert_eq!(m.alias_of(&pk).as_deref(), Some(alias.as_str()));
        }
    }

    #[test]
    fn concurrent_bind_then_lookup_observes_no_torn_state() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::thread;
        const READERS: usize = 4;
        const WRITES: usize = 500;

        let m = AliasMap::new();
        let stop = Arc::new(AtomicBool::new(false));
        let mut reader_handles = Vec::with_capacity(READERS);
        for _ in 0..READERS {
            let m = m.clone();
            let stop = Arc::clone(&stop);
            reader_handles.push(thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    // For any alias we observe via `node_identifier_of`, the reverse lookup must succeed and return
                    // the same alias.
                    for i in 0..WRITES {
                        let alias = format!("n{i}");
                        if let Some(pk) = m.node_identifier_of(&alias) {
                            let back = m.alias_of(&pk).expect("reverse lookup must succeed for bound alias");
                            assert_eq!(back, alias, "bidirectional map disagrees: {alias} ↔ {pk} ↔ {back}");
                        }
                    }
                }
            }));
        }

        for i in 0..WRITES {
            let alias = format!("n{i}");
            let pk = format!("pk-{i}");
            m.bind_node(&alias, &pk).unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        for h in reader_handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn concurrent_conflict_detection_one_wins_others_error() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::thread;
        const THREADS: usize = 16;

        let m = AliasMap::new();
        let wins = Arc::new(AtomicUsize::new(0));
        let conflicts = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::with_capacity(THREADS);
        for t in 0..THREADS {
            let m = m.clone();
            let wins = Arc::clone(&wins);
            let conflicts = Arc::clone(&conflicts);
            handles.push(thread::spawn(move || {
                let pk = format!("pk-thread-{t}");
                match m.bind_node("contested", &pk) {
                    Ok(_) => {
                        wins.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(AliasError::Conflict { kind, .. }) => {
                        assert_eq!(kind, "node", "wrong conflict kind");
                        conflicts.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(wins.load(Ordering::Relaxed), 1, "exactly one thread should win the alias race");
        assert_eq!(conflicts.load(Ordering::Relaxed), THREADS - 1);
    }
}
