//! Alias → `Arc<dyn NodeBackend>`. Populated at startup, read by action handlers. Cheap to clone (`Arc<RwLock>`).

use maestro_backend::NodeBackend;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Object-safe node backend; holds heterogeneous impls (CLN, LND, ...).
pub type DynBackend = Arc<dyn NodeBackend>;

#[derive(Clone, Default)]
pub struct BackendRegistry {
    inner: Arc<RwLock<HashMap<String, DynBackend>>>,
}

impl std::fmt::Debug for BackendRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackendRegistry").field("count", &self.len()).finish()
    }
}

impl BackendRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, alias: String, backend: DynBackend) {
        self.inner.write().unwrap().insert(alias, backend);
    }

    pub fn get(&self, alias: &str) -> Option<DynBackend> {
        self.inner.read().unwrap().get(alias).cloned()
    }

    pub fn remove(&self, alias: &str) -> Option<DynBackend> {
        self.inner.write().unwrap().remove(alias)
    }

    pub fn len(&self) -> usize {
        self.inner.read().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Clones strings; doesn't hold the lock past return.
    pub fn aliases(&self) -> Vec<String> {
        self.inner.read().unwrap().keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use maestro_backend::{BackendError, NodeBackend};
    use maestro_types::{Close, NetworkEvent, StopMode};

    /// Minimal fake; richer one lives in `crate::test_support`.
    pub(super) struct DummyBackend(pub String);

    #[async_trait]
    impl NodeBackend for DummyBackend {
        async fn stop(&self, _: StopMode) -> Result<(), BackendError> {
            Ok(())
        }
        async fn identifier(&self) -> Result<String, BackendError> {
            Ok(self.0.clone())
        }
        async fn new_address(&self) -> Result<String, BackendError> {
            Ok("bcrt1q-dummy".into())
        }
        async fn wallet_balance(&self) -> Result<u64, BackendError> {
            Ok(0)
        }
        async fn connect_peer(&self, _: &str, _: &str) -> Result<(), BackendError> {
            Ok(())
        }
        async fn open_channel(&self, _: &str, _: u64, _: u64) -> Result<String, BackendError> {
            Ok("ch_x".into())
        }
        async fn pay_invoice(&self, _: &str) -> Result<u64, BackendError> {
            Ok(0)
        }
        async fn new_invoice(&self, _: u64) -> Result<String, BackendError> {
            Ok("lnbcrt".into())
        }
        async fn close_channel(&self, _: &str, _: Close) -> Result<(), BackendError> {
            Ok(())
        }
        async fn update_policy(
            &self,
            _: &str,
            _: Option<u32>,
            _: Option<u32>,
            _: Option<u64>,
            _: Option<u64>,
            _: Option<u16>,
            _: Option<bool>,
        ) -> Result<(), BackendError> {
            Ok(())
        }
        async fn subscribe_events(&self) -> Result<BoxStream<'static, NetworkEvent>, BackendError> {
            Ok(Box::pin(futures::stream::empty()))
        }
        async fn reconcile(&self) -> Result<(), BackendError> {
            Ok(())
        }
        async fn local_channel_balances(&self) -> Result<Vec<(String, u64)>, BackendError> {
            Ok(Vec::new())
        }
        async fn snapshot(
            &self,
            _network: &maestro_types::Network,
            _aliases: &maestro_backend::AliasMap,
        ) -> Result<maestro_backend::ChannelBeliefs, BackendError> {
            Ok(maestro_backend::ChannelBeliefs::new())
        }
    }

    #[test]
    fn insert_and_get() {
        let reg = BackendRegistry::new();
        reg.insert("alice".into(), Arc::new(DummyBackend("a-pub".into())));
        assert!(reg.get("alice").is_some());
        assert!(reg.get("bob").is_none());
    }

    #[test]
    fn remove() {
        let reg = BackendRegistry::new();
        reg.insert("alice".into(), Arc::new(DummyBackend("a".into())));
        let removed = reg.remove("alice");
        assert!(removed.is_some());
        assert_eq!(reg.len(), 0);
    }

    #[test]
    fn aliases_snapshot() {
        let reg = BackendRegistry::new();
        reg.insert("alice".into(), Arc::new(DummyBackend("a".into())));
        reg.insert("bob".into(), Arc::new(DummyBackend("b".into())));
        let mut names = reg.aliases();
        names.sort();
        assert_eq!(names, vec!["alice", "bob"]);
    }

    #[test]
    fn clone_shares_state() {
        let r1 = BackendRegistry::new();
        let r2 = r1.clone();
        r1.insert("alice".into(), Arc::new(DummyBackend("a".into())));
        assert!(r2.get("alice").is_some());
    }
}
