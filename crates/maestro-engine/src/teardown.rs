//! Walk the registry, decommission each node. Errors logged, never fatal — partial cleanup beats none.
//!
//! No close-then-stop dance: we just kill containers. Experiments wanting clean settlement should add explicit
//! `CloseChannel` + `StopNode` tasks.

use crate::actions::lifecycle::FactoryHandle;
use crate::backends::BackendRegistry;
use futures::stream::StreamExt;
use tracing::{debug, info, warn};

/// Concurrent decommissions during teardown; capped so the Docker API socket doesn't saturate. See SPEC §10.2.
const TEARDOWN_PARALLELISM: usize = 32;

pub async fn tear_down(factory: FactoryHandle, backends: BackendRegistry) {
    let aliases = backends.aliases();
    info!(count = aliases.len(), "tearing down nodes");
    futures::stream::iter(aliases)
        .for_each_concurrent(TEARDOWN_PARALLELISM, |alias| {
            let factory = factory.clone();
            let backends = backends.clone();
            async move {
                backends.remove(&alias);
                match factory.decommission(&alias).await {
                    Err(e) => warn!(error = %e, %alias, "teardown: decommission failed"),
                    _ => debug!(%alias, "decommissioned"),
                }
            }
        })
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backends::DynBackend;
    use crate::test_support::MockFactory;
    use std::sync::Arc;

    fn dummy_backend(public_key: &str) -> DynBackend {
        Arc::new(crate::test_support::MockBackend::new(public_key))
    }

    #[tokio::test]
    async fn empty_registry_is_noop() {
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        tear_down(factory.clone(), backends.clone()).await;
        assert!(factory.decommissioned().is_empty());
    }

    #[tokio::test]
    async fn decommissions_each_registered_alias() {
        let factory = Arc::new(MockFactory::new());
        let backends = BackendRegistry::new();
        backends.insert("alice".into(), dummy_backend("pk-a"));
        backends.insert("bob".into(), dummy_backend("pk-b"));
        backends.insert("carol".into(), dummy_backend("pk-c"));

        tear_down(factory.clone(), backends.clone()).await;

        let mut decom = factory.decommissioned();
        decom.sort();
        assert_eq!(decom, vec!["alice", "bob", "carol"]);
        assert_eq!(backends.len(), 0);
    }

    #[tokio::test]
    async fn factory_error_does_not_abort_remaining() {
        // Fails on "bob"; alice/carol must still complete.
        struct FailBob {
            decommissioned: std::sync::Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl crate::actions::lifecycle::NodeFactory for FailBob {
            async fn provision(
                &self,
                _: &str,
                _: maestro_types::Implementation,
            ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
                unreachable!()
            }
            async fn start(
                &self,
                _: &str,
                _: maestro_types::Implementation,
            ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
                unreachable!()
            }
            async fn graceful_stop(&self, _: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                Ok(())
            }
            async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                self.decommissioned.lock().unwrap().push(alias.into());
                if alias == "bob" {
                    return Err("bob failed".into());
                }
                Ok(())
            }
            async fn crash(&self, _: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
                Ok(())
            }
        }
        let factory = Arc::new(FailBob { decommissioned: Default::default() });
        let backends = BackendRegistry::new();
        backends.insert("alice".into(), dummy_backend("pk-a"));
        backends.insert("bob".into(), dummy_backend("pk-b"));
        backends.insert("carol".into(), dummy_backend("pk-c"));

        tear_down(factory.clone(), backends.clone()).await;

        // All three attempted; registry fully drained despite bob's error.
        let mut all = factory.decommissioned.lock().unwrap().clone();
        all.sort();
        assert_eq!(all, vec!["alice", "bob", "carol"]);
        assert_eq!(backends.len(), 0);
    }
}
