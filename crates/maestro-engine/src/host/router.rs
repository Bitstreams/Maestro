//! Routes [`NodeFactory`] calls by `Implementation`.
//!
//! `provision` and `start` pick the factory matching the requested implementation and record the alias's ownership.
//! Lifecycle ops (`graceful_stop`, `decommission`, `crash`) look up that ownership and call only the owning factory.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use maestro_types::Implementation;
use thiserror::Error;

use crate::actions::lifecycle::NodeFactory;
use crate::backends::DynBackend;

#[derive(Debug, Error)]
pub enum RouterError {
    #[error("no factory registered for implementation {0:?}")]
    NoFactory(Implementation),
}

pub struct FactoryRouter {
    factories: HashMap<Implementation, Arc<dyn NodeFactory>>,
    /// alias → implementation, populated on successful `provision`. Removed on `decommission`.
    ownership: Mutex<HashMap<String, Implementation>>,
}

impl FactoryRouter {
    pub fn new(factories: HashMap<Implementation, Arc<dyn NodeFactory>>) -> Self {
        Self { factories, ownership: Mutex::new(HashMap::new()) }
    }

    fn owner_of(&self, alias: &str) -> Option<Implementation> {
        self.ownership.lock().ok()?.get(alias).copied()
    }
}

#[async_trait]
impl NodeFactory for FactoryRouter {
    async fn provision(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        let factory = self
            .factories
            .get(&implementation)
            .ok_or_else(|| Box::new(RouterError::NoFactory(implementation)) as Box<_>)?;
        let backend = factory.provision(alias, implementation).await?;
        if let Ok(mut o) = self.ownership.lock() {
            o.insert(alias.into(), implementation);
        }
        Ok(backend)
    }

    async fn start(
        &self,
        alias: &str,
        implementation: Implementation,
    ) -> Result<DynBackend, Box<dyn std::error::Error + Send + Sync>> {
        let factory = self
            .factories
            .get(&implementation)
            .ok_or_else(|| Box::new(RouterError::NoFactory(implementation)) as Box<_>)?;
        // `start` may fall back to a fresh provision internally, so (re)record ownership either way.
        let backend = factory.start(alias, implementation).await?;
        if let Ok(mut o) = self.ownership.lock() {
            o.insert(alias.into(), implementation);
        }
        Ok(backend)
    }

    async fn graceful_stop(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Volume is kept; the alias stays owned so a subsequent provision picks the same factory.
        let Some(implementation) = self.owner_of(alias) else {
            return Ok(());
        };
        self.factories[&implementation].graceful_stop(alias).await
    }

    async fn decommission(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let implementation = match self.ownership.lock().ok().and_then(|mut o| o.remove(alias)) {
            Some(i) => i,
            None => return Ok(()),
        };
        self.factories[&implementation].decommission(alias).await
    }

    async fn crash(&self, alias: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let Some(implementation) = self.owner_of(alias) else {
            return Ok(());
        };
        self.factories[&implementation].crash(alias).await
    }
}
