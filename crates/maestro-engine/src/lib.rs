//! Experiment orchestration: state, schedule, backends, lifecycle.

pub mod actions;
pub mod backends;
pub mod beliefs;
pub mod engine;
pub mod funding;
pub mod graph_distance;
pub mod host;
pub mod scheduler;
pub mod startup;
pub mod state;
pub mod targets;
pub mod teardown;
pub mod writers;

/// Mocks + fixture builders shared by unit tests across the crate. Test-only; stripped from release builds.
/// Integration tests in `tests/` build their own mocks inline (Cargo can't expose `cfg(test)` modules across
/// the lib/integration-test boundary).
#[cfg(test)]
pub(crate) mod test_support;

pub use actions::{ActionContext, dispatch as dispatch_action};
pub use backends::{BackendRegistry, DynBackend};
pub use engine::{Engine, EngineConfig, EngineError, RunSummary, resolve_topology_path};
pub use funding::FundingParams;
pub use maestro_backend::{AliasError, AliasMap};
pub use scheduler::{ActionHandler, ActionOutcome, Schedule, ScheduleError, ScheduleHandle, TaskFinish};
pub use state::{EngineState, ReconcileRequest, StateConfig, StateDriver};
pub use targets::{resolve_channels, resolve_nodes};
pub use writers::event_writer::{EventWriter, EventWriterError, EventWriterStats};
pub use writers::snapshot_writer::SnapshotWriter;
