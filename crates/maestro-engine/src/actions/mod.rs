//! Action handlers. One per `Action` variant; [`dispatch`] routes by variant.
//!
//! Most actions are one-shot. `Payment` is the streaming exception: with `rate` set, fires Poissonly up to `count` or
//! cancellation — see [`payment`].

use std::sync::Arc;

use maestro_backend::SettlementBackend;
use maestro_container::ContainerManager;
use maestro_experiment::{Action, SeedRegistry};
use maestro_types::NetworkEvent;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::actions::lifecycle::FactoryHandle;
use crate::backends::BackendRegistry;
use crate::scheduler::ActionOutcome;
use crate::state::EngineState;
use maestro_backend::AliasMap;

pub mod channel;
pub mod lifecycle;
pub mod mining;
pub mod payment;
pub mod snapshot;
pub mod wait;

#[derive(Clone)]
pub struct ActionContext {
    pub state: EngineState,
    pub aliases: AliasMap,
    pub backends: BackendRegistry,
    pub settlement: Arc<dyn SettlementBackend>,
    /// Reserved for future direct-container actions; v1 lifecycle goes through `factory`.
    pub container: Option<Arc<ContainerManager>>,
    pub seeds: SeedRegistry,
    /// Seed-derivation prefix (e.g. `"run.tasks.warmup"`).
    pub task_path: String,
    /// Synthetic events — currently only `OpenChannel` uses this to fill in `source` since the daemon's
    /// `channel_opened` arrives empty.
    pub events_sender: broadcast::Sender<NetworkEvent>,
    pub factory: Option<FactoryHandle>,
    /// Same multiplier/floor as bring-up so runtime `OpenChannel` auto-fund stays consistent.
    pub funding: crate::funding::FundingParams,
    /// `Snapshot` action writes per-task JSON files via this; `None` in dry-run / test contexts that don't need
    /// snapshot output.
    pub snapshot_writer: Option<Arc<crate::writers::snapshot_writer::SnapshotWriter>>,
}

impl std::fmt::Debug for ActionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActionContext")
            .field("task_path", &self.task_path)
            .field("backend_count", &self.backends.len())
            .finish()
    }
}

/// Dispatch an action.
pub async fn dispatch(ctx: ActionContext, action: Action, cancel: CancellationToken) -> ActionOutcome {
    match action {
        Action::Payment(p) => payment::handle(ctx, p, cancel).await,
        Action::AddNode(a) => lifecycle::handle_add_node(ctx, a, cancel).await,
        Action::RemoveNode(a) => lifecycle::handle_remove_node(ctx, a, cancel).await,
        Action::StartNode(a) => lifecycle::handle_start_node(ctx, a, cancel).await,
        Action::StopNode(a) => lifecycle::handle_stop_node(ctx, a, cancel).await,
        Action::OpenChannel(a) => channel::handle_open(ctx, a, cancel).await,
        Action::CloseChannel(a) => channel::handle_close(ctx, a, cancel).await,
        Action::SetChannelPolicy(a) => channel::handle_set_policy(ctx, a, cancel).await,
        Action::MineBlocks(a) => mining::handle(ctx, a, cancel).await,
        Action::Wait(a) => wait::handle(ctx, a, cancel).await,
        Action::Snapshot(a) => snapshot::handle(ctx, a, cancel).await,
    }
}

/// Helper for handlers: yield `Cancelled` if the token is already fired.
pub(crate) fn check_cancelled(cancel: &CancellationToken) -> Option<ActionOutcome> {
    if cancel.is_cancelled() { Some(ActionOutcome::Cancelled) } else { None }
}
