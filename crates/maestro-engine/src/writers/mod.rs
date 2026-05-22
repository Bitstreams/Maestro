//! Run-dir output subsystems. One file-writing subsystem per artifact type:
//!
//! - [`event_writer`] — streams every `NetworkEvent` into `events.jsonl`.
//! - [`snapshot_writer`] — writes one `<task>.json` per `Snapshot` action firing.
//!
//! Both anchor their timestamps to a shared `t0` (engine startup) so artifact times stay comparable.

pub mod event_writer;
pub mod snapshot_writer;
