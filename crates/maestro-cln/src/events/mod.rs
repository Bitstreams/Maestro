//! CLNRest event subscriber.
//!
//! Wraps a Socket.IO-over-engine.io-over-WebSocket connection to lightningd's REST plugin, parses notifications, and
//! forwards them as [`maestro_types::NetworkEvent`]s.
//!
//! The protocol stack is split into orthogonal modules:
//!
//! - [`engine_io`] — packet types `0`-`6`, frame parse/encode
//! - [`socket_io`] — packet types `0`-`6` (separate type space), event extraction
//! - [`mapper`]    — CLN notification → `NetworkEvent`
//! - [`transport`] — TCP/WS connection lifecycle, dispatch loop, heartbeats
//!
//! See [`transport::spawn`] for the public entry point.

pub mod engine_io;
pub mod mapper;
pub(crate) mod resolver;
pub mod socket_io;
pub mod transport;

pub use transport::spawn;
