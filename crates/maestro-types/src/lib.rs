//! Maestro core data types.
//!
//! Money: msat unless the field name says otherwise (`ppm`, etc). Time: `std::time::Duration`. Rates: `f64` events per
//! second.

mod event;
mod identifier;
mod network;

pub use event::NetworkEvent;
pub use identifier::{IdentifierError, RESERVED_KEYWORDS, deserialize_shape, validate_shape};
pub use network::{Channel, ChannelPolicy, Close, Implementation, Network, Node, PolicyChange, StopMode};
