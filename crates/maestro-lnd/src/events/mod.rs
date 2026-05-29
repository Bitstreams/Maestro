//! LND event subscriber.
//!
//! Wraps long-lived chunked-transfer GETs/POSTs against LND's REST gateway, parses NDJSON, and forwards `NetworkEvent`s
//! through an mpsc.
//!
//! Modules:
//!  * [`streaming`]    — chunked NDJSON line parser and `{"result":...}` unwrapper
//!  * [`mapper`]       — LND notification → `NetworkEvent`
//!  * [`transport`]    — task spawning, mpsc fan-in
//!  * [`reconcile`]    — `/v1/channels` snapshot for reconcile (initial + engine-triggered); emits `BalanceSet`
//!  * [`htlc_tracker`] — in-flight HTLC cache for `forward_event` → `settle_event` pairing; drives `BalanceDelta`s
//!  * [`resolver`]     — `chan_id` ↔ `channel_point` translation, populated from `/v1/channels`

pub(crate) mod htlc_tracker;
pub mod mapper;
pub mod reconcile;
pub(crate) mod resolver;
pub mod streaming;
pub mod transport;

pub use transport::spawn;
