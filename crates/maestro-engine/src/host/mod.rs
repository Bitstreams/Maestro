//! Concrete `SettlementBackend` + `NodeFactory` over real Docker.
//!
//! Modules:
//! - [`bitcoind`] regtest settlement
//! - [`cln_factory`] / [`lnd_factory`] / [`ldk_factory`] node provisioning
//! - [`net`] network + port allocation
//!
//! ## Decisions
//! - One Docker network per run (`maestro-<run-id>`). Containers join by
//!   alias; host reaches via `127.0.0.1:<host_port>`.
//! - Sequential port allocation from a base. Operator picks a clean base.
//! - Per-container ephemeral volumes in `/tmp/maestro-<run-id>`,
//!   cleaned on `decommission` (best effort).
//! - Image tags (overridable via `HostConfig`):
//!   `bitcoin/bitcoin:27.0`, `elementsproject/lightningd:v25.05`,
//!   `lightninglabs/lnd:v0.20.1-beta`, `ldk-server:3dd35e8` (built
//!   locally, see README).
//!
//! ## What this doesn't do
//! - Pre-validate Docker reachability (errors on first call).
//! - Pin image digests.
//! - Pretty-print Docker network/port collision errors.
//! - Wait for lightningd plugins to fully load (probe is `getinfo` once).

pub mod bitcoind;
pub mod cln_factory;
pub mod ldk_factory;
pub mod lnd_factory;
pub mod net;
pub mod router;
