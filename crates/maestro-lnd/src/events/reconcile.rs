//! Reconcile-time channel-balance snapshotting. `reconcile_now` queries `/v1/channels`, emits one `BalanceSet`
//! per channel keyed by the BOLT 2 channel identifier (the form CLN uses natively and the engine binds
//! aliases on), and populates the resolver with every observed (LND `chan_id`, `channel_point`) pair. See
//! `docs/SPEC.md` §11.4.

use crate::bolt2;
use crate::events::resolver::ChannelIdResolver;
use crate::http::{HttpClient, HttpError};
use maestro_types::NetworkEvent;
use reqwest::Method;
use serde::Deserialize;
use tokio::sync::mpsc;
use tracing::{trace, warn};

/// Query `/v1/channels`, emit a `BalanceSet` for every channel, populate `resolver`. Used at backend startup
/// and on engine-triggered reconcile.
pub(crate) async fn reconcile_now(
    http: &HttpClient,
    observer: &str,
    tx: &mpsc::Sender<NetworkEvent>,
    resolver: &ChannelIdResolver,
) -> Result<(), HttpError> {
    let snapshot = list_channels(http).await?;
    for entry in snapshot {
        resolver.record(&entry.chan_id, &entry.channel_point);
        let channel_identifier = match bolt2::channel_identifier_from_channel_point(&entry.channel_point) {
            Ok(identifier) => identifier,
            Err(e) => {
                warn!(channel_point = %entry.channel_point, error = %e,
                    "LND reconcile: cannot derive channel identifier; skipping BalanceSet");
                continue;
            }
        };
        let ev = NetworkEvent::BalanceSet {
            observer: observer.to_string(),
            channel: channel_identifier,
            balance: entry.balance,
        };
        if tx.send(ev).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

/// Per-channel info from `/v1/channels`. The engine binds `channel_point` at open time, so we surface both that
/// and `chan_id` (the form htlc events use) so callers can populate the [`ChannelIdResolver`].
pub struct ChannelEntry {
    pub chan_id: String,
    pub channel_point: String,
    pub balance: u64,
}

/// Call `/v1/channels` and return per-channel data. Channels without either `chan_id` or `channel_point` (i.e.
/// pending) are skipped.
pub async fn list_channels(http: &HttpClient) -> Result<Vec<ChannelEntry>, HttpError> {
    #[derive(Deserialize)]
    struct Resp {
        #[serde(default)]
        channels: Vec<Ch>,
    }
    #[derive(Deserialize)]
    struct Ch {
        #[serde(default)]
        chan_id: Option<String>,
        #[serde(default)]
        channel_point: Option<String>,
        #[serde(default)]
        local_balance: Option<String>,
    }

    trace!("GET /v1/channels");
    let response: Resp = http.call(Method::GET, "/v1/channels", None).await?;
    let mut out = Vec::with_capacity(response.channels.len());
    for c in response.channels {
        let (Some(chan_id), Some(channel_point)) = (c.chan_id, c.channel_point) else {
            continue;
        };
        let bal_sat: u64 = match c.local_balance.as_deref().and_then(|s| s.parse().ok()) {
            Some(n) => n,
            None => continue,
        };
        out.push(ChannelEntry { chan_id, channel_point, balance: bal_sat.saturating_mul(1000) });
    }
    Ok(out)
}
