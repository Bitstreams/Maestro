//! LDK Server's event stream as `NetworkEvent`s.
//!
//! | LDK Server                               | NetworkEvent                              |
//! |------------------------------------------|-------------------------------------------|
//! | `ChannelStateChanged`, state closed      | `ChannelClosed`                           |
//! | any event                                | `BalanceSet` / `BalanceDelta` (see below) |
//!
//! LDK Server's payment events do not name the channels a payment went through, so balances are read from the channel
//! list after every event. A `BalanceDelta` is the change between two reads and can cover more than one payment.

use futures::stream::{BoxStream, StreamExt};
use maestro_types::NetworkEvent;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::warn;

use crate::grpc::{GrpcClient, GrpcError};
use crate::proto::{Channel, ChannelState, Event, EventEnvelope, ListChannelsResponse};

/// How often balances are read again while a channel holds an HTLC.
const SETTLE_INTERVAL: Duration = Duration::from_millis(100);

/// The two anchor outputs of a commitment transaction, paid for by the channel's funder. msat.
const ANCHOR_OUTPUTS: u64 = 2 * 330_000;

pub async fn list_channels(grpc: &GrpcClient) -> Result<Vec<Channel>, GrpcError> {
    let response: ListChannelsResponse = grpc.call("ListChannels", &()).await?;
    Ok(response.channels)
}

/// Local balance of a channel, msat. LDK Server reports what the node can send; the balance adds what that leaves out:
/// the reserve, the HTLCs the node has offered and, for the funder, the anchor outputs.
pub fn balance(channel: &Channel) -> u64 {
    channel.outbound_capacity_msat
        + channel.unspendable_punishment_reserve.unwrap_or(0) * 1000
        + channel.pending_outbound_htlcs.iter().map(|htlc| htlc.amount_msat).sum::<u64>()
        + if channel.is_outbound { ANCHOR_OUTPUTS } else { 0 }
}

/// Returns (events_receiver, reconcile_sender). Send `()` on `reconcile_sender` to trigger an out-of-band BalanceSet
/// reconciliation; the events stream receives a fresh BalanceSet per channel.
pub async fn spawn(
    grpc: GrpcClient,
    observer: String,
    buffer: usize,
) -> Result<(mpsc::Receiver<NetworkEvent>, mpsc::Sender<()>), GrpcError> {
    let mut events = grpc.subscribe().await?;
    let (tx, rx) = mpsc::channel(buffer);
    let (reconcile_sender, mut reconcile_receiver) = mpsc::channel::<()>(8);
    // Resilient subscriber: reconnect on drop with capped backoff; stop when the receiver is gone. See SPEC §11.4.
    tokio::spawn(async move {
        let mut backoff = Duration::from_millis(500);
        loop {
            match run(events, &grpc, &observer, &tx, &mut reconcile_receiver).await {
                Ok(()) => break,
                Err(e) => warn!(error = %e, observer = %observer, "ldk-server subscriber dropped; reconnecting"),
            }
            events = loop {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
                if tx.is_closed() {
                    return;
                }
                match grpc.subscribe().await {
                    Ok(events) => {
                        backoff = Duration::from_millis(500);
                        break events;
                    }
                    Err(e) => warn!(error = %e, observer = %observer, "ldk-server reconnect failed; retrying"),
                }
            };
        }
    });
    Ok((rx, reconcile_sender))
}

/// Report balances, then again after every event, on every reconcile trigger, and every [`SETTLE_INTERVAL`] while a
/// channel holds an HTLC. Returns `Ok` once the receiver is gone.
async fn run(
    mut events: BoxStream<'static, Result<EventEnvelope, GrpcError>>,
    grpc: &GrpcClient,
    observer: &str,
    tx: &mpsc::Sender<NetworkEvent>,
    reconcile_receiver: &mut mpsc::Receiver<()>,
) -> Result<(), GrpcError> {
    let mut reported = HashMap::new();
    while !tx.is_closed() {
        let settling = report_balances(grpc, observer, tx, &mut reported).await?;
        tokio::select! {
            event = events.next() => {
                let event = event.ok_or_else(|| GrpcError::Transport("event stream closed by server".into()))??;
                if let Some(Event::ChannelStateChanged(change)) = event.event
                    && change.state() == ChannelState::Closed
                    && reported.remove(&change.channel_identifier).is_some()
                {
                    let closed =
                        NetworkEvent::ChannelClosed { observer: observer.to_string(), channel: change.channel_identifier };
                    let _ = tx.send(closed).await;
                }
            }
            Some(()) = reconcile_receiver.recv() => reported.clear(),
            () = tokio::time::sleep(SETTLE_INTERVAL), if settling => {}
        }
    }
    Ok(())
}

/// Emit a `BalanceSet` for every ready channel not in `reported` and a `BalanceDelta` for every one whose balance has
/// moved since. Returns whether a channel holds an HTLC, in which case a balance can still move without a further event.
async fn report_balances(
    grpc: &GrpcClient,
    observer: &str,
    tx: &mpsc::Sender<NetworkEvent>,
    reported: &mut HashMap<String, u64>,
) -> Result<bool, GrpcError> {
    let mut settling = false;
    for channel in list_channels(grpc).await?.into_iter().filter(|channel| channel.is_channel_ready) {
        settling |= !(channel.pending_inbound_htlcs.is_empty() && channel.pending_outbound_htlcs.is_empty());
        let balance = balance(&channel);
        let (observer, channel) = (observer.to_string(), channel.channel_identifier);
        let event = match reported.insert(channel.clone(), balance) {
            None => NetworkEvent::BalanceSet { observer, channel, balance },
            Some(previous) if previous != balance => {
                NetworkEvent::BalanceDelta { observer, channel, delta: balance as i64 - previous as i64 }
            }
            Some(_) => continue,
        };
        let _ = tx.send(event).await;
    }
    Ok(settling)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::Htlc;

    #[test]
    fn balance_adds_reserve_offered_htlcs_and_funder_anchors() {
        let mut channel = Channel {
            outbound_capacity_msat: 489_340_000,
            unspendable_punishment_reserve: Some(10_000),
            pending_outbound_htlcs: vec![Htlc { amount_msat: 1_500 }, Htlc { amount_msat: 2_500 }],
            pending_inbound_htlcs: vec![Htlc { amount_msat: 7_000 }],
            is_outbound: true,
            ..Default::default()
        };
        assert_eq!(balance(&channel), 489_340_000 + 10_000_000 + 4_000 + 660_000);
        channel.is_outbound = false;
        assert_eq!(balance(&channel), 489_340_000 + 10_000_000 + 4_000);
    }
}
