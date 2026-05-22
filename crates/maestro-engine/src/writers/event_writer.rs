//! `events.jsonl` writer: one JSON record per event, stamped `timestamp = now - t0` in seconds.
//!
//! A tokio task owns the file. Producers send via an mpsc; we stamp, serialize, BufWriter-write, flush on shutdown. No
//! per-line fsync — crash may lose a bufferful. Fine for a research log.
//!
//! Default buffer 1024 records ≈ 300ms headroom at the 3.3k ev/s target. Drop all senders to drain + close.

use maestro_types::NetworkEvent;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::time::Instant;
use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::{debug, error};

/// `timestamp` flattens alongside variant fields so each line is a single flat JSON object.
#[derive(Debug, Clone, Serialize)]
struct Record<'a> {
    /// Seconds since experiment start (sub-second precision).
    timestamp: f64,
    #[serde(flatten)]
    event: &'a NetworkEvent,
}

#[derive(Debug)]
pub struct EventWriter {
    tx: mpsc::Sender<NetworkEvent>,
    handle: JoinHandle<EventWriterStats>,
}

#[derive(Debug, Clone)]
pub struct EventWriterStats {
    pub lines_written: u64,
    pub path: PathBuf,
}

#[derive(Debug, thiserror::Error)]
pub enum EventWriterError {
    #[error("could not open {path}: {source}")]
    Open {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

impl EventWriter {
    /// `timestamp = 0` anchors to the moment this returns. Buffer default 1024.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, EventWriterError> {
        Self::with_capacity(path, 1024).await
    }

    pub async fn with_capacity(path: impl AsRef<Path>, buffer: usize) -> Result<Self, EventWriterError> {
        let path = path.as_ref().to_path_buf();
        let file = File::create(&path).await.map_err(|source| EventWriterError::Open { path: path.clone(), source })?;
        let writer = BufWriter::new(file);
        let t0 = Instant::now();
        let (tx, rx) = mpsc::channel(buffer);
        let path_clone = path.clone();
        let handle = tokio::spawn(async move {
            let result = run_writer(rx, writer, t0).await;
            EventWriterStats { lines_written: result, path: path_clone }
        });
        Ok(Self { tx, handle })
    }

    pub fn sender(&self) -> mpsc::Sender<NetworkEvent> {
        self.tx.clone()
    }

    /// Drains and flushes. Producers must drop their sender clones first or this hangs forever.
    pub async fn close(self) -> EventWriterStats {
        drop(self.tx);
        match self.handle.await {
            Ok(r) => r,
            Err(e) => {
                error!(error = %e, "output writer task panicked");
                EventWriterStats { lines_written: 0, path: PathBuf::new() }
            }
        }
    }
}

async fn run_writer(mut rx: mpsc::Receiver<NetworkEvent>, mut writer: BufWriter<File>, t0: Instant) -> u64 {
    let mut lines: u64 = 0;
    while let Some(event) = rx.recv().await {
        let timestamp = t0.elapsed().as_secs_f64();
        let record = Record { timestamp, event: &event };
        let json = match serde_json::to_vec(&record) {
            Ok(v) => v,
            Err(e) => {
                error!(error = %e, "could not serialize event; dropping");
                continue;
            }
        };
        if let Err(e) = writer.write_all(&json).await {
            error!(error = %e, "writing event line failed; closing writer");
            break;
        }
        if let Err(e) = writer.write_all(b"\n").await {
            error!(error = %e, "writing newline failed; closing writer");
            break;
        }
        lines += 1;
    }
    if let Err(e) = writer.flush().await {
        error!(error = %e, "final flush failed");
    }
    debug!(lines, "output writer drained");
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use maestro_types::NetworkEvent;
    use std::time::Duration;
    use tempfile::tempdir;

    async fn read_lines(p: &Path) -> Vec<String> {
        let s = tokio::fs::read_to_string(p).await.unwrap();
        s.lines().map(|l| l.to_string()).collect()
    }

    #[tokio::test]
    async fn writes_events_with_timestamp_field() {
        let d = tempdir().unwrap();
        let path = d.path().join("events.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let tx = w.sender();
        tx.send(NetworkEvent::BlockMined { observer: "test".into(), hash: "abc".into(), height: 42 }).await.unwrap();
        drop(tx);
        let result = w.close().await;
        assert_eq!(result.lines_written, 1);

        let lines = read_lines(&path).await;
        assert_eq!(lines.len(), 1);
        let v: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        // Fields from BlockMined are flattened.
        assert_eq!(v["kind"], "block_mined");
        assert_eq!(v["hash"], "abc");
        assert_eq!(v["height"], 42);
        // timestamp exists, is non-negative, and less than a generous 5s.
        let timestamp = v["timestamp"].as_f64().expect("timestamp field present");
        assert!((0.0..5.0).contains(&timestamp), "timestamp = {timestamp}");
    }

    #[tokio::test]
    async fn emits_one_line_per_event_in_order() {
        let d = tempdir().unwrap();
        let path = d.path().join("e.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let tx = w.sender();
        for i in 0..5_u64 {
            tx.send(NetworkEvent::BlockMined { observer: "test".into(), hash: format!("h{i}"), height: i })
                .await
                .unwrap();
        }
        drop(tx);
        let result = w.close().await;
        assert_eq!(result.lines_written, 5);

        let lines = read_lines(&path).await;
        assert_eq!(lines.len(), 5);
        for (i, line) in lines.iter().enumerate() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(v["height"], i as u64);
        }
    }

    #[tokio::test]
    async fn timestamp_field_increases_monotonically() {
        let d = tempdir().unwrap();
        let path = d.path().join("e.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let tx = w.sender();
        tx.send(NetworkEvent::BlockMined { observer: "test".into(), hash: "a".into(), height: 1 }).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        tx.send(NetworkEvent::BlockMined { observer: "test".into(), hash: "b".into(), height: 2 }).await.unwrap();
        drop(tx);
        w.close().await;

        let lines = read_lines(&path).await;
        let t1: f64 = serde_json::from_str::<serde_json::Value>(&lines[0]).unwrap()["timestamp"].as_f64().unwrap();
        let t2: f64 = serde_json::from_str::<serde_json::Value>(&lines[1]).unwrap()["timestamp"].as_f64().unwrap();
        assert!(t2 > t1, "t2={t2} not greater than t1={t1}");
        assert!(t2 - t1 >= 0.04, "expected ≥40ms gap, got {}", t2 - t1);
    }

    #[tokio::test]
    async fn balance_delta_records_serialize() {
        let d = tempdir().unwrap();
        let path = d.path().join("e.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let tx = w.sender();
        tx.send(NetworkEvent::BalanceDelta { observer: "test".into(), channel: "ab".into(), delta: -1_000 })
            .await
            .unwrap();
        drop(tx);
        w.close().await;
        let lines = read_lines(&path).await;
        let v: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        assert_eq!(v["kind"], "balance_delta");
        assert_eq!(v["delta"], -1_000);
        assert!(v.get("event_identifier").is_none());
    }

    #[tokio::test]
    async fn balance_set_records_serialize() {
        let d = tempdir().unwrap();
        let path = d.path().join("e.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let tx = w.sender();
        tx.send(NetworkEvent::BalanceSet { observer: "test".into(), channel: "ab".into(), balance: 500_000 })
            .await
            .unwrap();
        drop(tx);
        w.close().await;
        let lines = read_lines(&path).await;
        let v: serde_json::Value = serde_json::from_str(&lines[0]).unwrap();
        assert_eq!(v["kind"], "balance_set");
        assert_eq!(v["balance"], 500_000);
    }

    #[tokio::test]
    async fn empty_run_creates_empty_file() {
        let d = tempdir().unwrap();
        let path = d.path().join("e.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let result = w.close().await;
        assert_eq!(result.lines_written, 0);
        assert!(path.exists());
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), "");
    }

    #[tokio::test]
    async fn open_fails_for_unwritable_path() {
        let err = EventWriter::open("/this/path/does/not/exist/events.jsonl").await.unwrap_err();
        assert!(matches!(err, EventWriterError::Open { .. }));
    }

    #[tokio::test]
    async fn multiple_senders_all_write() {
        let d = tempdir().unwrap();
        let path = d.path().join("e.jsonl");
        let w = EventWriter::open(&path).await.unwrap();
        let s1 = w.sender();
        let s2 = w.sender();
        let s3 = w.sender();
        s1.send(NetworkEvent::BlockMined { observer: "test".into(), hash: "x".into(), height: 1 }).await.unwrap();
        s2.send(NetworkEvent::BlockMined { observer: "test".into(), hash: "y".into(), height: 2 }).await.unwrap();
        s3.send(NetworkEvent::BlockMined { observer: "test".into(), hash: "z".into(), height: 3 }).await.unwrap();
        drop(s1);
        drop(s2);
        drop(s3);
        let result = w.close().await;
        assert_eq!(result.lines_written, 3);
    }
}
