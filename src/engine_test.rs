//! Engine-level tests: scripted streaming inputs and a recording output
//! exercise batching and acknowledgement semantics without processes or
//! sockets.

use std::collections::VecDeque;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{oneshot, watch};

use crate::config::Batching;
use crate::engine::Stream;
use crate::message::Message;
use crate::registry::{Output, StreamInput, Transaction};

/// Yields pre-scripted transactions, then reports exhaustion.
struct Scripted {
    transactions: VecDeque<Transaction>,
}

#[async_trait]
impl StreamInput for Scripted {
    async fn read(&mut self) -> Result<Option<Transaction>> {
        Ok(self.transactions.pop_front())
    }
}

/// Records the size of every batch written.
struct Recording {
    writes: Arc<Mutex<Vec<usize>>>,
}

#[async_trait]
impl Output for Recording {
    async fn write(&self, batch: &[Message]) -> Result<()> {
        self.writes.lock().unwrap().push(batch.len());
        Ok(())
    }
}

fn transaction(n: usize) -> (Transaction, oneshot::Receiver<Result<(), String>>) {
    let (ack_tx, ack_rx) = oneshot::channel();
    let batch = (0..n)
        .map(|i| Message::new(serde_json::json!({ "i": i })))
        .collect();
    (
        Transaction {
            batch,
            ack: Some(ack_tx),
        },
        ack_rx,
    )
}

#[tokio::test]
async fn streaming_delivers_and_acks_per_transaction() {
    let (txn, ack) = transaction(2);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (stream, metrics) = Stream::test_streaming(
        "t",
        Box::new(Scripted {
            transactions: VecDeque::from([txn]),
        }),
        Arc::new(Recording {
            writes: writes.clone(),
        }),
        None,
    );

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    stream.run(shutdown_rx).await; // returns once the input is exhausted

    assert_eq!(*writes.lock().unwrap(), vec![2]);
    assert_eq!(ack.await.unwrap(), Ok(()));
    assert_eq!(metrics.received.load(Relaxed), 2);
    assert_eq!(metrics.sent.load(Relaxed), 2);
    assert_eq!(metrics.batches.load(Relaxed), 1);
}

#[tokio::test]
async fn batching_flushes_on_count_and_remainder_on_eof() {
    let mut transactions = VecDeque::new();
    let mut acks = Vec::new();
    for _ in 0..3 {
        let (txn, ack) = transaction(1);
        transactions.push_back(txn);
        acks.push(ack);
    }
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (stream, metrics) = Stream::test_streaming(
        "t",
        Box::new(Scripted { transactions }),
        Arc::new(Recording {
            writes: writes.clone(),
        }),
        Some(Batching {
            count: 2,
            period: None,
        }),
    );

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    stream.run(shutdown_rx).await;

    assert_eq!(
        *writes.lock().unwrap(),
        vec![2, 1],
        "two flushed on count, the third on EOF"
    );
    for ack in acks {
        assert_eq!(ack.await.unwrap(), Ok(()));
    }
    assert_eq!(metrics.sent.load(Relaxed), 3);
    assert_eq!(metrics.batches.load(Relaxed), 2);
}

#[tokio::test]
async fn batching_flushes_on_period() {
    /// One transaction immediately, then blocks forever (like an idle
    /// socket), so only the period timer can flush.
    struct OneThenIdle {
        first: Option<Transaction>,
    }

    #[async_trait]
    impl StreamInput for OneThenIdle {
        async fn read(&mut self) -> Result<Option<Transaction>> {
            match self.first.take() {
                Some(txn) => Ok(Some(txn)),
                None => std::future::pending().await,
            }
        }
    }

    let (txn, ack) = transaction(1);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (stream, _metrics) = Stream::test_streaming(
        "t",
        Box::new(OneThenIdle { first: Some(txn) }),
        Arc::new(Recording {
            writes: writes.clone(),
        }),
        Some(Batching {
            count: 0,
            period: Some(Duration::from_millis(20)),
        }),
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(stream.run(shutdown_rx));

    // The ack resolving proves the period flush delivered the message
    // while the input was still blocked reading.
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), ack)
            .await
            .expect("period flush never happened")
            .unwrap(),
        Ok(())
    );
    assert_eq!(*writes.lock().unwrap(), vec![1]);

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
}

#[tokio::test]
async fn buffered_stream_acks_on_persist_not_on_delivery() {
    /// Fails the first write, succeeds afterwards.
    struct FlakyOutput {
        failures_left: Mutex<u32>,
        writes: Arc<Mutex<Vec<usize>>>,
    }

    #[async_trait]
    impl Output for FlakyOutput {
        async fn write(&self, batch: &[Message]) -> Result<()> {
            let mut left = self.failures_left.lock().unwrap();
            if *left > 0 {
                *left -= 1;
                anyhow::bail!("simulated outage");
            }
            self.writes.lock().unwrap().push(batch.len());
            Ok(())
        }
    }

    let dir = std::env::temp_dir().join(format!(
        "bento-rs-engine-buffer-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let (txn, ack) = transaction(2);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let (stream, metrics) = Stream::test_streaming_with_buffer(
        "t",
        Box::new(Scripted {
            transactions: VecDeque::from([txn]),
        }),
        Arc::new(FlakyOutput {
            failures_left: Mutex::new(1),
            writes: writes.clone(),
        }),
        None,
        Some(crate::buffer::FileBufferConf {
            directory: dir.to_string_lossy().to_string(),
            segment_bytes: 1 << 20,
        }),
    );

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let handle = tokio::spawn(stream.run(shutdown_rx));

    // The ack resolves as soon as the append is fsync'd — while the
    // output is still failing its first attempt.
    let acked = tokio::time::timeout(Duration::from_millis(500), ack)
        .await
        .expect("ack should not wait for delivery")
        .unwrap();
    assert_eq!(acked, Ok(()));

    // The stream finishes once the retry succeeds and the buffer drains.
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("stream should finish after the retry")
        .unwrap();
    assert_eq!(*writes.lock().unwrap(), vec![2]);
    assert_eq!(metrics.received.load(Relaxed), 2);
    assert_eq!(metrics.sent.load(Relaxed), 2);
    assert_eq!(metrics.output_errors.load(Relaxed), 1);

    let _ = std::fs::remove_dir_all(&dir);
}
