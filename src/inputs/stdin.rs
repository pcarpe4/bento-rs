use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin};

use crate::message::Message;
use crate::registry::{StreamInput, Transaction};

/// Streams lines from standard input, one message per non-empty line —
/// parsed as JSON when possible, otherwise wrapped as {"raw": "..."}. The
/// stream shuts down cleanly at EOF, making `bento-rs run` usable as a
/// pipe filter.
struct StdinSource {
    lines: Lines<BufReader<Stdin>>,
}

pub fn new(
    _raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn StreamInput>> {
    Ok(Box::new(StdinSource {
        lines: BufReader::new(tokio::io::stdin()).lines(),
    }))
}

#[async_trait]
impl StreamInput for StdinSource {
    async fn read(&mut self) -> Result<Option<Transaction>> {
        loop {
            let line = match self
                .lines
                .next_line()
                .await
                .context("failed to read stdin")?
            {
                Some(line) => line,
                None => return Ok(None), // EOF
            };
            if line.trim().is_empty() {
                continue;
            }
            let msg = match serde_json::from_str::<serde_json::Value>(&line) {
                Ok(obj @ serde_json::Value::Object(_)) => Message::new(obj),
                Ok(other) => Message::new(serde_json::json!({ "value": other })),
                Err(_) => Message::new(serde_json::json!({ "raw": line.trim() })),
            };
            return Ok(Some(Transaction {
                batch: vec![msg],
                ack: None,
            }));
        }
    }
}
