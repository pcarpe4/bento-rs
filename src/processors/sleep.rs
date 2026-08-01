use anyhow::{Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::config::parse_duration;
use crate::message::Message;
use crate::registry::Processor;

/// Pauses the pipeline for a fixed duration on every batch — a crude
/// throttle for rate-limited downstream systems. Sleeps once per batch, not
/// per message.
#[derive(Deserialize)]
struct SleepConfig {
    duration: String,
}

struct SleepProcessor {
    duration: std::time::Duration,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let cfg: SleepConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    let duration = parse_duration(&cfg.duration).context("invalid duration")?;
    Ok(Box::new(SleepProcessor { duration }))
}

#[async_trait]
impl Processor for SleepProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        if !batch.is_empty() {
            tokio::time::sleep(self.duration).await;
        }
        Ok(batch)
    }
}
