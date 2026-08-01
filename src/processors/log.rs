use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::message::Message;
use crate::registry::Processor;

fn default_level() -> String {
    "info".to_string()
}

/// Logs a line for every message passing through, leaving the batch
/// untouched. The message template supports `${meta:key}` and
/// `${data:path}` interpolation.
#[derive(Deserialize)]
struct LogConfig {
    message: String,
    #[serde(default = "default_level")]
    level: String,
}

struct LogProcessor {
    cfg: LogConfig,
    level: log::Level,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let cfg: LogConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.message.is_empty() {
        bail!("config field \"message\" is required");
    }
    let level = match cfg.level.as_str() {
        "trace" => log::Level::Trace,
        "debug" => log::Level::Debug,
        "info" => log::Level::Info,
        "warn" => log::Level::Warn,
        "error" => log::Level::Error,
        other => bail!("config field \"level\" must be trace/debug/info/warn/error, got {other:?}"),
    };
    Ok(Box::new(LogProcessor { cfg, level }))
}

#[async_trait]
impl Processor for LogProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        for msg in &batch {
            log::log!(self.level, "{}", super::interpolate(&self.cfg.message, msg));
        }
        Ok(batch)
    }
}
