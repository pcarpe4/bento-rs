use std::sync::Arc;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::message::Message;
use crate::registry::Processor;
use crate::resources::MemoryCache;

/// Performs an operation against a named cache resource per message. The
/// key supports `${meta:key}`/`${data:path}` interpolation.
///
/// - `set`: stores `value` (default: the whole message data) at the key
/// - `add`: like set, but when the key is already present the message is
///   DROPPED — batch-spanning dedupe with the cache's TTL
/// - `get`: stores the cached value (or null on a miss) at `result_path`,
///   or replaces the message data when `result_path` is empty
/// - `delete`: removes the key
#[derive(Deserialize)]
struct CacheConfig {
    resource: String,
    operator: String,
    key: String,
    #[serde(default)]
    value: Option<serde_json::Value>,
    #[serde(default)]
    result_path: String,
}

struct CacheProcessor {
    cfg: CacheConfig,
    cache: Arc<MemoryCache>,
}

pub fn new(
    raw: &serde_yaml::Value,
    resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let cfg: CacheConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if !matches!(cfg.operator.as_str(), "set" | "add" | "get" | "delete") {
        bail!(
            "config field \"operator\" must be set/add/get/delete, got {:?}",
            cfg.operator
        );
    }
    if cfg.key.is_empty() {
        bail!("config field \"key\" is required");
    }
    let cache = resources.cache(&cfg.resource)?;
    Ok(Box::new(CacheProcessor { cfg, cache }))
}

#[async_trait]
impl Processor for CacheProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        let mut out = Vec::with_capacity(batch.len());
        for mut msg in batch {
            let key = super::interpolate(&self.cfg.key, &msg);
            let value = || self.cfg.value.clone().unwrap_or_else(|| msg.data.clone());
            match self.cfg.operator.as_str() {
                "set" => {
                    self.cache.set(&key, value());
                }
                "add" => {
                    if !self.cache.add(&key, value()) {
                        continue; // already present: drop the message
                    }
                }
                "get" => {
                    let cached = self.cache.get(&key).unwrap_or(serde_json::Value::Null);
                    if self.cfg.result_path.is_empty() {
                        msg.data = cached;
                    } else {
                        super::set_path(&mut msg.data, &self.cfg.result_path, cached);
                    }
                }
                _ => self.cache.delete(&key),
            }
            out.push(msg);
        }
        Ok(out)
    }
}
