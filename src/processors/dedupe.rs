use std::collections::{HashSet, VecDeque};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::message::Message;
use crate::registry::Processor;

fn default_max_entries() -> usize {
    10_000
}

/// Drops messages whose value at `path` has already been seen, across
/// polls, for the lifetime of the stream. Seen keys are held in memory with
/// FIFO eviction once `max_entries` is exceeded, so very old keys can
/// reappear. Messages missing the path pass through unchanged.
#[derive(Deserialize)]
struct DedupeConfig {
    path: String,
    #[serde(default = "default_max_entries")]
    max_entries: usize,
}

struct DedupeProcessor {
    cfg: DedupeConfig,
    seen: Mutex<(HashSet<String>, VecDeque<String>)>,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let cfg: DedupeConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.path.is_empty() {
        bail!("config field \"path\" is required");
    }
    if cfg.max_entries == 0 {
        bail!("config field \"max_entries\" must be greater than zero");
    }
    Ok(Box::new(DedupeProcessor {
        cfg,
        seen: Mutex::new((HashSet::new(), VecDeque::new())),
    }))
}

#[async_trait]
impl Processor for DedupeProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        let mut seen = self.seen.lock().expect("dedupe lock poisoned");
        let (keys, order) = &mut *seen;
        Ok(batch
            .into_iter()
            .filter(|msg| {
                let key = match super::get_path(&msg.data, &self.cfg.path) {
                    Some(serde_json::Value::String(s)) => s.clone(),
                    Some(other) => other.to_string(),
                    None => return true,
                };
                if !keys.insert(key.clone()) {
                    return false;
                }
                order.push_back(key);
                while order.len() > self.cfg.max_entries {
                    if let Some(evicted) = order.pop_front() {
                        keys.remove(&evicted);
                    }
                }
                true
            })
            .collect())
    }
}
