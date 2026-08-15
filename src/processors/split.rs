use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::message::Message;
use crate::registry::Processor;

/// Explodes an array field into one message per element. Each element
/// becomes the new message data (non-objects are wrapped as {"value": ...})
/// and inherits the parent's metadata. Messages where `path` is missing or
/// not an array pass through unchanged.
#[derive(Deserialize)]
struct SplitConfig {
    path: String,
}

struct SplitProcessor {
    cfg: SplitConfig,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let cfg: SplitConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.path.is_empty() {
        bail!("config field \"path\" is required");
    }
    Ok(Box::new(SplitProcessor { cfg }))
}

#[async_trait]
impl Processor for SplitProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        let mut out = Vec::new();
        for mut msg in batch {
            match super::get_path_mut(&mut msg.data, &self.cfg.path) {
                Some(serde_json::Value::Array(items)) => {
                    for item in std::mem::take(items) {
                        let data = match item {
                            obj @ serde_json::Value::Object(_) => obj,
                            other => serde_json::json!({ "value": other }),
                        };
                        out.push(Message {
                            data,
                            meta: msg.meta.clone(),
                        });
                    }
                }
                _ => out.push(msg),
            }
        }
        Ok(out)
    }
}
