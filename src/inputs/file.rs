use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::message::Message;
use crate::registry::Input;

fn default_format() -> String {
    "lines".to_string()
}

/// Reads local files as messages. With `format: lines` (the default) each
/// non-empty line becomes a message — parsed as JSON when possible,
/// otherwise wrapped as {"raw": "..."}. With `format: document` each file is
/// parsed as one JSON document, and a top-level array yields one message per
/// element.
#[derive(Deserialize)]
struct FileConfig {
    paths: Vec<String>,
    #[serde(default = "default_format")]
    format: String,
}

struct FileSource {
    cfg: FileConfig,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Input>> {
    let cfg: FileConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.paths.is_empty() {
        bail!("config field \"paths\" is required");
    }
    if !matches!(cfg.format.as_str(), "lines" | "document") {
        bail!(
            "config field \"format\" must be \"lines\" or \"document\", got {:?}",
            cfg.format
        );
    }
    Ok(Box::new(FileSource { cfg }))
}

#[async_trait]
impl Input for FileSource {
    async fn poll(&self) -> Result<Vec<Message>> {
        let mut batch = Vec::new();
        for path in &self.cfg.paths {
            let raw = tokio::fs::read(path)
                .await
                .with_context(|| format!("failed to read {path}"))?;

            let messages = match self.cfg.format.as_str() {
                "lines" => lines_to_messages(&raw),
                _ => {
                    document_to_messages(&raw).with_context(|| format!("failed to parse {path}"))?
                }
            };
            for mut msg in messages {
                msg.meta.insert("path".to_string(), path.clone());
                batch.push(msg);
            }
        }
        Ok(batch)
    }
}

fn lines_to_messages(raw: &[u8]) -> Vec<Message> {
    String::from_utf8_lossy(raw)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(
            |line| match serde_json::from_str::<serde_json::Value>(line) {
                Ok(obj @ serde_json::Value::Object(_)) => Message::new(obj),
                Ok(other) => Message::new(serde_json::json!({ "value": other })),
                Err(_) => Message::new(serde_json::json!({ "raw": line.trim() })),
            },
        )
        .collect()
}

fn document_to_messages(raw: &[u8]) -> Result<Vec<Message>> {
    Ok(match serde_json::from_slice::<serde_json::Value>(raw)? {
        serde_json::Value::Array(items) => items
            .into_iter()
            .map(|item| match item {
                obj @ serde_json::Value::Object(_) => Message::new(obj),
                other => Message::new(serde_json::json!({ "value": other })),
            })
            .collect(),
        obj @ serde_json::Value::Object(_) => vec![Message::new(obj)],
        other => vec![Message::new(serde_json::json!({ "value": other }))],
    })
}
