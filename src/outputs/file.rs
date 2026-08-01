use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;
use tokio::io::AsyncWriteExt;

use crate::message::Message;
use crate::registry::Output;

/// Appends each message as a JSON line to a file, creating parent
/// directories as needed. The file is opened per batch, so external
/// rotation is picked up between writes.
#[derive(Deserialize)]
struct FileConfig {
    path: String,
}

struct FileDestination {
    cfg: FileConfig,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Output>> {
    let cfg: FileConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.path.is_empty() {
        bail!("config field \"path\" is required");
    }
    Ok(Box::new(FileDestination { cfg }))
}

#[async_trait]
impl Output for FileDestination {
    async fn write(&self, batch: &[Message]) -> Result<()> {
        if let Some(parent) = std::path::Path::new(&self.cfg.path).parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent)
                    .await
                    .with_context(|| format!("failed to create {}", parent.display()))?;
            }
        }
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.cfg.path)
            .await
            .with_context(|| format!("failed to open {}", self.cfg.path))?;
        let mut buf = Vec::new();
        for msg in batch {
            serde_json::to_writer(&mut buf, msg)?;
            buf.push(b'\n');
        }
        file.write_all(&buf)
            .await
            .with_context(|| format!("failed to write {}", self.cfg.path))?;
        file.flush().await?;
        Ok(())
    }
}
