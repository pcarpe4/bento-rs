use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::config::parse_duration;
use crate::message::Message;
use crate::registry::Input;

fn default_subprocess_timeout() -> String {
    "30s".to_string()
}

/// Runs a command to completion on every poll and turns each non-empty
/// stdout line into a message — parsed as JSON when possible, otherwise
/// wrapped as {"raw": "..."}. A non-zero exit fails the poll with stderr in
/// the error.
#[derive(Deserialize)]
struct SubprocessConfig {
    name: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default = "default_subprocess_timeout")]
    timeout: String,
}

struct SubprocessSource {
    cfg: SubprocessConfig,
    timeout: std::time::Duration,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Input>> {
    let cfg: SubprocessConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.name.is_empty() {
        bail!("config field \"name\" is required");
    }
    let timeout = parse_duration(&cfg.timeout)?;
    Ok(Box::new(SubprocessSource { cfg, timeout }))
}

#[async_trait]
impl Input for SubprocessSource {
    async fn poll(&self) -> Result<Vec<Message>> {
        let mut cmd = tokio::process::Command::new(&self.cfg.name);
        cmd.args(&self.cfg.args).kill_on_drop(true);

        let output = tokio::time::timeout(self.timeout, cmd.output())
            .await
            .map_err(|_| anyhow::anyhow!("{} timed out", self.cfg.name))?
            .with_context(|| format!("failed to execute {}", self.cfg.name))?;

        if !output.status.success() {
            bail!(
                "{} exited with {}: {}",
                self.cfg.name,
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }

        Ok(String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let msg = match serde_json::from_str::<serde_json::Value>(line) {
                    Ok(obj @ serde_json::Value::Object(_)) => Message::new(obj),
                    Ok(other) => Message::new(serde_json::json!({ "value": other })),
                    Err(_) => Message::new(serde_json::json!({ "raw": line.trim() })),
                };
                msg.with_meta("command", &self.cfg.name)
            })
            .collect())
    }
}
