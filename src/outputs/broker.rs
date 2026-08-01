use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::config::PluginConf;
use crate::message::Message;
use crate::registry::{Output, Registry};

fn default_pattern() -> String {
    "fan_out".to_string()
}

/// Writes every batch to all child outputs (`pattern: fan_out`). Every
/// child is attempted even when one fails; if any child failed the whole
/// batch is retried by the engine, so children that already succeeded will
/// see the batch again — at-least-once applies per child.
#[derive(Deserialize)]
struct BrokerConfig {
    #[serde(default = "default_pattern")]
    pattern: String,
    outputs: Vec<PluginConf>,
}

struct BrokerDestination {
    children: Vec<(String, Box<dyn Output>)>,
}

pub fn new(
    raw: &serde_yaml::Value,
    resources: &crate::resources::Resources,
) -> Result<Box<dyn Output>> {
    let cfg: BrokerConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.pattern != "fan_out" {
        bail!(
            "config field \"pattern\" only supports \"fan_out\" for now, got {:?}",
            cfg.pattern
        );
    }
    if cfg.outputs.is_empty() {
        bail!("config field \"outputs\" is required");
    }

    let registry = Registry::builtin();
    let mut children = Vec::new();
    for (i, child) in cfg.outputs.iter().enumerate() {
        let output = registry
            .new_output(&child.type_name, &child.config, resources)
            .with_context(|| format!("broker output {i}"))?;
        children.push((child.type_name.clone(), output));
    }
    Ok(Box::new(BrokerDestination { children }))
}

#[async_trait]
impl Output for BrokerDestination {
    async fn write(&self, batch: &[Message]) -> Result<()> {
        let mut first_error = None;
        for (name, child) in &self.children {
            if let Err(err) = child
                .write(batch)
                .await
                .with_context(|| format!("broker output {name:?}"))
            {
                first_error.get_or_insert(err);
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    async fn close(&self) -> Result<()> {
        for (name, child) in &self.children {
            child
                .close()
                .await
                .with_context(|| format!("broker output {name:?}"))?;
        }
        Ok(())
    }
}
