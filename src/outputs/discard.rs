use anyhow::Result;
use async_trait::async_trait;

use crate::message::Message;
use crate::registry::Output;

/// Drops every message — useful when a pipeline exists only for its side
/// effects (e.g. a `log` or `http` processor).
struct DiscardDestination;

pub fn new(
    _raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Output>> {
    Ok(Box::new(DiscardDestination))
}

#[async_trait]
impl Output for DiscardDestination {
    async fn write(&self, _batch: &[Message]) -> Result<()> {
        Ok(())
    }
}
