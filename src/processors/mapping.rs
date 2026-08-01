use anyhow::{Context, Result};
use async_trait::async_trait;

use crate::bloblang::Mapping;
use crate::message::Message;
use crate::registry::Processor;

/// Executes a Bloblang mapping on every message (see `src/bloblang`). The
/// config is the mapping source itself:
///
/// ```yaml
/// - mapping: |
///     root.host = this.name.uppercase()
///     meta kind = this.kind
/// ```
///
/// `root = deleted()` drops a message; a runtime mapping error fails the
/// batch so the engine surfaces it.
struct MappingProcessor {
    mapping: Mapping,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let src = raw
        .as_str()
        .context("mapping config must be a string containing the mapping")?;
    let mapping = Mapping::parse(src).context("invalid mapping")?;
    Ok(Box::new(MappingProcessor { mapping }))
}

#[async_trait]
impl Processor for MappingProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        let mut out = Vec::with_capacity(batch.len());
        for msg in &batch {
            if let Some(mapped) = self.mapping.apply(msg)? {
                out.push(mapped);
            }
        }
        Ok(out)
    }
}
