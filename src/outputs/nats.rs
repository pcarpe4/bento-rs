use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;
use tokio::sync::Mutex;

use crate::message::Message;
use crate::nats::Publisher;
use crate::registry::Output;

/// Publishes each message's data as JSON to a core-NATS subject. The
/// subject supports `${meta:key}`/`${data:path}` interpolation. Core NATS
/// is fire-and-forget: a successful write means the bytes reached the
/// server socket, and a lost connection fails the batch so the engine
/// retries it on a fresh connection.
#[derive(Deserialize)]
struct NatsOutConfig {
    url: String,
    subject: String,
    #[serde(default)]
    user: String,
    #[serde(default)]
    pass: String,
}

struct NatsDestination {
    cfg: NatsOutConfig,
    conn: Mutex<Option<Publisher>>,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Output>> {
    let cfg: NatsOutConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.url.is_empty() {
        bail!("config field \"url\" is required");
    }
    if cfg.subject.is_empty() {
        bail!("config field \"subject\" is required");
    }
    Ok(Box::new(NatsDestination {
        cfg,
        conn: Mutex::new(None),
    }))
}

#[async_trait]
impl Output for NatsDestination {
    async fn write(&self, batch: &[Message]) -> Result<()> {
        let mut conn = self.conn.lock().await;
        if conn.is_none() {
            *conn = Some(Publisher::connect(&self.cfg.url, &self.cfg.user, &self.cfg.pass).await?);
        }
        let publisher = conn.as_ref().expect("connected above");
        for msg in batch {
            let subject = crate::processors::interpolate(&self.cfg.subject, msg);
            let payload = serde_json::to_vec(&msg.data)?;
            if let Err(err) = publisher.publish(&subject, &payload).await {
                *conn = None; // reconnect on the engine's retry
                return Err(err);
            }
        }
        if !conn.as_ref().expect("checked").alive() {
            *conn = None;
            bail!("nats connection lost");
        }
        Ok(())
    }
}
