use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use log::info;
use serde::Deserialize;

use crate::message::Message;
use crate::nats::Subscriber;
use crate::registry::{StreamInput, Transaction};

/// Subscribes to a core-NATS subject (wildcards allowed) and turns every
/// message into a transaction. Core NATS has no consumer acks, so
/// transactions carry none — pair with a `buffer` for durability. A
/// dropped connection is retried by the engine and re-subscribed.
#[derive(Deserialize)]
struct NatsInConfig {
    url: String,
    subject: String,
    /// Optional queue group: subscribers sharing a group split the
    /// subject's messages instead of each receiving every one.
    #[serde(default)]
    queue: String,
    #[serde(default)]
    user: String,
    #[serde(default)]
    pass: String,
}

struct NatsSource {
    cfg: NatsInConfig,
    conn: Option<Subscriber>,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn StreamInput>> {
    let cfg: NatsInConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.url.is_empty() {
        bail!("config field \"url\" is required");
    }
    if cfg.subject.is_empty() {
        bail!("config field \"subject\" is required");
    }
    Ok(Box::new(NatsSource { cfg, conn: None }))
}

#[async_trait]
impl StreamInput for NatsSource {
    async fn read(&mut self) -> Result<Option<Transaction>> {
        // Connect lazily (and reconnect after errors) so `lint` stays
        // side-effect free and the engine's backoff drives retries.
        if self.conn.is_none() {
            let conn = Subscriber::connect(
                &self.cfg.url,
                &self.cfg.user,
                &self.cfg.pass,
                &self.cfg.subject,
                &self.cfg.queue,
            )
            .await?;
            info!(
                "nats subscribed to {:?} at {}",
                self.cfg.subject, self.cfg.url
            );
            self.conn = Some(conn);
        }

        match self
            .conn
            .as_mut()
            .expect("connected above")
            .next_message()
            .await
        {
            Ok((subject, payload)) => {
                let msg = match serde_json::from_slice::<serde_json::Value>(&payload) {
                    Ok(obj @ serde_json::Value::Object(_)) => Message::new(obj),
                    Ok(other) => Message::new(serde_json::json!({ "value": other })),
                    Err(_) => Message::new(serde_json::json!({
                        "raw": String::from_utf8_lossy(&payload).to_string()
                    })),
                };
                Ok(Some(Transaction {
                    batch: vec![msg.with_meta("subject", subject)],
                    ack: None,
                }))
            }
            Err(err) => {
                self.conn = None;
                Err(err)
            }
        }
    }
}
