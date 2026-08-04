use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use log::warn;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde::Deserialize;
use tokio::sync::{Mutex, Notify};

use crate::config::parse_duration;
use crate::inputs::mqtt::{parse_mqtt_url, qos_of};
use crate::message::Message;
use crate::registry::Output;

fn default_client_id() -> String {
    "bento-rs-out".to_string()
}

fn default_qos() -> u8 {
    1
}

fn default_keepalive() -> String {
    "30s".to_string()
}

fn default_ack_timeout() -> String {
    "30s".to_string()
}

/// Publishes each message's data as JSON to an MQTT topic (interpolated
/// per message). With `qos: 1`, `write` waits until the broker has
/// acknowledged every publish of the batch (or `ack_timeout` passes, in
/// which case the batch fails and the engine retries it — duplicates are
/// possible, as at-least-once implies). `qos: 0` returns once queued.
#[derive(Deserialize)]
struct MqttOutConfig {
    url: String,
    topic: String,
    #[serde(default = "default_client_id")]
    client_id: String,
    #[serde(default = "default_qos")]
    qos: u8,
    #[serde(default)]
    retain: bool,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default = "default_keepalive")]
    keepalive: String,
    #[serde(default = "default_ack_timeout")]
    ack_timeout: String,
}

struct MqttDestination {
    cfg: MqttOutConfig,
    options: MqttOptions,
    qos: QoS,
    ack_timeout: Duration,
    state: Mutex<Option<Connection>>,
    /// QoS 1 publishes awaiting a broker PUBACK.
    pending: Arc<AtomicI64>,
    acked: Arc<Notify>,
}

struct Connection {
    client: AsyncClient,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn Output>> {
    let cfg: MqttOutConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.topic.is_empty() {
        bail!("config field \"topic\" is required");
    }
    let (host, port) = parse_mqtt_url(&cfg.url)?;
    let qos = qos_of(cfg.qos)?;
    let ack_timeout = parse_duration(&cfg.ack_timeout).context("invalid ack_timeout")?;

    let mut options = MqttOptions::new(&cfg.client_id, host, port);
    options.set_keep_alive(parse_duration(&cfg.keepalive).context("invalid keepalive")?);
    if !cfg.username.is_empty() {
        options.set_credentials(&cfg.username, &cfg.password);
    }

    Ok(Box::new(MqttDestination {
        cfg,
        options,
        qos,
        ack_timeout,
        state: Mutex::new(None),
        pending: Arc::new(AtomicI64::new(0)),
        acked: Arc::new(Notify::new()),
    }))
}

#[async_trait]
impl Output for MqttDestination {
    async fn write(&self, batch: &[Message]) -> Result<()> {
        let mut state = self.state.lock().await;
        if state.is_none() {
            let (client, eventloop) = AsyncClient::new(self.options.clone(), 64);
            let task = tokio::spawn(pump(eventloop, self.pending.clone(), self.acked.clone()));
            *state = Some(Connection { client, task });
        }
        let client = &state.as_ref().expect("connected above").client;

        for msg in batch {
            let topic = crate::processors::interpolate(&self.cfg.topic, msg);
            let payload = serde_json::to_vec(&msg.data)?;
            if self.qos == QoS::AtLeastOnce {
                self.pending.fetch_add(1, Ordering::SeqCst);
            }
            if let Err(err) = client
                .publish(topic, self.qos, self.cfg.retain, payload)
                .await
            {
                *state = None;
                self.pending.store(0, Ordering::SeqCst);
                return Err(err).context("mqtt publish failed");
            }
        }

        // For QoS 1, "written" means the broker acknowledged the batch.
        if self.qos == QoS::AtLeastOnce {
            let deadline = tokio::time::Instant::now() + self.ack_timeout;
            while self.pending.load(Ordering::SeqCst) > 0 {
                if tokio::time::timeout_at(deadline, self.acked.notified())
                    .await
                    .is_err()
                {
                    *state = None;
                    self.pending.store(0, Ordering::SeqCst);
                    bail!(
                        "mqtt broker did not acknowledge the batch within {:?}",
                        self.ack_timeout
                    );
                }
            }
        }
        Ok(())
    }

    async fn close(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        if let Some(connection) = state.take() {
            let _ = connection.client.disconnect().await;
        }
        Ok(())
    }
}

/// Drives the event loop and counts down pending QoS 1 acknowledgements.
async fn pump(mut eventloop: rumqttc::EventLoop, pending: Arc<AtomicI64>, acked: Arc<Notify>) {
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::PubAck(_))) => {
                pending.fetch_sub(1, Ordering::SeqCst);
                acked.notify_waiters();
            }
            Ok(_) => {}
            Err(err) => {
                warn!("mqtt connection error (retrying): {err}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
