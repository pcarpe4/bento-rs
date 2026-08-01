use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use log::{info, warn};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde::Deserialize;
use tokio::sync::{mpsc, oneshot};

use crate::config::parse_duration;
use crate::message::Message;
use crate::registry::{StreamInput, Transaction};

fn default_client_id() -> String {
    "bento-rs".to_string()
}

fn default_qos() -> u8 {
    1
}

fn default_keepalive() -> String {
    "30s".to_string()
}

/// Subscribes to MQTT topics (wildcards allowed). With `qos: 1` the
/// broker's PUBACK is held until the engine acknowledges the transaction
/// — i.e. until the message is written to the output (or persisted, with
/// a buffer) — so unacknowledged messages are redelivered. `qos: 0` is
/// fire-and-forget. Reconnects and re-subscribes automatically.
#[derive(Deserialize)]
struct MqttInConfig {
    url: String,
    topics: Vec<String>,
    #[serde(default = "default_client_id")]
    client_id: String,
    #[serde(default = "default_qos")]
    qos: u8,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default = "default_keepalive")]
    keepalive: String,
}

pub(crate) fn parse_mqtt_url(url: &str) -> Result<(String, u16)> {
    let stripped = url
        .strip_prefix("tcp://")
        .or_else(|| url.strip_prefix("mqtt://"))
        .unwrap_or(url);
    let (host, port) = stripped
        .rsplit_once(':')
        .with_context(|| format!("invalid mqtt url {url:?} (expected host:port)"))?;
    let port: u16 = port
        .parse()
        .with_context(|| format!("invalid mqtt port in {url:?}"))?;
    Ok((host.to_string(), port))
}

pub(crate) fn qos_of(qos: u8) -> Result<QoS> {
    match qos {
        0 => Ok(QoS::AtMostOnce),
        1 => Ok(QoS::AtLeastOnce),
        other => bail!("config field \"qos\" must be 0 or 1, got {other}"),
    }
}

struct MqttSource {
    options: MqttOptions,
    topics: Vec<String>,
    qos: QoS,
    transactions: Option<mpsc::Receiver<Transaction>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn StreamInput>> {
    let cfg: MqttInConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.topics.is_empty() {
        bail!("config field \"topics\" is required");
    }
    let (host, port) = parse_mqtt_url(&cfg.url)?;
    let qos = qos_of(cfg.qos)?;

    let mut options = MqttOptions::new(&cfg.client_id, host, port);
    options.set_keep_alive(parse_duration(&cfg.keepalive).context("invalid keepalive")?);
    if !cfg.username.is_empty() {
        options.set_credentials(&cfg.username, &cfg.password);
    }
    // Manual acks let the engine's transaction ack drive the PUBACK; a
    // persistent session keeps unacknowledged QoS 1 messages redeliverable.
    if qos == QoS::AtLeastOnce {
        options.set_manual_acks(true);
        options.set_clean_session(false);
    }

    Ok(Box::new(MqttSource {
        options,
        topics: cfg.topics,
        qos,
        transactions: None,
        task: None,
    }))
}

#[async_trait]
impl StreamInput for MqttSource {
    async fn read(&mut self) -> Result<Option<Transaction>> {
        // Start lazily so `lint` can build the component without side
        // effects.
        if self.transactions.is_none() {
            let (client, eventloop) = AsyncClient::new(self.options.clone(), 64);
            let (tx, rx) = mpsc::channel(1);
            self.task = Some(tokio::spawn(pump(
                client,
                eventloop,
                self.topics.clone(),
                self.qos,
                tx,
            )));
            self.transactions = Some(rx);
        }
        Ok(self
            .transactions
            .as_mut()
            .expect("initialized above")
            .recv()
            .await)
    }

    async fn close(&mut self) -> Result<()> {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        Ok(())
    }
}

/// Drives the MQTT event loop: subscribes on every (re)connect and turns
/// PUBLISH packets into transactions whose acks trigger the PUBACK.
async fn pump(
    client: AsyncClient,
    mut eventloop: rumqttc::EventLoop,
    topics: Vec<String>,
    qos: QoS,
    tx: mpsc::Sender<Transaction>,
) {
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                info!("mqtt connected, subscribing to {topics:?}");
                for topic in &topics {
                    if let Err(err) = client.subscribe(topic, qos).await {
                        warn!("mqtt subscribe to {topic:?} failed: {err}");
                    }
                }
            }
            Ok(Event::Incoming(Packet::Publish(publish))) => {
                let msg = match serde_json::from_slice::<serde_json::Value>(&publish.payload) {
                    Ok(obj @ serde_json::Value::Object(_)) => Message::new(obj),
                    Ok(other) => Message::new(serde_json::json!({ "value": other })),
                    Err(_) => Message::new(serde_json::json!({
                        "raw": String::from_utf8_lossy(&publish.payload).to_string()
                    })),
                };
                let msg = msg.with_meta("topic", publish.topic.clone());

                let manual_ack = publish.qos != QoS::AtMostOnce;
                let (ack_tx, ack_rx) = oneshot::channel();
                let transaction = Transaction {
                    batch: vec![msg],
                    ack: manual_ack.then_some(ack_tx),
                };
                if tx.send(transaction).await.is_err() {
                    return; // input closed
                }
                if manual_ack {
                    // PUBACK only after the engine reports delivery; a
                    // nack leaves the message unacked for redelivery.
                    let client = client.clone();
                    tokio::spawn(async move {
                        if matches!(ack_rx.await, Ok(Ok(()))) {
                            if let Err(err) = client.ack(&publish).await {
                                warn!("mqtt ack failed: {err}");
                            }
                        }
                    });
                }
            }
            Ok(_) => {}
            Err(err) => {
                warn!("mqtt connection error (retrying): {err}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
