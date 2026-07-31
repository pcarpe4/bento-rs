use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use log::{error, info, warn};
use tokio::sync::watch;

use crate::config::{interval_from, StreamConf};
use crate::message::Message;
use crate::registry::{Input, Output, Processor, Registry, StreamInput, Transaction};

/// A fully constructed stream: input -> processors -> output. Polling
/// inputs are collected on an interval; streaming inputs deliver
/// transactions that are acknowledged only after the output write succeeds.
pub struct Stream {
    input_type: String,
    kind: InputKind,
    core: Core,
}

enum InputKind {
    Poll {
        input: Box<dyn Input>,
        interval: Duration,
    },
    Streaming {
        input: Box<dyn StreamInput>,
    },
}

/// The input-independent half of a stream: the processor chain and the
/// output with retried, backoff-managed delivery.
struct Core {
    name: String,
    processors: Vec<Box<dyn Processor>>,
    output: Arc<dyn Output>,
}

impl Stream {
    pub fn build(name: &str, conf: &StreamConf, registry: &Registry) -> Result<Self> {
        let kind = if registry.has_stream_input(&conf.input.type_name) {
            InputKind::Streaming {
                input: registry
                    .new_stream_input(&conf.input.type_name, &conf.input.config)
                    .with_context(|| format!("stream {name:?} input"))?,
            }
        } else {
            InputKind::Poll {
                input: registry
                    .new_input(&conf.input.type_name, &conf.input.config)
                    .with_context(|| format!("stream {name:?} input"))?,
                interval: interval_from(&conf.input.config)
                    .with_context(|| format!("stream {name:?} input"))?,
            }
        };

        let mut processors = Vec::new();
        for (i, p) in conf.pipeline.processors.iter().enumerate() {
            processors.push(
                registry
                    .new_processor(&p.type_name, &p.config)
                    .with_context(|| format!("stream {name:?} processor {i}"))?,
            );
        }

        let output = registry
            .new_output(&conf.output.type_name, &conf.output.config)
            .with_context(|| format!("stream {name:?} output"))?;

        Ok(Self {
            input_type: conf.input.type_name.clone(),
            kind,
            core: Core {
                name: name.to_string(),
                processors,
                output: Arc::from(output),
            },
        })
    }

    /// Runs the stream until its input is exhausted or `shutdown` fires.
    pub async fn run(self, shutdown: watch::Receiver<bool>) {
        let Stream {
            input_type,
            kind,
            core,
        } = self;
        match kind {
            InputKind::Poll { input, interval } => {
                core.run_poll(input, interval, &input_type, shutdown).await
            }
            InputKind::Streaming { input } => {
                core.run_streaming(input, &input_type, shutdown).await
            }
        }
        if let Err(err) = core.output.close().await {
            error!("stream {:?} failed to close output: {err:#}", core.name);
        }
    }
}

impl Core {
    fn stamp(&self, batch: &mut [Message], input_type: &str) {
        for msg in batch.iter_mut() {
            msg.meta.insert("stream".to_string(), self.name.clone());
            msg.meta
                .insert("input_type".to_string(), input_type.to_string());
        }
    }

    /// Polls the input on its interval until `shutdown` fires. Delivery is
    /// at-least-once while the process lives: failed writes are retried
    /// with exponential backoff rather than dropped.
    async fn run_poll(
        &self,
        input: Box<dyn Input>,
        interval: Duration,
        input_type: &str,
        mut shutdown: watch::Receiver<bool>,
    ) {
        loop {
            let start = Instant::now();
            match input.poll().await {
                Ok(mut batch) => {
                    info!(
                        "stream {:?} collected {} messages in {:?}",
                        self.name,
                        batch.len(),
                        start.elapsed()
                    );
                    self.stamp(&mut batch, input_type);

                    match self.apply_processors(batch).await {
                        Ok(batch) if batch.is_empty() => {}
                        Ok(batch) => {
                            if !self.deliver(&batch, &mut shutdown).await {
                                return; // shutdown during delivery
                            }
                        }
                        Err(err) => error!("stream {:?} processor failed: {err:#}", self.name),
                    }
                }
                Err(err) => error!("stream {:?} input poll failed: {err:#}", self.name),
            }

            if interval.is_zero() {
                info!("stream {:?} finished after one poll", self.name);
                return;
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown.changed() => return,
            }
        }
    }

    /// Reads transactions until the input is exhausted or `shutdown`
    /// fires. Each transaction is acknowledged after its batch has been
    /// written to the output — or negatively acknowledged when processing
    /// fails or shutdown interrupts delivery — so the input can hold off
    /// its own upstream acknowledgement until the data is safe.
    async fn run_streaming(
        &self,
        mut input: Box<dyn StreamInput>,
        input_type: &str,
        mut shutdown: watch::Receiver<bool>,
    ) {
        loop {
            let next = tokio::select! {
                next = input.read() => next,
                _ = shutdown.changed() => break,
            };
            match next {
                Ok(Some(Transaction { mut batch, ack })) => {
                    self.stamp(&mut batch, input_type);
                    match self.apply_processors(batch).await {
                        Ok(batch) => {
                            let delivered =
                                batch.is_empty() || self.deliver(&batch, &mut shutdown).await;
                            if let Some(ack) = ack {
                                let _ = ack.send(if delivered {
                                    Ok(())
                                } else {
                                    Err("shut down before delivery".to_string())
                                });
                            }
                            if !delivered {
                                break; // shutdown during delivery
                            }
                        }
                        Err(err) => {
                            error!("stream {:?} processor failed: {err:#}", self.name);
                            if let Some(ack) = ack {
                                let _ = ack.send(Err(format!("processing failed: {err:#}")));
                            }
                        }
                    }
                }
                Ok(None) => {
                    info!("stream {:?} input finished", self.name);
                    break;
                }
                Err(err) => {
                    error!("stream {:?} input read failed: {err:#}", self.name);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => break,
                    }
                }
            }
        }
        if let Err(err) = input.close().await {
            error!("stream {:?} failed to close input: {err:#}", self.name);
        }
    }

    async fn apply_processors(&self, mut batch: Vec<Message>) -> Result<Vec<Message>> {
        for processor in &self.processors {
            batch = processor.process(batch).await?;
            if batch.is_empty() {
                break;
            }
        }
        Ok(batch)
    }

    /// Writes with capped exponential backoff until success or shutdown.
    /// Returns false if shutdown interrupted delivery.
    async fn deliver(&self, batch: &[Message], shutdown: &mut watch::Receiver<bool>) -> bool {
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.output.write(batch).await {
                Ok(()) => return true,
                Err(err) => {
                    warn!(
                        "stream {:?} write failed (retrying in {:?}): {err:#}",
                        self.name, backoff
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = shutdown.changed() => {
                            error!(
                                "stream {:?} shut down with {} undelivered messages",
                                self.name,
                                batch.len()
                            );
                            return false;
                        }
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(60));
                }
            }
        }
    }
}

/// Runs a set of streams concurrently until shutdown.
pub async fn run_streams(streams: Vec<Stream>, shutdown: watch::Receiver<bool>) {
    let mut handles = Vec::new();
    for stream in streams {
        let shutdown = shutdown.clone();
        handles.push(tokio::spawn(stream.run(shutdown)));
    }
    for handle in handles {
        let _ = handle.await;
    }
}
