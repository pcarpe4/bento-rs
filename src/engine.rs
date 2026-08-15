use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use log::{error, info, warn};
use tokio::sync::watch;

use crate::buffer::{FileBuffer, FileBufferConf};
use crate::config::{batching_from, interval_from, Batching, StreamConf};
use crate::message::Message;
use crate::metrics::{Metrics, StreamMetrics};
use crate::registry::{Input, Output, Processor, Registry, StreamInput, Transaction};
use crate::resources::Resources;

type Ack = tokio::sync::oneshot::Sender<std::result::Result<(), String>>;

/// A fully constructed stream: input -> processors -> output. Polling
/// inputs are collected on an interval; streaming inputs deliver
/// transactions that are acknowledged only after the output write succeeds,
/// optionally shaped into larger batches by a `batching` block. With a
/// `buffer` configured, input and output are decoupled through a durable
/// on-disk log instead: appends are acknowledged once fsync'd, and the
/// drain side delivers independently.
pub struct Stream {
    input_type: String,
    kind: InputKind,
    buffer: Option<FileBufferConf>,
    core: Core,
}

enum InputKind {
    Poll {
        input: Box<dyn Input>,
        interval: Duration,
    },
    Streaming {
        input: Box<dyn StreamInput>,
        batching: Option<Batching>,
    },
}

/// The input-independent half of a stream: the processor chain and the
/// output with retried, backoff-managed delivery.
struct Core {
    name: String,
    processors: Vec<Box<dyn Processor>>,
    output: Arc<dyn Output>,
    metrics: Arc<StreamMetrics>,
}

impl Stream {
    pub fn build(
        name: &str,
        conf: &StreamConf,
        registry: &Registry,
        metrics: &Metrics,
    ) -> Result<Self> {
        let resources = Resources::build(&conf.cache_resources, &conf.rate_limit_resources)
            .with_context(|| format!("stream {name:?} resources"))?;

        let kind = if registry.has_stream_input(&conf.input.type_name) {
            InputKind::Streaming {
                input: registry
                    .new_stream_input(&conf.input.type_name, &conf.input.config, &resources)
                    .with_context(|| format!("stream {name:?} input"))?,
                batching: batching_from(&conf.input.config)
                    .with_context(|| format!("stream {name:?} input"))?,
            }
        } else {
            if conf.input.config.get("batching").is_some() {
                bail!(
                    "stream {name:?} input: batching is only supported on streaming inputs \
                     (polling inputs already deliver one batch per poll)"
                );
            }
            InputKind::Poll {
                input: registry
                    .new_input(&conf.input.type_name, &conf.input.config, &resources)
                    .with_context(|| format!("stream {name:?} input"))?,
                interval: interval_from(&conf.input.config)
                    .with_context(|| format!("stream {name:?} input"))?,
            }
        };

        let mut processors = Vec::new();
        for (i, p) in conf.pipeline.processors.iter().enumerate() {
            processors.push(
                registry
                    .new_processor(&p.type_name, &p.config, &resources)
                    .with_context(|| format!("stream {name:?} processor {i}"))?,
            );
        }

        let output = registry
            .new_output(&conf.output.type_name, &conf.output.config, &resources)
            .with_context(|| format!("stream {name:?} output"))?;

        let buffer = match &conf.buffer {
            None => None,
            Some(plugin) if plugin.type_name == "file" => Some(
                serde_yaml::from_value::<FileBufferConf>(plugin.config.clone())
                    .with_context(|| format!("stream {name:?} buffer"))?,
            ),
            Some(plugin) => bail!(
                "stream {name:?} buffer: unknown buffer {:?}, available: [\"file\"]",
                plugin.type_name
            ),
        };
        if buffer.is_some() {
            if let InputKind::Streaming {
                batching: Some(_), ..
            } = &kind
            {
                bail!(
                    "stream {name:?}: batching and a buffer cannot be combined \
                     (the buffer drain already batches reads)"
                );
            }
        }

        Ok(Self {
            input_type: conf.input.type_name.clone(),
            kind,
            buffer,
            core: Core {
                name: name.to_string(),
                processors,
                output: Arc::from(output),
                metrics: metrics.stream(name),
            },
        })
    }

    /// Runs the stream until its input is exhausted or `shutdown` fires.
    pub async fn run(self, shutdown: watch::Receiver<bool>) {
        let Stream {
            input_type,
            kind,
            buffer,
            core,
        } = self;
        match buffer {
            Some(conf) => core.run_buffered(kind, &conf, &input_type, shutdown).await,
            None => match kind {
                InputKind::Poll { input, interval } => {
                    core.run_poll(input, interval, &input_type, shutdown).await
                }
                InputKind::Streaming { input, batching } => {
                    core.run_streaming(input, batching, &input_type, shutdown)
                        .await
                }
            },
        }
        if let Err(err) = core.output.close().await {
            error!("stream {:?} failed to close output: {err:#}", core.name);
        }
    }
}

#[cfg(test)]
impl Stream {
    /// Builds a streaming stream from raw parts, bypassing the registry —
    /// for engine unit tests.
    pub(crate) fn test_streaming(
        name: &str,
        input: Box<dyn StreamInput>,
        output: Arc<dyn Output>,
        batching: Option<Batching>,
    ) -> (Self, Arc<StreamMetrics>) {
        Self::test_streaming_with_buffer(name, input, output, batching, None)
    }

    pub(crate) fn test_streaming_with_buffer(
        name: &str,
        input: Box<dyn StreamInput>,
        output: Arc<dyn Output>,
        batching: Option<Batching>,
        buffer: Option<FileBufferConf>,
    ) -> (Self, Arc<StreamMetrics>) {
        let metrics = Metrics::new().stream(name);
        let stream = Self {
            input_type: "test".to_string(),
            kind: InputKind::Streaming { input, batching },
            buffer,
            core: Core {
                name: name.to_string(),
                processors: Vec::new(),
                output,
                metrics: metrics.clone(),
            },
        };
        (stream, metrics)
    }
}

impl Core {
    fn stamp(&self, batch: &mut [Message], input_type: &str) {
        stamp(batch, &self.name, input_type);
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
                    self.metrics.received.fetch_add(batch.len() as u64, Relaxed);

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
                Err(err) => {
                    error!("stream {:?} input poll failed: {err:#}", self.name);
                    self.metrics.input_errors.fetch_add(1, Relaxed);
                }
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
    /// fires. With batching, messages are buffered and flushed on
    /// count/period; acknowledgements are answered after the flush that
    /// contains the message is delivered, so upstream acks (e.g. an HTTP
    /// response) still mean "the data reached the output".
    async fn run_streaming(
        &self,
        mut input: Box<dyn StreamInput>,
        batching: Option<Batching>,
        input_type: &str,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let mut buffered: Vec<Message> = Vec::new();
        let mut pending_acks: Vec<Ack> = Vec::new();
        let mut deadline: Option<tokio::time::Instant> = None;

        loop {
            let next = tokio::select! {
                next = input.read() => Some(next),
                _ = flush_timer(deadline) => None,
                _ = shutdown.changed() => break,
            };

            let flush_now = match next {
                None => true, // batching period elapsed
                Some(Ok(Some(Transaction { mut batch, ack }))) => {
                    self.stamp(&mut batch, input_type);
                    self.metrics.received.fetch_add(batch.len() as u64, Relaxed);
                    buffered.extend(batch);
                    pending_acks.extend(ack);
                    match &batching {
                        None => true,
                        Some(shape) => {
                            if deadline.is_none() {
                                deadline = shape.period.map(|p| tokio::time::Instant::now() + p);
                            }
                            shape.count > 0 && buffered.len() >= shape.count
                        }
                    }
                }
                Some(Ok(None)) => {
                    info!("stream {:?} input finished", self.name);
                    if !self
                        .flush(&mut buffered, &mut pending_acks, &mut shutdown)
                        .await
                    {
                        error!(
                            "stream {:?} shut down before final flush was delivered",
                            self.name
                        );
                    }
                    break;
                }
                Some(Err(err)) => {
                    error!("stream {:?} input read failed: {err:#}", self.name);
                    self.metrics.input_errors.fetch_add(1, Relaxed);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => break,
                    }
                    false
                }
            };

            if flush_now {
                deadline = None;
                if !self
                    .flush(&mut buffered, &mut pending_acks, &mut shutdown)
                    .await
                {
                    break; // shutdown during delivery
                }
            }
        }

        // Anything still buffered was interrupted by shutdown: tell the
        // input so it can refuse its own upstream acknowledgement.
        for ack in pending_acks.drain(..) {
            let _ = ack.send(Err("shut down before delivery".to_string()));
        }
        if let Err(err) = input.close().await {
            error!("stream {:?} failed to close input: {err:#}", self.name);
        }
    }

    /// Processes and delivers the buffered messages, then answers their
    /// acknowledgements. Returns false only when shutdown interrupted
    /// delivery; a processor failure nacks the batch but keeps the stream
    /// alive.
    async fn flush(
        &self,
        buffered: &mut Vec<Message>,
        pending_acks: &mut Vec<Ack>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        let batch = std::mem::take(buffered);
        let acks = std::mem::take(pending_acks);
        if batch.is_empty() {
            for ack in acks {
                let _ = ack.send(Ok(()));
            }
            return true;
        }
        match self.apply_processors(batch).await {
            Ok(batch) => {
                let delivered = batch.is_empty() || self.deliver(&batch, shutdown).await;
                let result = if delivered {
                    Ok(())
                } else {
                    Err("shut down before delivery".to_string())
                };
                for ack in acks {
                    let _ = ack.send(result.clone());
                }
                delivered
            }
            Err(err) => {
                error!("stream {:?} processor failed: {err:#}", self.name);
                for ack in acks {
                    let _ = ack.send(Err(format!("processing failed: {err:#}")));
                }
                true
            }
        }
    }

    /// Buffered mode: a writer task appends every incoming batch to the
    /// durable log (acknowledging upstream once fsync'd), while this drain
    /// loop reads batches back, processes and delivers them, and commits
    /// its position. A crash between delivery and commit replays the
    /// batch on the next run — at-least-once across restarts.
    async fn run_buffered(
        &self,
        kind: InputKind,
        conf: &FileBufferConf,
        input_type: &str,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let buffer = match FileBuffer::open(conf) {
            Ok(buffer) => Arc::new(buffer),
            Err(err) => {
                error!("stream {:?} failed to open buffer: {err:#}", self.name);
                return;
            }
        };

        let (done_tx, mut done_rx) = watch::channel(false);
        let writer = tokio::spawn(feed_buffer(
            kind,
            buffer.clone(),
            self.name.clone(),
            input_type.to_string(),
            self.metrics.clone(),
            shutdown.clone(),
            done_tx,
        ));

        let mut pos = buffer.committed();
        loop {
            let buf = buffer.clone();
            let (batch, next) = match tokio::task::spawn_blocking(move || buf.read_batch(pos, 500))
                .await
                .expect("spawn_blocking failed")
            {
                Ok(read) => read,
                Err(err) => {
                    error!("stream {:?} buffer read failed: {err:#}", self.name);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                        _ = shutdown.changed() => break,
                    }
                }
            };
            if batch.is_empty() {
                if *done_rx.borrow() {
                    info!("stream {:?} buffer drained", self.name);
                    break;
                }
                tokio::select! {
                    _ = buffer.notify.notified() => {}
                    _ = done_rx.changed() => {}
                    _ = shutdown.changed() => break,
                }
                continue;
            }

            match self.apply_processors(batch).await {
                Ok(batch) => {
                    if !batch.is_empty() && !self.deliver(&batch, &mut shutdown).await {
                        break; // shutdown during delivery; batch stays buffered
                    }
                }
                // The batch is already durable; dropping it here would loop
                // forever, so a processor failure skips it.
                Err(err) => error!(
                    "stream {:?} processor failed (batch skipped): {err:#}",
                    self.name
                ),
            }
            if let Err(err) = buffer.commit(next) {
                error!("stream {:?} buffer commit failed: {err:#}", self.name);
            }
            pos = next;
        }
        let _ = writer.await;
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
                Ok(()) => {
                    self.metrics.sent.fetch_add(batch.len() as u64, Relaxed);
                    self.metrics.batches.fetch_add(1, Relaxed);
                    return true;
                }
                Err(err) => {
                    warn!(
                        "stream {:?} write failed (retrying in {:?}): {err:#}",
                        self.name, backoff
                    );
                    self.metrics.output_errors.fetch_add(1, Relaxed);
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

/// The buffered-mode writer: pulls from the input and appends to the
/// durable log, acknowledging streaming transactions as soon as the
/// append is fsync'd (durability is the delivery guarantee here). Signals
/// `done` when the input is exhausted.
async fn feed_buffer(
    kind: InputKind,
    buffer: Arc<FileBuffer>,
    name: String,
    input_type: String,
    metrics: Arc<StreamMetrics>,
    mut shutdown: watch::Receiver<bool>,
    done: watch::Sender<bool>,
) {
    let append = |batch: &mut Vec<Message>| -> std::result::Result<(), String> {
        stamp(batch, &name, &input_type);
        metrics.received.fetch_add(batch.len() as u64, Relaxed);
        buffer
            .append(batch)
            .map_err(|err| format!("buffer append failed: {err:#}"))
    };

    match kind {
        InputKind::Poll { input, interval } => loop {
            match input.poll().await {
                Ok(mut batch) => {
                    info!("stream {name:?} collected {} messages", batch.len());
                    if let Err(err) = append(&mut batch) {
                        error!("stream {name:?} {err} (batch lost, will re-poll)");
                    }
                }
                Err(err) => {
                    error!("stream {name:?} input poll failed: {err:#}");
                    metrics.input_errors.fetch_add(1, Relaxed);
                }
            }
            if interval.is_zero() {
                info!("stream {name:?} finished after one poll");
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown.changed() => break,
            }
        },
        InputKind::Streaming { mut input, .. } => {
            loop {
                let next = tokio::select! {
                    next = input.read() => next,
                    _ = shutdown.changed() => break,
                };
                match next {
                    Ok(Some(Transaction { mut batch, ack })) => {
                        let result = append(&mut batch);
                        if let Some(ack) = ack {
                            let _ = ack.send(result.clone());
                        }
                        if let Err(err) = result {
                            error!("stream {name:?} {err}");
                            tokio::select! {
                                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                                _ = shutdown.changed() => break,
                            }
                        }
                    }
                    Ok(None) => {
                        info!("stream {name:?} input finished");
                        break;
                    }
                    Err(err) => {
                        error!("stream {name:?} input read failed: {err:#}");
                        metrics.input_errors.fetch_add(1, Relaxed);
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                            _ = shutdown.changed() => break,
                        }
                    }
                }
            }
            if let Err(err) = input.close().await {
                error!("stream {name:?} failed to close input: {err:#}");
            }
        }
    }
    let _ = done.send(true);
}

fn stamp(batch: &mut [Message], name: &str, input_type: &str) {
    for msg in batch.iter_mut() {
        msg.meta.insert("stream".to_string(), name.to_string());
        msg.meta
            .insert("input_type".to_string(), input_type.to_string());
    }
}

/// Resolves when the batching deadline passes; pends forever when no
/// deadline is armed.
async fn flush_timer(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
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
