//! Runtime stream lifecycle: the Manager owns a set of named streams, each
//! with its own shutdown channel, and supports adding, replacing and
//! removing them while the process runs — the engine behind the streams
//! REST API.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use log::{error, info};
use tokio::sync::{watch, Mutex};

use crate::config;
use crate::engine::Stream;
use crate::metrics::Metrics;
use crate::registry::Registry;

pub enum ManagerError {
    NotFound,
    AlreadyExists,
    Invalid(anyhow::Error),
}

impl std::fmt::Display for ManagerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "no such stream"),
            Self::AlreadyExists => write!(f, "stream already exists"),
            Self::Invalid(err) => write!(f, "{err:#}"),
        }
    }
}

pub struct Manager {
    registry: Registry,
    metrics: Arc<Metrics>,
    streams: Mutex<BTreeMap<String, Managed>>,
}

struct Managed {
    /// The raw config as submitted, before `${VAR}` expansion, so reading
    /// it back never leaks resolved secrets.
    config: String,
    input_type: String,
    started: Instant,
    shutdown: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

impl Manager {
    pub fn new(metrics: Arc<Metrics>) -> Arc<Self> {
        Arc::new(Self {
            registry: Registry::builtin(),
            metrics,
            streams: Mutex::new(BTreeMap::new()),
        })
    }

    /// Builds and spawns a stream from raw YAML.
    fn start(&self, name: &str, raw: &str) -> Result<Managed> {
        let conf = config::parse_stream(raw)?;
        let input_type = conf.input.type_name.clone();
        let stream = Stream::build(name, &conf, &self.registry, &self.metrics)?;
        let (shutdown, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(stream.run(shutdown_rx));
        Ok(Managed {
            config: raw.to_string(),
            input_type,
            started: Instant::now(),
            shutdown,
            handle,
        })
    }

    pub async fn add(&self, name: &str, raw: &str) -> Result<(), ManagerError> {
        let mut streams = self.streams.lock().await;
        if streams.contains_key(name) {
            return Err(ManagerError::AlreadyExists);
        }
        let managed = self.start(name, raw).map_err(ManagerError::Invalid)?;
        streams.insert(name.to_string(), managed);
        info!("stream {name:?} added");
        Ok(())
    }

    /// Replaces an existing stream: the new config is validated and built
    /// first, then the old stream is stopped before the new one starts.
    pub async fn update(&self, name: &str, raw: &str) -> Result<(), ManagerError> {
        let mut streams = self.streams.lock().await;
        if !streams.contains_key(name) {
            return Err(ManagerError::NotFound);
        }
        let conf = config::parse_stream(raw).map_err(ManagerError::Invalid)?;
        let input_type = conf.input.type_name.clone();
        let stream = Stream::build(name, &conf, &self.registry, &self.metrics)
            .map_err(ManagerError::Invalid)?;

        let old = streams.remove(name).expect("checked above");
        stop(name, old).await;

        let (shutdown, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(stream.run(shutdown_rx));
        streams.insert(
            name.to_string(),
            Managed {
                config: raw.to_string(),
                input_type,
                started: Instant::now(),
                shutdown,
                handle,
            },
        );
        info!("stream {name:?} updated");
        Ok(())
    }

    pub async fn remove(&self, name: &str) -> Result<(), ManagerError> {
        let managed = self
            .streams
            .lock()
            .await
            .remove(name)
            .ok_or(ManagerError::NotFound)?;
        stop(name, managed).await;
        info!("stream {name:?} removed");
        Ok(())
    }

    pub async fn list(&self) -> serde_json::Value {
        let streams = self.streams.lock().await;
        serde_json::Value::Object(
            streams
                .iter()
                .map(|(name, managed)| (name.clone(), info(managed)))
                .collect(),
        )
    }

    pub async fn get(&self, name: &str) -> Option<serde_json::Value> {
        let streams = self.streams.lock().await;
        let managed = streams.get(name)?;
        let mut value = info(managed);
        value["config"] = serde_json::Value::String(managed.config.clone());
        Some(value)
    }

    /// Stops every stream and waits for them to finish, in parallel.
    pub async fn shutdown_all(&self) {
        let streams = std::mem::take(&mut *self.streams.lock().await);
        let mut handles = Vec::new();
        for (name, managed) in streams {
            let _ = managed.shutdown.send(true);
            handles.push((name, managed.handle));
        }
        for (name, handle) in handles {
            if let Err(err) = handle.await {
                error!("stream {name:?} task failed: {err}");
            }
        }
    }
}

fn info(managed: &Managed) -> serde_json::Value {
    serde_json::json!({
        "active": !managed.handle.is_finished(),
        "input_type": managed.input_type,
        "uptime_s": managed.started.elapsed().as_secs(),
    })
}

async fn stop(name: &str, managed: Managed) {
    let _ = managed.shutdown.send(true);
    if let Err(err) = managed.handle.await {
        error!("stream {name:?} task failed: {err}");
    }
}
