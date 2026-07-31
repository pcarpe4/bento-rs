//! Per-stream counters exposed in Prometheus text format over HTTP
//! (`--metrics <addr>`): `GET /metrics` for scraping, `GET /ping` for
//! liveness.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use log::{error, info, warn};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::inputs::http_server::{read_request, response, response_with};

#[derive(Default)]
pub struct StreamMetrics {
    pub received: AtomicU64,
    pub sent: AtomicU64,
    pub batches: AtomicU64,
    pub input_errors: AtomicU64,
    pub output_errors: AtomicU64,
}

/// The process-wide metrics registry: one set of counters per stream.
#[derive(Default)]
pub struct Metrics {
    streams: Mutex<BTreeMap<String, Arc<StreamMetrics>>>,
}

type CounterGetter = fn(&StreamMetrics) -> &AtomicU64;

const COUNTERS: [(&str, &str, CounterGetter); 5] = [
    (
        "bento_input_received",
        "Messages read from the input",
        |m| &m.received,
    ),
    (
        "bento_output_sent",
        "Messages successfully written to the output",
        |m| &m.sent,
    ),
    (
        "bento_output_batches",
        "Batches successfully written to the output",
        |m| &m.batches,
    ),
    ("bento_input_errors", "Failed input polls/reads", |m| {
        &m.input_errors
    }),
    (
        "bento_output_errors",
        "Failed output writes (each is retried)",
        |m| &m.output_errors,
    ),
];

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Returns the counter set for a stream, creating it on first use.
    pub fn stream(&self, name: &str) -> Arc<StreamMetrics> {
        self.streams
            .lock()
            .expect("metrics lock poisoned")
            .entry(name.to_string())
            .or_default()
            .clone()
    }

    /// Renders every counter in Prometheus text exposition format.
    pub fn render(&self) -> String {
        let streams = self.streams.lock().expect("metrics lock poisoned");
        let mut out = String::new();
        for (name, help, get) in COUNTERS {
            out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
            for (stream, metrics) in streams.iter() {
                out.push_str(&format!(
                    "{name}{{stream=\"{stream}\"}} {}\n",
                    get(metrics).load(Ordering::Relaxed)
                ));
            }
        }
        out
    }
}

/// Serves /metrics and /ping until shutdown.
pub async fn serve(
    metrics: Arc<Metrics>,
    address: SocketAddr,
    mut shutdown: watch::Receiver<bool>,
) {
    let listener = match TcpListener::bind(address).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("metrics failed to bind {address}: {err}");
            return;
        }
    };
    info!("metrics listening on {address}");
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = shutdown.changed() => return,
        };
        let Ok((mut conn, _)) = accepted else {
            continue;
        };
        let metrics = metrics.clone();
        tokio::spawn(async move {
            let request =
                tokio::time::timeout(Duration::from_secs(5), read_request(&mut conn)).await;
            let (method, path, _body) = match request {
                Ok(Ok(parsed)) => parsed,
                _ => return,
            };
            let reply = match (method.as_str(), path.as_str()) {
                ("GET", "/metrics") => {
                    response_with(200, "OK", "text/plain; version=0.0.4", &metrics.render())
                }
                ("GET", "/ping") => response(200, "OK", "pong"),
                _ => response(404, "Not Found", "try /metrics or /ping"),
            };
            if let Err(err) = conn.write_all(reply.as_bytes()).await {
                warn!("metrics response failed: {err}");
            }
        });
    }
}
