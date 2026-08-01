use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use log::{info, warn};
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

use crate::httputil::{read_request, response};
use crate::registry::{StreamInput, Transaction};

fn default_path() -> String {
    "/post".to_string()
}

/// Receives messages pushed over HTTP: POSTs to `path` become batches (a
/// JSON array is one message per element). The 200 response is only sent
/// after the batch has been processed and written to the output, so a
/// client that got a 200 knows its data is downstream; failures answer
/// 400/500 and the client should retry. `GET /ping` answers "pong" for
/// health checks.
#[derive(Deserialize)]
struct HttpServerConfig {
    address: String,
    #[serde(default = "default_path")]
    path: String,
}

struct HttpServerSource {
    address: SocketAddr,
    path: String,
    transactions: Option<mpsc::Receiver<Transaction>>,
    server: Option<tokio::task::JoinHandle<()>>,
}

pub fn new(
    raw: &serde_yaml::Value,
    _resources: &crate::resources::Resources,
) -> Result<Box<dyn StreamInput>> {
    let cfg: HttpServerConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    let address: SocketAddr = cfg
        .address
        .parse()
        .with_context(|| format!("invalid address {:?} (expected host:port)", cfg.address))?;
    if !cfg.path.starts_with('/') {
        bail!(
            "config field \"path\" must start with '/', got {:?}",
            cfg.path
        );
    }
    Ok(Box::new(HttpServerSource {
        address,
        path: cfg.path,
        transactions: None,
        server: None,
    }))
}

#[async_trait]
impl StreamInput for HttpServerSource {
    async fn read(&mut self) -> Result<Option<Transaction>> {
        // Bind lazily so `lint` can build the component without side
        // effects.
        if self.transactions.is_none() {
            let listener = TcpListener::bind(self.address)
                .await
                .with_context(|| format!("failed to bind {}", self.address))?;
            info!("http_server listening on {}", listener.local_addr()?);
            let (tx, rx) = mpsc::channel(1);
            let path = self.path.clone();
            self.server = Some(tokio::spawn(serve(listener, path, tx)));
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
        if let Some(server) = self.server.take() {
            server.abort();
        }
        Ok(())
    }
}

async fn serve(listener: TcpListener, path: String, tx: mpsc::Sender<Transaction>) {
    loop {
        let (conn, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(err) => {
                warn!("http_server accept failed: {err}");
                continue;
            }
        };
        let path = path.clone();
        let tx = tx.clone();
        tokio::spawn(async move {
            if let Err(err) = handle(conn, peer, &path, tx).await {
                warn!("http_server connection from {peer} failed: {err:#}");
            }
        });
    }
}

async fn handle(
    mut conn: TcpStream,
    peer: SocketAddr,
    path: &str,
    tx: mpsc::Sender<Transaction>,
) -> Result<()> {
    let (method, req_path, body) =
        tokio::time::timeout(Duration::from_secs(10), read_request(&mut conn))
            .await
            .context("timed out reading request")??;

    let response = match (method.as_str(), req_path.as_str()) {
        ("GET", "/ping") => response(200, "OK", "pong"),
        ("POST", p) if p == path => receive(&body, peer, &tx).await,
        ("POST", _) => response(404, "Not Found", "unknown path"),
        _ => response(405, "Method Not Allowed", "use POST"),
    };
    conn.write_all(response.as_bytes()).await?;
    conn.flush().await?;
    Ok(())
}

/// Turns a request body into a transaction and waits for the engine's
/// acknowledgement before answering, so a 200 means delivered.
async fn receive(body: &[u8], peer: SocketAddr, tx: &mpsc::Sender<Transaction>) -> String {
    if serde_json::from_slice::<serde_json::Value>(body).is_err() {
        return response(400, "Bad Request", "body is not valid JSON");
    }
    let mut batch = super::body_to_messages(body);
    for msg in &mut batch {
        msg.meta.insert("remote_addr".to_string(), peer.to_string());
    }
    let count = batch.len();

    let (ack_tx, ack_rx) = oneshot::channel();
    let transaction = Transaction {
        batch,
        ack: Some(ack_tx),
    };
    if tx.send(transaction).await.is_err() {
        return response(503, "Service Unavailable", "shutting down");
    }
    match ack_rx.await {
        Ok(Ok(())) => response(200, "OK", &format!("{{\"received\":{count}}}")),
        Ok(Err(reason)) => response(500, "Internal Server Error", &reason),
        Err(_) => response(503, "Service Unavailable", "shutting down"),
    }
}
