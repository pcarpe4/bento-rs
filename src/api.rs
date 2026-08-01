//! The streams REST API (`--api <addr>` in streams mode): manage running
//! streams without restarting the process.
//!
//!   GET    /ping             liveness
//!   GET    /streams          all streams with status
//!   GET    /streams/{name}   status plus the stream's config
//!   POST   /streams/{name}   create from the YAML request body
//!   PUT    /streams/{name}   replace an existing stream
//!   DELETE /streams/{name}   stop and remove

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use log::{error, info, warn};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::httputil::{read_request, response};
use crate::manager::{Manager, ManagerError};

pub async fn serve(
    manager: Arc<Manager>,
    address: SocketAddr,
    mut shutdown: watch::Receiver<bool>,
) {
    let listener = match TcpListener::bind(address).await {
        Ok(listener) => listener,
        Err(err) => {
            error!("streams API failed to bind {address}: {err}");
            return;
        }
    };
    info!("streams API listening on {address}");
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = shutdown.changed() => return,
        };
        let Ok((mut conn, _)) = accepted else {
            continue;
        };
        let manager = manager.clone();
        tokio::spawn(async move {
            let request =
                tokio::time::timeout(Duration::from_secs(10), read_request(&mut conn)).await;
            let (method, path, body) = match request {
                Ok(Ok(parsed)) => parsed,
                _ => return,
            };
            let reply = route(&manager, &method, &path, &body).await;
            if let Err(err) = conn.write_all(reply.as_bytes()).await {
                warn!("streams API response failed: {err}");
            }
        });
    }
}

async fn route(manager: &Manager, method: &str, path: &str, body: &[u8]) -> String {
    match (method, path) {
        ("GET", "/ping") => response(200, "OK", "pong"),
        ("GET", "/streams") => response(200, "OK", &manager.list().await.to_string()),
        _ => {
            let Some(name) = path.strip_prefix("/streams/") else {
                return error_response(404, "Not Found", "try /ping or /streams");
            };
            if name.is_empty() || name.contains('/') {
                return error_response(404, "Not Found", "stream names have no slashes");
            }
            let config = String::from_utf8_lossy(body);
            match method {
                "GET" => match manager.get(name).await {
                    Some(value) => response(200, "OK", &value.to_string()),
                    None => error_response(404, "Not Found", "no such stream"),
                },
                "POST" => outcome(manager.add(name, &config).await, "created"),
                "PUT" => outcome(manager.update(name, &config).await, "updated"),
                "DELETE" => outcome(manager.remove(name).await, "deleted"),
                _ => error_response(405, "Method Not Allowed", "use GET/POST/PUT/DELETE"),
            }
        }
    }
}

fn outcome(result: Result<(), ManagerError>, verb: &str) -> String {
    match result {
        Ok(()) => response(200, "OK", &format!("{{\"status\":{:?}}}", verb)),
        Err(err @ ManagerError::NotFound) => error_response(404, "Not Found", &err.to_string()),
        Err(err @ ManagerError::AlreadyExists) => {
            error_response(400, "Bad Request", &format!("{err}; use PUT to update it"))
        }
        Err(ManagerError::Invalid(err)) => error_response(400, "Bad Request", &format!("{err:#}")),
    }
}

fn error_response(code: u16, reason: &str, message: &str) -> String {
    response(
        code,
        reason,
        &serde_json::json!({ "error": message }).to_string(),
    )
}
