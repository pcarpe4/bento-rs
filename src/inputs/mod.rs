//! Built-in inputs. Adding a new input is one module here (implement
//! `Input`, expose a `new` factory) plus one line in `Registry::builtin`.
//! All polling inputs accept an `interval` field ("0s" = poll once).

pub mod file;
pub mod generate;
pub mod http_client;
pub mod http_server;
pub mod mqtt;
pub mod nats;
pub mod openshift_oc;
pub mod redfish;
pub mod stdin;
pub mod subprocess;
pub mod vcenter;

use std::time::Duration;

use anyhow::Result;

use crate::message::Message;

/// Converts a JSON payload into messages: an array yields one message per
/// element, an object yields a single message, and anything else is
/// wrapped as {"raw": "..."} / {"value": ...}.
pub(crate) fn body_to_messages(body: &[u8]) -> Vec<Message> {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(serde_json::Value::Array(items)) => items
            .into_iter()
            .map(|item| match item {
                obj @ serde_json::Value::Object(_) => Message::new(obj),
                other => Message::new(serde_json::json!({ "value": other })),
            })
            .collect(),
        Ok(obj @ serde_json::Value::Object(_)) => vec![Message::new(obj)],
        Ok(other) => vec![Message::new(serde_json::json!({ "value": other }))],
        Err(_) => {
            let raw = String::from_utf8_lossy(body).trim().to_string();
            vec![Message::new(serde_json::json!({ "raw": raw }))]
        }
    }
}

/// Builds an HTTP client with the timeout and TLS settings shared by the
/// HTTP-based inputs.
pub(crate) fn build_http_client(timeout: Duration, insecure: bool) -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(timeout)
        .danger_accept_invalid_certs(insecure)
        .build()?)
}

pub(crate) fn default_timeout() -> String {
    "15s".to_string()
}
