use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::config::parse_duration;
use crate::message::Message;
use crate::registry::Processor;

fn default_verb() -> String {
    "POST".to_string()
}

/// Performs an HTTP request per message. The URL supports `${meta:key}` and
/// `${data:path}` interpolation; POST/PUT/PATCH send the message data as
/// the JSON body. The parsed JSON response replaces the message data, or is
/// stored under `result_path` when set (enrichment). A failed request fails
/// the batch, so the engine retries it.
#[derive(Deserialize)]
struct HttpConfig {
    url: String,
    #[serde(default = "default_verb")]
    verb: String,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    headers: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    result_path: String,
    #[serde(default)]
    insecure_skip_verify: bool,
    #[serde(default = "crate::inputs::default_timeout")]
    timeout: String,
    /// Optional rate limit resource label applied per request.
    #[serde(default)]
    rate_limit: String,
}

struct HttpProcessor {
    cfg: HttpConfig,
    method: reqwest::Method,
    client: reqwest::Client,
    rate_limit: Option<std::sync::Arc<crate::resources::LocalRateLimit>>,
}

pub fn new(
    raw: &serde_yaml::Value,
    resources: &crate::resources::Resources,
) -> Result<Box<dyn Processor>> {
    let cfg: HttpConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.url.is_empty() {
        bail!("config field \"url\" is required");
    }
    let method = match cfg.verb.to_ascii_uppercase().as_str() {
        "GET" => reqwest::Method::GET,
        "POST" => reqwest::Method::POST,
        "PUT" => reqwest::Method::PUT,
        "PATCH" => reqwest::Method::PATCH,
        "DELETE" => reqwest::Method::DELETE,
        other => bail!("config field \"verb\" must be an HTTP method, got {other:?}"),
    };
    let client =
        crate::inputs::build_http_client(parse_duration(&cfg.timeout)?, cfg.insecure_skip_verify)?;
    let rate_limit = resources.optional_rate_limit(&cfg.rate_limit)?;
    Ok(Box::new(HttpProcessor {
        cfg,
        method,
        client,
        rate_limit,
    }))
}

#[async_trait]
impl Processor for HttpProcessor {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>> {
        let mut out = Vec::with_capacity(batch.len());
        for mut msg in batch {
            if let Some(limit) = &self.rate_limit {
                limit.acquire().await;
            }
            let url = super::interpolate(&self.cfg.url, &msg);
            let mut req = self
                .client
                .request(self.method.clone(), &url)
                .header("Accept", "application/json");
            for (k, v) in &self.cfg.headers {
                req = req.header(k, v);
            }
            if !self.cfg.username.is_empty() {
                req = req.basic_auth(&self.cfg.username, Some(&self.cfg.password));
            }
            if matches!(
                self.method,
                reqwest::Method::POST | reqwest::Method::PUT | reqwest::Method::PATCH
            ) {
                req = req.json(&msg.data);
            }

            let res = req
                .send()
                .await
                .with_context(|| format!("request for {url} failed"))?;
            let status = res.status();
            let body = res
                .bytes()
                .await
                .with_context(|| format!("failed to read response from {url}"))?;
            if !status.is_success() {
                bail!("request for {url} failed: status {status}");
            }

            let result: serde_json::Value = serde_json::from_slice(&body).unwrap_or_else(
                |_| serde_json::json!({ "raw": String::from_utf8_lossy(&body).trim() }),
            );
            if self.cfg.result_path.is_empty() {
                msg.data = match result {
                    obj @ serde_json::Value::Object(_) => obj,
                    other => serde_json::json!({ "value": other }),
                };
            } else {
                super::set_path(&mut msg.data, &self.cfg.result_path, result);
            }
            out.push(msg);
        }
        Ok(out)
    }
}
