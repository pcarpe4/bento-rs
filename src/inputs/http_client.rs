use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::Deserialize;

use crate::config::parse_duration;
use crate::message::Message;
use crate::registry::Input;

/// Polls one or more JSON HTTP endpoints.
#[derive(Deserialize)]
struct HttpApiConfig {
    urls: Vec<String>,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    headers: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    insecure_skip_verify: bool,
    #[serde(default = "super::default_timeout")]
    timeout: String,
    /// Optional rate limit resource label applied per request.
    #[serde(default)]
    rate_limit: String,
}

struct HttpApiSource {
    cfg: HttpApiConfig,
    client: reqwest::Client,
    rate_limit: Option<std::sync::Arc<crate::resources::LocalRateLimit>>,
}

pub fn new(
    raw: &serde_yaml::Value,
    resources: &crate::resources::Resources,
) -> Result<Box<dyn Input>> {
    let cfg: HttpApiConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.urls.is_empty() {
        bail!("config field \"urls\" is required");
    }
    let client = super::build_http_client(parse_duration(&cfg.timeout)?, cfg.insecure_skip_verify)?;
    let rate_limit = resources.optional_rate_limit(&cfg.rate_limit)?;
    Ok(Box::new(HttpApiSource {
        cfg,
        client,
        rate_limit,
    }))
}

#[async_trait]
impl Input for HttpApiSource {
    async fn poll(&self) -> Result<Vec<Message>> {
        let mut batch = Vec::new();
        for url in &self.cfg.urls {
            if let Some(limit) = &self.rate_limit {
                limit.acquire().await;
            }
            let mut req = self.client.get(url).header("Accept", "application/json");
            for (k, v) in &self.cfg.headers {
                req = req.header(k, v);
            }
            if !self.cfg.username.is_empty() {
                req = req.basic_auth(&self.cfg.username, Some(&self.cfg.password));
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

            for mut msg in super::body_to_messages(&body) {
                msg.meta.insert("url".to_string(), url.clone());
                batch.push(msg);
            }
        }
        Ok(batch)
    }
}
