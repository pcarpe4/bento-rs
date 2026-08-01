//! Shared named resources, declared at the top of a stream config with
//! the upstream shape and referenced by label from components:
//!
//! ```yaml
//! cache_resources:
//!   - label: seen
//!     memory:
//!       default_ttl: 5m
//!       max_entries: 10000
//! rate_limit_resources:
//!   - label: api
//!     local:
//!       count: 10
//!       interval: 1s
//! ```
//!
//! Resources are shared by every component of the stream that references
//! them (a rate limit spans all of a stream's HTTP components, a cache is
//! visible to every `cache` processor).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::config::parse_duration;

/// An in-memory TTL cache with FIFO eviction beyond `max_entries`.
pub struct MemoryCache {
    default_ttl: Option<Duration>,
    max_entries: usize,
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<String, (serde_json::Value, Option<Instant>)>,
    order: VecDeque<String>,
}

fn default_max_entries() -> usize {
    100_000
}

#[derive(Deserialize)]
struct MemoryCacheConf {
    #[serde(default)]
    default_ttl: Option<String>,
    #[serde(default = "default_max_entries")]
    max_entries: usize,
}

impl MemoryCache {
    fn build(conf: &serde_yaml::Value) -> Result<Self> {
        let conf: MemoryCacheConf =
            serde_yaml::from_value(conf.clone()).context("invalid memory cache config")?;
        if conf.max_entries == 0 {
            bail!("max_entries must be greater than zero");
        }
        let default_ttl = conf
            .default_ttl
            .as_deref()
            .map(parse_duration)
            .transpose()
            .context("invalid default_ttl")?;
        Ok(Self {
            default_ttl,
            max_entries: conf.max_entries,
            state: Mutex::new(CacheState::default()),
        })
    }

    fn expiry(&self) -> Option<Instant> {
        self.default_ttl.map(|ttl| Instant::now() + ttl)
    }

    pub fn get(&self, key: &str) -> Option<serde_json::Value> {
        let mut state = self.state.lock().expect("cache lock poisoned");
        match state.entries.get(key) {
            Some((_, Some(deadline))) if *deadline <= Instant::now() => {
                state.entries.remove(key);
                None
            }
            Some((value, _)) => Some(value.clone()),
            None => None,
        }
    }

    pub fn set(&self, key: &str, value: serde_json::Value) {
        let expiry = self.expiry();
        let mut state = self.state.lock().expect("cache lock poisoned");
        if state
            .entries
            .insert(key.to_string(), (value, expiry))
            .is_none()
        {
            state.order.push_back(key.to_string());
        }
        self.evict(&mut state);
    }

    /// Inserts only if the key is absent (or expired); returns false when
    /// the key was already present.
    pub fn add(&self, key: &str, value: serde_json::Value) -> bool {
        let expiry = self.expiry();
        let mut state = self.state.lock().expect("cache lock poisoned");
        let live = match state.entries.get(key) {
            Some((_, Some(deadline))) => *deadline > Instant::now(),
            Some((_, None)) => true,
            None => false,
        };
        if live {
            return false;
        }
        if state
            .entries
            .insert(key.to_string(), (value, expiry))
            .is_none()
        {
            state.order.push_back(key.to_string());
        }
        self.evict(&mut state);
        true
    }

    pub fn delete(&self, key: &str) {
        let mut state = self.state.lock().expect("cache lock poisoned");
        state.entries.remove(key);
    }

    fn evict(&self, state: &mut CacheState) {
        while state.entries.len() > self.max_entries {
            match state.order.pop_front() {
                Some(oldest) => {
                    state.entries.remove(&oldest);
                }
                None => break,
            }
        }
    }
}

/// A local token-window rate limit: at most `count` acquisitions per
/// `interval`, extra callers wait for the next window.
pub struct LocalRateLimit {
    count: u32,
    interval: Duration,
    state: Mutex<(Instant, u32)>,
}

#[derive(Deserialize)]
struct LocalRateLimitConf {
    count: u32,
    interval: String,
}

impl LocalRateLimit {
    fn build(conf: &serde_yaml::Value) -> Result<Self> {
        let conf: LocalRateLimitConf =
            serde_yaml::from_value(conf.clone()).context("invalid local rate limit config")?;
        if conf.count == 0 {
            bail!("count must be greater than zero");
        }
        let interval = parse_duration(&conf.interval).context("invalid interval")?;
        if interval.is_zero() {
            bail!("interval must be greater than zero");
        }
        Ok(Self {
            count: conf.count,
            interval,
            state: Mutex::new((Instant::now(), 0)),
        })
    }

    /// Waits until a slot in the current window is available.
    pub async fn acquire(&self) {
        loop {
            let wait = {
                let mut state = self.state.lock().expect("rate limit lock poisoned");
                let (window_start, used) = &mut *state;
                let now = Instant::now();
                if now.duration_since(*window_start) >= self.interval {
                    *window_start = now;
                    *used = 0;
                }
                if *used < self.count {
                    *used += 1;
                    return;
                }
                self.interval - now.duration_since(*window_start)
            };
            tokio::time::sleep(wait).await;
        }
    }
}

/// The labelled resources available to a stream's components.
#[derive(Default)]
pub struct Resources {
    caches: BTreeMap<String, Arc<MemoryCache>>,
    rate_limits: BTreeMap<String, Arc<LocalRateLimit>>,
}

/// `- label: x` plus exactly one resource-type key (`memory:`/`local:`).
#[derive(Deserialize)]
struct ResourceConf {
    label: String,
    #[serde(flatten)]
    plugin: BTreeMap<String, serde_yaml::Value>,
}

fn single_plugin(conf: &ResourceConf) -> Result<(&str, &serde_yaml::Value)> {
    if conf.label.is_empty() {
        bail!("resource is missing a label");
    }
    match conf.plugin.iter().next() {
        Some((type_name, plugin_conf)) if conf.plugin.len() == 1 => {
            Ok((type_name.as_str(), plugin_conf))
        }
        _ => bail!(
            "resource {:?} must have exactly one type key (e.g. `memory: {{}}`)",
            conf.label
        ),
    }
}

impl Resources {
    /// Builds resources from the raw `cache_resources` and
    /// `rate_limit_resources` config sections.
    pub fn build(
        cache_resources: &[serde_yaml::Value],
        rate_limit_resources: &[serde_yaml::Value],
    ) -> Result<Self> {
        let mut resources = Self::default();
        for raw in cache_resources {
            let conf: ResourceConf =
                serde_yaml::from_value(raw.clone()).context("invalid cache resource")?;
            let (type_name, plugin_conf) = single_plugin(&conf)?;
            if type_name != "memory" {
                bail!(
                    "cache resource {:?}: unknown cache type {type_name:?}, available: [\"memory\"]",
                    conf.label
                );
            }
            let cache = MemoryCache::build(plugin_conf)
                .with_context(|| format!("cache resource {:?}", conf.label))?;
            if resources
                .caches
                .insert(conf.label.clone(), Arc::new(cache))
                .is_some()
            {
                bail!("cache resource {:?} is defined twice", conf.label);
            }
        }
        for raw in rate_limit_resources {
            let conf: ResourceConf =
                serde_yaml::from_value(raw.clone()).context("invalid rate limit resource")?;
            let (type_name, plugin_conf) = single_plugin(&conf)?;
            if type_name != "local" {
                bail!(
                    "rate limit resource {:?}: unknown type {type_name:?}, available: [\"local\"]",
                    conf.label
                );
            }
            let limit = LocalRateLimit::build(plugin_conf)
                .with_context(|| format!("rate limit resource {:?}", conf.label))?;
            if resources
                .rate_limits
                .insert(conf.label.clone(), Arc::new(limit))
                .is_some()
            {
                bail!("rate limit resource {:?} is defined twice", conf.label);
            }
        }
        Ok(resources)
    }

    pub fn cache(&self, label: &str) -> Result<Arc<MemoryCache>> {
        self.caches.get(label).cloned().ok_or_else(|| {
            anyhow::anyhow!(
                "unknown cache resource {label:?}, available: {:?}",
                self.caches.keys().collect::<Vec<_>>()
            )
        })
    }

    pub fn rate_limit(&self, label: &str) -> Result<Arc<LocalRateLimit>> {
        self.rate_limits.get(label).cloned().ok_or_else(|| {
            anyhow::anyhow!(
                "unknown rate limit resource {label:?}, available: {:?}",
                self.rate_limits.keys().collect::<Vec<_>>()
            )
        })
    }

    /// Looks up a rate limit only when the label is non-empty — the common
    /// pattern for optional `rate_limit` config fields.
    pub fn optional_rate_limit(&self, label: &str) -> Result<Option<Arc<LocalRateLimit>>> {
        if label.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.rate_limit(label)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn yaml(src: &str) -> serde_yaml::Value {
        serde_yaml::from_str(src).unwrap()
    }

    #[test]
    fn cache_get_set_add_delete_and_ttl() {
        let cache = MemoryCache::build(&yaml("default_ttl: 30ms")).unwrap();
        assert!(cache.add("k", serde_json::json!(1)));
        assert!(!cache.add("k", serde_json::json!(2)), "already present");
        assert_eq!(cache.get("k"), Some(serde_json::json!(1)));

        std::thread::sleep(Duration::from_millis(45));
        assert_eq!(cache.get("k"), None, "expired");
        assert!(
            cache.add("k", serde_json::json!(3)),
            "expired slot reusable"
        );

        cache.set("k", serde_json::json!(4));
        assert_eq!(cache.get("k"), Some(serde_json::json!(4)));
        cache.delete("k");
        assert_eq!(cache.get("k"), None);
    }

    #[test]
    fn cache_evicts_oldest_beyond_max_entries() {
        let cache = MemoryCache::build(&yaml("max_entries: 2")).unwrap();
        cache.set("a", serde_json::json!(1));
        cache.set("b", serde_json::json!(2));
        cache.set("c", serde_json::json!(3));
        assert_eq!(cache.get("a"), None, "oldest evicted");
        assert!(cache.get("b").is_some());
        assert!(cache.get("c").is_some());
    }

    #[tokio::test]
    async fn rate_limit_delays_beyond_window_count() {
        let limit = LocalRateLimit::build(&yaml("count: 2\ninterval: 60ms")).unwrap();
        let start = Instant::now();
        limit.acquire().await;
        limit.acquire().await;
        assert!(
            start.elapsed() < Duration::from_millis(30),
            "first window is free"
        );
        limit.acquire().await; // must wait for the next window
        assert!(
            start.elapsed() >= Duration::from_millis(50),
            "third acquire waited, elapsed {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn build_rejects_unknown_types_and_duplicate_labels() {
        let err = Resources::build(&[yaml("label: x\nredis: {}")], &[])
            .err()
            .unwrap();
        assert!(format!("{err:#}").contains("unknown cache type"));

        let dup = [yaml("label: x\nmemory: {}"), yaml("label: x\nmemory: {}")];
        let err = Resources::build(&dup, &[]).err().unwrap();
        assert!(format!("{err:#}").contains("defined twice"));

        let resources = Resources::build(&[yaml("label: x\nmemory: {}")], &[]).unwrap();
        assert!(resources.cache("x").is_ok());
        assert!(format!("{:#}", resources.cache("y").err().unwrap()).contains("unknown cache"));
    }
}
