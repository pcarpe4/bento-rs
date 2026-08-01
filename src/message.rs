use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// A single in-flight record: a structured payload plus metadata describing
/// its origin, carried through the pipeline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub data: serde_json::Value,
    pub meta: BTreeMap<String, String>,
}

impl Message {
    pub fn new(data: serde_json::Value) -> Self {
        Self {
            data,
            meta: BTreeMap::new(),
        }
    }

    pub fn with_meta(mut self, key: &str, value: impl Into<String>) -> Self {
        self.meta.insert(key.to_string(), value.into());
        self
    }
}
