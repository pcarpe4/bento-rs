use std::collections::BTreeMap;

use anyhow::Result;
use async_trait::async_trait;

use crate::message::Message;
use crate::resources::Resources;

/// An input polls a system and produces batches of messages.
#[async_trait]
pub trait Input: Send + Sync {
    async fn poll(&self) -> Result<Vec<Message>>;
}

/// A batch in flight from a streaming input. When `ack` is set the engine
/// reports the batch's fate on it: `Ok(())` once the output write
/// succeeded, `Err(reason)` if processing failed or shutdown interrupted
/// delivery. Inputs use this to defer their own acknowledgement (e.g. an
/// HTTP response) until the data is actually downstream.
pub struct Transaction {
    pub batch: Vec<Message>,
    pub ack: Option<tokio::sync::oneshot::Sender<std::result::Result<(), String>>>,
}

/// A long-lived streaming input: delivers transactions as data arrives
/// rather than being polled on an interval. Returning `Ok(None)` means the
/// input is exhausted and the stream shuts down cleanly.
#[async_trait]
pub trait StreamInput: Send + Sync {
    async fn read(&mut self) -> Result<Option<Transaction>>;
    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

/// A processor transforms, filters or annotates a batch in flight.
#[async_trait]
pub trait Processor: Send + Sync {
    async fn process(&self, batch: Vec<Message>) -> Result<Vec<Message>>;
}

/// An output delivers batches to an external system. `write` is retried by
/// the engine until it succeeds, so implementations should be idempotent or
/// tolerate replays.
#[async_trait]
pub trait Output: Send + Sync {
    async fn write(&self, batch: &[Message]) -> Result<()>;
    async fn close(&self) -> Result<()> {
        Ok(())
    }
}

pub type InputFactory = fn(&serde_yaml::Value, &Resources) -> Result<Box<dyn Input>>;
pub type StreamInputFactory = fn(&serde_yaml::Value, &Resources) -> Result<Box<dyn StreamInput>>;
pub type ProcessorFactory = fn(&serde_yaml::Value, &Resources) -> Result<Box<dyn Processor>>;
pub type OutputFactory = fn(&serde_yaml::Value, &Resources) -> Result<Box<dyn Output>>;

/// The registry of known component types. Adding a new component is one
/// module implementing the trait plus one line in `builtin()`.
pub struct Registry {
    inputs: BTreeMap<&'static str, InputFactory>,
    stream_inputs: BTreeMap<&'static str, StreamInputFactory>,
    processors: BTreeMap<&'static str, ProcessorFactory>,
    outputs: BTreeMap<&'static str, OutputFactory>,
}

impl Registry {
    pub fn builtin() -> Self {
        let mut r = Self {
            inputs: BTreeMap::new(),
            stream_inputs: BTreeMap::new(),
            processors: BTreeMap::new(),
            outputs: BTreeMap::new(),
        };

        r.register_stream_input("http_server", crate::inputs::http_server::new);
        r.register_stream_input("mqtt", crate::inputs::mqtt::new);
        r.register_stream_input("nats", crate::inputs::nats::new);
        r.register_stream_input("stdin", crate::inputs::stdin::new);

        r.register_input("file", crate::inputs::file::new);
        r.register_input("generate", crate::inputs::generate::new);
        r.register_input("http_client", crate::inputs::http_client::new);
        r.register_input("redfish", crate::inputs::redfish::new);
        r.register_input("openshift_oc", crate::inputs::openshift_oc::new);
        r.register_input("subprocess", crate::inputs::subprocess::new);
        r.register_input("vcenter", crate::inputs::vcenter::new);

        r.register_processor("cache", crate::processors::cache::new);
        r.register_processor("dedupe", crate::processors::dedupe::new);
        r.register_processor("filter", crate::processors::filter::new);
        r.register_processor("http", crate::processors::http::new);
        r.register_processor("log", crate::processors::log::new);
        r.register_processor("mapping", crate::processors::mapping::new);
        r.register_processor("select", crate::processors::select::new);
        r.register_processor("set", crate::processors::set::new);
        r.register_processor("remove", crate::processors::remove::new);
        r.register_processor("set_meta", crate::processors::set_meta::new);
        r.register_processor("sleep", crate::processors::sleep::new);
        r.register_processor("split", crate::processors::split::new);

        r.register_output("broker", crate::outputs::broker::new);
        r.register_output("discard", crate::outputs::discard::new);
        r.register_output("file", crate::outputs::file::new);
        r.register_output("mqtt", crate::outputs::mqtt::new);
        r.register_output("nats", crate::outputs::nats::new);
        r.register_output("stdout", crate::outputs::stdout::new);
        r.register_output("switch", crate::outputs::switch::new);
        r.register_output("http_client", crate::outputs::http_client::new);
        r.register_output("mongodb", crate::outputs::mongodb::new);
        r
    }

    pub fn register_input(&mut self, name: &'static str, f: InputFactory) {
        if self.stream_inputs.contains_key(name) || self.inputs.insert(name, f).is_some() {
            panic!("input type {name:?} registered twice");
        }
    }

    pub fn register_stream_input(&mut self, name: &'static str, f: StreamInputFactory) {
        if self.inputs.contains_key(name) || self.stream_inputs.insert(name, f).is_some() {
            panic!("input type {name:?} registered twice");
        }
    }

    pub fn register_processor(&mut self, name: &'static str, f: ProcessorFactory) {
        if self.processors.insert(name, f).is_some() {
            panic!("processor type {name:?} registered twice");
        }
    }

    pub fn register_output(&mut self, name: &'static str, f: OutputFactory) {
        if self.outputs.insert(name, f).is_some() {
            panic!("output type {name:?} registered twice");
        }
    }

    pub fn new_input(
        &self,
        name: &str,
        cfg: &serde_yaml::Value,
        resources: &Resources,
    ) -> Result<Box<dyn Input>> {
        match self.inputs.get(name) {
            Some(f) => f(cfg, resources),
            None => anyhow::bail!(
                "unknown input {:?}, available: {:?}",
                name,
                self.input_types()
            ),
        }
    }

    pub fn has_stream_input(&self, name: &str) -> bool {
        self.stream_inputs.contains_key(name)
    }

    pub fn new_stream_input(
        &self,
        name: &str,
        cfg: &serde_yaml::Value,
        resources: &Resources,
    ) -> Result<Box<dyn StreamInput>> {
        match self.stream_inputs.get(name) {
            Some(f) => f(cfg, resources),
            None => anyhow::bail!(
                "unknown streaming input {:?}, available: {:?}",
                name,
                self.stream_input_types()
            ),
        }
    }

    pub fn new_processor(
        &self,
        name: &str,
        cfg: &serde_yaml::Value,
        resources: &Resources,
    ) -> Result<Box<dyn Processor>> {
        match self.processors.get(name) {
            Some(f) => f(cfg, resources),
            None => anyhow::bail!(
                "unknown processor {:?}, available: {:?}",
                name,
                self.processor_types()
            ),
        }
    }

    pub fn new_output(
        &self,
        name: &str,
        cfg: &serde_yaml::Value,
        resources: &Resources,
    ) -> Result<Box<dyn Output>> {
        match self.outputs.get(name) {
            Some(f) => f(cfg, resources),
            None => anyhow::bail!(
                "unknown output {:?}, available: {:?}",
                name,
                self.output_types()
            ),
        }
    }

    pub fn input_types(&self) -> Vec<&'static str> {
        let mut types: Vec<_> = self.inputs.keys().copied().collect();
        types.extend(self.stream_inputs.keys().copied());
        types.sort_unstable();
        types
    }

    pub fn stream_input_types(&self) -> Vec<&'static str> {
        self.stream_inputs.keys().copied().collect()
    }

    pub fn processor_types(&self) -> Vec<&'static str> {
        self.processors.keys().copied().collect()
    }

    pub fn output_types(&self) -> Vec<&'static str> {
        self.outputs.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resources::Resources;

    #[test]
    fn test_new_processor_unknown_error() {
        let registry = Registry::builtin();
        let cfg = serde_yaml::Value::Null;
        let resources = Resources::default();

        let result = registry.new_processor("non_existent_processor", &cfg, &resources);
        assert!(result.is_err());

        if let Err(err) = result {
            assert!(err
                .to_string()
                .contains("unknown processor \"non_existent_processor\""));
        } else {
            panic!("Expected an error");
        }
    }
}
