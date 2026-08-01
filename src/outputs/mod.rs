//! Built-in outputs. Adding a new output is one module here (implement
//! `Output`, expose a `new` factory) plus one line in `Registry::builtin`.

pub mod broker;
pub mod discard;
pub mod file;
pub mod http_client;
pub mod mongodb;
pub mod mqtt;
pub mod nats;
pub mod stdout;
pub mod switch;
