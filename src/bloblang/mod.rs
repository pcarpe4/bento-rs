//! A subset of Bloblang, Bento's mapping language, executed by the
//! `mapping` processor. Programs are newline-separated assignments:
//!
//! ```text
//! root = this
//! root.host = this.node.name.uppercase()
//! root.status = if this.code >= 400 { "error" } else { "ok" }
//! root.secret = deleted()
//! meta topic = this.topic
//! let parts = this.path.split("/")
//! root.first = $parts.index(0)
//! root = deleted()             # drops the whole message
//! ```
//!
//! Supported: `this`/bare paths, `root` reads, literals (including arrays
//! and objects), arithmetic/comparison/boolean operators, if/else-if/else
//! expressions, `meta()`, `env()`, `now()`, `timestamp_unix()`,
//! `deleted()`, `let` variables, and a set of methods (`uppercase`,
//! `split`, `join`, `catch`, `or`, `merge`, ...). Not yet ported:
//! lambdas (`map_each`, `filter`), regular expressions, timestamp
//! parsing/formatting.

mod eval;
mod lexer;
mod parser;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use serde_json::Value;

use crate::message::Message;
use eval::{eval, json_text, Ctx, Val};
use parser::{Stmt, Target};

/// A parsed Bloblang program.
pub struct Mapping {
    stmts: Vec<Stmt>,
}

/// A single parsed Bloblang expression, evaluated against a message —
/// used for conditions like the switch output's `check`.
pub struct Expression {
    expr: parser::Expr,
}

impl Expression {
    pub fn parse(src: &str) -> Result<Self> {
        Ok(Self {
            expr: parser::parse_expression(src)?,
        })
    }

    /// Evaluates the expression against a message; it must yield a bool.
    pub fn eval_bool(&self, msg: &Message) -> Result<bool> {
        let result = eval(
            &self.expr,
            &Ctx {
                this: &msg.data,
                root: &Value::Null,
                meta: &msg.meta,
                vars: &BTreeMap::new(),
            },
        )?;
        match result {
            Val::Json(Value::Bool(b)) => Ok(b),
            Val::Json(other) => anyhow::bail!(
                "check must evaluate to a bool, got {}",
                eval::type_name(&other)
            ),
            _ => anyhow::bail!("check must evaluate to a bool"),
        }
    }
}

impl Mapping {
    pub fn parse(src: &str) -> Result<Self> {
        Ok(Self {
            stmts: parser::parse(src)?,
        })
    }

    /// Runs the mapping against a message. Returns `None` when the mapping
    /// assigned `root = deleted()`, dropping the message. If `root` is
    /// never assigned the payload passes through unchanged (metadata
    /// assignments still apply).
    pub fn apply(&self, msg: &Message) -> Result<Option<Message>> {
        let mut root: Option<Value> = None;
        let mut meta = msg.meta.clone();
        let mut vars: BTreeMap<String, Value> = BTreeMap::new();

        for stmt in &self.stmts {
            let result = eval(
                &stmt.expr,
                &Ctx {
                    this: &msg.data,
                    root: root.as_ref().unwrap_or(&Value::Null),
                    meta: &meta,
                    vars: &vars,
                },
            )
            .with_context(|| format!("mapping line {}", stmt.line))?;

            match (&stmt.target, result) {
                (_, Val::Nothing) => {} // if with no matching branch: skip
                (Target::Root(path), Val::Deleted) => {
                    if path.is_empty() {
                        return Ok(None); // root = deleted() drops the message
                    }
                    // Deleting a field from an untouched root implies
                    // "the document, minus this field".
                    let doc = root.get_or_insert_with(|| msg.data.clone());
                    remove_segments(doc, path);
                }
                (Target::Root(path), Val::Json(value)) => {
                    if path.is_empty() {
                        root = Some(value);
                    } else {
                        set_segments(
                            root.get_or_insert_with(|| Value::Object(Default::default())),
                            path,
                            value,
                        );
                    }
                }
                (Target::Meta(key), Val::Deleted) => {
                    meta.remove(key);
                }
                (Target::Meta(key), Val::Json(value)) => {
                    meta.insert(key.clone(), json_text(&value));
                }
                (Target::Let(_), Val::Deleted) => {
                    anyhow::bail!(
                        "mapping line {}: cannot assign deleted() to a variable",
                        stmt.line
                    )
                }
                (Target::Let(name), Val::Json(value)) => {
                    vars.insert(name.clone(), value);
                }
            }
        }

        Ok(Some(Message {
            data: root.unwrap_or_else(|| msg.data.clone()),
            meta,
        }))
    }
}

/// Sets a path given as segments, creating intermediate objects and
/// overwriting non-objects on the way.
fn set_segments(doc: &mut Value, path: &[String], new: Value) {
    let mut current = doc;
    for (i, segment) in path.iter().enumerate() {
        if !current.is_object() {
            *current = Value::Object(Default::default());
        }
        let map = current.as_object_mut().expect("just ensured object");
        if i == path.len() - 1 {
            map.insert(segment.clone(), new);
            return;
        }
        current = map
            .entry(segment.clone())
            .or_insert_with(|| Value::Object(Default::default()));
    }
}

fn remove_segments(doc: &mut Value, path: &[String]) {
    let (leaf, parents) = match path.split_last() {
        Some(split) => split,
        None => return,
    };
    let mut current = Some(doc);
    for segment in parents {
        current = current.and_then(|v| v.get_mut(segment));
    }
    if let Some(Value::Object(map)) = current {
        map.remove(leaf);
    }
}
