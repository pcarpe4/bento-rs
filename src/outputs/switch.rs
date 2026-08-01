use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use log::debug;
use serde::Deserialize;

use crate::bloblang::Expression;
use crate::config::PluginConf;
use crate::message::Message;
use crate::registry::{Output, Registry};

/// Routes each message to the first case whose Bloblang `check` matches;
/// a case without a check is a catch-all. Messages matching no case are
/// dropped. Groups are written per case; if any child write fails the
/// whole batch is retried by the engine, so at-least-once applies per
/// child (as with `broker`).
///
/// ```yaml
/// output:
///   switch:
///     cases:
///       - check: 'this.kind == "vm"'
///         output:
///           file: {path: vms.jsonl}
///       - output:
///           stdout: {}
/// ```
#[derive(Deserialize)]
struct SwitchConfig {
    cases: Vec<CaseConfig>,
}

#[derive(Deserialize)]
struct CaseConfig {
    #[serde(default)]
    check: String,
    output: PluginConf,
}

struct Case {
    check: Option<Expression>,
    type_name: String,
    output: Box<dyn Output>,
}

struct SwitchDestination {
    cases: Vec<Case>,
}

pub fn new(
    raw: &serde_yaml::Value,
    resources: &crate::resources::Resources,
) -> Result<Box<dyn Output>> {
    let cfg: SwitchConfig = serde_yaml::from_value(raw.clone()).context("invalid config")?;
    if cfg.cases.is_empty() {
        bail!("config field \"cases\" is required");
    }

    let registry = Registry::builtin();
    let mut cases = Vec::new();
    for (i, case) in cfg.cases.iter().enumerate() {
        let check = if case.check.is_empty() {
            None
        } else {
            Some(Expression::parse(&case.check).with_context(|| format!("switch case {i} check"))?)
        };
        let output = registry
            .new_output(&case.output.type_name, &case.output.config, resources)
            .with_context(|| format!("switch case {i} output"))?;
        cases.push(Case {
            check,
            type_name: case.output.type_name.clone(),
            output,
        });
    }
    Ok(Box::new(SwitchDestination { cases }))
}

#[async_trait]
impl Output for SwitchDestination {
    async fn write(&self, batch: &[Message]) -> Result<()> {
        let mut groups: Vec<Vec<Message>> = self.cases.iter().map(|_| Vec::new()).collect();
        for msg in batch {
            let mut routed = false;
            for (i, case) in self.cases.iter().enumerate() {
                let matches = match &case.check {
                    Some(check) => check
                        .eval_bool(msg)
                        .with_context(|| format!("switch case {i} check"))?,
                    None => true,
                };
                if matches {
                    groups[i].push(msg.clone());
                    routed = true;
                    break;
                }
            }
            if !routed {
                debug!("switch: message matched no case, dropped");
            }
        }

        let mut first_error = None;
        for (case, group) in self.cases.iter().zip(&groups) {
            if group.is_empty() {
                continue;
            }
            if let Err(err) = case
                .output
                .write(group)
                .await
                .with_context(|| format!("switch output {:?}", case.type_name))
            {
                first_error.get_or_insert(err);
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    async fn close(&self) -> Result<()> {
        for case in &self.cases {
            case.output
                .close()
                .await
                .with_context(|| format!("switch output {:?}", case.type_name))?;
        }
        Ok(())
    }
}
