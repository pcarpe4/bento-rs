//! Evaluator for the Bloblang subset.

use std::collections::BTreeMap;

use anyhow::{bail, Context as _, Result};
use serde_json::Value;

use super::parser::{BinOp, Expr, Fn, UnOp};

/// The result of evaluating an expression. `Deleted` (from `deleted()`)
/// and `Nothing` (an if with no matching branch) are markers that only
/// assignment understands; using them inside a larger expression is an
/// error.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Val {
    Json(Value),
    Deleted,
    Nothing,
}

pub(crate) struct Ctx<'a> {
    pub this: &'a Value,
    pub root: &'a Value,
    pub meta: &'a BTreeMap<String, String>,
    pub vars: &'a BTreeMap<String, Value>,
}

pub(crate) fn eval(expr: &Expr, ctx: &Ctx) -> Result<Val> {
    Ok(match expr {
        Expr::Lit(value) => Val::Json(value.clone()),
        Expr::This => Val::Json(ctx.this.clone()),
        Expr::Root => Val::Json(ctx.root.clone()),
        Expr::Var(name) => match ctx.vars.get(name) {
            Some(value) => Val::Json(value.clone()),
            None => bail!("unknown variable ${name}"),
        },
        Expr::Field(recv, name) => {
            let recv = value(recv, ctx)?;
            match recv {
                Value::Object(mut map) => Val::Json(map.remove(name).unwrap_or(Value::Null)),
                Value::Null => Val::Json(Value::Null),
                other => bail!(
                    "cannot access field {name:?} on a {} value",
                    type_name(&other)
                ),
            }
        }
        Expr::Call(function, args) => call(function, args, ctx)?,
        Expr::Method(recv, name, args) => method(recv, name, args, ctx)?,
        Expr::Unary(op, operand) => {
            let operand = value(operand, ctx)?;
            match op {
                UnOp::Not => match operand {
                    Value::Bool(b) => Val::Json(Value::Bool(!b)),
                    other => bail!("! requires a bool, got {}", type_name(&other)),
                },
                UnOp::Neg => match number(&operand) {
                    Some(_) if operand.is_i64() => {
                        Val::Json(serde_json::json!(-operand.as_i64().expect("checked")))
                    }
                    Some(n) => Val::Json(serde_json::json!(-n)),
                    None => bail!("unary - requires a number, got {}", type_name(&operand)),
                },
            }
        }
        Expr::Binary(op, left, right) => binary(*op, left, right, ctx)?,
        Expr::If {
            branches,
            otherwise,
        } => {
            for (cond, body) in branches {
                match value(cond, ctx)? {
                    Value::Bool(true) => return eval(body, ctx),
                    Value::Bool(false) => {}
                    other => bail!("if condition must be a bool, got {}", type_name(&other)),
                }
            }
            match otherwise {
                Some(body) => return eval(body, ctx),
                None => Val::Nothing,
            }
        }
        Expr::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(value(item, ctx)?);
            }
            Val::Json(Value::Array(out))
        }
        Expr::Object(fields) => {
            let mut out = serde_json::Map::new();
            for (key, field) in fields {
                out.insert(key.clone(), value(field, ctx)?);
            }
            Val::Json(Value::Object(out))
        }
        Expr::Lambda { .. } => {
            bail!("a lambda is only valid as a method argument (e.g. map_each(x -> ...))")
        }
    })
}

/// Evaluates an expression that must produce a JSON value.
fn value(expr: &Expr, ctx: &Ctx) -> Result<Value> {
    match eval(expr, ctx)? {
        Val::Json(value) => Ok(value),
        Val::Deleted => bail!("deleted() can only be assigned directly"),
        Val::Nothing => bail!("an if without a matching branch has no value here; add an else"),
    }
}

fn call(function: &Fn, args: &[Expr], ctx: &Ctx) -> Result<Val> {
    Ok(match function {
        Fn::Deleted => {
            arity("deleted", args, 0)?;
            Val::Deleted
        }
        Fn::Now => {
            arity("now", args, 0)?;
            Val::Json(Value::String(rfc3339_now()))
        }
        Fn::TimestampUnix => {
            arity("timestamp_unix", args, 0)?;
            Val::Json(serde_json::json!(unix_now()))
        }
        Fn::Env => {
            arity("env", args, 1)?;
            let name = string_arg("env", &value(&args[0], ctx)?)?;
            Val::Json(Value::String(std::env::var(&name).unwrap_or_default()))
        }
        Fn::Meta => match args {
            [] => Val::Json(Value::Object(
                ctx.meta
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::String(v.clone())))
                    .collect(),
            )),
            [key] => {
                let key = string_arg("meta", &value(key, ctx)?)?;
                Val::Json(
                    ctx.meta
                        .get(&key)
                        .map(|v| Value::String(v.clone()))
                        .unwrap_or(Value::Null),
                )
            }
            _ => bail!("meta() takes at most one argument"),
        },
    })
}

fn binary(op: BinOp, left: &Expr, right: &Expr, ctx: &Ctx) -> Result<Val> {
    // && and || short-circuit and require bools.
    if matches!(op, BinOp::And | BinOp::Or) {
        let left = match value(left, ctx)? {
            Value::Bool(b) => b,
            other => bail!("&&/|| requires bools, got {}", type_name(&other)),
        };
        if (op == BinOp::And && !left) || (op == BinOp::Or && left) {
            return Ok(Val::Json(Value::Bool(left)));
        }
        return match value(right, ctx)? {
            Value::Bool(b) => Ok(Val::Json(Value::Bool(b))),
            other => bail!("&&/|| requires bools, got {}", type_name(&other)),
        };
    }

    let left = value(left, ctx)?;
    let right = value(right, ctx)?;
    let result = match op {
        BinOp::Eq => Value::Bool(loose_eq(&left, &right)),
        BinOp::Ne => Value::Bool(!loose_eq(&left, &right)),
        BinOp::Lt | BinOp::Gt | BinOp::Le | BinOp::Ge => {
            let ordering = compare(&left, &right)?;
            Value::Bool(match op {
                BinOp::Lt => ordering.is_lt(),
                BinOp::Gt => ordering.is_gt(),
                BinOp::Le => ordering.is_le(),
                _ => ordering.is_ge(),
            })
        }
        BinOp::Add => match (&left, &right) {
            (Value::String(a), Value::String(b)) => Value::String(format!("{a}{b}")),
            (Value::Array(a), Value::Array(b)) => {
                Value::Array(a.iter().chain(b.iter()).cloned().collect())
            }
            _ => arithmetic(op, &left, &right)?,
        },
        BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => arithmetic(op, &left, &right)?,
        BinOp::And | BinOp::Or => unreachable!("handled above"),
    };
    Ok(Val::Json(result))
}

fn arithmetic(op: BinOp, left: &Value, right: &Value) -> Result<Value> {
    let (Some(a), Some(b)) = (number(left), number(right)) else {
        bail!(
            "arithmetic requires numbers, got {} and {}",
            type_name(left),
            type_name(right)
        );
    };
    // Integer op integer stays an integer, except division.
    if let (Some(a), Some(b)) = (left.as_i64(), right.as_i64()) {
        match op {
            BinOp::Add => return Ok(serde_json::json!(a.checked_add(b).context("overflow")?)),
            BinOp::Sub => return Ok(serde_json::json!(a.checked_sub(b).context("overflow")?)),
            BinOp::Mul => return Ok(serde_json::json!(a.checked_mul(b).context("overflow")?)),
            BinOp::Mod => {
                if b == 0 {
                    bail!("modulo by zero");
                }
                return Ok(serde_json::json!(a % b));
            }
            _ => {}
        }
    }
    let result = match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div => {
            if b == 0.0 {
                bail!("division by zero");
            }
            a / b
        }
        BinOp::Mod => bail!("% requires integers"),
        _ => unreachable!(),
    };
    Ok(serde_json::json!(result))
}

fn number(value: &Value) -> Option<f64> {
    value.as_f64()
}

fn loose_eq(left: &Value, right: &Value) -> bool {
    match (number(left), number(right)) {
        (Some(a), Some(b)) => a == b,
        _ => left == right,
    }
}

fn compare(left: &Value, right: &Value) -> Result<std::cmp::Ordering> {
    if let (Some(a), Some(b)) = (number(left), number(right)) {
        return a
            .partial_cmp(&b)
            .context("numbers are not comparable (NaN)");
    }
    if let (Value::String(a), Value::String(b)) = (left, right) {
        return Ok(a.cmp(b));
    }
    bail!(
        "cannot compare {} with {}",
        type_name(left),
        type_name(right)
    )
}

fn method(recv: &Expr, name: &str, args: &[Expr], ctx: &Ctx) -> Result<Val> {
    // catch(fallback): evaluate the receiver, fall back on error.
    if name == "catch" {
        arity("catch", args, 1)?;
        return match value(recv, ctx) {
            Ok(v) => Ok(Val::Json(v)),
            Err(_) => eval(&args[0], ctx),
        };
    }
    // or(fallback): fall back when the receiver is null (e.g. missing).
    if name == "or" {
        arity("or", args, 1)?;
        return match value(recv, ctx) {
            Ok(Value::Null) | Err(_) => eval(&args[0], ctx),
            Ok(v) => Ok(Val::Json(v)),
        };
    }
    if matches!(name, "map_each" | "filter" | "any" | "all") {
        return lambda_method(recv, name, args, ctx);
    }

    let recv = value(recv, ctx)?;
    let mut params = Vec::with_capacity(args.len());
    for arg in args {
        params.push(value(arg, ctx)?);
    }

    let result = match (name, &recv) {
        ("type", _) => Value::String(type_name(&recv).to_string()),
        ("string", Value::String(_)) => recv,
        ("string", _) => Value::String(json_text(&recv)),
        ("number", Value::Number(_)) => recv,
        ("number", Value::String(s)) => {
            let s = s.trim();
            match s.parse::<i64>() {
                Ok(n) => serde_json::json!(n),
                Err(_) => serde_json::json!(s
                    .parse::<f64>()
                    .with_context(|| format!("cannot parse {s:?} as a number"))?),
            }
        }
        ("bool", Value::Bool(_)) => recv,
        ("bool", Value::String(s)) => match s.as_str() {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => bail!("cannot parse {s:?} as a bool"),
        },
        ("length", Value::String(s)) => serde_json::json!(s.chars().count()),
        ("length", Value::Array(items)) => serde_json::json!(items.len()),
        ("length", Value::Object(map)) => serde_json::json!(map.len()),

        ("uppercase", Value::String(s)) => Value::String(s.to_uppercase()),
        ("lowercase", Value::String(s)) => Value::String(s.to_lowercase()),
        ("trim", Value::String(s)) => Value::String(s.trim().to_string()),
        ("has_prefix", Value::String(s)) => {
            arity("has_prefix", args, 1)?;
            Value::Bool(s.starts_with(&string_arg("has_prefix", &params[0])?))
        }
        ("has_suffix", Value::String(s)) => {
            arity("has_suffix", args, 1)?;
            Value::Bool(s.ends_with(&string_arg("has_suffix", &params[0])?))
        }
        ("contains", Value::String(s)) => {
            arity("contains", args, 1)?;
            Value::Bool(s.contains(&string_arg("contains", &params[0])?))
        }
        ("contains", Value::Array(items)) => {
            arity("contains", args, 1)?;
            Value::Bool(items.iter().any(|item| loose_eq(item, &params[0])))
        }
        ("replace_all", Value::String(s)) => {
            arity("replace_all", args, 2)?;
            Value::String(s.replace(
                &string_arg("replace_all", &params[0])?,
                &string_arg("replace_all", &params[1])?,
            ))
        }
        ("split", Value::String(s)) => {
            arity("split", args, 1)?;
            let sep = string_arg("split", &params[0])?;
            Value::Array(
                s.split(&sep)
                    .map(|part| Value::String(part.to_string()))
                    .collect(),
            )
        }
        ("parse_json", Value::String(s)) => {
            serde_json::from_str(s).context("parse_json: invalid JSON")?
        }
        ("slice", Value::String(s)) => {
            let chars: Vec<char> = s.chars().collect();
            let (from, to) = slice_bounds(name, &params, chars.len())?;
            Value::String(chars[from..to].iter().collect())
        }
        ("slice", Value::Array(items)) => {
            let (from, to) = slice_bounds(name, &params, items.len())?;
            Value::Array(items[from..to].to_vec())
        }

        ("floor", Value::Number(_)) => integer_of(f64_recv(&recv)?.floor()),
        ("ceil", Value::Number(_)) => integer_of(f64_recv(&recv)?.ceil()),
        ("round", Value::Number(_)) => integer_of(f64_recv(&recv)?.round()),
        ("abs", Value::Number(_)) => match recv.as_i64() {
            Some(n) => serde_json::json!(n.abs()),
            None => serde_json::json!(f64_recv(&recv)?.abs()),
        },

        ("join", Value::Array(items)) => {
            arity("join", args, 1)?;
            let sep = string_arg("join", &params[0])?;
            let parts: Result<Vec<String>> = items
                .iter()
                .map(|item| match item {
                    Value::String(s) => Ok(s.clone()),
                    Value::Number(n) => Ok(n.to_string()),
                    other => bail!("join: cannot join a {}", type_name(other)),
                })
                .collect();
            Value::String(parts?.join(&sep))
        }
        ("index", Value::Array(items)) => {
            arity("index", args, 1)?;
            let i = params[0]
                .as_i64()
                .with_context(|| "index: argument must be an integer")?;
            let i = if i < 0 { items.len() as i64 + i } else { i };
            items
                .get(usize::try_from(i).unwrap_or(usize::MAX))
                .cloned()
                .unwrap_or(Value::Null)
        }
        ("sum", Value::Array(items)) => {
            let mut total = 0.0;
            let mut integral = true;
            for item in items {
                let n = number(item)
                    .with_context(|| format!("sum: cannot add a {}", type_name(item)))?;
                integral = integral && item.is_i64();
                total += n;
            }
            if integral {
                serde_json::json!(total as i64)
            } else {
                serde_json::json!(total)
            }
        }

        ("sort", Value::Array(items)) => {
            let mut sorted = items.clone();
            let mut failed = Ok(());
            sorted.sort_by(|a, b| match compare(a, b) {
                Ok(ordering) => ordering,
                Err(err) => {
                    if failed.is_ok() {
                        failed = Err(err);
                    }
                    std::cmp::Ordering::Equal
                }
            });
            failed.context("sort")?;
            Value::Array(sorted)
        }
        ("unique", Value::Array(items)) => {
            let mut seen = Vec::new();
            for item in items {
                if !seen.iter().any(|prior| loose_eq(prior, item)) {
                    seen.push(item.clone());
                }
            }
            Value::Array(seen)
        }
        ("flatten", Value::Array(items)) => {
            let mut out = Vec::new();
            for item in items {
                match item {
                    Value::Array(inner) => out.extend(inner.iter().cloned()),
                    other => out.push(other.clone()),
                }
            }
            Value::Array(out)
        }

        ("keys", Value::Object(map)) => {
            Value::Array(map.keys().map(|k| Value::String(k.clone())).collect())
        }
        ("values", Value::Object(map)) => Value::Array(map.values().cloned().collect()),
        ("get", Value::Object(_)) => {
            arity("get", args, 1)?;
            let path = string_arg("get", &params[0])?;
            get_path(&recv, &path).cloned().unwrap_or(Value::Null)
        }
        ("exists", Value::Object(_)) => {
            arity("exists", args, 1)?;
            let path = string_arg("exists", &params[0])?;
            Value::Bool(get_path(&recv, &path).is_some())
        }
        ("merge", Value::Object(map)) => {
            arity("merge", args, 1)?;
            let Value::Object(overlay) = &params[0] else {
                bail!("merge: argument must be an object");
            };
            let mut merged = map.clone();
            for (k, v) in overlay {
                merged.insert(k.clone(), v.clone());
            }
            Value::Object(merged)
        }
        ("without", Value::Object(_)) => {
            let mut out = recv.clone();
            for param in &params {
                let path = string_arg("without", param)?;
                remove_path(&mut out, &path);
            }
            out
        }

        ("re_match", Value::String(s)) => {
            arity("re_match", args, 1)?;
            let re = compiled_regex(&string_arg("re_match", &params[0])?)?;
            Value::Bool(re.is_match(s))
        }
        ("re_find_all", Value::String(s)) => {
            arity("re_find_all", args, 1)?;
            let re = compiled_regex(&string_arg("re_find_all", &params[0])?)?;
            Value::Array(
                re.find_iter(s)
                    .map(|found| Value::String(found.as_str().to_string()))
                    .collect(),
            )
        }
        ("re_replace_all", Value::String(s)) => {
            arity("re_replace_all", args, 2)?;
            let re = compiled_regex(&string_arg("re_replace_all", &params[0])?)?;
            let replacement = string_arg("re_replace_all", &params[1])?;
            Value::String(re.replace_all(s, replacement.as_str()).to_string())
        }

        ("ts_unix", Value::String(s)) => serde_json::json!(parse_rfc3339(s)?),
        ("ts_rfc3339", Value::Number(_)) => Value::String(format_rfc3339(
            recv.as_i64().context("ts_rfc3339 requires an integer")?,
        )),

        _ => bail!("no method {name:?} on a {} value", type_name(&recv)),
    };
    Ok(Val::Json(result))
}

/// Compiles a regex, memoizing by pattern — mappings evaluate per message
/// and almost always use literal patterns.
fn compiled_regex(pattern: &str) -> Result<std::sync::Arc<regex::Regex>> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<HashMap<String, Arc<regex::Regex>>>> = OnceLock::new();

    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut cache = cache.lock().expect("regex cache lock poisoned");
    if let Some(re) = cache.get(pattern) {
        return Ok(re.clone());
    }
    let re =
        Arc::new(regex::Regex::new(pattern).with_context(|| format!("invalid regex {pattern:?}"))?);
    if cache.len() >= 256 {
        cache.clear(); // crude bound; patterns are normally few and literal
    }
    cache.insert(pattern.to_string(), re.clone());
    Ok(re)
}

/// Runs a lambda-taking array method: the lambda parameter becomes a
/// variable visible in the body, shadowing any outer `let` of that name.
fn lambda_method(recv: &Expr, name: &str, args: &[Expr], ctx: &Ctx) -> Result<Val> {
    arity(name, args, 1)?;
    let Expr::Lambda { param, body } = &args[0] else {
        bail!("{name} takes a lambda, e.g. {name}(x -> ...)");
    };
    let recv = value(recv, ctx)?;
    let Value::Array(items) = recv else {
        bail!("{name} requires an array, got {}", type_name(&recv));
    };

    let mut vars = ctx.vars.clone();
    let mut mapped = Vec::with_capacity(items.len());
    for item in items {
        vars.insert(param.clone(), item.clone());
        let sub = Ctx {
            this: ctx.this,
            root: ctx.root,
            meta: ctx.meta,
            vars: &vars,
        };
        match name {
            "map_each" => match eval(body, &sub)? {
                Val::Json(v) => mapped.push(v),
                Val::Deleted | Val::Nothing => {} // deleted()/no-branch drops the element
            },
            _ => match value(body, &sub)? {
                Value::Bool(keep) => match name {
                    "filter" => {
                        if keep {
                            mapped.push(item);
                        }
                    }
                    "any" => {
                        if keep {
                            return Ok(Val::Json(Value::Bool(true)));
                        }
                    }
                    "all" => {
                        if !keep {
                            return Ok(Val::Json(Value::Bool(false)));
                        }
                    }
                    _ => unreachable!(),
                },
                other => bail!(
                    "{name} lambda must return a bool, got {}",
                    type_name(&other)
                ),
            },
        }
    }
    Ok(Val::Json(match name {
        "map_each" | "filter" => Value::Array(mapped),
        "any" => Value::Bool(false),
        _ => Value::Bool(true), // "all"
    }))
}

fn slice_bounds(name: &str, params: &[Value], len: usize) -> Result<(usize, usize)> {
    if params.is_empty() || params.len() > 2 {
        bail!("{name} takes 1 or 2 arguments");
    }
    let from = params[0]
        .as_i64()
        .with_context(|| format!("{name}: arguments must be integers"))?;
    let to = match params.get(1) {
        Some(p) => p
            .as_i64()
            .with_context(|| format!("{name}: arguments must be integers"))?,
        None => len as i64,
    };
    let clamp = |i: i64| -> usize {
        let i = if i < 0 { len as i64 + i } else { i };
        i.clamp(0, len as i64) as usize
    };
    let (from, to) = (clamp(from), clamp(to));
    Ok((from, to.max(from)))
}

fn integer_of(n: f64) -> Value {
    if n.abs() < i64::MAX as f64 {
        serde_json::json!(n as i64)
    } else {
        serde_json::json!(n)
    }
}

fn f64_recv(value: &Value) -> Result<f64> {
    value.as_f64().context("expected a number")
}

fn string_arg(name: &str, value: &Value) -> Result<String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        other => bail!(
            "{name}: argument must be a string, got {}",
            type_name(other)
        ),
    }
}

fn arity(name: &str, args: &[Expr], expected: usize) -> Result<()> {
    if args.len() != expected {
        bail!("{name} takes {expected} argument(s), got {}", args.len());
    }
    Ok(())
}

pub(crate) fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Renders a value the way `.string()` should: strings stay bare, other
/// values become their JSON text.
pub(crate) fn json_text(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn get_path<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

fn remove_path(value: &mut Value, path: &str) {
    let (parent, leaf) = match path.rsplit_once('.') {
        Some((parent, leaf)) => (Some(parent), leaf),
        None => (None, path),
    };
    let target = match parent {
        Some(parent) => {
            let mut current = Some(value);
            for segment in parent.split('.') {
                current = current.and_then(|v| v.get_mut(segment));
            }
            current
        }
        None => Some(value),
    };
    if let Some(Value::Object(map)) = target {
        map.remove(leaf);
    }
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn rfc3339_now() -> String {
    format_rfc3339(unix_now())
}

/// Parses an RFC 3339 timestamp ("2024-01-15T10:30:00Z", fractional
/// seconds ignored, `±HH:MM` offsets honoured) into unix seconds.
fn parse_rfc3339(s: &str) -> Result<i64> {
    let s = s.trim();
    let bad = || anyhow::anyhow!("cannot parse {s:?} as an RFC 3339 timestamp");

    let (date, rest) = s.split_once(['T', 't', ' ']).ok_or_else(bad)?;
    let mut date_parts = date.split('-');
    let year: i64 = date_parts
        .next()
        .ok_or_else(bad)?
        .parse()
        .map_err(|_| bad())?;
    let month: i64 = date_parts
        .next()
        .ok_or_else(bad)?
        .parse()
        .map_err(|_| bad())?;
    let day: i64 = date_parts
        .next()
        .ok_or_else(bad)?
        .parse()
        .map_err(|_| bad())?;
    if date_parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(bad());
    }

    // Split the time from the offset: trailing Z, or the last +/- sign.
    let (time, offset_secs) = if let Some(time) = rest.strip_suffix(['Z', 'z']) {
        (time, 0i64)
    } else if let Some(sign_at) = rest.rfind(['+', '-']) {
        let (time, offset) = rest.split_at(sign_at);
        let sign = if offset.starts_with('-') { -1 } else { 1 };
        let (oh, om) = offset[1..].split_once(':').ok_or_else(bad)?;
        let oh: i64 = oh.parse().map_err(|_| bad())?;
        let om: i64 = om.parse().map_err(|_| bad())?;
        (time, sign * (oh * 3600 + om * 60))
    } else {
        return Err(bad());
    };

    let time = time.split_once('.').map(|(t, _)| t).unwrap_or(time);
    let mut time_parts = time.split(':');
    let hour: i64 = time_parts
        .next()
        .ok_or_else(bad)?
        .parse()
        .map_err(|_| bad())?;
    let minute: i64 = time_parts
        .next()
        .ok_or_else(bad)?
        .parse()
        .map_err(|_| bad())?;
    let second: i64 = time_parts
        .next()
        .unwrap_or("0")
        .parse()
        .map_err(|_| bad())?;
    if hour > 23 || minute > 59 || second > 60 {
        return Err(bad());
    }

    // Howard Hinnant's days_from_civil.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;

    Ok(days * 86_400 + hour * 3600 + minute * 60 + second - offset_secs)
}

/// Formats unix seconds as UTC RFC 3339 without a date/time crate, via
/// the classic days-from-civil inverse.
fn format_rfc3339(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (hour, minute, second) = (rem / 3600, (rem % 3600) / 60, rem % 60);

    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}
