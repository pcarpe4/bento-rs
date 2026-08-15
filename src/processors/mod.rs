//! Built-in processors. Adding a new processor is one module here
//! (implement `Processor`, expose a `new` factory) plus one line in
//! `Registry::builtin`.

pub mod cache;
pub mod dedupe;
pub mod filter;
pub mod http;
pub mod log;
pub mod mapping;
pub mod remove;
pub mod select;
pub mod set;
pub mod set_meta;
pub mod sleep;
pub mod split;

/// Substitutes every `${meta:key}` and `${data:path.to.field}` occurrence
/// in a string with the message's metadata / data values. Unknown keys
/// expand to an empty string; anything else is copied through.
pub(crate) fn interpolate(template: &str, msg: &crate::message::Message) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        match after.find('}') {
            Some(end) => {
                let inner = &after[..end];
                if let Some(key) = inner.strip_prefix("meta:") {
                    out.push_str(msg.meta.get(key).map(String::as_str).unwrap_or_default());
                } else if let Some(path) = inner.strip_prefix("data:") {
                    if let Some(value) = get_path(&msg.data, path) {
                        match value {
                            serde_json::Value::String(s) => out.push_str(s),
                            other => out.push_str(&other.to_string()),
                        }
                    }
                } else {
                    out.push_str("${");
                    out.push_str(inner);
                    out.push('}');
                }
                rest = &after[end + 1..];
            }
            None => {
                out.push_str("${");
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

/// Looks up a dot-separated path (e.g. "status.phase") in a JSON value.
pub(crate) fn get_path<'a>(
    value: &'a serde_json::Value,
    path: &str,
) -> Option<&'a serde_json::Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

/// Looks up a dot-separated path in a JSON value, returning a mutable reference.
pub(crate) fn get_path_mut<'a>(
    value: &'a mut serde_json::Value,
    path: &str,
) -> Option<&'a mut serde_json::Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = current.get_mut(segment)?;
    }
    Some(current)
}

/// Sets a dot-separated path in a JSON value, creating intermediate objects.
pub(crate) fn set_path(value: &mut serde_json::Value, path: &str, new: serde_json::Value) {
    let mut current = value;
    let segments: Vec<&str> = path.split('.').collect();
    for (i, segment) in segments.iter().enumerate() {
        if !current.is_object() {
            *current = serde_json::json!({});
        }
        let map = current.as_object_mut().expect("just ensured object");
        if i == segments.len() - 1 {
            map.insert(segment.to_string(), new);
            return;
        }
        current = map
            .entry(segment.to_string())
            .or_insert_with(|| serde_json::json!({}));
    }
}

/// Removes a dot-separated path from a JSON value.
pub(crate) fn remove_path(value: &mut serde_json::Value, path: &str) {
    let (parent_path, leaf) = match path.rsplit_once('.') {
        Some((parent, leaf)) => (Some(parent), leaf),
        None => (None, path),
    };
    let target = match parent_path {
        Some(parent) => {
            let mut current = Some(value);
            for segment in parent.split('.') {
                current = current.and_then(|v| v.get_mut(segment));
            }
            current
        }
        None => Some(value),
    };
    if let Some(serde_json::Value::Object(map)) = target {
        map.remove(leaf);
    }
}
