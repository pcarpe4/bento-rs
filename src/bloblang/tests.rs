use serde_json::json;

use super::Mapping;
use crate::message::Message;

/// Parses and applies a mapping to a message with the given data,
/// returning the resulting (data, meta) — panics on error.
fn map(src: &str, data: serde_json::Value) -> Message {
    let msg = Message::new(data).with_meta("kind", "vm");
    Mapping::parse(src)
        .expect("mapping should parse")
        .apply(&msg)
        .expect("mapping should apply")
        .expect("message should not be dropped")
}

fn map_err(src: &str, data: serde_json::Value) -> String {
    let msg = Message::new(data);
    match Mapping::parse(src) {
        Err(err) => format!("{err:#}"),
        Ok(mapping) => match mapping.apply(&msg) {
            Err(err) => format!("{err:#}"),
            Ok(_) => panic!("expected an error"),
        },
    }
}

#[test]
fn assigns_literals_and_paths() {
    let out = map(
        r#"
# build a fresh document
root.id = this.user.id
root.name = this.user.name
root.fixed = 42
root.pi = 3.5
root.ok = true
root.nothing = null
"#,
        json!({"user": {"id": "u1", "name": "ada"}}),
    );
    assert_eq!(
        out.data,
        json!({"id": "u1", "name": "ada", "fixed": 42, "pi": 3.5, "ok": true, "nothing": null})
    );
}

#[test]
fn bare_paths_read_from_this() {
    let out = map(
        "root.phase = status.phase",
        json!({"status": {"phase": "Running"}}),
    );
    assert_eq!(out.data, json!({"phase": "Running"}));
}

#[test]
fn unassigned_root_passes_payload_through() {
    let out = map("meta topic = this.topic", json!({"topic": "t", "x": 1}));
    assert_eq!(out.data, json!({"topic": "t", "x": 1}));
    assert_eq!(out.meta.get("topic").unwrap(), "t");
}

#[test]
fn root_assignment_replaces_document() {
    let out = map(
        "root = this.inner",
        json!({"inner": {"a": 1}, "outer": true}),
    );
    assert_eq!(out.data, json!({"a": 1}));
}

#[test]
fn operators_and_precedence() {
    let out = map(
        r#"
root.sum = 1 + 2 * 3
root.division = 7 / 2
root.remainder = 7 % 4
root.concat = "a" + "b"
root.arrays = [1] + [2]
root.negated = -this.n
root.compare = 2 > 1 && !(1 == 2)
root.mixed = 1 == 1.0
"#,
        json!({"n": 5}),
    );
    assert_eq!(out.data["sum"], json!(7));
    assert_eq!(out.data["division"], json!(3.5));
    assert_eq!(out.data["remainder"], json!(3));
    assert_eq!(out.data["concat"], json!("ab"));
    assert_eq!(out.data["arrays"], json!([1, 2]));
    assert_eq!(out.data["negated"], json!(-5));
    assert_eq!(out.data["compare"], json!(true));
    assert_eq!(out.data["mixed"], json!(true));
}

#[test]
fn if_else_chains() {
    let src = r#"
root.status = if this.code >= 500 { "server error" } else if this.code >= 400 { "client error" } else { "ok" }
"#;
    assert_eq!(
        map(src, json!({"code": 503})).data["status"],
        "server error"
    );
    assert_eq!(
        map(src, json!({"code": 404})).data["status"],
        "client error"
    );
    assert_eq!(map(src, json!({"code": 200})).data["status"], "ok");
}

#[test]
fn if_without_else_skips_assignment() {
    let out = map(
        "root.flag = if this.n > 10 { \"big\" }\nroot.n = this.n",
        json!({"n": 3}),
    );
    assert_eq!(out.data, json!({"n": 3}), "no flag field");
}

#[test]
fn multiline_if_blocks() {
    let out = map(
        r#"
root.status = if this.up {
  "healthy"
} else {
  "down"
}
"#,
        json!({"up": true}),
    );
    assert_eq!(out.data["status"], "healthy");
}

#[test]
fn deleted_field_and_whole_message() {
    let out = map(
        "root = this\nroot.secret = deleted()",
        json!({"a": 1, "secret": "hunter2"}),
    );
    assert_eq!(out.data, json!({"a": 1}));

    // Deleting from an untouched root implies "document minus field".
    let out = map("root.secret = deleted()", json!({"a": 1, "secret": "x"}));
    assert_eq!(out.data, json!({"a": 1}));

    let msg = Message::new(json!({"drop": true}));
    let result = Mapping::parse("root = if this.drop { deleted() } else { this }")
        .unwrap()
        .apply(&msg)
        .unwrap();
    assert!(result.is_none(), "message dropped");
}

#[test]
fn meta_read_write_delete() {
    let out = map(
        r#"
meta model = this.model
meta count = 3
meta kind = deleted()
root.from_meta = meta("model")
root.missing = meta("nope")
root.all = meta()
"#,
        json!({"model": "R750"}),
    );
    assert_eq!(out.meta.get("model").unwrap(), "R750");
    assert_eq!(out.meta.get("count").unwrap(), "3");
    assert!(!out.meta.contains_key("kind"), "deleted");
    assert_eq!(out.data["from_meta"], "R750");
    assert_eq!(out.data["missing"], json!(null));
    assert_eq!(out.data["all"]["model"], "R750");
}

#[test]
fn variables() {
    let out = map(
        r#"
let parts = this.path.split("/")
root.first = $parts.index(1)
root.count = $parts.length()
"#,
        json!({"path": "/redfish/v1/Systems"}),
    );
    assert_eq!(out.data["first"], "redfish");
    assert_eq!(out.data["count"], json!(4));
}

#[test]
fn string_methods() {
    let out = map(
        r#"
root.upper = this.name.uppercase()
root.trimmed = "  x  ".trim()
root.replaced = this.name.replace_all("e", "3")
root.prefixed = this.name.has_prefix("power")
root.len = this.name.length()
root.sliced = this.name.slice(0, 5)
root.tail = this.name.slice(-4)
root.parsed = "{\"a\": 1}".parse_json()
"#,
        json!({"name": "poweredge"}),
    );
    assert_eq!(out.data["upper"], "POWEREDGE");
    assert_eq!(out.data["trimmed"], "x");
    assert_eq!(out.data["replaced"], "pow3r3dg3");
    assert_eq!(out.data["prefixed"], json!(true));
    assert_eq!(out.data["len"], json!(9));
    assert_eq!(out.data["sliced"], "power");
    assert_eq!(out.data["tail"], "edge");
    assert_eq!(out.data["parsed"], json!({"a": 1}));
}

#[test]
fn number_and_conversion_methods() {
    let out = map(
        r#"
root.floor = 3.9.floor()
root.rounded = 3.5.round()
root.abs = (-7).abs()
root.n = "42".number()
root.f = "2.5".number()
root.s = this.count.string()
root.t = this.count.type()
root.b = "true".bool()
"#,
        json!({"count": 12}),
    );
    assert_eq!(out.data["floor"], json!(3));
    assert_eq!(out.data["rounded"], json!(4));
    assert_eq!(out.data["abs"], json!(7));
    assert_eq!(out.data["n"], json!(42));
    assert_eq!(out.data["f"], json!(2.5));
    assert_eq!(out.data["s"], "12");
    assert_eq!(out.data["t"], "number");
    assert_eq!(out.data["b"], json!(true));
}

#[test]
fn array_and_object_methods() {
    let out = map(
        r#"
root.joined = this.tags.join(",")
root.second = this.tags.index(1)
root.last = this.tags.index(-1)
root.total = this.nums.sum()
root.has = this.tags.contains("b")
root.keys = this.obj.keys()
root.deep = this.obj.get("nested.x")
root.exists = this.obj.exists("nested.x")
root.merged = this.obj.merge({"extra": 1})
root.pruned = this.obj.without("nested.x")
"#,
        json!({
            "tags": ["a", "b", "c"],
            "nums": [1, 2, 3],
            "obj": {"nested": {"x": 9}, "keep": true}
        }),
    );
    assert_eq!(out.data["joined"], "a,b,c");
    assert_eq!(out.data["second"], "b");
    assert_eq!(out.data["last"], "c");
    assert_eq!(out.data["total"], json!(6));
    assert_eq!(out.data["has"], json!(true));
    assert_eq!(
        out.data["keys"],
        json!(["nested", "keep"]),
        "insertion order"
    );
    assert_eq!(out.data["deep"], json!(9));
    assert_eq!(out.data["exists"], json!(true));
    assert_eq!(out.data["merged"]["extra"], json!(1));
    assert_eq!(out.data["pruned"], json!({"nested": {}, "keep": true}));
}

#[test]
fn catch_and_or() {
    let out = map(
        r#"
root.rescued = this.name.number().catch(0)
root.fallback = this.missing.or("default")
root.present = this.name.or("default")
"#,
        json!({"name": "not-a-number"}),
    );
    assert_eq!(out.data["rescued"], json!(0));
    assert_eq!(out.data["fallback"], "default");
    assert_eq!(out.data["present"], "not-a-number");
}

#[test]
fn literals_and_root_reads() {
    let out = map(
        r#"
root.tags = ["x", this.tag]
root.obj = {"a": 1, nested: {"b": this.tag}}
root.copy = root.tags.length()
"#,
        json!({"tag": "y"}),
    );
    assert_eq!(out.data["tags"], json!(["x", "y"]));
    assert_eq!(out.data["obj"], json!({"a": 1, "nested": {"b": "y"}}));
    assert_eq!(out.data["copy"], json!(2));
}

#[test]
fn quoted_path_segments() {
    let out = map("root.\"field with spaces\" = 1", json!({}));
    assert_eq!(out.data, json!({"field with spaces": 1}));
}

#[test]
fn missing_fields_are_null() {
    let out = map("root.check = this.a.b.c == null", json!({"a": {}}));
    assert_eq!(out.data["check"], json!(true));
}

#[test]
fn error_messages_carry_lines_and_context() {
    let err = map_err("root.x = this.n.uppercase()", json!({"n": 5}));
    assert!(err.contains("line 1"), "got: {err}");
    assert!(
        err.contains("no method \"uppercase\" on a number"),
        "got: {err}"
    );

    let err = map_err("root.x = if this.n { 1 }", json!({"n": 5}));
    assert!(err.contains("if condition must be a bool"), "got: {err}");

    let err = map_err("root.x = 1 +", json!({}));
    assert!(err.contains("line 1"), "got: {err}");

    let err = map_err("bogus.x = 1", json!({}));
    assert!(
        err.contains("must start with root, meta or let"),
        "got: {err}"
    );

    let err = map_err("root.x = nonsense()", json!({}));
    assert!(err.contains("unknown function"), "got: {err}");

    let err = map_err("root.x = 1 / 0", json!({}));
    assert!(err.contains("division by zero"), "got: {err}");
}

#[test]
fn comments_and_blank_lines() {
    let out = map(
        "\n# leading comment\n\nroot.a = 1  # trailing comment\n\n# done\n",
        json!({}),
    );
    assert_eq!(out.data, json!({"a": 1}));
}

#[test]
fn now_and_env_functions() {
    std::env::set_var("BLOBLANG_TEST_VAR", "from-env");
    let out = map(
        r#"
root.at = now()
root.unix = timestamp_unix()
root.var = env("BLOBLANG_TEST_VAR")
"#,
        json!({}),
    );
    let at = out.data["at"].as_str().unwrap();
    assert!(at.ends_with('Z') && at.contains('T'), "got: {at}");
    assert!(at.starts_with("20"), "got: {at}");
    assert!(out.data["unix"].as_i64().unwrap() > 1_700_000_000);
    assert_eq!(out.data["var"], "from-env");
}

#[test]
fn lambda_methods() {
    let out = map(
        r#"
root.upper = this.tags.map_each(t -> t.uppercase())
root.long = this.tags.filter(t -> t.length() > 2)
root.any_short = this.tags.any(t -> t.length() == 1)
root.all_strings = this.tags.all(t -> t.type() == "string")
root.doubled = this.nums.map_each(n -> n * 2)
root.pruned = this.nums.map_each(n -> if n == 2 { deleted() } else { n })
"#,
        json!({"tags": ["a", "bb", "ccc"], "nums": [1, 2, 3]}),
    );
    assert_eq!(out.data["upper"], json!(["A", "BB", "CCC"]));
    assert_eq!(out.data["long"], json!(["ccc"]));
    assert_eq!(out.data["any_short"], json!(true));
    assert_eq!(out.data["all_strings"], json!(true));
    assert_eq!(out.data["doubled"], json!([2, 4, 6]));
    assert_eq!(
        out.data["pruned"],
        json!([1, 3]),
        "deleted() drops elements"
    );
}

#[test]
fn lambda_scoping_sees_outer_variables_and_shadows() {
    let out = map(
        r#"
let threshold = 2
let x = "outer"
root.over = this.nums.filter(n -> n > $threshold)
root.shadowed = this.nums.map_each(x -> $x)
root.outer_after = $x
"#,
        json!({"nums": [1, 2, 3, 4]}),
    );
    assert_eq!(out.data["over"], json!([3, 4]));
    assert_eq!(
        out.data["shadowed"],
        json!([1, 2, 3, 4]),
        "lambda param shadows the outer let inside the body"
    );
    assert_eq!(
        out.data["outer_after"], "outer",
        "shadowing does not leak out"
    );
}

#[test]
fn sort_unique_flatten() {
    let out = map(
        r#"
root.sorted = this.nums.sort()
root.names = this.names.sort()
root.uniq = this.dups.unique()
root.flat = this.nested.flatten()
"#,
        json!({
            "nums": [3, 1, 2],
            "names": ["b", "a"],
            "dups": [1, 2, 1, 3, 2],
            "nested": [[1, 2], [3], 4]
        }),
    );
    assert_eq!(out.data["sorted"], json!([1, 2, 3]));
    assert_eq!(out.data["names"], json!(["a", "b"]));
    assert_eq!(out.data["uniq"], json!([1, 2, 3]));
    assert_eq!(out.data["flat"], json!([1, 2, 3, 4]));
}

#[test]
fn lambda_errors() {
    let err = map_err(
        "root.x = this.nums.filter(n -> n + 1)",
        json!({"nums": [1]}),
    );
    assert!(err.contains("must return a bool"), "got: {err}");

    let err = map_err("root.x = this.nums.map_each(1)", json!({"nums": [1]}));
    assert!(err.contains("takes a lambda"), "got: {err}");

    let err = map_err("root.x = (n -> n)", json!({}));
    assert!(
        err.contains("expected )"),
        "a lambda outside a method argument fails to parse; got: {err}"
    );
}

#[test]
fn expression_checks() {
    use super::Expression;
    let msg = Message::new(json!({"kind": "vm", "cpus": 8})).with_meta("stream", "s1");

    let check = Expression::parse(r#"this.kind == "vm" && this.cpus > 4"#).unwrap();
    assert!(check.eval_bool(&msg).unwrap());

    let check = Expression::parse(r#"meta("stream").has_prefix("s")"#).unwrap();
    assert!(check.eval_bool(&msg).unwrap());

    let err = Expression::parse("this.cpus").unwrap().eval_bool(&msg);
    assert!(format!("{:#}", err.unwrap_err()).contains("must evaluate to a bool"));

    assert!(Expression::parse("this.kind == \"vm\" extra").is_err());
}

#[test]
fn regex_methods() {
    let out = map(
        r##"
root.is_idrac = this.host.re_match("^idrac-\\d+$")
root.not_match = this.host.re_match("^ilo-")
root.digits = this.line.re_find_all("\\d+")
root.masked = this.line.re_replace_all("\\d", "#")
root.swapped = this.host.re_replace_all("^(\\w+)-(\\d+)$", "$2-$1")
"##,
        json!({"host": "idrac-042", "line": "rack 12 slot 7"}),
    );
    assert_eq!(out.data["is_idrac"], json!(true));
    assert_eq!(out.data["not_match"], json!(false));
    assert_eq!(out.data["digits"], json!(["12", "7"]));
    assert_eq!(out.data["masked"], "rack ## slot #");
    assert_eq!(out.data["swapped"], "042-idrac", "capture groups work");

    let err = map_err("root.x = \"a\".re_match(\"[\")", json!({}));
    assert!(err.contains("invalid regex"), "got: {err}");
}

#[test]
fn timestamp_methods() {
    let out = map(
        r#"
root.epoch = "1970-01-01T00:00:00Z".ts_unix()
root.known = "2024-01-15T10:30:00Z".ts_unix()
root.offset = "1970-01-01T02:00:00+02:00".ts_unix()
root.fractional = "2024-01-15T10:30:00.123Z".ts_unix()
root.formatted = this.at.ts_rfc3339()
root.roundtrip = this.at.ts_rfc3339().ts_unix()
"#,
        json!({"at": 1_705_314_600}),
    );
    assert_eq!(out.data["epoch"], json!(0));
    assert_eq!(out.data["known"], json!(1_705_314_600));
    assert_eq!(out.data["offset"], json!(0), "offset normalized to UTC");
    assert_eq!(out.data["fractional"], json!(1_705_314_600));
    assert_eq!(out.data["formatted"], "2024-01-15T10:30:00Z");
    assert_eq!(out.data["roundtrip"], json!(1_705_314_600));

    let err = map_err("root.x = \"yesterday\".ts_unix()", json!({}));
    assert!(err.contains("RFC 3339"), "got: {err}");
}
