//! End-to-end tests driving the compiled binary: stream config -> poll once
//! (interval 0s) -> processors -> stdout, parsing the emitted JSON lines.
//! A minimal in-process HTTP server stands in for external systems.

use std::io::Write;
use std::process::Command;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Serves canned JSON responses per path over raw HTTP/1.1 until dropped.
async fn spawn_server(routes: Vec<(&'static str, String)>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let routes = routes.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let mut read = 0;
                while !buf[..read].windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut buf[read..]).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => read += n,
                    }
                }
                let request = String::from_utf8_lossy(&buf[..read]).to_string();
                let path = request.split_whitespace().nth(1).unwrap_or("/").to_string();

                let response = match routes.iter().find(|(p, _)| *p == path) {
                    Some((_, body)) => format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    ),
                    None => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string(),
                };
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

fn write_temp_config(config: &str) -> (String, std::fs::File) {
    static COUNTER: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let unique = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let path = std::env::temp_dir()
        .join(format!(
            "bento-rs-test-{}-{unique}.yaml",
            std::process::id()
        ))
        .to_string_lossy()
        .to_string();
    let mut file = std::fs::File::create(&path).unwrap();
    file.write_all(config.as_bytes()).unwrap();
    (path, file)
}

/// Runs `bento-rs run <config>` and returns emitted stdout JSON lines.
fn run_stream(config: &str) -> Vec<serde_json::Value> {
    let (path, _file) = write_temp_config(config);
    let output = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["run", &path])
        .output()
        .expect("failed to run bento-rs binary");
    let _ = std::fs::remove_file(&path);
    assert!(
        output.status.success(),
        "bento-rs failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).expect("stdout line is not JSON"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn generate_through_processors_to_stdout() {
    let lines = tokio::task::spawn_blocking(|| {
        run_stream(
            r#"
input:
  generate:
    json: {kind: vm, status: {phase: Running}, secret: hunter2}
    count: 2
    interval: 0s
pipeline:
  processors:
    - filter:
        path: status.phase
        equals: Running
    - set:
        path: origin
        value: "${meta:stream}"
    - remove:
        paths: [secret]
    - set_meta:
        key: kind
        value: "${data:kind}"
output:
  stdout: {}
"#,
        )
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 2);
    let msg = &lines[0];
    assert_eq!(msg["data"]["kind"], "vm");
    assert_eq!(msg["data"]["origin"], msg["meta"]["stream"]);
    assert!(msg["data"].get("secret").is_none(), "secret was removed");
    assert_eq!(msg["meta"]["kind"], "vm");
    assert_eq!(msg["meta"]["input_type"], "generate");
}

#[tokio::test(flavor = "multi_thread")]
async fn filter_drops_non_matching_messages() {
    let lines = tokio::task::spawn_blocking(|| {
        run_stream(
            r#"
input:
  generate:
    json: {status: {phase: Stopped}}
    interval: 0s
pipeline:
  processors:
    - filter:
        path: status.phase
        equals: Running
output:
  stdout: {}
"#,
        )
    })
    .await
    .unwrap();
    assert!(lines.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn http_client_input_splits_arrays() {
    let base = spawn_server(vec![(
        "/v1/assets",
        r#"[{"id":"a"},{"id":"b"}]"#.to_string(),
    )])
    .await;

    let lines = tokio::task::spawn_blocking(move || {
        run_stream(&format!(
            r#"
input:
  http_client:
    urls: [{base}/v1/assets]
    interval: 0s
output:
  stdout: {{}}
"#
        ))
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["data"]["id"], "a");
    assert_eq!(lines[0]["meta"]["input_type"], "http_client");
}

#[tokio::test(flavor = "multi_thread")]
async fn redfish_input_expands_collections() {
    let base = spawn_server(vec![
        (
            "/redfish/v1/Systems",
            r#"{"Members":[{"@odata.id":"/redfish/v1/Systems/S1"}]}"#.to_string(),
        ),
        (
            "/redfish/v1/Systems/S1",
            r#"{"@odata.id":"/redfish/v1/Systems/S1","Name":"System","Model":"PowerEdge R750"}"#
                .to_string(),
        ),
    ])
    .await;

    let lines = tokio::task::spawn_blocking(move || {
        run_stream(&format!(
            r#"
input:
  redfish:
    urls: [{base}]
    username: svc
    password: secret
    interval: 0s
pipeline:
  processors:
    - select:
        paths: [Model, Name]
output:
  stdout: {{}}
"#
        ))
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["data"]["Model"], "PowerEdge R750");
    assert!(
        lines[0]["data"].get("@odata.id").is_none(),
        "projected away"
    );
    assert_eq!(lines[0]["meta"]["odata_id"], "/redfish/v1/Systems/S1");
}

#[test]
fn lint_accepts_valid_and_rejects_unknown_component() {
    let (good, _f1) =
        write_temp_config("input:\n  generate:\n    json: {}\noutput:\n  stdout: {}\n");
    let ok = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["lint", &good])
        .output()
        .unwrap();
    let _ = std::fs::remove_file(&good);
    assert!(ok.status.success());

    let (bad, _f2) = write_temp_config("input:\n  kafka:\n    topic: x\noutput:\n  stdout: {}\n");
    let fail = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["lint", &bad])
        .output()
        .unwrap();
    let _ = std::fs::remove_file(&bad);
    assert!(!fail.status.success());
    assert!(String::from_utf8_lossy(&fail.stderr).contains("unknown input"));
}

#[tokio::test(flavor = "multi_thread")]
async fn file_input_reads_json_lines() {
    let data_path = std::env::temp_dir()
        .join(format!("bento-rs-test-data-{}.jsonl", std::process::id()))
        .to_string_lossy()
        .to_string();
    std::fs::write(&data_path, "{\"host\":\"n1\"}\n\nplain text\n").unwrap();

    let config = format!(
        r#"
input:
  file:
    paths: [{data_path}]
    interval: 0s
output:
  stdout: {{}}
"#
    );
    let lines = tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();
    let _ = std::fs::remove_file(&data_path);

    assert_eq!(lines.len(), 2, "empty line skipped");
    assert_eq!(lines[0]["data"]["host"], "n1");
    assert_eq!(lines[1]["data"]["raw"], "plain text");
    assert_eq!(lines[0]["meta"]["input_type"], "file");
    assert!(lines[0]["meta"]["path"]
        .as_str()
        .unwrap()
        .ends_with(".jsonl"));
}

#[tokio::test(flavor = "multi_thread")]
async fn subprocess_input_parses_stdout() {
    let lines = tokio::task::spawn_blocking(|| {
        run_stream(
            r#"
input:
  subprocess:
    name: echo
    args: ['{"host":"n1"}']
    interval: 0s
output:
  stdout: {}
"#,
        )
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["data"]["host"], "n1");
    assert_eq!(lines[0]["meta"]["command"], "echo");
}

#[tokio::test(flavor = "multi_thread")]
async fn split_explodes_array_field() {
    let lines = tokio::task::spawn_blocking(|| {
        run_stream(
            r#"
input:
  generate:
    json: {items: [{id: a}, {id: b}], source: inventory}
    interval: 0s
pipeline:
  processors:
    - set_meta:
        key: source
        value: "${data:source}"
    - split:
        path: items
output:
  stdout: {}
"#,
        )
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["data"]["id"], "a");
    assert_eq!(lines[1]["data"]["id"], "b");
    assert_eq!(lines[0]["meta"]["source"], "inventory", "meta inherited");
}

#[tokio::test(flavor = "multi_thread")]
async fn dedupe_drops_repeated_keys() {
    let lines = tokio::task::spawn_blocking(|| {
        run_stream(
            r#"
input:
  generate:
    json: {serial: SN-1}
    count: 3
    interval: 0s
pipeline:
  processors:
    - dedupe:
        path: serial
output:
  stdout: {}
"#,
        )
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["data"]["serial"], "SN-1");
}

#[tokio::test(flavor = "multi_thread")]
async fn http_processor_enriches_messages() {
    let base = spawn_server(vec![("/racks/n1", r#"{"rack":"r7"}"#.to_string())]).await;

    let lines = tokio::task::spawn_blocking(move || {
        run_stream(&format!(
            r#"
input:
  generate:
    json: {{host: n1}}
    interval: 0s
pipeline:
  processors:
    - http:
        url: "{base}/racks/${{data:host}}"
        verb: GET
        result_path: location
output:
  stdout: {{}}
"#
        ))
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["data"]["host"], "n1", "original data kept");
    assert_eq!(lines[0]["data"]["location"]["rack"], "r7");
}

#[tokio::test(flavor = "multi_thread")]
async fn broker_fans_out_to_file_and_stdout() {
    let out_path = std::env::temp_dir()
        .join(format!("bento-rs-test-out-{}.jsonl", std::process::id()))
        .to_string_lossy()
        .to_string();
    let _ = std::fs::remove_file(&out_path);

    let config = format!(
        r#"
input:
  generate:
    json: {{host: n1}}
    interval: 0s
output:
  broker:
    outputs:
      - stdout: {{}}
      - file:
          path: {out_path}
"#
    );
    let lines = tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();

    assert_eq!(lines.len(), 1, "stdout child got the batch");
    let written = std::fs::read_to_string(&out_path).unwrap();
    let _ = std::fs::remove_file(&out_path);
    let msg: serde_json::Value = serde_json::from_str(written.lines().next().unwrap()).unwrap();
    assert_eq!(msg["data"]["host"], "n1", "file child got the batch");
}

#[tokio::test(flavor = "multi_thread")]
async fn stdin_input_streams_lines_until_eof() {
    let lines = tokio::task::spawn_blocking(|| {
        let (path, _f) = write_temp_config("input:\n  stdin: {}\noutput:\n  stdout: {}\n");
        let mut child = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
            .args(["run", &path])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"{\"host\":\"n1\"}\nplain\n")
            .unwrap(); // dropping stdin closes it -> EOF ends the stream
        let output = child.wait_with_output().unwrap();
        let _ = std::fs::remove_file(&path);
        assert!(output.status.success());
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .collect::<Vec<_>>()
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["data"]["host"], "n1");
    assert_eq!(lines[1]["data"]["raw"], "plain");
    assert_eq!(lines[0]["meta"]["input_type"], "stdin");
}

#[tokio::test(flavor = "multi_thread")]
async fn http_server_input_acks_after_delivery() {
    // Reserve a port, then hand it to the stream's http_server input.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (config_path, _f) = write_temp_config(&format!(
        "input:\n  http_server:\n    address: 127.0.0.1:{port}\noutput:\n  stdout: {{}}\n"
    ));
    let child = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["run", &config_path])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let addr = format!("127.0.0.1:{port}");
    let mut conn = None;
    for _ in 0..100 {
        match tokio::net::TcpStream::connect(&addr).await {
            Ok(c) => {
                conn = Some(c);
                break;
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
        }
    }
    let mut conn = conn.expect("http_server did not start listening");

    let body = r#"[{"host":"n1"},{"host":"n2"}]"#;
    conn.write_all(
        format!(
            "POST /post HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    let mut response = Vec::new();
    conn.read_to_end(&mut response).await.unwrap();
    let response = String::from_utf8_lossy(&response).to_string();
    assert!(response.starts_with("HTTP/1.1 200"), "got: {response}");
    assert!(response.contains(r#"{"received":2}"#), "got: {response}");

    let pid = child.id().to_string();
    let lines = tokio::task::spawn_blocking(move || {
        Command::new("kill").arg(&pid).status().unwrap(); // SIGTERM -> graceful shutdown
        let output = child.wait_with_output().unwrap();
        let _ = std::fs::remove_file(&config_path);
        assert!(output.status.success());
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .collect::<Vec<_>>()
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 2, "the 200 meant both messages were delivered");
    assert_eq!(lines[0]["data"]["host"], "n1");
    assert_eq!(lines[0]["meta"]["input_type"], "http_server");
    assert!(lines[0]["meta"]["remote_addr"]
        .as_str()
        .unwrap()
        .starts_with("127.0.0.1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_endpoint_reports_counters() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (config_path, _f) = write_temp_config(
        "input:\n  generate:\n    json: {a: 1}\n    interval: 10s\noutput:\n  stdout: {}\n",
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args([
            "run",
            &config_path,
            "--metrics",
            &format!("127.0.0.1:{port}"),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    async fn get(addr: &str, path: &str) -> Option<String> {
        let mut conn = tokio::net::TcpStream::connect(addr).await.ok()?;
        conn.write_all(format!("GET {path} HTTP/1.1\r\nHost: t\r\n\r\n").as_bytes())
            .await
            .ok()?;
        let mut response = Vec::new();
        conn.read_to_end(&mut response).await.ok()?;
        Some(String::from_utf8_lossy(&response).to_string())
    }

    let addr = format!("127.0.0.1:{port}");
    let mut scraped = None;
    for _ in 0..100 {
        // The first generate poll runs immediately; wait until its
        // delivery shows up in the scrape.
        if let Some(body) = get(&addr, "/metrics").await {
            if body.contains("bento_output_sent{stream=\"") && body.contains("\"} 1") {
                scraped = Some(body);
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let ping = get(&addr, "/ping").await;

    child.kill().unwrap();
    let _ = child.wait();
    let _ = std::fs::remove_file(&config_path);

    let scraped = scraped.expect("metrics never reported a delivered batch");
    assert!(scraped.starts_with("HTTP/1.1 200"), "got: {scraped}");
    assert!(scraped.contains("# TYPE bento_input_received counter"));
    assert!(scraped.contains("bento_output_batches{stream=\""));
    assert!(ping.unwrap().contains("pong"));
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_api_manages_streams_at_runtime() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let dir = std::env::temp_dir().join(format!("bento-rs-test-api-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let idle_stream =
        "input:\n  generate:\n    json: {a: 1}\n    interval: 10s\noutput:\n  discard: {}\n";
    std::fs::write(dir.join("initial.yaml"), idle_stream).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args([
            "streams",
            dir.to_str().unwrap(),
            "--api",
            &format!("127.0.0.1:{port}"),
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    async fn request(addr: &str, method: &str, path: &str, body: &str) -> Option<String> {
        let mut conn = tokio::net::TcpStream::connect(addr).await.ok()?;
        conn.write_all(
            format!(
                "{method} {path} HTTP/1.1\r\nHost: t\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .ok()?;
        let mut response = Vec::new();
        conn.read_to_end(&mut response).await.ok()?;
        Some(String::from_utf8_lossy(&response).to_string())
    }

    let addr = format!("127.0.0.1:{port}");
    let mut up = false;
    for _ in 0..100 {
        if request(&addr, "GET", "/ping", "")
            .await
            .is_some_and(|r| r.contains("pong"))
        {
            up = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(up, "streams API never started");

    let list = request(&addr, "GET", "/streams", "").await.unwrap();
    assert!(list.contains("\"initial\""), "got: {list}");
    assert!(list.contains("\"active\":true"), "got: {list}");

    let created = request(&addr, "POST", "/streams/added", idle_stream)
        .await
        .unwrap();
    assert!(created.starts_with("HTTP/1.1 200"), "got: {created}");

    let dup = request(&addr, "POST", "/streams/added", idle_stream)
        .await
        .unwrap();
    assert!(dup.starts_with("HTTP/1.1 400"), "got: {dup}");

    let bad = request(
        &addr,
        "POST",
        "/streams/broken",
        "input:\n  kafka: {}\noutput:\n  stdout: {}\n",
    )
    .await
    .unwrap();
    assert!(bad.starts_with("HTTP/1.1 400"), "got: {bad}");
    assert!(bad.contains("unknown input"), "got: {bad}");

    let fetched = request(&addr, "GET", "/streams/added", "").await.unwrap();
    assert!(
        fetched.contains("\"input_type\":\"generate\""),
        "got: {fetched}"
    );
    assert!(fetched.contains("\"config\":"), "got: {fetched}");

    let updated = request(&addr, "PUT", "/streams/added", idle_stream)
        .await
        .unwrap();
    assert!(updated.starts_with("HTTP/1.1 200"), "got: {updated}");

    let deleted = request(&addr, "DELETE", "/streams/added", "")
        .await
        .unwrap();
    assert!(deleted.starts_with("HTTP/1.1 200"), "got: {deleted}");
    let gone = request(&addr, "GET", "/streams/added", "").await.unwrap();
    assert!(gone.starts_with("HTTP/1.1 404"), "got: {gone}");

    child.kill().unwrap();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn mapping_processor_transforms_and_filters() {
    let lines = tokio::task::spawn_blocking(|| {
        run_stream(
            r#"
input:
  generate:
    json: {host: idrac-01, model: poweredge r750, status: {health: OK}, secret: hunter2}
    interval: 0s
pipeline:
  processors:
    - mapping: |
        # drop unhealthy machines entirely
        root = if this.status.health != "OK" { deleted() } else { this }
        root.model = this.model.uppercase()
        root.rack = this.host.split("-").index(1)
        root.secret = deleted()
        root.checked_at = now()
        meta model = this.model
output:
  stdout: {}
"#,
        )
    })
    .await
    .unwrap();

    assert_eq!(lines.len(), 1);
    let msg = &lines[0];
    assert_eq!(msg["data"]["model"], "POWEREDGE R750");
    assert_eq!(msg["data"]["rack"], "01");
    assert_eq!(msg["data"]["host"], "idrac-01", "root = this kept the rest");
    assert!(msg["data"].get("secret").is_none(), "secret deleted");
    assert!(msg["data"]["checked_at"].as_str().unwrap().ends_with('Z'));
    assert_eq!(msg["meta"]["model"], "poweredge r750");
}

#[test]
fn lint_rejects_invalid_mapping() {
    let (bad, _f) = write_temp_config(
        "input:\n  generate:\n    json: {}\npipeline:\n  processors:\n    - mapping: |\n        root.x = 1 +\noutput:\n  stdout: {}\n",
    );
    let fail = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["lint", &bad])
        .output()
        .unwrap();
    let _ = std::fs::remove_file(&bad);
    assert!(!fail.status.success());
    let stderr = String::from_utf8_lossy(&fail.stderr);
    assert!(stderr.contains("invalid mapping"), "got: {stderr}");
    assert!(stderr.contains("line 1"), "got: {stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn switch_output_routes_by_bloblang_check() {
    let vm_path = std::env::temp_dir()
        .join(format!("bento-rs-test-vms-{}.jsonl", std::process::id()))
        .to_string_lossy()
        .to_string();
    let data_path = std::env::temp_dir()
        .join(format!("bento-rs-test-mixed-{}.jsonl", std::process::id()))
        .to_string_lossy()
        .to_string();
    let _ = std::fs::remove_file(&vm_path);
    std::fs::write(
        &data_path,
        "{\"kind\":\"vm\",\"name\":\"a\"}\n{\"kind\":\"host\",\"name\":\"b\"}\n",
    )
    .unwrap();

    let config = format!(
        r#"
input:
  file:
    paths: [{data_path}]
    interval: 0s
output:
  switch:
    cases:
      - check: 'this.kind == "vm"'
        output:
          file:
            path: {vm_path}
      - output:
          stdout: {{}}
"#
    );
    let lines = tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();
    let _ = std::fs::remove_file(&data_path);

    assert_eq!(lines.len(), 1, "catch-all got only the non-vm message");
    assert_eq!(lines[0]["data"]["kind"], "host");

    let vms = std::fs::read_to_string(&vm_path).unwrap();
    let _ = std::fs::remove_file(&vm_path);
    let vm: serde_json::Value = serde_json::from_str(vms.lines().next().unwrap()).unwrap();
    assert_eq!(vm["data"]["kind"], "vm");
    assert_eq!(vms.lines().count(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn buffered_stream_delivers_and_persists_offset() {
    let dir = std::env::temp_dir()
        .join(format!("bento-rs-test-buffer-{}", std::process::id()))
        .to_string_lossy()
        .to_string();
    let _ = std::fs::remove_dir_all(&dir);

    let config = format!(
        r#"
input:
  generate:
    json: {{a: 1}}
    count: 3
    interval: 0s
buffer:
  file:
    directory: {dir}
output:
  stdout: {{}}
"#
    );
    let lines = tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();

    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["data"]["a"], 1);
    assert_eq!(lines[0]["meta"]["input_type"], "generate");
    let offset = std::fs::read_to_string(format!("{dir}/offset.json")).unwrap();
    assert!(offset.contains("\"segment\""), "got: {offset}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn cache_add_drops_duplicates_with_named_resource() {
    let data_path = std::env::temp_dir()
        .join(format!(
            "bento-rs-test-cachedata-{}.jsonl",
            std::process::id()
        ))
        .to_string_lossy()
        .to_string();
    std::fs::write(
        &data_path,
        "{\"serial\":\"SN-1\"}\n{\"serial\":\"SN-2\"}\n{\"serial\":\"SN-1\"}\n",
    )
    .unwrap();
    let config = format!(
        r#"
cache_resources:
  - label: seen
    memory:
      default_ttl: 5m
input:
  file:
    paths: [{data_path}]
    interval: 0s
pipeline:
  processors:
    - cache:
        resource: seen
        operator: add
        key: "${{data:serial}}"
output:
  stdout: {{}}
"#
    );
    let lines = tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();
    let _ = std::fs::remove_file(&data_path);

    assert_eq!(lines.len(), 2, "duplicate SN-1 dropped by cache add");
    assert_eq!(lines[0]["data"]["serial"], "SN-1");
    assert_eq!(lines[1]["data"]["serial"], "SN-2");
}

#[test]
fn lint_rejects_unknown_resource_label() {
    let (bad, _f) = write_temp_config(
        "input:\n  generate:\n    json: {}\npipeline:\n  processors:\n    - cache:\n        resource: nope\n        operator: get\n        key: k\noutput:\n  stdout: {}\n",
    );
    let fail = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["lint", &bad])
        .output()
        .unwrap();
    let _ = std::fs::remove_file(&bad);
    assert!(!fail.status.success());
    let stderr = String::from_utf8_lossy(&fail.stderr);
    assert!(stderr.contains("unknown cache resource"), "got: {stderr}");
}

/// A mock core-NATS server: greets with INFO, replays `to_send` as MSGs
/// when the client subscribes, records PUBs, answers PING.
async fn spawn_nats_server(
    to_send: Vec<(&'static str, String)>,
    pubs: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let to_send = to_send.clone();
            let pubs = pubs.clone();
            tokio::spawn(async move {
                use tokio::io::{AsyncBufReadExt, BufReader};
                let (read_half, mut write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                write_half
                    .write_all(b"INFO {\"server_id\":\"mock\"}\r\n")
                    .await
                    .ok();
                let mut line = String::new();
                loop {
                    line.clear();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let parts: Vec<&str> = line.split_whitespace().collect();
                    match parts.first().copied() {
                        Some("SUB") => {
                            for (subject, payload) in &to_send {
                                let msg =
                                    format!("MSG {subject} 1 {}\r\n{payload}\r\n", payload.len());
                                write_half.write_all(msg.as_bytes()).await.ok();
                            }
                        }
                        Some("PUB") => {
                            let subject = parts.get(1).unwrap_or(&"").to_string();
                            let size: usize = parts.last().unwrap_or(&"0").parse().unwrap_or(0);
                            let mut payload = vec![0u8; size + 2];
                            reader.read_exact(&mut payload).await.ok();
                            payload.truncate(size);
                            pubs.lock()
                                .unwrap()
                                .push((subject, String::from_utf8_lossy(&payload).to_string()));
                        }
                        Some("PING") => {
                            write_half.write_all(b"PONG\r\n").await.ok();
                        }
                        _ => {} // CONNECT etc.
                    }
                }
            });
        }
    });
    format!("nats://{addr}")
}

#[tokio::test(flavor = "multi_thread")]
async fn nats_output_publishes_batch() {
    let pubs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let url = spawn_nats_server(Vec::new(), pubs.clone()).await;

    let config = format!(
        r#"
input:
  generate:
    json: {{host: n1}}
    count: 2
    interval: 0s
output:
  nats:
    url: {url}
    subject: "telemetry.${{data:host}}"
"#
    );
    tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();

    let pubs = pubs.lock().unwrap();
    assert_eq!(pubs.len(), 2);
    assert_eq!(pubs[0].0, "telemetry.n1", "subject interpolated");
    let payload: serde_json::Value = serde_json::from_str(&pubs[0].1).unwrap();
    assert_eq!(payload["host"], "n1");
}

#[tokio::test(flavor = "multi_thread")]
async fn nats_input_receives_subscribed_messages() {
    let url = spawn_nats_server(
        vec![
            ("sensors.a", r#"{"temp":21}"#.to_string()),
            ("sensors.b", "plain".to_string()),
        ],
        std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
    )
    .await;

    let (config_path, _f) = write_temp_config(&format!(
        "input:\n  nats:\n    url: {url}\n    subject: \"sensors.>\"\noutput:\n  stdout: {{}}\n"
    ));
    let mut child = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["run", &config_path])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    // Read exactly two delivered lines, then stop the stream.
    let stdout = child.stdout.take().unwrap();
    let lines = tokio::task::spawn_blocking(move || {
        use std::io::BufRead;
        std::io::BufReader::new(stdout)
            .lines()
            .take(2)
            .map(|l| serde_json::from_str::<serde_json::Value>(&l.unwrap()).unwrap())
            .collect::<Vec<_>>()
    })
    .await
    .unwrap();
    child.kill().unwrap();
    let _ = child.wait();
    let _ = std::fs::remove_file(&config_path);

    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["data"]["temp"], 21);
    assert_eq!(lines[0]["meta"]["subject"], "sensors.a");
    assert_eq!(lines[0]["meta"]["input_type"], "nats");
    assert_eq!(lines[1]["data"]["raw"], "plain");
}

/// Minimal MQTT 3.1.1 packet framing for the mock broker.
mod mqtt_wire {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    pub fn encode(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut packet = vec![first];
        let mut remaining = payload.len();
        loop {
            let mut byte = (remaining % 128) as u8;
            remaining /= 128;
            if remaining > 0 {
                byte |= 0x80;
            }
            packet.push(byte);
            if remaining == 0 {
                break;
            }
        }
        packet.extend_from_slice(payload);
        packet
    }

    pub async fn read_packet(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let first = stream.read_u8().await.ok()?;
        let mut remaining = 0usize;
        let mut shift = 0;
        loop {
            let byte = stream.read_u8().await.ok()?;
            remaining |= ((byte & 0x7f) as usize) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        let mut payload = vec![0u8; remaining];
        stream.read_exact(&mut payload).await.ok()?;
        Some((first, payload))
    }

    /// PUBLISH to the client: QoS 1, packet id 1.
    pub fn publish_qos1(topic: &str, payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        body.extend_from_slice(topic.as_bytes());
        body.extend_from_slice(&1u16.to_be_bytes()); // packet id
        body.extend_from_slice(payload);
        encode(0x32, &body)
    }

    pub async fn write(stream: &mut TcpStream, packet: &[u8]) {
        let _ = stream.write_all(packet).await;
        let _ = stream.flush().await;
    }
}

/// A mock MQTT 3.1.1 broker: answers CONNECT/SUBSCRIBE/PING, records
/// client PUBLISHes (PUBACKing QoS 1), sends `to_send` after SUBSCRIBE,
/// and flags received PUBACKs.
async fn spawn_mqtt_broker(
    to_send: Vec<(&'static str, String)>,
    published: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    puback_seen: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let to_send = to_send.clone();
            let published = published.clone();
            let puback_seen = puback_seen.clone();
            tokio::spawn(async move {
                while let Some((first, payload)) = mqtt_wire::read_packet(&mut stream).await {
                    match first >> 4 {
                        1 => {
                            // CONNECT -> CONNACK (accepted)
                            mqtt_wire::write(&mut stream, &mqtt_wire::encode(0x20, &[0, 0])).await;
                        }
                        8 => {
                            // SUBSCRIBE -> SUBACK (grant QoS 1), then replay
                            let pkid = [payload[0], payload[1]];
                            mqtt_wire::write(
                                &mut stream,
                                &mqtt_wire::encode(0x90, &[pkid[0], pkid[1], 1]),
                            )
                            .await;
                            for (topic, body) in &to_send {
                                mqtt_wire::write(
                                    &mut stream,
                                    &mqtt_wire::publish_qos1(topic, body.as_bytes()),
                                )
                                .await;
                            }
                        }
                        3 => {
                            // PUBLISH from the client
                            let qos = (first >> 1) & 0x03;
                            let topic_len = u16::from_be_bytes([payload[0], payload[1]]) as usize;
                            let topic =
                                String::from_utf8_lossy(&payload[2..2 + topic_len]).to_string();
                            let mut rest = &payload[2 + topic_len..];
                            if qos > 0 {
                                let pkid = [rest[0], rest[1]];
                                rest = &rest[2..];
                                mqtt_wire::write(
                                    &mut stream,
                                    &mqtt_wire::encode(0x40, &[pkid[0], pkid[1]]),
                                )
                                .await;
                            }
                            published
                                .lock()
                                .unwrap()
                                .push((topic, String::from_utf8_lossy(rest).to_string()));
                        }
                        4 => {
                            // PUBACK from the client (manual ack arrived)
                            puback_seen.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        12 => {
                            // PINGREQ -> PINGRESP
                            mqtt_wire::write(&mut stream, &mqtt_wire::encode(0xD0, &[])).await;
                        }
                        14 => return, // DISCONNECT
                        _ => {}
                    }
                }
            });
        }
    });
    format!("tcp://{addr}")
}

#[tokio::test(flavor = "multi_thread")]
async fn mqtt_output_waits_for_broker_puback() {
    let published = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let url = spawn_mqtt_broker(
        Vec::new(),
        published.clone(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await;

    let config = format!(
        r#"
input:
  generate:
    json: {{host: n1, temp: 21}}
    interval: 0s
output:
  mqtt:
    url: {url}
    topic: "telemetry/${{data:host}}"
    qos: 1
"#
    );
    tokio::task::spawn_blocking(move || run_stream(&config))
        .await
        .unwrap();

    // write() waited for the PUBACK, so by exit the broker must have it.
    let published = published.lock().unwrap();
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, "telemetry/n1", "topic interpolated");
    let body: serde_json::Value = serde_json::from_str(&published[0].1).unwrap();
    assert_eq!(body["temp"], 21);
}

#[tokio::test(flavor = "multi_thread")]
async fn mqtt_input_acks_after_delivery() {
    let puback_seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let url = spawn_mqtt_broker(
        vec![("sensors/rack1", r#"{"temp":19}"#.to_string())],
        std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        puback_seen.clone(),
    )
    .await;

    let (config_path, _f) = write_temp_config(&format!(
        "input:\n  mqtt:\n    url: {url}\n    topics: [\"sensors/#\"]\n    qos: 1\noutput:\n  stdout: {{}}\n"
    ));
    let mut child = Command::new(env!("CARGO_BIN_EXE_bento-rs"))
        .args(["run", &config_path])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    let stdout = child.stdout.take().unwrap();
    let line = tokio::task::spawn_blocking(move || {
        use std::io::BufRead;
        let mut line = String::new();
        std::io::BufReader::new(stdout)
            .read_line(&mut line)
            .unwrap();
        serde_json::from_str::<serde_json::Value>(&line).unwrap()
    })
    .await
    .unwrap();

    // The manual PUBACK follows delivery; give it a moment to arrive.
    let mut acked = false;
    for _ in 0..100 {
        if puback_seen.load(std::sync::atomic::Ordering::SeqCst) {
            acked = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    child.kill().unwrap();
    let _ = child.wait();
    let _ = std::fs::remove_file(&config_path);

    assert_eq!(line["data"]["temp"], 19);
    assert_eq!(line["meta"]["topic"], "sensors/rack1");
    assert_eq!(line["meta"]["input_type"], "mqtt");
    assert!(
        acked,
        "PUBACK should arrive after the message was delivered"
    );
}
