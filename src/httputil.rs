//! A dependency-free HTTP/1.1 request reader and response builder, shared
//! by the `http_server` input, the metrics endpoint and the streams API.

use anyhow::{bail, Result};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

/// Reads an HTTP/1.1 request: the header block, then a body of exactly
/// Content-Length bytes (capped at 4 MiB). Returns (method, path, body).
pub(crate) async fn read_request(conn: &mut TcpStream) -> Result<(String, String, Vec<u8>)> {
    const MAX_REQUEST: usize = 4 << 20;
    let mut buf = Vec::with_capacity(8192);
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        if buf.len() > MAX_REQUEST {
            bail!("request headers too large");
        }
        let mut chunk = [0u8; 8192];
        match conn.read(&mut chunk).await? {
            0 => bail!("connection closed mid-request"),
            n => buf.extend_from_slice(&chunk[..n]),
        }
    };

    let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut request_line = headers
        .lines()
        .next()
        .unwrap_or_default()
        .split_whitespace();
    let method = request_line.next().unwrap_or_default().to_string();
    let req_path = request_line.next().unwrap_or_default().to_string();

    let content_length: usize = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse().ok())?
        })
        .unwrap_or(0);
    if content_length > MAX_REQUEST {
        bail!("request body too large");
    }

    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        let mut chunk = [0u8; 8192];
        match conn.read(&mut chunk).await? {
            0 => bail!("connection closed mid-body"),
            n => body.extend_from_slice(&chunk[..n]),
        }
    }
    body.truncate(content_length);
    Ok((method, req_path, body))
}

pub(crate) fn response(code: u16, reason: &str, body: &str) -> String {
    response_with(code, reason, "application/json", body)
}

pub(crate) fn response_with(code: u16, reason: &str, content_type: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}
