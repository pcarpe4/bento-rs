//! A minimal core-NATS client, hand-rolled because the protocol is a
//! handful of text commands over TCP: the server greets with `INFO`, the
//! client answers `CONNECT`, then `SUB`/`PUB` flow one way and
//! `MSG`/`PING` the other. Core NATS is fire-and-forget (no acks without
//! JetStream), so delivery guarantees come from the engine (retries,
//! optional durable buffer), not the wire.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use log::warn;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

/// Strips an optional `nats://` scheme.
pub(crate) fn address_of(url: &str) -> &str {
    url.strip_prefix("nats://").unwrap_or(url)
}

fn connect_line(user: &str, pass: &str) -> String {
    let mut connect = serde_json::json!({
        "verbose": false,
        "pedantic": false,
        "name": "bento-rs",
        "lang": "rust",
        "version": env!("CARGO_PKG_VERSION"),
    });
    if !user.is_empty() {
        connect["user"] = serde_json::json!(user);
        connect["pass"] = serde_json::json!(pass);
    }
    format!("CONNECT {connect}\r\n")
}

async fn read_line(reader: &mut BufReader<OwnedReadHalf>) -> Result<String> {
    let mut line = String::new();
    if reader.read_line(&mut line).await? == 0 {
        bail!("nats server closed the connection");
    }
    Ok(line.trim_end().to_string())
}

/// A subscriber connection: single-owner, answers PINGs inline while
/// waiting for messages.
pub(crate) struct Subscriber {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
}

impl Subscriber {
    pub async fn connect(
        url: &str,
        user: &str,
        pass: &str,
        subject: &str,
        queue: &str,
    ) -> Result<Self> {
        let address = address_of(url);
        let stream = TcpStream::connect(address)
            .await
            .with_context(|| format!("failed to connect to nats at {address}"))?;
        let (read_half, mut writer) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        let greeting = read_line(&mut reader).await?;
        if !greeting.starts_with("INFO ") {
            bail!("nats server sent unexpected greeting {greeting:?}");
        }
        writer
            .write_all(connect_line(user, pass).as_bytes())
            .await?;
        let sub = if queue.is_empty() {
            format!("SUB {subject} 1\r\n")
        } else {
            format!("SUB {subject} {queue} 1\r\n")
        };
        writer.write_all(sub.as_bytes()).await?;
        writer.flush().await?;
        Ok(Self { reader, writer })
    }

    /// Waits for the next `MSG`, transparently answering `PING`s.
    pub async fn next_message(&mut self) -> Result<(String, Vec<u8>)> {
        loop {
            let line = read_line(&mut self.reader).await?;
            let mut parts = line.split_whitespace();
            match parts.next() {
                Some("PING") => {
                    self.writer.write_all(b"PONG\r\n").await?;
                    self.writer.flush().await?;
                }
                Some("MSG") => {
                    // MSG <subject> <sid> [reply-to] <#bytes>
                    let args: Vec<&str> = parts.collect();
                    let (subject, size) = match args.as_slice() {
                        [subject, _sid, size] => (subject.to_string(), size),
                        [subject, _sid, _reply, size] => (subject.to_string(), size),
                        _ => bail!("nats sent malformed MSG {line:?}"),
                    };
                    let size: usize = size
                        .parse()
                        .with_context(|| format!("nats sent malformed MSG size in {line:?}"))?;
                    let mut payload = vec![0u8; size + 2]; // payload + CRLF
                    self.reader.read_exact(&mut payload).await?;
                    payload.truncate(size);
                    return Ok((subject, payload));
                }
                Some("-ERR") => bail!("nats server error: {line}"),
                _ => {} // +OK, INFO updates
            }
        }
    }
}

/// A publisher connection: a background task drains the read side (to
/// answer server PINGs and notice errors) while `publish` writes.
pub(crate) struct Publisher {
    writer: Arc<Mutex<OwnedWriteHalf>>,
    alive: Arc<AtomicBool>,
    reader_task: tokio::task::JoinHandle<()>,
}

impl Publisher {
    pub async fn connect(url: &str, user: &str, pass: &str) -> Result<Self> {
        let address = address_of(url);
        let stream = TcpStream::connect(address)
            .await
            .with_context(|| format!("failed to connect to nats at {address}"))?;
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);

        let greeting = read_line(&mut reader).await?;
        if !greeting.starts_with("INFO ") {
            bail!("nats server sent unexpected greeting {greeting:?}");
        }
        write_half
            .write_all(connect_line(user, pass).as_bytes())
            .await?;
        write_half.flush().await?;

        let writer = Arc::new(Mutex::new(write_half));
        let alive = Arc::new(AtomicBool::new(true));
        let reader_task = tokio::spawn(drain(reader, writer.clone(), alive.clone()));
        Ok(Self {
            writer,
            alive,
            reader_task,
        })
    }

    pub fn alive(&self) -> bool {
        self.alive.load(Ordering::Relaxed)
    }

    pub async fn publish(&self, subject: &str, payload: &[u8]) -> Result<()> {
        if !self.alive() {
            bail!("nats connection lost");
        }
        let mut writer = self.writer.lock().await;
        writer
            .write_all(format!("PUB {subject} {}\r\n", payload.len()).as_bytes())
            .await?;
        writer.write_all(payload).await?;
        writer.write_all(b"\r\n").await?;
        writer.flush().await?;
        Ok(())
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.reader_task.abort();
    }
}

/// Answers server PINGs and flags the connection dead on errors or EOF.
async fn drain(
    mut reader: BufReader<OwnedReadHalf>,
    writer: Arc<Mutex<OwnedWriteHalf>>,
    alive: Arc<AtomicBool>,
) {
    loop {
        match read_line(&mut reader).await {
            Ok(line) if line.starts_with("PING") => {
                let mut writer = writer.lock().await;
                if writer.write_all(b"PONG\r\n").await.is_err() || writer.flush().await.is_err() {
                    break;
                }
            }
            Ok(line) if line.starts_with("-ERR") => {
                warn!("nats server error: {line}");
                break;
            }
            Ok(_) => {} // +OK, INFO updates
            Err(_) => break,
        }
    }
    alive.store(false, Ordering::Relaxed);
}
