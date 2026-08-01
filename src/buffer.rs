//! Durable on-disk buffering between input and output: a segmented
//! write-ahead log of JSON lines. The input side appends and fsyncs, then
//! acknowledges upstream; the output side reads batches, delivers them,
//! and commits its position (atomically persisted). A crash between
//! delivery and commit replays the batch — at-least-once, now across
//! process restarts.
//!
//! Layout under `directory`: numbered segments (`00000001.log`, ...) plus
//! `offset.json` recording the committed read position. Fully-consumed
//! segments are deleted on commit; a partial trailing line from a crash
//! mid-append is truncated away on open.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};
use log::warn;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::message::Message;

fn default_segment_bytes() -> u64 {
    16 * 1024 * 1024
}

#[derive(Deserialize)]
pub struct FileBufferConf {
    pub directory: String,
    #[serde(default = "default_segment_bytes")]
    pub segment_bytes: u64,
}

/// A read position: byte offset within a numbered segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pos {
    pub segment: u64,
    pub offset: u64,
}

pub struct FileBuffer {
    dir: PathBuf,
    segment_bytes: u64,
    state: Mutex<State>,
    /// Signalled on append so the drain side can wake up.
    pub notify: Notify,
}

struct State {
    write_segment: u64,
    write_file: File,
    write_len: u64,
    committed: Pos,
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:08}.log"))
}

fn offset_path(dir: &Path) -> PathBuf {
    dir.join("offset.json")
}

/// Truncates a trailing line without a newline (a crash mid-append).
fn repair_partial_line(path: &Path) -> Result<()> {
    let Ok(contents) = fs::read(path) else {
        return Ok(()); // no file yet
    };
    if contents.is_empty() || contents.ends_with(b"\n") {
        return Ok(());
    }
    let keep = contents
        .iter()
        .rposition(|&b| b == b'\n')
        .map(|i| i + 1)
        .unwrap_or(0);
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(keep as u64)?;
    file.sync_data()?;
    warn!(
        "buffer segment {} had a partial trailing record; truncated {} bytes",
        path.display(),
        contents.len() - keep
    );
    Ok(())
}

impl FileBuffer {
    pub fn open(conf: &FileBufferConf) -> Result<Self> {
        if conf.directory.is_empty() {
            bail!("buffer config field \"directory\" is required");
        }
        if conf.segment_bytes == 0 {
            bail!("buffer segment_bytes must be greater than zero");
        }
        let dir = PathBuf::from(&conf.directory);
        fs::create_dir_all(&dir)
            .with_context(|| format!("failed to create buffer directory {}", dir.display()))?;

        let mut segments: Vec<u64> = fs::read_dir(&dir)?
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().to_string();
                name.strip_suffix(".log")?.parse::<u64>().ok()
            })
            .collect();
        segments.sort_unstable();

        let write_segment = segments.last().copied().unwrap_or(1);
        let first_segment = segments.first().copied().unwrap_or(1);
        let path = segment_path(&dir, write_segment);
        repair_partial_line(&path)?;
        let write_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("failed to open buffer segment {}", path.display()))?;
        let write_len = write_file.metadata()?.len();

        let mut committed: Pos = fs::read(offset_path(&dir))
            .ok()
            .and_then(|raw| serde_json::from_slice(&raw).ok())
            .unwrap_or(Pos {
                segment: first_segment,
                offset: 0,
            });
        // Clamp a stale offset into the existing segment range.
        if committed.segment < first_segment {
            committed = Pos {
                segment: first_segment,
                offset: 0,
            };
        }
        if committed.segment > write_segment
            || (committed.segment == write_segment && committed.offset > write_len)
        {
            committed = Pos {
                segment: write_segment,
                offset: write_len,
            };
        }

        Ok(Self {
            dir,
            segment_bytes: conf.segment_bytes,
            state: Mutex::new(State {
                write_segment,
                write_file,
                write_len,
                committed,
            }),
            notify: Notify::new(),
        })
    }

    /// Appends a batch as JSON lines and fsyncs before returning, so a
    /// successful append is durable and safe to acknowledge upstream.
    pub fn append(&self, batch: &[Message]) -> Result<()> {
        let mut encoded = Vec::new();
        for msg in batch {
            serde_json::to_writer(&mut encoded, msg)?;
            encoded.push(b'\n');
        }

        let mut state = self.state.lock().expect("buffer lock poisoned");
        if state.write_len >= self.segment_bytes {
            let next = state.write_segment + 1;
            let path = segment_path(&self.dir, next);
            state.write_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .with_context(|| format!("failed to open buffer segment {}", path.display()))?;
            state.write_segment = next;
            state.write_len = 0;
        }
        state
            .write_file
            .write_all(&encoded)
            .context("buffer write")?;
        state.write_file.sync_data().context("buffer fsync")?;
        state.write_len += encoded.len() as u64;
        drop(state);
        self.notify.notify_one();
        Ok(())
    }

    /// Reads up to `limit` messages starting at `pos`, returning them and
    /// the position just past them. An empty result means caught up.
    pub fn read_batch(&self, mut pos: Pos, limit: usize) -> Result<(Vec<Message>, Pos)> {
        let (write_segment, write_len) = {
            let state = self.state.lock().expect("buffer lock poisoned");
            (state.write_segment, state.write_len)
        };

        let mut out = Vec::new();
        while out.len() < limit {
            let path = segment_path(&self.dir, pos.segment);
            let file = match File::open(&path) {
                Ok(file) => file,
                Err(_) if pos.segment < write_segment => {
                    pos = Pos {
                        segment: pos.segment + 1,
                        offset: 0,
                    };
                    continue;
                }
                Err(_) => break,
            };
            // Only trust the fsync'd length on the active segment; the
            // snapshot was taken under the writer lock so it covers whole
            // lines only.
            let end = if pos.segment == write_segment {
                write_len
            } else {
                file.metadata()?.len()
            };
            if pos.offset >= end {
                if pos.segment >= write_segment {
                    break; // caught up
                }
                pos = Pos {
                    segment: pos.segment + 1,
                    offset: 0,
                };
                continue;
            }

            let mut reader = BufReader::new(file);
            reader.seek(SeekFrom::Start(pos.offset))?;
            let mut line = String::new();
            while out.len() < limit && pos.offset < end {
                line.clear();
                let n = reader.read_line(&mut line)?;
                if n == 0 || !line.ends_with('\n') {
                    break;
                }
                pos.offset += n as u64;
                match serde_json::from_str::<Message>(line.trim_end()) {
                    Ok(msg) => out.push(msg),
                    Err(err) => warn!(
                        "buffer segment {} has a corrupt record (skipped): {err}",
                        path.display()
                    ),
                }
            }
            if out.len() >= limit || pos.offset < end {
                break;
            }
        }
        Ok((out, pos))
    }

    /// Persists the committed read position (atomic tmp+rename) and
    /// deletes segments that are now fully consumed.
    pub fn commit(&self, pos: Pos) -> Result<()> {
        let tmp = self.dir.join("offset.json.tmp");
        fs::write(&tmp, serde_json::to_vec(&pos)?)?;
        fs::rename(&tmp, offset_path(&self.dir))?;

        let first_deletable = {
            let mut state = self.state.lock().expect("buffer lock poisoned");
            state.committed = pos;
            pos.segment
        };
        if let Ok(entries) = fs::read_dir(&self.dir) {
            for entry in entries.filter_map(|e| e.ok()) {
                let name = entry.file_name().to_string_lossy().to_string();
                if let Some(id) = name
                    .strip_suffix(".log")
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    if id < first_deletable {
                        let _ = fs::remove_file(entry.path());
                    }
                }
            }
        }
        Ok(())
    }

    pub fn committed(&self) -> Pos {
        self.state.lock().expect("buffer lock poisoned").committed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_conf(tag: &str, segment_bytes: u64) -> FileBufferConf {
        let dir =
            std::env::temp_dir().join(format!("bento-rs-buffer-test-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        FileBufferConf {
            directory: dir.to_string_lossy().to_string(),
            segment_bytes,
        }
    }

    fn msg(i: i64) -> Message {
        Message::new(serde_json::json!({ "i": i }))
    }

    #[test]
    fn roundtrip_and_resume_from_committed_offset() {
        let conf = temp_conf("roundtrip", 1 << 20);
        {
            let buffer = FileBuffer::open(&conf).unwrap();
            buffer.append(&[msg(1), msg(2)]).unwrap();
            buffer.append(&[msg(3)]).unwrap();

            let (batch, pos) = buffer.read_batch(buffer.committed(), 2).unwrap();
            assert_eq!(batch.len(), 2);
            assert_eq!(batch[0].data["i"], 1);
            buffer.commit(pos).unwrap();
        }
        // Reopen: the committed position survives, only message 3 is left.
        let buffer = FileBuffer::open(&conf).unwrap();
        let (batch, pos) = buffer.read_batch(buffer.committed(), 10).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].data["i"], 3);
        let (empty, _) = buffer.read_batch(pos, 10).unwrap();
        assert!(empty.is_empty(), "caught up");
        let _ = fs::remove_dir_all(&conf.directory);
    }

    #[test]
    fn rotates_segments_and_deletes_consumed_ones() {
        // Tiny segments force a rotation on every append.
        let conf = temp_conf("rotate", 8);
        let buffer = FileBuffer::open(&conf).unwrap();
        for i in 0..5 {
            buffer.append(&[msg(i)]).unwrap();
        }
        let segments = |dir: &str| {
            fs::read_dir(dir)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().ends_with(".log"))
                .count()
        };
        assert!(segments(&conf.directory) > 1, "rotation happened");

        // Read everything across the segment boundaries in small batches.
        let mut pos = buffer.committed();
        let mut seen = Vec::new();
        loop {
            let (batch, next) = buffer.read_batch(pos, 2).unwrap();
            if batch.is_empty() {
                break;
            }
            seen.extend(batch.into_iter().map(|m| m.data["i"].as_i64().unwrap()));
            buffer.commit(next).unwrap();
            pos = next;
        }
        assert_eq!(seen, vec![0, 1, 2, 3, 4]);
        assert_eq!(segments(&conf.directory), 1, "consumed segments deleted");
        let _ = fs::remove_dir_all(&conf.directory);
    }

    #[test]
    fn repairs_partial_trailing_record() {
        let conf = temp_conf("repair", 1 << 20);
        {
            let buffer = FileBuffer::open(&conf).unwrap();
            buffer.append(&[msg(1)]).unwrap();
        }
        // Simulate a crash mid-append: garbage without a newline.
        let segment = segment_path(Path::new(&conf.directory), 1);
        let mut file = OpenOptions::new().append(true).open(&segment).unwrap();
        file.write_all(b"{\"data\":{\"i\":2},\"me").unwrap();
        drop(file);

        let buffer = FileBuffer::open(&conf).unwrap();
        let (batch, pos) = buffer.read_batch(buffer.committed(), 10).unwrap();
        assert_eq!(batch.len(), 1, "partial record truncated");
        assert_eq!(batch[0].data["i"], 1);

        // Appends after repair land cleanly.
        buffer.append(&[msg(3)]).unwrap();
        let (batch, _) = buffer.read_batch(pos, 10).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].data["i"], 3);
        let _ = fs::remove_dir_all(&conf.directory);
    }
}
