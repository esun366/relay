//! Durable partition log backed by a file.
//!
//! On-disk format, repeated: `u32` big-endian payload length, then the JSON
//! encoding of a [`StoredRecord`]. The offset of each record is written into
//! the record itself, so recovery never has to guess.
//!
//! An in-memory index maps `offset -> byte position`, rebuilt by scanning the
//! file at startup. That scan is also the crash-recovery path: a torn write at
//! the tail (process killed mid-append) is detected and truncated away, so the
//! log always opens at a record boundary.
//!
//! Extension point: this is one file per partition. Rolling to multiple
//! segments gives you retention and compaction - `log_start_offset` is already
//! part of the trait so callers will not need to change.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use relay_protocol::{Offset, Record, StoredRecord};

use crate::log::{LogError, PartitionLog, Result};

const LOG_FILE: &str = "partition.log";
const CHECKPOINT_FILE: &str = "high-watermark";

#[derive(Debug)]
pub struct SegmentLog {
    log_path: PathBuf,
    checkpoint_path: PathBuf,
    inner: Mutex<Inner>,
    high_watermark: AtomicU64,
    /// fsync every append. Off trades the durability guarantee for throughput;
    /// with it on, a response to `Acks::Leader` means the bytes are on disk.
    sync_on_append: bool,
}

#[derive(Debug)]
struct Inner {
    file: File,
    /// `index[i]` is the byte position of the record at `start_offset + i`.
    index: Vec<u64>,
    end_bytes: u64,
    start_offset: Offset,
}

impl SegmentLog {
    /// Opens (creating if needed) the log stored under `dir`, recovering any
    /// existing records.
    pub fn open(dir: impl AsRef<Path>, sync_on_append: bool) -> Result<Self> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let log_path = dir.join(LOG_FILE);
        let checkpoint_path = dir.join(CHECKPOINT_FILE);

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&log_path)?;

        let (index, end_bytes) = Self::recover(&mut file, &log_path)?;

        let log_end = index.len() as Offset;
        let checkpoint = std::fs::read_to_string(&checkpoint_path)
            .ok()
            .and_then(|s| s.trim().parse::<Offset>().ok())
            .unwrap_or(0);

        Ok(Self {
            log_path,
            checkpoint_path,
            inner: Mutex::new(Inner {
                file,
                index,
                end_bytes,
                start_offset: 0,
            }),
            // Never trust a checkpoint that claims more than the log holds -
            // the checkpoint is written separately and may be ahead after a
            // crash.
            high_watermark: AtomicU64::new(checkpoint.min(log_end)),
            sync_on_append,
        })
    }

    /// Scans the file, building the offset index and discarding a torn tail.
    fn recover(file: &mut File, path: &Path) -> Result<(Vec<u64>, u64)> {
        let total = file.metadata()?.len();
        file.seek(SeekFrom::Start(0))?;

        let mut index = Vec::new();
        let mut position = 0u64;
        let mut header = [0u8; 4];

        while position < total {
            if total - position < 4 {
                break; // torn length prefix
            }
            file.seek(SeekFrom::Start(position))?;
            file.read_exact(&mut header)?;
            let len = u32::from_be_bytes(header) as u64;

            if total - position - 4 < len {
                break; // torn payload
            }

            let mut payload = vec![0u8; len as usize];
            file.read_exact(&mut payload)?;
            let stored: StoredRecord = serde_json::from_slice(&payload).map_err(|e| {
                LogError::Corrupt {
                    position,
                    detail: e.to_string(),
                }
            })?;

            let expected = index.len() as Offset;
            if stored.offset != expected {
                return Err(LogError::Corrupt {
                    position,
                    detail: format!("expected offset {expected}, found {}", stored.offset),
                });
            }

            index.push(position);
            position += 4 + len;
        }

        if position < total {
            tracing::warn!(
                path = %path.display(),
                discarded_bytes = total - position,
                "truncating partial trailing write recovered from an unclean shutdown"
            );
            file.set_len(position)?;
            file.sync_all()?;
        }

        Ok((index, position))
    }

    fn write_checkpoint(&self, offset: Offset) {
        // Best effort: losing the checkpoint only costs us a conservative
        // watermark on the next start, never data.
        let _ = std::fs::write(&self.checkpoint_path, offset.to_string());
    }
}

impl Inner {
    fn write_all(&mut self, stored: &[StoredRecord]) -> Result<()> {
        self.file.seek(SeekFrom::Start(self.end_bytes))?;
        let mut buffer = Vec::new();
        let mut positions = Vec::with_capacity(stored.len());
        let mut position = self.end_bytes;

        for record in stored {
            let payload = serde_json::to_vec(record).map_err(|e| LogError::Corrupt {
                position,
                detail: e.to_string(),
            })?;
            buffer.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&payload);
            positions.push(position);
            position += 4 + payload.len() as u64;
        }

        // One write syscall for the whole batch - this is the throughput win
        // that batching buys.
        self.file.write_all(&buffer)?;
        self.index.extend(positions);
        self.end_bytes = position;
        Ok(())
    }

    fn read_from(&mut self, offset: Offset, max_records: usize) -> Result<Vec<StoredRecord>> {
        let end = self.start_offset + self.index.len() as Offset;
        if offset > end || offset < self.start_offset {
            return Err(LogError::OffsetOutOfRange {
                requested: offset,
                start: self.start_offset,
                end,
            });
        }
        if offset == end || max_records == 0 {
            return Ok(Vec::new());
        }

        let first = (offset - self.start_offset) as usize;
        let count = max_records.min(self.index.len() - first);
        let start_byte = self.index[first];
        let stop_byte = if first + count < self.index.len() {
            self.index[first + count]
        } else {
            self.end_bytes
        };

        self.file.seek(SeekFrom::Start(start_byte))?;
        let mut buffer = vec![0u8; (stop_byte - start_byte) as usize];
        self.file.read_exact(&mut buffer)?;

        let mut out = Vec::with_capacity(count);
        let mut cursor = 0usize;
        for _ in 0..count {
            let len = u32::from_be_bytes(
                buffer[cursor..cursor + 4]
                    .try_into()
                    .expect("slice is exactly 4 bytes"),
            ) as usize;
            cursor += 4;
            let stored: StoredRecord =
                serde_json::from_slice(&buffer[cursor..cursor + len]).map_err(|e| {
                    LogError::Corrupt {
                        position: start_byte + cursor as u64,
                        detail: e.to_string(),
                    }
                })?;
            cursor += len;
            out.push(stored);
        }
        Ok(out)
    }
}

impl PartitionLog for SegmentLog {
    fn append(&self, records: &[Record]) -> Result<(Offset, Offset)> {
        let mut inner = self.inner.lock().expect("log mutex poisoned");
        let base = inner.start_offset + inner.index.len() as Offset;
        let stored: Vec<StoredRecord> = records
            .iter()
            .enumerate()
            .map(|(i, record)| StoredRecord {
                offset: base + i as Offset,
                record: record.clone(),
            })
            .collect();

        inner.write_all(&stored)?;
        if self.sync_on_append {
            inner.file.sync_data()?;
        }
        Ok((base, base + records.len() as Offset - 1))
    }

    fn append_at(&self, base_offset: Offset, records: &[StoredRecord]) -> Result<()> {
        let mut inner = self.inner.lock().expect("log mutex poisoned");
        let expected = inner.start_offset + inner.index.len() as Offset;
        if base_offset != expected {
            return Err(LogError::OffsetMismatch {
                expected,
                actual: base_offset,
            });
        }
        inner.write_all(records)?;
        if self.sync_on_append {
            inner.file.sync_data()?;
        }
        Ok(())
    }

    fn read(&self, offset: Offset, max_records: usize) -> Result<Vec<StoredRecord>> {
        let mut inner = self.inner.lock().expect("log mutex poisoned");
        inner.read_from(offset, max_records)
    }

    fn log_end_offset(&self) -> Offset {
        let inner = self.inner.lock().expect("log mutex poisoned");
        inner.start_offset + inner.index.len() as Offset
    }

    fn log_start_offset(&self) -> Offset {
        self.inner.lock().expect("log mutex poisoned").start_offset
    }

    fn high_watermark(&self) -> Offset {
        self.high_watermark.load(Ordering::Acquire)
    }

    fn set_high_watermark(&self, offset: Offset) {
        let previous = self.high_watermark.fetch_max(offset, Ordering::AcqRel);
        if offset > previous {
            self.write_checkpoint(offset);
        }
    }

    fn truncate_to(&self, offset: Offset) -> Result<()> {
        let mut inner = self.inner.lock().expect("log mutex poisoned");
        let first = match offset.checked_sub(inner.start_offset) {
            Some(n) if (n as usize) < inner.index.len() => n as usize,
            _ => return Ok(()), // nothing at or after `offset`
        };
        let byte = inner.index[first];
        inner.file.set_len(byte)?;
        inner.file.sync_all()?;
        inner.index.truncate(first);
        inner.end_bytes = byte;
        drop(inner);

        let clamped = self.high_watermark.fetch_min(offset, Ordering::AcqRel).min(offset);
        self.write_checkpoint(clamped);
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        let inner = self.inner.lock().expect("log mutex poisoned");
        inner.file.sync_all()?;
        Ok(())
    }
}

impl SegmentLog {
    pub fn path(&self) -> &Path {
        &self.log_path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records(n: usize) -> Vec<Record> {
        (0..n).map(|i| Record::new(format!("order-{i}"))).collect()
    }

    #[test]
    fn survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let log = SegmentLog::open(dir.path(), true).unwrap();
            log.append(&records(4)).unwrap();
            log.set_high_watermark(4);
        }
        let log = SegmentLog::open(dir.path(), true).unwrap();
        assert_eq!(log.log_end_offset(), 4);
        assert_eq!(log.high_watermark(), 4);
        let read = log.read(0, 10).unwrap();
        assert_eq!(read.len(), 4);
        assert_eq!(read[3].record.value, b"order-3");
    }

    #[test]
    fn appends_continue_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let log = SegmentLog::open(dir.path(), true).unwrap();
            log.append(&records(2)).unwrap();
        }
        let log = SegmentLog::open(dir.path(), true).unwrap();
        assert_eq!(log.append(&records(1)).unwrap(), (2, 2));
    }

    #[test]
    fn torn_tail_is_discarded() {
        let dir = tempfile::tempdir().unwrap();
        {
            let log = SegmentLog::open(dir.path(), true).unwrap();
            log.append(&records(3)).unwrap();
        }
        // Simulate a process killed halfway through writing record 4.
        let path = dir.path().join(LOG_FILE);
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(&[0, 0, 0, 200]).unwrap();
        file.write_all(b"{\"offset\":3,\"reco").unwrap();
        file.sync_all().unwrap();

        let log = SegmentLog::open(dir.path(), true).unwrap();
        assert_eq!(log.log_end_offset(), 3);
        assert_eq!(log.append(&records(1)).unwrap(), (3, 3));
        assert_eq!(log.read(0, 10).unwrap().len(), 4);
    }

    #[test]
    fn truncation_rolls_the_log_back() {
        let dir = tempfile::tempdir().unwrap();
        let log = SegmentLog::open(dir.path(), true).unwrap();
        log.append(&records(5)).unwrap();
        log.truncate_to(2).unwrap();
        assert_eq!(log.log_end_offset(), 2);
        assert_eq!(log.read(0, 10).unwrap().len(), 2);
        assert_eq!(log.append(&records(1)).unwrap(), (2, 2));
    }
}
