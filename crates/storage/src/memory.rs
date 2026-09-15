use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use relay_protocol::{Offset, Record, StoredRecord};

use crate::log::{LogError, PartitionLog, Result};

/// Volatile log. Everything lives in a `Vec` indexed by `offset - start`.
///
/// Useful as the reference implementation: the semantics here are what
/// [`crate::SegmentLog`] must match.
#[derive(Debug, Default)]
pub struct MemoryLog {
    records: Mutex<Vec<StoredRecord>>,
    high_watermark: AtomicU64,
}

impl MemoryLog {
    pub fn new() -> Self {
        Self::default()
    }
}

impl PartitionLog for MemoryLog {
    fn append(&self, records: &[Record]) -> Result<(Offset, Offset)> {
        let mut log = self.records.lock().expect("log mutex poisoned");
        let base = log.len() as Offset;
        for (i, record) in records.iter().enumerate() {
            log.push(StoredRecord {
                offset: base + i as Offset,
                record: record.clone(),
            });
        }
        Ok((base, base + records.len() as Offset - 1))
    }

    fn append_at(&self, base_offset: Offset, records: &[StoredRecord]) -> Result<()> {
        let mut log = self.records.lock().expect("log mutex poisoned");
        let expected = log.len() as Offset;
        if base_offset != expected {
            return Err(LogError::OffsetMismatch {
                expected,
                actual: base_offset,
            });
        }
        log.extend_from_slice(records);
        Ok(())
    }

    fn read(&self, offset: Offset, max_records: usize) -> Result<Vec<StoredRecord>> {
        let log = self.records.lock().expect("log mutex poisoned");
        let end = log.len() as Offset;
        if offset > end {
            return Err(LogError::OffsetOutOfRange {
                requested: offset,
                start: 0,
                end,
            });
        }
        let start = offset as usize;
        let stop = (start + max_records).min(log.len());
        Ok(log[start..stop].to_vec())
    }

    fn log_end_offset(&self) -> Offset {
        self.records.lock().expect("log mutex poisoned").len() as Offset
    }

    fn log_start_offset(&self) -> Offset {
        0
    }

    fn high_watermark(&self) -> Offset {
        self.high_watermark.load(Ordering::Acquire)
    }

    fn set_high_watermark(&self, offset: Offset) {
        // The watermark only ever moves forward; a stale replication response
        // arriving late must not walk it back.
        self.high_watermark.fetch_max(offset, Ordering::AcqRel);
    }

    fn truncate_to(&self, offset: Offset) -> Result<()> {
        let mut log = self.records.lock().expect("log mutex poisoned");
        log.truncate(offset as usize);
        self.high_watermark.fetch_min(offset, Ordering::AcqRel);
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn records(n: usize) -> Vec<Record> {
        (0..n).map(|i| Record::new(format!("r{i}"))).collect()
    }

    #[test]
    fn assigns_dense_offsets() {
        let log = MemoryLog::new();
        assert_eq!(log.append(&records(3)).unwrap(), (0, 2));
        assert_eq!(log.append(&records(2)).unwrap(), (3, 4));
        assert_eq!(log.log_end_offset(), 5);
    }

    #[test]
    fn reads_are_replayable() {
        let log = MemoryLog::new();
        log.append(&records(5)).unwrap();
        let first = log.read(0, 10).unwrap();
        let again = log.read(0, 10).unwrap();
        assert_eq!(first.len(), 5);
        assert_eq!(first[0].record, again[0].record);
    }

    #[test]
    fn caught_up_read_is_empty_not_an_error() {
        let log = MemoryLog::new();
        log.append(&records(2)).unwrap();
        assert!(log.read(2, 10).unwrap().is_empty());
        assert!(log.read(3, 10).is_err());
    }

    #[test]
    fn follower_append_rejects_a_gap() {
        let log = MemoryLog::new();
        let stored = vec![StoredRecord {
            offset: 7,
            record: Record::new("x"),
        }];
        assert!(log.append_at(7, &stored).is_err());
    }
}
