use relay_protocol::{Offset, Record, StoredRecord};

pub type Result<T> = std::result::Result<T, LogError>;

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt log entry at byte {position}: {detail}")]
    Corrupt { position: u64, detail: String },
    #[error("offset {requested} is out of range (log spans {start}..{end})")]
    OffsetOutOfRange {
        requested: Offset,
        start: Offset,
        end: Offset,
    },
    #[error("follower expected to append at offset {expected} but leader sent {actual}")]
    OffsetMismatch { expected: Offset, actual: Offset },
}

/// One partition's log.
///
/// Implementations must be safe to share across tasks (`Send + Sync`) and must
/// keep these invariants:
///   * offsets are assigned densely from 0 and never reused
///   * a successful [`append`](PartitionLog::append) is durable if the
///     implementation claims durability
///   * reads never mutate anything - replay is always possible
pub trait PartitionLog: Send + Sync + std::fmt::Debug {
    /// Leader path: assign the next offsets to `records` and append.
    /// Returns `(base_offset, last_offset)` - an empty batch is rejected by the
    /// caller, so both are always valid.
    fn append(&self, records: &[Record]) -> Result<(Offset, Offset)>;

    /// Follower path: append records that already carry leader-assigned
    /// offsets. Errors if `base_offset` does not line up with this log's end,
    /// which is how a follower detects that it has diverged and needs to
    /// truncate before it can catch up.
    fn append_at(&self, base_offset: Offset, records: &[StoredRecord]) -> Result<()>;

    /// Read up to `max_records` starting at `offset`. Returns an empty vec
    /// (not an error) when `offset` is exactly the log end - that is just a
    /// caught-up consumer.
    fn read(&self, offset: Offset, max_records: usize) -> Result<Vec<StoredRecord>>;

    /// Offset that the next appended record will receive.
    fn log_end_offset(&self) -> Offset;

    /// Lowest offset still retained. Non-zero once retention or compaction is
    /// added.
    fn log_start_offset(&self) -> Offset;

    /// Highest offset known to be replicated to enough replicas, and therefore
    /// safe to hand to a `ReadCommitted` consumer.
    fn high_watermark(&self) -> Offset;

    fn set_high_watermark(&self, offset: Offset);

    /// Drop everything at or after `offset`. Used when a follower finds that
    /// its tail diverged from a new leader's.
    fn truncate_to(&self, offset: Offset) -> Result<()>;

    /// Force pending writes to stable storage. A no-op for volatile logs.
    fn flush(&self) -> Result<()>;
}
