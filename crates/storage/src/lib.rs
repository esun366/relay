//! Storage for a single partition: an append-only log of records.
//!
//! The broker talks to storage only through [`PartitionLog`], so the durability
//! story is a configuration choice rather than a rewrite:
//!   [`MemoryLog`]  - fast, loses everything on restart. Tests and demos.
//!   [`SegmentLog`] - fsync-on-append file log. Survives `kill -9`.
//!
//! Extension point: a third implementation (mmap, io_uring, tiered storage to
//! object storage) only has to satisfy the same trait.

pub mod log;
pub mod memory;
pub mod segment;

pub use log::{LogError, PartitionLog, Result};
pub use memory::MemoryLog;
pub use segment::SegmentLog;
