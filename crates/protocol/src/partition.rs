//! Choosing a partition for a record.
//!
//! Lives in the protocol crate because both sides need it: the client picks a
//! partition so it can route straight to that partition's leader, and the
//! broker falls back to the same rule when a client does not specify one.
//!
//! The contract that matters: **the same key always maps to the same
//! partition**, which is what gives per-key ordering. Anything keyless can go
//! anywhere.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::record::PartitionId;

pub trait Partitioner: Send + Sync + std::fmt::Debug {
    fn partition(&self, key: Option<&[u8]>, partition_count: PartitionId) -> PartitionId;
}

/// Hash the key when there is one; spread keyless records round-robin so a
/// single hot producer still uses the whole cluster.
#[derive(Debug, Default)]
pub struct DefaultPartitioner {
    counter: AtomicU64,
}

impl DefaultPartitioner {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Partitioner for DefaultPartitioner {
    fn partition(&self, key: Option<&[u8]>, partition_count: PartitionId) -> PartitionId {
        let count = partition_count.max(1);
        match key {
            Some(key) => (fnv1a(key) % count as u64) as PartitionId,
            None => (self.counter.fetch_add(1, Ordering::Relaxed) % count as u64) as PartitionId,
        }
    }
}

/// FNV-1a: not cryptographic, but stable across processes and machines - which
/// is the property that matters, since every client must agree on where a key
/// lands. `DefaultHasher` is explicitly not stable across builds.
pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_key_same_partition() {
        let p = DefaultPartitioner::new();
        let a = p.partition(Some(b"ACCT-42"), 8);
        let b = p.partition(Some(b"ACCT-42"), 8);
        assert_eq!(a, b);
        assert!(a < 8);
    }

    #[test]
    fn keyless_records_spread() {
        let p = DefaultPartitioner::new();
        let seen: Vec<_> = (0..4).map(|_| p.partition(None, 4)).collect();
        assert_eq!(seen, vec![0, 1, 2, 3]);
    }
}
