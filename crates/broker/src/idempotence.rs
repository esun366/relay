//! Exactly-once *appends* for a retrying producer.
//!
//! The problem: a producer sends a batch, the leader appends it, and the
//! response is lost to a network blip. The producer retries. Without
//! deduplication the order is now in the log twice - which for a brokerage
//! means a duplicate trade.
//!
//! The fix: a producer tags each batch with `(producer_id, base_sequence)`.
//! The leader remembers the last sequence it accepted per producer, per
//! partition, and recognizes a retry of that batch, replying with the offsets
//! it assigned the first time. The producer cannot tell the difference, and the
//! log holds one copy.
//!
//! Scope: this is idempotency, not transactions. It covers duplicate delivery
//! of a batch, not atomicity across partitions.

use std::collections::HashMap;
use std::sync::Mutex;

use relay_protocol::{Offset, ProducerId, Sequence};

/// How many past batches per producer we can still recognize as duplicates.
/// One is enough for a producer that waits for each response before sending the
/// next batch; raise it to allow more in-flight batches (Kafka uses 5).
const RETAINED_BATCHES: usize = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Fresh batch - append it.
    Append,
    /// A retry we have already committed. Return these offsets and do not
    /// touch the log.
    Duplicate { base_offset: Offset, last_offset: Offset },
    /// The sequence skips ahead of what we have, so an earlier batch was lost.
    /// Accepting this would leave a silent hole in the producer's stream.
    OutOfOrder { expected: Sequence },
}

#[derive(Debug, Clone, Copy)]
struct Committed {
    base_sequence: Sequence,
    next_sequence: Sequence,
    base_offset: Offset,
    last_offset: Offset,
}

/// Per-partition dedup state.
#[derive(Debug, Default)]
pub struct IdempotenceTracker {
    producers: Mutex<HashMap<ProducerId, Vec<Committed>>>,
}

impl IdempotenceTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn check(&self, producer_id: ProducerId, base_sequence: Sequence, count: usize) -> Verdict {
        let producers = self.producers.lock().expect("idempotence mutex poisoned");
        let Some(history) = producers.get(&producer_id) else {
            // First batch from this producer. Anything but 0 means we missed
            // its earlier batches (or it restarted without a new id).
            return if base_sequence == 0 {
                Verdict::Append
            } else {
                Verdict::OutOfOrder { expected: 0 }
            };
        };

        if let Some(seen) = history.iter().find(|c| c.base_sequence == base_sequence) {
            return Verdict::Duplicate {
                base_offset: seen.base_offset,
                last_offset: seen.last_offset,
            };
        }

        let expected = history.last().map(|c| c.next_sequence).unwrap_or(0);
        match base_sequence.cmp(&expected) {
            std::cmp::Ordering::Equal => {
                let _ = count;
                Verdict::Append
            }
            // Behind `expected` but not one of the batches we retained - we
            // can no longer prove it is a duplicate, so refuse rather than
            // risk a double append.
            std::cmp::Ordering::Less | std::cmp::Ordering::Greater => {
                Verdict::OutOfOrder { expected }
            }
        }
    }

    /// Records a successful append. Call only after the batch is in the log.
    pub fn commit(
        &self,
        producer_id: ProducerId,
        base_sequence: Sequence,
        count: usize,
        base_offset: Offset,
        last_offset: Offset,
    ) {
        let mut producers = self.producers.lock().expect("idempotence mutex poisoned");
        let history = producers.entry(producer_id).or_default();
        history.push(Committed {
            base_sequence,
            next_sequence: base_sequence + count as Sequence,
            base_offset,
            last_offset,
        });
        if history.len() > RETAINED_BATCHES {
            history.remove(0);
        }
    }

    /// Number of producers being tracked.
    ///
    /// Extension point: this map grows without bound. Production brokers expire
    /// entries after a producer idle timeout and snapshot the rest into the log
    /// so dedup state survives a restart - today it does not.
    pub fn tracked_producers(&self) -> usize {
        self.producers.lock().expect("idempotence mutex poisoned").len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_batch_appends() {
        let t = IdempotenceTracker::new();
        assert_eq!(t.check(7, 0, 3), Verdict::Append);
    }

    #[test]
    fn retry_of_the_last_batch_is_a_duplicate() {
        let t = IdempotenceTracker::new();
        t.commit(7, 0, 3, 100, 102);
        assert_eq!(
            t.check(7, 0, 3),
            Verdict::Duplicate { base_offset: 100, last_offset: 102 }
        );
    }

    #[test]
    fn the_next_batch_appends() {
        let t = IdempotenceTracker::new();
        t.commit(7, 0, 3, 100, 102);
        assert_eq!(t.check(7, 3, 2), Verdict::Append);
    }

    #[test]
    fn a_gap_is_refused() {
        let t = IdempotenceTracker::new();
        t.commit(7, 0, 3, 100, 102);
        assert_eq!(t.check(7, 9, 1), Verdict::OutOfOrder { expected: 3 });
    }

    #[test]
    fn producers_are_independent() {
        let t = IdempotenceTracker::new();
        t.commit(7, 0, 3, 100, 102);
        assert_eq!(t.check(8, 0, 1), Verdict::Append);
    }
}
