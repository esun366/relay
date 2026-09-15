//! Server-side consumer cursors.
//!
//! Consumers are not required to use this: the default is that a consumer
//! tracks its own offsets in memory, which is exactly what makes two consumers
//! on the same topic independent of each other. This exists for consumers that
//! want to resume where they left off after a restart.
//!
//! Extension point: these live in memory, so they do not survive a broker
//! restart. Kafka stores them in an internal compacted topic - which this
//! broker already has the machinery for, since a committed offset is just a
//! keyed record. That is also the foundation for consumer *groups* with
//! partition assignment across members, which is not implemented here.

use std::collections::HashMap;
use std::sync::RwLock;

use relay_protocol::{Offset, PartitionId};

#[derive(Debug, Default)]
pub struct GroupOffsets {
    offsets: RwLock<HashMap<(String, String, PartitionId), Offset>>,
}

impl GroupOffsets {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn commit(&self, group: &str, topic: &str, partition: PartitionId, offset: Offset) {
        self.offsets
            .write()
            .expect("group offsets lock poisoned")
            .insert((group.to_string(), topic.to_string(), partition), offset);
    }

    pub fn fetch(&self, group: &str, topic: &str, partition: PartitionId) -> Option<Offset> {
        self.offsets
            .read()
            .expect("group offsets lock poisoned")
            .get(&(group.to_string(), topic.to_string(), partition))
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_do_not_share_cursors() {
        let offsets = GroupOffsets::new();
        offsets.commit("compliance", "orders", 0, 42);
        offsets.commit("risk", "orders", 0, 7);
        assert_eq!(offsets.fetch("compliance", "orders", 0), Some(42));
        assert_eq!(offsets.fetch("risk", "orders", 0), Some(7));
        assert_eq!(offsets.fetch("audit", "orders", 0), None);
    }
}
