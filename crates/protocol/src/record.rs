use serde::{Deserialize, Serialize};

/// Position of a record inside one partition's log. Monotonic, gapless, and
/// never reused - this is what makes replay possible.
pub type Offset = u64;
pub type PartitionId = u32;
pub type BrokerId = u32;
/// Identifies a producer session for idempotent publishing.
pub type ProducerId = u64;
/// Per-(producer, topic, partition) counter used to detect duplicate batches.
pub type Sequence = u64;

/// A single message. `key` drives partitioning (same key -> same partition ->
/// ordering guaranteed for that key); `value` is opaque bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
    /// Free-form metadata (trace ids, schema versions, order types...).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<(String, Vec<u8>)>,
    /// Producer-assigned wall clock, milliseconds since the Unix epoch.
    pub timestamp_ms: i64,
}

impl Record {
    pub fn new(value: impl Into<Vec<u8>>) -> Self {
        Self {
            key: None,
            value: value.into(),
            headers: Vec::new(),
            timestamp_ms: now_ms(),
        }
    }

    pub fn with_key(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self {
            key: Some(key.into()),
            ..Self::new(value)
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Approximate on-the-wire size, used by the producer to decide when a
    /// batch is full.
    pub fn size_hint(&self) -> usize {
        self.key.as_ref().map_or(0, Vec::len)
            + self.value.len()
            + self
                .headers
                .iter()
                .map(|(k, v)| k.len() + v.len())
                .sum::<usize>()
            + 16
    }
}

/// The unit of transfer and of replication. Batching amortizes the per-request
/// cost (framing, network round trip, fsync) across many records, which is
/// where most of a broker's throughput comes from.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecordBatch {
    pub records: Vec<Record>,
    /// Set for idempotent producers. When present, the broker deduplicates on
    /// `(producer_id, topic, partition, base_sequence)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub producer_id: Option<ProducerId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sequence: Option<Sequence>,
}

impl RecordBatch {
    pub fn new(records: Vec<Record>) -> Self {
        Self {
            records,
            producer_id: None,
            base_sequence: None,
        }
    }

    pub fn idempotent(mut self, producer_id: ProducerId, base_sequence: Sequence) -> Self {
        self.producer_id = Some(producer_id);
        self.base_sequence = Some(base_sequence);
        self
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }
}

/// A record after it has been assigned an offset by the partition leader.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredRecord {
    pub offset: Offset,
    pub record: Record,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
