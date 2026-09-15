//! Publishing.
//!
//! Three things happen here that are worth knowing about:
//!
//! **Batching.** Records accumulate per partition until the batch hits a size
//! limit or the caller flushes. One network round trip and one fsync then cover
//! many records, which is most of the throughput story.
//!
//! **Routing.** The partition is chosen client-side and the batch goes straight
//! to that partition's leader, so with leadership spread across brokers the
//! write load is spread too.
//!
//! **Idempotent retries.** Every batch carries `(producer_id, base_sequence)`.
//! A retry after a lost response reuses the same sequence, so the broker
//! recognizes it and does not append twice. Without this, "retry on timeout"
//! and "no duplicate orders" are mutually exclusive.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use relay_protocol::{
    Acks, DefaultPartitioner, ErrorCode, Offset, PartitionId, Partitioner, ProducerId, Record,
    RecordBatch, Request, Response, Sequence,
};
use tokio::sync::Mutex;

use crate::client::{unexpected, Client};
use crate::error::{ClientError, Result};

#[derive(Debug, Clone)]
pub struct ProducerConfig {
    /// Durability required before a send is considered successful.
    pub acks: Acks,
    /// Flush a partition's batch once it holds this many records.
    pub max_batch_records: usize,
    /// ...or this many bytes, whichever comes first.
    pub max_batch_bytes: usize,
    /// Tag batches for deduplication. Off means a retry may double-append.
    pub idempotent: bool,
    /// Attempts per batch, including the first.
    pub max_attempts: usize,
    /// Base delay for the exponential backoff between attempts.
    pub retry_backoff: Duration,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        Self {
            acks: Acks::Quorum,
            max_batch_records: 256,
            max_batch_bytes: 512 * 1024,
            idempotent: true,
            max_attempts: 5,
            retry_backoff: Duration::from_millis(25),
        }
    }
}

/// Where a record landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordMetadata {
    pub partition: PartitionId,
    pub offset: Offset,
    /// The broker recognized this batch as a retry it had already committed.
    pub duplicate: bool,
}

#[derive(Debug, Default)]
struct Buffer {
    records: Vec<Record>,
    bytes: usize,
}

#[derive(Debug)]
pub struct Producer {
    client: Client,
    config: ProducerConfig,
    producer_id: ProducerId,
    partitioner: DefaultPartitioner,
    /// Pending records per (topic, partition).
    buffers: Mutex<HashMap<(String, PartitionId), Buffer>>,
    /// Next sequence number per (topic, partition). Sequences are per
    /// partition because that is the granularity the broker deduplicates at.
    sequences: Mutex<HashMap<(String, PartitionId), Sequence>>,
}

impl Producer {
    pub fn new(client: Client, config: ProducerConfig) -> Self {
        Self {
            client,
            config,
            // A random id is enough to keep concurrent producers from
            // colliding. Extension point: have the broker allocate these, so a
            // restarted producer can reclaim its sequence state instead of
            // starting over.
            producer_id: rand::random(),
            partitioner: DefaultPartitioner::new(),
            buffers: Mutex::new(HashMap::new()),
            sequences: Mutex::new(HashMap::new()),
        }
    }

    pub fn producer_id(&self) -> ProducerId {
        self.producer_id
    }

    /// Buffers a record, flushing that partition's batch if it is now full.
    /// Returns the offsets assigned if a flush happened.
    pub async fn send(&self, topic: &str, record: Record) -> Result<Vec<RecordMetadata>> {
        let partitions = self.client.partition_count(topic).await?;
        let partition = self.partitioner.partition(record.key.as_deref(), partitions);

        let full = {
            let mut buffers = self.buffers.lock().await;
            let buffer = buffers.entry((topic.to_string(), partition)).or_default();
            buffer.bytes += record.size_hint();
            buffer.records.push(record);
            buffer.records.len() >= self.config.max_batch_records
                || buffer.bytes >= self.config.max_batch_bytes
        };

        if full {
            self.flush_partition(topic, partition).await
        } else {
            Ok(Vec::new())
        }
    }

    /// Sends one record immediately, bypassing the batch. Convenient, but one
    /// round trip per record - prefer [`Producer::send`] plus
    /// [`Producer::flush`] under load.
    pub async fn send_now(&self, topic: &str, record: Record) -> Result<RecordMetadata> {
        let partitions = self.client.partition_count(topic).await?;
        let partition = self.partitioner.partition(record.key.as_deref(), partitions);
        let sent = self.deliver(topic, partition, vec![record]).await?;
        sent.into_iter().next().ok_or(ClientError::UnexpectedResponse {
            expected: "produce",
            got: "empty",
        })
    }

    /// Sends everything buffered.
    pub async fn flush(&self) -> Result<Vec<RecordMetadata>> {
        let keys: Vec<(String, PartitionId)> = self.buffers.lock().await.keys().cloned().collect();
        let mut all = Vec::new();
        for (topic, partition) in keys {
            all.extend(self.flush_partition(&topic, partition).await?);
        }
        Ok(all)
    }

    async fn flush_partition(&self, topic: &str, partition: PartitionId) -> Result<Vec<RecordMetadata>> {
        let records = {
            let mut buffers = self.buffers.lock().await;
            match buffers.remove(&(topic.to_string(), partition)) {
                Some(buffer) if !buffer.records.is_empty() => buffer.records,
                _ => return Ok(Vec::new()),
            }
        };
        self.deliver(topic, partition, records).await
    }

    /// Sends one batch, retrying on transient failures with the sequence number
    /// pinned so a retry can never duplicate.
    async fn deliver(&self, topic: &str, partition: PartitionId, records: Vec<Record>) -> Result<Vec<RecordMetadata>> {
        let count = records.len();
        let sequence = if self.config.idempotent {
            Some(self.reserve_sequence(topic, partition, count).await)
        } else {
            None
        };

        let mut batch = RecordBatch::new(records);
        if let Some(sequence) = sequence {
            batch = batch.idempotent(self.producer_id, sequence);
        }

        let request = Request::Produce {
            topic: topic.to_string(),
            partition: Some(partition),
            acks: self.config.acks,
            batch,
        };

        let mut last: Option<ClientError> = None;
        for attempt in 0..self.config.max_attempts {
            if attempt > 0 {
                // Exponential backoff, capped so a long outage does not turn
                // into a multi-second stall.
                let delay = self.config.retry_backoff * (1 << (attempt - 1).min(5));
                tokio::time::sleep(delay.min(Duration::from_secs(1))).await;
            }

            let result = self.client.call_leader(topic, partition, &request).await;
            let error = match result {
                Ok(Response::Produce { base_offset, duplicate, .. }) => {
                    return Ok((0..count)
                        .map(|i| RecordMetadata {
                            partition,
                            offset: base_offset + i as Offset,
                            duplicate,
                        })
                        .collect())
                }
                Ok(Response::Error { code, message }) => ClientError::Broker { code, message },
                Ok(other) => return Err(unexpected("produce", &other)),
                Err(e) => e,
            };

            if !error.is_retriable() {
                return Err(error);
            }
            if error.needs_metadata_refresh() {
                tracing::debug!(topic, partition, "refreshing metadata after a routing failure");
                let _ = self.client.refresh_metadata().await;
            }
            tracing::debug!(topic, partition, attempt, error = %error, "retrying batch");
            last = Some(error);
        }

        Err(ClientError::RetriesExhausted {
            attempts: self.config.max_attempts,
            last: Box::new(last.unwrap_or(ClientError::Broker {
                code: ErrorCode::Internal,
                message: "no attempts were made".into(),
            })),
        })
    }

    async fn reserve_sequence(&self, topic: &str, partition: PartitionId, count: usize) -> Sequence {
        let mut sequences = self.sequences.lock().await;
        let next = sequences.entry((topic.to_string(), partition)).or_insert(0);
        let base = *next;
        *next += count as Sequence;
        base
    }
}

/// Convenience for the demo and tests: a producer that batches aggressively.
pub fn batching_config(records_per_batch: usize) -> ProducerConfig {
    ProducerConfig {
        max_batch_records: records_per_batch,
        ..ProducerConfig::default()
    }
}

/// Shared handle so several tasks can publish through one producer.
pub type SharedProducer = Arc<Producer>;
