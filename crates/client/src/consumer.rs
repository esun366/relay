//! Reading.
//!
//! A consumer holds its own cursor per partition. Nothing about a read is
//! recorded on the broker unless the consumer explicitly commits, which is what
//! makes two consumers on the same topic completely independent: a logging
//! service and a compliance service read the same records without seeing each
//! other, and either can rewind to offset 0 and replay the whole history.
//!
//! Reads are long polls. Rather than hammering the broker, the consumer asks it
//! to hold the request open until records arrive or the wait expires.

use std::collections::HashMap;
use std::time::Duration;

use relay_protocol::{IsolationLevel, Offset, PartitionId, Record, Request, Response};

use crate::client::{unexpected, Client};
use crate::error::{ClientError, Result};

#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// Cap on records returned per partition per poll.
    pub max_records: usize,
    /// How long the broker may hold a poll open waiting for data.
    pub max_wait: Duration,
    /// Whether to read only replicated records or everything the leader has.
    pub isolation: IsolationLevel,
    /// Set to store cursors on the broker so a restart can resume. Leave
    /// `None` for a fully independent consumer.
    pub group: Option<String>,
    /// Start from the end of the log rather than the beginning.
    pub from_end: bool,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            max_records: 500,
            max_wait: Duration::from_millis(500),
            isolation: IsolationLevel::ReadCommitted,
            group: None,
            from_end: false,
        }
    }
}

/// A record as delivered to a consumer.
#[derive(Debug, Clone)]
pub struct Message {
    pub topic: String,
    pub partition: PartitionId,
    pub offset: Offset,
    pub record: Record,
}

impl Message {
    pub fn key_str(&self) -> Option<String> {
        self.record.key.as_ref().map(|k| String::from_utf8_lossy(k).into_owned())
    }

    pub fn value_str(&self) -> String {
        String::from_utf8_lossy(&self.record.value).into_owned()
    }
}

#[derive(Debug)]
pub struct Consumer {
    client: Client,
    topic: String,
    config: ConsumerConfig,
    /// Next offset to read, per partition. This *is* the consumer's state.
    positions: HashMap<PartitionId, Offset>,
}

impl Consumer {
    pub async fn subscribe(client: Client, topic: &str, config: ConsumerConfig) -> Result<Self> {
        let metadata = client.metadata().await?;
        let topic_meta = metadata
            .topics
            .iter()
            .find(|t| t.name == topic)
            .ok_or_else(|| ClientError::UnknownTopic(topic.to_string()))?;

        let mut positions = HashMap::new();
        for partition in &topic_meta.partitions {
            let start = if config.from_end { partition.high_watermark } else { 0 };
            positions.insert(partition.id, start);
        }

        let mut consumer = Self {
            client,
            topic: topic.to_string(),
            config,
            positions,
        };

        // A grouped consumer resumes where it left off; an ungrouped one always
        // starts fresh.
        if consumer.config.group.is_some() {
            consumer.restore_committed().await?;
        }
        Ok(consumer)
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn position(&self, partition: PartitionId) -> Option<Offset> {
        self.positions.get(&partition).copied()
    }

    pub fn positions(&self) -> &HashMap<PartitionId, Offset> {
        &self.positions
    }

    /// Moves this consumer's cursor. Affects nobody else - replay is a purely
    /// local decision.
    pub fn seek(&mut self, partition: PartitionId, offset: Offset) {
        self.positions.insert(partition, offset);
    }

    /// Rewinds every partition to the start of the log and replays.
    pub fn seek_to_beginning(&mut self) {
        for offset in self.positions.values_mut() {
            *offset = 0;
        }
    }

    /// Fetches from every partition at once, waiting up to `max_wait` for data.
    ///
    /// Partitions are polled concurrently so one idle partition cannot stall
    /// the others for the full wait.
    pub async fn poll(&mut self) -> Result<Vec<Message>> {
        let requests: Vec<(PartitionId, Request)> = self
            .positions
            .iter()
            .map(|(partition, offset)| {
                (
                    *partition,
                    Request::Fetch {
                        topic: self.topic.clone(),
                        partition: *partition,
                        offset: *offset,
                        max_records: self.config.max_records,
                        max_wait_ms: self.config.max_wait.as_millis() as u64,
                        isolation: self.config.isolation,
                    },
                )
            })
            .collect();

        let responses = futures::future::join_all(
            requests
                .iter()
                .map(|(partition, request)| self.client.call_replica(&self.topic, *partition, request)),
        )
        .await;

        let mut messages = Vec::new();
        let mut refresh = false;

        for ((partition, _), response) in requests.iter().zip(responses) {
            match response {
                Ok(Response::Fetch { records, next_offset, .. }) => {
                    if !records.is_empty() {
                        self.positions.insert(*partition, next_offset);
                    }
                    messages.extend(records.into_iter().map(|stored| Message {
                        topic: self.topic.clone(),
                        partition: *partition,
                        offset: stored.offset,
                        record: stored.record,
                    }));
                }
                Ok(Response::Error { code, message }) => {
                    // One unreachable or lagging partition should not fail the
                    // whole poll - report it and keep the others.
                    tracing::warn!(topic = %self.topic, partition, ?code, %message, "fetch failed for one partition");
                    refresh = true;
                }
                Ok(other) => return Err(unexpected("fetch", &other)),
                Err(e) => {
                    tracing::warn!(topic = %self.topic, partition, error = %e, "fetch failed for one partition");
                    refresh = true;
                }
            }
        }

        if refresh {
            let _ = self.client.refresh_metadata().await;
        }

        messages.sort_by_key(|m| (m.partition, m.offset));
        Ok(messages)
    }

    /// Polls until at least one record arrives or `deadline` passes. Handy in
    /// tests and demos where "wait for the data to show up" is the intent.
    pub async fn poll_until(&mut self, deadline: Duration) -> Result<Vec<Message>> {
        let stop = tokio::time::Instant::now() + deadline;
        loop {
            let messages = self.poll().await?;
            if !messages.is_empty() || tokio::time::Instant::now() >= stop {
                return Ok(messages);
            }
        }
    }

    /// Stores this consumer's cursors on the broker, under its group name.
    pub async fn commit(&self) -> Result<()> {
        let Some(group) = self.config.group.as_ref() else {
            return Ok(());
        };
        for (partition, offset) in &self.positions {
            let request = Request::CommitOffset {
                group: group.clone(),
                topic: self.topic.clone(),
                partition: *partition,
                offset: *offset,
            };
            match self.client.call_any(&request).await? {
                Response::Ok => {}
                Response::Error { code, message } => return Err(ClientError::Broker { code, message }),
                other => return Err(unexpected("ok", &other)),
            }
        }
        Ok(())
    }

    async fn restore_committed(&mut self) -> Result<()> {
        let Some(group) = self.config.group.clone() else {
            return Ok(());
        };
        let partitions: Vec<PartitionId> = self.positions.keys().copied().collect();
        for partition in partitions {
            let request = Request::FetchOffset {
                group: group.clone(),
                topic: self.topic.clone(),
                partition,
            };
            if let Ok(Response::Offset { offset: Some(offset) }) = self.client.call_any(&request).await {
                self.positions.insert(partition, offset);
            }
        }
        Ok(())
    }
}
