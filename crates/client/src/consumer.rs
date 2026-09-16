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
        // Always refresh: `from_end` needs live high watermarks, and a cached
        // view can predate the topic entirely.
        let metadata = client.refresh_metadata().await?;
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

    /// Fetches from every partition, returning as soon as there is something
    /// to hand back.
    ///
    /// Two phases, and the split matters:
    ///
    /// 1. A non-blocking sweep of every partition. When there is a backlog this
    ///    drains all partitions in one round trip.
    /// 2. Only if the whole sweep came back empty, park on every partition and
    ///    return with **the first** one that produces a record.
    ///
    /// The naive version - long poll every partition and wait for all of them -
    /// looks right and is quietly broken: one idle partition holds the whole
    /// poll open for the full timeout, so a record that arrives immediately is
    /// not returned until every other partition has timed out. Long polling
    /// then degrades to "always wait the maximum" on any multi-partition topic.
    pub async fn poll(&mut self) -> Result<Vec<Message>> {
        let partitions: Vec<PartitionId> = {
            let mut ids: Vec<PartitionId> = self.positions.keys().copied().collect();
            ids.sort_unstable();
            ids
        };

        let swept = self.fetch_all(&partitions, 0).await?;
        if !swept.is_empty() {
            return Ok(swept);
        }

        if self.config.max_wait.is_zero() {
            return Ok(Vec::new());
        }
        self.fetch_first(&partitions).await
    }

    /// Phase 1: ask every partition at once with a fixed wait, collecting
    /// everything that comes back.
    async fn fetch_all(&mut self, partitions: &[PartitionId], max_wait_ms: u64) -> Result<Vec<Message>> {
        // Build the requests and clone the handles the futures need, so they
        // borrow locals rather than `self` - leaving `self` free to be updated
        // as each response lands.
        let requests: Vec<(PartitionId, Request)> = partitions
            .iter()
            .map(|partition| (*partition, self.fetch_request(*partition, max_wait_ms)))
            .collect();
        let client = self.client.clone();
        let topic = self.topic.clone();

        let responses = futures::future::join_all(requests.iter().map(|(partition, request)| {
            let client = &client;
            let topic = topic.as_str();
            async move { (*partition, client.call_replica(topic, *partition, request).await) }
        }))
        .await;

        let mut messages = Vec::new();
        let mut refresh = false;
        for (partition, response) in responses {
            self.absorb(partition, response, &mut messages, &mut refresh)?;
        }
        if refresh {
            let _ = self.client.refresh_metadata().await;
        }
        messages.sort_by_key(|m| (m.partition, m.offset));
        Ok(messages)
    }

    /// Phase 2: park on every partition and take the first record to arrive.
    ///
    /// The losing futures are dropped, which cancels them mid-request. That is
    /// safe because the connection layer only returns a socket to its pool
    /// after a complete exchange.
    async fn fetch_first(&mut self, partitions: &[PartitionId]) -> Result<Vec<Message>> {
        let wait = self.config.max_wait.as_millis() as u64;
        let requests: Vec<(PartitionId, Request)> = partitions
            .iter()
            .map(|partition| (*partition, self.fetch_request(*partition, wait)))
            .collect();
        let client = self.client.clone();
        let topic = self.topic.clone();

        let mut pending: Vec<_> = requests
            .iter()
            .map(|(partition, request)| {
                let client = &client;
                let topic = topic.as_str();
                Box::pin(async move {
                    (*partition, client.call_replica(topic, *partition, request).await)
                })
            })
            .collect();

        let mut messages = Vec::new();
        let mut refresh = false;

        while !pending.is_empty() {
            let ((partition, response), _index, rest) = futures::future::select_all(pending).await;
            let mut batch = Vec::new();
            let absorbed = self.absorb(partition, response, &mut batch, &mut refresh);

            // Positions moved, so the borrow of `self` inside the remaining
            // futures has ended - take them back for the next round.
            pending = rest;

            match absorbed {
                Err(e) => return Err(e),
                Ok(()) if !batch.is_empty() => {
                    messages = batch;
                    break; // dropping `pending` cancels the other long polls
                }
                Ok(()) => {}
            }
        }

        if refresh {
            let _ = self.client.refresh_metadata().await;
        }
        messages.sort_by_key(|m| (m.partition, m.offset));
        Ok(messages)
    }

    fn fetch_request(&self, partition: PartitionId, max_wait_ms: u64) -> Request {
        Request::Fetch {
            topic: self.topic.clone(),
            partition,
            offset: self.positions.get(&partition).copied().unwrap_or(0),
            max_records: self.config.max_records,
            max_wait_ms,
            isolation: self.config.isolation,
        }
    }

    /// Folds one fetch response into the consumer's state.
    fn absorb(
        &mut self,
        partition: PartitionId,
        response: Result<Response>,
        messages: &mut Vec<Message>,
        refresh: &mut bool,
    ) -> Result<()> {
        match response {
            Ok(Response::Fetch { records, next_offset, .. }) => {
                if !records.is_empty() {
                    self.positions.insert(partition, next_offset);
                }
                messages.extend(records.into_iter().map(|stored| Message {
                    topic: self.topic.clone(),
                    partition,
                    offset: stored.offset,
                    record: stored.record,
                }));
                Ok(())
            }
            Ok(Response::Error { code, message }) => {
                // One lagging or unreachable partition should not fail the
                // whole poll - note it and keep the others.
                tracing::warn!(topic = %self.topic, partition, ?code, %message, "fetch failed for one partition");
                *refresh = true;
                Ok(())
            }
            Ok(other) => Err(unexpected("fetch", &other)),
            Err(e) => {
                tracing::warn!(topic = %self.topic, partition, error = %e, "fetch failed for one partition");
                *refresh = true;
                Ok(())
            }
        }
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
