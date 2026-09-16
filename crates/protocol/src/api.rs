use serde::{Deserialize, Serialize};

use crate::error::ErrorCode;
use crate::record::{BrokerId, Offset, PartitionId, RecordBatch, StoredRecord};

/// Durability the producer asks for. This is the one knob that trades latency
/// against the "acknowledged messages survive a broker death" guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum Acks {
    /// Fire and forget - respond before the leader has even appended.
    None,
    /// Respond once the leader has appended and fsynced. Survives a follower
    /// dying, not the leader dying.
    #[default]
    Leader,
    /// Respond once a *majority* of replicas have appended. Survives the
    /// leader dying, which is what the brokerage's compliance requirement
    /// needs, while still accepting writes when one of three brokers is down.
    /// (Waiting for literally every replica would make any single failure an
    /// outage.)
    Quorum,
}

/// What a consumer is allowed to see. Committed = at or below the high
/// watermark (replicated). Uncommitted = anything the leader has written,
/// which may be lost on failover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum IsolationLevel {
    #[default]
    ReadCommitted,
    ReadUncommitted,
}

/// Everything a client (or a peer broker) can ask of a broker.
///
/// Extension point: add a variant here, handle it in `relay_broker::handler`,
/// and give the client a method for it. Nothing else needs to change.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Request {
    /// Sent once per connection so version drift fails fast.
    Handshake { protocol_version: u16 },

    /// Cluster layout: which brokers exist and who leads each partition.
    Metadata { topic: Option<String> },

    CreateTopic {
        topic: String,
        partitions: PartitionId,
        replication_factor: u16,
    },

    ListTopics,

    /// Broker -> broker: make sure this topic exists locally with exactly this
    /// shape. Idempotent, and never fanned out further, so it cannot loop.
    ///
    /// This is the cluster metadata channel. A follower must never guess a
    /// topic's partition count - guessing produces a log that silently cannot
    /// accept replication for the partitions it does not know about.
    SyncTopic {
        topic: String,
        partitions: PartitionId,
        replication_factor: u16,
    },

    /// Append a batch. `partition` is chosen by the client so that it can route
    /// straight to that partition's leader; if `None` the broker partitions on
    /// the first record's key.
    Produce {
        topic: String,
        partition: Option<PartitionId>,
        acks: Acks,
        batch: RecordBatch,
    },

    /// Read forward from `offset`. Reading never removes anything, so any
    /// consumer can re-read history by asking for a lower offset.
    Fetch {
        topic: String,
        partition: PartitionId,
        offset: Offset,
        max_records: usize,
        /// Long poll: how long the broker may hold the request open waiting for
        /// data before returning empty. 0 = return immediately.
        max_wait_ms: u64,
        isolation: IsolationLevel,
    },

    /// Optional durable cursor, for consumers that want the broker to remember
    /// where they were rather than tracking it themselves.
    CommitOffset {
        group: String,
        topic: String,
        partition: PartitionId,
        offset: Offset,
    },

    FetchOffset {
        group: String,
        topic: String,
        partition: PartitionId,
    },

    /// Leader -> follower replication. Carries an explicit `base_offset`
    /// because followers must mirror the leader's offsets exactly rather than
    /// assign their own. A follower that cannot append at `base_offset`
    /// answers with [`Response::ReplicateMismatch`], which is how a restarted
    /// broker tells the leader where to resume from.
    Replicate {
        topic: String,
        partition: PartitionId,
        base_offset: Offset,
        leader_epoch: u64,
        records: Vec<StoredRecord>,
        /// Leader's high watermark at send time, so followers learn what is
        /// safe to expose to consumers.
        high_watermark: Offset,
    },

    /// Leader -> follower: discard everything at or after `offset`. Sent when
    /// a follower's tail diverged from the leader's (it accepted writes that
    /// were never committed before it fell out of the cluster).
    Truncate {
        topic: String,
        partition: PartitionId,
        offset: Offset,
        leader_epoch: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Response {
    Ok,

    Handshake {
        protocol_version: u16,
        broker_id: BrokerId,
    },

    Metadata(ClusterMetadata),

    Topics(Vec<TopicMetadata>),

    Produce {
        topic: String,
        partition: PartitionId,
        base_offset: Offset,
        last_offset: Offset,
        /// True when the idempotent producer's batch was recognized as a
        /// retry and not appended a second time.
        duplicate: bool,
    },

    Fetch {
        topic: String,
        partition: PartitionId,
        records: Vec<StoredRecord>,
        /// Where to ask from next - callers should use this rather than
        /// computing `offset + records.len()`.
        next_offset: Offset,
        high_watermark: Offset,
    },

    Offset {
        offset: Option<Offset>,
    },

    /// Follower accepted the replicated batch. `follower_log_end` lets the
    /// leader track how far behind each replica is without a separate probe.
    ReplicateAck {
        follower_log_end: Offset,
    },

    /// Follower could not append at the offset the leader sent. It reports
    /// where it actually is so the leader can either backfill the gap or tell
    /// it to truncate.
    ReplicateMismatch {
        follower_log_end: Offset,
    },

    Error {
        code: ErrorCode,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterMetadata {
    pub brokers: Vec<BrokerInfo>,
    pub topics: Vec<TopicMetadata>,
    /// The broker that answered, for client-side logging.
    pub controller: Option<BrokerId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerInfo {
    pub id: BrokerId,
    pub addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicMetadata {
    pub name: String,
    pub partitions: Vec<PartitionMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionMetadata {
    pub id: PartitionId,
    pub leader: BrokerId,
    /// Every broker holding a copy, leader included.
    pub replicas: Vec<BrokerId>,
    /// Replicas currently caught up enough to be counted for `Acks::All`.
    pub in_sync_replicas: Vec<BrokerId>,
    pub leader_epoch: u64,
    pub high_watermark: Offset,
    pub log_end_offset: Offset,
}

impl Response {
    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Response::Error {
            code,
            message: message.into(),
        }
    }
}
