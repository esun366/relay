//! Topics, partitions, and the long-poll wakeup.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use relay_protocol::{IsolationLevel, Offset, PartitionId, StoredRecord};
use relay_storage::{MemoryLog, PartitionLog, SegmentLog};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::cluster::{ClusterState, PartitionAssignment};
use crate::config::BrokerConfig;
use crate::idempotence::IdempotenceTracker;
use crate::replication::LogSource;

const TOPIC_MANIFEST: &str = "topic.json";

#[derive(Debug, thiserror::Error)]
pub enum TopicError {
    #[error("unknown topic '{0}'")]
    UnknownTopic(String),
    #[error("topic '{topic}' has no partition {partition}")]
    UnknownPartition { topic: String, partition: PartitionId },
    #[error("topic '{0}' already exists")]
    AlreadyExists(String),
    #[error("topic '{topic}' exists here with {have} partitions but the cluster says {want}")]
    ShapeConflict {
        topic: String,
        have: PartitionId,
        want: PartitionId,
    },
    #[error("a topic needs at least one partition")]
    NoPartitions,
    #[error(transparent)]
    Storage(#[from] relay_storage::LogError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, TopicError>;

/// One partition: an append-only log plus the state that guards it.
pub struct Partition {
    pub topic: String,
    pub id: PartitionId,
    /// The owning topic's shape. Carried here so the leader can tell a follower
    /// that is missing the topic how to build it.
    pub partition_count: PartitionId,
    pub replication_factor: u16,
    pub assignment: PartitionAssignment,
    pub log: Box<dyn PartitionLog>,
    pub idempotence: IdempotenceTracker,
    /// Woken whenever the visible end of the log moves, which is how a
    /// long-polling consumer learns there is something to read without
    /// spinning on the log.
    appended: Notify,
    /// Serializes the idempotency-check-then-append sequence for this
    /// partition. Held only across that sequence, never across replication, so
    /// producers to different partitions never contend.
    pub produce_lock: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for Partition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Partition")
            .field("topic", &self.topic)
            .field("id", &self.id)
            .field("leader", &self.assignment.leader)
            .field("log_end", &self.log.log_end_offset())
            .field("high_watermark", &self.log.high_watermark())
            .finish()
    }
}

impl Partition {
    pub fn is_leader(&self, broker: relay_protocol::BrokerId) -> bool {
        self.assignment.leader == broker
    }

    /// Highest offset a consumer at this isolation level may read up to
    /// (exclusive).
    pub fn visible_end(&self, isolation: IsolationLevel) -> Offset {
        match isolation {
            IsolationLevel::ReadCommitted => self.log.high_watermark(),
            IsolationLevel::ReadUncommitted => self.log.log_end_offset(),
        }
    }

    /// Advances the committed watermark and wakes long-pollers.
    pub fn commit_up_to(&self, offset: Offset) {
        self.log.set_high_watermark(offset);
        self.appended.notify_waiters();
    }

    /// Wakes long-pollers without moving the watermark - used by
    /// `ReadUncommitted` readers and by followers applying replicated batches.
    pub fn notify_appended(&self) {
        self.appended.notify_waiters();
    }

    /// Long poll. Returns as soon as there is something readable at or after
    /// `from`, or when `max_wait` elapses - whichever comes first.
    pub async fn wait_for_data(&self, from: Offset, max_wait: Duration, isolation: IsolationLevel) {
        if max_wait.is_zero() {
            return;
        }
        let deadline = tokio::time::Instant::now() + max_wait;
        loop {
            // Register as a waiter *before* re-checking the log, so an append
            // landing between the check and the sleep still wakes us.
            //
            // `notified()` alone is not enough: the future does not enroll
            // until it is first polled, and `notify_waiters()` only wakes
            // already-enrolled waiters. `enable()` enrolls it now. Without
            // this, a consumer parked on an empty partition sleeps through the
            // very append it was waiting for and only returns on timeout.
            let notified = self.appended.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if self.visible_end(isolation) > from {
                return;
            }

            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return;
            }
            if tokio::time::timeout(remaining, notified).await.is_err() {
                return;
            }
        }
    }
}

#[derive(Debug)]
pub struct Topic {
    pub name: String,
    pub replication_factor: u16,
    pub partitions: Vec<Arc<Partition>>,
}

impl Topic {
    pub fn partition(&self, id: PartitionId) -> Option<&Arc<Partition>> {
        self.partitions.get(id as usize)
    }

    pub fn partition_count(&self) -> PartitionId {
        self.partitions.len() as PartitionId
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct TopicManifest {
    name: String,
    partitions: PartitionId,
    replication_factor: u16,
}

/// Owns every topic this broker holds a replica of.
#[derive(Debug)]
pub struct TopicManager {
    config: Arc<BrokerConfig>,
    cluster: Arc<ClusterState>,
    topics: RwLock<HashMap<String, Arc<Topic>>>,
}

impl TopicManager {
    pub fn new(config: Arc<BrokerConfig>, cluster: Arc<ClusterState>) -> Self {
        Self {
            config,
            cluster,
            topics: RwLock::new(HashMap::new()),
        }
    }

    /// Re-opens every topic found on disk. Called once at startup - this is the
    /// "reconcile existing state once the process comes back online" half that
    /// belongs to storage; the replication half lives in
    /// [`crate::replication`].
    pub fn recover(&self) -> Result<Vec<String>> {
        let Some(data_dir) = self.config.data_dir.as_ref() else {
            return Ok(Vec::new());
        };
        if !data_dir.exists() {
            return Ok(Vec::new());
        }

        let mut recovered = Vec::new();
        for entry in std::fs::read_dir(data_dir)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let manifest_path = entry.path().join(TOPIC_MANIFEST);
            let Ok(text) = std::fs::read_to_string(&manifest_path) else {
                tracing::warn!(path = %manifest_path.display(), "skipping directory with no topic manifest");
                continue;
            };
            let manifest: TopicManifest = match serde_json::from_str(&text) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(path = %manifest_path.display(), error = %e, "unreadable topic manifest");
                    continue;
                }
            };
            let topic = self.build(&manifest.name, manifest.partitions, manifest.replication_factor)?;
            let offsets: Vec<Offset> = topic.partitions.iter().map(|p| p.log.log_end_offset()).collect();
            tracing::info!(topic = %manifest.name, ?offsets, "recovered topic from disk");
            self.topics.write().expect("topics lock poisoned").insert(manifest.name.clone(), topic);
            recovered.push(manifest.name);
        }
        Ok(recovered)
    }

    pub fn create(&self, name: &str, partitions: PartitionId, replication_factor: u16) -> Result<Arc<Topic>> {
        if partitions == 0 {
            return Err(TopicError::NoPartitions);
        }
        {
            let topics = self.topics.read().expect("topics lock poisoned");
            if topics.contains_key(name) {
                return Err(TopicError::AlreadyExists(name.to_string()));
            }
        }

        let topic = self.build(name, partitions, replication_factor)?;
        self.write_manifest(name, partitions, replication_factor)?;

        let mut topics = self.topics.write().expect("topics lock poisoned");
        // Re-check under the write lock: two concurrent CreateTopic requests
        // must not both win.
        if topics.contains_key(name) {
            return Err(TopicError::AlreadyExists(name.to_string()));
        }
        topics.insert(name.to_string(), Arc::clone(&topic));
        tracing::info!(topic = %name, partitions, replication_factor, "created topic");
        Ok(topic)
    }

    /// Looks a topic up, creating it with cluster defaults when
    /// `auto_create_topics` is on.
    pub fn get_or_create(&self, name: &str) -> Result<Arc<Topic>> {
        if let Some(topic) = self.get(name) {
            return Ok(topic);
        }
        if !self.config.auto_create_topics {
            return Err(TopicError::UnknownTopic(name.to_string()));
        }
        match self.create(name, self.config.default_partitions, self.config.default_replication_factor) {
            Ok(topic) => Ok(topic),
            // Lost the race with another connection - their topic is fine.
            Err(TopicError::AlreadyExists(_)) => self.get(name).ok_or_else(|| TopicError::UnknownTopic(name.to_string())),
            Err(e) => Err(e),
        }
    }

    /// Creates `name` if it is missing, and verifies the shape if it is not.
    ///
    /// This is what a peer's `SyncTopic` lands on. It must be idempotent: the
    /// same fan-out may arrive twice, and a broker that already built the topic
    /// from its own manifest must not rebuild it.
    pub fn ensure(&self, name: &str, partitions: PartitionId, replication_factor: u16) -> Result<Arc<Topic>> {
        if let Some(existing) = self.get(name) {
            if existing.partition_count() != partitions {
                return Err(TopicError::ShapeConflict {
                    topic: name.to_string(),
                    have: existing.partition_count(),
                    want: partitions,
                });
            }
            return Ok(existing);
        }
        match self.create(name, partitions, replication_factor) {
            // Another connection created it while we were building - fine, as
            // long as the shape agrees.
            Err(TopicError::AlreadyExists(_)) => self
                .get(name)
                .ok_or_else(|| TopicError::UnknownTopic(name.to_string())),
            other => other,
        }
    }

    pub fn get(&self, name: &str) -> Option<Arc<Topic>> {
        self.topics.read().expect("topics lock poisoned").get(name).cloned()
    }

    pub fn partition(&self, topic: &str, partition: PartitionId) -> Result<Arc<Partition>> {
        let topic_ref = self.get(topic).ok_or_else(|| TopicError::UnknownTopic(topic.to_string()))?;
        topic_ref
            .partition(partition)
            .cloned()
            .ok_or_else(|| TopicError::UnknownPartition {
                topic: topic.to_string(),
                partition,
            })
    }

    pub fn list(&self) -> Vec<Arc<Topic>> {
        let topics = self.topics.read().expect("topics lock poisoned");
        let mut all: Vec<Arc<Topic>> = topics.values().cloned().collect();
        all.sort_by(|a, b| a.name.cmp(&b.name));
        all
    }

    /// Partitions this broker leads - the set the replica sync task works on.
    pub fn led_partitions(&self) -> Vec<Arc<Partition>> {
        self.list()
            .iter()
            .flat_map(|t| t.partitions.iter().cloned())
            .filter(|p| p.is_leader(self.cluster.local_id))
            .collect()
    }

    fn build(&self, name: &str, partitions: PartitionId, replication_factor: u16) -> Result<Arc<Topic>> {
        let mut built = Vec::with_capacity(partitions as usize);
        for id in 0..partitions {
            let assignment = self.cluster.assign(name, id, replication_factor);
            let log: Box<dyn PartitionLog> = match self.config.partition_dir(name, id) {
                Some(dir) => Box::new(SegmentLog::open(dir, self.config.sync_on_append)?),
                None => Box::new(MemoryLog::new()),
            };
            built.push(Arc::new(Partition {
                topic: name.to_string(),
                id,
                partition_count: partitions,
                replication_factor,
                assignment,
                log,
                idempotence: IdempotenceTracker::new(),
                appended: Notify::new(),
                produce_lock: tokio::sync::Mutex::new(()),
            }));
        }
        Ok(Arc::new(Topic {
            name: name.to_string(),
            replication_factor,
            partitions: built,
        }))
    }

    fn write_manifest(&self, name: &str, partitions: PartitionId, replication_factor: u16) -> Result<()> {
        let Some(dir) = self.config.topic_dir(name) else {
            return Ok(());
        };
        std::fs::create_dir_all(&dir)?;
        let manifest = TopicManifest {
            name: name.to_string(),
            partitions,
            replication_factor,
        };
        std::fs::write(dir.join(TOPIC_MANIFEST), serde_json::to_vec_pretty(&manifest).expect("manifest is serializable"))?;
        Ok(())
    }
}

/// Lets the replicator read back from the leader's own log when it has to
/// backfill a follower that fell behind.
impl LogSource for TopicManager {
    fn read(&self, topic: &str, partition: PartitionId, from: Offset, max_records: usize) -> Option<Vec<StoredRecord>> {
        let partition = self.partition(topic, partition).ok()?;
        partition.log.read(from, max_records).ok()
    }

    fn log_end_offset(&self, topic: &str, partition: PartitionId) -> Option<Offset> {
        Some(self.partition(topic, partition).ok()?.log.log_end_offset())
    }

    fn high_watermark(&self, topic: &str, partition: PartitionId) -> Option<Offset> {
        Some(self.partition(topic, partition).ok()?.log.high_watermark())
    }
}
