use std::path::PathBuf;

use relay_protocol::{BrokerId, PartitionId};
use serde::{Deserialize, Serialize};

/// Everything a broker process needs to know at startup.
///
/// Loadable from JSON (`--config broker-1.json`) or assembled from CLI flags,
/// so the three-broker demo cluster is three files rather than three code
/// paths.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerConfig {
    pub id: BrokerId,
    pub listen_addr: String,

    /// The *other* brokers in the cluster. Every broker derives the same
    /// cluster view from `id` + `peers`, which is what lets partition
    /// assignment be computed locally instead of coordinated.
    #[serde(default)]
    pub peers: Vec<PeerConfig>,

    /// Where partition logs live. `None` runs entirely in memory - fine for
    /// tests, useless for the durability requirement.
    #[serde(default)]
    pub data_dir: Option<PathBuf>,

    /// fsync each append before acknowledging. This is the difference between
    /// "we told the producer it was durable" and it actually being true.
    #[serde(default = "default_true")]
    pub sync_on_append: bool,

    #[serde(default = "default_partitions")]
    pub default_partitions: PartitionId,

    #[serde(default = "default_replication_factor")]
    pub default_replication_factor: u16,

    /// Create a topic on first produce rather than erroring. Convenient for
    /// demos, usually disabled in production so typos do not create topics.
    #[serde(default = "default_true")]
    pub auto_create_topics: bool,

    /// How long the leader waits for follower acks before giving up on a
    /// `Quorum` produce.
    #[serde(default = "default_replication_timeout")]
    pub replication_timeout_ms: u64,

    /// Upper bound on a consumer's long poll, so a client cannot pin a
    /// connection open indefinitely.
    #[serde(default = "default_max_fetch_wait")]
    pub max_fetch_wait_ms: u64,

    /// Which broker leads which partition. See [`crate::cluster`].
    #[serde(default)]
    pub assignment: AssignmentStrategy,

    /// How often the leader checks whether any follower has fallen behind and
    /// backfills it. This is what lets a restarted broker catch up while the
    /// cluster is idle.
    #[serde(default = "default_sync_interval")]
    pub replica_sync_interval_ms: u64,
}

/// Selects the partition-to-leader mapping. Both options are static and
/// deterministic; a real election would replace this enum entirely.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "strategy")]
pub enum AssignmentStrategy {
    /// Design #2 - leadership spread across brokers, one leader per partition.
    #[default]
    RoundRobin,
    /// Design #1 - a single broker leads every partition.
    SingleLeader { broker: BrokerId },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerConfig {
    pub id: BrokerId,
    pub addr: String,
}

fn default_true() -> bool {
    true
}
fn default_partitions() -> PartitionId {
    3
}
fn default_replication_factor() -> u16 {
    3
}
fn default_replication_timeout() -> u64 {
    2_000
}
fn default_max_fetch_wait() -> u64 {
    30_000
}
fn default_sync_interval() -> u64 {
    500
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            id: 1,
            listen_addr: "127.0.0.1:9092".to_string(),
            peers: Vec::new(),
            data_dir: None,
            sync_on_append: true,
            default_partitions: default_partitions(),
            default_replication_factor: default_replication_factor(),
            auto_create_topics: true,
            assignment: AssignmentStrategy::default(),
            replication_timeout_ms: default_replication_timeout(),
            max_fetch_wait_ms: default_max_fetch_wait(),
            replica_sync_interval_ms: default_sync_interval(),
        }
    }
}

impl BrokerConfig {
    pub fn load(path: impl AsRef<std::path::Path>) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path.as_ref())?;
        Ok(serde_json::from_str(&text)?)
    }

    /// Every broker in the cluster, self included, sorted by id. The sort is
    /// load-bearing: replica assignment is `members[..]` indexed arithmetic, so
    /// all brokers must iterate the same order.
    pub fn members(&self) -> Vec<(BrokerId, String)> {
        let mut members: Vec<(BrokerId, String)> = self
            .peers
            .iter()
            .map(|p| (p.id, p.addr.clone()))
            .chain(std::iter::once((self.id, self.listen_addr.clone())))
            .collect();
        members.sort_by_key(|(id, _)| *id);
        members.dedup_by_key(|(id, _)| *id);
        members
    }

    /// Directory holding one partition's log, or `None` in memory mode.
    pub fn partition_dir(&self, topic: &str, partition: PartitionId) -> Option<PathBuf> {
        self.data_dir
            .as_ref()
            .map(|dir| dir.join(sanitize(topic)).join(format!("partition-{partition}")))
    }

    pub fn topic_dir(&self, topic: &str) -> Option<PathBuf> {
        self.data_dir.as_ref().map(|dir| dir.join(sanitize(topic)))
    }
}

/// Topic names become directory names, so keep them to characters that cannot
/// escape the data directory.
///
/// Replacing separators is not quite enough: `.` is a legal topic character but
/// `.` and `..` are directory traversal, so a name made only of dots is
/// rewritten too.
fn sanitize(topic: &str) -> String {
    let cleaned: String = topic
        .chars()
        .map(|c| if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' { c } else { '_' })
        .collect();

    if cleaned.is_empty() || cleaned.chars().all(|c| c == '.') {
        return format!("topic-{}", relay_protocol::partition::fnv1a(topic.as_bytes()));
    }
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn members_include_self_and_sort() {
        let config = BrokerConfig {
            id: 3,
            listen_addr: "a:3".into(),
            peers: vec![
                PeerConfig { id: 2, addr: "a:2".into() },
                PeerConfig { id: 1, addr: "a:1".into() },
            ],
            ..Default::default()
        };
        let ids: Vec<_> = config.members().into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn topic_names_cannot_escape_the_data_dir() {
        let config = BrokerConfig {
            data_dir: Some(PathBuf::from("/data")),
            ..Default::default()
        };
        for hostile in ["../../etc", "..", ".", "", "a/b", "x\\y"] {
            let dir = config.partition_dir(hostile, 0).unwrap();
            assert!(
                dir.starts_with("/data") && dir.components().count() == 4,
                "topic {hostile:?} escaped to {dir:?}"
            );
        }
    }
}
