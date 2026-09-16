//! Keeping follower replicas in step with the leader.
//!
//! Model: **leader push**. The leader appends locally, then pushes the batch to
//! each follower and counts acknowledgements. Compared with Kafka's follower-pull
//! design this is simpler to reason about and has lower latency on the happy
//! path; the cost is that the leader has to own catch-up logic, which is
//! [`Replicator::backfill`].
//!
//! Reconciliation, which is the interesting part: a follower answers a
//! `Replicate` with the offset it actually has. Three cases -
//!   * it matches       -> ack, done
//!   * it is **behind**  (restarted, or was unreachable) -> the leader reads the
//!     missing range out of its own log and ships it, repeating until caught up
//!   * it is **ahead**   (it accepted writes that were never committed before it
//!     fell out of the cluster) -> the leader tells it to truncate, then resends
//!
//! Because a broker that is down can't be pushed to, a background task
//! ([`crate::Broker`] drives it) calls `backfill` on a timer, which is what lets
//! a restarted broker rejoin an idle cluster.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use relay_protocol::{
    BrokerId, ConnectionError, ConnectionPool, ErrorCode, Offset, PartitionId, Request, Response,
    StoredRecord,
};

/// How many push/backfill rounds a single follower gets before the leader gives
/// up for this cycle. The background task will try again shortly.
const MAX_ROUNDS: usize = 16;

/// Read-only access to this broker's own logs, so the leader can backfill a
/// lagging follower. Implemented by [`crate::topic::TopicManager`].
pub trait LogSource: Send + Sync + fmt::Debug {
    fn read(&self, topic: &str, partition: PartitionId, from: Offset, max_records: usize) -> Option<Vec<StoredRecord>>;
    fn log_end_offset(&self, topic: &str, partition: PartitionId) -> Option<Offset>;
    fn high_watermark(&self, topic: &str, partition: PartitionId) -> Option<Offset>;
}

/// Everything the replicator needs to know about one partition right now.
#[derive(Debug, Clone)]
pub struct ReplicationPlan {
    pub topic: String,
    pub partition: PartitionId,
    /// The topic's full shape, so a follower that is missing the topic can be
    /// told how to build it rather than guessing.
    pub partition_count: PartitionId,
    pub replication_factor: u16,
    pub leader: BrokerId,
    pub replicas: Vec<BrokerId>,
    pub leader_epoch: u64,
    pub base_offset: Offset,
    pub leader_log_end: Offset,
    pub high_watermark: Offset,
}

#[async_trait]
pub trait Replicator: Send + Sync + fmt::Debug {
    /// Pushes records the leader has already appended at `plan.base_offset`.
    /// Returns how many replicas hold them, **leader included** - so a
    /// single-broker cluster returns 1.
    async fn replicate(&self, plan: &ReplicationPlan, records: &[StoredRecord]) -> usize;

    /// Brings any lagging follower up to `plan.leader_log_end`. Called on a
    /// timer rather than on the produce path.
    async fn backfill(&self, plan: &ReplicationPlan);

    /// Replicas currently caught up, used for metadata reporting.
    fn in_sync(&self, plan: &ReplicationPlan) -> Vec<BrokerId>;
}

/// Single-broker mode: the leader is the only replica, so every write is
/// trivially fully replicated.
#[derive(Debug, Default)]
pub struct NoReplication;

#[async_trait]
impl Replicator for NoReplication {
    async fn replicate(&self, _plan: &ReplicationPlan, _records: &[StoredRecord]) -> usize {
        1
    }
    async fn backfill(&self, _plan: &ReplicationPlan) {}
    fn in_sync(&self, plan: &ReplicationPlan) -> Vec<BrokerId> {
        vec![plan.leader]
    }
}

/// One peer broker, addressed by id.
#[derive(Debug)]
pub struct PeerLink {
    pub id: BrokerId,
    connections: ConnectionPool,
}

impl PeerLink {
    pub fn new(id: BrokerId, addr: String) -> Self {
        Self {
            id,
            connections: ConnectionPool::new(addr),
        }
    }

    pub async fn call(&self, request: &Request) -> Result<Response, relay_protocol::ConnectionError> {
        self.connections.call(request).await
    }
}

/// Every peer broker, shared by replication and by administrative fan-out.
///
/// Topic creation and replication both need to reach the same set of brokers
/// over the same connections, so the link pool lives here rather than inside
/// the replicator.
#[derive(Debug)]
pub struct PeerGroup {
    local: BrokerId,
    links: HashMap<BrokerId, Arc<PeerLink>>,
}

impl PeerGroup {
    pub fn new(local: BrokerId, peers: HashMap<BrokerId, String>) -> Self {
        Self {
            local,
            links: peers
                .into_iter()
                .map(|(id, addr)| (id, Arc::new(PeerLink::new(id, addr))))
                .collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.links.is_empty()
    }

    pub fn local(&self) -> BrokerId {
        self.local
    }

    /// Links to the replicas of one partition, excluding ourselves.
    pub fn followers(&self, replicas: &[BrokerId]) -> Vec<Arc<PeerLink>> {
        replicas
            .iter()
            .filter(|id| **id != self.local)
            .filter_map(|id| self.links.get(id).cloned())
            .collect()
    }

    /// Sends the same request to every peer, concurrently. Best effort: an
    /// unreachable broker is reported, not retried here.
    pub async fn broadcast(&self, request: &Request) -> Vec<(BrokerId, Result<Response, ConnectionError>)> {
        let calls = self.links.values().map(|link| async move {
            (link.id, link.call(request).await)
        });
        futures::future::join_all(calls).await
    }
}

/// Real replication across a cluster.
#[derive(Debug)]
pub struct PeerReplicator {
    peers: Arc<PeerGroup>,
    source: Arc<dyn LogSource>,
    ack_timeout: Duration,
    max_catchup_records: usize,
    /// Last known log end per (topic, partition, follower). Learned from every
    /// reply, so there is no separate heartbeat.
    progress: Mutex<HashMap<(String, PartitionId, BrokerId), Offset>>,
    /// Highest watermark we have told each follower about. Followers learn the
    /// committed point only from what the leader sends them, so when writes
    /// stop, the last commit has to be carried by the sync task or the
    /// follower's watermark stays behind forever.
    watermark_sent: Mutex<HashMap<(String, PartitionId, BrokerId), Offset>>,
}

impl PeerReplicator {
    pub fn new(peers: Arc<PeerGroup>, source: Arc<dyn LogSource>, ack_timeout: Duration) -> Self {
        Self {
            peers,
            source,
            ack_timeout,
            max_catchup_records: 512,
            progress: Mutex::new(HashMap::new()),
            watermark_sent: Mutex::new(HashMap::new()),
        }
    }

    fn note_progress(&self, topic: &str, partition: PartitionId, follower: BrokerId, offset: Offset) {
        self.progress
            .lock()
            .expect("progress mutex poisoned")
            .insert((topic.to_string(), partition, follower), offset);
    }

    fn progress_of(&self, topic: &str, partition: PartitionId, follower: BrokerId) -> Option<Offset> {
        self.progress
            .lock()
            .expect("progress mutex poisoned")
            .get(&(topic.to_string(), partition, follower))
            .copied()
    }

    fn note_watermark_sent(&self, topic: &str, partition: PartitionId, follower: BrokerId, hw: Offset) {
        let mut sent = self.watermark_sent.lock().expect("watermark mutex poisoned");
        let entry = sent.entry((topic.to_string(), partition, follower)).or_insert(0);
        *entry = (*entry).max(hw);
    }

    fn watermark_sent_to(&self, topic: &str, partition: PartitionId, follower: BrokerId) -> Offset {
        self.watermark_sent
            .lock()
            .expect("watermark mutex poisoned")
            .get(&(topic.to_string(), partition, follower))
            .copied()
            .unwrap_or(0)
    }

    /// Drives one follower to `target`, handling both the behind and ahead
    /// cases. Returns true if the follower reached `target`.
    async fn drive(&self, link: &PeerLink, plan: &ReplicationPlan, base_offset: Offset, records: &[StoredRecord]) -> bool {
        let target = base_offset + records.len() as Offset;
        let mut base = base_offset;
        let mut payload = records.to_vec();

        for _ in 0..MAX_ROUNDS {
            let request = Request::Replicate {
                topic: plan.topic.clone(),
                partition: plan.partition,
                base_offset: base,
                leader_epoch: plan.leader_epoch,
                records: payload.clone(),
                high_watermark: plan.high_watermark,
            };

            self.note_watermark_sent(&plan.topic, plan.partition, link.id, plan.high_watermark);

            match link.call(&request).await {
                Ok(Response::ReplicateAck { follower_log_end }) => {
                    self.note_progress(&plan.topic, plan.partition, link.id, follower_log_end);
                    if follower_log_end >= target {
                        return true;
                    }
                    // Accepted, but still behind - keep feeding it.
                    base = follower_log_end;
                    match self.next_chunk(plan, base) {
                        Some(chunk) if !chunk.is_empty() => payload = chunk,
                        _ => return false,
                    }
                }

                Ok(Response::ReplicateMismatch { follower_log_end }) => {
                    self.note_progress(&plan.topic, plan.partition, link.id, follower_log_end);

                    // `base` may be stale: the background sync task snapshots
                    // the log end, and a produce can advance the log before the
                    // probe goes out. A follower that is ahead of that snapshot
                    // is perfectly healthy, so divergence must be judged
                    // against the leader's log end *right now*, not against the
                    // offset this call happened to start from. Getting this
                    // wrong truncates committed data off a good replica.
                    let leader_log_end = self
                        .source
                        .log_end_offset(&plan.topic, plan.partition)
                        .unwrap_or(plan.leader_log_end);

                    if follower_log_end > leader_log_end {
                        // Genuinely ahead of everything the leader holds: it
                        // kept writes from an earlier leader that were never
                        // committed here. Roll it back.
                        tracing::warn!(
                            topic = %plan.topic, partition = plan.partition, follower = link.id,
                            follower_log_end, leader_log_end,
                            "follower diverged ahead of the leader; truncating it"
                        );
                        let truncate = Request::Truncate {
                            topic: plan.topic.clone(),
                            partition: plan.partition,
                            offset: leader_log_end,
                            leader_epoch: plan.leader_epoch,
                        };
                        if link.call(&truncate).await.is_err() {
                            return false;
                        }
                        base = leader_log_end;
                        payload = Vec::new();
                    } else if follower_log_end >= target {
                        // It already holds everything this call set out to
                        // deliver; we were just starting from a stale offset.
                        return true;
                    } else {
                        // Behind: resume from wherever it actually is.
                        base = follower_log_end;
                        match self.next_chunk(plan, base) {
                            Some(chunk) if !chunk.is_empty() => payload = chunk,
                            _ => return false,
                        }
                    }
                }

                // The follower has never heard of this topic (it was down when
                // the topic was created). Give it the layout, then retry.
                Ok(Response::Error { code: ErrorCode::UnknownTopic | ErrorCode::UnknownPartition, .. }) => {
                    if !self.teach_topic(link, plan).await {
                        return false;
                    }
                }

                Ok(other) => {
                    tracing::warn!(follower = link.id, response = ?other, "unexpected reply to a replicate request");
                    return false;
                }

                Err(e) => {
                    tracing::debug!(follower = link.id, error = %e, "follower unreachable");
                    return false;
                }
            }
        }

        tracing::warn!(follower = link.id, topic = %plan.topic, partition = plan.partition, "gave up catching follower up this round");
        false
    }

    fn next_chunk(&self, plan: &ReplicationPlan, from: Offset) -> Option<Vec<StoredRecord>> {
        self.source.read(&plan.topic, plan.partition, from, self.max_catchup_records)
    }

    fn follower_links(&self, plan: &ReplicationPlan) -> Vec<Arc<PeerLink>> {
        self.peers.followers(&plan.replicas)
    }

    /// Teaches a follower a topic it does not know about yet - it was down when
    /// the topic was created. Returns true if the follower now has it.
    async fn teach_topic(&self, link: &PeerLink, plan: &ReplicationPlan) -> bool {
        let request = Request::SyncTopic {
            topic: plan.topic.clone(),
            partitions: plan.partition_count,
            replication_factor: plan.replication_factor,
        };
        tracing::info!(
            follower = link.id, topic = %plan.topic, partitions = plan.partition_count,
            "follower is missing the topic; sending its layout"
        );
        matches!(link.call(&request).await, Ok(Response::Ok))
    }
}

#[async_trait]
impl Replicator for PeerReplicator {
    async fn replicate(&self, plan: &ReplicationPlan, records: &[StoredRecord]) -> usize {
        let links = self.follower_links(plan);
        if links.is_empty() {
            return 1;
        }

        let pushes = links
            .iter()
            .map(|link| self.drive(link, plan, plan.base_offset, records));

        // Followers are pushed concurrently, so a slow replica costs latency
        // once rather than once per replica.
        let acked = match tokio::time::timeout(self.ack_timeout, futures::future::join_all(pushes)).await {
            Ok(results) => results.into_iter().filter(|ok| *ok).count(),
            Err(_) => {
                tracing::warn!(
                    topic = %plan.topic, partition = plan.partition,
                    timeout_ms = self.ack_timeout.as_millis(),
                    "timed out waiting for follower acks"
                );
                0
            }
        };

        1 + acked
    }

    async fn backfill(&self, plan: &ReplicationPlan) {
        let links = self.follower_links(plan);
        if links.is_empty() {
            return;
        }

        let probes = links.iter().filter_map(|link| {
            let caught_up = self
                .progress_of(&plan.topic, plan.partition, link.id)
                .is_some_and(|offset| offset >= plan.leader_log_end);
            // A follower can hold every record and still not know they are
            // committed, because the watermark only travels on a Replicate. If
            // we skipped purely on log position, the final batch before the
            // workload went quiet would stay uncommitted on the followers
            // forever - and a ReadCommitted consumer served by one would never
            // see it.
            let watermark_known =
                self.watermark_sent_to(&plan.topic, plan.partition, link.id) >= plan.high_watermark;

            if caught_up && watermark_known {
                return None;
            }
            // An empty batch at the leader's log end is a probe: a caught-up
            // follower acks it (and picks up the watermark), a lagging one
            // answers with a mismatch that says exactly where it is.
            Some(self.drive(link, plan, plan.leader_log_end, &[]))
        });

        let _ = tokio::time::timeout(self.ack_timeout, futures::future::join_all(probes)).await;
    }

    fn in_sync(&self, plan: &ReplicationPlan) -> Vec<BrokerId> {
        let mut in_sync = vec![plan.leader];
        for id in plan.replicas.iter().filter(|id| **id != plan.leader) {
            if self.progress_of(&plan.topic, plan.partition, *id).is_some_and(|o| o >= plan.leader_log_end) {
                in_sync.push(*id);
            }
        }
        in_sync
    }
}
