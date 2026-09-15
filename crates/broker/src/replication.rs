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
use relay_protocol::{BrokerId, ConnectionPool, Offset, PartitionId, Request, Response, StoredRecord};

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

/// Real replication across a cluster.
#[derive(Debug)]
pub struct PeerReplicator {
    local: BrokerId,
    peers: HashMap<BrokerId, Arc<PeerLink>>,
    source: Arc<dyn LogSource>,
    ack_timeout: Duration,
    max_catchup_records: usize,
    /// Last known log end per (topic, partition, follower). Learned from every
    /// reply, so there is no separate heartbeat.
    progress: Mutex<HashMap<(String, PartitionId, BrokerId), Offset>>,
}

impl PeerReplicator {
    pub fn new(
        local: BrokerId,
        peers: HashMap<BrokerId, String>,
        source: Arc<dyn LogSource>,
        ack_timeout: Duration,
    ) -> Self {
        Self {
            local,
            peers: peers
                .into_iter()
                .map(|(id, addr)| (id, Arc::new(PeerLink::new(id, addr))))
                .collect(),
            source,
            ack_timeout,
            max_catchup_records: 512,
            progress: Mutex::new(HashMap::new()),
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
                    if follower_log_end < base {
                        // Behind: rewind and backfill the gap from our log.
                        base = follower_log_end;
                        match self.next_chunk(plan, base) {
                            Some(chunk) if !chunk.is_empty() => payload = chunk,
                            _ => return false,
                        }
                    } else {
                        // Ahead: it holds records we never committed. Roll it
                        // back to where we are and resend.
                        let truncate = Request::Truncate {
                            topic: plan.topic.clone(),
                            partition: plan.partition,
                            offset: base,
                            leader_epoch: plan.leader_epoch,
                        };
                        tracing::warn!(
                            topic = %plan.topic, partition = plan.partition, follower = link.id,
                            follower_log_end, leader_offset = base,
                            "follower diverged ahead of the leader; truncating it"
                        );
                        if link.call(&truncate).await.is_err() {
                            return false;
                        }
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
        plan.replicas
            .iter()
            .filter(|id| **id != self.local)
            .filter_map(|id| self.peers.get(id).cloned())
            .collect()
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
            // Skip followers we already believe are caught up; the next real
            // produce will keep them honest.
            match self.progress_of(&plan.topic, plan.partition, link.id) {
                Some(offset) if offset >= plan.leader_log_end => None,
                // An empty batch at the leader's log end is a probe: a caught-up
                // follower acks it, a lagging one answers with a mismatch that
                // tells us exactly where it is.
                _ => Some(self.drive(link, plan, plan.leader_log_end, &[])),
            }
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
