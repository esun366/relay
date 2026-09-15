//! Who leads what.
//!
//! Every broker computes partition assignment from the same inputs (the sorted
//! member list, the topic name, the partition id) with the same pure function,
//! so all three brokers agree on the layout without exchanging a single
//! message. That is the whole trick that makes this cluster work without a
//! consensus protocol.
//!
//! What it buys: no coordination, no split brain on assignment, trivially
//! debuggable. What it costs: **no automatic failover**. If the leader for a
//! partition dies, that partition stops accepting writes until the broker comes
//! back; followers keep serving reads. `leader_epoch` is already threaded
//! through the protocol so that a real election can bump it later.
//!
//! Extension point - swap [`Assigner`] for:
//!   * `SingleLeaderAssigner` (design #1: one broker leads everything)
//!   * a Raft or bully election that publishes assignments and bumps the epoch
//!     on every leadership change (designs #3 / #4)

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use relay_protocol::partition::fnv1a;
use relay_protocol::{BrokerId, PartitionId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionAssignment {
    pub leader: BrokerId,
    /// Every broker holding a copy, leader first.
    pub replicas: Vec<BrokerId>,
    /// Bumped on every leadership change. Constant at 0 under the static
    /// assigners; a real election uses it to fence writes from a stale leader.
    pub epoch: u64,
}

impl PartitionAssignment {
    pub fn followers(&self, leader: BrokerId) -> Vec<BrokerId> {
        self.replicas.iter().copied().filter(|id| *id != leader).collect()
    }

    /// Replicas that must acknowledge a write for it to count as committed
    /// under [`relay_protocol::Acks::Quorum`] - a strict majority, leader
    /// included.
    pub fn quorum_size(&self) -> usize {
        self.replicas.len() / 2 + 1
    }
}

pub trait Assigner: Send + Sync + Debug {
    fn assign(
        &self,
        topic: &str,
        partition: PartitionId,
        members: &[BrokerId],
        replication_factor: u16,
    ) -> PartitionAssignment;
}

/// Design #2: spread leadership across brokers so every broker does write work
/// and a single partition's failure is isolated.
///
/// Leader for partition `p` of topic `t` is `members[(hash(t) + p) % n]`, and
/// the replicas are the next `rf - 1` members after it, wrapping around. The
/// `hash(t)` term stops every topic from putting partition 0 on the same
/// broker.
#[derive(Debug, Default)]
pub struct RoundRobinAssigner;

impl Assigner for RoundRobinAssigner {
    fn assign(
        &self,
        topic: &str,
        partition: PartitionId,
        members: &[BrokerId],
        replication_factor: u16,
    ) -> PartitionAssignment {
        assert!(!members.is_empty(), "cluster must have at least one broker");
        let n = members.len();
        let start = ((fnv1a(topic.as_bytes()).wrapping_add(partition as u64)) % n as u64) as usize;
        let count = (replication_factor as usize).clamp(1, n);
        let replicas: Vec<BrokerId> = (0..count).map(|i| members[(start + i) % n]).collect();
        PartitionAssignment {
            leader: replicas[0],
            replicas,
            epoch: 0,
        }
    }
}

/// Design #1: one broker leads every partition. Easiest to reason about and a
/// useful A/B for the presentation - run the same workload under both assigners
/// and show the leader becoming the bottleneck.
#[derive(Debug)]
pub struct SingleLeaderAssigner {
    pub leader: BrokerId,
}

impl Assigner for SingleLeaderAssigner {
    fn assign(
        &self,
        _topic: &str,
        _partition: PartitionId,
        members: &[BrokerId],
        replication_factor: u16,
    ) -> PartitionAssignment {
        let mut replicas = vec![self.leader];
        replicas.extend(
            members
                .iter()
                .copied()
                .filter(|id| *id != self.leader)
                .take(replication_factor.saturating_sub(1) as usize),
        );
        PartitionAssignment {
            leader: self.leader,
            replicas,
            epoch: 0,
        }
    }
}

/// This broker's view of the cluster.
#[derive(Debug)]
pub struct ClusterState {
    pub local_id: BrokerId,
    members: Vec<BrokerId>,
    addresses: HashMap<BrokerId, String>,
    assigner: Arc<dyn Assigner>,
}

impl ClusterState {
    pub fn new(local_id: BrokerId, members: Vec<(BrokerId, String)>, assigner: Arc<dyn Assigner>) -> Self {
        let addresses = members.iter().cloned().collect();
        let members = members.into_iter().map(|(id, _)| id).collect();
        Self {
            local_id,
            members,
            addresses,
            assigner,
        }
    }

    pub fn member_ids(&self) -> &[BrokerId] {
        &self.members
    }

    pub fn address_of(&self, id: BrokerId) -> Option<&str> {
        self.addresses.get(&id).map(String::as_str)
    }

    pub fn addresses(&self) -> &HashMap<BrokerId, String> {
        &self.addresses
    }

    pub fn assign(&self, topic: &str, partition: PartitionId, replication_factor: u16) -> PartitionAssignment {
        self.assigner
            .assign(topic, partition, &self.members, replication_factor)
    }

    pub fn leads(&self, assignment: &PartitionAssignment) -> bool {
        assignment.leader == self.local_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_broker_computes_the_same_assignment() {
        let members = vec![1, 2, 3];
        let a = RoundRobinAssigner.assign("orders", 0, &members, 3);
        let b = RoundRobinAssigner.assign("orders", 0, &members, 3);
        assert_eq!(a, b);
    }

    #[test]
    fn leadership_spreads_across_partitions() {
        let members = vec![1, 2, 3];
        let leaders: Vec<_> = (0..3)
            .map(|p| RoundRobinAssigner.assign("orders", p, &members, 3).leader)
            .collect();
        let mut sorted = leaders.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), 3, "each of 3 partitions should get a distinct leader");
    }

    #[test]
    fn replication_factor_is_capped_by_cluster_size() {
        let members = vec![1, 2];
        let a = RoundRobinAssigner.assign("orders", 0, &members, 5);
        assert_eq!(a.replicas.len(), 2);
        assert_eq!(a.quorum_size(), 2);
    }

    #[test]
    fn single_leader_puts_everything_on_one_broker() {
        let members = vec![1, 2, 3];
        let assigner = SingleLeaderAssigner { leader: 2 };
        for p in 0..5 {
            assert_eq!(assigner.assign("orders", p, &members, 3).leader, 2);
        }
    }
}
