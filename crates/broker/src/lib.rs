//! A broker node.
//!
//! ```text
//!            TCP (length-prefixed frames)
//!                      |
//!                  server.rs          accept loop, one task per connection
//!                      |
//!                 handler.rs          one function per API verb
//!         /            |            \
//!   topic.rs      replication.rs    group.rs
//!   (logs,        (push to           (consumer
//!    long poll)    followers,         cursors)
//!        |         backfill)
//!   relay-storage      |
//!   (append-only)   cluster.rs        who leads what
//! ```
//!
//! Start one with [`start`]; it returns a [`RunningBroker`] that owns the
//! listener and the background replica-sync task. Tests and the demo binary use
//! the same entry point the `relay-broker` binary does.

pub mod cluster;
pub mod config;
pub mod group;
pub mod handler;
pub mod idempotence;
pub mod replication;
pub mod server;
pub mod topic;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use relay_protocol::{DefaultPartitioner, Partitioner};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::cluster::{Assigner, ClusterState, RoundRobinAssigner, SingleLeaderAssigner};
use crate::config::{AssignmentStrategy, BrokerConfig};
use crate::group::GroupOffsets;
use crate::replication::{NoReplication, PeerGroup, PeerReplicator, ReplicationPlan, Replicator};
use crate::topic::TopicManager;

/// Shared state every request handler sees.
#[derive(Debug)]
pub struct BrokerInner {
    pub config: Arc<BrokerConfig>,
    pub cluster: Arc<ClusterState>,
    pub topics: Arc<TopicManager>,
    pub replicator: Arc<dyn Replicator>,
    /// Links to every other broker. `None` for a single-broker cluster.
    pub peers: Option<Arc<PeerGroup>>,
    pub groups: GroupOffsets,
    pub partitioner: Box<dyn Partitioner>,
}

/// A broker that is listening. Dropping this does not stop it - call
/// [`RunningBroker::shutdown`].
pub struct RunningBroker {
    pub addr: SocketAddr,
    pub inner: Arc<BrokerInner>,
    shutdown: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl RunningBroker {
    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        for task in self.tasks {
            // The tasks watch the shutdown signal; abort is the backstop for a
            // connection blocked on a long poll.
            task.abort();
            let _ = task.await;
        }
    }
}

pub async fn start(config: BrokerConfig) -> anyhow::Result<RunningBroker> {
    let config = Arc::new(config);
    let members = config.members();

    let assigner: Arc<dyn Assigner> = match config.assignment {
        AssignmentStrategy::RoundRobin => Arc::new(RoundRobinAssigner),
        AssignmentStrategy::SingleLeader { broker } => Arc::new(SingleLeaderAssigner { leader: broker }),
    };
    let cluster = Arc::new(ClusterState::new(config.id, members.clone(), assigner));

    let topics = Arc::new(TopicManager::new(Arc::clone(&config), Arc::clone(&cluster)));
    let recovered = topics.recover()?;
    if !recovered.is_empty() {
        tracing::info!(topics = ?recovered, "recovered state from disk");
    }

    let peer_addresses: HashMap<_, _> = members
        .iter()
        .filter(|(id, _)| *id != config.id)
        .cloned()
        .collect();

    let peers = if peer_addresses.is_empty() {
        None
    } else {
        Some(Arc::new(PeerGroup::new(config.id, peer_addresses)))
    };

    let replicator: Arc<dyn Replicator> = match peers.as_ref() {
        None => Arc::new(NoReplication),
        Some(peers) => Arc::new(PeerReplicator::new(
            Arc::clone(peers),
            Arc::clone(&topics) as Arc<dyn replication::LogSource>,
            Duration::from_millis(config.replication_timeout_ms),
        )),
    };

    let inner = Arc::new(BrokerInner {
        config: Arc::clone(&config),
        cluster,
        topics,
        replicator,
        peers,
        groups: GroupOffsets::new(),
        partitioner: Box::new(DefaultPartitioner::new()),
    });

    let listener = TcpListener::bind(&config.listen_addr).await?;
    let addr = listener.local_addr()?;
    let (shutdown, watch_rx) = watch::channel(false);

    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(server::serve(
        listener,
        Arc::clone(&inner),
        watch_rx.clone(),
    )));
    tasks.push(tokio::spawn(replica_sync_loop(
        Arc::clone(&inner),
        watch_rx,
    )));

    tracing::info!(broker = config.id, %addr, peers = config.peers.len(), "broker listening");

    Ok(RunningBroker {
        addr,
        inner,
        shutdown,
        tasks,
    })
}

/// Periodically brings lagging followers up to date.
///
/// Without this, a broker that was down while the cluster was busy would only
/// catch up on the *next* produce to each partition - and if the workload has
/// gone quiet, never. This is the other half of "reconcile existing state once
/// the process comes back online".
async fn replica_sync_loop(broker: Arc<BrokerInner>, mut shutdown: watch::Receiver<bool>) {
    let interval = Duration::from_millis(broker.config.replica_sync_interval_ms.max(50));
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                for partition in broker.topics.led_partitions() {
                    let plan = ReplicationPlan {
                        topic: partition.topic.clone(),
                        partition: partition.id,
                        partition_count: partition.partition_count,
                        replication_factor: partition.replication_factor,
                        leader: broker.config.id,
                        replicas: partition.assignment.replicas.clone(),
                        leader_epoch: partition.assignment.epoch,
                        base_offset: partition.log.log_end_offset(),
                        leader_log_end: partition.log.log_end_offset(),
                        high_watermark: partition.log.high_watermark(),
                    };
                    broker.replicator.backfill(&plan).await;
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() { return; }
            }
        }
    }
}
