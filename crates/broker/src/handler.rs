//! Request dispatch: one function per API verb.
//!
//! Adding a feature to the broker generally means adding a variant to
//! [`Request`] and a match arm here.

use std::sync::Arc;
use std::time::Duration;

use relay_protocol::api::{BrokerInfo, ClusterMetadata, PartitionMetadata, TopicMetadata};
use relay_protocol::{
    Acks, ErrorCode, IsolationLevel, Offset, PartitionId, RecordBatch, Request, Response,
    StoredRecord,
};

use crate::cluster::PartitionAssignment;
use crate::idempotence::Verdict;
use crate::replication::ReplicationPlan;
use crate::topic::{Partition, TopicError};
use crate::BrokerInner;

pub async fn handle(broker: &Arc<BrokerInner>, request: Request) -> Response {
    match request {
        Request::Handshake { protocol_version } => handshake(broker, protocol_version),
        Request::Metadata { topic } => metadata(broker, topic.as_deref()),
        Request::ListTopics => Response::Topics(topic_metadata(broker, None)),
        Request::CreateTopic { topic, partitions, replication_factor } => {
            create_topic(broker, &topic, partitions, replication_factor).await
        }
        Request::SyncTopic { topic, partitions, replication_factor } => {
            sync_topic(broker, &topic, partitions, replication_factor)
        }
        Request::Produce { topic, partition, acks, batch } => {
            produce(broker, &topic, partition, acks, batch).await
        }
        Request::Fetch { topic, partition, offset, max_records, max_wait_ms, isolation } => {
            fetch(broker, &topic, partition, offset, max_records, max_wait_ms, isolation).await
        }
        Request::CommitOffset { group, topic, partition, offset } => {
            broker.groups.commit(&group, &topic, partition, offset);
            Response::Ok
        }
        Request::FetchOffset { group, topic, partition } => Response::Offset {
            offset: broker.groups.fetch(&group, &topic, partition),
        },
        Request::Replicate { topic, partition, base_offset, leader_epoch, records, high_watermark } => {
            replicate(broker, &topic, partition, base_offset, leader_epoch, records, high_watermark)
        }
        Request::Truncate { topic, partition, offset, leader_epoch } => {
            truncate(broker, &topic, partition, offset, leader_epoch)
        }
    }
}

fn handshake(broker: &Arc<BrokerInner>, protocol_version: u16) -> Response {
    if protocol_version != relay_protocol::PROTOCOL_VERSION {
        return Response::error(
            ErrorCode::ProtocolVersionMismatch,
            format!(
                "broker speaks protocol {}, client speaks {protocol_version}",
                relay_protocol::PROTOCOL_VERSION
            ),
        );
    }
    Response::Handshake {
        protocol_version: relay_protocol::PROTOCOL_VERSION,
        broker_id: broker.config.id,
    }
}

// ---------------------------------------------------------------- produce

async fn produce(
    broker: &Arc<BrokerInner>,
    topic_name: &str,
    partition_id: Option<PartitionId>,
    acks: Acks,
    batch: RecordBatch,
) -> Response {
    if batch.is_empty() {
        return Response::error(ErrorCode::InvalidRequest, "produce batch is empty");
    }

    let topic = match broker.topics.get_or_create(topic_name) {
        Ok(topic) => topic,
        Err(e) => return topic_error(e),
    };

    // A client that knows the layout picks the partition so it can talk
    // straight to the leader; otherwise we apply the same rule here.
    let partition_id = partition_id.unwrap_or_else(|| {
        let key = batch.records.first().and_then(|r| r.key.as_deref());
        broker.partitioner.partition(key, topic.partition_count())
    });

    let Some(partition) = topic.partition(partition_id).cloned() else {
        return Response::error(
            ErrorCode::UnknownPartition,
            format!("topic '{topic_name}' has no partition {partition_id}"),
        );
    };

    if !partition.is_leader(broker.config.id) {
        return Response::error(
            ErrorCode::NotLeader,
            format!(
                "broker {} does not lead {topic_name}-{partition_id}; leader is {}",
                broker.config.id, partition.assignment.leader
            ),
        );
    }

    // Idempotency check happens before the append and while we still hold the
    // produce lock, so two concurrent retries cannot both slip through.
    let _guard = partition_produce_lock(&partition).await;

    if let (Some(producer_id), Some(base_sequence)) = (batch.producer_id, batch.base_sequence) {
        match partition.idempotence.check(producer_id, base_sequence, batch.len()) {
            Verdict::Append => {}
            Verdict::Duplicate { base_offset, last_offset } => {
                tracing::debug!(
                    topic = %topic_name, partition = partition_id, producer_id, base_sequence,
                    "recognized a duplicate batch; not appending"
                );
                // The batch is already in our log. If it was committed, answer
                // with the offsets from the original append. If the first
                // attempt appended but failed to reach a quorum, finish that
                // job now - appending a second copy would be exactly the
                // duplicate order idempotency exists to prevent.
                if partition.log.high_watermark() > last_offset {
                    return Response::Produce {
                        topic: topic_name.to_string(),
                        partition: partition_id,
                        base_offset,
                        last_offset,
                        duplicate: true,
                    };
                }
                return recommit(
                    broker,
                    &partition,
                    topic_name,
                    partition_id,
                    base_offset,
                    last_offset,
                    acks,
                )
                .await;
            }
            Verdict::OutOfOrder { expected } => {
                return Response::error(
                    ErrorCode::OutOfOrderSequence,
                    format!("expected sequence {expected}, got {base_sequence}"),
                );
            }
        }
    }

    let (base_offset, last_offset) = match partition.log.append(&batch.records) {
        Ok(offsets) => offsets,
        Err(e) => return Response::error(ErrorCode::StorageFailure, e.to_string()),
    };

    // Record the append as soon as it is in the log, *before* the ack check.
    // If replication then falls short of the quorum, the client retries - and
    // this entry is what makes that retry recognizable. Recording it only on
    // full success would let the retry append a second copy of a batch that is
    // already sitting in the log.
    if let (Some(producer_id), Some(base_sequence)) = (batch.producer_id, batch.base_sequence) {
        partition
            .idempotence
            .commit(producer_id, base_sequence, batch.len(), base_offset, last_offset);
    }

    let appended: Vec<StoredRecord> = batch
        .records
        .iter()
        .enumerate()
        .map(|(i, record)| StoredRecord {
            offset: base_offset + i as Offset,
            record: record.clone(),
        })
        .collect();

    let plan = plan_for(&partition, base_offset, broker.config.id);
    let required = required_acks(acks, &partition.assignment);

    let acked = if matches!(acks, Acks::None) {
        // Fire and forget: the record is in the leader's log, replication
        // happens on the sync task's next pass.
        partition.notify_appended();
        0
    } else {
        broker.replicator.replicate(&plan, &appended).await
    };

    if acked < required {
        // The records are in our log but uncommitted: the high watermark does
        // not move, so no `ReadCommitted` consumer will ever see them, and a
        // leader change can truncate them away.
        return Response::error(
            ErrorCode::NotEnoughReplicas,
            format!("{acked} of {required} required replicas acknowledged"),
        );
    }

    if !matches!(acks, Acks::None) {
        partition.commit_up_to(last_offset + 1);
    }

    Response::Produce {
        topic: topic_name.to_string(),
        partition: partition_id,
        base_offset,
        last_offset,
        duplicate: false,
    }
}

/// Finishes a batch that was appended but never committed, because its first
/// attempt fell short of the required acks.
///
/// Re-replicates the exact range already in the log rather than appending
/// anything new, so a retry can complete a half-finished write without ever
/// producing a second copy.
#[allow(clippy::too_many_arguments)]
async fn recommit(
    broker: &Arc<BrokerInner>,
    partition: &Arc<Partition>,
    topic_name: &str,
    partition_id: PartitionId,
    base_offset: Offset,
    last_offset: Offset,
    acks: Acks,
) -> Response {
    let count = (last_offset - base_offset + 1) as usize;
    let records = match partition.log.read(base_offset, count) {
        Ok(records) => records,
        Err(e) => return Response::error(ErrorCode::StorageFailure, e.to_string()),
    };

    let plan = plan_for(partition, base_offset, broker.config.id);
    let required = required_acks(acks, &partition.assignment);
    let acked = broker.replicator.replicate(&plan, &records).await;

    if acked < required {
        return Response::error(
            ErrorCode::NotEnoughReplicas,
            format!("{acked} of {required} required replicas acknowledged on retry"),
        );
    }

    tracing::debug!(
        topic = %topic_name, partition = partition_id, base_offset, last_offset,
        "completed replication for a batch that was appended but uncommitted"
    );
    partition.commit_up_to(last_offset + 1);

    Response::Produce {
        topic: topic_name.to_string(),
        partition: partition_id,
        base_offset,
        last_offset,
        duplicate: true,
    }
}

/// Serializes produces to one partition.
///
/// Offsets are assigned inside `log.append`, so appends are already atomic; the
/// lock exists so that the *idempotency check* and the append cannot interleave
/// between two retries of the same batch. Different partitions never contend,
/// which is what keeps a multi-partition topic parallel.
async fn partition_produce_lock(partition: &Arc<Partition>) -> tokio::sync::MutexGuard<'_, ()> {
    partition.produce_lock.lock().await
}

fn required_acks(acks: Acks, assignment: &PartitionAssignment) -> usize {
    match acks {
        Acks::None => 0,
        Acks::Leader => 1,
        Acks::Quorum => assignment.quorum_size(),
    }
}

fn plan_for(partition: &Arc<Partition>, base_offset: Offset, leader: relay_protocol::BrokerId) -> ReplicationPlan {
    ReplicationPlan {
        topic: partition.topic.clone(),
        partition: partition.id,
        partition_count: partition.partition_count,
        replication_factor: partition.replication_factor,
        leader,
        replicas: partition.assignment.replicas.clone(),
        leader_epoch: partition.assignment.epoch,
        base_offset,
        leader_log_end: partition.log.log_end_offset(),
        high_watermark: partition.log.high_watermark(),
    }
}

// ------------------------------------------------------------------ fetch

#[allow(clippy::too_many_arguments)]
async fn fetch(
    broker: &Arc<BrokerInner>,
    topic_name: &str,
    partition_id: PartitionId,
    offset: Offset,
    max_records: usize,
    max_wait_ms: u64,
    isolation: IsolationLevel,
) -> Response {
    let partition = match broker.topics.partition(topic_name, partition_id) {
        Ok(partition) => partition,
        Err(e) => return topic_error(e),
    };

    // Any broker holding a replica can serve reads, leader or not - which is
    // the point of replication beyond durability. Consumers hold their own
    // cursor, so two consumers reading the same partition never interfere.
    let wait = Duration::from_millis(max_wait_ms.min(broker.config.max_fetch_wait_ms));
    if partition.visible_end(isolation) <= offset {
        partition.wait_for_data(offset, wait, isolation).await;
    }

    let visible_end = partition.visible_end(isolation);
    if offset > visible_end {
        // Asking past the end is a client bug worth surfacing; asking exactly
        // at the end is just being caught up.
        return Response::error(
            ErrorCode::OffsetOutOfRange,
            format!("offset {offset} is beyond the readable end {visible_end}"),
        );
    }

    let budget = max_records.min((visible_end - offset) as usize);
    let records = match partition.log.read(offset, budget) {
        Ok(records) => records,
        Err(relay_storage::LogError::OffsetOutOfRange { requested, start, end }) => {
            return Response::error(
                ErrorCode::OffsetOutOfRange,
                format!("offset {requested} is outside the log range {start}..{end}"),
            )
        }
        Err(e) => return Response::error(ErrorCode::StorageFailure, e.to_string()),
    };

    let next_offset = records.last().map(|r| r.offset + 1).unwrap_or(offset);
    Response::Fetch {
        topic: topic_name.to_string(),
        partition: partition_id,
        records,
        next_offset,
        high_watermark: partition.log.high_watermark(),
    }
}

// ------------------------------------------------------------ replication

fn replicate(
    broker: &Arc<BrokerInner>,
    topic_name: &str,
    partition_id: PartitionId,
    base_offset: Offset,
    leader_epoch: u64,
    records: Vec<StoredRecord>,
    high_watermark: Offset,
) -> Response {
    // A follower may receive replicated data for a topic it has never heard of,
    // because it was down when the topic was created. It must NOT auto-create:
    // it does not know the partition count, and a wrong guess produces a log
    // that silently cannot accept the partitions it invented away. Refusing
    // makes the leader send the real layout first.
    let Some(topic) = broker.topics.get(topic_name) else {
        return Response::error(
            ErrorCode::UnknownTopic,
            format!("broker {} does not have topic '{topic_name}' yet", broker.config.id),
        );
    };
    let Some(partition) = topic.partition(partition_id).cloned() else {
        return Response::error(
            ErrorCode::UnknownPartition,
            format!("topic '{topic_name}' has no partition {partition_id}"),
        );
    };

    if leader_epoch < partition.assignment.epoch {
        return Response::error(
            ErrorCode::NotLeader,
            format!("stale leader epoch {leader_epoch}, current is {}", partition.assignment.epoch),
        );
    }

    let log_end = partition.log.log_end_offset();
    if base_offset != log_end {
        // Not an error - this is the signal the leader uses to work out whether
        // to backfill us or tell us to truncate.
        return Response::ReplicateMismatch { follower_log_end: log_end };
    }

    if !records.is_empty() {
        if let Err(e) = partition.log.append_at(base_offset, &records) {
            return Response::error(ErrorCode::StorageFailure, e.to_string());
        }
    }

    // Followers learn the committed point from the leader, one round behind.
    // Never past what we actually hold.
    partition.commit_up_to(high_watermark.min(partition.log.log_end_offset()));

    Response::ReplicateAck {
        follower_log_end: partition.log.log_end_offset(),
    }
}

fn truncate(
    broker: &Arc<BrokerInner>,
    topic_name: &str,
    partition_id: PartitionId,
    offset: Offset,
    leader_epoch: u64,
) -> Response {
    let partition = match broker.topics.partition(topic_name, partition_id) {
        Ok(partition) => partition,
        Err(e) => return topic_error(e),
    };
    if leader_epoch < partition.assignment.epoch {
        return Response::error(ErrorCode::NotLeader, "stale leader epoch");
    }
    match partition.log.truncate_to(offset) {
        Ok(()) => {
            tracing::warn!(topic = %topic_name, partition = partition_id, offset, "truncated to the leader's offset");
            Response::Ok
        }
        Err(e) => Response::error(ErrorCode::StorageFailure, e.to_string()),
    }
}

// -------------------------------------------------------------- metadata

/// Client-facing topic creation.
///
/// The broker that receives this acts as the coordinator for the request: it
/// creates the topic locally, then pushes the layout to every peer. Without the
/// fan-out, other brokers would only learn of the topic when replication
/// reached them - and would have to guess its partition count, which is the one
/// thing a replica must never do.
///
/// The fan-out is best effort. A broker that is down misses it and is repaired
/// on the replication path (`teach_topic`), so an unreachable peer does not
/// fail the create.
async fn create_topic(
    broker: &Arc<BrokerInner>,
    name: &str,
    partitions: PartitionId,
    replication_factor: u16,
) -> Response {
    if let Err(e) = broker.topics.create(name, partitions, replication_factor) {
        return topic_error(e);
    }

    if let Some(peers) = broker.peers.as_ref() {
        let request = Request::SyncTopic {
            topic: name.to_string(),
            partitions,
            replication_factor,
        };
        for (peer, result) in peers.broadcast(&request).await {
            match result {
                Ok(Response::Ok) => {}
                Ok(Response::Error { code, message }) => {
                    tracing::warn!(peer, ?code, %message, topic = %name, "peer refused the topic layout");
                }
                Ok(other) => {
                    tracing::warn!(peer, response = ?other, topic = %name, "unexpected reply to a topic sync");
                }
                Err(e) => {
                    tracing::warn!(
                        peer, error = %e, topic = %name,
                        "peer unreachable during topic creation; it will be repaired when replication reaches it"
                    );
                }
            }
        }
    }

    Response::Ok
}

/// Peer-to-peer topic creation. Idempotent, and never fanned out further.
fn sync_topic(
    broker: &Arc<BrokerInner>,
    name: &str,
    partitions: PartitionId,
    replication_factor: u16,
) -> Response {
    match broker.topics.ensure(name, partitions, replication_factor) {
        Ok(_) => Response::Ok,
        Err(e) => topic_error(e),
    }
}

fn metadata(broker: &Arc<BrokerInner>, topic: Option<&str>) -> Response {
    let brokers = {
        let mut brokers: Vec<BrokerInfo> = broker
            .cluster
            .addresses()
            .iter()
            .map(|(id, addr)| BrokerInfo { id: *id, addr: addr.clone() })
            .collect();
        brokers.sort_by_key(|b| b.id);
        brokers
    };

    Response::Metadata(ClusterMetadata {
        brokers,
        topics: topic_metadata(broker, topic),
        controller: Some(broker.config.id),
    })
}

fn topic_metadata(broker: &Arc<BrokerInner>, only: Option<&str>) -> Vec<TopicMetadata> {
    broker
        .topics
        .list()
        .into_iter()
        .filter(|t| only.is_none_or(|name| t.name == name))
        .map(|topic| TopicMetadata {
            name: topic.name.clone(),
            partitions: topic
                .partitions
                .iter()
                .map(|partition| {
                    let plan = plan_for(partition, partition.log.log_end_offset(), partition.assignment.leader);
                    PartitionMetadata {
                        id: partition.id,
                        leader: partition.assignment.leader,
                        replicas: partition.assignment.replicas.clone(),
                        in_sync_replicas: broker.replicator.in_sync(&plan),
                        leader_epoch: partition.assignment.epoch,
                        high_watermark: partition.log.high_watermark(),
                        log_end_offset: partition.log.log_end_offset(),
                    }
                })
                .collect(),
        })
        .collect()
}

fn topic_error(error: TopicError) -> Response {
    let code = match &error {
        TopicError::UnknownTopic(_) => ErrorCode::UnknownTopic,
        TopicError::UnknownPartition { .. } => ErrorCode::UnknownPartition,
        TopicError::AlreadyExists(_) => ErrorCode::TopicAlreadyExists,
        TopicError::ShapeConflict { .. } => ErrorCode::InvalidRequest,
        TopicError::NoPartitions => ErrorCode::InvalidRequest,
        TopicError::Storage(_) | TopicError::Io(_) => ErrorCode::StorageFailure,
    };
    Response::error(code, error.to_string())
}
