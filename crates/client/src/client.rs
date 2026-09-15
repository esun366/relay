//! Cluster connection: metadata caching and leader-aware routing.

use std::collections::HashMap;
use std::sync::Arc;

use relay_protocol::api::{ClusterMetadata, PartitionMetadata};
use relay_protocol::{BrokerId, ConnectionPool, PartitionId, Request, Response};
use tokio::sync::RwLock;

use crate::error::{ClientError, Result};

/// A handle onto the cluster. Cheap to clone - clones share one connection
/// pool and one metadata cache.
#[derive(Clone, Debug)]
pub struct Client {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    seeds: Vec<String>,
    /// A pool per broker, opened on first use.
    connections: RwLock<HashMap<BrokerId, Arc<ConnectionPool>>>,
    /// Connections to the bootstrap addresses, used before (and whenever) we
    /// have no usable metadata.
    seed_connections: Vec<Arc<ConnectionPool>>,
    metadata: RwLock<Option<ClusterMetadata>>,
}

impl Client {
    /// Connects to the cluster and loads its layout. `seeds` only needs to
    /// contain one reachable broker; the rest are discovered.
    pub async fn connect(seeds: Vec<String>) -> Result<Self> {
        if seeds.is_empty() {
            return Err(ClientError::NoBrokerReachable(seeds));
        }
        let client = Self {
            inner: Arc::new(Inner {
                seed_connections: seeds.iter().map(|addr| Arc::new(ConnectionPool::new(addr.clone()))).collect(),
                seeds,
                connections: RwLock::new(HashMap::new()),
                metadata: RwLock::new(None),
            }),
        };
        client.refresh_metadata().await?;
        Ok(client)
    }

    /// Sends a request to any reachable broker. Used for metadata and topic
    /// administration, which any broker can answer.
    pub async fn call_any(&self, request: &Request) -> Result<Response> {
        let known: Vec<Arc<ConnectionPool>> = {
            let connections = self.inner.connections.read().await;
            connections.values().cloned().collect()
        };

        for connection in known.iter().chain(self.inner.seed_connections.iter()) {
            match connection.call(request).await {
                Ok(response) => return Ok(response),
                Err(e) => {
                    tracing::debug!(addr = connection.addr(), error = %e, "broker unreachable, trying the next one");
                }
            }
        }
        Err(ClientError::NoBrokerReachable(self.inner.seeds.clone()))
    }

    /// Sends a request to the broker that currently leads `topic-partition`.
    pub async fn call_leader(&self, topic: &str, partition: PartitionId, request: &Request) -> Result<Response> {
        let leader = self.leader_for(topic, partition).await?;
        let connection = self.connection_to(leader).await?;
        Ok(connection.call(request).await?)
    }

    /// Sends a request to any broker holding a replica of `topic-partition`,
    /// preferring the leader. Reads do not need the leader, so a fetch can be
    /// served by a follower - which spreads read load and keeps reads working
    /// while a leader is down.
    pub async fn call_replica(&self, topic: &str, partition: PartitionId, request: &Request) -> Result<Response> {
        let meta = self.partition_metadata(topic, partition).await?;
        let mut candidates = vec![meta.leader];
        candidates.extend(meta.in_sync_replicas.iter().copied().filter(|id| *id != meta.leader));

        let mut last = None;
        for id in candidates {
            let Ok(connection) = self.connection_to(id).await else { continue };
            match connection.call(request).await {
                Ok(response) => return Ok(response),
                Err(e) => last = Some(ClientError::from(e)),
            }
        }
        Err(last.unwrap_or_else(|| ClientError::NoBrokerReachable(self.inner.seeds.clone())))
    }

    pub async fn refresh_metadata(&self) -> Result<ClusterMetadata> {
        let response = self.call_any(&Request::Metadata { topic: None }).await?;
        let metadata = match response {
            Response::Metadata(metadata) => metadata,
            other => return Err(unexpected("metadata", &other)),
        };

        {
            let mut connections = self.inner.connections.write().await;
            for broker in &metadata.brokers {
                connections
                    .entry(broker.id)
                    .or_insert_with(|| Arc::new(ConnectionPool::new(broker.addr.clone())));
            }
        }
        *self.inner.metadata.write().await = Some(metadata.clone());
        Ok(metadata)
    }

    pub async fn metadata(&self) -> Result<ClusterMetadata> {
        if let Some(metadata) = self.inner.metadata.read().await.clone() {
            return Ok(metadata);
        }
        self.refresh_metadata().await
    }

    pub async fn create_topic(&self, topic: &str, partitions: PartitionId, replication_factor: u16) -> Result<()> {
        let request = Request::CreateTopic {
            topic: topic.to_string(),
            partitions,
            replication_factor,
        };
        match self.call_any(&request).await? {
            Response::Ok => {
                self.refresh_metadata().await?;
                Ok(())
            }
            Response::Error { code, message } => Err(ClientError::Broker { code, message }),
            other => Err(unexpected("ok", &other)),
        }
    }

    pub async fn partition_count(&self, topic: &str) -> Result<PartitionId> {
        Ok(self.topic_metadata(topic).await?.len() as PartitionId)
    }

    pub async fn leader_for(&self, topic: &str, partition: PartitionId) -> Result<BrokerId> {
        Ok(self.partition_metadata(topic, partition).await?.leader)
    }

    async fn topic_metadata(&self, topic: &str) -> Result<Vec<PartitionMetadata>> {
        if let Some(metadata) = self.inner.metadata.read().await.as_ref() {
            if let Some(found) = metadata.topics.iter().find(|t| t.name == topic) {
                return Ok(found.partitions.clone());
            }
        }
        // The topic may have been created since we last looked.
        let metadata = self.refresh_metadata().await?;
        metadata
            .topics
            .iter()
            .find(|t| t.name == topic)
            .map(|t| t.partitions.clone())
            .ok_or_else(|| ClientError::UnknownTopic(topic.to_string()))
    }

    async fn partition_metadata(&self, topic: &str, partition: PartitionId) -> Result<PartitionMetadata> {
        self.topic_metadata(topic)
            .await?
            .into_iter()
            .find(|p| p.id == partition)
            .ok_or_else(|| ClientError::Broker {
                code: relay_protocol::ErrorCode::UnknownPartition,
                message: format!("topic '{topic}' has no partition {partition}"),
            })
    }

    async fn connection_to(&self, broker: BrokerId) -> Result<Arc<ConnectionPool>> {
        if let Some(connection) = self.inner.connections.read().await.get(&broker) {
            return Ok(Arc::clone(connection));
        }
        self.refresh_metadata().await?;
        self.inner
            .connections
            .read()
            .await
            .get(&broker)
            .cloned()
            .ok_or_else(|| ClientError::NoBrokerReachable(self.inner.seeds.clone()))
    }
}

pub(crate) fn unexpected(expected: &'static str, got: &Response) -> ClientError {
    ClientError::UnexpectedResponse {
        expected,
        got: describe(got),
    }
}

pub(crate) fn describe(response: &Response) -> &'static str {
    match response {
        Response::Ok => "ok",
        Response::Handshake { .. } => "handshake",
        Response::Metadata(_) => "metadata",
        Response::Topics(_) => "topics",
        Response::Produce { .. } => "produce",
        Response::Fetch { .. } => "fetch",
        Response::Offset { .. } => "offset",
        Response::ReplicateAck { .. } => "replicate-ack",
        Response::ReplicateMismatch { .. } => "replicate-mismatch",
        Response::Error { .. } => "error",
    }
}
