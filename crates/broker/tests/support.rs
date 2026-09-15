//! Shared helpers for the integration tests.
//!
//! Each integration test binary compiles this module separately, so helpers
//! only some of them use look dead to the compiler.
#![allow(dead_code)]

use std::path::Path;

use relay_broker::config::{AssignmentStrategy, BrokerConfig, PeerConfig};
use relay_protocol::{BrokerId, Connection, IsolationLevel, Offset, PartitionId, Request, Response};

/// Grabs a port the OS says is free. There is a small race between closing the
/// listener and the broker binding it, which in practice does not bite on a
/// loopback test.
pub fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("no free port");
    listener.local_addr().expect("bound listener has an address").port()
}

/// Builds configs for an `n`-broker cluster, all pointed at each other.
pub fn cluster_configs(n: BrokerId, data_root: Option<&Path>) -> Vec<BrokerConfig> {
    let addresses: Vec<(BrokerId, String)> = (1..=n)
        .map(|id| (id, format!("127.0.0.1:{}", free_port())))
        .collect();

    addresses
        .iter()
        .map(|(id, addr)| BrokerConfig {
            id: *id,
            listen_addr: addr.clone(),
            peers: addresses
                .iter()
                .filter(|(peer, _)| peer != id)
                .map(|(peer, addr)| PeerConfig { id: *peer, addr: addr.clone() })
                .collect(),
            data_dir: data_root.map(|root| root.join(format!("broker-{id}"))),
            default_partitions: 3,
            default_replication_factor: n as u16,
            replication_timeout_ms: 2_000,
            replica_sync_interval_ms: 100,
            ..BrokerConfig::default()
        })
        .collect()
}

pub fn bootstrap(configs: &[BrokerConfig]) -> Vec<String> {
    configs.iter().map(|c| c.listen_addr.clone()).collect()
}

/// Reads straight from one specific broker, bypassing leader routing - the only
/// way to assert what a *particular* replica holds.
pub async fn fetch_direct(
    addr: &str,
    topic: &str,
    partition: PartitionId,
    offset: Offset,
    isolation: IsolationLevel,
) -> Response {
    let connection = Connection::new(addr);
    connection
        .call(&Request::Fetch {
            topic: topic.to_string(),
            partition,
            offset,
            max_records: 10_000,
            max_wait_ms: 0,
            isolation,
        })
        .await
        .expect("direct fetch failed")
}

/// Polls `condition` until it holds or the timeout expires. Replication is
/// asynchronous, so tests assert on convergence rather than on an instant.
pub async fn eventually<F, Fut>(timeout: std::time::Duration, mut condition: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if condition().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// A cluster where one nominated broker leads every partition, so tests can
/// kill a known follower.
pub fn with_single_leader(mut configs: Vec<BrokerConfig>, leader: BrokerId) -> Vec<BrokerConfig> {
    for config in &mut configs {
        config.assignment = AssignmentStrategy::SingleLeader { broker: leader };
    }
    configs
}
