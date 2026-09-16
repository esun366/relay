//! Three-broker cluster tests: system design #2, where each partition has its
//! own leader.
//!
//! These assert the properties the design is chosen for - traffic spreading
//! across brokers, failures staying isolated to one partition, concurrent
//! writes to different partitions - plus the resiliency requirements:
//! committed data reaching replicas, writes surviving a broker loss, and a
//! restarted broker reconciling.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use relay_broker::config::BrokerConfig;
use relay_broker::RunningBroker;
use relay_client::{Client, Consumer, ConsumerConfig, Producer, ProducerConfig};
use relay_protocol::{Acks, IsolationLevel, Record, Request, Response};
use support::*;

async fn start_all(configs: &[BrokerConfig]) -> Vec<RunningBroker> {
    let mut brokers = Vec::new();
    for config in configs {
        brokers.push(relay_broker::start(config.clone()).await.expect("broker failed to start"));
    }
    brokers
}

async fn stop_all(brokers: Vec<RunningBroker>) {
    for broker in brokers {
        broker.shutdown().await;
    }
}

/// The headline property of design #2: leadership is spread, so no single
/// broker is the write bottleneck.
#[tokio::test]
async fn each_partition_gets_its_own_leader() {
    let configs = cluster_configs(3, None);
    let brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 6, 3).await.unwrap();

    let metadata = client.metadata().await.unwrap();
    let topic = metadata.topics.iter().find(|t| t.name == "orders").unwrap();

    let leaders: BTreeSet<u32> = topic.partitions.iter().map(|p| p.leader).collect();
    assert_eq!(
        leaders,
        BTreeSet::from([1, 2, 3]),
        "all three brokers should lead at least one partition, got {leaders:?}"
    );

    for partition in &topic.partitions {
        assert_eq!(partition.replicas.len(), 3, "replication factor 3 means 3 replicas");
        assert!(
            partition.replicas.contains(&partition.leader),
            "the leader must hold a replica"
        );
    }

    stop_all(brokers).await;
}

/// Every broker computes the same assignment independently, with no
/// coordination - so asking any of them gives the same answer.
#[tokio::test]
async fn every_broker_reports_the_same_layout() {
    let configs = cluster_configs(3, None);
    let brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 6, 3).await.unwrap();

    let mut views = Vec::new();
    for config in &configs {
        let connection = relay_protocol::Connection::new(&config.listen_addr);
        let response = connection
            .call(&Request::Metadata { topic: Some("orders".into()) })
            .await
            .unwrap();
        let Response::Metadata(metadata) = response else { panic!("expected metadata") };
        let topic = metadata.topics.iter().find(|t| t.name == "orders").unwrap();
        views.push(
            topic
                .partitions
                .iter()
                .map(|p| (p.id, p.leader))
                .collect::<BTreeMap<_, _>>(),
        );
    }

    assert!(
        views.windows(2).all(|w| w[0] == w[1]),
        "brokers disagreed about who leads what: {views:?}"
    );

    stop_all(brokers).await;
}

/// Writes must go to the partition's own leader. A broker that does not lead it
/// refuses and says who does, which is what lets the client re-route.
#[tokio::test]
async fn a_non_leader_refuses_a_produce_and_names_the_leader() {
    let configs = cluster_configs(3, None);
    let brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 6, 3).await.unwrap();

    let metadata = client.metadata().await.unwrap();
    let topic = metadata.topics.iter().find(|t| t.name == "orders").unwrap();
    let partition = &topic.partitions[0];

    let wrong = configs
        .iter()
        .find(|c| c.id != partition.leader)
        .expect("some broker does not lead partition 0");

    let connection = relay_protocol::Connection::new(&wrong.listen_addr);
    let response = connection
        .call(&Request::Produce {
            topic: "orders".into(),
            partition: Some(partition.id),
            acks: Acks::Leader,
            batch: relay_protocol::RecordBatch::new(vec![Record::new("BUY 1 AAPL")]),
        })
        .await
        .unwrap();

    match response {
        Response::Error { code, message } => {
            assert_eq!(code, relay_protocol::ErrorCode::NotLeader);
            assert!(
                message.contains(&partition.leader.to_string()),
                "the refusal should name the real leader, got: {message}"
            );
        }
        other => panic!("a non-leader should refuse a produce, got {other:?}"),
    }

    stop_all(brokers).await;
}

/// "Traffic spreads naturally across brokers" - assert it actually does.
#[tokio::test]
async fn write_traffic_spreads_across_every_broker() {
    let configs = cluster_configs(3, None);
    let brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 6, 3).await.unwrap();

    let producer = Producer::new(client.clone(), ProducerConfig::default());
    for i in 0..300 {
        producer
            .send("orders", Record::with_key(format!("ACCT-{i}"), format!("BUY {i}")))
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();

    let metadata = client.refresh_metadata().await.unwrap();
    let topic = metadata.topics.iter().find(|t| t.name == "orders").unwrap();

    let mut written_per_leader: BTreeMap<u32, u64> = BTreeMap::new();
    for partition in &topic.partitions {
        *written_per_leader.entry(partition.leader).or_default() += partition.log_end_offset;
    }

    assert_eq!(written_per_leader.len(), 3, "every broker should have taken writes");
    for (broker, written) in &written_per_leader {
        assert!(*written > 0, "broker {broker} led a partition but took no writes");
    }

    let total: u64 = written_per_leader.values().sum();
    assert_eq!(total, 300, "every record should be accounted for exactly once");

    stop_all(brokers).await;
}

/// Concurrent writes to different partitions proceed in parallel, and every
/// record is durable and readable afterwards.
#[tokio::test]
async fn concurrent_producers_all_land() {
    let configs = cluster_configs(3, None);
    let brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 6, 3).await.unwrap();

    let mut tasks = Vec::new();
    for producer_index in 0..4 {
        let producer = Producer::new(client.clone(), ProducerConfig::default());
        tasks.push(tokio::spawn(async move {
            for n in 0..100 {
                producer
                    .send(
                        "orders",
                        Record::with_key(format!("P{producer_index}-{n}"), format!("order {n}")),
                    )
                    .await?;
            }
            producer.flush().await?;
            Ok::<_, relay_client::ClientError>(())
        }));
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }

    let mut consumer = Consumer::subscribe(
        client,
        "orders",
        ConsumerConfig { max_wait: Duration::from_millis(200), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    let mut total = 0;
    loop {
        let messages = consumer.poll().await.unwrap();
        if messages.is_empty() {
            break;
        }
        total += messages.len();
    }
    assert_eq!(total, 400, "all four producers' records should be readable");

    stop_all(brokers).await;
}

/// Consistency: a record acknowledged under `Acks::Quorum` is on a majority at
/// ack time, and reaches every replica shortly after.
#[tokio::test]
async fn committed_records_reach_every_replica() {
    let configs = cluster_configs(3, None);
    let brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 3, 3).await.unwrap();

    let producer = Producer::new(
        client.clone(),
        ProducerConfig { acks: Acks::Quorum, ..ProducerConfig::default() },
    );
    for i in 0..30 {
        producer.send_now("orders", Record::new(format!("order {i}"))).await.unwrap();
    }

    let metadata = client.refresh_metadata().await.unwrap();
    let topic = metadata.topics.iter().find(|t| t.name == "orders").unwrap();

    for partition in &topic.partitions {
        let expected = partition.log_end_offset;
        if expected == 0 {
            continue;
        }
        for config in &configs {
            let addr = config.listen_addr.clone();
            let partition_id = partition.id;
            let caught_up = eventually(Duration::from_secs(5), || {
                let addr = addr.clone();
                async move {
                    let response =
                        fetch_direct(&addr, "orders", partition_id, 0, IsolationLevel::ReadUncommitted).await;
                    matches!(response, Response::Fetch { ref records, .. } if records.len() as u64 == expected)
                }
            })
            .await;
            assert!(
                caught_up,
                "broker {} should hold all {expected} records of partition {partition_id}",
                config.id
            );
        }
    }

    stop_all(brokers).await;
}

/// Resiliency: the cluster keeps accepting writes with one broker down, because
/// a quorum of three is two.
#[tokio::test]
async fn writes_continue_with_one_broker_down() {
    // Pin every leader to broker 1 so the test can kill a known follower.
    let configs = with_single_leader(cluster_configs(3, None), 1);
    let mut brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 2, 3).await.unwrap();

    let producer = Producer::new(
        client.clone(),
        ProducerConfig { acks: Acks::Quorum, ..ProducerConfig::default() },
    );
    producer.send_now("orders", Record::new("before the failure")).await.unwrap();

    // Take broker 3 down. Leader (1) plus broker 2 still form a majority.
    let victim = brokers.pop().expect("three brokers were started");
    victim.shutdown().await;

    for i in 0..10 {
        producer
            .send_now("orders", Record::new(format!("during the failure {i}")))
            .await
            .unwrap_or_else(|e| panic!("write {i} should still succeed with 2 of 3 brokers up: {e}"));
    }

    stop_all(brokers).await;
}

/// Resiliency: "the system should survive the termination of a process, and
/// reconcile existing state once the process comes back online."
#[tokio::test]
async fn a_restarted_broker_backfills_what_it_missed() {
    let dir = tempfile::tempdir().unwrap();
    let configs = with_single_leader(cluster_configs(3, Some(dir.path())), 1);
    let mut brokers = start_all(&configs).await;

    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    client.create_topic("orders", 1, 3).await.unwrap();

    let producer = Producer::new(
        client.clone(),
        ProducerConfig { acks: Acks::Quorum, ..ProducerConfig::default() },
    );
    for i in 0..10 {
        producer.send_now("orders", Record::new(format!("before {i}"))).await.unwrap();
    }

    // Broker 3 goes away and misses the next 40 records entirely.
    let victim_config = configs[2].clone();
    let victim = brokers.pop().expect("three brokers were started");
    victim.shutdown().await;

    for i in 0..40 {
        producer.send_now("orders", Record::new(format!("while down {i}"))).await.unwrap();
    }

    // It comes back with a log 40 records behind the leader.
    let restarted = relay_broker::start(victim_config.clone()).await.unwrap();

    let addr = victim_config.listen_addr.clone();
    let recovered = eventually(Duration::from_secs(10), || {
        let addr = addr.clone();
        async move {
            let response = fetch_direct(&addr, "orders", 0, 0, IsolationLevel::ReadUncommitted).await;
            matches!(response, Response::Fetch { ref records, .. } if records.len() == 50)
        }
    })
    .await;

    assert!(
        recovered,
        "the restarted broker should backfill all 50 records from the leader"
    );

    brokers.push(restarted);
    stop_all(brokers).await;
}

/// Durability across a full cluster restart: nothing acknowledged is lost.
#[tokio::test]
async fn the_whole_cluster_can_restart_without_losing_data() {
    let dir = tempfile::tempdir().unwrap();
    let configs = cluster_configs(3, Some(dir.path()));

    {
        let brokers = start_all(&configs).await;
        let client = Client::connect(bootstrap(&configs)).await.unwrap();
        client.create_topic("orders", 3, 3).await.unwrap();

        let producer = Producer::new(
            client,
            ProducerConfig { acks: Acks::Quorum, ..ProducerConfig::default() },
        );
        for i in 0..60 {
            producer.send_now("orders", Record::new(format!("order {i}"))).await.unwrap();
        }
        stop_all(brokers).await;
    }

    let brokers = start_all(&configs).await;
    let client = Client::connect(bootstrap(&configs)).await.unwrap();
    let mut consumer = Consumer::subscribe(
        client,
        "orders",
        ConsumerConfig { max_wait: Duration::from_millis(300), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    let mut total = 0;
    loop {
        let messages = consumer.poll().await.unwrap();
        if messages.is_empty() {
            break;
        }
        total += messages.len();
    }

    assert_eq!(total, 60, "every acknowledged record should survive a full cluster restart");
    stop_all(brokers).await;
}
