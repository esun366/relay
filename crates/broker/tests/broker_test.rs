//! End-to-end tests for a single broker: the publish/read/replay contract.

mod support;

use std::time::Duration;

use relay_broker::config::BrokerConfig;
use relay_client::{Client, Consumer, ConsumerConfig, Producer, ProducerConfig};
use relay_protocol::{Acks, Record, RecordBatch, Request, Response};
use support::*;

fn single_broker(data_dir: Option<std::path::PathBuf>) -> BrokerConfig {
    BrokerConfig {
        id: 1,
        listen_addr: format!("127.0.0.1:{}", free_port()),
        peers: Vec::new(),
        data_dir,
        default_partitions: 3,
        default_replication_factor: 1,
        ..BrokerConfig::default()
    }
}

#[tokio::test]
async fn publishes_and_reads_back() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 3, 1).await.unwrap();

    let producer = Producer::new(client.clone(), ProducerConfig::default());
    for i in 0..50 {
        producer
            .send("orders", Record::with_key(format!("ACCT-{i}"), format!("BUY {i}")))
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();

    let mut consumer = Consumer::subscribe(client, "orders", ConsumerConfig::default())
        .await
        .unwrap();
    let mut total = 0;
    while !consumer.poll().await.unwrap().is_empty() {
        total = consumer.positions().values().sum::<u64>() as usize;
    }
    assert_eq!(total, 50, "every published record should be readable");

    broker.shutdown().await;
}

#[tokio::test]
async fn a_key_always_lands_on_the_same_partition() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 6, 1).await.unwrap();

    let producer = Producer::new(client.clone(), ProducerConfig::default());
    let mut partitions = Vec::new();
    for i in 0..10 {
        let meta = producer
            .send_now("orders", Record::with_key("ACCT-42", format!("order {i}")))
            .await
            .unwrap();
        partitions.push(meta.partition);
    }

    assert!(
        partitions.windows(2).all(|w| w[0] == w[1]),
        "one key must map to one partition, got {partitions:?}"
    );

    broker.shutdown().await;
}

#[tokio::test]
async fn two_consumers_do_not_affect_each_other() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 2, 1).await.unwrap();

    let producer = Producer::new(client.clone(), ProducerConfig::default());
    for i in 0..20 {
        producer.send_now("orders", Record::new(format!("order {i}"))).await.unwrap();
    }

    let config = ConsumerConfig {
        max_wait: Duration::from_millis(100),
        ..ConsumerConfig::default()
    };
    let mut first = Consumer::subscribe(client.clone(), "orders", config.clone()).await.unwrap();
    let mut second = Consumer::subscribe(client, "orders", config).await.unwrap();

    let first_total = drain(&mut first).await;
    let second_total = drain(&mut second).await;

    assert_eq!(first_total, 20);
    assert_eq!(second_total, 20, "reading is non-destructive, so the second consumer sees everything too");

    broker.shutdown().await;
}

#[tokio::test]
async fn a_consumer_can_replay_from_the_beginning() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();

    let producer = Producer::new(client.clone(), ProducerConfig::default());
    for i in 0..15 {
        producer.send_now("orders", Record::new(format!("order {i}"))).await.unwrap();
    }

    let mut consumer = Consumer::subscribe(
        client,
        "orders",
        ConsumerConfig { max_wait: Duration::from_millis(100), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    assert_eq!(drain(&mut consumer).await, 15);
    assert_eq!(drain(&mut consumer).await, 0, "a caught-up consumer reads nothing new");

    consumer.seek_to_beginning();
    assert_eq!(drain(&mut consumer).await, 15, "replay returns the full history");

    broker.shutdown().await;
}

#[tokio::test]
async fn a_retried_batch_is_not_appended_twice() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();

    let batch = RecordBatch::new(vec![Record::new("BUY 100 AAPL"), Record::new("SELL 50 AAPL")])
        .idempotent(7777, 0);
    let request = Request::Produce {
        topic: "orders".into(),
        partition: Some(0),
        acks: Acks::Leader,
        batch,
    };

    let first = client.call_leader("orders", 0, &request).await.unwrap();
    let second = client.call_leader("orders", 0, &request).await.unwrap();

    let (Response::Produce { base_offset: a, duplicate: a_dup, .. }, Response::Produce { base_offset: b, duplicate: b_dup, .. }) =
        (first, second)
    else {
        panic!("expected two produce responses");
    };

    assert_eq!(a, b, "the retry must report the offsets from the original append");
    assert!(!a_dup);
    assert!(b_dup, "the second send must be flagged as a duplicate");

    // And the log really does hold one copy.
    let response = fetch_direct(
        &broker.addr.to_string(),
        "orders",
        0,
        0,
        relay_protocol::IsolationLevel::ReadCommitted,
    )
    .await;
    let Response::Fetch { records, .. } = response else { panic!("expected a fetch response") };
    assert_eq!(records.len(), 2, "the log should hold one copy of the batch");

    broker.shutdown().await;
}

#[tokio::test]
async fn a_long_poll_wakes_on_append_rather_than_on_the_timer() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 1, 1).await.unwrap();

    let mut consumer = Consumer::subscribe(
        client.clone(),
        "orders",
        ConsumerConfig { max_wait: Duration::from_secs(10), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    let producer = Producer::new(client, ProducerConfig::default());
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        producer.send_now("orders", Record::new("late order")).await.unwrap();
    });

    let started = std::time::Instant::now();
    let messages = consumer.poll().await.unwrap();
    let waited = started.elapsed();

    assert_eq!(messages.len(), 1);
    assert!(
        waited < Duration::from_secs(5),
        "the poll should return as soon as the record lands, took {waited:?}"
    );

    broker.shutdown().await;
}

#[tokio::test]
async fn an_empty_partition_returns_after_the_wait_expires() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("quiet", 1, 1).await.unwrap();

    let mut consumer = Consumer::subscribe(
        client,
        "quiet",
        ConsumerConfig { max_wait: Duration::from_millis(250), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    let started = std::time::Instant::now();
    assert!(consumer.poll().await.unwrap().is_empty());
    assert!(started.elapsed() >= Duration::from_millis(200), "it should actually have waited");

    broker.shutdown().await;
}

/// Consistency requirement: an acknowledged message survives the process dying.
#[tokio::test]
async fn acknowledged_records_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let config = single_broker(Some(dir.path().join("broker-1")));
    let addr = config.listen_addr.clone();

    {
        let broker = relay_broker::start(config.clone()).await.unwrap();
        let client = Client::connect(vec![addr.clone()]).await.unwrap();
        client.create_topic("orders", 2, 1).await.unwrap();

        let producer = Producer::new(
            client,
            ProducerConfig { acks: Acks::Leader, ..ProducerConfig::default() },
        );
        for i in 0..30 {
            producer.send_now("orders", Record::new(format!("order {i}"))).await.unwrap();
        }
        // Simulates the process going away: no flush, no graceful drain beyond
        // the fsync each append already did.
        broker.shutdown().await;
    }

    let broker = relay_broker::start(config).await.unwrap();
    let client = Client::connect(vec![addr]).await.unwrap();
    let mut consumer = Consumer::subscribe(
        client,
        "orders",
        ConsumerConfig { max_wait: Duration::from_millis(100), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    assert_eq!(drain(&mut consumer).await, 30, "every acknowledged record should come back");
    broker.shutdown().await;
}

/// Regression: a long poll must return as soon as ANY partition has data.
///
/// The bug this guards against polled every partition and waited for all of
/// them, so one record arriving instantly was withheld until every other
/// partition timed out - long polling silently became "always wait the
/// maximum" on any topic with more than one partition.
#[tokio::test]
async fn a_long_poll_returns_as_soon_as_any_partition_has_data() {
    let broker = relay_broker::start(single_broker(None)).await.unwrap();
    let client = Client::connect(vec![broker.addr.to_string()]).await.unwrap();
    client.create_topic("orders", 8, 1).await.unwrap();

    let mut consumer = Consumer::subscribe(
        client.clone(),
        "orders",
        ConsumerConfig { max_wait: Duration::from_secs(10), ..ConsumerConfig::default() },
    )
    .await
    .unwrap();

    let producer = Producer::new(client, ProducerConfig::default());
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        // One record, so seven of the eight partitions stay empty and would
        // each hold the poll open for the full ten seconds.
        producer.send_now("orders", Record::with_key("ACCT-1", "late order")).await.unwrap();
    });

    let started = std::time::Instant::now();
    let messages = consumer.poll().await.unwrap();
    let waited = started.elapsed();

    assert_eq!(messages.len(), 1);
    assert!(
        waited < Duration::from_secs(2),
        "the poll should return on the first record, not wait for the idle partitions (took {waited:?})"
    );

    broker.shutdown().await;
}

async fn drain(consumer: &mut Consumer) -> usize {
    let mut total = 0;
    loop {
        let messages = consumer.poll().await.unwrap();
        if messages.is_empty() {
            return total;
        }
        total += messages.len();
    }
}
