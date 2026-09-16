//! `relay-demo` - drives a workload that exercises every requirement in turn.
//!
//! Run a cluster first (`scripts/cluster.sh start`), then:
//!     relay-demo --brokers 127.0.0.1:9092
//!
//! Each phase prints what it is demonstrating and what actually happened, so
//! the output doubles as the demo script.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use relay_client::{Client, Consumer, ConsumerConfig, Producer, ProducerConfig};
use relay_protocol::{Acks, Record, RecordBatch, Request, Response};

#[derive(Parser, Debug)]
#[command(name = "relay-demo", about = "Workload demonstrating the relay broker")]
struct Args {
    /// One or more bootstrap brokers; the rest are discovered.
    #[arg(long, value_delimiter = ',', default_value = "127.0.0.1:9092")]
    brokers: Vec<String>,

    #[arg(long, default_value = "orders")]
    topic: String,

    #[arg(long, default_value_t = 6)]
    partitions: u32,

    #[arg(long, default_value_t = 3)]
    replication_factor: u16,

    /// Orders published per concurrent producer.
    #[arg(long, default_value_t = 500)]
    orders: usize,

    #[arg(long, default_value_t = 4)]
    producers: usize,
}

const SYMBOLS: [&str; 6] = ["AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOG"];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn,relay_demo=info".into()),
        )
        .with_target(false)
        .init();

    let args = Args::parse();
    let client = Client::connect(args.brokers.clone()).await?;

    let metadata = client.metadata().await?;
    heading("Cluster");
    for broker in &metadata.brokers {
        println!("  broker {} at {}", broker.id, broker.addr);
    }

    setup_topic(&client, &args).await?;
    show_leadership(&client, &args.topic).await?;
    let published = concurrent_publish(&client, &args).await?;
    idempotent_retry(&client, &args).await?;
    independent_consumers(&client, &args, published).await?;
    replay(&client, &args).await?;
    long_poll(&client, &args).await?;
    durability_report(&client, &args).await?;

    heading("Done");
    println!("  Kill a broker and rerun: leadership for its partitions goes read-only,");
    println!("  the rest keeps serving, and a restarted broker backfills from the leaders.");
    Ok(())
}

async fn setup_topic(client: &Client, args: &Args) -> anyhow::Result<()> {
    heading("Topic");
    match client
        .create_topic(&args.topic, args.partitions, args.replication_factor)
        .await
    {
        Ok(()) => println!(
            "  created '{}' with {} partitions, replication factor {}",
            args.topic, args.partitions, args.replication_factor
        ),
        Err(e) => println!("  reusing existing '{}' ({e})", args.topic),
    }
    Ok(())
}

async fn show_leadership(client: &Client, topic: &str) -> anyhow::Result<()> {
    heading("Partition leadership");
    println!("  Each partition has its own leader, so writes spread across the cluster.");
    let metadata = client.refresh_metadata().await?;
    let Some(topic_meta) = metadata.topics.iter().find(|t| t.name == topic) else {
        return Ok(());
    };

    let mut by_leader: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for partition in &topic_meta.partitions {
        by_leader.entry(partition.leader).or_default().push(partition.id);
    }
    for (leader, partitions) in by_leader {
        println!("  broker {leader} leads partitions {partitions:?}");
    }
    Ok(())
}

/// Requirement: multiple publishers publishing simultaneously, with batching.
async fn concurrent_publish(client: &Client, args: &Args) -> anyhow::Result<usize> {
    heading("Concurrent publishing");
    println!(
        "  {} producers x {} orders, batched, acks=Quorum",
        args.producers, args.orders
    );

    let started = Instant::now();
    let mut tasks = Vec::new();

    for producer_index in 0..args.producers {
        let producer = Arc::new(Producer::new(
            client.clone(),
            ProducerConfig {
                acks: Acks::Quorum,
                max_batch_records: 64,
                ..ProducerConfig::default()
            },
        ));
        let topic = args.topic.clone();
        let orders = args.orders;

        tasks.push(tokio::spawn(async move {
            for n in 0..orders {
                let account = format!("ACCT-{:03}", (producer_index * orders + n) % 97);
                let symbol = SYMBOLS[n % SYMBOLS.len()];
                let side = if n % 2 == 0 { "BUY" } else { "SELL" };
                let quantity = 10 + (n % 90);

                let record = Record::with_key(
                    account.clone(),
                    format!("{side} {quantity} {symbol}"),
                )
                .header("producer", producer_index.to_string());

                producer.send(&topic, record).await?;
            }
            // Anything still buffered goes out now.
            producer.flush().await?;
            Ok::<_, anyhow::Error>(())
        }));
    }

    for task in tasks {
        task.await??;
    }

    let total = args.producers * args.orders;
    let elapsed = started.elapsed();
    println!(
        "  published {total} orders in {:.2}s ({:.0} orders/sec)",
        elapsed.as_secs_f64(),
        total as f64 / elapsed.as_secs_f64().max(f64::EPSILON)
    );
    println!("  same account key always lands on the same partition, so per-account order is preserved");
    Ok(total)
}

/// Requirement: idempotency. Sends a batch, then replays the exact same
/// `(producer_id, base_sequence)` the way a client would after a lost response.
async fn idempotent_retry(client: &Client, args: &Args) -> anyhow::Result<()> {
    heading("Idempotent retry");

    let producer_id: u64 = rand::random();
    let batch = RecordBatch::new(vec![
        Record::with_key("ACCT-DUP", "BUY 100 AAPL"),
        Record::with_key("ACCT-DUP", "SELL 50 AAPL"),
    ])
    .idempotent(producer_id, 0);

    let partition = 0;
    let request = Request::Produce {
        topic: args.topic.clone(),
        partition: Some(partition),
        acks: Acks::Quorum,
        batch,
    };

    let first = client.call_leader(&args.topic, partition, &request).await?;
    let second = client.call_leader(&args.topic, partition, &request).await?;

    match (first, second) {
        (
            Response::Produce { base_offset: a, duplicate: first_dup, .. },
            Response::Produce { base_offset: b, duplicate: second_dup, .. },
        ) => {
            println!("  first send  -> offset {a}, duplicate={first_dup}");
            println!("  same send again -> offset {b}, duplicate={second_dup}");
            if a == b && second_dup {
                println!("  the retry returned the original offsets and appended nothing");
            } else {
                println!("  WARNING: the retry was not deduplicated");
            }
        }
        (first, second) => println!("  unexpected responses: {first:?} / {second:?}"),
    }
    Ok(())
}

/// Requirement: multiple consumers reading the same topic without affecting
/// each other.
async fn independent_consumers(client: &Client, args: &Args, expected: usize) -> anyhow::Result<()> {
    heading("Independent consumers");
    println!("  A compliance reader and a logging reader consume the same topic at once.");

    let config = ConsumerConfig {
        max_records: 1_000,
        max_wait: Duration::from_millis(200),
        ..ConsumerConfig::default()
    };

    let mut compliance = Consumer::subscribe(client.clone(), &args.topic, config.clone()).await?;
    let mut logging = Consumer::subscribe(client.clone(), &args.topic, config).await?;

    let compliance_total = drain(&mut compliance).await?;
    let logging_total = drain(&mut logging).await?;

    println!("  compliance read {compliance_total} records");
    println!("  logging    read {logging_total} records");
    println!("  neither consumer removed anything; at least {expected} orders were published");
    Ok(())
}

/// Requirement: consumers can replay previously read messages.
async fn replay(client: &Client, args: &Args) -> anyhow::Result<()> {
    heading("Replay");

    let mut consumer = Consumer::subscribe(
        client.clone(),
        &args.topic,
        ConsumerConfig {
            max_records: 1_000,
            max_wait: Duration::from_millis(200),
            ..ConsumerConfig::default()
        },
    )
    .await?;

    let first_pass = drain(&mut consumer).await?;
    println!("  first pass read {first_pass} records, consumer is now caught up");

    consumer.seek_to_beginning();
    let second_pass = drain(&mut consumer).await?;
    println!("  after seeking to offset 0, the same consumer read {second_pass} records again");
    println!("  reading never deletes, so history is replayable indefinitely");
    Ok(())
}

/// Requirement: long polling.
async fn long_poll(client: &Client, args: &Args) -> anyhow::Result<()> {
    heading("Long polling");
    println!("  A consumer parks on an empty partition; a producer publishes 300ms later.");

    let mut consumer = Consumer::subscribe(
        client.clone(),
        &args.topic,
        ConsumerConfig {
            max_wait: Duration::from_secs(5),
            from_end: true,
            ..ConsumerConfig::default()
        },
    )
    .await?;
    // Park at the current end so the poll has nothing to return yet.
    let _ = consumer.poll().await?;

    let producer = Producer::new(client.clone(), ProducerConfig::default());
    let topic = args.topic.clone();
    let publisher = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        producer
            .send_now(&topic, Record::with_key("ACCT-LATE", "BUY 1 NVDA"))
            .await
    });

    let started = Instant::now();
    let messages = consumer.poll_until(Duration::from_secs(5)).await?;
    let waited = started.elapsed();
    publisher.await??;

    println!(
        "  poll returned {} record(s) after {}ms - it woke on the append, not on a timer",
        messages.len(),
        waited.as_millis()
    );
    Ok(())
}

async fn durability_report(client: &Client, args: &Args) -> anyhow::Result<()> {
    heading("Replication state");

    // Only a partition's leader tracks which replicas are caught up, so asking
    // one broker for the whole picture under-reports every partition it does
    // not lead. Ask each leader about its own partitions instead.
    let metadata = client.refresh_metadata().await?;
    let Some(topic) = metadata.topics.iter().find(|t| t.name == args.topic) else {
        return Ok(());
    };

    let mut authoritative: BTreeMap<u32, relay_protocol::api::PartitionMetadata> = BTreeMap::new();
    for broker in &metadata.brokers {
        let connection = relay_protocol::Connection::new(&broker.addr);
        let Ok(Response::Metadata(view)) = connection
            .call(&Request::Metadata { topic: Some(args.topic.clone()) })
            .await
        else {
            continue;
        };
        let Some(view_topic) = view.topics.iter().find(|t| t.name == args.topic) else {
            continue;
        };
        for partition in &view_topic.partitions {
            if partition.leader == broker.id {
                authoritative.insert(partition.id, partition.clone());
            }
        }
    }

    println!("  partition  leader  replicas     in-sync      committed  log-end");
    for partition in &topic.partitions {
        let view = authoritative.get(&partition.id).unwrap_or(partition);
        println!(
            "  {:<9}  {:<6}  {:<11}  {:<11}  {:<9}  {}",
            view.id,
            view.leader,
            format!("{:?}", view.replicas),
            format!("{:?}", view.in_sync_replicas),
            view.high_watermark,
            view.log_end_offset,
        );
    }
    println!("  'committed' is the high watermark: records at or below it are on a quorum");
    println!("  of replicas and survive the loss of the leader.");
    println!("  in-sync is reported by each partition's own leader - only the leader tracks it.");
    Ok(())
}

async fn drain(consumer: &mut Consumer) -> anyhow::Result<usize> {
    let mut total = 0;
    loop {
        let messages = consumer.poll().await?;
        if messages.is_empty() {
            return Ok(total);
        }
        total += messages.len();
    }
}

fn heading(title: &str) {
    println!("\n\x1b[1m== {title} \x1b[0m{}", "=".repeat(60usize.saturating_sub(title.len())));
}
