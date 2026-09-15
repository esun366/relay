//! Producer and consumer for the relay broker.
//!
//! The client is topology-aware on purpose: it fetches cluster metadata, works
//! out which broker leads each partition, and sends each batch straight there.
//! That is what turns "three brokers" into three brokers actually sharing the
//! write load rather than one leader fronting the other two.
//!
//! ```no_run
//! # async fn example() -> anyhow::Result<()> {
//! use relay_client::{Client, Producer, ProducerConfig, Consumer, ConsumerConfig};
//! use relay_protocol::Record;
//!
//! let client = Client::connect(vec!["127.0.0.1:9092".into()]).await?;
//! let producer = Producer::new(client.clone(), ProducerConfig::default());
//! producer.send("orders", Record::with_key("ACCT-1", "BUY 100 AAPL")).await?;
//! producer.flush().await?;
//!
//! let mut consumer = Consumer::subscribe(client, "orders", ConsumerConfig::default()).await?;
//! for message in consumer.poll().await? {
//!     println!("{}-{} @ {}", message.topic, message.partition, message.offset);
//! }
//! # Ok(()) }
//! ```

pub mod client;
pub mod consumer;
pub mod error;
pub mod producer;

pub use client::Client;
pub use consumer::{Consumer, ConsumerConfig, Message};
pub use error::{ClientError, Result};
pub use producer::{Producer, ProducerConfig, RecordMetadata};
