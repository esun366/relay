//! `relay-broker` - runs one broker process.
//!
//! Either point it at a config file:
//!     relay-broker --config config/broker-1.json
//! or assemble one from flags:
//!     relay-broker --id 1 --listen 127.0.0.1:9092 \
//!                  --peer 2=127.0.0.1:9093 --peer 3=127.0.0.1:9094 \
//!                  --data-dir data/broker-1

use std::path::PathBuf;

use clap::Parser;
use relay_broker::config::{AssignmentStrategy, BrokerConfig, PeerConfig};
use relay_protocol::{BrokerId, PartitionId};

#[derive(Parser, Debug)]
#[command(name = "relay-broker", about = "A broker node for the relay message broker")]
struct Args {
    /// Load configuration from a JSON file. Flags below still override it.
    #[arg(long)]
    config: Option<PathBuf>,

    /// This broker's id. Must be unique and stable across restarts - it is what
    /// partition assignment is computed from.
    #[arg(long)]
    id: Option<BrokerId>,

    #[arg(long)]
    listen: Option<String>,

    /// Another broker, as `id=host:port`. Repeat for each peer.
    #[arg(long = "peer", value_parser = parse_peer)]
    peers: Vec<PeerConfig>,

    /// Directory for partition logs. Omit to run entirely in memory.
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Default partition count for auto-created topics.
    #[arg(long)]
    partitions: Option<PartitionId>,

    /// Skip the fsync before acknowledging. Faster, and no longer durable.
    #[arg(long)]
    no_sync: bool,

    /// Put every partition leader on this broker (design #1) instead of
    /// spreading leadership (design #2).
    #[arg(long)]
    single_leader: Option<BrokerId>,
}

fn parse_peer(raw: &str) -> Result<PeerConfig, String> {
    let (id, addr) = raw
        .split_once('=')
        .ok_or_else(|| format!("expected `id=host:port`, got `{raw}`"))?;
    Ok(PeerConfig {
        id: id.trim().parse().map_err(|_| format!("`{id}` is not a broker id"))?,
        addr: addr.trim().to_string(),
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,relay_broker=info".into()),
        )
        .with_target(false)
        .init();

    let args = Args::parse();
    let mut config = match &args.config {
        Some(path) => BrokerConfig::load(path)?,
        None => BrokerConfig::default(),
    };

    if let Some(id) = args.id {
        config.id = id;
    }
    if let Some(listen) = args.listen {
        config.listen_addr = listen;
    }
    if !args.peers.is_empty() {
        config.peers = args.peers;
    }
    if let Some(data_dir) = args.data_dir {
        config.data_dir = Some(data_dir);
    }
    if let Some(partitions) = args.partitions {
        config.default_partitions = partitions;
    }
    if args.no_sync {
        config.sync_on_append = false;
    }
    if let Some(broker) = args.single_leader {
        config.assignment = AssignmentStrategy::SingleLeader { broker };
    }

    if config.data_dir.is_none() {
        tracing::warn!("no --data-dir: running in memory, nothing survives a restart");
    }
    if !config.sync_on_append {
        tracing::warn!("--no-sync: acknowledged writes may be lost on power failure");
    }

    let broker = relay_broker::start(config).await?;
    tracing::info!(addr = %broker.addr, "ready");

    tokio::signal::ctrl_c().await?;
    tracing::info!("shutting down");
    broker.shutdown().await;
    Ok(())
}
