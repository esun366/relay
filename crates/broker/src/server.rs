//! The TCP front door.
//!
//! One task per connection, each reading frames in a loop. Clients and peer
//! brokers speak the same protocol on the same port, so there is nothing
//! special about an inter-broker connection.

use std::sync::Arc;

use relay_protocol::frame::{read_frame, write_frame};
use relay_protocol::{Request, Response};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::handler;
use crate::BrokerInner;

pub async fn serve(
    listener: TcpListener,
    broker: Arc<BrokerInner>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, peer)) => {
                        let _ = stream.set_nodelay(true);
                        let broker = Arc::clone(&broker);
                        let shutdown = shutdown.clone();
                        tokio::spawn(async move {
                            if let Err(e) = connection(stream, broker, shutdown).await {
                                tracing::debug!(%peer, error = %e, "connection ended");
                            }
                        });
                    }
                    Err(e) => {
                        // A per-connection accept failure (fd limit, for
                        // instance) should not take the broker down.
                        tracing::warn!(error = %e, "accept failed");
                    }
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    tracing::info!("listener shutting down");
                    return;
                }
            }
        }
    }
}

async fn connection(
    mut stream: TcpStream,
    broker: Arc<BrokerInner>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    loop {
        let request = tokio::select! {
            frame = read_frame::<_, Request>(&mut stream) => frame?,
            _ = shutdown.changed() => {
                if *shutdown.borrow() { return Ok(()); }
                continue;
            }
        };

        let Some(request) = request else {
            return Ok(()); // clean disconnect
        };

        let response = handler::handle(&broker, request).await;
        write_frame(&mut stream, &response).await?;
    }
}

/// Shape of a response for logging without dumping record payloads.
pub fn describe(response: &Response) -> &'static str {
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
