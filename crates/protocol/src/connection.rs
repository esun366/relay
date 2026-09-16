//! A request/response connection to a broker.
//!
//! Used by clients and by brokers talking to their peers - an inter-broker
//! connection is not special. Connects lazily, reconnects once on a failed
//! exchange (an idle connection the peer has closed is routine, not an error),
//! and serializes requests behind a mutex so pairing a response with its
//! request needs no correlation id.
//!
//! Extension point: pipelining. Add a request id to every frame, keep a map of
//! in-flight requests, and this mutex goes away.

use std::fmt;

use tokio::net::TcpStream;
use tokio::sync::Mutex;

use crate::api::{Request, Response};
use crate::frame::{read_frame, write_frame};

#[derive(Debug, thiserror::Error)]
pub enum ConnectionError {
    #[error("could not reach {addr}: {source}")]
    Connect {
        addr: String,
        #[source]
        source: std::io::Error,
    },
    #[error("protocol error talking to {addr}: {source}")]
    Protocol {
        addr: String,
        #[source]
        source: crate::error::ProtocolError,
    },
    #[error("{addr} closed the connection mid-request")]
    Closed { addr: String },
}

pub struct Connection {
    addr: String,
    stream: Mutex<Option<TcpStream>>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection").field("addr", &self.addr).finish()
    }
}

impl Connection {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            stream: Mutex::new(None),
        }
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Sends a request and waits for its response.
    ///
    /// Cancel-safe: the socket is *moved out* of the cache for the duration of
    /// the exchange and only put back after a complete response. If the caller
    /// drops this future partway - which a consumer racing several long polls
    /// does routinely - the socket is dropped with it rather than being handed
    /// to the next caller with an unread response still in flight.
    pub async fn call(&self, request: &Request) -> Result<Response, ConnectionError> {
        let mut guard = self.stream.lock().await;
        let mut last_error = None;

        for _ in 0..2 {
            let mut stream = match guard.take() {
                Some(stream) => stream,
                None => {
                    let stream = TcpStream::connect(&self.addr).await.map_err(|source| {
                        ConnectionError::Connect {
                            addr: self.addr.clone(),
                            source,
                        }
                    })?;
                    let _ = stream.set_nodelay(true);
                    stream
                }
            };

            match Self::exchange(&mut stream, request).await {
                Ok(Some(response)) => {
                    *guard = Some(stream);
                    return Ok(response);
                }
                // In both failure cases `stream` is dropped here, so nothing
                // half-used is ever cached.
                Ok(None) => {
                    last_error = Some(ConnectionError::Closed {
                        addr: self.addr.clone(),
                    });
                }
                Err(source) => {
                    last_error = Some(ConnectionError::Protocol {
                        addr: self.addr.clone(),
                        source,
                    });
                }
            }
        }

        Err(last_error.expect("loop records an error before falling through"))
    }

    async fn exchange(
        stream: &mut TcpStream,
        request: &Request,
    ) -> Result<Option<Response>, crate::error::ProtocolError> {
        write_frame(stream, request).await?;
        read_frame::<_, Response>(stream).await
    }

    /// Drops the underlying socket so the next call reconnects. Useful after a
    /// `NotLeader` response, when the cached topology is stale anyway.
    pub async fn reset(&self) {
        *self.stream.lock().await = None;
    }
}

/// A small pool of connections to one broker.
///
/// Why this exists: a [`Connection`] serializes requests, and a consumer's long
/// poll can legitimately hold one open for tens of seconds. Sharing a single
/// socket would let that poll block every other request to the same broker -
/// including the very produce that would have woken it, which deadlocks until
/// the poll times out.
///
/// So each in-flight request checks out its own socket and returns it
/// afterwards. Idle sockets are capped; beyond that, extras are dropped rather
/// than kept warm.
#[derive(Debug)]
pub struct ConnectionPool {
    addr: String,
    idle: std::sync::Mutex<Vec<Connection>>,
    max_idle: usize,
}

impl ConnectionPool {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            idle: std::sync::Mutex::new(Vec::new()),
            max_idle: 8,
        }
    }

    pub fn with_max_idle(addr: impl Into<String>, max_idle: usize) -> Self {
        Self {
            max_idle: max_idle.max(1),
            ..Self::new(addr)
        }
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Cancel-safe, like [`Connection::call`]: a connection is only returned to
    /// the pool once its exchange has completed. Drop this future mid-request
    /// and the connection is discarded rather than pooled.
    pub async fn call(&self, request: &Request) -> Result<Response, ConnectionError> {
        let connection = self.checkout();
        let result = connection.call(request).await;
        // A connection that errored has already dropped its socket, so putting
        // it back just means the next user reconnects. That is fine, and
        // cheaper than tearing the pool entry down.
        self.checkin(connection);
        result
    }

    fn checkout(&self) -> Connection {
        self.idle
            .lock()
            .expect("connection pool mutex poisoned")
            .pop()
            .unwrap_or_else(|| Connection::new(self.addr.clone()))
    }

    fn checkin(&self, connection: Connection) {
        let mut idle = self.idle.lock().expect("connection pool mutex poisoned");
        if idle.len() < self.max_idle {
            idle.push(connection);
        }
    }
}
