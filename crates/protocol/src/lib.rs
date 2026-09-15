//! Wire protocol shared by brokers and clients.
//!
//! The protocol is deliberately small: a length-prefixed frame carrying a
//! serialized [`Request`] or [`Response`]. Everything that a new feature might
//! need to add lives in one of the two enums, so adding an API is a matter of
//! adding a variant and handling it in the broker.
//!
//! Layering:
//!   [`frame`]   - how bytes are put on the wire (length prefix)
//!   [`codec`]   - how a value becomes bytes (JSON today, swappable)
//!   [`record`]  - the unit of data stored in the log
//!   [`partition`] - which partition a record belongs to
//!   [`api`]     - the request/response surface
//!   [`connection`] - a reconnecting request/response socket

pub mod api;
pub mod codec;
pub mod connection;
pub mod error;
pub mod frame;
pub mod partition;
pub mod record;

pub use api::{Acks, IsolationLevel, Request, Response};
pub use connection::{Connection, ConnectionError, ConnectionPool};
pub use error::{ErrorCode, ProtocolError};
pub use partition::{DefaultPartitioner, Partitioner};
pub use record::{
    BrokerId, Offset, PartitionId, ProducerId, Record, RecordBatch, Sequence, StoredRecord,
};

/// Version of the wire protocol. Bump on any breaking change to [`api`];
/// the broker rejects a mismatch at handshake so a rolling upgrade fails loudly
/// instead of corrupting a log.
pub const PROTOCOL_VERSION: u16 = 1;
