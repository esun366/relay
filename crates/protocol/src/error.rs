use serde::{Deserialize, Serialize};

/// Stable, serializable error codes. Clients branch on these; the human string
/// that travels alongside is for logs only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorCode {
    UnknownTopic,
    UnknownPartition,
    TopicAlreadyExists,
    /// This broker is not the leader for the requested partition. The client is
    /// expected to refresh metadata and retry against the leader.
    NotLeader,
    /// The request was accepted by the leader but not enough replicas acked,
    /// so it was not committed and consumers will not see it.
    NotEnoughReplicas,
    /// Requested offset is below the log start (compacted/truncated away) or
    /// beyond the end of the log.
    OffsetOutOfRange,
    /// Idempotent producer sent a sequence number that skips ahead; the batch
    /// before it was lost and must be retried first.
    OutOfOrderSequence,
    InvalidRequest,
    ProtocolVersionMismatch,
    StorageFailure,
    Internal,
}

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("malformed frame: {0}")]
    Malformed(String),
    #[error("frame of {size} bytes exceeds the {max} byte limit")]
    FrameTooLarge { size: u32, max: u32 },
    #[error("peer closed the connection")]
    Closed,
}
