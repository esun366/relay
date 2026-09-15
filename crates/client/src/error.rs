use relay_protocol::{ConnectionError, ErrorCode};

pub type Result<T> = std::result::Result<T, ClientError>;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error(transparent)]
    Connection(#[from] ConnectionError),

    /// The broker answered, and the answer was a refusal.
    #[error("broker returned {code:?}: {message}")]
    Broker { code: ErrorCode, message: String },

    #[error("no broker in {0:?} could be reached")]
    NoBrokerReachable(Vec<String>),

    #[error("unknown topic '{0}' - create it first, or enable auto_create_topics on the broker")]
    UnknownTopic(String),

    #[error("broker sent a {got} response to a {expected} request")]
    UnexpectedResponse { expected: &'static str, got: &'static str },

    #[error("gave up after {attempts} attempts: {last}")]
    RetriesExhausted { attempts: usize, last: Box<ClientError> },
}

impl ClientError {
    /// Whether retrying the same request could plausibly succeed.
    ///
    /// This is the distinction that makes an idempotent producer safe to retry:
    /// a transient failure gets another attempt with the *same* sequence
    /// number, so a duplicate append is impossible even if the first attempt
    /// actually landed.
    pub fn is_retriable(&self) -> bool {
        match self {
            ClientError::Connection(_) | ClientError::NoBrokerReachable(_) => true,
            ClientError::Broker { code, .. } => matches!(
                code,
                ErrorCode::NotLeader | ErrorCode::NotEnoughReplicas | ErrorCode::Internal
            ),
            ClientError::RetriesExhausted { last, .. } => last.is_retriable(),
            _ => false,
        }
    }

    /// True when the cached view of who leads what is out of date.
    pub fn needs_metadata_refresh(&self) -> bool {
        matches!(
            self,
            ClientError::Broker { code: ErrorCode::NotLeader, .. }
                | ClientError::Connection(_)
                | ClientError::NoBrokerReachable(_)
        )
    }
}
