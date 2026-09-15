//! Value <-> bytes.
//!
//! JSON today because it makes the demo and any tcpdump readable. Everything
//! goes through these two functions, so switching to bincode/protobuf is a
//! two-line change plus a [`crate::PROTOCOL_VERSION`] bump.

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::error::ProtocolError;

pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, ProtocolError> {
    serde_json::to_vec(value).map_err(|e| ProtocolError::Malformed(e.to_string()))
}

pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ProtocolError> {
    serde_json::from_slice(bytes).map_err(|e| ProtocolError::Malformed(e.to_string()))
}
