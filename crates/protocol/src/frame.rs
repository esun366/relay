//! Length-prefixed framing: `u32` big-endian byte count, then the payload.
//!
//! TCP is a byte stream with no message boundaries, so the length prefix is
//! what lets a reader know where one request ends and the next begins. The size
//! cap keeps a malformed or hostile peer from making us allocate gigabytes.

use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::codec;
use crate::error::ProtocolError;

pub const MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024;

pub async fn write_frame<W, T>(writer: &mut W, value: &T) -> Result<(), ProtocolError>
where
    W: AsyncWrite + Unpin,
    T: Serialize + ?Sized,
{
    let payload = codec::encode(value)?;
    let len = u32::try_from(payload.len()).map_err(|_| ProtocolError::FrameTooLarge {
        size: u32::MAX,
        max: MAX_FRAME_BYTES,
    })?;
    if len > MAX_FRAME_BYTES {
        return Err(ProtocolError::FrameTooLarge {
            size: len,
            max: MAX_FRAME_BYTES,
        });
    }
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads one frame. `Ok(None)` means the peer closed cleanly between frames,
/// which is a normal disconnect rather than an error.
pub async fn read_frame<R, T>(reader: &mut R) -> Result<Option<T>, ProtocolError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }

    let len = u32::from_be_bytes(header);
    if len > MAX_FRAME_BYTES {
        return Err(ProtocolError::FrameTooLarge {
            size: len,
            max: MAX_FRAME_BYTES,
        });
    }

    let mut payload = vec![0u8; len as usize];
    reader.read_exact(&mut payload).await?;
    codec::decode(&payload).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::Request;

    #[tokio::test]
    async fn round_trips_a_request() {
        let mut buf = Vec::new();
        let sent = Request::Handshake {
            protocol_version: crate::PROTOCOL_VERSION,
        };
        write_frame(&mut buf, &sent).await.unwrap();

        let mut cursor = std::io::Cursor::new(buf);
        let got: Option<Request> = read_frame(&mut cursor).await.unwrap();
        assert!(matches!(got, Some(Request::Handshake { .. })));
    }

    #[tokio::test]
    async fn clean_eof_is_not_an_error() {
        let mut cursor = std::io::Cursor::new(Vec::new());
        let got: Option<Request> = read_frame(&mut cursor).await.unwrap();
        assert!(got.is_none());
    }
}
