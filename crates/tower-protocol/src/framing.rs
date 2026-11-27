//! Newline-delimited JSON frames on Tower's local socket, with the size
//! limits both ends enforce.

use crate::{MAX_FRAME_BYTES, MAX_RESPONSE_BYTES};
use serde::Serialize;
use std::io;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// Read one request frame, as the daemon does, bounding allocation before
/// an entire newline-free request is in memory. `None` at a clean end.
pub async fn read_frame<R: AsyncBufRead + Unpin>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let frame = read_bounded(reader, crate::MAX_ACP_ENVELOPE_BYTES).await?;
    if let Some(bytes) = &frame
        && bytes.len() > MAX_FRAME_BYTES
    {
        let value: serde_json::Value = serde_json::from_slice(bytes).map_err(io::Error::other)?;
        if bytes.len() > crate::frame_limit(value["method"].as_str().unwrap_or("")) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RPC frame exceeds limit",
            ));
        }
    }
    Ok(frame)
}
/// Read one response or event frame, as a client does. `None` at a clean end.
pub async fn read_response<R: AsyncBufRead + Unpin>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    read_bounded(reader, MAX_RESPONSE_BYTES).await
}
async fn read_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
        let bytes = reader.fill_buf().await?;
        if bytes.is_empty() {
            return if out.is_empty() {
                Ok(None)
            } else {
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "incomplete RPC frame",
                ))
            };
        }
        let end = bytes.iter().position(|b| *b == b'\n');
        let take = end.map_or(bytes.len(), |i| i + 1);
        if out.len() + take > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RPC frame exceeds limit",
            ));
        }
        out.extend_from_slice(&bytes[..take]);
        reader.consume(take);
        if end.is_some() {
            return Ok(Some(out));
        }
    }
}
/// Write `value` as one frame.
pub async fn write_frame<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
) -> io::Result<()> {
    let mut out = serde_json::to_vec(value).map_err(io::Error::other)?;
    out.push(b'\n');
    if out.len() > MAX_RESPONSE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RPC result exceeds limit",
        ));
    }
    tokio::time::timeout(std::time::Duration::from_secs(5), writer.write_all(&out))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "RPC write timed out"))??;
    Ok(())
}
