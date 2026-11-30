//! Storage frame for L3 object bodies.
//!
//! S3 `If-Match` compares ETags, and an ETag is a hash of the body. Two writes of
//! identical content would therefore fence identically: a stale writer holding the
//! ETag of `X` could overwrite a later `X` (same-content double commit), or an
//! `X -> Y -> X` history could revive an old ETag (content ABA). Every stored body
//! is prefixed with a frame carrying a fresh random nonce, so every write has a
//! unique ETag.
//!
//! Layout: `MAGIC` (4 bytes) + nonce (16 bytes, UUIDv4) + content. Framed objects
//! carry the metadata marker [`FORMAT_KEY`]`=`[`FORMAT_V1`]; objects without it are
//! unframed and read as-is.

use bytes::{BufMut, Bytes, BytesMut};

/// Leading bytes of every framed body.
pub const MAGIC: [u8; 4] = *b"CDB\x01";
/// Frame prefix length: magic plus a 16-byte nonce.
pub const FRAME_LEN: usize = 20;
/// S3 metadata key marking a framed body.
pub const FORMAT_KEY: &str = "cambiumdb-format";
/// [`FORMAT_KEY`] value for the frame defined here.
pub const FORMAT_V1: &str = "1";

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("frame too short")]
    TooShort,
    #[error("bad frame magic")]
    BadMagic,
    /// The object's [`FORMAT_KEY`] names a format this build does not know.
    #[error("unknown storage format {0}")]
    UnknownFormat(String),
}

/// Frame `content` with a fresh nonce. Each call gives different bytes.
pub fn encode(content: &Bytes) -> Bytes {
    let mut out = BytesMut::with_capacity(FRAME_LEN + content.len());
    out.put_slice(&MAGIC);
    out.put_slice(uuid::Uuid::new_v4().as_bytes());
    out.put_slice(content);
    out.freeze()
}

/// Strip the frame from a stored body, without copying the content.
pub fn decode(stored: Bytes) -> Result<Bytes, FrameError> {
    if stored.len() < FRAME_LEN {
        return Err(FrameError::TooShort);
    }
    if stored[..MAGIC.len()] != MAGIC {
        return Err(FrameError::BadMagic);
    }
    Ok(stored.slice(FRAME_LEN..))
}

/// Content size of a framed object whose stored size is `stored_size`.
pub fn content_size(stored_size: u64) -> u64 {
    stored_size.saturating_sub(FRAME_LEN as u64)
}
