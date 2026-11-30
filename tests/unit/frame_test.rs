//! Storage frame: a magic + fresh nonce prefix that makes every write's ETag unique.

use bytes::Bytes;
use cambiumdb_server::store::frame::{content_size, decode, encode, FrameError, FRAME_LEN};

#[test]
fn encode_decode_round_trip() {
    let content = Bytes::from_static(b"hello");
    let stored = encode(&content);
    assert_eq!(stored.len(), 5 + FRAME_LEN);
    assert_eq!(decode(stored).unwrap(), Bytes::from_static(b"hello"));
}

#[test]
fn encode_decode_empty() {
    let stored = encode(&Bytes::new());
    assert_eq!(stored.len(), FRAME_LEN);
    assert!(decode(stored).unwrap().is_empty());
}

#[test]
fn encode_is_unique_per_call() {
    let content = Bytes::from_static(b"same");
    assert_ne!(encode(&content), encode(&content));
}

#[test]
fn decode_rejects_short() {
    let result = decode(Bytes::from(vec![0u8; 19]));
    assert!(
        matches!(result, Err(FrameError::TooShort)),
        "got {result:?}"
    );
}

#[test]
fn decode_rejects_bad_magic() {
    let result = decode(Bytes::from(vec![0u8; 20]));
    assert!(
        matches!(result, Err(FrameError::BadMagic)),
        "got {result:?}"
    );
}

#[test]
fn content_size_saturates() {
    assert_eq!(content_size(25), 5);
    assert_eq!(content_size(3), 0);
}
