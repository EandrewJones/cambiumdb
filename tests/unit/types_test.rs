use bytes::Bytes;
use cambiumdb_server::store::types::*;
use cambiumdb_server::transport::http::effective_max_size;

#[test]
fn cache_entry_binary_roundtrip() {
    let meta = ObjectMeta {
        path: "test/file.md".to_string(),
        content_type: "text/markdown".to_string(),
        version: 42,
        updated_at: 1700000000000,
        size: 13,
    };
    let content = Bytes::from_static(b"hello, world!");
    let entry = CacheEntry::new(meta, content.clone());

    let bytes = entry.to_bytes();
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.content, content);
    assert_eq!(decoded.meta.path, "test/file.md");
    assert_eq!(decoded.meta.content_type, "text/markdown");
    assert_eq!(decoded.meta.version, 42);
    assert_eq!(decoded.meta.updated_at, 1700000000000);
    assert_eq!(decoded.meta.size, 13);
}

#[test]
fn cache_entry_roundtrip_empty_content() {
    let meta = ObjectMeta {
        path: "empty.txt".to_string(),
        content_type: "text/plain".to_string(),
        version: 1,
        updated_at: 1700000000000,
        size: 0,
    };
    let entry = CacheEntry::new(meta, Bytes::new());
    let bytes = entry.to_bytes();
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();

    assert!(decoded.content.is_empty());
    assert_eq!(decoded.meta.path, "empty.txt");
    assert_eq!(decoded.meta.version, 1);
}

#[test]
fn cache_entry_roundtrip_binary_content() {
    let meta = ObjectMeta {
        path: "image.jpg".to_string(),
        content_type: "image/jpeg".to_string(),
        version: 5,
        updated_at: 1700000000000,
        size: 256,
    };
    let content: Vec<u8> = (0..=255).collect();
    let content = Bytes::from(content);
    let entry = CacheEntry::new(meta, content.clone());
    let bytes = entry.to_bytes();
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.content, content);
}

#[test]
fn cache_entry_from_bytes_too_short() {
    let result = CacheEntry::from_bytes(&[1, 2, 3]);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("too short"));
}

#[test]
fn cache_entry_from_bytes_invalid_meta_length() {
    // Meta length says 100 but data only has 10 bytes after the 4-byte header
    let mut data = vec![0u8; 14];
    data[..4].copy_from_slice(&100u32.to_le_bytes());
    let result = CacheEntry::from_bytes(&data);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("invalid metadata length"));
}

#[test]
fn cache_entry_from_bytes_invalid_json() {
    // Valid length but garbage JSON
    let garbage = b"not json";
    let meta_len = garbage.len() as u32;
    let mut data = Vec::new();
    data.extend_from_slice(&meta_len.to_le_bytes());
    data.extend_from_slice(garbage);
    let result = CacheEntry::from_bytes(&data);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("invalid metadata JSON"));
}

#[test]
fn cache_entry_into_content_object() {
    let meta = ObjectMeta {
        path: "test.txt".to_string(),
        content_type: "text/plain".to_string(),
        version: 1,
        updated_at: 1700000000000,
        size: 5,
    };
    let entry = CacheEntry::new(meta, Bytes::from_static(b"hello"));
    let obj = entry.into_content_object();

    assert_eq!(obj.content.as_ref(), b"hello");
    assert_eq!(obj.meta.version, 1);
}

#[test]
fn write_opts_defaults() {
    let opts = WriteOpts::default();
    assert_eq!(opts.content_type, "application/octet-stream");
    assert!(opts.ttl_seconds.is_none());
    assert!(opts.max_size_bytes.is_none());
    assert!(opts.if_version.is_none());
    assert_eq!(opts.write_mode, WriteMode::WriteThrough);
}

#[test]
fn write_mode_default_is_write_through() {
    assert_eq!(WriteMode::default(), WriteMode::WriteThrough);
}

#[test]
fn read_opts_defaults() {
    let opts = ReadOpts::default();
    assert!(!opts.no_cache);
    assert!(opts.max_stale_seconds.is_none());
}

#[test]
fn now_ms_returns_reasonable_value() {
    let ts = now_ms();
    // Should be after 2020-01-01 and before 2100-01-01
    assert!(ts > 1_577_836_800_000);
    assert!(ts < 4_102_444_800_000);
}

#[test]
fn compressed_entry_roundtrip() {
    let meta = ObjectMeta {
        path: "test/data.json".to_string(),
        content_type: "application/json".to_string(),
        version: 7,
        updated_at: 1700000000000,
        size: 100,
    };
    // Repetitive text compresses well with LZ4
    let content = Bytes::from("hello world! ".repeat(50));
    let entry = CacheEntry::new_compressed(meta, content.clone());
    assert!(entry.is_compressed());

    let bytes = entry.to_bytes();
    // Compressed output should be smaller than uncompressed
    let uncompressed_entry = CacheEntry::new(
        ObjectMeta {
            path: "test/data.json".to_string(),
            content_type: "application/json".to_string(),
            version: 7,
            updated_at: 1700000000000,
            size: 100,
        },
        content.clone(),
    );
    let uncompressed_bytes = uncompressed_entry.to_bytes();
    assert!(bytes.len() < uncompressed_bytes.len());

    // Deserialize should return decompressed content
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.content, content);
    assert_eq!(decoded.meta.path, "test/data.json");
    assert_eq!(decoded.meta.version, 7);
}

#[test]
fn uncompressed_v2_entry_roundtrip() {
    let meta = ObjectMeta {
        path: "image.png".to_string(),
        content_type: "image/png".to_string(),
        version: 3,
        updated_at: 1700000000000,
        size: 10,
    };
    let content = Bytes::from_static(b"binary data");
    let entry = CacheEntry::new(meta, content.clone());
    assert!(!entry.is_compressed());

    let bytes = entry.to_bytes();
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.content, content);
    assert_eq!(decoded.meta.path, "image.png");
}

#[test]
fn is_compressible_detects_text_types() {
    assert!(is_compressible("text/plain"));
    assert!(is_compressible("text/html"));
    assert!(is_compressible("text/markdown"));
    assert!(is_compressible("application/json"));
    assert!(is_compressible("application/x-markdown"));
    assert!(!is_compressible("image/jpeg"));
    assert!(!is_compressible("application/octet-stream"));
    assert!(!is_compressible("video/mp4"));
}

#[test]
fn legacy_format_no_magic_byte() {
    // Construct legacy format bytes: [meta_len: u32][meta_json][content]
    let meta = ObjectMeta {
        path: "legacy/file.txt".to_string(),
        content_type: "text/plain".to_string(),
        version: 1,
        updated_at: 1700000000000,
        size: 5,
    };
    let meta_bytes = serde_json::to_vec(&meta).unwrap();
    let meta_len = meta_bytes.len() as u32;

    let mut data = Vec::new();
    data.extend_from_slice(&meta_len.to_le_bytes());
    data.extend_from_slice(&meta_bytes);
    data.extend_from_slice(b"hello");

    // First byte should NOT be 0xFF (it's the meta_len low byte)
    assert_ne!(data[0], 0xFF);

    let entry = CacheEntry::from_bytes(&data).unwrap();
    assert_eq!(entry.content.as_ref(), b"hello");
    assert_eq!(entry.meta.path, "legacy/file.txt");
    assert_eq!(entry.meta.version, 1);
}

#[test]
fn corrupted_compressed_data_returns_error() {
    // Build v2 bytes with compressed flag but garbage payload
    let meta = ObjectMeta {
        path: "corrupt.txt".to_string(),
        content_type: "text/plain".to_string(),
        version: 1,
        updated_at: 1700000000000,
        size: 5,
    };
    let meta_bytes = serde_json::to_vec(&meta).unwrap();
    let meta_len = meta_bytes.len() as u32;

    let mut data = Vec::new();
    data.push(0xFF); // magic
    data.push(0x01); // FLAG_COMPRESSED
    data.extend_from_slice(&meta_len.to_le_bytes());
    data.extend_from_slice(&meta_bytes);
    data.extend_from_slice(b"not-valid-lz4-data");

    let result = CacheEntry::from_bytes(&data);
    assert!(result.is_err());
}

#[test]
fn write_mode_string_mapping() {
    // Mirrors the logic in http.rs
    let parse = |s: &str| match s {
        "write-behind" => WriteMode::WriteBehind,
        _ => WriteMode::WriteThrough,
    };

    assert_eq!(parse("write-behind"), WriteMode::WriteBehind);
    assert_eq!(parse("write-through"), WriteMode::WriteThrough);
    assert_eq!(parse("anything-else"), WriteMode::WriteThrough);
    assert_eq!(parse(""), WriteMode::WriteThrough);
}

#[test]
fn cache_entry_roundtrip_large_metadata() {
    let meta = ObjectMeta {
        path: "x".repeat(1000),
        content_type: "application/vnd.custom.very-long-type+json".to_string(),
        version: u64::MAX,
        updated_at: 1700000000000,
        size: 42,
    };
    let content = Bytes::from_static(b"payload");
    let entry = CacheEntry::new(meta, content.clone());

    let bytes = entry.to_bytes();
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.content, content);
    assert_eq!(decoded.meta.path.len(), 1000);
    assert_eq!(decoded.meta.version, u64::MAX);
}

#[test]
fn cache_entry_empty_content_roundtrip() {
    let meta = ObjectMeta {
        path: "empty-rt.txt".to_string(),
        content_type: "text/plain".to_string(),
        version: 1,
        updated_at: 1700000000000,
        size: 0,
    };
    let entry = CacheEntry::new(meta, Bytes::new());
    let bytes = entry.to_bytes();
    let decoded = CacheEntry::from_bytes(&bytes).unwrap();
    assert!(decoded.content.is_empty());
    assert_eq!(decoded.meta.size, 0);
}

#[test]
fn effective_max_size_with_global_limit() {
    let global: u32 = 9 * 1024 * 1024; // 9 MB

    // Global only → returns global
    assert_eq!(effective_max_size(global, None, None), Some(global));

    // Global + policy (smaller) → returns policy
    assert_eq!(effective_max_size(global, Some(1000), None), Some(1000));

    // Global + policy (larger) → returns global
    assert_eq!(
        effective_max_size(global, Some(u64::MAX), None),
        Some(global)
    );

    // Global + request (smaller) → returns request
    assert_eq!(effective_max_size(global, None, Some(500)), Some(500));

    // Global + policy + request → returns min of all three
    assert_eq!(effective_max_size(global, Some(2000), Some(500)), Some(500));
    assert_eq!(effective_max_size(global, Some(500), Some(2000)), Some(500));

    // All smaller than global
    assert_eq!(effective_max_size(global, Some(100), Some(50)), Some(50));
}
