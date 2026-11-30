use bytes::Bytes;
use cambiumdb_server::store::flush::FlushEntry;
use cambiumdb_server::store::types::ObjectMeta;

#[test]
fn flush_entry_creation() {
    let entry = FlushEntry {
        path: "test/file.md".to_string(),
        content: Bytes::from_static(b"hello"),
        meta: ObjectMeta {
            path: "test/file.md".to_string(),
            content_type: "text/markdown".to_string(),
            version: 1,
            updated_at: 1700000000000,
            size: 5,
        },
    };
    assert_eq!(entry.path, "test/file.md");
    assert_eq!(entry.meta.version, 1);
}

#[test]
fn flush_entry_preserves_content_bytes() {
    let content = Bytes::from(vec![0u8, 1, 2, 255, 128, 64]);
    let entry = FlushEntry {
        path: "binary/data.bin".to_string(),
        content: content.clone(),
        meta: ObjectMeta {
            path: "binary/data.bin".to_string(),
            content_type: "application/octet-stream".to_string(),
            version: 3,
            updated_at: 1700000000000,
            size: content.len() as u64,
        },
    };
    assert_eq!(entry.content, content);
    assert_eq!(entry.meta.size, 6);
}

#[test]
fn dedup_keeps_highest_version() {
    use cambiumdb_server::store::flush::dedup_entries;

    let entries = vec![
        FlushEntry {
            path: "file.md".to_string(),
            content: Bytes::from_static(b"v1"),
            meta: ObjectMeta {
                path: "file.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 2,
            },
        },
        FlushEntry {
            path: "file.md".to_string(),
            content: Bytes::from_static(b"v3"),
            meta: ObjectMeta {
                path: "file.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 3,
                updated_at: 1700000002000,
                size: 2,
            },
        },
        FlushEntry {
            path: "file.md".to_string(),
            content: Bytes::from_static(b"v2"),
            meta: ObjectMeta {
                path: "file.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 2,
                updated_at: 1700000001000,
                size: 2,
            },
        },
        FlushEntry {
            path: "other.md".to_string(),
            content: Bytes::from_static(b"other"),
            meta: ObjectMeta {
                path: "other.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 5,
            },
        },
    ];

    let deduped = dedup_entries(entries);
    assert_eq!(deduped.len(), 2);

    let file_entry = deduped.iter().find(|e| e.path == "file.md").unwrap();
    assert_eq!(file_entry.meta.version, 3);
    assert_eq!(file_entry.content.as_ref(), b"v3");

    let other_entry = deduped.iter().find(|e| e.path == "other.md").unwrap();
    assert_eq!(other_entry.meta.version, 1);
}

#[test]
fn dedup_single_entry_unchanged() {
    use cambiumdb_server::store::flush::dedup_entries;

    let entries = vec![FlushEntry {
        path: "only.md".to_string(),
        content: Bytes::from_static(b"solo"),
        meta: ObjectMeta {
            path: "only.md".to_string(),
            content_type: "text/plain".to_string(),
            version: 5,
            updated_at: 1700000000000,
            size: 4,
        },
    }];

    let deduped = dedup_entries(entries);
    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].path, "only.md");
    assert_eq!(deduped[0].meta.version, 5);
}

#[test]
fn dedup_empty_vec_returns_empty() {
    use cambiumdb_server::store::flush::dedup_entries;

    let entries: Vec<FlushEntry> = vec![];
    let deduped = dedup_entries(entries);
    assert!(deduped.is_empty());
}

#[test]
fn dedup_multiple_distinct_paths_all_kept() {
    use cambiumdb_server::store::flush::dedup_entries;

    let entries = vec![
        FlushEntry {
            path: "a.md".to_string(),
            content: Bytes::from_static(b"a"),
            meta: ObjectMeta {
                path: "a.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 1,
            },
        },
        FlushEntry {
            path: "b.md".to_string(),
            content: Bytes::from_static(b"b"),
            meta: ObjectMeta {
                path: "b.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 1,
            },
        },
        FlushEntry {
            path: "c.md".to_string(),
            content: Bytes::from_static(b"c"),
            meta: ObjectMeta {
                path: "c.md".to_string(),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 1,
            },
        },
    ];

    let deduped = dedup_entries(entries);
    assert_eq!(deduped.len(), 3);
}

#[tokio::test]
async fn bounded_channel_capacity() {
    use tokio::sync::mpsc;

    // Channel with capacity 10
    let (tx, _rx) = mpsc::channel::<FlushEntry>(10);

    // Should be able to send without blocking up to capacity
    for i in 0..10 {
        let entry = FlushEntry {
            path: format!("file{i}.md"),
            content: Bytes::from_static(b"test"),
            meta: ObjectMeta {
                path: format!("file{i}.md"),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 4,
            },
        };
        tx.try_send(entry).unwrap();
    }

    // 11th should fail (channel full)
    let entry = FlushEntry {
        path: "overflow.md".to_string(),
        content: Bytes::from_static(b"test"),
        meta: ObjectMeta {
            path: "overflow.md".to_string(),
            content_type: "text/plain".to_string(),
            version: 1,
            updated_at: 1700000000000,
            size: 4,
        },
    };
    assert!(tx.try_send(entry).is_err());
}

#[tokio::test]
async fn channel_closes_when_sender_dropped() {
    use tokio::sync::mpsc;

    let (tx, mut rx) = mpsc::channel::<FlushEntry>(10);

    // Send one entry then drop sender
    tx.try_send(FlushEntry {
        path: "last.md".to_string(),
        content: Bytes::from_static(b"final"),
        meta: ObjectMeta {
            path: "last.md".to_string(),
            content_type: "text/plain".to_string(),
            version: 1,
            updated_at: 1700000000000,
            size: 5,
        },
    })
    .unwrap();
    drop(tx);

    // Should receive the entry
    let entry = rx.recv().await.unwrap();
    assert_eq!(entry.path, "last.md");

    // Next recv should return None (channel closed)
    assert!(rx.recv().await.is_none());
}

#[test]
fn dedup_preserves_content_of_highest_version() {
    use cambiumdb_server::store::flush::dedup_entries;

    let entries = vec![
        FlushEntry {
            path: "same.txt".to_string(),
            content: Bytes::from_static(b"content-v1"),
            meta: ObjectMeta {
                path: "same.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 1,
                updated_at: 1700000000000,
                size: 10,
            },
        },
        FlushEntry {
            path: "same.txt".to_string(),
            content: Bytes::from_static(b"content-v3"),
            meta: ObjectMeta {
                path: "same.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 3,
                updated_at: 1700000002000,
                size: 10,
            },
        },
        FlushEntry {
            path: "same.txt".to_string(),
            content: Bytes::from_static(b"content-v2"),
            meta: ObjectMeta {
                path: "same.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 2,
                updated_at: 1700000001000,
                size: 10,
            },
        },
    ];

    let deduped = dedup_entries(entries);
    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].meta.version, 3);
    assert_eq!(deduped[0].content.as_ref(), b"content-v3");
}

#[test]
fn flush_entry_zero_length_content() {
    let entry = FlushEntry {
        path: "empty.txt".to_string(),
        content: Bytes::new(),
        meta: ObjectMeta {
            path: "empty.txt".to_string(),
            content_type: "text/plain".to_string(),
            version: 1,
            updated_at: 1700000000000,
            size: 0,
        },
    };
    assert!(entry.content.is_empty());
    assert_eq!(entry.meta.size, 0);
}

#[test]
fn dedup_non_monotonic_versions_keeps_highest() {
    use cambiumdb_server::store::flush::dedup_entries;

    let entries = vec![
        FlushEntry {
            path: "nm.txt".to_string(),
            content: Bytes::from_static(b"v5"),
            meta: ObjectMeta {
                path: "nm.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 5,
                updated_at: 1700000000000,
                size: 2,
            },
        },
        FlushEntry {
            path: "nm.txt".to_string(),
            content: Bytes::from_static(b"v2"),
            meta: ObjectMeta {
                path: "nm.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 2,
                updated_at: 1700000000000,
                size: 2,
            },
        },
        FlushEntry {
            path: "nm.txt".to_string(),
            content: Bytes::from_static(b"v8"),
            meta: ObjectMeta {
                path: "nm.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 8,
                updated_at: 1700000000000,
                size: 2,
            },
        },
        FlushEntry {
            path: "nm.txt".to_string(),
            content: Bytes::from_static(b"v3"),
            meta: ObjectMeta {
                path: "nm.txt".to_string(),
                content_type: "text/plain".to_string(),
                version: 3,
                updated_at: 1700000000000,
                size: 2,
            },
        },
    ];

    let deduped = dedup_entries(entries);
    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].meta.version, 8);
    assert_eq!(deduped[0].content.as_ref(), b"v8");
}

#[test]
fn dedup_many_paths() {
    use cambiumdb_server::store::flush::dedup_entries;

    let mut entries = Vec::with_capacity(1000);
    for path_idx in 0..100 {
        for version in 1..=10 {
            entries.push(FlushEntry {
                path: format!("path_{path_idx}.txt"),
                content: Bytes::from(format!("p{path_idx}-v{version}")),
                meta: ObjectMeta {
                    path: format!("path_{path_idx}.txt"),
                    content_type: "text/plain".to_string(),
                    version,
                    updated_at: 1700000000000 + version as i64,
                    size: 10,
                },
            });
        }
    }

    let deduped = dedup_entries(entries);
    assert_eq!(deduped.len(), 100);

    for entry in &deduped {
        assert_eq!(
            entry.meta.version, 10,
            "path {} should have version 10",
            entry.path
        );
    }
}
