use bytes::Bytes;
use cambiumdb_core::checkpoint_policy::CheckpointPolicy;
use cambiumdb_core::storage::Key;
use cambiumdb_core::types::*;
use std::collections::BTreeMap;

#[test]
fn namespace_rejects_uppercase_slash_and_empty() {
    assert!(Namespace::new("workspace-a.v2_1").is_ok());
    for bad in ["", "A", "a/b", ".", "..", "a..b", &"x".repeat(129)] {
        assert!(Namespace::new(bad).is_err(), "{bad}");
    }
}
#[test]
fn path_rejects_dotdot_leading_slash_and_overlong() {
    assert_eq!(Path::new("a/b.txt").unwrap().as_str(), "a/b.txt");
    for bad in ["", "/a", "a/../b", &"p".repeat(1025)] {
        assert!(Path::new(bad).is_err(), "{bad}");
    }
}
#[test]
fn key_rejects_dotdot() {
    assert!(Key::new("ns/a/log/1".into()).is_ok());
    assert!(Key::new("ns/../x".into()).is_err());
}
#[test]
fn owner_config_defaults_match_spec() {
    let c = OwnerConfig::default();
    assert_eq!(
        (
            c.window_us,
            c.max_batch_bytes,
            c.max_batch_ops,
            c.inline_threshold
        ),
        (50_000, 8 << 20, 10_000, 16 << 10)
    );
    assert_eq!(
        (c.max_put_rate, c.target_ops_per_segment, c.window_max_us),
        (None, None, 1_000_000)
    );
    assert_eq!(c.op_deadline_us, 30_000_000);
    assert_eq!(
        CheckpointPolicy::default(),
        CheckpointPolicy {
            ratio_permille: 500,
            max_segments: 10_000,
            min_segments: 100,
            keep_checkpoints: 2,
        }
    );
    assert_eq!(
        (
            c.probe_window,
            c.probe_bytes,
            c.backoff_initial_us,
            c.backoff_max_us
        ),
        (32, 64 << 20, 10_000, 1_000_000)
    );
}
#[test]
fn op_validate_rejects_metadata_over_4kib() {
    let mut op = Op {
        op_id: OpId::new(0, [0; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::new(),
        reads: BTreeMap::new(),
    };
    let put = |n: usize| Update::Put {
        content: Bytes::from_static(b"x"),
        metadata: BTreeMap::from([("k".to_string(), "v".repeat(n))]),
    };
    op.updates.insert(Path::new("a").unwrap(), put(10));
    assert!(op.validate().is_ok());
    // The limit counts keys and values: "k" plus 4095 bytes is exactly 4 KiB.
    op.updates.insert(Path::new("a").unwrap(), put(4095));
    assert!(op.validate().is_ok());
    op.updates.insert(Path::new("a").unwrap(), put(4096));
    assert!(op.validate().is_err());
}
#[test]
fn op_validate_rejects_empty_updates() {
    let op = Op {
        op_id: OpId::new(0, [0; 10]),
        origin: "t".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::new(),
        reads: BTreeMap::new(),
    };
    assert!(op.validate().is_err());
}
