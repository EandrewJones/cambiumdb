//! `Owner` is `Clone + Eq + Hash`, so a model checker can use it as a state: clones are
//! independent, equal states hash equal, and coverage never splits states.
mod support;

use bytes::Bytes;
use cambiumdb_core::owner::{Owner, StateMachine};
use cambiumdb_core::types::*;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use support::*;

fn put_op(n: u32) -> Op {
    let mut id = [0xD0; 10];
    id[..4].copy_from_slice(&n.to_le_bytes());
    Op {
        op_id: OpId::new(0, id),
        origin: "test".into(),
        requirements: BTreeMap::new(),
        updates: BTreeMap::from([(
            path("a"),
            Update::Put {
                content: Bytes::from_static(b"x"),
                metadata: Metadata::new(),
            },
        )]),
        reads: BTreeMap::new(),
    }
}

fn tag(n: u64) -> ClientTag {
    ClientTag(n)
}

fn serving() -> (ScriptedStorage, Owner) {
    let mut s = ScriptedStorage::new();
    let owner = s.start(OwnerConfig::default(), &ns(), US);
    assert_eq!(owner.phase_name(), "serving");
    (s, owner)
}

fn hash_of(o: &Owner) -> u64 {
    let mut h = DefaultHasher::new();
    o.hash(&mut h);
    h.finish()
}

#[test]
fn clone_is_independent() {
    let (mut s, mut original) = serving();
    // An identical storage, for driving the original later.
    let (mut s2, _) = serving();
    let mut clone = original.clone();
    assert!(original == clone);

    s.submit(&mut clone, put_op(1), tag(1));
    s.run(&mut clone);
    assert!(original != clone);
    assert_eq!(original.phase_name(), "serving");
    assert!(original.poll().is_none());

    // The original, given the same inputs against an identical storage, ends up equal.
    s2.submit(&mut original, put_op(1), tag(1));
    s2.run(&mut original);
    assert!(original == clone);
}

#[test]
fn same_inputs_same_state_same_hash() {
    let (mut s1, mut a) = serving();
    let (mut s2, mut b) = serving();
    assert!(a == b);
    assert_eq!(hash_of(&a), hash_of(&b));
    for n in 1..=3 {
        s1.submit(&mut a, put_op(n), tag(n as u64));
        s2.submit(&mut b, put_op(n), tag(n as u64));
    }
    assert!(a == b);
    assert_eq!(hash_of(&a), hash_of(&b));

    s1.submit(&mut a, put_op(4), tag(4));
    assert!(a != b);
    assert_ne!(hash_of(&a), hash_of(&b));
}

#[cfg(feature = "coverage")]
#[test]
fn coverage_does_not_split_states() {
    let (_s, a) = serving();
    let mut b = a.clone();
    let other = a.coverage().clone();
    b.coverage_mut().merge(&other);
    assert_ne!(
        a.coverage()
            .count(cambiumdb_core::coverage::Item::Transition(
                cambiumdb_core::coverage::Transition::T2
            )),
        b.coverage()
            .count(cambiumdb_core::coverage::Item::Transition(
                cambiumdb_core::coverage::Transition::T2
            ))
    );
    assert!(a == b);
    assert_eq!(hash_of(&a), hash_of(&b));
}
