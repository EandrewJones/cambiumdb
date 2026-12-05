//! The core reader (compaction-retention spec section 3.6.6): `StateReader` and `ValueRead`
//! against an in-memory store, with hooks that change the store between requests.
mod support;

use bytes::Bytes;
use cambiumdb_core::encoding::encode_checkpoint;
use cambiumdb_core::index::{replay, Index};
use cambiumdb_core::keys;
use cambiumdb_core::reader::{
    ReadFailure, Reader, ReaderStep, StateReader, ValueRead, READ_ATTEMPTS,
};
use cambiumdb_core::storage::{Key, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use support::{build_log, ns, path, store_exec, Built, SegSpec, Store};

fn exec(store: &mut Store, req: &StorageRequest) -> StorageResponse {
    store_exec(store, req)
}

/// Drives `r` to completion; `hook` may change the store before each request runs. Returns
/// the result and every request issued.
fn drive<R: Reader>(
    mut r: R,
    store: &mut Store,
    mut hook: impl FnMut(&StorageRequest, &mut Store),
) -> (Result<R::Output, ReadFailure>, Vec<StorageRequest>) {
    let mut issued = vec![];
    loop {
        match r.poll() {
            ReaderStep::Request(req) => {
                hook(&req, store);
                let resp = exec(store, &req);
                issued.push(req);
                r.answer(resp);
            }
            ReaderStep::Done(out) => return (out, issued),
        }
    }
}

/// Six segments, each putting "a" (and the even ones "b"); slot `i` holds seqs ending at
/// `q(i)`.
fn log6() -> Vec<Built> {
    let specs: Vec<SegSpec> = (1..=6u8)
        .map(|i| {
            let mut puts = vec![(i, "a", &b"va"[..])];
            if i % 2 == 0 {
                puts.push((i + 100, "b", &b"vb"[..]));
            }
            SegSpec::puts(1, puts)
        })
        .collect();
    build_log(&ns(), &specs)
}

fn q(log: &[Built], slot: u64) -> Seq {
    log[slot as usize - 1].segment.header.last_seq
}

fn last(log: &[Built]) -> Seq {
    q(log, log.len() as u64)
}

fn index_through(log: &[Built], slot: u64) -> Index {
    replay(
        None,
        log[..slot as usize]
            .iter()
            .map(|b| (b.segment.clone(), b.hash)),
    )
    .unwrap()
}

/// The store with the whole log of `log` and checkpoints at `ckpts`.
fn store_with(log: &[Built], ckpts: &[u64]) -> Store {
    let mut store = Store::new();
    for b in log {
        store.insert(keys::log(&ns(), b.segment.header.segment), b.bytes.clone());
    }
    for &s in ckpts {
        put_ckpt(&mut store, log, s);
    }
    store
}

fn put_ckpt(store: &mut Store, log: &[Built], s: u64) {
    let ck = index_through(log, s).to_checkpoint(&ns());
    store.insert(ckpt_key(log, s), encode_checkpoint(&ck));
}

fn ckpt_key(log: &[Built], s: u64) -> Key {
    keys::ckpt(&ns(), SegNo(s), q(log, s))
}

fn history(store: &mut Store, log: &[Built], s: u64) {
    store.insert(keys::trim(&ns(), SegNo(s), q(log, s)), Bytes::new());
}

fn ckpt_marker(store: &mut Store, log: &[Built], s: u64) {
    store.insert(keys::trim_ckpt(&ns(), SegNo(s), q(log, s)), Bytes::new());
}

fn drop_log(store: &mut Store, slots: impl IntoIterator<Item = u64>) {
    for s in slots {
        store.remove(&keys::log(&ns(), SegNo(s)));
    }
}

fn no_hook(_: &StorageRequest, _: &mut Store) {}

fn state_at(store: &mut Store, log: &[Built], seq: Seq) -> Result<Index, ReadFailure> {
    drive(StateReader::new(&ns(), seq, last(log)), store, no_hook).0
}

fn is_trim_list(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::List { prefix } if *prefix == keys::trim_prefix(&ns()))
}

fn is_ckpt_list(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::List { prefix } if *prefix == keys::ckpt_prefix(&ns()))
}

/// GC with its floor at slot 4: marker, then the log below 4 (slot 1 is the epoch start,
/// kept) and the checkpoints below.
fn gc_at_4(store: &mut Store, log: &[Built]) {
    history(store, log, 4);
    drop_log(store, 2..4);
    store.remove(&ckpt_key(log, 2));
}

#[test]
fn reads_state_through_checkpoint_and_log() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    for slot in 1..=6 {
        let got = state_at(&mut store, &log, q(&log, slot)).unwrap();
        assert_eq!(got, index_through(&log, slot), "slot {slot}");
    }
    // Inside a segment: the 4th slot holds two seqs.
    let mid = Seq(q(&log, 4).0 - 1);
    let got = state_at(&mut store, &log, mid).unwrap();
    assert_eq!(got.last_seq(), mid);
    assert_eq!(got.get(&path("b")).map(|e| e.version), Some(q(&log, 2)));
}

#[test]
fn beyond_last_seq_issues_nothing() {
    let log = log6();
    let mut store = store_with(&log, &[]);
    let (out, issued) = drive(
        StateReader::new(&ns(), Seq(last(&log).0 + 1), last(&log)),
        &mut store,
        no_hook,
    );
    assert_eq!(
        out.unwrap_err(),
        ReadFailure::BeyondLastSeq {
            requested: Seq(last(&log).0 + 1),
            last: last(&log)
        }
    );
    assert!(issued.is_empty());
}

#[test]
fn below_history_marker_is_trimmed() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    gc_at_4(&mut store, &log);
    assert_eq!(
        state_at(&mut store, &log, q(&log, 2)).unwrap_err(),
        ReadFailure::Trimmed { oldest: q(&log, 4) }
    );
    // At the floor and above, everything is there.
    assert_eq!(
        state_at(&mut store, &log, q(&log, 4)).unwrap(),
        index_through(&log, 4)
    );
}

#[test]
fn at_or_above_marker_missing_slot_is_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    gc_at_4(&mut store, &log);
    drop_log(&mut store, [5]);
    match state_at(&mut store, &log, last(&log)) {
        Err(ReadFailure::Corrupt(m)) => assert!(m.contains("log/"), "{m}"),
        other => panic!("expected Corrupt, got {other:?}"),
    }
}

#[test]
fn thinned_checkpoint_walks_down_not_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    let thinned = ckpt_key(&log, 4);
    // Listed, then deleted before its Get.
    let (out, issued) = drive(
        StateReader::new(&ns(), last(&log), last(&log)),
        &mut store,
        |req, store| {
            if matches!(req, StorageRequest::Get { key, .. } if *key == thinned) {
                store.remove(&thinned);
            }
        },
    );
    assert_eq!(out.unwrap(), index_through(&log, 6));
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 1);
}

#[test]
fn changed_listing_retries() {
    let log = log6();
    let mut store = store_with(&log, &[2]);
    // While the attempt replays from ckpt/2, GC writes ckpt/4, its marker, and deletes log/3
    // and ckpt/2: the re-list shows ckpt/4 alone, and the second attempt reads from it.
    let mut ckpt_lists = 0;
    let (out, issued) = drive(
        StateReader::new(&ns(), last(&log), last(&log)),
        &mut store,
        |req, store| {
            if matches!(req, StorageRequest::Get { key, .. } if *key == keys::log(&ns(), SegNo(3)))
                && ckpt_lists == 1
            {
                put_ckpt(store, &log, 4);
                gc_at_4(store, &log);
            }
            if is_ckpt_list(req) {
                ckpt_lists += 1;
            }
        },
    );
    assert_eq!(out.unwrap(), index_through(&log, 6));
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 2);
    assert_eq!(issued.iter().filter(|r| is_trim_list(r)).count(), 0);
}

/// Before every `ckpt/` List after the first, a qualifying (unreadable) checkpoint appears or
/// disappears: every re-list differs.
fn churn(log: &[Built]) -> impl FnMut(&StorageRequest, &mut Store) {
    let fake = ckpt_key(log, 1);
    let mut lists = 0;
    move |req, store| {
        if is_ckpt_list(req) {
            lists += 1;
            if lists > 1 && store.remove(&fake).is_none() {
                store.insert(fake.clone(), Bytes::from_static(b"x"));
            }
        }
    }
}

#[test]
fn listing_changing_every_attempt_is_busy() {
    let log = log6();
    let mut store = store_with(&log, &[]);
    drop_log(&mut store, [2]); // damage: the read fails every attempt
    let seq = q(&log, 3);
    let (out, issued) = drive(
        StateReader::new(&ns(), seq, last(&log)),
        &mut store,
        churn(&log),
    );
    assert_eq!(
        out.unwrap_err(),
        ReadFailure::Busy {
            seq,
            attempts: READ_ATTEMPTS
        }
    );
    // One List per attempt and one re-list after each: the first List and three re-lists.
    assert_eq!(
        issued.iter().filter(|r| is_ckpt_list(r)).count(),
        1 + READ_ATTEMPTS as usize
    );
    assert_eq!(issued.iter().filter(|r| is_trim_list(r)).count(), 1);
}

#[test]
fn busy_below_marker_is_trimmed() {
    let log = log6();
    let mut store = store_with(&log, &[4]);
    gc_at_4(&mut store, &log);
    let (out, _) = drive(
        StateReader::new(&ns(), q(&log, 3), last(&log)),
        &mut store,
        churn(&log),
    );
    assert_eq!(
        out.unwrap_err(),
        ReadFailure::Trimmed { oldest: q(&log, 4) }
    );
}

/// Clause 2: GC's floor is at 2; a retention-off thinner cut at 5 deleted ckpt/2 and ckpt/4
/// under its checkpoint marker. A read at 3 needs the floor checkpoint (log/1 below the floor
/// was GC'd).
fn thinned_floor(with_ckpt_marker: bool) -> (Vec<Built>, Store) {
    let log = log6();
    let mut store = store_with(&log, &[2, 4, 5]);
    history(&mut store, &log, 2);
    drop_log(&mut store, [1]);
    if with_ckpt_marker {
        ckpt_marker(&mut store, &log, 5);
    }
    store.remove(&ckpt_key(&log, 2));
    store.remove(&ckpt_key(&log, 4));
    (log, store)
}

#[test]
fn floor_checkpoint_thinned_under_checkpoint_marker_is_trimmed() {
    let (log, mut store) = thinned_floor(true);
    assert_eq!(
        state_at(&mut store, &log, q(&log, 3)).unwrap_err(),
        ReadFailure::Trimmed { oldest: q(&log, 5) }
    );
    // At the cut the thinner's checkpoint is there.
    assert_eq!(
        state_at(&mut store, &log, q(&log, 5)).unwrap(),
        index_through(&log, 5)
    );
}

#[test]
fn floor_checkpoint_missing_without_checkpoint_marker_is_corrupt() {
    let (log, mut store) = thinned_floor(false);
    assert!(matches!(
        state_at(&mut store, &log, q(&log, 3)),
        Err(ReadFailure::Corrupt(_))
    ));
}

#[test]
fn no_history_marker_never_trimmed() {
    // Retention off everywhere: thinning wrote a checkpoint marker, nobody a history marker.
    let log = log6();
    let mut store = store_with(&log, &[5]);
    ckpt_marker(&mut store, &log, 5);
    drop_log(&mut store, [2]);
    for slot in [1, 2, 3] {
        assert!(
            matches!(
                state_at(&mut store, &log, q(&log, slot + 1)),
                Err(ReadFailure::Corrupt(_))
            ),
            "slot {slot}"
        );
    }
    let entry = index_through(&log, 2).get(&path("b")).cloned().unwrap();
    let (out, _) = drive(
        ValueRead::new(&ns(), q(&log, 2), &entry),
        &mut store,
        no_hook,
    );
    assert!(matches!(out, Err(ReadFailure::Corrupt(_))), "{out:?}");
}

#[test]
fn value_below_marker_trimmed_above_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[4]);
    let entry = index_through(&log, 2).get(&path("b")).cloned().unwrap();
    let read = |store: &mut Store, seq| drive(ValueRead::new(&ns(), seq, &entry), store, no_hook).0;
    assert_eq!(
        read(&mut store, q(&log, 2)).unwrap(),
        Some(Bytes::from_static(b"vb"))
    );

    history(&mut store, &log, 4);
    drop_log(&mut store, [2]);
    assert_eq!(
        read(&mut store, q(&log, 3)).unwrap_err(),
        ReadFailure::Trimmed { oldest: q(&log, 4) }
    );
    // At or above q_g the value was live at the floor, so pinned: its loss is damage.
    for seq in [q(&log, 4), last(&log)] {
        match read(&mut store, seq) {
            Err(ReadFailure::Corrupt(m)) => assert!(m.contains("missing"), "{m}"),
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }
}

#[test]
fn value_with_flipped_byte_is_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[]);
    let entry = index_through(&log, 2).get(&path("b")).cloned().unwrap();
    let key = keys::log(&ns(), SegNo(2));
    let mut bytes = store[&key].to_vec();
    let Location::Inline { range, .. } = &entry.location else {
        panic!("inline expected")
    };
    bytes[range.start as usize] ^= 1;
    store.insert(key, Bytes::from(bytes));
    match drive(
        ValueRead::new(&ns(), q(&log, 2), &entry),
        &mut store,
        no_hook,
    )
    .0
    {
        Err(ReadFailure::Corrupt(m)) => assert!(m.contains("CRC32C"), "{m}"),
        other => panic!("expected Corrupt, got {other:?}"),
    }
}

#[test]
fn tombstone_reads_none_without_requests() {
    let entry = Entry {
        version: Seq(3),
        location: Location::Tombstone,
        metadata: Metadata::new(),
        size: 0,
    };
    let (out, issued) = drive(
        ValueRead::new(&ns(), Seq(3), &entry),
        &mut Store::new(),
        no_hook,
    );
    assert_eq!(out.unwrap(), None);
    assert!(issued.is_empty());
}

#[test]
fn one_trim_list_per_failure() {
    let log = log6();
    // A stable failure: one attempt, one re-list, one trim List.
    let mut store = store_with(&log, &[2]);
    drop_log(&mut store, [4]);
    let (out, issued) = drive(
        StateReader::new(&ns(), last(&log), last(&log)),
        &mut store,
        no_hook,
    );
    assert!(matches!(out, Err(ReadFailure::Corrupt(_))));
    assert_eq!(issued.iter().filter(|r| is_trim_list(r)).count(), 1);
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 2);
    // A value read: one Get, one trim List.
    let entry = index_through(&log, 4).get(&path("a")).cloned().unwrap();
    let (_, issued) = drive(
        ValueRead::new(&ns(), q(&log, 4), &entry),
        &mut store,
        no_hook,
    );
    assert_eq!(issued.len(), 2);
    assert!(is_trim_list(&issued[1]));
}

#[test]
fn no_trim_list_on_success() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    history(&mut store, &log, 2);
    let (out, issued) = drive(
        StateReader::new(&ns(), last(&log), last(&log)),
        &mut store,
        no_hook,
    );
    assert!(out.is_ok());
    assert!(!issued.iter().any(is_trim_list));
    let entry = index_through(&log, 4).get(&path("a")).cloned().unwrap();
    let (out, issued) = drive(
        ValueRead::new(&ns(), q(&log, 4), &entry),
        &mut store,
        no_hook,
    );
    assert_eq!(out.unwrap(), Some(Bytes::from_static(b"va")));
    assert!(!issued.iter().any(is_trim_list));
}

#[test]
fn storage_errors_end_the_read() {
    let log = log6();
    let mut r = StateReader::new(&ns(), last(&log), last(&log));
    assert!(matches!(r.poll(), ReaderStep::Request(_)));
    r.answer(StorageResponse::List(Err(
        cambiumdb_core::storage::StorageError::Transient,
    )));
    assert!(matches!(
        r.poll(),
        ReaderStep::Done(Err(ReadFailure::Storage(_)))
    ));
    // A response of the wrong kind.
    let mut r = StateReader::new(&ns(), last(&log), last(&log));
    r.answer(StorageResponse::Delete(Ok(())));
    assert!(matches!(
        r.poll(),
        ReaderStep::Done(Err(ReadFailure::Storage(_)))
    ));
}

#[cfg(feature = "coverage")]
#[test]
fn reader_items_are_counted() {
    use cambiumdb_core::coverage::{Item, ReaderItem};
    let log = log6();
    let mut store = store_with(&log, &[]);
    drop_log(&mut store, [2]);
    let mut r = StateReader::new(&ns(), q(&log, 3), last(&log));
    let mut hook = churn(&log);
    while let ReaderStep::Request(req) = r.poll() {
        hook(&req, &mut store);
        let resp = exec(&mut store, &req);
        r.answer(resp);
    }
    let cov = r.coverage();
    assert_eq!(cov.count(Item::Reader(ReaderItem::Retried)), 2);
    assert_eq!(cov.count(Item::Reader(ReaderItem::Busy)), 1);
    assert_eq!(cov.count(Item::Reader(ReaderItem::Corrupt)), 0);
}

/// `ReaderTrimmedAbove` compares with `F_g`: when fences put the floor's slot above its
/// `last_seq`, damage at a seq in `[q_g, F_g)` reads `Trimmed`.
#[cfg(feature = "mutation-testing")]
#[test]
fn trimmed_above_mutation_misreads_damage() {
    use cambiumdb_core::mutation::{self, Mutation};
    let mut specs = vec![SegSpec::puts(1, vec![(1, "a", &b"va"[..])])];
    specs.extend((0..4).map(|_| SegSpec::puts(1, vec![])));
    let log = build_log(&ns(), &specs);
    let mut store = store_with(&log, &[5]);
    history(&mut store, &log, 5);
    assert_eq!(q(&log, 5), Seq(1));
    drop_log(&mut store, [1]); // damage: slot 1 holds "a", live at the floor
    let entry = index_through(&log, 1).get(&path("a")).cloned().unwrap();
    let read = |store: &mut Store| drive(ValueRead::new(&ns(), Seq(1), &entry), store, no_hook).0;
    assert!(matches!(read(&mut store), Err(ReadFailure::Corrupt(_))));
    mutation::set(Some(Mutation::ReaderTrimmedAbove));
    let got = read(&mut store);
    mutation::set(None);
    assert_eq!(got.unwrap_err(), ReadFailure::Trimmed { oldest: Seq(1) });
}

#[cfg(feature = "mutation-testing")]
#[test]
fn ignores_marker_mutation_reads_corrupt() {
    use cambiumdb_core::mutation::{self, Mutation};
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    gc_at_4(&mut store, &log);
    mutation::set(Some(Mutation::ReaderIgnoresMarker));
    let got = state_at(&mut store, &log, q(&log, 2));
    mutation::set(None);
    assert!(matches!(got, Err(ReadFailure::Corrupt(_))), "{got:?}");
}

/// Ruling R58: clause 2 confirms with a `ckpt/` listing taken after the `trim/` List. Here a
/// retention-off thinner's cut is at 5 (checkpoint marker); the read at seq q3 fails on
/// damage (log/3 missing) with a stable listing of ckpt/5 alone. Before its `trim/` List a
/// lagging compactor writes the older checkpoint C = ckpt/2 and floors its GC there. The
/// re-list lacks C because C did not exist yet, not because it was deleted: the confirming
/// List shows it, so the read retries from C (ruling R60), meets the damage again with a
/// stable listing, and reads `Corrupt`.
#[test]
fn lagging_floor_written_after_relist_is_corrupt_not_trimmed() {
    let log = log6();
    let mut store = store_with(&log, &[5]);
    ckpt_marker(&mut store, &log, 5);
    drop_log(&mut store, [3]); // damage above the floor-to-be
    let (out, issued) = drive(
        StateReader::new(&ns(), q(&log, 3), last(&log)),
        &mut store,
        |req, store| {
            if is_trim_list(req) && !store.contains_key(&ckpt_key(&log, 2)) {
                put_ckpt(store, &log, 2);
                history(store, &log, 2);
            }
        },
    );
    match out {
        Err(ReadFailure::Corrupt(m)) => assert!(m.contains("log/"), "{m}"),
        other => panic!("expected Corrupt, got {other:?}"),
    }
    // The first List, the re-list, the confirming List (which shows C: retry), and the
    // retry's re-list (stable); a `trim/` List after each failed attempt.
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 4);
    assert_eq!(issued.iter().filter(|r| is_trim_list(r)).count(), 2);
    assert!(issued
        .iter()
        .any(|r| matches!(r, StorageRequest::Get { key, .. } if *key == ckpt_key(&log, 2))));
}

/// Re-review N1 (ruling R60): an honest store. GC at 3 trimmed log/2 and thinning cut at 5
/// (checkpoint marker) deleted ckpt/3. The read at q4 replays from log/1 into GC's hole with a
/// stable re-list of ckpt/5 alone. Then a lagging compactor writes C = ckpt/4 and floors its
/// GC there. Clause 2 holds against the re-list, but the confirming List shows C: the read
/// retries from C and succeeds, never `Corrupt`.
fn n1_store() -> (Vec<Built>, Store) {
    let log = log6();
    let mut store = store_with(&log, &[3, 5]);
    history(&mut store, &log, 3);
    drop_log(&mut store, [2]);
    ckpt_marker(&mut store, &log, 5);
    store.remove(&ckpt_key(&log, 3));
    (log, store)
}

fn lagging_c(log: &[Built]) -> impl FnMut(&StorageRequest, &mut Store) + '_ {
    move |req, store| {
        if is_trim_list(req) && !store.contains_key(&ckpt_key(log, 4)) {
            put_ckpt(store, log, 4);
            history(store, log, 4);
        }
    }
}

#[test]
fn lagging_checkpoint_after_relist_retries_not_corrupt() {
    let (log, mut store) = n1_store();
    let (out, issued) = drive(
        StateReader::new(&ns(), q(&log, 4), last(&log)),
        &mut store,
        lagging_c(&log),
    );
    assert_eq!(out.unwrap(), index_through(&log, 4));
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 3);
    assert_eq!(issued.iter().filter(|r| is_trim_list(r)).count(), 1);
}

/// The same race on the last attempt: no attempt is left to retry, so `Busy`.
#[test]
fn lagging_checkpoint_on_the_last_attempt_is_busy() {
    let (log, mut store) = n1_store();
    // Two attempts spent first: an unreadable qualifying checkpoint appears, then goes.
    let fake = ckpt_key(&log, 1);
    let mut lists = 0;
    let mut lagging = lagging_c(&log);
    let (out, _) = drive(
        StateReader::new(&ns(), q(&log, 4), last(&log)),
        &mut store,
        |req, store| {
            if is_ckpt_list(req) {
                lists += 1;
                match lists {
                    2 => drop(store.insert(fake.clone(), Bytes::from_static(b"x"))),
                    3 => drop(store.remove(&fake)),
                    _ => {}
                }
            }
            lagging(req, store);
        },
    );
    assert_eq!(
        out.unwrap_err(),
        ReadFailure::Busy {
            seq: q(&log, 4),
            attempts: READ_ATTEMPTS
        }
    );
}

/// Clause 2's confirming List costs one `ckpt/` List, on that path only.
#[test]
fn clause_two_confirms_with_one_more_list() {
    let (log, mut store) = thinned_floor(true);
    let (out, issued) = drive(
        StateReader::new(&ns(), q(&log, 3), last(&log)),
        &mut store,
        no_hook,
    );
    assert!(matches!(out, Err(ReadFailure::Trimmed { .. })));
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 3);
    assert_eq!(issued.iter().filter(|r| is_trim_list(r)).count(), 1);
}

/// Flips the last byte of `key`.
fn flip(store: &mut Store, key: &Key) {
    let mut bytes = store[key].to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    store.insert(key.clone(), Bytes::from(bytes));
}

#[test]
fn flipped_log_slot_at_or_above_floor_is_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    gc_at_4(&mut store, &log);
    flip(&mut store, &keys::log(&ns(), SegNo(5)));
    assert!(matches!(
        state_at(&mut store, &log, last(&log)),
        Err(ReadFailure::Corrupt(_))
    ));
}

/// A damaged floor checkpoint: the walk falls below the floor into GC's hole, and the message
/// names the skipped checkpoint too.
#[test]
fn flipped_floor_checkpoint_is_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    gc_at_4(&mut store, &log);
    let floor = ckpt_key(&log, 4);
    flip(&mut store, &floor);
    match state_at(&mut store, &log, q(&log, 5)) {
        Err(ReadFailure::Corrupt(m)) => {
            assert!(m.contains("log/"), "{m}");
            assert!(
                m.contains("skipped checkpoints") && m.contains(floor.as_str()),
                "{m}"
            );
        }
        other => panic!("expected Corrupt, got {other:?}"),
    }
}
