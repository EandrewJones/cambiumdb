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

/// A response that arrives after the read finished (a driver answering late or twice) is
/// ignored: the result stays the one the read reached.
#[test]
fn answer_after_done_is_ignored() {
    let log = log6();
    let requested = Seq(last(&log).0 + 1);
    let mut r = StateReader::new(&ns(), requested, last(&log));
    r.answer(StorageResponse::List(Ok(vec![])));
    match r.poll() {
        ReaderStep::Done(out) => assert_eq!(
            out.unwrap_err(),
            ReadFailure::BeyondLastSeq {
                requested,
                last: last(&log)
            }
        ),
        ReaderStep::Request(req) => panic!("finished read issued {req:?}"),
    }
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

/// A checkpoint the read skipped is reported with its reason (the engine logs each one), and
/// a read that skipped none reports none.
#[test]
fn skipped_checkpoint_is_reported() {
    let log = log6();
    let mut store = store_with(&log, &[2, 4]);
    let thinned = ckpt_key(&log, 4);
    let mut r = StateReader::new(&ns(), last(&log), last(&log));
    let out = loop {
        match r.poll() {
            ReaderStep::Request(req) => {
                if matches!(&req, StorageRequest::Get { key, .. } if *key == thinned) {
                    store.remove(&thinned);
                }
                let resp = exec(&mut store, &req);
                r.answer(resp);
            }
            ReaderStep::Done(out) => break out,
        }
    };
    assert_eq!(out.unwrap(), index_through(&log, 6));
    let skipped = r.skipped_checkpoints();
    assert_eq!(skipped.len(), 1, "{skipped:?}");
    assert!(skipped[0].contains(thinned.as_str()), "{skipped:?}");

    let mut store = store_with(&log, &[2, 4]);
    let mut r = StateReader::new(&ns(), last(&log), last(&log));
    while let ReaderStep::Request(req) = r.poll() {
        let resp = exec(&mut store, &req);
        r.answer(resp);
    }
    assert!(r.skipped_checkpoints().is_empty());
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

/// GC's floor is at 2 (log/1 below it is gone); its floor checkpoint ckpt/2 is missing, which
/// only damage can do while its marker is the largest: a read at 3 needs it, and reads
/// `Corrupt`.
#[test]
fn floor_checkpoint_missing_is_corrupt() {
    let log = log6();
    let mut store = store_with(&log, &[2, 5]);
    history(&mut store, &log, 2);
    drop_log(&mut store, [1]);
    store.remove(&ckpt_key(&log, 2));
    assert!(matches!(
        state_at(&mut store, &log, q(&log, 3)),
        Err(ReadFailure::Corrupt(_))
    ));
    assert_eq!(
        state_at(&mut store, &log, q(&log, 5)).unwrap(),
        index_through(&log, 5)
    );
}

#[test]
fn no_history_marker_never_trimmed() {
    // Retention off: no marker exists, so a failure is damage.
    let log = log6();
    let mut store = store_with(&log, &[5]);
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

/// `fetch` names the object and range the read Gets (the engine looks it up in its cache
/// first), and a tombstone fetches nothing.
#[test]
fn value_read_names_its_fetch() {
    let log = log6();
    let entry = index_through(&log, 2).get(&path("b")).cloned().unwrap();
    let r = ValueRead::new(&ns(), q(&log, 2), &entry);
    assert_eq!(
        r.fetch().cloned(),
        cambiumdb_core::index::fetch_for(&ns(), &entry)
    );
    assert!(r.fetch().is_some());
}

/// A blob is checked against its hash: bytes of the right size but other content are damage,
/// and the right bytes read back.
#[test]
fn blob_with_other_content_is_corrupt() {
    use cambiumdb_core::encoding::segment_hash;
    let good = b"blob-content".to_vec();
    let hash = segment_hash(&good);
    let entry = Entry {
        version: Seq(1),
        location: Location::Blob {
            segment: SegNo(1),
            hash,
        },
        metadata: Metadata::new(),
        size: good.len() as u64,
    };
    let key = keys::blob(&ns(), SegNo(1), &hash);
    let read = |store: &mut Store| drive(ValueRead::new(&ns(), Seq(1), &entry), store, no_hook).0;
    let mut store = Store::new();
    store.insert(key.clone(), Bytes::from(good.clone()));
    assert_eq!(read(&mut store).unwrap(), Some(Bytes::from(good.clone())));
    let mut bad = good;
    bad[0] ^= 1;
    store.insert(key, Bytes::from(bad));
    match read(&mut store) {
        Err(ReadFailure::Corrupt(m)) => assert!(m.contains("hash"), "{m}"),
        other => panic!("expected Corrupt, got {other:?}"),
    }
}

/// A value read's storage error ends it with that error, and a response after it finished is
/// ignored.
#[test]
fn value_read_storage_error_and_late_answer() {
    use cambiumdb_core::storage::StorageError;
    let log = log6();
    let entry = index_through(&log, 2).get(&path("b")).cloned().unwrap();
    let mut r = ValueRead::new(&ns(), q(&log, 2), &entry);
    assert!(matches!(r.poll(), ReaderStep::Request(_)));
    r.answer(StorageResponse::Get(Err(StorageError::Transient)));
    // Answered late, after the read finished: ignored.
    r.answer(StorageResponse::Get(Ok(None)));
    assert!(matches!(
        r.poll(),
        ReaderStep::Done(Err(ReadFailure::Storage(StorageError::Transient)))
    ));
}

/// A value read counts how it classified a failure.
#[cfg(feature = "coverage")]
#[test]
fn value_read_items_are_counted() {
    use cambiumdb_core::coverage::{Item, ReaderItem};
    let log = log6();
    let mut store = store_with(&log, &[4]);
    history(&mut store, &log, 4);
    drop_log(&mut store, [2]);
    let entry = index_through(&log, 2).get(&path("b")).cloned().unwrap();
    let mut r = ValueRead::new(&ns(), q(&log, 3), &entry);
    while let ReaderStep::Request(req) = r.poll() {
        let resp = exec(&mut store, &req);
        r.answer(resp);
    }
    assert_eq!(r.coverage().count(Item::Reader(ReaderItem::Trimmed)), 1);
    assert_eq!(r.coverage().count(Item::Reader(ReaderItem::Corrupt)), 0);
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
    // The storage error itself, not a mismatch: the driver decides whether to retry it.
    assert!(matches!(
        r.poll(),
        ReaderStep::Done(Err(ReadFailure::Storage(
            cambiumdb_core::storage::StorageError::Transient
        )))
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

/// A read at seq q3 fails on damage (log/3 missing) with a stable listing of ckpt/5 alone.
/// Before its `trim/` List a lagging compactor writes the older checkpoint ckpt/2 and floors
/// its GC there: the read is above that marker, so the damage reads `Corrupt`, not `Trimmed`.
#[test]
fn lagging_floor_written_after_relist_is_corrupt_not_trimmed() {
    let log = log6();
    let mut store = store_with(&log, &[5]);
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
    // The first List and the stable re-list; one `trim/` List after the failed attempt.
    assert_eq!(issued.iter().filter(|r| is_ckpt_list(r)).count(), 2);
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
