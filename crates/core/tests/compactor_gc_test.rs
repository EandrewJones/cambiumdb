//! The compactor's garbage collection (compaction-retention spec sections 3.1 to 3.3): the
//! floor, sweeps and steady passes, racing compactors, and the GC mutations.
mod compactor_support;
mod support;

use bytes::Bytes;
use cambiumdb_core::compactor::{Compactor, CompactorConfig, CompactorInput, CompactorOutput};
use cambiumdb_core::encoding::{encode_checkpoint, encode_summary};
use cambiumdb_core::keys;
use cambiumdb_core::owner::{Notice, StateMachine};
use cambiumdb_core::retention::LogRetention;
use cambiumdb_core::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use cambiumdb_core::types::*;
use compactor_support::*;
use std::collections::BTreeMap;
use support::{build_next, ns, Built, SegSpec};

// ---- garbage collection (spec section 3) --------------------------------------------------

/// What a segment of a [`chain`] holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seg {
    /// One inline put of the path.
    Put(&'static str),
    /// An empty fence: the first segment of its epoch.
    Fence,
    /// One blob put of path "blob", content hash `[n; 32]`.
    Blob(u8),
}

fn blob_hash(n: u8) -> [u8; 32] {
    [n; 32]
}

/// A chained log from slot 1: `(epoch, what)` per segment.
fn chain(specs: &[(u64, Seg)]) -> Vec<Built> {
    let mut out: Vec<Built> = Vec::new();
    for (i, &(epoch, what)) in specs.iter().enumerate() {
        let no = i as u64 + 1;
        let (last_seq, prev) = out
            .last()
            .map_or((0, [0; 32]), |b| (b.segment.header.last_seq.0, b.hash));
        let spec = match what {
            Seg::Fence => SegSpec::puts(epoch, vec![]),
            Seg::Put(p) => SegSpec::puts(epoch, vec![(no as u8, p, b"v")]),
            Seg::Blob(_) => SegSpec::puts(epoch, vec![(no as u8, "blob", b"x")]),
        };
        let mut b = build_next(&ns(), no, last_seq, prev, &spec, no);
        if let Seg::Blob(n) = what {
            for e in &mut b.segment.entries {
                for u in e.updates.values_mut() {
                    *u = LoggedUpdate::Put {
                        content: Content::Blob {
                            hash: blob_hash(n),
                            size: 1 << 20,
                        },
                        metadata: Metadata::new(),
                    };
                }
            }
            let (bytes, segment) = cambiumdb_core::encoding::encode_segment_filled(&b.segment);
            let hash = cambiumdb_core::encoding::segment_hash(&bytes);
            b = Built {
                segment,
                bytes,
                hash,
            };
        }
        out.push(b);
    }
    out
}

/// A checkpoint every `n` segments, log retention keeping `keep`.
fn retaining(n: u64, keep: u32) -> CompactorConfig {
    CompactorConfig {
        log_retention: Some(LogRetention {
            keep_checkpoints: keep,
        }),
        ..every(n)
    }
}

fn log_key(s: u64) -> Key {
    keys::log(&ns(), SegNo(s))
}

fn blob_key(s: u64, n: u8) -> Key {
    keys::blob(&ns(), SegNo(s), &blob_hash(n))
}

/// The blob keys a segment of `log` refers to.
fn blobs_of(b: &Built) -> Vec<Key> {
    b.segment
        .entries
        .iter()
        .flat_map(|e| e.updates.values())
        .filter_map(|u| match u {
            LoggedUpdate::Put {
                content: Content::Blob { hash, .. },
                ..
            } => Some(keys::blob(&ns(), b.segment.header.segment, hash)),
            _ => None,
        })
        .collect()
}

/// The `GcPass` notices so far: floor, deleted, pinned segments, pinned bytes, live bytes.
fn gc_passes(notices: &[Notice]) -> Vec<(SegNo, u64, u64, u64, u64)> {
    notices
        .iter()
        .filter_map(|n| match n {
            Notice::GcPass {
                floor,
                deleted,
                pinned_segments,
                pinned_bytes,
                live_bytes,
            } => Some((
                *floor,
                *deleted,
                *pinned_segments,
                *pinned_bytes,
                *live_bytes,
            )),
            _ => None,
        })
        .collect()
}

fn is_log_list(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::List { prefix }
        if prefix.as_str().starts_with(keys::log_prefix(&ns()).as_str()))
}

impl Harness {
    /// Lands `slots` with notices, each segment's blobs stored first, as an owner would.
    fn land_blobs(
        &mut self,
        c: &mut Compactor,
        log: &[Built],
        slots: std::ops::RangeInclusive<u64>,
    ) {
        for s in slots {
            let b = &log[s as usize - 1];
            for k in blobs_of(b) {
                self.objects.insert(k, Bytes::from_static(b"blob"));
            }
            self.store_log(std::slice::from_ref(b));
            self.input(c, committed(b, true));
            self.settle(c);
        }
    }

    fn has(&self, k: &Key) -> bool {
        self.objects.contains_key(k)
    }

    /// For each GC pass, in order, whether it listed `log/` (a sweep).
    fn sweeps(&self) -> Vec<bool> {
        let mut out = Vec::new();
        let mut listed = false;
        for o in &self.outputs {
            match o {
                CompactorOutput::Storage { request, .. } if is_log_list(request) => listed = true,
                CompactorOutput::Notice(Notice::GcPass { .. }) => {
                    out.push(listed);
                    listed = false;
                }
                _ => {}
            }
        }
        out
    }
}

/// Slots 1 to 8. Epochs start at 1, 4 (an empty fence) and 8 (an empty fence). "a" is put at
/// 1, 2, 6 and 7; "blob" at 3 (blob 1) and 5 (blob 2, which overwrites it). At 8 the live
/// values are "a" at 7 (inline) and blob 2 at 5.
fn fenced_log() -> Vec<Built> {
    chain(&[
        (1, Seg::Put("a")),
        (1, Seg::Put("a")),
        (1, Seg::Blob(1)),
        (2, Seg::Fence),
        (2, Seg::Blob(2)),
        (2, Seg::Put("a")),
        (2, Seg::Put("a")),
        (3, Seg::Fence),
    ])
}

/// The orphaned summary at 3 that thinning leaves (`compactor_test`'s
/// `unknown_summaries_are_not_eligible`) goes with GC, whose `sum/` listing comes first.
#[test]
fn gc_deletes_orphaned_summaries_below_floor() {
    // GC deletes the orphan below its floor. Loading `ckpt/2` taught the
    // compactor its sha, so `sum/2` verifies: with 2 and 4 eligible and 1 kept, the floor is 4.
    let h = unknown_summaries_with(CompactorConfig {
        log_retention: Some(LogRetention {
            keep_checkpoints: 1,
        }),
        ..with_keep(2, u32::MAX)
    });
    assert_eq!(ckpts_left(&h), vec![4]);
    assert_eq!(summaries_left(&h), vec![4]);
    assert_eq!(gc_passes(&h.notices).first().map(|p| p.0), Some(SegNo(4)));
}

/// [`fenced_log`] landed under a checkpoint every 2 segments, log retention keeping 1.
fn fenced_run() -> (Harness, Vec<Built>) {
    let mut h = Harness::new();
    let log = fenced_log();
    let mut c = h.start(retaining(2, 1));
    h.land_blobs(&mut c, &log, 1..=8);
    assert!(h.closed.is_none(), "{:?}", h.closed);
    (h, log)
}

#[test]
fn gc_trims_below_floor_keeps_fences_and_pins() {
    let (h, log) = fenced_run();

    let ck = |s: u64| keys::ckpt(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq);
    let sm = |s: u64| keys::sum(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq);
    let mk = |s: u64| keys::trim(&ns(), SegNo(s), log[s as usize - 1].segment.header.last_seq);
    let present = [
        log_key(1), // fence
        log_key(4), // fence
        log_key(7), // pinned: "a"
        log_key(8), // the floor's own slot (and a fence)
        blob_key(5, 2),
        ck(8),
        sm(8),
        mk(8), // the largest history marker
    ];
    let absent = [
        log_key(2),
        log_key(3),
        log_key(5),
        log_key(6),
        blob_key(3, 1),
        ck(2),
        ck(4),
        ck(6),
        sm(2),
        sm(4),
        sm(6),
        mk(2),
        mk(4),
        mk(6),
    ];
    for k in &present {
        assert!(h.has(k), "{} was deleted", k.as_str());
    }
    for k in &absent {
        assert!(!h.has(k), "{} is still there", k.as_str());
    }
    // Nothing but log slots, blobs, checkpoints and summaries is ever deleted, and never an
    // epoch record.
    for r in &h.issued {
        if let StorageRequest::Delete { key } = r {
            assert!(!key.as_str().contains("/epoch/"), "{key:?}");
        }
    }

    let passes = gc_passes(&h.notices);
    assert_eq!(passes.len(), 4, "a pass after each checkpoint: {passes:?}");
    let (floor, _, pinned_segments, pinned_bytes, live_bytes) = *passes.last().unwrap();
    assert_eq!(floor, SegNo(8));
    assert_eq!(pinned_segments, 1);
    assert_eq!(
        pinned_bytes,
        log[6].bytes.len() as u64,
        "slot 7's size came with its notice"
    );
    assert_eq!(live_bytes, 1 + (1 << 20), "\"a\" and blob 2");
    let deleted: u64 = passes.iter().map(|p| p.1).sum();
    // The absent keys, plus the checkpoint markers of ckpt/2, 4 and 6, which never existed
    // (deleting a missing key counts too).
    assert_eq!(deleted, absent.len() as u64 + 3);
}

#[test]
fn gc_steady_state_issues_no_log_list() {
    let mut h = Harness::new();
    let log = log_of(12);
    let mut c = h.start(retaining(2, 1));
    land(&mut h, &mut c, &log, 1..=2);
    assert_eq!(gc_passes(&h.notices).len(), 1);
    assert!(
        h.issued.iter().any(is_log_list),
        "the first pass after start is a sweep"
    );
    let first = h.issued.len();
    land(&mut h, &mut c, &log, 3..=12);
    assert_eq!(gc_passes(&h.notices).len(), 6);
    let later: Vec<&StorageRequest> = h.issued[first..]
        .iter()
        .filter(|r| is_log_list(r))
        .collect();
    assert!(later.is_empty(), "{later:?}");
    // Each steady pass lists only `sum/` and `ckpt/`, besides the write's own `ckpt/` List.
    let lists = h.issued[first..]
        .iter()
        .filter(|r| matches!(r, StorageRequest::List { .. }))
        .count();
    assert_eq!(lists, 5 * 3);
    // By number: every slot below the floor 12 went (log_of's paths are overwritten every 6
    // segments, so 7 to 11 are pinned at 12).
    for s in 2..=6 {
        assert!(!h.has(&log_key(s)), "log/{s}");
    }
    for s in 7..=12 {
        assert!(h.has(&log_key(s)), "log/{s}");
    }
    assert!(h.has(&log_key(1)), "the first epoch's start is a fence");
}

/// Drives `c` until a GC pass is under way, answering everything in order.
fn run_until_gc(h: &mut Harness, c: &mut Compactor) {
    for _ in 0..10_000 {
        if c.phase_name() == "gc" {
            return;
        }
        if h.grant_due {
            h.grant_due = false;
            h.input(c, CompactorInput::Grant);
            continue;
        }
        let (req, request) = h.outstanding.pop_front().expect("a request before GC");
        let resp = h.apply(&request);
        h.input(c, CompactorInput::Storage { req, resp });
    }
    panic!("no GC pass started");
}

#[test]
fn gc_pass_keeps_the_resident_index_reads() {
    // A notice without bytes during a GC pass makes the resident index Get its slot (and
    // that Get may wait on a retry timer). Ending the pass drops only GC requests and timers:
    // the Get stands, so the slot is read once, not again when the pass ends.
    for retry in [false, true] {
        let mut h = Harness::new();
        let log = log_of(4);
        let mut c = h.start(retaining(2, 1));
        land(&mut h, &mut c, &log, 1..=1);
        h.store_log(&log[1..2]);
        h.input(&mut c, committed(&log[1], true));
        run_until_gc(&mut h, &mut c);

        h.store_log(&log[2..3]);
        h.input(&mut c, committed(&log[2], false));
        let get3 =
            |r: &StorageRequest| matches!(r, StorageRequest::Get { key, .. } if *key == log_key(3));
        assert_eq!(h.issued.iter().filter(|r| get3(r)).count(), 1);
        if retry {
            let i = h.outstanding.iter().position(|(_, r)| get3(r)).unwrap();
            let (req, _) = h.outstanding.remove(i).unwrap();
            h.input(
                &mut c,
                CompactorInput::Storage {
                    req,
                    resp: StorageResponse::Get(Err(StorageError::Transient)),
                },
            );
        }
        // The pass runs to its end with the slot's Get (or its retry) held back.
        while c.phase_name() == "gc" {
            let i = h
                .outstanding
                .iter()
                .position(|(_, r)| !get3(r))
                .expect("a GC request");
            let (req, request) = h.outstanding.remove(i).unwrap();
            let resp = h.apply(&request);
            h.input(&mut c, CompactorInput::Storage { req, resp });
        }
        assert_eq!(gc_passes(&h.notices).len(), 1);
        assert_eq!(
            h.issued.iter().filter(|r| get3(r)).count(),
            1,
            "retry {retry}: the end of the pass issued no second Get of log/3"
        );
        // The retry timer, if any, fires within a second.
        let t = h.now.0 + 1_000_000;
        h.advance_to(&mut c, t);
        assert_eq!(c.index().map(|i| i.last_segment()), Some(SegNo(3)));
        assert!(h.closed.is_none(), "{:?}", h.closed);
    }
}

#[test]
fn gc_sweep_every_n() {
    let mut h = Harness::new();
    let log = log_of(10);
    let mut c = h.start(CompactorConfig {
        gc_sweep_every: 2,
        ..retaining(2, 1)
    });
    land(&mut h, &mut c, &log, 1..=10);
    assert_eq!(h.sweeps(), vec![true, false, true, false, true]);
}

#[test]
fn gc_sweeps_stray_below_floor() {
    let mut h = Harness::new();
    // "a" again and again: below the floor only the first epoch's start is kept.
    let log = chain(&[(1, Seg::Put("a")); 10]);
    let mut c = h.start(CompactorConfig {
        gc_sweep_every: 2,
        ..retaining(2, 1)
    });
    land(&mut h, &mut c, &log, 1..=4);
    assert_eq!(h.sweeps(), vec![true, false]);
    assert!(!h.has(&log_key(2)) && !h.has(&log_key(3)));
    // A recovering owner's junk fence in the hole at 2, and a blob orphaned at slot 3 by an
    // owner that lost it: in no summary, below the floor (4), and listed only by a sweep.
    let junk = log_key(2);
    let orphan = blob_key(3, 9);
    h.objects.insert(junk.clone(), Bytes::from_static(b"junk"));
    h.objects
        .insert(orphan.clone(), Bytes::from_static(b"orphan"));
    land(&mut h, &mut c, &log, 5..=6);
    assert_eq!(h.sweeps(), vec![true, false, true]);
    assert!(!h.has(&junk) && !h.has(&orphan), "the sweep found both");

    // Planted again before a steady pass: it deletes by number only from the old floor up,
    // so both wait for the next sweep.
    h.objects.insert(junk.clone(), Bytes::from_static(b"junk"));
    h.objects
        .insert(orphan.clone(), Bytes::from_static(b"orphan"));
    land(&mut h, &mut c, &log, 7..=8);
    assert_eq!(h.sweeps(), vec![true, false, true, false]);
    assert!(h.has(&junk) && h.has(&orphan));
    land(&mut h, &mut c, &log, 9..=10);
    assert!(!h.has(&junk) && !h.has(&orphan));
    // A stray at or above the floor stays: the floor's slot is never listed by a sweep.
    assert!(h.has(&log_key(10)));
}

#[test]
fn no_log_retention_no_log_deletes() {
    let mut h = Harness::new();
    let log = chain(&[
        (1, Seg::Put("a")),
        (1, Seg::Blob(1)),
        (1, Seg::Put("a")),
        (1, Seg::Blob(2)),
        (2, Seg::Fence),
        (2, Seg::Put("a")),
        (2, Seg::Blob(3)),
        (2, Seg::Put("a")),
    ]);
    let mut c = h.start(every(2));
    h.land_blobs(&mut c, &log, 1..=8);
    let deletes: Vec<&Key> = h
        .issued
        .iter()
        .filter_map(|r| match r {
            StorageRequest::Delete { key } => Some(key),
            _ => None,
        })
        .collect();
    assert!(!deletes.is_empty(), "thinning still deletes checkpoints");
    for k in deletes {
        let checkpoint_marker =
            keys::parse_trim(k).is_some_and(|(_, _, kind)| kind == keys::MarkerKind::Checkpoint);
        assert!(
            k.as_str().contains("/ckpt/") || k.as_str().contains("/sum/") || checkpoint_marker,
            "{k:?}"
        );
    }
    assert!(gc_passes(&h.notices).is_empty());
    assert!(!h.issued.iter().any(is_log_list));
    for s in 1..=8 {
        assert!(h.has(&log_key(s)));
    }
}

/// Two compactors on one store, keeping 1 and 2, every request answered in a random order
/// across both, with notices delivered between: each deletes only below a floor a present
/// eligible checkpoint witnesses, so whatever the interleaving the newest checkpoint ever
/// written is present, every kept fence is, and every live entry of the log's replay resolves
/// to a present object.
#[test]
fn two_compactors_race() {
    let trimmed = (0..64u64).filter(|&seed| race(seed)).count();
    // GC follows a write, so a seed where one compactor wrote little may trim nothing (with
    // lost notices the other can write the only late checkpoint); most trim.
    assert!(
        trimmed >= 48,
        "only {trimmed} of 64 seeds deleted a log slot"
    );
}

/// The fence witness's precondition (spec section 3.2): a checkpoint and its summary above
/// slot `s` are stored, so any List after the delete sees what trimmed it.
fn witnessed(objects: &BTreeMap<Key, Bytes>, s: u64) -> bool {
    objects
        .keys()
        .filter_map(keys::parse_ckpt)
        .any(|(c, q)| c.0 > s && objects.contains_key(&keys::sum(&ns(), c, q)))
}

/// Whether a stored history marker covers `key` (spec section 3.6.1): log slots below its
/// floor, blobs at or below it, checkpoints, summaries and markers below its pair. A marker is
/// deleted only after a higher one is confirmed, so the largest stored one covers the most.
fn covered(objects: &BTreeMap<Key, Bytes>, key: &Key) -> bool {
    let Some((f, q)) =
        cambiumdb_core::retention::largest_markers(&objects.keys().cloned().collect::<Vec<_>>())
            .history
    else {
        return false;
    };
    if let Some((s, sq, _)) = keys::parse_trim(key) {
        (s, sq) < (f, q)
    } else if let Some(c) = keys::parse_ckpt(key).or_else(|| keys::parse_sum(key)) {
        c < (f, q)
    } else if let Some((s, _)) = keys::parse_blob(key) {
        s <= f
    } else if key.as_str().starts_with(keys::log_prefix(&ns()).as_str()) {
        keys::parse_number(key).is_some_and(|s| s < f.0)
    } else {
        false
    }
}

/// One interleaving; whether any log slot was deleted. Every applied delete of a log slot
/// is checked to be witnessed.
fn race(seed: u64) -> bool {
    let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut next = move |n: usize| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        (rng % n as u64) as usize
    };
    let mut specs = Vec::new();
    let paths = ["a", "b", "c"];
    for i in 0..30u64 {
        let epoch = 1 + i / 10;
        let what = match i % 10 {
            0 if i > 0 => Seg::Fence,
            3 | 7 => Seg::Blob(i as u8),
            _ => Seg::Put(paths[(i as usize * 7 + seed as usize) % 3]),
        };
        specs.push((epoch, what));
    }
    let log = chain(&specs);

    let mut objects: BTreeMap<Key, Bytes> = BTreeMap::new();
    let configs = [
        CompactorConfig {
            gc_sweep_every: 3,
            probe_window: 2,
            ..retaining(2, 1)
        },
        CompactorConfig {
            gc_sweep_every: 2,
            probe_window: 3,
            ..retaining(3, 2)
        },
    ];
    let mut cs: Vec<Compactor> = Vec::new();
    let mut outstanding: Vec<Vec<(ReqId, StorageRequest)>> = vec![Vec::new(), Vec::new()];
    let mut wake: Vec<Option<Instant>> = vec![None, None];
    let mut grant: Vec<bool> = vec![false, false];
    let mut created: Vec<(SegNo, Seq)> = Vec::new();
    let mut now = Instant(0);
    let mut landed = 0usize;
    fn take(
        i: usize,
        c: &mut Compactor,
        outstanding: &mut [Vec<(ReqId, StorageRequest)>],
        wake: &mut [Option<Instant>],
        grant: &mut [bool],
    ) {
        while let Some(out) = c.poll() {
            match out {
                CompactorOutput::Storage { req, request } => outstanding[i].push((req, request)),
                CompactorOutput::WakeAt(t) => wake[i] = Some(t),
                CompactorOutput::WantGrant => grant[i] = true,
                CompactorOutput::Closed { reason } => panic!("compactor {i} closed: {reason:?}"),
                _ => {}
            }
        }
    }
    for (i, config) in configs.iter().enumerate() {
        let (c, initial) = Compactor::new(*config, ns(), now);
        cs.push(c);
        for out in initial {
            if out == CompactorOutput::WantGrant {
                grant[i] = true;
            }
        }
    }
    for _ in 0..200_000 {
        let busy: Vec<usize> = (0..2)
            .filter(|&i| grant[i] || !outstanding[i].is_empty())
            .collect();
        let land_now = landed < log.len() && (busy.is_empty() || next(4) == 0);
        if land_now {
            let b = &log[landed];
            for k in blobs_of(b) {
                objects.insert(k, Bytes::from_static(b"blob"));
            }
            objects.insert(log_key(landed as u64 + 1), b.bytes.clone());
            landed += 1;
            for (i, c) in cs.iter_mut().enumerate() {
                // A notice now and then goes missing; the fallback poll finds the slot.
                if next(5) > 0 {
                    c.handle(committed(b, next(2) == 0), now);
                    take(i, c, &mut outstanding, &mut wake, &mut grant);
                }
            }
            continue;
        }
        if let Some(&i) = busy.get(next(busy.len().max(1))) {
            if grant[i] && (outstanding[i].is_empty() || next(2) == 0) {
                grant[i] = false;
                cs[i].handle(CompactorInput::Grant, now);
            } else {
                let pick = next(outstanding[i].len());
                let (req, request) = outstanding[i].remove(pick);
                let resp = match &request {
                    StorageRequest::PutIfAbsent { key, bytes } => {
                        if objects.contains_key(key) {
                            StorageResponse::Put(Ok(PutOutcome::AlreadyExists))
                        } else {
                            if let Some(c) = keys::parse_ckpt(key) {
                                created.push(c);
                            }
                            objects.insert(key.clone(), bytes.clone());
                            StorageResponse::Put(Ok(PutOutcome::Created))
                        }
                    }
                    StorageRequest::Get { key, .. } => {
                        StorageResponse::Get(Ok(objects.get(key).cloned()))
                    }
                    StorageRequest::Delete { key } => {
                        // A log slot is deleted only by a pass, below the floor it reports.
                        if let Some(slot) = key
                            .as_str()
                            .starts_with(keys::log_prefix(&ns()).as_str())
                            .then(|| keys::parse_number(key))
                            .flatten()
                        {
                            assert!(
                                cs[i].gc_floor().is_some_and(|f| slot < f.0),
                                "seed {seed}: log/{slot} deleted outside a pass's floor {:?}",
                                cs[i].gc_floor()
                            );
                        }
                        // Some deletes fail: Transient (not applied), or Ambiguous (applied
                        // or not); the compactor retries both.
                        let (applied, resp) = match next(8) {
                            0 => (false, Err(StorageError::Transient)),
                            1 => (true, Err(StorageError::Ambiguous)),
                            2 => (false, Err(StorageError::Ambiguous)),
                            _ => (true, Ok(())),
                        };
                        if applied {
                            assert!(
                                covered(&objects, key),
                                "seed {seed}: {} deleted with no history marker covering it",
                                key.as_str()
                            );
                            if let Some(s) = key
                                .as_str()
                                .starts_with(keys::log_prefix(&ns()).as_str())
                                .then(|| keys::parse_number(key))
                                .flatten()
                            {
                                assert!(
                                    witnessed(&objects, s),
                                    "seed {seed}: log/{s} deleted with no checkpoint and \
                                     summary above it"
                                );
                            }
                            objects.remove(key);
                        }
                        StorageResponse::Delete(resp)
                    }
                    StorageRequest::List { prefix } => StorageResponse::List(Ok(objects
                        .keys()
                        .filter(|k| k.as_str().starts_with(prefix.as_str()))
                        .rev()
                        .cloned()
                        .collect())),
                };
                cs[i].handle(CompactorInput::Storage { req, resp }, now);
            }
            take(i, &mut cs[i], &mut outstanding, &mut wake, &mut grant);
            continue;
        }
        // Quiet: wake the earliest timer, or stop once every slot has landed and both are
        // idle with the whole log seen.
        let due = (0..2).filter_map(|i| wake[i].map(|t| (t, i))).min();
        let settled = landed == log.len()
            && cs
                .iter()
                .all(|c| c.phase_name() == "idle" && c.known_tail().0 >= log.len() as u64);
        match due {
            Some(_) if settled => break,
            Some((t, i)) => {
                wake[i] = None;
                now = now.max(t);
                cs[i].handle(CompactorInput::Tick, now);
                take(i, &mut cs[i], &mut outstanding, &mut wake, &mut grant);
            }
            None => break,
        }
    }
    assert_eq!(landed, log.len(), "seed {seed}: the run stalled");
    assert!(
        cs.iter().all(|c| c.gc_floor().is_none()),
        "seed {seed}: an idle compactor reports a pass's floor"
    );

    let newest = created.iter().max().expect("a checkpoint was written");
    assert!(
        objects.contains_key(&keys::ckpt(&ns(), newest.0, newest.1)),
        "seed {seed}: the newest checkpoint ever written ({newest:?}) was deleted"
    );
    let index = replay(&log);
    for s in index.epoch_starts() {
        assert!(
            objects.contains_key(&log_key(s.0)),
            "seed {seed}: fence {s:?} deleted"
        );
    }
    for p in ["a", "b", "c", "blob"] {
        let Some(e) = index.get(&Path::new(p).unwrap()) else {
            continue;
        };
        let key = match e.location {
            Location::Inline { segment, .. } => log_key(segment.0),
            Location::Blob { segment, hash } => keys::blob(&ns(), segment, &hash),
            Location::Tombstone => continue,
        };
        assert!(
            objects.contains_key(&key),
            "seed {seed}: live {p} at {} is gone",
            key.as_str()
        );
    }
    let deleted_logs = (1..=log.len() as u64)
        .filter(|s| !objects.contains_key(&log_key(*s)))
        .count();
    deleted_logs > 0
}

// ---- trim markers (spec section 3.6) -------------------------------------------------------

fn is_marker_put(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::PutIfAbsent { key, .. }
        if keys::parse_trim(key).is_some_and(|(_, _, k)| k == keys::MarkerKind::History))
}

fn is_delete(r: &StorageRequest) -> bool {
    matches!(r, StorageRequest::Delete { .. })
}

/// The history marker of checkpoint `s` of a `log_of` log (one op per segment).
fn marker(s: u64) -> Key {
    keys::trim(&ns(), SegNo(s), Seq(s))
}

/// Lands `slots` with notices and answers every request in order, except a history marker's
/// put, which is taken out and returned once nothing else is outstanding.
fn run_to_marker(
    h: &mut Harness,
    c: &mut Compactor,
    log: &[Built],
    slots: std::ops::RangeInclusive<u64>,
) -> (ReqId, StorageRequest) {
    for s in slots {
        let b = &log[s as usize - 1];
        h.store_log(std::slice::from_ref(b));
        h.input(c, committed(b, true));
    }
    let mut held = None;
    for _ in 0..100_000 {
        if h.grant_due {
            h.grant_due = false;
            h.input(c, CompactorInput::Grant);
            continue;
        }
        let Some((req, request)) = h.outstanding.pop_front() else {
            return held.expect("a history marker put");
        };
        if is_marker_put(&request) {
            assert!(
                held.is_none(),
                "a second marker put while one is outstanding"
            );
            held = Some((req, request));
            continue;
        }
        let resp = h.apply(&request);
        h.input(c, CompactorInput::Storage { req, resp });
    }
    panic!("did not settle");
}

/// A compactor that has run one pass (floor 2) over `log_of(8)`, keeping 1, a checkpoint every
/// 2; the next pass's marker put (floor 4) is outstanding, returned with the number of
/// requests issued before that pass.
fn second_pass_marker(h: &mut Harness) -> (Compactor, Vec<Built>, ReqId, StorageRequest, usize) {
    let log = log_of(8);
    let mut c = h.start(retaining(2, 1));
    land(h, &mut c, &log, 1..=2);
    assert_eq!(gc_passes(&h.notices).len(), 1);
    let before = h.issued.len();
    let (req, put) = run_to_marker(h, &mut c, &log, 3..=4);
    (c, log, req, put, before)
}

#[test]
fn gc_puts_marker_before_any_delete() {
    let mut h = Harness::new();
    let (mut c, _, req, put, before) = second_pass_marker(&mut h);
    assert_eq!(
        put,
        StorageRequest::PutIfAbsent {
            key: marker(4),
            bytes: Bytes::new(),
        },
        "the floor's marker, empty"
    );
    // The floor was chosen on the last GC read; the marker put is the very next request, and
    // nothing has been deleted since the pass began.
    assert_eq!(h.issued.last(), Some(&put));
    let since = &h.issued[before..];
    assert!(!since.iter().any(is_delete), "{since:?}");
    assert!(h.outstanding.is_empty());
    assert_eq!(c.phase_name(), "gc");

    let resp = h.apply(&put);
    h.input(&mut c, CompactorInput::Storage { req, resp });
    h.settle(&mut c);
    let since = &h.issued[before..];
    let first_delete = since.iter().position(is_delete).expect("deletes");
    let marker_at = since.iter().position(|r| *r == put).unwrap();
    assert!(marker_at < first_delete);
    assert_eq!(gc_passes(&h.notices).len(), 2);
    assert!(!h.has(&ckpt_key(2)) && h.has(&marker(4)) && !h.has(&marker(2)));
}

#[test]
fn gc_marker_ambiguous_retries_then_deletes() {
    let mut h = Harness::new();
    let (mut c, _, req, put, before) = second_pass_marker(&mut h);
    // It landed, but the answer is lost.
    h.apply(&put);
    h.input(
        &mut c,
        CompactorInput::Storage {
            req,
            resp: StorageResponse::Put(Err(StorageError::Ambiguous)),
        },
    );
    h.settle(&mut c);
    assert!(
        !h.issued[before..].iter().any(is_delete),
        "nothing meanwhile"
    );
    let wake = h.wake.expect("a retry timer");
    h.advance_to(&mut c, wake.0);
    let puts = h.issued[before..].iter().filter(|r| **r == put).count();
    assert_eq!(puts, 2, "the same put again");
    assert!(h.issued[before..].iter().any(is_delete));
    assert_eq!(gc_passes(&h.notices).len(), 2);
    assert!(h.closed.is_none());
}

#[test]
fn gc_marker_already_exists_counts_as_confirmed() {
    // An equal marker from an earlier attempt or a racing compactor is as good as ours.
    let mut h = Harness::new();
    let log = log_of(4);
    h.objects.insert(marker(4), Bytes::new());
    let mut c = h.start(retaining(2, 1));
    land(&mut h, &mut c, &log, 1..=4);
    let puts = h.issued.iter().filter(|r| is_marker_put(r)).count();
    assert_eq!(puts, 2, "one per pass, not retried");
    assert!(!h.has(&ckpt_key(2)), "the second pass deleted");
    assert_eq!(gc_passes(&h.notices).len(), 2);
}

#[test]
fn gc_marker_transient_never_deletes_meanwhile() {
    let mut h = Harness::new();
    let (mut c, _, req, put, before) = second_pass_marker(&mut h);
    let mut req = req;
    for _ in 0..3 {
        h.input(
            &mut c,
            CompactorInput::Storage {
                req,
                resp: StorageResponse::Put(Err(StorageError::Transient)),
            },
        );
        h.settle(&mut c);
        assert!(!h.issued[before..].iter().any(is_delete));
        let wake = h.wake.expect("a retry timer");
        h.wake = None;
        h.now = wake;
        h.input(&mut c, CompactorInput::Tick);
        let (r, again) = h.outstanding.pop_front().expect("the put again");
        assert_eq!(again, put);
        assert!(h.outstanding.is_empty());
        req = r;
    }
    let resp = h.apply(&put);
    h.input(&mut c, CompactorInput::Storage { req, resp });
    h.settle(&mut c);
    assert!(h.issued[before..].iter().any(is_delete));
    assert_eq!(gc_passes(&h.notices).len(), 2);
}

#[test]
fn gc_deletes_old_markers_last() {
    let mut h = Harness::new();
    let log = log_of(6);
    let mut c = h.start(retaining(2, 1));
    land(&mut h, &mut c, &log, 1..=2);
    assert!(h.has(&marker(2)));
    let before = h.issued.len();
    land(&mut h, &mut c, &log, 3..=4);
    let deletes: Vec<&Key> = h.issued[before..]
        .iter()
        .filter_map(|r| match r {
            StorageRequest::Delete { key } => Some(key),
            _ => None,
        })
        .collect();
    let last_sum = deletes
        .iter()
        .rposition(|k| keys::parse_sum(k).is_some())
        .expect("sum/2 deleted");
    let markers: Vec<usize> = deletes
        .iter()
        .enumerate()
        .filter(|(_, k)| keys::parse_trim(k).is_some())
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        markers
            .iter()
            .map(|&i| deletes[i].clone())
            .collect::<Vec<_>>(),
        vec![marker(2), keys::trim_ckpt(&ns(), SegNo(2), Seq(2))],
        "the previous floor's markers, with no listing"
    );
    assert!(markers.iter().all(|&i| i > last_sum), "{deletes:?}");
    assert_eq!(
        h.lists_of(&keys::trim_prefix(&ns())),
        1,
        "only the first (sweep) pass listed trim/"
    );
    assert!(!h.has(&marker(2)) && h.has(&marker(4)));
}

#[test]
fn gc_sweep_lists_trim_and_deletes_markers_below_floor() {
    let mut h = Harness::new();
    let log = log_of(4);
    // Left by earlier passes (a crash between a pass's deletes and its marker deletes), and a
    // racing compactor's higher marker.
    let low = [
        keys::trim(&ns(), SegNo(1), Seq(1)),
        keys::trim_ckpt(&ns(), SegNo(1), Seq(1)),
    ];
    let high = [marker(40), keys::trim_ckpt(&ns(), SegNo(40), Seq(40))];
    for k in low.iter().chain(&high) {
        h.objects.insert(k.clone(), Bytes::new());
    }
    let mut c = h.start(retaining(2, 1));
    land(&mut h, &mut c, &log, 1..=2);
    assert_eq!(h.sweeps(), vec![true]);
    assert_eq!(h.lists_of(&keys::trim_prefix(&ns())), 1);
    for k in &low {
        assert!(!h.has(k), "{} is still there", k.as_str());
    }
    for k in high.iter().chain([&marker(2)]) {
        assert!(h.has(k), "{} was deleted", k.as_str());
    }
}

#[test]
fn thinning_skipped_with_log_retention() {
    // Thinning would keep 2 (cut 4 at ckpt/6, deleting ckpt/2 before this pass's marker);
    // with log retention on it is skipped, and every delete follows its pass's marker.
    let mut h = Harness::new();
    let log = log_of(8);
    let mut c = h.start(retaining(2, 1));
    assert_eq!(retaining(2, 1).checkpoint.keep_checkpoints, 2);
    land(&mut h, &mut c, &log, 1..=8);
    let mut marker_since_write = false;
    for o in &h.outputs {
        let CompactorOutput::Storage { request, .. } = o else {
            continue;
        };
        match request {
            StorageRequest::PutIfAbsent { key, .. } if key.as_str().contains("/ckpt/") => {
                marker_since_write = false
            }
            r if is_marker_put(r) => marker_since_write = true,
            StorageRequest::Delete { key } => assert!(
                marker_since_write,
                "{} deleted before its pass's marker",
                key.as_str()
            ),
            _ => {}
        }
    }
    assert!(!h
        .issued
        .iter()
        .any(|r| matches!(r, StorageRequest::PutIfAbsent { key, .. }
        if keys::parse_trim(key).is_some_and(|(_, _, k)| k == keys::MarkerKind::Checkpoint))));
    // The same checkpoints are gone, by GC.
    assert_eq!(ckpts_left(&h), vec![8]);
    assert_eq!(summaries_left(&h), vec![8]);
}

#[cfg(feature = "mutation-testing")]
mod gc_mutations {
    use super::*;
    use cambiumdb_core::mutation::{self, Mutation};

    /// After a restart: `ckpt/8` and a summary for it that does not carry its sha and pins
    /// nothing (damaged in a way its CRC cannot see, or another checkpoint's). The compactor
    /// loads `ckpt/8` (so it knows its sha) and writes `ckpt/10` with a true summary.
    /// Keeping 2, only `ckpt/10` is eligible: no floor, nothing deleted. Counting every listed
    /// checkpoint makes `ckpt/8` the floor, and its empty pins delete the live "a" at 7 and
    /// the fences.
    fn restart_with_unverified_summary() -> Harness {
        let mut h = Harness::new();
        let log = chain(&[
            (1, Seg::Put("a")),
            (1, Seg::Put("a")),
            (1, Seg::Put("a")),
            (2, Seg::Fence),
            (2, Seg::Put("a")),
            (2, Seg::Put("a")),
            (2, Seg::Put("a")),
            (2, Seg::Put("b")),
            (2, Seg::Put("b")),
            (2, Seg::Put("b")),
        ]);
        h.store_log(&log[..8]);
        let bytes = encode_checkpoint(&replay(&log[..8]).to_checkpoint(&ns()));
        let last_seq = log[7].segment.header.last_seq;
        h.objects
            .insert(keys::ckpt(&ns(), SegNo(8), last_seq), bytes);
        let bogus = CheckpointSummary {
            segment: SegNo(8),
            last_seq,
            checkpoint_sha256: [0; 32],
            pinned_segments: vec![],
            pinned_blobs: vec![],
            epoch_starts: vec![],
            blobs_written: vec![],
            covers_from: SegNo(0),
        };
        h.objects
            .insert(keys::sum(&ns(), SegNo(8), last_seq), encode_summary(&bogus));
        let mut c = h.start(retaining(2, 2));
        land(&mut h, &mut c, &log, 9..=10);
        assert!(h.closed.is_none());
        h
    }

    #[test]
    fn unverified_summary_is_not_a_floor() {
        let h = restart_with_unverified_summary();
        assert!(h.has(&log_key(7)), "the live \"a\" at 7");
        assert!(h.has(&log_key(4)), "a fence");
        assert!(gc_passes(&h.notices).is_empty());
    }

    fn with<T>(m: Mutation, f: impl FnOnce() -> T) -> T {
        mutation::set(Some(m));
        let r = f();
        mutation::set(None);
        r
    }

    #[test]
    fn catches_gc_deletes_fences() {
        // `gc_trims_below_floor_keeps_fences_and_pins` expects the fences at 1 and 4 kept.
        let (h, _) = with(Mutation::GcDeletesFences, fenced_run);
        assert!(!h.has(&log_key(1)) && !h.has(&log_key(4)));
        assert!(h.has(&log_key(7)), "pins still hold");
    }

    #[test]
    fn catches_gc_ignores_pins() {
        // `gc_trims_below_floor_keeps_fences_and_pins` expects the live "a" at 7 and blob 2
        // kept.
        let (h, _) = with(Mutation::GcIgnoresPins, fenced_run);
        assert!(!h.has(&log_key(7)) && !h.has(&blob_key(5, 2)));
        assert!(h.has(&log_key(4)), "fences still hold");
    }

    #[test]
    fn skip_trim_marker_deletes_without_marker() {
        let run = |m: Option<Mutation>| {
            mutation::set(m);
            let mut h = Harness::new();
            let log = log_of(4);
            let mut c = h.start(retaining(2, 1));
            land(&mut h, &mut c, &log, 1..=4);
            mutation::set(None);
            h
        };
        let h = run(None);
        assert!(h.issued.iter().any(is_marker_put));
        let h = run(Some(Mutation::SkipTrimMarker));
        assert!(!h.issued.iter().any(is_marker_put), "no marker put");
        assert!(h.issued.iter().any(is_delete), "yet it deletes");
        assert!(!h.has(&ckpt_key(2)));
    }

    #[test]
    fn delete_before_marker_sends_deletes_first() {
        // The marker put is held: unmutated, nothing is deleted; mutated, the deletes go out
        // with it.
        let run = |m: Option<Mutation>| {
            mutation::set(m);
            let mut h = Harness::new();
            let (_c, _, _, put, before) = second_pass_marker(&mut h);
            mutation::set(None);
            assert_eq!(
                put.clone(),
                StorageRequest::PutIfAbsent {
                    key: marker(4),
                    bytes: Bytes::new()
                }
            );
            h.issued[before..].iter().any(is_delete)
        };
        assert!(!run(None));
        assert!(run(Some(Mutation::DeleteBeforeMarker)));
    }

    #[test]
    fn catches_gc_uses_unsummarised_floor() {
        mutation::set(Some(Mutation::GcUsesUnsummarisedFloor));
        let h = restart_with_unverified_summary();
        mutation::set(None);
        assert!(
            !h.has(&log_key(7)),
            "the mutation trims on the unverified floor"
        );
    }
}

#[test]
fn config_rejects_log_retention_keeping_none() {
    assert!(config().validate().is_ok());
    assert!(retaining(2, 1).validate().is_ok());
    let err = retaining(2, 0).validate().unwrap_err();
    assert!(err.to_string().contains("keep_checkpoints"), "{err}");
}
