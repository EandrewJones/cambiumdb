use bytes::Bytes;
use cambiumdb_core::conformance::{
    check, check_except, check_except_report, check_report, slice_range, TraceEvent,
    MAX_AMBIGUOUS_DELETES,
};
use cambiumdb_core::storage::{
    Key, PutOutcome, StorageError, StorageRequest as Rq, StorageResponse as Rs,
};
use cambiumdb_core::types::Instant;
use std::collections::BTreeSet;

fn k(s: &str) -> Key {
    Key::new(s.to_string()).unwrap()
}
fn ev(req: Rq, resp: Rs, start: u64, end: u64) -> TraceEvent {
    TraceEvent {
        req,
        resp,
        start: Instant(start),
        end: Instant(end),
    }
}
fn put(
    key: &str,
    b: &'static [u8],
    out: Result<PutOutcome, StorageError>,
    s: u64,
    e: u64,
) -> TraceEvent {
    ev(
        Rq::PutIfAbsent {
            key: k(key),
            bytes: Bytes::from_static(b),
        },
        Rs::Put(out),
        s,
        e,
    )
}
fn get(
    key: &str,
    range: Option<std::ops::Range<u64>>,
    out: Option<&'static [u8]>,
    s: u64,
    e: u64,
) -> TraceEvent {
    ev(
        Rq::Get { key: k(key), range },
        Rs::Get(Ok(out.map(Bytes::from_static))),
        s,
        e,
    )
}
fn list(prefix: &str, keys: &[&str], s: u64, e: u64) -> TraceEvent {
    ev(
        Rq::List { prefix: k(prefix) },
        Rs::List(Ok(keys.iter().map(|x| k(x)).collect())),
        s,
        e,
    )
}
fn del(key: &str, out: Result<(), StorageError>, s: u64, e: u64) -> TraceEvent {
    ev(Rq::Delete { key: k(key) }, Rs::Delete(out), s, e)
}
const C: Result<PutOutcome, StorageError> = Ok(PutOutcome::Created);

#[test]
fn clean_trace_passes() {
    let t = vec![
        get("p/a", None, None, 0, 1),
        put("p/a", b"hello", C, 2, 5),
        put("p/a", b"other", Ok(PutOutcome::AlreadyExists), 6, 7),
        get("p/a", None, Some(b"hello"), 8, 9),
        get("p/a", Some(1..3), Some(b"el"), 8, 9),
        get("p/a", Some(3..99), Some(b"lo"), 8, 9),
        list("p/", &["p/a"], 10, 11),
        // concurrent with the put: either answer is fine
        get("p/a", None, None, 3, 4),
    ];
    assert_eq!(check(&t), Ok(()));
}

#[test]
fn two_created_for_one_key_violates_property_1() {
    let t = vec![put("p/a", b"x", C, 0, 5), put("p/a", b"y", C, 1, 6)];
    assert_eq!(check(&t).unwrap_err().property, 1);
}

#[test]
fn stale_get_after_created_violates_property_2() {
    let t = vec![put("p/a", b"x", C, 0, 5), get("p/a", None, None, 5, 6)];
    assert_eq!(check(&t).unwrap_err().property, 2);
    let t = vec![put("p/a", b"x", C, 0, 5), list("p/", &[], 5, 6)];
    assert_eq!(check(&t).unwrap_err().property, 2);
}

#[test]
fn list_missing_existing_key_violates_property_3() {
    let t = vec![
        put("p/a", b"x", Ok(PutOutcome::AlreadyExists), 0, 1),
        list("p/", &[], 2, 3),
    ];
    assert_eq!(check(&t).unwrap_err().property, 3);
}

#[test]
fn wrong_range_violates_property_4() {
    let t = vec![
        put("p/a", b"hello", C, 0, 1),
        get("p/a", Some(1..3), Some(b"hl"), 2, 3),
    ];
    assert_eq!(check(&t).unwrap_err().property, 4);
}

#[test]
fn get_of_never_put_key_violates_property_5() {
    let t = vec![get("p/zzz", None, Some(b"ghost"), 0, 1)];
    assert_eq!(check(&t).unwrap_err().property, 5);
}

#[test]
fn ambiguous_then_flipflop_gets_violates_property_6() {
    let amb = put("p/a", b"x", Err(StorageError::Ambiguous), 0, 5);
    let t = vec![
        amb.clone(),
        get("p/a", None, Some(b"x"), 6, 7),
        get("p/a", None, None, 8, 9),
    ];
    assert_eq!(check(&t).unwrap_err().property, 6);
    let t = vec![amb.clone(), get("p/a", None, Some(b"y"), 6, 7)];
    assert_eq!(check(&t).unwrap_err().property, 6);
    // consistent outcomes are fine
    let t = vec![
        amb.clone(),
        get("p/a", None, None, 6, 7),
        get("p/a", None, None, 8, 9),
    ];
    assert_eq!(check(&t), Ok(()));
    let t = vec![
        amb,
        get("p/a", None, Some(b"x"), 6, 7),
        get("p/a", Some(0..1), Some(b"x"), 8, 9),
    ];
    assert_eq!(check(&t), Ok(()));
}

#[test]
fn get_of_bytes_no_put_wrote_violates_property_5() {
    let t = vec![
        put("p/a", b"x", Err(StorageError::Transient), 0, 1),
        get("p/a", None, Some(b"x"), 2, 3),
    ];
    assert_eq!(check(&t).unwrap_err().property, 5);
}

#[test]
fn get_flip_flop_violates_property_7() {
    let t = vec![
        put("p/a", b"x", C, 0, 10),
        get("p/a", None, Some(b"x"), 1, 2),
        get("p/a", None, None, 3, 4),
    ];
    assert_eq!(check(&t).unwrap_err().property, 7);
}

#[test]
fn list_then_missing_violates_property_7() {
    let t = vec![
        put("p/a", b"x", C, 0, 10),
        list("p/", &["p/a"], 1, 2),
        list("p/", &[], 3, 4),
    ];
    assert_eq!(check(&t).unwrap_err().property, 7);
    let t = vec![
        put("p/a", b"x", C, 0, 10),
        list("p/", &["p/a"], 1, 2),
        get("p/a", None, None, 3, 4),
    ];
    assert_eq!(check(&t).unwrap_err().property, 7);
}

#[test]
fn ambiguous_window_not_cut_by_already_exists() {
    let t = vec![
        put("p/a", b"x", Err(StorageError::Ambiguous), 0, 5),
        get("p/a", None, None, 6, 7),
        put("p/a", b"y", Ok(PutOutcome::AlreadyExists), 8, 9),
        get("p/a", None, Some(b"x"), 10, 11),
    ];
    assert_eq!(check(&t).unwrap_err().property, 6);
}

#[test]
fn ambiguous_after_existing_key_allows_existing_bytes() {
    let t = vec![
        put("p/a", b"X", C, 0, 1),
        put("p/a", b"Y", Err(StorageError::Ambiguous), 2, 3),
        get("p/a", None, Some(b"X"), 4, 5),
        get("p/a", None, Some(b"X"), 6, 7),
    ];
    assert_eq!(check(&t), Ok(()));
    let t = vec![
        put("p/a", b"X", Err(StorageError::Ambiguous), 0, 1),
        put("p/a", b"Y", Err(StorageError::Ambiguous), 2, 3),
        get("p/a", None, Some(b"X"), 4, 5),
    ];
    assert_eq!(check(&t), Ok(()));
}

#[test]
fn slice_range_edges() {
    let b = b"hello";
    assert_eq!(slice_range(b, &None), b"hello");
    assert_eq!(slice_range(b, &Some(0..0)), b"");
    assert_eq!(slice_range(b, &Some(9..12)), b"");
    #[allow(clippy::reversed_empty_ranges)]
    let reversed = Some(3..1);
    assert_eq!(slice_range(b, &reversed), b"");
    assert_eq!(slice_range(b, &Some(3..99)), b"lo");
}

#[test]
fn check_except_ignores_exempt_keys_only() {
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        get("p/a", None, Some(b"y"), 2, 3),
        put("p/b", b"z", C, 0, 1),
        get("p/b", None, Some(b"z"), 2, 3),
    ];
    assert_eq!(check(&t).unwrap_err().property, 2);
    assert_eq!(check_except(&t, &BTreeSet::new()), check(&t));
    assert_eq!(check_except(&t, &BTreeSet::from([k("p/a")])), Ok(()));
    let other = check_except(&t, &BTreeSet::from([k("p/b")]));
    assert_eq!(other.unwrap_err().property, 2);
}

#[test]
fn check_except_still_checks_puts_and_missing_reads_of_exempt_keys() {
    let exempt = BTreeSet::from([k("p/a")]);
    let two_created = vec![put("p/a", b"x", C, 0, 1), put("p/a", b"y", C, 2, 3)];
    assert_eq!(check_except(&two_created, &exempt).unwrap_err().property, 1);
    let vanished = vec![put("p/a", b"x", C, 0, 1), get("p/a", None, None, 2, 3)];
    assert_eq!(check_except(&vanished, &exempt).unwrap_err().property, 2);
}

/// Property 6's window boundaries are exact instants. A put that ended exactly when the
/// ambiguous put started is before it (it does not end the window), and a Get that ends exactly
/// when the next put starts is still inside the window.
#[test]
fn ambiguous_window_boundaries_are_exact() {
    // B ends at 2, A starts at 2: B is earlier, so A's window stays open and the Gets after A
    // must agree. None then A's bytes disagree. (Property 7 allows None before bytes.)
    let t = vec![
        put("p/a", b"b", Err(StorageError::Ambiguous), 0, 2),
        put("p/a", b"a", Err(StorageError::Ambiguous), 2, 4),
        get("p/a", None, None, 5, 6),
        get("p/a", None, Some(b"a"), 7, 8),
    ];
    assert_eq!(check(&t).unwrap_err().property, 6);

    // C starts at 6, and a Get ending at 6 is in A's window: it may return None or A's bytes,
    // not C's, which is a later put, not an earlier one.
    let t = vec![
        put("p/a", b"a", Err(StorageError::Ambiguous), 0, 2),
        get("p/a", None, Some(b"c"), 3, 6),
        put("p/a", b"c", C, 6, 8),
    ];
    assert_eq!(check(&t).unwrap_err().property, 6);
}

/// Property 7 starts from a Get as well as a List: a range Get that returned bytes means the key
/// exists, and a full Get pins the object's bytes for every later Get.
#[test]
fn observed_by_get_then_missing_or_changed_violates_property_7() {
    let t = vec![
        put("p/a", b"xy", C, 0, 10),
        get("p/a", Some(0..1), Some(b"x"), 1, 2),
        get("p/a", None, None, 3, 4),
    ];
    assert_eq!(check(&t).unwrap_err().property, 7);
    // Two ambiguous puts, so either object may be there (properties 5 and 6 accept both), but
    // not one and then the other.
    let t = vec![
        put("p/a", b"y", Err(StorageError::Ambiguous), 0, 1),
        put("p/a", b"x", Err(StorageError::Ambiguous), 2, 3),
        get("p/a", None, Some(b"x"), 4, 5),
        get("p/a", None, Some(b"y"), 6, 7),
    ];
    assert_eq!(check(&t).unwrap_err().property, 7);
}

const AMB: Result<(), StorageError> = Err(StorageError::Ambiguous);

#[test]
fn delete_missing_ok_required() {
    // Property 8: a missing key deletes Ok; a permanent error for it is a violation.
    let t = vec![del("p/a", Ok(()), 0, 1), del("p/a", Ok(()), 2, 3)];
    assert_eq!(check(&t), Ok(()));
    let t = vec![del("p/a", Err(StorageError::Permanent("nf".into())), 0, 1)];
    assert_eq!(check(&t).unwrap_err().property, 8);
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        del("p/a", Err(StorageError::Permanent("nf".into())), 4, 5),
    ];
    assert_eq!(
        check(&t),
        Ok(()),
        "the key was put once, so a real error is plausible"
    );
    // Transient and Ambiguous failures carry no verdict.
    let t = vec![
        del("p/a", Err(StorageError::Transient), 0, 1),
        del("p/a", AMB, 2, 3),
    ];
    assert_eq!(check(&t), Ok(()));
}

#[test]
fn get_after_delete_sees_none() {
    // Property 9.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        get("p/a", None, None, 4, 5),
        list("p/", &[], 4, 5),
    ];
    assert_eq!(check(&t), Ok(()));
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        get("p/a", None, Some(b"x"), 4, 5),
    ];
    assert_eq!(check(&t).unwrap_err().property, 9);
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        list("p/", &["p/a"], 4, 5),
    ];
    assert_eq!(check(&t).unwrap_err().property, 9);
    // A get that overlaps the delete may still see the key.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 6),
        get("p/a", None, Some(b"x"), 3, 4),
    ];
    assert_eq!(check(&t), Ok(()));
}

#[test]
fn recreate_after_delete_allowed() {
    // Property 1 holds across a delete: a second Created needs a delete between.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        put("p/a", b"y", C, 4, 5),
        get("p/a", None, Some(b"y"), 6, 7),
        get("p/a", Some(0..1), Some(b"y"), 6, 7),
        list("p/", &["p/a"], 6, 7),
    ];
    assert_eq!(check(&t), Ok(()));
    // Without the delete it is two Created.
    let t = vec![put("p/a", b"x", C, 0, 1), put("p/a", b"y", C, 4, 5)];
    assert_eq!(check(&t).unwrap_err().property, 1);
    // The delete must be between them, not before both.
    let t = vec![
        del("p/a", Ok(()), 0, 1),
        put("p/a", b"x", C, 2, 3),
        put("p/a", b"y", C, 4, 5),
    ];
    assert_eq!(check(&t).unwrap_err().property, 1);
    // After the recreate, the old bytes are gone.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        put("p/a", b"y", C, 4, 5),
        get("p/a", None, Some(b"x"), 6, 7),
    ];
    assert!(check(&t).is_err());
    // A put that already existed before the delete is a stale None after it is recreated.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        put("p/a", b"y", C, 4, 5),
        get("p/a", None, None, 6, 7),
    ];
    assert_eq!(check(&t).unwrap_err().property, 2);
}

#[test]
fn visibility_until_delete() {
    // Property 7 stops at a delete, and resumes after the recreate.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        get("p/a", None, Some(b"x"), 2, 3),
        del("p/a", Ok(()), 4, 5),
        get("p/a", None, None, 6, 7),
        list("p/", &[], 6, 7),
    ];
    assert_eq!(check(&t), Ok(()));
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        list("p/", &["p/a"], 2, 3),
        del("p/a", Ok(()), 4, 5),
        put("p/a", b"y", C, 6, 20),
        get("p/a", None, Some(b"y"), 8, 9),
        get("p/a", None, None, 10, 11),
    ];
    assert_eq!(check(&t).unwrap_err().property, 7);
}

#[test]
fn delete_touches_other_key() {
    // Property 10.
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        put("p/b", b"y", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        get("p/b", None, Some(b"y"), 4, 5),
        list("p/", &["p/b"], 4, 5),
    ];
    assert_eq!(check(&t), Ok(()));
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        put("p/b", b"y", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        get("p/b", None, None, 4, 5),
    ];
    assert_eq!(check(&t).unwrap_err().property, 10);
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        put("p/b", b"y", C, 0, 1),
        del("p/a", Ok(()), 2, 3),
        list("p/", &["p/a"], 4, 5),
    ];
    // p/a is stale (9) and p/b is missing (10); the first violation found is reported.
    assert!(matches!(check(&t).unwrap_err().property, 9 | 10));
}

#[test]
fn ambiguous_delete_accepts_either_reading() {
    let base = |gets: Vec<TraceEvent>| {
        let mut t = vec![put("p/a", b"x", C, 0, 1), del("p/a", AMB, 2, 3)];
        t.extend(gets);
        t
    };
    // Did not take effect.
    assert_eq!(
        check(&base(vec![get("p/a", None, Some(b"x"), 4, 5)])),
        Ok(())
    );
    // Took effect.
    assert_eq!(check(&base(vec![get("p/a", None, None, 4, 5)])), Ok(()));
    assert_eq!(check(&base(vec![list("p/", &[], 4, 5)])), Ok(()));
    // Not both: the delete either happened or it did not.
    let t = base(vec![
        get("p/a", None, None, 4, 5),
        get("p/a", None, Some(b"x"), 6, 7),
    ]);
    assert!(check(&t).is_err());
    let t = base(vec![
        get("p/a", None, Some(b"x"), 4, 5),
        get("p/a", None, None, 6, 7),
    ]);
    assert!(check(&t).is_err());
    // A second Created is explained only by the delete having landed, and then the reads
    // before it must be None.
    let mut t = base(vec![]);
    t.push(put("p/a", b"y", C, 4, 5));
    assert_eq!(check(&t), Ok(()));
    t.push(get("p/a", None, Some(b"y"), 6, 7));
    assert_eq!(check(&t), Ok(()));
    t.push(get("p/a", None, Some(b"x"), 8, 9));
    assert!(check(&t).is_err());
}

#[test]
fn created_puts_need_one_delete_each_between_them() {
    // (a) Three racing Created puts and one delete: needs two deletes.
    let t = vec![
        put("p/a", b"x", C, 0, 10),
        put("p/a", b"y", C, 0, 10),
        put("p/a", b"z", C, 0, 10),
        del("p/a", Ok(()), 0, 10),
    ];
    assert_eq!(check(&t).unwrap_err().property, 1);
    // With two deletes it is possible.
    let mut t2 = t.clone();
    t2.push(del("p/a", Ok(()), 0, 10));
    assert_eq!(check(&t2), Ok(()));
    // (b) Three Created puts, one delete placed between at most one pair.
    let t = vec![
        put("p/a", b"x", C, 0, 3),
        del("p/a", Ok(()), 2, 6),
        put("p/a", b"y", C, 5, 7),
        put("p/a", b"z", C, 1, 8),
    ];
    assert_eq!(check(&t).unwrap_err().property, 1);
}

#[test]
fn ambiguous_delete_cannot_excuse_two_pairs() {
    let t = vec![
        put("p/a", b"x", C, 0, 1),
        del("p/a", AMB, 2, 3),
        put("p/a", b"y", C, 4, 5),
        put("p/a", b"z", C, 6, 7),
    ];
    assert_eq!(check(&t).unwrap_err().property, 1);
}

/// `n` ambiguous deletes of `p/a`, each followed by a Get, so no two are interchangeable.
fn separated_ambiguous_deletes(n: u64) -> Vec<TraceEvent> {
    let mut t = vec![put("p/a", b"x", C, 0, 1)];
    for i in 0..n {
        t.push(del("p/a", AMB, 10 + 10 * i, 12 + 10 * i));
        t.push(get("p/a", None, Some(b"x"), 14 + 10 * i, 15 + 10 * i));
    }
    t
}

#[test]
fn capped_key_still_reports_bytes_nobody_wrote() {
    let n = MAX_AMBIGUOUS_DELETES as u64 + 1;
    let mut t = separated_ambiguous_deletes(n);
    // Every Get saw the key, which the "none landed" reading explains: checked but capped.
    assert_eq!(check_report(&t), Ok(vec![k("p/a")]));
    t.push(get("p/a", None, Some(b"ghost"), 1000, 1001));
    assert_eq!(check(&t).unwrap_err().property, 5);
    // A violation that depends on deletes is skipped on a capped key, and the key is named.
    let mut t = separated_ambiguous_deletes(n);
    t.push(put("p/a", b"y", C, 1000, 1001));
    assert_eq!(check_report(&t), Ok(vec![k("p/a")]));
}

#[test]
fn consecutive_ambiguous_deletes_are_one_choice() {
    // Twenty ambiguous deletes with nothing between them: not capped, fully checked.
    let mut t = vec![put("p/a", b"x", C, 0, 1)];
    for i in 0..20 {
        t.push(del("p/a", AMB, 10, 11 + i));
    }
    t.push(get("p/a", None, None, 100, 101));
    assert_eq!(check_report(&t), Ok(vec![]));
    t.push(get("p/a", None, Some(b"x"), 102, 103));
    assert!(
        check_report(&t).is_err(),
        "the key cannot be both gone and back"
    );
    let mut t = vec![put("p/a", b"x", C, 0, 1)];
    for i in 0..20 {
        t.push(del("p/a", AMB, 10, 11 + i));
    }
    t.push(get("p/a", None, Some(b"ghost"), 100, 101));
    // Either the content of the live put (2) or the unwritten bytes (5), never silence.
    assert!(matches!(check(&t).unwrap_err().property, 2 | 5));
}

/// Many keys with an ambiguous delete each must not make the check quadratic in the readings.
#[test]
fn many_keys_with_ambiguous_deletes_check_quickly() {
    let mut t = Vec::new();
    for i in 0..300u64 {
        let key = format!("p/{i:04}");
        let at = 10 * i;
        t.push(put(&key, b"x", C, at, at + 1));
        t.push(get(&key, None, Some(b"x"), at + 2, at + 3));
        t.push(del(&key, AMB, at + 4, at + 5));
        t.push(get(&key, None, None, at + 6, at + 7));
    }
    let started = std::time::Instant::now();
    assert_eq!(check(&t), Ok(()));
    let took = started.elapsed();
    // About 80 ms in debug builds on a laptop; the whole-trace-per-reading version took
    // minutes. The bound is loose enough for a loaded CI machine.
    assert!(took.as_secs() < 5, "took {took:?}");
}

#[test]
fn check_except_report_names_capped_keys_and_matches_check_except() {
    let n = MAX_AMBIGUOUS_DELETES as u64 + 1;
    let t = separated_ambiguous_deletes(n);
    let none = BTreeSet::new();
    assert_eq!(check_except_report(&t, &none), Ok(vec![k("p/a")]));
    // Exempting an unrelated key changes nothing; the key stays named.
    let other: BTreeSet<Key> = [k("p/zzz")].into();
    assert_eq!(check_except_report(&t, &other), Ok(vec![k("p/a")]));
    // A trace without a capped key reports nothing.
    assert_eq!(
        check_except_report(&separated_ambiguous_deletes(2), &other),
        Ok(vec![])
    );
    assert_eq!(check_except(&t, &none), Ok(()));
}
