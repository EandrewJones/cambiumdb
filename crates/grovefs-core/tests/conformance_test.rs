use bytes::Bytes;
use grovefs_core::conformance::{check, TraceEvent};
use grovefs_core::storage::{
    Key, PutOutcome, StorageError, StorageRequest as Rq, StorageResponse as Rs,
};
use grovefs_core::types::Instant;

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
