//! Conformance trace types and the pure checker over them.
use crate::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::types::Instant;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

/// One observed storage call with its start and end time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceEvent {
    pub req: StorageRequest,
    pub resp: StorageResponse,
    pub start: Instant,
    pub end: Instant,
}

/// A conformance property that a trace broke. `property` is the number from spec section 5.2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    pub property: u8,
    pub detail: String,
}

fn violation(property: u8, detail: String) -> Violation {
    Violation { property, detail }
}

/// The bytes a range `Get` must return for an object: the range clamped to the object's length.
pub fn slice_range<'a>(bytes: &'a [u8], range: &Option<Range<u64>>) -> &'a [u8] {
    match range {
        None => bytes,
        Some(r) => {
            let len = bytes.len() as u64;
            let start = r.start.min(len) as usize;
            let end = r.end.min(len).max(start as u64) as usize;
            &bytes[start..end]
        }
    }
}

struct PutAttempt<'a> {
    bytes: &'a Bytes,
    outcome: &'a Result<PutOutcome, StorageError>,
    start: Instant,
    end: Instant,
    idx: usize,
}

/// Check a trace of storage calls against the six conformance properties (spec section 5.2).
///
/// Pure: it looks only at the events and their start and end times. Two calls are concurrent
/// when their intervals overlap; a call is "after" another only when its `start` is at or after
/// the other's `end`. Calls that failed with an error carry no information, except that an
/// `Ambiguous` put may or may not have taken effect (property 6).
pub fn check(trace: &[TraceEvent]) -> Result<(), Violation> {
    check_events(trace)
}

/// [`check`], except that bytes read from the `exempt` keys are ignored: the simulator's fault
/// model damaged those objects on purpose, so their content is expected not to match. Only
/// Gets of an exempt key that return bytes are dropped; its puts, its Gets that return `None`
/// and Lists are still checked, so properties 1, 3 and 6 and Get-`None` visibility still hold.
pub fn check_except(trace: &[TraceEvent], exempt: &BTreeSet<Key>) -> Result<(), Violation> {
    if exempt.is_empty() {
        return check_events(trace);
    }
    let kept: Vec<TraceEvent> = trace
        .iter()
        .filter(|e| match (&e.req, &e.resp) {
            (StorageRequest::Get { key, .. }, StorageResponse::Get(Ok(Some(_)))) => {
                !exempt.contains(key)
            }
            _ => true,
        })
        .cloned()
        .collect();
    check_events(&kept)
}

fn check_events(trace: &[TraceEvent]) -> Result<(), Violation> {
    let mut puts: BTreeMap<&Key, Vec<PutAttempt>> = BTreeMap::new();
    for (idx, e) in trace.iter().enumerate() {
        if let (StorageRequest::PutIfAbsent { key, bytes }, StorageResponse::Put(outcome)) =
            (&e.req, &e.resp)
        {
            puts.entry(key).or_default().push(PutAttempt {
                bytes,
                outcome,
                start: e.start,
                end: e.end,
                idx,
            });
        }
    }
    let no_puts = Vec::new();
    let puts_of = |key: &Key| puts.get(key).unwrap_or(&no_puts);

    // Property 1.
    for (key, attempts) in &puts {
        let n = attempts
            .iter()
            .filter(|p| matches!(p.outcome, Ok(PutOutcome::Created)))
            .count();
        if n > 1 {
            return Err(violation(
                1,
                format!("{n} puts returned Created for key {}", key.as_str()),
            ));
        }
    }

    for e in trace {
        match (&e.req, &e.resp) {
            (StorageRequest::Get { key, range }, StorageResponse::Get(Ok(got))) => {
                let attempts = puts_of(key);
                let created = attempts
                    .iter()
                    .find(|p| matches!(p.outcome, Ok(PutOutcome::Created)));
                let prop = if range.is_some() { 4 } else { 2 };
                // Properties 2 and 4: content matches the created bytes, whenever observed.
                if let (Some(c), Some(b)) = (created, got) {
                    let want = slice_range(c.bytes, range);
                    if b.as_ref() != want {
                        return Err(violation(
                            prop,
                            format!(
                                "Get of {} range {:?} returned {:?}, expected {:?}",
                                key.as_str(),
                                range,
                                b,
                                want
                            ),
                        ));
                    }
                }
                // Property 2: visible once a put has completed.
                if got.is_none() {
                    if let Some(p) = attempts.iter().find(|p| {
                        p.end <= e.start
                            && matches!(
                                p.outcome,
                                Ok(PutOutcome::Created) | Ok(PutOutcome::AlreadyExists)
                            )
                    }) {
                        return Err(violation(
                            2,
                            format!(
                                "Get of {} returned None after a completed put ended at {}",
                                key.as_str(),
                                p.end.0
                            ),
                        ));
                    }
                }
                // Property 5: bytes must come from some put to this key that had started.
                // (An ambiguous put before this Get is judged under property 6 instead.)
                if let Some(b) = got {
                    let stores = |p: &&PutAttempt| {
                        matches!(
                            p.outcome,
                            Ok(PutOutcome::Created) | Err(StorageError::Ambiguous)
                        )
                    };
                    let started: Vec<&PutAttempt> =
                        attempts.iter().filter(|p| p.start <= e.end).collect();
                    let matched = started
                        .iter()
                        .copied()
                        .filter(stores)
                        .any(|p| b.as_ref() == slice_range(p.bytes, range));
                    let ambiguous_before = attempts.iter().any(|p| {
                        matches!(p.outcome, Err(StorageError::Ambiguous)) && p.end <= e.start
                    });
                    // With no Created put, an AlreadyExists answer means unseen bytes pre-existed.
                    let preexisting = created.is_none()
                        && started
                            .iter()
                            .any(|p| matches!(p.outcome, Ok(PutOutcome::AlreadyExists)));
                    if !matched && !ambiguous_before && !preexisting {
                        return Err(violation(
                            5,
                            format!(
                                "Get of {} returned bytes that no put to it wrote",
                                key.as_str()
                            ),
                        ));
                    }
                }
            }
            (StorageRequest::List { prefix }, StorageResponse::List(Ok(keys))) => {
                for (key, attempts) in &puts {
                    if !key.as_str().starts_with(prefix.as_str()) || keys.contains(key) {
                        continue;
                    }
                    for p in attempts.iter().filter(|p| p.end <= e.start) {
                        match p.outcome {
                            Ok(PutOutcome::Created) => {
                                return Err(violation(
                                    2,
                                    format!(
                                        "List {} omits created key {}",
                                        prefix.as_str(),
                                        key.as_str()
                                    ),
                                ))
                            }
                            Ok(PutOutcome::AlreadyExists) => {
                                return Err(violation(
                                    3,
                                    format!(
                                        "List {} omits existing key {}",
                                        prefix.as_str(),
                                        key.as_str()
                                    ),
                                ))
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
            _ => {}
        }
    }

    // Property 6. After an ambiguous put A, Gets that start after it and end before the next
    // Created or Ambiguous attempt could take effect must be all-None or all-exactly-A's bytes.
    // Bytes of an earlier Created or Ambiguous put (a different object that may already hold the
    // key) are also acceptable and do not count either way. Only Created or Ambiguous attempts
    // can change what Gets see, so only they end the window.
    for (key, attempts) in &puts {
        for a in attempts
            .iter()
            .filter(|p| matches!(p.outcome, Err(StorageError::Ambiguous)))
        {
            let can_change = |p: &&PutAttempt| {
                matches!(
                    p.outcome,
                    Ok(PutOutcome::Created) | Err(StorageError::Ambiguous)
                )
            };
            let window_end = attempts
                .iter()
                .filter(|p| p.idx != a.idx && p.end > a.start)
                .filter(can_change)
                .map(|p| p.start)
                .min();
            let earlier: Vec<&PutAttempt> = attempts
                .iter()
                .filter(|p| p.idx != a.idx && p.end <= a.start)
                .filter(can_change)
                .collect();
            let mut seen: Option<bool> = None; // Some(true) = A's bytes seen, Some(false) = None seen
            for e in trace {
                let (StorageRequest::Get { key: gk, range }, StorageResponse::Get(Ok(got))) =
                    (&e.req, &e.resp)
                else {
                    continue;
                };
                if gk != *key || e.start < a.end || window_end.is_some_and(|w| e.end > w) {
                    continue;
                }
                let present = match got {
                    None => false,
                    Some(b) if b.as_ref() == slice_range(a.bytes, range) => true,
                    Some(b) if earlier.iter().any(|p| b.as_ref() == slice_range(p.bytes, range)) => {
                        continue
                    }
                    Some(_) => {
                        return Err(violation(
                            6,
                            format!(
                                "Get of {} after an ambiguous put returned bytes that are not the put's",
                                key.as_str()
                            ),
                        ))
                    }
                };
                match seen {
                    Some(prev) if prev != present => {
                        return Err(violation(
                            6,
                            format!(
                            "Gets of {} after an ambiguous put disagree on whether it took effect",
                            key.as_str()
                        ),
                        ))
                    }
                    _ => seen = Some(present),
                }
            }
        }
    }

    // Property 7: monotonic visibility. Objects are create-only and never disappear, so once a
    // Get returned bytes or a List contained the key, every call starting after that call ended
    // must see the key too (a full Get must return the same bytes).
    for obs in trace {
        let (key, bytes): (&Key, Option<&Bytes>) = match (&obs.req, &obs.resp) {
            (StorageRequest::Get { key, range: None }, StorageResponse::Get(Ok(Some(b)))) => {
                (key, Some(b))
            }
            (StorageRequest::Get { key, .. }, StorageResponse::Get(Ok(Some(_)))) => (key, None),
            _ => {
                if let (StorageRequest::List { .. }, StorageResponse::List(Ok(keys))) =
                    (&obs.req, &obs.resp)
                {
                    for key in keys {
                        check_monotonic(trace, obs, key, None)?;
                    }
                }
                continue;
            }
        };
        check_monotonic(trace, obs, key, bytes)?;
    }
    Ok(())
}

fn check_monotonic(
    trace: &[TraceEvent],
    obs: &TraceEvent,
    key: &Key,
    bytes: Option<&Bytes>,
) -> Result<(), Violation> {
    for e in trace.iter().filter(|e| e.start >= obs.end) {
        match (&e.req, &e.resp) {
            (StorageRequest::Get { key: k, range }, StorageResponse::Get(Ok(got))) if k == key => {
                let bad = match (got, bytes) {
                    (None, _) => true,
                    (Some(g), Some(b)) => g.as_ref() != slice_range(b, range),
                    (Some(_), None) => false,
                };
                if bad {
                    return Err(violation(
                        7,
                        format!(
                            "Get of {} after it was already observed returned {:?}",
                            key.as_str(),
                            got
                        ),
                    ));
                }
            }
            (StorageRequest::List { prefix }, StorageResponse::List(Ok(keys)))
                if key.as_str().starts_with(prefix.as_str()) && !keys.contains(key) =>
            {
                return Err(violation(
                    7,
                    format!(
                        "List {} omits {} after it was already observed",
                        prefix.as_str(),
                        key.as_str()
                    ),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}
