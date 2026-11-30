//! Conformance trace types and the pure checker over them.
use crate::storage::{Key, PutOutcome, StorageError, StorageRequest, StorageResponse};
use crate::types::Instant;
use bytes::Bytes;
use std::collections::BTreeMap;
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
                // Property 5: nothing from nowhere.
                if got.is_some() && !attempts.iter().any(|p| p.start <= e.end) {
                    return Err(violation(
                        5,
                        format!("Get of never-put key {} returned bytes", key.as_str()),
                    ));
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

    // Property 6. For each ambiguous put, the Gets after it and before any other put to the
    // key began must be all-None or all-exactly-its-bytes.
    for (key, attempts) in &puts {
        for a in attempts
            .iter()
            .filter(|p| matches!(p.outcome, Err(StorageError::Ambiguous)))
        {
            let window_end = attempts
                .iter()
                .filter(|p| p.idx != a.idx && p.end > a.start)
                .map(|p| p.start)
                .min();
            let mut seen: Option<bool> = None; // Some(true) = bytes seen, Some(false) = None seen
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
                    Some(b) => {
                        if b.as_ref() != slice_range(a.bytes, range) {
                            return Err(violation(
                                6,
                                format!(
                                    "Get of {} after an ambiguous put returned bytes that are not the put's",
                                    key.as_str()
                                ),
                            ));
                        }
                        true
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
    Ok(())
}
