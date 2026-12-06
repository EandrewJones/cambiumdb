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

/// Check a trace of storage calls against the ten conformance properties (spec section 5.2 and
/// the compaction-retention spec section 1.3).
///
/// Pure: it looks only at the events and their start and end times. Two calls are concurrent
/// when their intervals overlap; a call is "after" another only when its `start` is at or after
/// the other's `end`. Calls that failed with an error carry no information, except that an
/// `Ambiguous` put may or may not have taken effect (property 6), and an `Ambiguous` delete may
/// or may not have split the key's history into two intervals.
///
/// A key's history is cut into intervals by the `Delete`s that took effect. Properties 1, 2, 5
/// and 7 hold within an interval. An `Ok` delete takes effect somewhere in its call. An
/// `Ambiguous` delete is read both ways: the trace passes when some reading of each key's
/// ambiguous deletes explains all of that key's calls. Ambiguous deletes of a key that no other
/// call on it separates are one choice, since their readings are equivalent. A key that still
/// has more than [`MAX_AMBIGUOUS_DELETES`] choices is not checked for the properties that depend
/// on deletes (1, 2, 3, 4, 6, 7, 9, 10): the readings are exponential, and skipping can only
/// miss a violation. Properties 5 and 8 are still reported for it when they hold under both
/// the "none landed" and "all landed" readings.
///
/// Soundness: the checker never rejects a trace that has a linearization. It is not complete
/// when a delete is concurrent with another call on its key: each rule is excused by *some*
/// instant of the delete on its own, where a linearization commits to one.
///
/// [`check_report`] names the partly checked keys; `check` drops that list.
pub fn check(trace: &[TraceEvent]) -> Result<(), Violation> {
    check_events(trace).map(|_| ())
}

/// [`check`], returning on success the keys that were only partly checked (see
/// [`MAX_AMBIGUOUS_DELETES`]). The list is empty for every trace without a huge number of
/// separated ambiguous deletes of one key; callers that must not skip silently fail or count on
/// a non-empty list.
pub fn check_report(trace: &[TraceEvent]) -> Result<Vec<Key>, Violation> {
    check_events(trace)
}

/// [`check`], except that bytes read from the `exempt` keys are ignored: the simulator's fault
/// model damaged those objects on purpose, so their content is expected not to match. Only
/// Gets of an exempt key that return bytes are dropped; its puts, its Gets that return `None`
/// and Lists are still checked, so properties 1, 3 and 6 and Get-`None` visibility still hold.
pub fn check_except(trace: &[TraceEvent], exempt: &BTreeSet<Key>) -> Result<(), Violation> {
    check_except_report(trace, exempt).map(|_| ())
}

/// [`check_except`], returning the partly checked keys like [`check_report`].
pub fn check_except_report(
    trace: &[TraceEvent],
    exempt: &BTreeSet<Key>,
) -> Result<Vec<Key>, Violation> {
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

/// The most independent ambiguous-delete choices of one key whose readings the checker
/// enumerates (consecutive ambiguous deletes that no other call separates count once).
pub const MAX_AMBIGUOUS_DELETES: usize = 10;

/// A delete that took effect (or is read as having), as its call interval.
type Span = (Instant, Instant);

/// Everything the property checks need to know about deletes, for one reading.
struct Deletes {
    /// Per key, the deletes read as having taken effect.
    effective: BTreeMap<Key, Vec<Span>>,
    /// Every delete that may have removed something (`Ok` or `Ambiguous`), for property 10.
    any: Vec<(Key, Span)>,
}

impl Deletes {
    fn of(&self, key: &Key) -> &[Span] {
        self.effective.get(key).map_or(&[], |v| v.as_slice())
    }

    /// Whether a delete of `key` could have taken effect after something that began at `lo` and
    /// before something that ended at `hi`.
    fn between(&self, key: &Key, lo: Instant, hi: Instant) -> bool {
        self.of(key).iter().any(|d| d.1 > lo && d.0 < hi)
    }

    /// The property to report for a key that vanished without a delete of its own: another
    /// key's delete in the window means that delete took it (10).
    fn blame(&self, key: &Key, prop: u8, lo: Instant, hi: Instant) -> u8 {
        let touched = self
            .any
            .iter()
            .any(|(k, d)| k != key && d.1 > lo && d.0 < hi);
        if touched && self.of(key).is_empty() {
            10
        } else {
            prop
        }
    }
}

fn check_events(trace: &[TraceEvent]) -> Result<Vec<Key>, Violation> {
    let mut ok: BTreeMap<Key, Vec<Span>> = BTreeMap::new();
    let mut ambiguous: BTreeMap<Key, Vec<Span>> = BTreeMap::new();
    let mut any = Vec::new();
    for e in trace {
        let (StorageRequest::Delete { key }, StorageResponse::Delete(r)) = (&e.req, &e.resp) else {
            continue;
        };
        match r {
            Ok(()) => ok.entry(key.clone()).or_default().push((e.start, e.end)),
            Err(StorageError::Ambiguous) => ambiguous
                .entry(key.clone())
                .or_default()
                .push((e.start, e.end)),
            Err(_) => continue,
        }
        any.push((key.clone(), (e.start, e.end)));
    }
    let mut deletes = Deletes { effective: ok, any };
    // Keys are independent (a violation names the one key whose calls it is about), so pick
    // each key's reading on its own, looking only at that key's calls: the first reading that
    // leaves the key without a violation.
    let mut unchecked: Vec<Key> = Vec::new();
    let mut partial: Vec<(Key, Violation)> = Vec::new();
    for (key, spans) in &ambiguous {
        let sub = calls_on(trace, key);
        let choices = independent_choices(spans, &sub);
        let base = deletes.effective.get(key).cloned().unwrap_or_default();
        if choices.len() > MAX_AMBIGUOUS_DELETES {
            // Only properties 5 and 8 survive: report them when they hold with no ambiguous
            // delete landed and with all of them landed.
            unchecked.push(key.clone());
            let mut found: Vec<Vec<(Key, Violation)>> = Vec::new();
            for landed in [false, true] {
                let mut reading = base.clone();
                if landed {
                    reading.extend(spans.iter().copied());
                }
                deletes.effective.insert(key.clone(), reading);
                found.push(
                    find_violations(&sub, &deletes, Some(key))
                        .into_iter()
                        .filter(|(k, v)| k == key && matches!(v.property, 5 | 8))
                        .collect(),
                );
            }
            deletes.effective.insert(key.clone(), base);
            let both = found
                .remove(0)
                .into_iter()
                .find(|(_, v)| found[0].iter().any(|(_, w)| w.property == v.property));
            partial.extend(both);
            continue;
        }
        let mut chosen = base.clone();
        for mask in 0u32..(1 << choices.len()) {
            let mut reading = base.clone();
            reading.extend(
                choices
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask >> i & 1 == 1)
                    .map(|(_, s)| *s),
            );
            deletes.effective.insert(key.clone(), reading.clone());
            if !find_violations(&sub, &deletes, Some(key))
                .iter()
                .any(|(k, _)| k == key)
            {
                chosen = reading;
                break;
            }
        }
        deletes.effective.insert(key.clone(), chosen);
    }
    let found = find_violations(trace, &deletes, None)
        .into_iter()
        .find(|(k, _)| !unchecked.contains(k));
    match found.or_else(|| partial.into_iter().next()) {
        Some((_, v)) => Err(v),
        None => Ok(unchecked),
    }
}

/// The calls that bear on one key: its own puts, gets and deletes, and the lists that cover it.
fn calls_on(trace: &[TraceEvent], key: &Key) -> Vec<TraceEvent> {
    trace
        .iter()
        .filter(|e| match &e.req {
            StorageRequest::PutIfAbsent { key: k, .. }
            | StorageRequest::Get { key: k, .. }
            | StorageRequest::Delete { key: k } => k == key,
            StorageRequest::List { prefix } => key.as_str().starts_with(prefix.as_str()),
        })
        .cloned()
        .collect()
}

/// Groups a key's ambiguous deletes so that two in one group have no other call between them
/// (nothing overlaps the span from the earlier one's start to the later one's end). Whether one
/// or several of a group landed makes no difference to any other call, so a group is a single
/// yes/no choice, represented by its first delete.
fn independent_choices(spans: &[Span], calls: &[TraceEvent]) -> Vec<Span> {
    let mut sorted = spans.to_vec();
    sorted.sort();
    let others: Vec<Span> = calls
        .iter()
        .filter(|e| {
            !(matches!(
                &e.resp,
                StorageResponse::Delete(Err(StorageError::Ambiguous))
            ))
        })
        .map(|e| (e.start, e.end))
        .collect();
    let mut reps: Vec<Span> = Vec::new();
    let mut group_start: Option<Instant> = None;
    for s in sorted {
        let joins = group_start.is_some_and(|gs| !others.iter().any(|o| o.1 > gs && o.0 < s.1));
        if !joins {
            reps.push(s);
            group_start = Some(s.0);
        }
    }
    reps
}

/// The most calls (Created puts and deletes of one key together) [`chain_exists`] searches
/// exhaustively; more are accepted if there are enough deletes (permissive, never a false alarm).
const MAX_CHAIN_CALLS: usize = 20;

/// Whether the Created puts `creates` can be ordered so that a distinct delete from `deletes`
/// falls between each consecutive pair, every call taking effect at one instant inside its
/// interval. A greedy choice is not enough (a call that is free early may have to wait for one
/// with a tight deadline), so this searches the alternating sequences, remembering for each set
/// of used calls the earliest instant it was reached at.
fn chain_exists(creates: &[Span], deletes: &[Span]) -> bool {
    let n = creates.len();
    if n < 2 {
        return true;
    }
    if deletes.len() < n - 1 {
        return false;
    }
    if n + deletes.len() > MAX_CHAIN_CALLS {
        return true;
    }
    let calls: Vec<Span> = creates.iter().chain(deletes).copied().collect();
    fn go(
        calls: &[Span],
        n: usize,
        used: u32,
        at: Option<Instant>,
        seen: &mut BTreeMap<u32, Option<Instant>>,
    ) -> bool {
        let made = (used & ((1 << n) - 1)).count_ones() as usize;
        if made == n {
            return true;
        }
        if seen.get(&used).is_some_and(|earlier| *earlier <= at) {
            return false;
        }
        seen.insert(used, at);
        let removed = used.count_ones() as usize - made;
        let want = if made == removed {
            0..n
        } else {
            n..calls.len()
        };
        want.filter(|i| used >> i & 1 == 0 && at.is_none_or(|a| calls[*i].1 > a))
            .any(|i| {
                let next = at.map_or(calls[i].0, |a| a.max(calls[i].0));
                go(calls, n, used | 1 << i, Some(next), seen)
            })
    }
    go(&calls, n, 0, None, &mut BTreeMap::new())
}

/// Every violation under one reading of the deletes, in the order the checks found them, each
/// with the key whose calls it is about. `only` limits the work (and the violations) of list
/// observations to one key; `trace` should then hold only the calls on that key.
fn find_violations(
    trace: &[TraceEvent],
    deletes: &Deletes,
    only: Option<&Key>,
) -> Vec<(Key, Violation)> {
    let mut out: Vec<(Key, Violation)> = Vec::new();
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

    // Property 8: a delete of a key that no put had started on cannot fail permanently.
    for e in trace {
        if let (
            StorageRequest::Delete { key },
            StorageResponse::Delete(Err(StorageError::Permanent(m))),
        ) = (&e.req, &e.resp)
        {
            if !puts_of(key).iter().any(|p| p.start <= e.end) {
                out.push((
                    key.clone(),
                    violation(
                        8,
                        format!("delete of missing key {} failed: {m}", key.as_str()),
                    ),
                ));
            }
        }
    }

    // Property 1: n Created puts need n-1 distinct deletes, one between each consecutive pair.
    for (key, attempts) in &puts {
        let created: Vec<Span> = attempts
            .iter()
            .filter(|p| matches!(p.outcome, Ok(PutOutcome::Created)))
            .map(|p| (p.start, p.end))
            .collect();
        if created.len() > 1 && !chain_exists(&created, deletes.of(key)) {
            out.push((
                (*key).clone(),
                violation(
                    1,
                    format!(
                        "{} puts returned Created for key {} without {} deletes between them",
                        created.len(),
                        key.as_str(),
                        created.len() - 1
                    ),
                ),
            ));
        }
    }

    for e in trace {
        match (&e.req, &e.resp) {
            (StorageRequest::Get { key, range }, StorageResponse::Get(Ok(got))) => {
                let attempts = puts_of(key);
                // Created puts that surely still hold the key: completed before this call started,
                // and no delete could have followed them before it ended.
                let alive: Vec<&PutAttempt> = attempts
                    .iter()
                    .filter(|p| matches!(p.outcome, Ok(PutOutcome::Created)))
                    .filter(|p| p.end <= e.start)
                    .filter(|p| !deletes.between(key, p.start, e.end))
                    .collect();
                let created = alive.first().copied();
                let prop = if range.is_some() { 4 } else { 2 };
                // Properties 2 and 4: content matches the created bytes, whenever observed.
                if let (Some(_), Some(b)) = (created, got) {
                    if !alive
                        .iter()
                        .any(|c| b.as_ref() == slice_range(c.bytes, range))
                    {
                        let want = slice_range(created.unwrap().bytes, range);
                        out.push((
                            key.clone(),
                            violation(
                                prop,
                                format!(
                                    "Get of {} range {:?} returned {:?}, expected {:?}",
                                    key.as_str(),
                                    range,
                                    b,
                                    want
                                ),
                            ),
                        ));
                    }
                }
                // Property 2: visible once a put has completed (unless a delete could follow it).
                if got.is_none() {
                    if let Some(p) = attempts.iter().find(|p| {
                        p.end <= e.start
                            && matches!(
                                p.outcome,
                                Ok(PutOutcome::Created) | Ok(PutOutcome::AlreadyExists)
                            )
                            && !deletes.between(key, p.start, e.end)
                    }) {
                        out.push((
                            key.clone(),
                            violation(
                                deletes.blame(key, 2, p.start, e.end),
                                format!(
                                    "Get of {} returned None after a completed put ended at {}",
                                    key.as_str(),
                                    p.end.0
                                ),
                            ),
                        ));
                        continue;
                    }
                }
                if let Some(b) = got {
                    // Property 9: after a delete returned, the key stays gone until a later put.
                    if let Some(d) = deletes
                        .of(key)
                        .iter()
                        .find(|d| d.1 <= e.start && !later_put(attempts, d.0, e.end))
                    {
                        out.push((
                            key.clone(),
                            violation(
                                9,
                                format!(
                                    "Get of {} returned {} bytes after a delete ended at {} with no later put",
                                    key.as_str(),
                                    b.len(),
                                    d.1 .0
                                ),
                            ),
                        ));
                    }
                    // Property 5: bytes must come from some put to this key that had started.
                    // (An ambiguous put before this Get is judged under property 6 instead.)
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
                    // With no live Created put, an AlreadyExists answer means unseen bytes
                    // pre-existed.
                    let preexisting = created.is_none()
                        && started
                            .iter()
                            .any(|p| matches!(p.outcome, Ok(PutOutcome::AlreadyExists)));
                    if !matched && !ambiguous_before && !preexisting {
                        out.push((
                            key.clone(),
                            violation(
                                5,
                                format!(
                                    "Get of {} returned bytes that no put to it wrote",
                                    key.as_str()
                                ),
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
                    for p in attempts
                        .iter()
                        .filter(|p| p.end <= e.start && !deletes.between(key, p.start, e.end))
                    {
                        match p.outcome {
                            Ok(PutOutcome::Created) => {
                                out.push((
                                    (*key).clone(),
                                    violation(
                                        deletes.blame(key, 2, p.start, e.end),
                                        format!(
                                            "List {} omits created key {}",
                                            prefix.as_str(),
                                            key.as_str()
                                        ),
                                    ),
                                ));
                            }
                            Ok(PutOutcome::AlreadyExists) => {
                                out.push((
                                    (*key).clone(),
                                    violation(
                                        deletes.blame(key, 3, p.start, e.end),
                                        format!(
                                            "List {} omits existing key {}",
                                            prefix.as_str(),
                                            key.as_str()
                                        ),
                                    ),
                                ));
                            }
                            Err(_) => {}
                        }
                    }
                }
                // Property 9 for lists: a deleted key is not listed until a later put.
                for key in keys.iter().filter(|k| only.is_none_or(|o| o == *k)) {
                    let attempts = puts_of(key);
                    if let Some(d) = deletes
                        .of(key)
                        .iter()
                        .find(|d| d.1 <= e.start && !later_put(attempts, d.0, e.end))
                    {
                        out.push((
                            key.clone(),
                            violation(
                                9,
                                format!(
                                    "List {} contains {} after a delete ended at {} with no later put",
                                    prefix.as_str(),
                                    key.as_str(),
                                    d.1 .0
                                ),
                            ),
                        ));
                    }
                }
            }
            _ => {}
        }
    }

    // Property 6. After an ambiguous put A, Gets that start after it and end before the next
    // Created or Ambiguous attempt (or a delete) could take effect must be all-None or
    // all-exactly-A's bytes. Bytes of an earlier Created or Ambiguous put (a different object
    // that may already hold the key) are also acceptable and do not count either way. Only
    // Created or Ambiguous attempts can change what Gets see, so only they end the window.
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
                .chain(
                    deletes
                        .of(key)
                        .iter()
                        .filter(|d| d.1 > a.start)
                        .map(|d| d.0),
                )
                .min();
            let earlier: Vec<&PutAttempt> = attempts
                .iter()
                .filter(|p| p.idx != a.idx && p.end <= a.start)
                .filter(can_change)
                .collect();
            // Some(true): A's bytes seen; Some(false): None seen.
            let mut seen: Option<bool> = None;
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
                    Some(b)
                        if earlier
                            .iter()
                            .any(|p| b.as_ref() == slice_range(p.bytes, range)) =>
                    {
                        continue
                    }
                    Some(_) => {
                        out.push((
                            (*key).clone(),
                            violation(
                                6,
                                format!(
                                    "Get of {} after an ambiguous put returned bytes that are not the put's",
                                    key.as_str()
                                ),
                            ),
                        ));
                        break;
                    }
                };
                match seen {
                    Some(prev) if prev != present => {
                        out.push((
                            (*key).clone(),
                            violation(
                                6,
                                format!(
                                    "Gets of {} after an ambiguous put disagree on whether it took effect",
                                    key.as_str()
                                ),
                            ),
                        ));
                        break;
                    }
                    _ => seen = Some(present),
                }
            }
        }
    }

    // Property 7: monotonic visibility. Objects are create-only, so until a delete of the key
    // starts, once a Get returned bytes or a List contained the key, every call starting after
    // that call ended must see the key too (a full Get must return the same bytes).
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
                    for key in keys.iter().filter(|k| only.is_none_or(|o| o == *k)) {
                        check_monotonic(trace, deletes, obs, key, None, &mut out);
                    }
                }
                continue;
            }
        };
        check_monotonic(trace, deletes, obs, key, bytes, &mut out);
    }
    out
}

/// Whether some put to the key could take effect after a delete that began at `after` and before
/// a read that ended at `before`. An `AlreadyExists` answer counts: the object it found was put
/// by someone this trace did not see.
fn later_put(attempts: &[PutAttempt], after: Instant, before: Instant) -> bool {
    attempts.iter().any(|p| {
        p.end > after
            && p.start <= before
            && matches!(
                p.outcome,
                Ok(PutOutcome::Created)
                    | Ok(PutOutcome::AlreadyExists)
                    | Err(StorageError::Ambiguous)
            )
    })
}

fn check_monotonic(
    trace: &[TraceEvent],
    deletes: &Deletes,
    obs: &TraceEvent,
    key: &Key,
    bytes: Option<&Bytes>,
    out: &mut Vec<(Key, Violation)>,
) {
    for e in trace.iter().filter(|e| e.start >= obs.end) {
        // Whether the call breaks monotonicity is a cheap test and comes first. A delete that
        // could fall between the observation and this call explains it, and blaming scans every
        // delete, so both lookups are for the few calls that would be violations.
        let explained = || deletes.between(key, obs.start, e.end);
        let prop = || deletes.blame(key, 7, obs.start, e.end);
        match (&e.req, &e.resp) {
            (StorageRequest::Get { key: k, range }, StorageResponse::Get(Ok(got))) if k == key => {
                let bad = match (got, bytes) {
                    (None, _) => true,
                    (Some(g), Some(b)) => g.as_ref() != slice_range(b, range),
                    (Some(_), None) => false,
                };
                if bad && !explained() {
                    out.push((
                        key.clone(),
                        violation(
                            prop(),
                            format!(
                                "Get of {} after it was already observed returned {:?}",
                                key.as_str(),
                                got
                            ),
                        ),
                    ));
                    return;
                }
            }
            (StorageRequest::List { prefix }, StorageResponse::List(Ok(keys)))
                if key.as_str().starts_with(prefix.as_str())
                    && !keys.contains(key)
                    && !explained() =>
            {
                out.push((
                    key.clone(),
                    violation(
                        prop(),
                        format!(
                            "List {} omits {} after it was already observed",
                            prefix.as_str(),
                            key.as_str()
                        ),
                    ),
                ));
                return;
            }
            _ => {}
        }
    }
}
