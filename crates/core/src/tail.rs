//! The log-tail reader shared by owner recovery and the compactor: windowed parallel Gets of
//! `log/<n>` slots, handed back strictly in slot order under a byte budget.
//!
//! Sans-IO: the caller sends the Gets for the slots `issue` names, reports each answer with
//! `arrived`, and drains `take` for the slots it can replay next. `next_replay` is always the
//! caller's lowest unreplayed slot; it is the only slot that may be replayed next.
//!
//! The caller's contract:
//! - `next_replay` never decreases, and every call made while handling one answer passes the
//!   same value until the caller replays a slot (which moves it on by one).
//! - `budget` (and `window`) stay the same for the reader's whole life.
//! - Each `arrived` is followed by `take` calls until one returns `None`, before the next
//!   `issue` or `arrived`. Otherwise the arrived head is not replayed and lingers outside the
//!   budget.
//! - Kept so, the reader holds at most `budget` bytes of buffered segments plus one head
//!   segment.
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TailReader {
    /// Lowest slot never issued.
    next_issue: u64,
    /// Issued with no usable result yet, including slots waiting on a retry timer.
    outstanding: BTreeSet<u64>,
    /// Slots whose bytes arrived but were dropped to stay within the budget.
    refetch: BTreeSet<u64>,
    /// Fetched, not yet replayed, and counted against the budget. Never holds `next_replay`.
    buffer: BTreeMap<u64, Bytes>,
    buffered_bytes: u64,
    /// The bytes of `next_replay` itself, which arrived and wait for `take`. Exempt from the
    /// budget: it is replayed at once, so it cannot stall the reader.
    head: Option<(u64, Bytes)>,
    /// Largest segment seen so far: the per-Get reservation against the budget. `None` until
    /// the first segment arrives, so only `next_replay` is fetched until then.
    largest_seen: Option<u64>,
    /// Lowest slot that returned `None`. Nothing at or above it is issued or replayed.
    first_none: Option<u64>,
}

impl TailReader {
    pub fn new(first_slot: u64) -> TailReader {
        TailReader {
            next_issue: first_slot,
            outstanding: BTreeSet::new(),
            refetch: BTreeSet::new(),
            buffer: BTreeMap::new(),
            buffered_bytes: 0,
            head: None,
            largest_seen: None,
            first_none: None,
        }
    }

    /// The slots to Get now: while the window and the byte budget allow. Each outstanding Get
    /// reserves the largest segment seen so far against `budget`; `next_replay` is exempt.
    pub fn issue(&mut self, next_replay: u64, window: u32, budget: u64) -> Vec<u64> {
        let window = window.max(1) as usize;
        let mut issued = Vec::new();
        loop {
            // `next_replay` is never counted in the buffer, so the buffer alone must respect
            // the budget.
            debug_assert!(
                self.buffered_bytes <= budget && !self.buffer.contains_key(&next_replay),
                "tail buffer {} over budget {budget}",
                self.buffered_bytes
            );
            if self.outstanding.len() >= window {
                return issued;
            }
            let slot = match self.refetch.first() {
                Some(&r) => r.min(self.next_issue),
                None => self.next_issue,
            };
            if self.first_none.is_some_and(|n| slot >= n) {
                return issued;
            }
            if slot != next_replay {
                let Some(est) = self.largest_seen else {
                    return issued;
                };
                let reserved = (self.outstanding.len() as u64 + 1).saturating_mul(est);
                if self.buffered_bytes.saturating_add(reserved) > budget {
                    return issued;
                }
            }
            if !self.refetch.remove(&slot) {
                self.next_issue += 1;
            }
            self.outstanding.insert(slot);
            issued.push(slot);
        }
    }

    /// Records the answer to the Get of `slot`: `None` means the slot is empty. Answers for
    /// slots not outstanding are ignored.
    pub fn arrived(&mut self, slot: u64, next_replay: u64, budget: u64, got: Option<Bytes>) {
        if !self.outstanding.remove(&slot) {
            return;
        }
        match got {
            None => {
                if self.first_none.is_none_or(|n| slot < n) {
                    self.first_none = Some(slot);
                    // Anything above the end of the log is a racing writer's; the caller's
                    // fence will meet it through the slot rule.
                    let dropped = self.buffer.split_off(&slot);
                    self.buffered_bytes -= dropped.values().map(|b| b.len() as u64).sum::<u64>();
                    self.refetch.retain(|&r| r < slot);
                }
            }
            Some(bytes) => {
                let len = bytes.len() as u64;
                self.largest_seen = Some(self.largest_seen.map_or(len, |l| l.max(len)));
                if self.first_none.is_some_and(|n| slot >= n) {
                    // Beyond the end of the log: not needed.
                } else if slot == next_replay {
                    self.head = Some((slot, bytes));
                } else if self.buffered_bytes + len > budget {
                    self.refetch.insert(slot);
                } else {
                    self.buffered_bytes += len;
                    self.buffer.insert(slot, bytes);
                }
            }
        }
    }

    /// The bytes of slot `next_replay` if they have arrived, removing them.
    pub fn take(&mut self, next_replay: u64) -> Option<Bytes> {
        if self.head.as_ref().is_some_and(|(s, _)| *s == next_replay) {
            return self.head.take().map(|(_, b)| b);
        }
        let bytes = self.buffer.remove(&next_replay)?;
        self.buffered_bytes -= bytes.len() as u64;
        Some(bytes)
    }

    /// `Some(next_replay)` when slot `next_replay` is known to be empty: the log ends there.
    pub fn ended_at(&self, next_replay: u64) -> Option<u64> {
        (self.first_none == Some(next_replay)).then_some(next_replay)
    }
}
