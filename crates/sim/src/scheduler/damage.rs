//! The damage phase (compaction-retention spec section 3.6.10): after the run quiesces, the
//! compactors stop, one object in `Needed(G)` is damaged, and readers probe the store before
//! the final owner opens on it.
use super::{Damage, Sim};
use crate::invariants::{damage_boundary, damage_candidates};
use crate::storage_model::DamageKind;
use cambiumdb_core::owner::{Input, Output, StateMachine};
use cambiumdb_core::types::{Instant, Seq};
use rand_chacha::rand_core::RngCore;

/// Probes at seqs at or above the boundary, and below it.
const PROBES_ABOVE: u64 = 4;
const PROBES_BELOW: u64 = 2;

impl<M: StateMachine<Input = Input, Output = Output>> Sim<M> {
    /// Each entry of [`Sim::notices`](super::SimReport::notices)' emission time, parallel to
    /// them.
    pub fn notice_times(&self) -> &[Instant] {
        &self.notice_times
    }

    /// What the damage phase did, if it ran.
    pub fn damage(&self) -> Option<&Damage> {
        self.damage.as_ref()
    }

    /// Runs the damage phase on a quiet run: stops the compactors; damages one object stored
    /// in `Needed(G)`, drawn uniformly, by flipping one byte or, for a checkpoint, summary or
    /// blob, half the time by removing it; then starts [`PROBES_ABOVE`] probes at seqs drawn
    /// from the boundary up to the highest acked seq, and [`PROBES_BELOW`] below the
    /// boundary. Every draw is from the second random stream.
    pub(crate) fn damage_phase(&mut self) {
        self.stop_compactors();
        let ns = self.compactor_setup.namespace.clone();
        let now = self.now;
        let boundary = damage_boundary(&self.storage, &ns, now);
        let candidates = damage_candidates(&self.storage, &ns, now);
        let target = (!candidates.is_empty()).then(|| {
            let (key, removable) =
                candidates[(self.extra_rng.next_u64() % candidates.len() as u64) as usize].clone();
            let pick = self.extra_rng.next_u64();
            let kind = if removable && pick.is_multiple_of(2) {
                DamageKind::Remove
            } else {
                DamageKind::Flip(pick >> 1)
            };
            let applied = self.storage.damage(&key, kind);
            debug_assert!(applied, "a candidate is stored with a body");
            (key, kind)
        });
        self.damage = Some(Damage {
            at: now,
            target,
            boundary,
        });
        let last = self.last_acked_seq();
        let from = boundary.0.max(1);
        if last >= from {
            for _ in 0..PROBES_ABOVE {
                let seq = from + self.extra_rng.next_u64() % (last - from + 1);
                self.start_reader(Some(Seq(seq)));
            }
        }
        if from > 1 {
            for _ in 0..PROBES_BELOW {
                let seq = 1 + self.extra_rng.next_u64() % (from - 1).min(last.max(1));
                self.start_reader(Some(Seq(seq)));
            }
        }
    }
}
