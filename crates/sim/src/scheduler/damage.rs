//! The damage phase (compaction-retention spec section 3.6.10): after the run quiesces, the
//! compactors stop, one object in `Needed(G)` is damaged, and readers probe the store before
//! the final owner opens on it.
use super::{Damage, Sim};
use crate::invariants::{damage_boundary, damage_candidates};
use crate::storage_model::DamageKind;
use cambiumdb_core::owner::{Input, Output, StateMachine};
use cambiumdb_core::storage::Key;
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
    /// in `Needed(G)` (see [`pick_target`]) by flipping one byte or, for a checkpoint, summary
    /// or blob, half the time by removing it; then starts [`PROBES_ABOVE`] probes at seqs drawn
    /// from the boundary up to the highest acked seq, and [`PROBES_BELOW`] below the
    /// boundary. Every draw is from the second random stream.
    pub(crate) fn damage_phase(&mut self) {
        self.stop_compactors();
        let ns = self.compactor_setup.namespace.clone();
        let now = self.now;
        let boundary = damage_boundary(&self.storage, now);
        let candidates = damage_candidates(&self.storage, &ns, now);
        let target = (!candidates.is_empty()).then(|| {
            let (key, removable) = self.pick_target(&ns, &candidates);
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

    /// A damage phase of the caller's choosing, for scripted tests: stops the compactors and
    /// damages each of `keys` (each must be stored with a body) by `kind`, recorded as the
    /// damage phase's (its target is the first key; its boundary as the damage phase draws
    /// it), so the invariants excuse it as injected damage. Starts no probes.
    pub fn damage_these(&mut self, keys: &[Key], kind: DamageKind) {
        self.stop_compactors();
        let boundary = damage_boundary(&self.storage, self.now);
        for key in keys {
            let applied = self.storage.damage(key, kind);
            assert!(applied, "{} is not stored with a body", key.as_str());
        }
        self.damage = Some(Damage {
            at: self.now,
            target: keys.first().map(|k| (k.clone(), kind)),
            boundary,
        });
    }

    /// Draws the damage target from `candidates`, weighted toward what the readers after it
    /// read:
    /// - half the time what the final owner reads: a log slot above the newest stored
    ///   checkpoint (its tail probe replays them), or, with none, the newest checkpoint (it
    ///   loads it first; when no other intact one is at or above the floor it falls below the
    ///   floor, restarts once and closes `Corrupt`);
    /// - a quarter of the time a log slot (a probe's replay reads those above its checkpoint);
    /// - otherwise any candidate, uniformly.
    fn pick_target(
        &mut self,
        ns: &cambiumdb_core::types::Namespace,
        candidates: &[(cambiumdb_core::storage::Key, bool)],
    ) -> (cambiumdb_core::storage::Key, bool) {
        use cambiumdb_core::keys;
        let newest = self
            .storage
            .objects()
            .keys()
            .filter_map(keys::parse_ckpt)
            .max()
            .map_or(0, |(s, _)| s.0);
        let log_prefix = keys::log_prefix(ns);
        let log_slot = |k: &cambiumdb_core::storage::Key| {
            k.as_str()
                .starts_with(log_prefix.as_str())
                .then(|| keys::parse_number(k))
                .flatten()
        };
        let above: Vec<usize> = (0..candidates.len())
            .filter(|&i| log_slot(&candidates[i].0).is_some_and(|s| s > newest))
            .collect();
        let logs: Vec<usize> = (0..candidates.len())
            .filter(|&i| log_slot(&candidates[i].0).is_some())
            .collect();
        let newest_ckpt: Vec<usize> = (0..candidates.len())
            .filter(|&i| keys::parse_ckpt(&candidates[i].0).is_some_and(|(s, _)| s.0 == newest))
            .collect();
        let opened = if above.is_empty() { newest_ckpt } else { above };
        let pool: Vec<usize> = match self.extra_rng.next_u64() % 4 {
            0 | 1 if !opened.is_empty() => opened,
            0..=2 if !logs.is_empty() => logs,
            _ => (0..candidates.len()).collect(),
        };
        let i = pool[(self.extra_rng.next_u64() % pool.len() as u64) as usize];
        candidates[i].clone()
    }
}
