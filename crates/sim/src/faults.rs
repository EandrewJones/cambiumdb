//! Fault injection rates and the per-request fault roll.
use crate::stepping::FaultName;
use rand_chacha::rand_core::RngCore;
use rand_chacha::ChaCha8Rng;

/// Probabilities per storage request. `put_*` apply to puts only, `corrupt_checkpoint` to
/// checkpoint puts only; `transient` and `stall` apply to all.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FaultRates {
    /// The object is stored, but the response is `Err(Ambiguous)`.
    pub put_lands_but_ambiguous: f64,
    /// The object is not stored, and the response is `Err(Ambiguous)`.
    pub put_ambiguous_not_landed: f64,
    /// The request has no effect, and the response is `Err(Transient)`.
    pub transient: f64,
    /// The request succeeds normally but hangs first (a stalled connection) for a time drawn
    /// uniformly from `STALL_MIN_US..=STALL_MAX_US`, so it may end before the owner's default
    /// 30 s op deadline, race it, or land far past it.
    pub stall: f64,
    /// A checkpoint put that creates its object stores it with one byte flipped, and the
    /// response is `Ok(Created)`. Every later Get of that key sees the damaged bytes.
    pub corrupt_checkpoint: f64,
}

/// Bounds of the extra latency of a stalled request.
pub const STALL_MIN_US: u64 = 5_000_000;
pub const STALL_MAX_US: u64 = 90_000_000;

impl FaultRates {
    pub fn none() -> FaultRates {
        FaultRates {
            put_lands_but_ambiguous: 0.0,
            put_ambiguous_not_landed: 0.0,
            transient: 0.0,
            stall: 0.0,
            corrupt_checkpoint: 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    PutLandsButAmbiguous,
    PutAmbiguousNotLanded,
    Transient,
    Stall,
    /// Flip the byte at `pick % len` of the stored object.
    CorruptCheckpoint {
        pick: u64,
    },
}

impl From<Fault> for FaultName {
    fn from(f: Fault) -> FaultName {
        match f {
            Fault::None => FaultName::None,
            Fault::PutLandsButAmbiguous => FaultName::LandsButAmbiguous,
            Fault::PutAmbiguousNotLanded => FaultName::AmbiguousNotLanded,
            Fault::Transient => FaultName::Transient,
            Fault::Stall => FaultName::Stall,
            Fault::CorruptCheckpoint { .. } => FaultName::CorruptCheckpoint,
        }
    }
}

/// Uniform in [0, 1).
pub fn unit(rng: &mut ChaCha8Rng) -> f64 {
    (rng.next_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// Always consumes exactly one draw, so the random stream does not depend on the request kind.
/// A `CorruptCheckpoint` comes back with `pick: 0`; the caller draws the real pick.
pub fn roll(rates: &FaultRates, rng: &mut ChaCha8Rng, is_put: bool, is_ckpt_put: bool) -> Fault {
    let u = unit(rng);
    let mut edge = 0.0;
    if is_ckpt_put {
        // Tested first, so with the rate at 0.0 every other fault keeps its old bounds.
        edge += rates.corrupt_checkpoint;
        if u < edge {
            return Fault::CorruptCheckpoint { pick: 0 };
        }
    }
    if is_put {
        edge += rates.put_lands_but_ambiguous;
        if u < edge {
            return Fault::PutLandsButAmbiguous;
        }
        edge += rates.put_ambiguous_not_landed;
        if u < edge {
            return Fault::PutAmbiguousNotLanded;
        }
    }
    edge += rates.transient;
    if u < edge {
        return Fault::Transient;
    }
    edge += rates.stall;
    if u < edge {
        Fault::Stall
    } else {
        Fault::None
    }
}
