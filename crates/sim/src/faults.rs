//! Fault injection rates and the per-request fault roll.
use crate::stepping::FaultName;
use rand_chacha::rand_core::RngCore;
use rand_chacha::ChaCha8Rng;

/// Probabilities per storage request. `put_*` apply to puts and deletes (a delete is ambiguous
/// at the same rates: it either took effect or it did not), `corrupt_checkpoint` to checkpoint
/// puts only; `transient` and `stall` apply to all.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FaultRates {
    /// The object is stored (a delete: the object is removed), but the response is
    /// `Err(Ambiguous)`.
    pub put_lands_but_ambiguous: f64,
    /// The object is not stored (a delete: it stays), and the response is `Err(Ambiguous)`.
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
    /// An owner's `Committed` notice to a compactor is dropped instead of delivered, so the
    /// compactor learns of that slot only from a later notice or its fallback poll. Drawn per
    /// notice and compactor, not per storage request.
    pub notice_loss: f64,
    /// Each owner's wall clock, and each client's clock (which stamps its op ids), is off true
    /// time by a fixed amount drawn uniformly from `-clock_skew_ms..=clock_skew_ms`. Not a
    /// probability: 0 means every clock is exact.
    pub clock_skew_ms: u64,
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
            notice_loss: 0.0,
            clock_skew_ms: 0,
        }
    }
}

/// Whose clock [`skew_ms`] is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    /// Client `n` (its index in the workload).
    Client(u32),
    /// Owner slot `n`.
    Owner(usize),
}

/// Unix milliseconds at simulated time 0: every clock reads this plus the elapsed time plus its
/// own skew. Late 2023, so op-id times are far from 0 and from `u64::MAX`.
pub const WALL_BASE_MS: u64 = 1_700_000_000_000;

/// What `clock` reads at simulated time `now_us`, in Unix milliseconds.
pub fn clock_ms(seed: u64, clock: Clock, bound_ms: u64, now_us: u64) -> u64 {
    (WALL_BASE_MS + now_us / 1_000).saturating_add_signed(skew_ms(seed, clock, bound_ms))
}

/// The fixed offset of a clock from true time, in `-bound_ms..=bound_ms`. A pure function of
/// the seed and the clock, so it draws nothing from the run's random stream.
pub fn skew_ms(seed: u64, clock: Clock, bound_ms: u64) -> i64 {
    if bound_ms == 0 {
        return 0;
    }
    let who = match clock {
        Clock::Client(n) => u64::from(n),
        Clock::Owner(n) => (1 << 32) | n as u64,
    };
    // splitmix64 over the pair.
    let mut z = seed ^ who.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let span = 2 * bound_ms + 1;
    (z % span) as i64 - bound_ms as i64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    None,
    LandsButAmbiguous,
    AmbiguousNotLanded,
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
            Fault::LandsButAmbiguous => FaultName::LandsButAmbiguous,
            Fault::AmbiguousNotLanded => FaultName::AmbiguousNotLanded,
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

/// `ambiguous_ok` is true for puts and deletes. Always consumes exactly one draw, so the random
/// stream does not depend on the request kind. A `CorruptCheckpoint` comes back with `pick: 0`; the
/// caller draws the real pick.
pub fn roll(
    rates: &FaultRates,
    rng: &mut ChaCha8Rng,
    ambiguous_ok: bool,
    is_ckpt_put: bool,
) -> Fault {
    let u = unit(rng);
    let mut edge = 0.0;
    if is_ckpt_put {
        // Tested first, so with the rate at 0.0 every other fault keeps its old bounds.
        edge += rates.corrupt_checkpoint;
        if u < edge {
            return Fault::CorruptCheckpoint { pick: 0 };
        }
    }
    if ambiguous_ok {
        edge += rates.put_lands_but_ambiguous;
        if u < edge {
            return Fault::LandsButAmbiguous;
        }
        edge += rates.put_ambiguous_not_landed;
        if u < edge {
            return Fault::AmbiguousNotLanded;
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
