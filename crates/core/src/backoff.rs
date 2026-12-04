//! Retry delay shared by the owner and the compactor.

/// Retry delay: starts at `initial_us`, doubles up to `max_us`, and resets on progress, never
/// merely on a successful response. What counts as progress is the caller's to say.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct Backoff {
    next_us: Option<u64>,
}

impl Backoff {
    pub(crate) fn new() -> Self {
        Backoff { next_us: None }
    }

    /// The next delay, in microseconds.
    pub(crate) fn next(&mut self, initial_us: u64, max_us: u64) -> u64 {
        let d = self
            .next_us
            .unwrap_or(initial_us)
            .min(max_us)
            // A zero delay would double to zero forever: treat 0 as 1 us.
            .max(1);
        self.next_us = Some(d.saturating_mul(2).min(max_us));
        d
    }

    pub(crate) fn reset(&mut self) {
        self.next_us = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_initial_backoff_still_grows() {
        let mut b = Backoff::new();
        let got: Vec<u64> = (0..6).map(|_| b.next(0, 8)).collect();
        assert_eq!(got, vec![1, 2, 4, 8, 8, 8]);
    }
}
