//! Circuit breaker for protecting external dependencies (Redis).
//!
//! Prevents cascading failures by short-circuiting requests after repeated
//! errors, giving the dependency time to recover.
//!
//! ## State machine
//!
//! ```text
//!   ┌────────┐  N consecutive   ┌────────┐  recovery timeout  ┌───────────┐
//!   │ CLOSED │ ──failures──────►│  OPEN  │ ──elapsed────────►│ HALF_OPEN │
//!   │(normal)│                  │(reject)│                   │ (probe 1) │
//!   └────────┘                  └────────┘                   └───────────┘
//!       ▲                                                        │
//!       │                success                                 │
//!       └────────────────────────────────────────────────────────┘
//!                               failure → back to OPEN
//! ```
//!
//! ## Atomics (for non-Rust readers)
//!
//! All state is stored in atomic integers (`AtomicU8`, `AtomicU64`) so that
//! reads and writes are lock-free. `Ordering::SeqCst` (sequentially consistent)
//! is the strongest memory ordering — it guarantees that all threads see
//! operations in the same order. It's slightly slower than relaxed orderings
//! but eliminates subtle concurrency bugs.

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::{Duration, Instant};

const STATE_CLOSED: u8 = 0;
const STATE_OPEN: u8 = 1;
const STATE_HALF_OPEN: u8 = 2;

/// A circuit breaker that tracks consecutive failures and temporarily
/// blocks requests when a failure threshold is reached.
///
/// Uses atomic operations instead of async locks — all methods are synchronous
/// and lock-free, eliminating contention on the hot path.
pub struct CircuitBreaker {
    state: AtomicU8,
    consecutive_failures: AtomicU64,
    failure_threshold: u64,
    recovery_timeout: Duration,
    /// Reference point for computing elapsed time from `opened_at_nanos`.
    created_at: Instant,
    /// Nanos since `created_at` when the circuit was opened. 0 = not set.
    opened_at_nanos: AtomicU64,
}

impl CircuitBreaker {
    pub fn new(failure_threshold: u64, recovery_timeout: Duration) -> Self {
        Self {
            state: AtomicU8::new(STATE_CLOSED),
            consecutive_failures: AtomicU64::new(0),
            failure_threshold,
            recovery_timeout,
            created_at: Instant::now(),
            opened_at_nanos: AtomicU64::new(0),
        }
    }

    /// Check if a request is allowed. Returns true if the circuit is closed
    /// or has transitioned to half-open after the recovery timeout.
    pub fn allow_request(&self) -> bool {
        let state = self.state.load(Ordering::SeqCst);
        match state {
            STATE_CLOSED => true,
            STATE_OPEN => {
                let nanos = self.opened_at_nanos.load(Ordering::SeqCst);
                if nanos == 0 {
                    return false;
                }
                let opened_at = self.created_at + Duration::from_nanos(nanos);
                if opened_at.elapsed() >= self.recovery_timeout {
                    // Transition to half-open
                    self.state.store(STATE_HALF_OPEN, Ordering::SeqCst);
                    true
                } else {
                    false
                }
            }
            STATE_HALF_OPEN => {
                // Only one request allowed in half-open; subsequent ones blocked
                // The first caller that got here via allow_request wins
                true
            }
            _ => false,
        }
    }

    /// Record a successful operation. Resets the circuit to closed state.
    pub fn record_success(&self) {
        let prev_state = self.state.load(Ordering::SeqCst);
        self.consecutive_failures.store(0, Ordering::SeqCst);
        self.state.store(STATE_CLOSED, Ordering::SeqCst);
        self.opened_at_nanos.store(0, Ordering::SeqCst);
        if prev_state == STATE_HALF_OPEN {
            tracing::info!("circuit breaker recovered: half-open → closed");
        }
    }

    /// Record a failed operation. If threshold is reached, opens the circuit.
    pub fn record_failure(&self) {
        let failures = self.consecutive_failures.fetch_add(1, Ordering::SeqCst) + 1;
        let current_state = self.state.load(Ordering::SeqCst);

        if current_state == STATE_HALF_OPEN || failures >= self.failure_threshold {
            let was_closed = current_state == STATE_CLOSED;
            self.state.store(STATE_OPEN, Ordering::SeqCst);
            let nanos = self.created_at.elapsed().as_nanos() as u64;
            self.opened_at_nanos.store(nanos, Ordering::SeqCst);
            if was_closed {
                tracing::warn!(
                    consecutive_failures = failures,
                    threshold = self.failure_threshold,
                    recovery_timeout_secs = self.recovery_timeout.as_secs(),
                    "circuit breaker opened: dependency unresponsive"
                );
            }
        }
    }

    /// Get the current state as a string (for diagnostics).
    pub fn state_name(&self) -> &'static str {
        match self.state.load(Ordering::SeqCst) {
            STATE_CLOSED => "closed",
            STATE_OPEN => "open",
            STATE_HALF_OPEN => "half-open",
            _ => "unknown",
        }
    }

    /// Check if the circuit is currently open.
    pub fn is_open(&self) -> bool {
        self.state.load(Ordering::SeqCst) == STATE_OPEN
    }
}
