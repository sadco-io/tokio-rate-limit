//! Time sources for the rate limiting algorithms.
//!
//! Every algorithm reads time through a [`Clock`]. The default, [`TokioClock`],
//! is what the library has always used: `tokio::time::Instant`, which follows
//! Tokio's paused test clock. [`StdClock`] reads `std::time::Instant` and never
//! looks at the Tokio runtime, and [`ManualClock`] only moves when it is told
//! to, which makes tests deterministic without Tokio's `test-util` feature.
//!
//! ```
//! use std::time::Duration;
//! use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
//! use tokio_rate_limit::clock::ManualClock;
//!
//! let clock = ManualClock::new();
//! // 2 tokens of burst, 1 token per second.
//! let bucket = TokenBucket::new(2, 1).with_clock(clock.clone());
//!
//! assert!(bucket.check("client").permitted);
//! assert!(bucket.check("client").permitted);
//! assert!(!bucket.check("client").permitted);
//!
//! clock.advance(Duration::from_secs(1));
//! assert!(bucket.check("client").permitted);
//! ```

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A monotonic time source.
///
/// [`now`](Clock::now) returns the time elapsed since a fixed origin that the
/// clock chooses (usually the moment it was created). Only differences between
/// two readings of the same clock are meaningful.
///
/// # Contract
///
/// Readings should never decrease. The algorithms stay safe if they do: a
/// reading that is earlier than a previous one is treated as "no time has
/// passed", and for as long as the clock stays behind a bucket reports fewer
/// available tokens, never more than its capacity. Readings beyond
/// `u64::MAX` nanoseconds (about 584 years) saturate.
///
/// # Examples
///
/// ```
/// use std::time::{Duration, Instant};
/// use tokio_rate_limit::clock::Clock;
///
/// /// A clock that runs at half speed.
/// struct HalfSpeed(Instant);
///
/// impl Clock for HalfSpeed {
///     fn now(&self) -> Duration {
///         self.0.elapsed() / 2
///     }
/// }
/// ```
pub trait Clock: Send + Sync + 'static {
    /// Time elapsed since this clock's fixed origin.
    fn now(&self) -> Duration;
}

impl<C: Clock + ?Sized> Clock for Arc<C> {
    #[inline]
    fn now(&self) -> Duration {
        (**self).now()
    }
}

/// The default clock: `tokio::time::Instant`.
///
/// Outside a paused Tokio runtime this is the operating system's monotonic
/// clock. Inside one (`#[tokio::test(start_paused = true)]`, which needs
/// Tokio's `test-util` feature) it follows `tokio::time::advance`.
///
/// # Examples
///
/// ```
/// use tokio_rate_limit::clock::{Clock, TokioClock};
///
/// let clock = TokioClock::new();
/// let earlier = clock.now();
/// assert!(clock.now() >= earlier);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct TokioClock {
    origin: tokio::time::Instant,
}

impl TokioClock {
    /// Creates a clock whose origin is the current Tokio instant.
    #[inline]
    pub fn new() -> Self {
        Self {
            origin: tokio::time::Instant::now(),
        }
    }
}

impl Default for TokioClock {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for TokioClock {
    #[inline]
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }
}

/// A clock backed by `std::time::Instant`.
///
/// It ignores Tokio's paused test clock and does not need a Tokio runtime.
///
/// # Examples
///
/// ```
/// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
/// use tokio_rate_limit::clock::StdClock;
///
/// let bucket = TokenBucket::new(200, 100).with_clock(StdClock::new());
/// assert!(bucket.check("client").permitted);
/// ```
#[derive(Debug, Clone, Copy)]
pub struct StdClock {
    origin: std::time::Instant,
}

impl StdClock {
    /// Creates a clock whose origin is the current instant.
    #[inline]
    pub fn new() -> Self {
        Self {
            origin: std::time::Instant::now(),
        }
    }
}

impl Default for StdClock {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for StdClock {
    #[inline]
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }
}

/// A clock that only moves when told to, for deterministic tests.
///
/// Clones share the same time, so keep one clone to drive the clock and give
/// another to the limiter. It starts at zero.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use tokio_rate_limit::clock::{Clock, ManualClock};
///
/// let clock = ManualClock::new();
/// let shared = clock.clone();
///
/// clock.advance(Duration::from_millis(250));
/// assert_eq!(shared.now(), Duration::from_millis(250));
///
/// clock.set(Duration::from_secs(5));
/// assert_eq!(shared.now(), Duration::from_secs(5));
/// ```
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    nanos: Arc<AtomicU64>,
}

impl ManualClock {
    /// Creates a manual clock that reads zero.
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Moves the clock forward by `by`, saturating at `u64::MAX` nanoseconds.
    pub fn advance(&self, by: Duration) {
        let by = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        let mut current = self.nanos.load(Ordering::Relaxed);
        loop {
            match self.nanos.compare_exchange_weak(
                current,
                current.saturating_add(by),
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    /// Sets the clock to `elapsed` since its origin.
    ///
    /// This may move the clock backwards, which a real clock never does; see
    /// the [`Clock`] contract for how the algorithms treat that.
    pub fn set(&self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.nanos.store(nanos, Ordering::Release);
    }
}

impl Clock for ManualClock {
    #[inline]
    fn now(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Ordering::Acquire))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_starts_at_zero_and_advances() {
        let clock = ManualClock::new();
        assert_eq!(clock.now(), Duration::ZERO);
        clock.advance(Duration::from_nanos(7));
        clock.advance(Duration::from_secs(1));
        assert_eq!(clock.now(), Duration::new(1, 7));
    }

    #[test]
    fn manual_clock_clones_share_time() {
        let clock = ManualClock::new();
        let other = clock.clone();
        clock.advance(Duration::from_secs(3));
        assert_eq!(other.now(), Duration::from_secs(3));
    }

    #[test]
    fn manual_clock_saturates_instead_of_wrapping() {
        let clock = ManualClock::new();
        clock.set(Duration::from_nanos(u64::MAX - 1));
        clock.advance(Duration::from_secs(10));
        assert_eq!(clock.now(), Duration::from_nanos(u64::MAX));
        clock.set(Duration::MAX);
        assert_eq!(clock.now(), Duration::from_nanos(u64::MAX));
    }

    #[test]
    fn manual_clock_can_go_backwards() {
        let clock = ManualClock::new();
        clock.set(Duration::from_secs(10));
        clock.set(Duration::from_secs(4));
        assert_eq!(clock.now(), Duration::from_secs(4));
    }

    #[test]
    fn std_clock_is_monotonic_without_a_runtime() {
        let clock = StdClock::new();
        let a = clock.now();
        let b = clock.now();
        assert!(b >= a);
    }

    #[test]
    fn tokio_clock_works_without_a_runtime() {
        let clock = TokioClock::default();
        let a = clock.now();
        assert!(clock.now() >= a);
    }

    #[test]
    fn arc_dyn_clock_is_a_clock() {
        let manual = ManualClock::new();
        let shared: Arc<dyn Clock> = Arc::new(manual.clone());
        manual.advance(Duration::from_secs(2));
        assert_eq!(shared.now(), Duration::from_secs(2));
    }
}
