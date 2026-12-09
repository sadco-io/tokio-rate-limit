//! A single GCRA bucket without the key map or the clock.
//!
//! [`Bucket`] is the arithmetic the keyed algorithms run per key, exposed on its
//! own: one lock-free bucket, with the current time passed in by the caller. Use
//! it for a limit that has no key (a server-wide limit next to a per-client
//! [`RateLimiter`](crate::RateLimiter)), or as a building block for structures
//! the keyed limiters do not offer, such as buckets that pass on the refill
//! they have no room for.
//!
//! # Time
//!
//! Every method takes `now`: the time elapsed since an origin of the caller's
//! choosing, the same for every call on one bucket. [`Clock::now`] produces
//! such a value; a test can simply count up a [`Duration`]. The bucket never
//! reads a clock itself, so its behaviour is a pure function of the calls made.
//! If `now` goes backwards the bucket stays within its bounds: it reports fewer
//! tokens until `now` catches up, never more than its capacity.
//!
//! # Range
//!
//! The state is a `u64` count of nanoseconds, about 584 years. `now`, and the
//! time a bucket needs to refill completely after a take
//! (`now + taken * emission_interval`), are exact below that and saturate at
//! it. A bucket that is asked to record more debt than that (for example
//! thousands of tokens at one token per century) forgets the excess, so keep
//! `capacity * emission_interval` well below 584 years if every token matters.
//! Token counts and intermediate products are computed in 128 bits and cannot
//! overflow.
//!
//! # Spill composition
//!
//! A full bucket cannot hold more refill. [`Bucket::drain_overflow`] hands that
//! lost refill out as whole tokens, exactly once, and [`Bucket::refund`] puts
//! tokens into a bucket up to its capacity, so several buckets can be chained:
//! each client keeps a guaranteed bucket, and what a quiet client does not use
//! flows into a shared pool that a busy client may draw on.
//!
//! ```
//! use std::time::Duration;
//! use tokio_rate_limit::Bucket;
//!
//! let secs = Duration::from_secs;
//!
//! // Guaranteed: 2 tokens of burst, 1 token per second.
//! let guaranteed = Bucket::new(2, 1);
//! // Shared pool: holds up to 5 tokens and has no refill of its own.
//! let pool = Bucket::new(5, 0);
//! // The pool starts empty, and overflow is counted from now on.
//! assert!(pool.check_with_cost(secs(0), 5).permitted);
//! guaranteed.reset(secs(0));
//!
//! // The client is quiet for 3 seconds: its bucket is full, so the 3 tokens
//! // of refill it could not hold spill into the pool.
//! assert_eq!(guaranteed.spill_into(&pool, secs(3)), 3);
//! assert_eq!(pool.available(secs(3)), 3);
//!
//! // A burst of 4 at t = 3s: 2 from the guaranteed bucket, 2 from the pool.
//! let take = |now| guaranteed.check(now).permitted || pool.check(now).permitted;
//! assert!((0..4).all(|_| take(secs(3))));
//! assert_eq!(guaranteed.available(secs(3)), 0);
//! assert_eq!(pool.available(secs(3)), 1);
//! ```
//!
//! [`Clock::now`]: crate::clock::Clock::now

use crate::algorithm::internal::{
    duration_to_nanos_sat, zero_cost_decision, AtomicTatState, TatParams,
};
use crate::limiter::RateLimitDecision;
use std::fmt;
use std::time::Duration;

/// One lock-free GCRA token bucket with caller-supplied time.
///
/// The bucket starts full, holds at most [`capacity`](Self::capacity) tokens
/// and gains one token per [`emission_interval`](Self::emission_interval),
/// continuously (after half an interval, half a token has accrued). All state
/// is a single atomic word, so every method takes `&self`, is lock-free and may
/// be called from any number of threads; each call is one atomic step.
///
/// See the [module documentation](self) for how `now` is interpreted and for
/// spill composition.
///
/// # Examples
///
/// A server-wide limit next to a per-client limit, returning the per-client
/// token when the server-wide limit turns the request away:
///
/// ```
/// use tokio_rate_limit::clock::{Clock, StdClock};
/// use tokio_rate_limit::{Bucket, RateLimiter};
///
/// let clock = StdClock::new();
/// let per_client = RateLimiter::builder()
///     .requests_per_second(1)
///     .burst(20)
///     .build()
///     .unwrap();
/// let server_wide = Bucket::new(1, 1);
///
/// let mut served = 0;
/// for _ in 0..3 {
///     if !per_client.check("client").permitted {
///         continue;
///     }
///     if server_wide.check(clock.now()).permitted {
///         served += 1;
///     } else {
///         // Not served after all: give the client its token back.
///         per_client.refund("client", 1);
///     }
/// }
/// assert_eq!(served, 1);
/// assert_eq!(per_client.peek("client").remaining, Some(19));
/// ```
pub struct Bucket {
    params: TatParams,
    state: AtomicTatState,
}

impl Bucket {
    /// Creates a full bucket holding `capacity` tokens that refills at
    /// `refill_rate_per_second`.
    ///
    /// `capacity` is clamped to `u64::MAX / 2` and the rate to `1_000_000_000`
    /// per second, as for [`TokenBucket::new`](crate::algorithm::TokenBucket::new).
    /// A rate of `0` gives a bucket that never refills by itself: tokens only
    /// come back through [`refund`](Self::refund) or [`reset`](Self::reset).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(2, 10);
    /// let t0 = Duration::ZERO;
    ///
    /// assert!(bucket.check(t0).permitted);
    /// assert!(bucket.check(t0).permitted);
    /// assert!(!bucket.check(t0).permitted);
    /// // 10 tokens per second: one token is back after 100 ms.
    /// assert!(bucket.check(Duration::from_millis(100)).permitted);
    /// ```
    pub fn new(capacity: u64, refill_rate_per_second: u64) -> Self {
        let (params, _, _) = TatParams::from_rate_per_sec(capacity, refill_rate_per_second);
        Self {
            params,
            state: AtomicTatState::new(0),
        }
    }

    /// Creates a full bucket holding `capacity` tokens that gains one token
    /// every `replenish_interval` (at least one nanosecond).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// // 10 per minute, burst of 3.
    /// let bucket = Bucket::with_period(3, Duration::from_secs(6));
    /// assert_eq!(bucket.capacity(), 3);
    /// assert_eq!(bucket.emission_interval(), Some(Duration::from_secs(6)));
    /// ```
    pub fn with_period(capacity: u64, replenish_interval: Duration) -> Self {
        Self {
            params: TatParams::from_emission_interval(capacity, replenish_interval),
            state: AtomicTatState::new(0),
        }
    }

    /// The most tokens the bucket can hold.
    ///
    /// ```
    /// use tokio_rate_limit::Bucket;
    ///
    /// assert_eq!(Bucket::new(200, 100).capacity(), 200);
    /// ```
    #[inline]
    pub fn capacity(&self) -> u64 {
        self.params.capacity
    }

    /// The time one token takes to accrue, or `None` if the bucket never refills.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// assert_eq!(Bucket::new(5, 4).emission_interval(), Some(Duration::from_millis(250)));
    /// assert_eq!(Bucket::new(5, 0).emission_interval(), None);
    /// ```
    #[inline]
    pub fn emission_interval(&self) -> Option<Duration> {
        if self.params.emission_interval_nanos == 0 {
            None
        } else {
            Some(Duration::from_nanos(self.params.emission_interval_nanos))
        }
    }

    /// Takes one token at time `now` if one is available.
    ///
    /// Shorthand for [`check_with_cost(now, 1)`](Self::check_with_cost).
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(1, 1);
    /// assert!(bucket.check(Duration::ZERO).permitted);
    /// let denied = bucket.check(Duration::ZERO);
    /// assert!(!denied.permitted);
    /// assert_eq!(denied.retry_after, Some(Duration::from_secs(1)));
    /// ```
    #[inline]
    pub fn check(&self, now: Duration) -> RateLimitDecision {
        self.check_with_cost(now, 1)
    }

    /// Takes `cost` tokens at time `now` if that many are available; otherwise
    /// takes nothing.
    ///
    /// The decision carries the same fields as a keyed check. A denial reports
    /// in `retry_after` exactly how long until `cost` tokens are available.
    /// `cost == 0` and `cost > capacity` are denied without consuming anything
    /// and with `retry_after: None`, because waiting cannot help.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(10, 10);
    /// let t0 = Duration::ZERO;
    ///
    /// let taken = bucket.check_with_cost(t0, 7);
    /// assert!(taken.permitted);
    /// assert_eq!(taken.remaining, Some(3));
    ///
    /// // 5 are wanted, 3 are there: the other 2 take 200 ms.
    /// let denied = bucket.check_with_cost(t0, 5);
    /// assert!(!denied.permitted);
    /// assert_eq!(denied.retry_after, Some(Duration::from_millis(200)));
    /// assert_eq!(denied.remaining, Some(3));
    ///
    /// assert!(!bucket.check_with_cost(t0, 11).permitted);
    /// assert!(!bucket.check_with_cost(t0, 0).permitted);
    /// ```
    #[inline]
    pub fn check_with_cost(&self, now: Duration, cost: u64) -> RateLimitDecision {
        if cost == 0 {
            return zero_cost_decision(self.params.capacity);
        }
        let now = duration_to_nanos_sat(now);
        if cost > self.params.capacity {
            return self
                .params
                .unfulfillable_decision(Some(self.state.raw_tat()), now);
        }
        self.state.try_consume(&self.params, now, cost, false)
    }

    /// Reports what [`check`](Self::check) would return at `now` without taking
    /// anything.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(2, 1);
    /// let t0 = Duration::ZERO;
    /// let _ = bucket.check(t0);
    ///
    /// let peeked = bucket.peek(t0);
    /// assert!(peeked.permitted);
    /// assert_eq!(peeked.remaining, Some(1));
    /// assert_eq!(peeked.reset, Some(Duration::from_secs(1)));
    /// assert_eq!(bucket.peek(t0), peeked);
    /// ```
    #[inline]
    pub fn peek(&self, now: Duration) -> RateLimitDecision {
        self.state.peek(&self.params, duration_to_nanos_sat(now))
    }

    /// The number of whole tokens available at `now`.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(10, 10);
    /// let _ = bucket.check_with_cost(Duration::ZERO, 10);
    /// assert_eq!(bucket.available(Duration::ZERO), 0);
    /// // 250 ms at 10 per second is 2.5 tokens: 2 whole ones.
    /// assert_eq!(bucket.available(Duration::from_millis(250)), 2);
    /// assert_eq!(bucket.available(Duration::from_secs(60)), 10);
    /// ```
    #[inline]
    pub fn available(&self, now: Duration) -> u64 {
        self.peek(now).remaining.unwrap_or(0)
    }

    /// How long after `now` until `tokens` tokens can be taken at once,
    /// assuming nothing else is taken in the meantime.
    ///
    /// `Some(Duration::ZERO)` means they are available now (always the case for
    /// `tokens == 0`). `None` means they never will be: `tokens` exceeds the
    /// capacity, or the bucket never refills and holds fewer.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(10, 10);
    /// let t0 = Duration::ZERO;
    /// let _ = bucket.check_with_cost(t0, 10);
    ///
    /// assert_eq!(bucket.time_until_available(t0, 3), Some(Duration::from_millis(300)));
    /// assert_eq!(bucket.time_until_available(Duration::from_millis(300), 3), Some(Duration::ZERO));
    /// assert_eq!(bucket.time_until_available(t0, 11), None);
    /// ```
    #[inline]
    pub fn time_until_available(&self, now: Duration, tokens: u64) -> Option<Duration> {
        self.state
            .time_until(&self.params, duration_to_nanos_sat(now), tokens)
    }

    /// Puts up to `tokens` tokens back at time `now` and returns how many the
    /// bucket accepted.
    ///
    /// # Semantics
    ///
    /// The bucket's state is its Theoretical Arrival Time (TAT): the instant at
    /// which it will be full again. Taking `n` tokens moves the TAT later by
    /// `n * emission_interval` (starting from `now` if the bucket was full). A
    /// refund of `n` moves it earlier by `n * emission_interval`, but never
    /// earlier than `now`:
    ///
    /// - **Exact inverse.** Refunding the `n` tokens a permitted
    ///   [`check_with_cost`](Self::check_with_cost) took leaves the bucket as
    ///   if that check had never happened: at the time of the refund and at
    ///   any later `now`, every check, [`peek`](Self::peek),
    ///   [`available`](Self::available) and
    ///   [`time_until_available`](Self::time_until_available) returns what it
    ///   would have returned without the pair, however much refill happened
    ///   in between. (Overflow is the exception: like any take, the check
    ///   forfeited overflow not yet drained, and the refund does not bring
    ///   that back.)
    /// - **Never above capacity.** The TAT stops at `now`, which is a full
    ///   bucket, so refunding tokens that were never taken cannot overfill it
    ///   and does not create overflow for
    ///   [`drain_overflow`](Self::drain_overflow).
    /// - **Return value.** The number of tokens accepted. A token that only
    ///   partly fitted (the bucket lacked less than one whole token) counts as
    ///   accepted, so `tokens - accepted` never overstates what is left over
    ///   and passing the remainder on to another bucket cannot create tokens.
    /// - A bucket that never refills simply counts tokens: the refund is added
    ///   up to the capacity and the exact number added is returned.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(10, 10);
    /// let t0 = Duration::ZERO;
    ///
    /// let _ = bucket.check_with_cost(t0, 4);
    /// assert_eq!(bucket.refund(t0, 4), 4);
    /// assert_eq!(bucket.available(t0), 10);
    ///
    /// // Only one token is missing, so only one of three is accepted.
    /// let _ = bucket.check(t0);
    /// assert_eq!(bucket.refund(t0, 3), 1);
    /// assert_eq!(bucket.available(t0), 10);
    /// ```
    #[inline]
    pub fn refund(&self, now: Duration, tokens: u64) -> u64 {
        self.state
            .refund(&self.params, duration_to_nanos_sat(now), tokens)
    }

    /// Claims the whole tokens of refill that the bucket could not hold because
    /// it was full, and returns their number.
    ///
    /// A bucket that has been full since time `f` has, at `now`, missed
    /// `(now - f) / emission_interval` tokens of refill. This returns the whole
    /// part and keeps the fraction for the next call, so over any sequence of
    /// calls each missed token is handed out exactly once. The bucket itself
    /// stays full. Taking tokens from the bucket forfeits overflow that has not
    /// been drained yet (the bucket is no longer full, so the count restarts
    /// when it next fills up).
    ///
    /// A new bucket counts as full since time zero; call
    /// [`reset`](Self::reset) first to count from a later instant. A bucket that
    /// never refills has no overflow and returns `0`.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(5, 2); // one token per 500 ms
    /// bucket.reset(Duration::from_secs(10));
    ///
    /// assert_eq!(bucket.drain_overflow(Duration::from_millis(11_250)), 2);
    /// // The remaining 250 ms carry over: one more token is due at 11.5 s.
    /// assert_eq!(bucket.drain_overflow(Duration::from_millis(11_499)), 0);
    /// assert_eq!(bucket.drain_overflow(Duration::from_millis(11_500)), 1);
    /// assert_eq!(bucket.available(Duration::from_millis(11_500)), 5);
    /// ```
    #[inline]
    pub fn drain_overflow(&self, now: Duration) -> u64 {
        self.state
            .drain_overflow(&self.params, duration_to_nanos_sat(now))
    }

    /// Moves the refill this bucket could not hold into `target` and returns
    /// how many tokens `target` accepted.
    ///
    /// Equivalent to `target.refund(now, self.drain_overflow(now))`. Tokens that
    /// `target` has no room for are dropped; to pass them further along a chain
    /// call [`drain_overflow`](Self::drain_overflow) and
    /// [`refund`](Self::refund) directly and use the difference. The two steps
    /// are separate atomic operations: between them the moving tokens are in
    /// neither bucket, so concurrent callers can see fewer tokens than the sum,
    /// never more.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let source = Bucket::new(1, 1);
    /// let target = Bucket::new(3, 0);
    /// let _ = target.check_with_cost(Duration::ZERO, 3); // start empty
    ///
    /// // Five seconds of refill that `source` could not hold; `target` has
    /// // room for three of those tokens.
    /// assert_eq!(source.spill_into(&target, Duration::from_secs(5)), 3);
    /// assert_eq!(target.available(Duration::from_secs(5)), 3);
    /// ```
    pub fn spill_into(&self, target: &Bucket, now: Duration) -> u64 {
        let overflow = self.drain_overflow(now);
        target.refund(now, overflow)
    }

    /// Restores the bucket to full as of `now`, discarding any overflow that
    /// accrued before `now`.
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::Bucket;
    ///
    /// let bucket = Bucket::new(3, 1);
    /// let now = Duration::from_secs(100);
    /// let _ = bucket.check_with_cost(now, 3);
    ///
    /// bucket.reset(now);
    /// assert_eq!(bucket.available(now), 3);
    /// assert_eq!(bucket.drain_overflow(now), 0);
    /// ```
    #[inline]
    pub fn reset(&self, now: Duration) {
        self.state.reset(&self.params, duration_to_nanos_sat(now));
    }
}

impl fmt::Debug for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bucket")
            .field("capacity", &self.params.capacity)
            .field(
                "emission_interval_nanos",
                &self.params.emission_interval_nanos,
            )
            .finish_non_exhaustive()
    }
}
