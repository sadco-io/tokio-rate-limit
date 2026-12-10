//! Leaky bucket rate limiting algorithm implementation.

use crate::algorithm::internal::{TatCore, TatParams, MAX_TAT_BURST, MAX_TAT_RATE_PER_SEC};
use crate::algorithm::{Algorithm, KeyAdmission, KeyLimitPolicy, RateLimitKey, ToKey};
use crate::clock::{Clock, TokioClock};
use crate::limiter::RateLimitDecision;
use std::borrow::Borrow;
use std::fmt;
use std::hash::Hash;
use std::time::Duration;

/// Maximum capacity (`u64::MAX / 2`).
const MAX_CAPACITY: u64 = MAX_TAT_BURST;

/// Maximum leak rate per second (`1_000_000_000`).
const MAX_LEAK_RATE: u64 = MAX_TAT_RATE_PER_SEC;

/// Leaky bucket (as a meter) rate limiting algorithm.
///
/// Implements the ITU-T I.371 / ATM Forum Generic Cell Rate Algorithm (GCRA)
/// leaky-bucket-as-a-meter traffic policer over 256 lock-free shards.
///
/// Each key starts empty (`0` water level, `capacity` remaining space). Incoming
/// requests add `cost` units of water; water drains continuously at `leak_rate_per_second`.
/// If adding `cost` would exceed `capacity`, the request is rejected without modifying
/// the bucket and `retry_after` reports the exact duration until enough water drains
/// to accommodate `cost`.
///
/// # Pacing vs Tolerance
///
/// - Setting `capacity = 1` enforces strict zero-burst inter-arrival spacing (`1 / leak_rate`).
/// - Setting `capacity > 1` allows up to `capacity` queued units before overflow while
///   enforcing the long-term `leak_rate_per_second` ceiling.
///
/// # Examples
///
/// ```
/// use tokio_rate_limit::algorithm::LeakyBucket;
/// use tokio_rate_limit::RateLimiter;
///
/// let algorithm = LeakyBucket::new(50, 100);
/// let limiter = RateLimiter::from_algorithm(algorithm);
/// let decision = limiter.check("client-123");
/// assert!(decision.permitted);
/// ```
///
/// Time is read through a [`Clock`] (`C`, [`TokioClock`] by default; see
/// [`LeakyBucket::with_clock`]), and the number of tracked keys can be capped
/// with [`LeakyBucket::with_max_keys`].
pub struct LeakyBucket<K: RateLimitKey = String, C: Clock = TokioClock> {
    core: TatCore<K, C>,
    leak_rate_per_second: u64,
}

impl LeakyBucket<String> {
    /// Creates a new `String`-keyed leaky bucket with the specified capacity and leak rate.
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket};
    ///
    /// let bucket = LeakyBucket::new(50, 100);
    /// assert!(bucket.check("client-1").permitted);
    /// ```
    pub fn new(capacity: u64, leak_rate_per_second: u64) -> Self {
        Self::new_with_key(capacity, leak_rate_per_second)
    }

    /// Creates a new `String`-keyed leaky bucket with TTL-based idle eviction.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket};
    ///
    /// let bucket = LeakyBucket::with_ttl(50, 100, Duration::from_secs(3600));
    /// assert!(bucket.check("client-1").permitted);
    /// ```
    pub fn with_ttl(capacity: u64, leak_rate_per_second: u64, idle_ttl: Duration) -> Self {
        Self::with_ttl_and_key(capacity, leak_rate_per_second, idle_ttl)
    }

    /// Creates a new `String`-keyed leaky bucket with an exact per-unit leak interval.
    pub fn with_period(capacity: u64, leak_interval: Duration) -> Self {
        Self::with_period_and_key(capacity, leak_interval)
    }

    /// Creates a new `String`-keyed leaky bucket with an exact per-unit leak interval and idle TTL.
    pub fn with_period_and_ttl(capacity: u64, leak_interval: Duration, idle_ttl: Duration) -> Self {
        Self::with_period_and_ttl_and_key(capacity, leak_interval, idle_ttl)
    }
}

impl<K: RateLimitKey> LeakyBucket<K> {
    /// Creates a leaky bucket keyed by an arbitrary [`RateLimitKey`] type `K`.
    pub fn new_with_key(capacity: u64, leak_rate_per_second: u64) -> Self {
        let safe_capacity = capacity.min(MAX_CAPACITY);
        let safe_rate = leak_rate_per_second.min(MAX_LEAK_RATE);
        let (params, _, _) = TatParams::from_rate_per_sec(safe_capacity, safe_rate);
        Self {
            core: TatCore::new(params, TokioClock::new()),
            leak_rate_per_second: safe_rate,
        }
    }

    /// Creates a generic-keyed leaky bucket with TTL-based idle eviction.
    pub fn with_ttl_and_key(capacity: u64, leak_rate_per_second: u64, idle_ttl: Duration) -> Self {
        let mut bucket = Self::new_with_key(capacity, leak_rate_per_second);
        bucket.core.idle_ttl = Some(idle_ttl);
        bucket
    }

    /// Creates a generic-keyed leaky bucket with an exact per-unit leak interval.
    pub fn with_period_and_key(capacity: u64, leak_interval: Duration) -> Self {
        let params = TatParams::from_emission_interval(capacity, leak_interval);
        let rate_approx = 1_000_000_000u64
            .checked_div(params.emission_interval_nanos)
            .unwrap_or(0);
        Self {
            core: TatCore::new(params, TokioClock::new()),
            leak_rate_per_second: rate_approx,
        }
    }

    /// Creates a generic-keyed leaky bucket with an exact per-unit leak interval and idle TTL.
    pub fn with_period_and_ttl_and_key(
        capacity: u64,
        leak_interval: Duration,
        idle_ttl: Duration,
    ) -> Self {
        let mut bucket = Self::with_period_and_key(capacity, leak_interval);
        bucket.core.idle_ttl = Some(idle_ttl);
        bucket
    }
}

impl<K: RateLimitKey, C: Clock> LeakyBucket<K, C> {
    /// Replaces the time source, returning a bucket that reads `clock`.
    ///
    /// Call this while constructing the bucket: state tracked so far is timed
    /// against the previous clock and is discarded.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket};
    /// use tokio_rate_limit::clock::ManualClock;
    ///
    /// let clock = ManualClock::new();
    /// let bucket = LeakyBucket::new(1, 10).with_clock(clock.clone());
    ///
    /// assert!(bucket.check("client").permitted);
    /// assert!(!bucket.check("client").permitted);
    /// clock.advance(Duration::from_millis(100));
    /// assert!(bucket.check("client").permitted);
    /// ```
    pub fn with_clock<C2: Clock>(self, clock: C2) -> LeakyBucket<K, C2> {
        LeakyBucket {
            core: self.core.with_clock(clock),
            leak_rate_per_second: self.leak_rate_per_second,
        }
    }

    /// Caps the number of keys this bucket tracks at `max_keys`.
    ///
    /// Behaves exactly like
    /// [`TokenBucket::with_max_keys`](super::TokenBucket::with_max_keys): the cap
    /// is hard, tracked keys are unaffected, and a new key that does not fit is
    /// refused or served from one shared overflow bucket according to `policy`.
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket};
    /// use tokio_rate_limit::{KeyAdmission, KeyLimitPolicy};
    ///
    /// let bucket = LeakyBucket::new(5, 10).with_max_keys(1, KeyLimitPolicy::SharedOverflow);
    ///
    /// assert!(bucket.check("a").permitted);
    /// let (decision, admission) = bucket.check_with_admission("b", 1);
    /// assert!(decision.permitted);
    /// assert_eq!(admission, KeyAdmission::Overflow);
    /// assert_eq!(bucket.len(), 1);
    /// ```
    pub fn with_max_keys(mut self, max_keys: usize, policy: KeyLimitPolicy) -> Self {
        self.core = self.core.with_max_keys(max_keys, policy);
        self
    }

    /// Returns the configured bucket capacity.
    #[inline]
    pub fn capacity(&self) -> u64 {
        self.core.params.capacity
    }

    /// Returns the configured per-unit leak interval, or `None` if rate is 0.
    #[inline]
    pub fn leak_interval(&self) -> Option<Duration> {
        if self.core.params.emission_interval_nanos == 0 {
            None
        } else {
            Some(Duration::from_nanos(
                self.core.params.emission_interval_nanos,
            ))
        }
    }

    /// Returns the key cap set with [`with_max_keys`](Self::with_max_keys), if any.
    #[inline]
    pub fn max_keys(&self) -> Option<usize> {
        self.core.max_keys()
    }

    /// Returns what happens to a new key once the key cap is reached.
    #[inline]
    pub fn key_limit_policy(&self) -> KeyLimitPolicy {
        self.core.key_limit_policy()
    }

    /// Returns the time source this bucket reads.
    #[inline]
    pub fn clock(&self) -> &C {
        self.core.clock()
    }
}

impl<K: RateLimitKey, C: Clock> fmt::Debug for LeakyBucket<K, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeakyBucket")
            .field("capacity", &self.core.params.capacity)
            .field("leak_rate_per_second", &self.leak_rate_per_second)
            .field(
                "emission_interval_nanos",
                &self.core.params.emission_interval_nanos,
            )
            .field("idle_ttl", &self.core.idle_ttl)
            .field("max_keys", &self.core.max_keys())
            .field("tracked_keys", &self.core.len())
            .finish()
    }
}

impl<K: RateLimitKey, C: Clock> super::private::Sealed for LeakyBucket<K, C> {}

impl<K: RateLimitKey, C: Clock> Algorithm for LeakyBucket<K, C> {
    type Key = K;

    #[inline]
    fn check_with_cost<Q>(&self, key: &Q, cost: u64) -> RateLimitDecision
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + fmt::Debug + ToKey<Self::Key> + ?Sized,
    {
        self.core.check(key, cost).0
    }

    #[inline]
    fn check_with_admission<Q>(&self, key: &Q, cost: u64) -> (RateLimitDecision, KeyAdmission)
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + fmt::Debug + ToKey<Self::Key> + ?Sized,
    {
        self.core.check(key, cost)
    }

    fn refund<Q>(&self, key: &Q, tokens: u64) -> u64
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        self.core.refund(key, tokens)
    }

    fn refund_overflow(&self, tokens: u64) -> u64 {
        self.core.refund_overflow(tokens)
    }

    fn peek<Q>(&self, key: &Q) -> RateLimitDecision
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        self.core.peek(key)
    }

    fn reset<Q>(&self, key: &Q) -> bool
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        self.core.reset(key)
    }

    fn clear(&self) {
        self.core.clear();
    }

    fn len(&self) -> usize {
        self.core.len()
    }

    fn cleanup(&self) -> usize {
        self.core.cleanup()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_leaky_bucket_basic() {
        let bucket = LeakyBucket::new(10, 100);

        let decision = bucket.check("test-key");
        assert!(decision.permitted, "First request should be permitted");

        let mut permitted_count = 1;
        for _ in 0..20 {
            let decision = bucket.check("test-key");
            if decision.permitted {
                permitted_count += 1;
            }
        }

        assert!(
            permitted_count <= 11,
            "Should have rate limited some requests, but allowed {}",
            permitted_count
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_leaky_bucket_leak_rate() {
        let bucket = LeakyBucket::new(5, 10);

        for i in 0..5 {
            let decision = bucket.check("test-key");
            assert!(decision.permitted, "Request {} should be permitted", i + 1);
        }

        let decision = bucket.check("test-key");
        assert!(!decision.permitted, "Should be rate limited when full");

        tokio::time::advance(Duration::from_millis(100)).await;

        let decision = bucket.check("test-key");
        assert!(decision.permitted, "Request should be permitted after leak");
    }

    #[tokio::test(start_paused = true)]
    async fn test_leaky_bucket_partial_fill_retry_after() {
        // Capacity 10, leak rate 10/sec (100ms per unit).
        let bucket = LeakyBucket::new(10, 10);

        // Add 7 units -> 3 remaining capacity.
        let d = bucket.check_with_cost("k", 7);
        assert!(d.permitted);
        assert_eq!(d.remaining, Some(3));

        // Requesting cost 5 needs only 2 units to drain (200ms), NOT 5 units (500ms)!
        let d = bucket.check_with_cost("k", 5);
        assert!(!d.permitted);
        assert_eq!(d.remaining, Some(3));
        assert_eq!(d.retry_after, Some(Duration::from_millis(200)));

        // Unfulfillable cost > capacity returns retry_after: None.
        let d_huge = bucket.check_with_cost("k", 11);
        assert!(!d_huge.permitted);
        assert_eq!(d_huge.retry_after, None);
    }

    #[tokio::test]
    async fn test_leaky_bucket_multiple_keys() {
        let bucket = LeakyBucket::new(2, 10);

        let _ = bucket.check("key1");
        let _ = bucket.check("key1");
        let decision = bucket.check("key1");
        assert!(!decision.permitted, "key1 should be rate limited");

        let decision = bucket.check("key2");
        assert!(decision.permitted, "key2 should be permitted");
    }

    #[tokio::test(start_paused = true)]
    async fn test_leaky_bucket_cost() {
        let bucket = LeakyBucket::new(10, 10);

        let decision = bucket.check_with_cost("test-key", 5);
        assert!(decision.permitted, "Cost 5 request should be permitted");

        let decision = bucket.check_with_cost("test-key", 6);
        assert!(!decision.permitted, "Cost 6 request should be denied");

        let decision = bucket.check_with_cost("test-key", 5);
        assert!(decision.permitted, "Cost 5 request should still work");
    }

    #[tokio::test(start_paused = true)]
    async fn test_leaky_bucket_ttl() {
        let bucket = LeakyBucket::with_ttl(10, 100, Duration::from_secs(1));

        let _ = bucket.check("key1");
        assert_eq!(bucket.len(), 1);

        tokio::time::advance(Duration::from_secs(2)).await;

        // Idle-key cleanup is sampled (about 1 in 16 checks) and each run sweeps 16 of the
        // 256 shards, so reaching key1's shard can take up to 16 runs (~256 checks). Loop until
        // it is swept; the bound only guards against a regression that stops eviction.
        let _ = bucket.check("key2");
        let mut checks = 1;
        while bucket.len() > 1 && checks < 20_000 {
            let _ = bucket.check("key2");
            checks += 1;
        }

        assert_eq!(
            bucket.len(),
            1,
            "expired key1 should have been swept within {checks} checks"
        );
    }
}
