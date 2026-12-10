//! Token bucket rate limiting algorithm implementation.

use crate::algorithm::internal::{TatCore, TatParams};
use crate::algorithm::{Algorithm, KeyAdmission, KeyLimitPolicy, RateLimitKey, ToKey};
use crate::clock::{Clock, TokioClock};
use crate::limiter::RateLimitDecision;
use std::borrow::Borrow;
use std::fmt;
use std::hash::Hash;
use std::time::Duration;

/// Token bucket rate limiting algorithm backed by single-word lock-free GCRA
/// Theoretical Arrival Time (TAT) accounting.
///
/// The token bucket algorithm maintains a per-key quota that permits bursts up
/// to `capacity` tokens and replenishes continuously at a constant rate.
///
/// # Algorithm Details
///
/// - **Capacity**: Maximum number of tokens (burst size)
/// - **Replenish Rate**: Tokens added per second (or exact inter-token [`Duration`] via [`TokenBucket::with_period`])
/// - **Concurrency**:
///   - Per-key state uses a single `AtomicU64` Theoretical Arrival Time updated via CAS
///   - Key lookup uses 256 `flurry` lock-free shards routed with per-instance OS-seeded `ahash`
/// - **Memory Management**:
///   - Optional `idle_ttl` evicts idle keys via bounded round-robin shard sweeps once their
///     quota has fully recovered (preventing premature eviction from resetting an exhausted quota),
///     or deterministically via [`Algorithm::cleanup`].
///   - Optional hard cap on the number of tracked keys via [`TokenBucket::with_max_keys`].
/// - **Time**: read through a [`Clock`] (`C`, [`TokioClock`] by default); swap it with
///   [`TokenBucket::with_clock`].
pub struct TokenBucket<K: RateLimitKey = String, C: Clock = TokioClock> {
    core: TatCore<K, C>,
    refill_rate_per_second: u64,
}

impl TokenBucket<String> {
    /// Creates a new `String`-keyed token bucket with the specified capacity and refill rate.
    ///
    /// # Arguments
    ///
    /// * `capacity` - Maximum number of tokens (burst size), clamped to `u64::MAX / 2`
    /// * `refill_rate_per_second` - Tokens added per second, clamped to `1_000_000_000`
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
    ///
    /// // 100 requests per second with burst of 200
    /// let bucket = TokenBucket::new(200, 100);
    /// assert!(bucket.check("client-1").permitted);
    /// ```
    pub fn new(capacity: u64, refill_rate_per_second: u64) -> Self {
        Self::new_with_key(capacity, refill_rate_per_second)
    }

    /// Creates a new `String`-keyed token bucket with TTL-based idle eviction.
    ///
    /// Idle keys are only evicted once both `idle_ttl` has elapsed since last access
    /// and their token bucket has recovered to full capacity, preventing TTL eviction
    /// from acting as a quota reset bypass.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
    ///
    /// let bucket = TokenBucket::with_ttl(200, 100, Duration::from_secs(3600));
    /// assert!(bucket.check("client-1").permitted);
    /// ```
    pub fn with_ttl(capacity: u64, refill_rate_per_second: u64, idle_ttl: Duration) -> Self {
        Self::with_ttl_and_key(capacity, refill_rate_per_second, idle_ttl)
    }

    /// Creates a new `String`-keyed token bucket with an exact per-token replenish interval.
    ///
    /// Useful for sub-1-req/sec limits such as per-minute or per-hour quotas.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
    ///
    /// // Burst of 5, replenishing 1 token every 6 seconds (10 per minute)
    /// let bucket = TokenBucket::with_period(5, Duration::from_secs(6));
    /// assert!(bucket.check("client-1").permitted);
    /// ```
    pub fn with_period(capacity: u64, replenish_interval: Duration) -> Self {
        Self::with_period_and_key(capacity, replenish_interval)
    }

    /// Creates a new `String`-keyed token bucket with an exact per-token replenish interval and idle TTL.
    pub fn with_period_and_ttl(
        capacity: u64,
        replenish_interval: Duration,
        idle_ttl: Duration,
    ) -> Self {
        Self::with_period_and_ttl_and_key(capacity, replenish_interval, idle_ttl)
    }
}

impl<K: RateLimitKey> TokenBucket<K> {
    /// Creates a token bucket keyed by an arbitrary [`RateLimitKey`] type `K`
    /// (such as [`std::net::IpAddr`], `u64`, or a custom composite struct).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::net::{IpAddr, Ipv4Addr};
    /// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
    ///
    /// let bucket = TokenBucket::<IpAddr>::new_with_key(100, 50);
    /// let ip = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
    /// assert!(bucket.check(&ip).permitted);
    /// ```
    pub fn new_with_key(capacity: u64, refill_rate_per_second: u64) -> Self {
        let (params, _, safe_rate) = TatParams::from_rate_per_sec(capacity, refill_rate_per_second);
        Self {
            core: TatCore::new(params, TokioClock::new()),
            refill_rate_per_second: safe_rate,
        }
    }

    /// Creates a generic-keyed token bucket with TTL-based idle eviction.
    pub fn with_ttl_and_key(
        capacity: u64,
        refill_rate_per_second: u64,
        idle_ttl: Duration,
    ) -> Self {
        let mut bucket = Self::new_with_key(capacity, refill_rate_per_second);
        bucket.core.idle_ttl = Some(idle_ttl);
        bucket
    }

    /// Creates a generic-keyed token bucket with an exact per-token replenish interval.
    pub fn with_period_and_key(capacity: u64, replenish_interval: Duration) -> Self {
        let params = TatParams::from_emission_interval(capacity, replenish_interval);
        let rate_approx = 1_000_000_000u64
            .checked_div(params.emission_interval_nanos)
            .unwrap_or(0);
        Self {
            core: TatCore::new(params, TokioClock::new()),
            refill_rate_per_second: rate_approx,
        }
    }

    /// Creates a generic-keyed token bucket with an exact per-token replenish interval and idle TTL.
    pub fn with_period_and_ttl_and_key(
        capacity: u64,
        replenish_interval: Duration,
        idle_ttl: Duration,
    ) -> Self {
        let mut bucket = Self::with_period_and_key(capacity, replenish_interval);
        bucket.core.idle_ttl = Some(idle_ttl);
        bucket
    }
}

impl<K: RateLimitKey, C: Clock> TokenBucket<K, C> {
    /// Replaces the time source, returning a bucket that reads `clock`.
    ///
    /// Call this while constructing the bucket: state tracked so far is timed
    /// against the previous clock and is discarded.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
    /// use tokio_rate_limit::clock::ManualClock;
    ///
    /// let clock = ManualClock::new();
    /// let bucket = TokenBucket::new(1, 10).with_clock(clock.clone());
    ///
    /// assert!(bucket.check("client").permitted);
    /// assert!(!bucket.check("client").permitted);
    /// clock.advance(Duration::from_millis(100));
    /// assert!(bucket.check("client").permitted);
    /// ```
    pub fn with_clock<C2: Clock>(self, clock: C2) -> TokenBucket<K, C2> {
        TokenBucket {
            core: self.core.with_clock(clock),
            refill_rate_per_second: self.refill_rate_per_second,
        }
    }

    /// Caps the number of keys this bucket tracks at `max_keys`.
    ///
    /// The cap is hard: the map never holds more than `max_keys` keys, also
    /// under concurrent inserts. A key that is already tracked is unaffected. A
    /// new key that does not fit is handled according to `policy`: refused
    /// ([`KeyLimitPolicy::Refuse`]) or served from one shared overflow bucket
    /// ([`KeyLimitPolicy::SharedOverflow`]). While inserts race near the cap, a
    /// new key may be turned away although a slot is about to become free; the
    /// cap is never exceeded.
    ///
    /// Room is freed by [`reset`](Algorithm::reset), [`clear`](Algorithm::clear),
    /// [`cleanup`](Algorithm::cleanup) and idle-TTL eviction. With an idle TTL, a
    /// new key that meets a full map also triggers a bounded sweep (16 of the 256
    /// shards, at most once per `idle_ttl / 256`) and is admitted if that freed a
    /// slot. Without an idle TTL nothing expires, so a full map stays full until
    /// keys are reset or cleared.
    ///
    /// `max_keys == 0` tracks no keys at all (every key is refused or shares the
    /// overflow bucket); `usize::MAX` means no cap. Call this while constructing
    /// the bucket: state tracked so far is discarded.
    ///
    /// # Examples
    ///
    /// ```
    /// use tokio_rate_limit::algorithm::{Algorithm, TokenBucket};
    /// use tokio_rate_limit::{KeyAdmission, KeyLimitPolicy};
    ///
    /// let bucket = TokenBucket::new(5, 10).with_max_keys(2, KeyLimitPolicy::Refuse);
    ///
    /// assert!(bucket.check("a").permitted);
    /// assert!(bucket.check("b").permitted);
    /// let (decision, admission) = bucket.check_with_admission("c", 1);
    /// assert!(!decision.permitted);
    /// assert_eq!(admission, KeyAdmission::Refused);
    /// assert_eq!(bucket.len(), 2);
    ///
    /// // Freeing a key makes room again.
    /// bucket.reset("a");
    /// assert!(bucket.check("c").permitted);
    /// ```
    pub fn with_max_keys(mut self, max_keys: usize, policy: KeyLimitPolicy) -> Self {
        self.core = self.core.with_max_keys(max_keys, policy);
        self
    }

    /// Returns the configured maximum burst capacity.
    #[inline]
    pub fn capacity(&self) -> u64 {
        self.core.params.capacity
    }

    /// Returns the configured per-token replenish interval, or `None` if rate is 0.
    #[inline]
    pub fn emission_interval(&self) -> Option<Duration> {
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

impl<K: RateLimitKey, C: Clock> fmt::Debug for TokenBucket<K, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenBucket")
            .field("capacity", &self.core.params.capacity)
            .field("refill_rate_per_second", &self.refill_rate_per_second)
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

impl<K: RateLimitKey, C: Clock> super::private::Sealed for TokenBucket<K, C> {}

impl<K: RateLimitKey, C: Clock> Algorithm for TokenBucket<K, C> {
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
    async fn test_token_bucket_basic() {
        let bucket = TokenBucket::new(10, 100);

        for _ in 0..10 {
            let decision = bucket.check("test-key");
            assert!(decision.permitted, "Request should be permitted");
        }

        let decision = bucket.check("test-key");
        assert!(!decision.permitted, "Request should be rate limited");
    }

    #[tokio::test]
    async fn test_token_bucket_refill() {
        let bucket = TokenBucket::new(5, 10);

        for _ in 0..5 {
            let _ = bucket.check("test-key");
        }

        let decision = bucket.check("test-key");
        assert!(!decision.permitted);

        tokio::time::sleep(Duration::from_millis(100)).await;

        let decision = bucket.check("test-key");
        assert!(
            decision.permitted,
            "Request should be permitted after refill"
        );
    }

    #[tokio::test]
    async fn test_token_bucket_multiple_keys() {
        let bucket = TokenBucket::new(2, 10);

        let _ = bucket.check("key1");
        let _ = bucket.check("key1");
        let decision = bucket.check("key1");
        assert!(!decision.permitted, "key1 should be rate limited");

        let decision = bucket.check("key2");
        assert!(decision.permitted, "key2 should be permitted");
    }

    #[tokio::test(start_paused = true)]
    async fn test_token_bucket_refill_deterministic() {
        let bucket = TokenBucket::new(10, 100);

        for i in 0..10 {
            let decision = bucket.check("test-key");
            assert!(decision.permitted, "Request {} should be permitted", i + 1);
        }

        let decision = bucket.check("test-key");
        assert!(!decision.permitted, "Request should be rate limited");
        assert_eq!(decision.remaining, Some(0));

        tokio::time::advance(Duration::from_millis(100)).await;

        for i in 0..10 {
            let decision = bucket.check("test-key");
            assert!(
                decision.permitted,
                "Request {} should be permitted after refill",
                i + 1
            );
        }

        let decision = bucket.check("test-key");
        assert!(!decision.permitted, "Request should be rate limited again");
    }

    #[tokio::test(start_paused = true)]
    async fn test_token_bucket_partial_refill() {
        let bucket = TokenBucket::new(100, 100);

        for _ in 0..50 {
            let _ = bucket.check("test-key");
        }

        tokio::time::advance(Duration::from_millis(200)).await;

        for i in 0..20 {
            let decision = bucket.check("test-key");
            assert!(decision.permitted, "Request {} should be permitted", i + 1);
        }

        let decision = bucket.check("test-key");
        assert!(decision.permitted, "Should still have tokens");
        assert_eq!(decision.remaining, Some(49));
    }

    #[tokio::test(start_paused = true)]
    async fn test_token_bucket_capacity_cap() {
        let bucket = TokenBucket::new(50, 100);

        tokio::time::advance(Duration::from_secs(1)).await;

        for i in 0..50 {
            let decision = bucket.check("test-key");
            assert!(decision.permitted, "Request {} should be permitted", i + 1);
        }

        let decision = bucket.check("test-key");
        assert!(!decision.permitted, "Should be rate limited at capacity");
    }

    #[tokio::test(start_paused = true)]
    async fn test_contended_refill_exact_gcra() {
        use std::sync::Arc;
        let bucket = Arc::new(TokenBucket::new(100, 1_000));
        for _ in 0..100 {
            assert!(bucket.check("hot").permitted);
        }
        tokio::time::advance(Duration::from_millis(50)).await;
        // 50ms at 1000/s is EXACTLY 50 tokens — single-word TAT CAS admits
        // neither more nor fewer than 50 under contention.
        let mut handles = Vec::new();
        for _ in 0..8 {
            let bucket = bucket.clone();
            handles.push(tokio::spawn(async move {
                let mut n = 0u64;
                for _ in 0..20 {
                    if bucket.check("hot").permitted {
                        n += 1;
                    }
                }
                n
            }));
        }
        let mut total = 0u64;
        for h in handles {
            total += h.await.unwrap();
        }
        assert_eq!(
            total, 50,
            "single-atomic GCRA must admit exactly 50 tokens under contention, got {total}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_retry_after_accurate() {
        let bucket = TokenBucket::new(1, 10);

        let decision = bucket.check("test-key");
        assert!(decision.permitted);

        let decision = bucket.check("test-key");
        assert!(!decision.permitted);
        assert_eq!(decision.remaining, Some(0));
        assert_eq!(decision.retry_after, Some(Duration::from_millis(100)));
    }

    #[tokio::test]
    async fn test_cost_exceeds_capacity_returns_none_retry_after() {
        let bucket = TokenBucket::new(10, 100);
        let decision = bucket.check_with_cost("test-key", 11);
        assert!(!decision.permitted);
        assert_eq!(decision.retry_after, None);
        assert_eq!(decision.remaining, Some(10));
        // Untouched bucket must not even have been inserted on unfulfillable cost.
        assert_eq!(bucket.len(), 0);
    }

    #[tokio::test]
    async fn test_overflow_protection() {
        use crate::algorithm::internal::{MAX_TAT_BURST, MAX_TAT_RATE_PER_SEC};
        let bucket = TokenBucket::new(u64::MAX, u64::MAX);

        assert_eq!(bucket.capacity(), MAX_TAT_BURST);
        assert_eq!(bucket.refill_rate_per_second, MAX_TAT_RATE_PER_SEC);

        let decision = bucket.check("test-key");
        assert!(decision.permitted, "Should work with clamped values");
    }

    #[tokio::test]
    async fn test_saturating_arithmetic() {
        use crate::algorithm::internal::{MAX_TAT_BURST, MAX_TAT_RATE_PER_SEC};
        let bucket = TokenBucket::new(MAX_TAT_BURST, MAX_TAT_RATE_PER_SEC);

        for _ in 0..100 {
            let _ = bucket.check("test-key");
        }

        let _decision = bucket.check("test-key");
    }

    #[tokio::test(start_paused = true)]
    async fn test_ttl_eviction() {
        let bucket = TokenBucket::with_ttl(10, 100, Duration::from_secs(1));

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

    #[tokio::test(start_paused = true)]
    async fn test_ttl_does_not_reset_exhausted_quota() {
        // 10 burst, 1 token/sec (takes 10s to recover), 1s idle TTL.
        let bucket = TokenBucket::with_ttl(10, 1, Duration::from_secs(1));

        for _ in 0..10 {
            assert!(bucket.check("attacker").permitted);
        }
        assert!(!bucket.check("attacker").permitted);

        // Advance 2 seconds: idle_ttl (1s) has expired, ONLY 2 tokens have refilled (8 still missing).
        tokio::time::advance(Duration::from_secs(2)).await;

        // Deterministic full cleanup must NOT evict "attacker" while still in debt!
        assert_eq!(bucket.cleanup(), 0);
        assert_eq!(bucket.len(), 1);

        // Attacker should only get 2 refilled tokens, NOT a fresh burst of 10!
        assert!(bucket.check("attacker").permitted);
        assert!(bucket.check("attacker").permitted);
        assert!(!bucket.check("attacker").permitted);

        // Once full recovery (10s) + TTL (1s) elapses, cleanup evicts cleanly.
        tokio::time::advance(Duration::from_secs(11)).await;
        assert_eq!(bucket.cleanup(), 1);
        assert_eq!(bucket.len(), 0);
    }

    #[tokio::test]
    async fn test_no_ttl_keeps_keys() {
        let bucket = TokenBucket::new(10, 100);

        for i in 0..10 {
            let _ = bucket.check(&format!("key{}", i));
        }

        assert_eq!(bucket.len(), 10);
    }
}
