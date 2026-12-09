//! Rate limiting algorithms and key traits.

mod leaky_bucket;
mod probabilistic_token_bucket;
mod token_bucket;

pub(crate) mod internal;

pub use leaky_bucket::LeakyBucket;
pub use probabilistic_token_bucket::ProbabilisticTokenBucket;
pub use token_bucket::TokenBucket;

use crate::limiter::RateLimitDecision;
use std::borrow::Borrow;
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

/// Private module for the sealed trait pattern.
///
/// This prevents external implementations of the [`Algorithm`] trait while
/// maintaining flexibility for internal algorithm implementations.
mod private {
    pub trait Sealed {}
}

/// Marker trait for types that can be used as per-client rate limit keys.
///
/// Automatically implemented for any type that satisfies
/// `Clone + Ord + Hash + Debug + Send + Sync + 'static` (for example `String`,
/// [`std::net::IpAddr`], [`std::net::SocketAddr`], `u64`, `Arc<str>`, or custom
/// composite key structs and tuples).
pub trait RateLimitKey: Clone + Ord + Hash + fmt::Debug + Send + Sync + 'static {}

impl<T> RateLimitKey for T where T: Clone + Ord + Hash + fmt::Debug + Send + Sync + 'static {}

/// Converts a borrowed lookup key into an owned map key on first sight (cache miss).
///
/// This allows zero-allocation lookups on existing keys (such as `&str` against
/// a `String`-keyed limiter) while only allocating an owned key when inserting a
/// brand-new entry.
pub trait ToKey<K> {
    /// Produces an owned key `K` from `self`.
    fn to_key(&self) -> K;
}

impl<K: Clone> ToKey<K> for K {
    #[inline]
    fn to_key(&self) -> K {
        self.clone()
    }
}

impl ToKey<String> for str {
    #[inline]
    fn to_key(&self) -> String {
        self.to_owned()
    }
}

impl ToKey<Arc<str>> for str {
    #[inline]
    fn to_key(&self) -> Arc<str> {
        Arc::from(self)
    }
}

impl ToKey<Box<str>> for str {
    #[inline]
    fn to_key(&self) -> Box<str> {
        Box::from(self)
    }
}

impl<T: Clone> ToKey<Vec<T>> for [T] {
    #[inline]
    fn to_key(&self) -> Vec<T> {
        self.to_vec()
    }
}

/// What a limiter with a key cap does with a key it has no room to track.
///
/// The cap is set with
/// [`RateLimiterBuilder::max_keys`](crate::RateLimiterBuilder::max_keys),
/// [`TokenBucket::with_max_keys`] or [`LeakyBucket::with_max_keys`]. Keys that
/// already have a bucket are never affected by it.
///
/// # Examples
///
/// ```
/// use tokio_rate_limit::{KeyAdmission, KeyLimitPolicy, RateLimiter};
///
/// let limiter = RateLimiter::builder()
///     .requests_per_second(10)
///     .burst(5)
///     .max_keys(1)
///     .key_limit_policy(KeyLimitPolicy::SharedOverflow)
///     .build()
///     .unwrap();
///
/// assert!(limiter.check("first").permitted);
/// // "second" and "third" do not fit: they share the one overflow bucket.
/// let (decision, admission) = limiter.check_with_admission("second", 1);
/// assert!(decision.permitted);
/// assert_eq!(admission, KeyAdmission::Overflow);
/// assert_eq!(limiter.check("third").remaining, Some(3));
/// assert_eq!(limiter.len(), 1);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum KeyLimitPolicy {
    /// Refuse the key: the check is denied, nothing is consumed, and
    /// [`KeyAdmission::Refused`] is reported. This is the default.
    #[default]
    Refuse,
    /// Serve every key that has no bucket of its own from one shared overflow
    /// bucket with the same capacity and rate as a per-key bucket.
    SharedOverflow,
}

/// Which bucket answered a check on a limiter that may have a key cap.
///
/// Returned by
/// [`RateLimiter::check_with_admission`](crate::RateLimiter::check_with_admission).
/// A limiter without a cap always reports [`Tracked`](Self::Tracked).
///
/// # Examples
///
/// ```
/// use tokio_rate_limit::{KeyAdmission, RateLimiter};
///
/// let limiter = RateLimiter::builder()
///     .requests_per_second(10)
///     .burst(5)
///     .max_keys(1)
///     .build()
///     .unwrap();
///
/// let (_, first) = limiter.check_with_admission("a", 1);
/// assert_eq!(first, KeyAdmission::Tracked);
///
/// let (decision, second) = limiter.check_with_admission("b", 1);
/// assert_eq!(second, KeyAdmission::Refused);
/// assert!(!decision.permitted);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum KeyAdmission {
    /// The key's own bucket answered (it existed already or was just created).
    ///
    /// Also reported when `cost` is `0` or exceeds the capacity: such a check
    /// is denied before any bucket is chosen.
    Tracked,
    /// The key cap was reached, so the shared overflow bucket answered
    /// ([`KeyLimitPolicy::SharedOverflow`]). Tokens taken here are returned
    /// with [`RateLimiter::refund_overflow`](crate::RateLimiter::refund_overflow).
    Overflow,
    /// The key cap was reached and the key was refused
    /// ([`KeyLimitPolicy::Refuse`]). The decision is a denial and nothing was
    /// consumed.
    Refused,
}

/// Trait for rate limiting algorithms.
///
/// Implementations of this trait define how rate limiting decisions are made.
/// The trait is synchronous: every in-tree algorithm is a lock-free atomic and
/// concurrent-hashmap operation. [`RateLimiter::acquire`](crate::RateLimiter::acquire)
/// provides the async wrapper that sleeps on `retry_after`.
///
/// # Sealed Trait
///
/// This trait is sealed and cannot be implemented outside of this crate.
///
/// # Available Algorithms
///
/// - [`TokenBucket`] — bursts up to capacity, refills at a constant rate (default)
/// - [`LeakyBucket`] — leaky-bucket-as-a-meter traffic policer, drains at a steady rate
/// - [`ProbabilisticTokenBucket`] — samples 1 in `sample_rate` requests; soft limiting
pub trait Algorithm: fmt::Debug + Send + Sync + private::Sealed {
    /// Owned key type stored in per-key state maps (defaults to `String` on concrete algorithms).
    type Key: RateLimitKey;

    /// Checks if a single-token (`cost = 1`) request for `key` should be permitted.
    #[inline]
    fn check<Q>(&self, key: &Q) -> RateLimitDecision
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + fmt::Debug + ToKey<Self::Key> + ?Sized,
    {
        self.check_with_cost(key, 1)
    }

    /// Checks if a request with the given `cost` should be permitted.
    ///
    /// - `cost == 0` is rejected without consuming quota (`retry_after: None`).
    /// - `cost > limit` (unfulfillable even by a full bucket) is rejected without
    ///   consuming quota and returns `retry_after: None`.
    fn check_with_cost<Q>(&self, key: &Q, cost: u64) -> RateLimitDecision
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + fmt::Debug + ToKey<Self::Key> + ?Sized;

    /// Like [`check_with_cost`](Self::check_with_cost), and also reports which
    /// bucket answered. Algorithms without a key cap always report
    /// [`KeyAdmission::Tracked`].
    #[inline]
    fn check_with_admission<Q>(&self, key: &Q, cost: u64) -> (RateLimitDecision, KeyAdmission)
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + fmt::Debug + ToKey<Self::Key> + ?Sized,
    {
        (self.check_with_cost(key, cost), KeyAdmission::Tracked)
    }

    /// Puts up to `tokens` tokens back into the bucket of `key` and returns how
    /// many it accepted.
    ///
    /// The bucket is never raised above its capacity, and a key that is not
    /// tracked (never seen, evicted or reset: all equivalent to a full bucket)
    /// is left untracked and accepts `0`. See
    /// [`RateLimiter::refund`](crate::RateLimiter::refund) for the exact
    /// semantics.
    fn refund<Q>(&self, key: &Q, tokens: u64) -> u64
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + ?Sized;

    /// Puts up to `tokens` tokens back into the shared overflow bucket and
    /// returns how many it accepted (`0` when the algorithm has none).
    #[inline]
    fn refund_overflow(&self, tokens: u64) -> u64 {
        let _ = tokens;
        0
    }

    /// Inspects the current rate limit state for `key` without consuming tokens
    /// or allocating an entry if `key` is not currently tracked.
    fn peek<Q>(&self, key: &Q) -> RateLimitDecision
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + ?Sized;

    /// Removes the tracked state for `key`, restoring it to full quota.
    ///
    /// Returns `true` if an entry existed and was removed.
    fn reset<Q>(&self, key: &Q) -> bool
    where
        Self::Key: Borrow<Q>,
        Q: Hash + Ord + ?Sized;

    /// Clears all tracked keys across all shards.
    fn clear(&self);

    /// Returns the approximate total number of keys currently tracked across all shards.
    fn len(&self) -> usize;

    /// Returns `true` if no keys are currently tracked.
    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Immediately sweeps all shards for expired idle entries (when an `idle_ttl` is set)
    /// and returns the number of evicted keys.
    fn cleanup(&self) -> usize;
}
