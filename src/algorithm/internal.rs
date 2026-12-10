//! Shared internals for in-tree algorithms and middleware.
//!
//! Includes GCRA Theoretical Arrival Time (TAT) state, 256-shard concurrent map
//! with per-instance seeded `ahash` routing and bounded round-robin TTL eviction,
//! integer refill helpers, HTTP delay rounding, and stack IP formatting.

use crate::algorithm::{KeyAdmission, KeyLimitPolicy, RateLimitKey, ToKey};
use crate::clock::Clock;
use crate::limiter::RateLimitDecision;
use ahash::RandomState as AHashRandomState;
use flurry::HashMap as FlurryHashMap;
use std::borrow::Borrow;
use std::collections::hash_map::RandomState as StdRandomState;
#[cfg(any(feature = "middleware", feature = "tonic-support"))]
use std::fmt;
use std::hash::{BuildHasher, Hash};
#[cfg(any(feature = "middleware", feature = "tonic-support"))]
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Sub-token scale used by [`ProbabilisticTokenBucket`](super::ProbabilisticTokenBucket).
pub(crate) const SCALE: u64 = 1000;

/// Nanoseconds in one second.
pub(crate) const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Number of shards per concurrent map (power of 2; top 8 bits of 64-bit hash).
pub(crate) const NUM_SHARDS: usize = 256;

/// Number of shards swept per incremental background cleanup pass.
const CLEANUP_BATCH_SHARDS: usize = 16;

/// Maximum burst capacity for GCRA TAT buckets (`u64::MAX / 2`).
pub(crate) const MAX_TAT_BURST: u64 = u64::MAX / 2;

/// Maximum rate per second for GCRA TAT buckets (1 token per nanosecond = 1B req/s).
pub(crate) const MAX_TAT_RATE_PER_SEC: u64 = 1_000_000_000;

thread_local! {
    static RNG_STATE: std::cell::Cell<u64> = std::cell::Cell::new(rng_seed());
}

fn rng_seed() -> u64 {
    let stack_probe = 0u8;
    let mut seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9e37_79b9_7f4a_7c15)
        ^ (std::ptr::addr_of!(stack_probe) as u64).rotate_left(32);
    seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
    seed = (seed ^ (seed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    seed = (seed ^ (seed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    seed ^ (seed >> 31)
}

/// Fast thread-local xorshift64.
#[inline]
pub(crate) fn fast_random() -> u64 {
    RNG_STATE.with(|state| {
        let mut x = state.get();
        if x == 0 {
            x = 1;
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        state.set(x);
        x
    })
}

/// Saturating conversion from `Duration` to `u64` nanoseconds (never wraps `u128` via `as u64`).
#[inline]
pub(crate) fn duration_to_nanos_sat(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Build a `RandomState`-seeded `ahash::RandomState` for shard routing.
///
/// The four seeds come from two `std::collections::hash_map::RandomState`
/// values, which the standard library keys from the operating system's random
/// source once per process and perturbs per instance. `with_seeds` uses only
/// those run-time seeds, so which shard a key lands in is unpredictable per
/// process and per limiter and does not depend on `ahash`'s compile-time
/// constants.
fn seeded_ahash() -> AHashRandomState {
    let s0 = StdRandomState::new();
    let s1 = StdRandomState::new();
    AHashRandomState::with_seeds(
        s0.hash_one(0u64),
        s0.hash_one(1u64),
        s1.hash_one(2u64),
        s1.hash_one(3u64),
    )
}

/// One shard: a `flurry` map with `flurry`'s default hasher.
///
/// Only the routing above is seeded by this crate. Inside a shard `flurry`
/// 0.5 hashes with its own `ahash` state, whose keys are fixed when `ahash` is
/// compiled and varied per map instance; a bin that grows long becomes a tree,
/// so lookups in one shard stay logarithmic whatever the keys.
type Shard<K, V> = FlurryHashMap<K, Arc<V>>;

/// Sentinel for "no key cap".
const UNCAPPED: usize = usize::MAX;

/// 256-shard concurrent map backed by `flurry::HashMap` with OS-seeded `ahash`
/// shard routing and in-shard hashing, non-blocking round-robin TTL eviction,
/// and an optional hard cap on the number of keys.
pub(crate) struct ShardedMap<K, V> {
    shards: Box<[Shard<K, V>; NUM_SHARDS]>,
    hasher: AHashRandomState,
    cleanup_cursor: AtomicUsize,
    cleanup_lock: AtomicBool,
    /// Maximum number of keys, or [`UNCAPPED`].
    max_keys: usize,
    /// Slots reserved by inserts (only maintained when capped). A slot is
    /// reserved before its entry is inserted and released after the entry is
    /// removed, so `entries <= reserved <= max_keys` holds at every instant.
    reserved: AtomicUsize,
    /// Earliest time (clock nanos) of the next at-cap forced sweep.
    next_forced_sweep_nanos: AtomicU64,
}

impl<K: RateLimitKey, V: Send + Sync + 'static> ShardedMap<K, V> {
    pub(crate) fn new() -> Self {
        Self::with_max_keys(UNCAPPED)
    }

    /// Creates a map that never holds more than `max_keys` keys
    /// (`usize::MAX` means uncapped).
    pub(crate) fn with_max_keys(max_keys: usize) -> Self {
        let router = seeded_ahash();
        let shards: Vec<Shard<K, V>> = (0..NUM_SHARDS).map(|_| FlurryHashMap::new()).collect();
        let shards: Box<[Shard<K, V>; NUM_SHARDS]> = shards
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exact NUM_SHARDS elements"));

        Self {
            shards,
            hasher: router,
            cleanup_cursor: AtomicUsize::new(0),
            cleanup_lock: AtomicBool::new(false),
            max_keys,
            reserved: AtomicUsize::new(0),
            next_forced_sweep_nanos: AtomicU64::new(0),
        }
    }

    /// The configured key cap, if any.
    #[inline]
    pub(crate) fn max_keys(&self) -> Option<usize> {
        if self.max_keys == UNCAPPED {
            None
        } else {
            Some(self.max_keys)
        }
    }

    #[inline]
    pub(crate) fn is_capped(&self) -> bool {
        self.max_keys != UNCAPPED
    }

    /// `true` when a capped map has no free slot left.
    #[inline]
    pub(crate) fn is_full(&self) -> bool {
        self.is_capped() && self.reserved.load(Ordering::Relaxed) >= self.max_keys
    }

    /// Reserve one slot, failing if the cap is reached.
    #[inline]
    fn try_reserve(&self) -> bool {
        let mut current = self.reserved.load(Ordering::Relaxed);
        loop {
            if current >= self.max_keys {
                return false;
            }
            match self.reserved.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
    }

    /// Release `n` slots after their entries were removed (or never inserted).
    #[inline]
    fn release(&self, n: usize) {
        if n != 0 && self.is_capped() {
            self.reserved.fetch_sub(n, Ordering::AcqRel);
        }
    }

    #[inline]
    pub(crate) fn shard_for<Q: Hash + ?Sized>(&self, key: &Q) -> &Shard<K, V> {
        let hash = self.hasher.hash_one(key);
        let idx = (hash >> 56) as usize;
        &self.shards[idx]
    }

    /// Look up `key` or insert a fresh state constructed with `init`, then run `f`
    /// while holding the shard epoch guard (zero `Arc` refcount traffic on hits).
    ///
    /// Ignores the key cap; capped maps use [`Self::with_or_insert_capped`].
    #[inline]
    pub(crate) fn with_or_insert<Q, Init, F, R>(&self, key: &Q, init: Init, f: F) -> R
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ToKey<K> + ?Sized,
        Init: FnOnce() -> V,
        F: FnOnce(&V) -> R,
    {
        let shard = self.shard_for(key);
        let guard = shard.guard();
        let state: &V = match shard.get(key, &guard) {
            Some(existing) => existing,
            None => {
                let new_state = Arc::new(init());
                match shard.try_insert(key.to_key(), new_state, &guard) {
                    Ok(inserted) => inserted,
                    Err(not_inserted) => not_inserted.current,
                }
            }
        };
        f(state)
    }

    /// Like [`Self::with_or_insert`], but a key that is not yet present is only
    /// inserted if a slot can be reserved under the cap. Returns `None`, without
    /// inserting or running `f`, when the cap is reached.
    #[inline]
    pub(crate) fn with_or_insert_capped<Q, Init, F, R>(
        &self,
        key: &Q,
        init: Init,
        f: F,
    ) -> Option<R>
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ToKey<K> + ?Sized,
        Init: FnOnce() -> V,
        F: FnOnce(&V) -> R,
    {
        let shard = self.shard_for(key);
        let guard = shard.guard();
        if let Some(existing) = shard.get(key, &guard) {
            return Some(f(existing));
        }
        if !self.try_reserve() {
            return None;
        }
        let outcome = shard.try_insert(key.to_key(), Arc::new(init()), &guard);
        match outcome {
            Ok(inserted) => Some(f(inserted)),
            Err(not_inserted) => {
                // Another thread inserted the same key first: give the slot back.
                self.release(1);
                Some(f(not_inserted.current))
            }
        }
    }

    /// Read-only lookup without inserting if absent.
    #[inline]
    pub(crate) fn with_existing<Q, F, R>(&self, key: &Q, f: F) -> Option<R>
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
        F: FnOnce(&V) -> R,
    {
        let shard = self.shard_for(key);
        let guard = shard.guard();
        shard.get(key, &guard).map(|v| f(v))
    }

    /// Remove a single key if present.
    pub(crate) fn remove<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        let shard = self.shard_for(key);
        let guard = shard.guard();
        let removed = shard.remove(key, &guard).is_some();
        if removed {
            self.release(1);
        }
        removed
    }

    /// Clear all shards.
    pub(crate) fn clear(&self) {
        if self.is_capped() {
            // Remove entry by entry so every freed slot is released exactly
            // once, even while other threads insert.
            let removed = self.cleanup_all(|_| true);
            debug_assert!(removed <= self.max_keys);
            return;
        }
        for shard in self.shards.iter() {
            let guard = shard.guard();
            shard.clear(&guard);
        }
    }

    /// Approximate total entry count across all shards.
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|s| s.len()).sum()
    }

    /// Amortized, non-blocking bounded shard sweep (~1 shard/call average, 16 shards
    /// on 1-in-16 calls, skipping immediately if another thread is already sweeping).
    #[inline]
    pub(crate) fn maybe_cleanup<P>(&self, sample_period_mask: u64, should_evict: P)
    where
        P: Fn(&V) -> bool,
    {
        if (fast_random() & sample_period_mask) != 0 {
            return;
        }
        self.sweep_batch(&should_evict);
    }

    /// Sweep the next [`CLEANUP_BATCH_SHARDS`] shards unless another thread is
    /// already sweeping. Returns the number of removed keys.
    fn sweep_batch<P>(&self, should_evict: &P) -> usize
    where
        P: Fn(&V) -> bool,
    {
        if self
            .cleanup_lock
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return 0;
        }
        let start = self
            .cleanup_cursor
            .fetch_add(CLEANUP_BATCH_SHARDS, Ordering::Relaxed);
        let mut removed = 0;
        for offset in 0..CLEANUP_BATCH_SHARDS {
            let idx = (start.wrapping_add(offset)) & (NUM_SHARDS - 1);
            removed += Self::sweep_shard(&self.shards[idx], should_evict);
        }
        self.cleanup_lock.store(false, Ordering::Release);
        self.release(removed);
        removed
    }

    /// At-cap reclaim: sweep one batch of shards for evictable entries, at most
    /// once per `min_interval_nanos` so that a flood of new keys cannot turn
    /// every refused insert into a sweep. Returns the number of removed keys.
    #[cold]
    pub(crate) fn forced_cleanup<P>(
        &self,
        now_nanos: u64,
        min_interval_nanos: u64,
        should_evict: P,
    ) -> usize
    where
        P: Fn(&V) -> bool,
    {
        let next = self.next_forced_sweep_nanos.load(Ordering::Relaxed);
        if now_nanos < next {
            return 0;
        }
        if self
            .next_forced_sweep_nanos
            .compare_exchange(
                next,
                now_nanos.saturating_add(min_interval_nanos.max(1)),
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return 0;
        }
        self.sweep_batch(&should_evict)
    }

    /// Deterministic sweep of all 256 shards, returning the number of removed keys.
    pub(crate) fn cleanup_all<P>(&self, should_evict: P) -> usize
    where
        P: Fn(&V) -> bool,
    {
        let mut removed = 0;
        for shard in self.shards.iter() {
            removed += Self::sweep_shard(shard, &should_evict);
        }
        self.release(removed);
        removed
    }

    fn sweep_shard<P>(shard: &Shard<K, V>, should_evict: &P) -> usize
    where
        P: Fn(&V) -> bool,
    {
        if shard.is_empty() {
            return 0;
        }
        let guard = shard.guard();
        let keys_to_remove: Vec<K> = shard
            .iter(&guard)
            .filter_map(|(key, state)| {
                if should_evict(state) {
                    Some(key.clone())
                } else {
                    None
                }
            })
            .collect();

        let mut removed = 0;
        for key in keys_to_remove {
            if shard.remove(&key, &guard).is_some() {
                removed += 1;
            }
        }
        removed
    }
}

/// Parameters for a GCRA Theoretical Arrival Time (TAT) bucket.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TatParams {
    /// Maximum burst / bucket capacity in whole tokens.
    pub(crate) capacity: u64,
    /// Nanoseconds required to replenish/leak 1 token (`0` means quota never replenishes).
    pub(crate) emission_interval_nanos: u64,
    /// Total burst window in nanoseconds (`capacity * emission_interval_nanos`).
    pub(crate) tau_nanos: u128,
}

impl TatParams {
    pub(crate) fn from_rate_per_sec(capacity: u64, rate_per_second: u64) -> (Self, u64, u64) {
        let safe_capacity = capacity.min(MAX_TAT_BURST);
        let safe_rate = rate_per_second.min(MAX_TAT_RATE_PER_SEC);
        let emission_interval_nanos = if safe_rate == 0 {
            0
        } else {
            ((NANOS_PER_SEC + u128::from(safe_rate) / 2) / u128::from(safe_rate)).max(1) as u64
        };
        let tau_nanos = u128::from(safe_capacity) * u128::from(emission_interval_nanos);
        (
            Self {
                capacity: safe_capacity,
                emission_interval_nanos,
                tau_nanos,
            },
            safe_capacity,
            safe_rate,
        )
    }

    pub(crate) fn from_emission_interval(capacity: u64, replenish_interval: Duration) -> Self {
        let safe_capacity = capacity.min(MAX_TAT_BURST);
        let emission_interval_nanos = duration_to_nanos_sat(replenish_interval).max(1);
        let tau_nanos = u128::from(safe_capacity) * u128::from(emission_interval_nanos);
        Self {
            capacity: safe_capacity,
            emission_interval_nanos,
            tau_nanos,
        }
    }

    /// Decision for an untouched bucket (not yet present in the map).
    #[inline]
    pub(crate) fn untouched_decision(&self) -> RateLimitDecision {
        let permitted = self.capacity >= 1;
        RateLimitDecision {
            permitted,
            retry_after: None,
            remaining: Some(self.capacity),
            limit: self.capacity,
            reset: if self.emission_interval_nanos == 0 {
                None
            } else {
                Some(Duration::ZERO)
            },
        }
    }

    /// Decision for a new key that a capped limiter refused to track.
    /// Nothing is consumed; `retry_after` is `None` because room for the key
    /// does not free up on a schedule the limiter can state.
    #[inline]
    pub(crate) fn refused_decision(&self) -> RateLimitDecision {
        RateLimitDecision {
            permitted: false,
            retry_after: None,
            remaining: Some(0),
            limit: self.capacity,
            reset: None,
        }
    }

    /// Decision when `cost > capacity` (unfulfillable request).
    #[inline]
    pub(crate) fn unfulfillable_decision(
        &self,
        existing_tat: Option<u64>,
        now_nanos: u64,
    ) -> RateLimitDecision {
        if self.emission_interval_nanos == 0 {
            let consumed = existing_tat.unwrap_or(0);
            return RateLimitDecision {
                permitted: false,
                retry_after: None,
                remaining: Some(self.capacity.saturating_sub(consumed)),
                limit: self.capacity,
                reset: None,
            };
        }

        let current_tat = existing_tat.unwrap_or(0);
        let allow_at_most = u128::from(now_nanos) + self.tau_nanos;
        let t = u128::from(self.emission_interval_nanos);
        let remaining = ((allow_at_most.saturating_sub(u128::from(current_tat))) / t)
            .min(u128::from(self.capacity)) as u64;
        let reset = Some(Duration::from_nanos(current_tat.saturating_sub(now_nanos)));

        RateLimitDecision {
            permitted: false,
            retry_after: None,
            remaining: Some(remaining),
            limit: self.capacity,
            reset,
        }
    }
}

/// Single-atomic GCRA Theoretical Arrival Time (TAT) per-key state.
///
/// Replaces separate `tokens` + `last_refill_nanos` atomics with a single
/// `tat_nanos: AtomicU64`, eliminating refill/debit split races and cutting
/// per-request atomic RMW operations to a single CAS.
pub(crate) struct AtomicTatState {
    /// Theoretical Arrival Time in nanoseconds (or consumed count if `emission_interval == 0`).
    tat_nanos: AtomicU64,
    /// Last access timestamp in nanoseconds (written only when `idle_ttl` is configured).
    last_access_nanos: AtomicU64,
}

impl AtomicTatState {
    #[inline]
    pub(crate) fn new(now_nanos: u64) -> Self {
        Self {
            tat_nanos: AtomicU64::new(0),
            last_access_nanos: AtomicU64::new(now_nanos),
        }
    }

    #[inline]
    pub(crate) fn raw_tat(&self) -> u64 {
        self.tat_nanos.load(Ordering::Relaxed)
    }

    /// Returns `true` only when the key has been idle for at least `ttl_nanos`
    /// AND its quota has completely recovered (`now_nanos >= tat_nanos`),
    /// preventing premature eviction from resetting an exhausted client's limit.
    #[inline]
    pub(crate) fn is_evictable(
        &self,
        now_nanos: u64,
        ttl_nanos: u64,
        emission_interval_nanos: u64,
    ) -> bool {
        let last_access = self.last_access_nanos.load(Ordering::Relaxed);
        if now_nanos.saturating_sub(last_access) < ttl_nanos {
            return false;
        }
        if emission_interval_nanos == 0 {
            return self.tat_nanos.load(Ordering::Relaxed) == 0;
        }
        now_nanos >= self.tat_nanos.load(Ordering::Relaxed)
    }

    /// Read-only inspection of current state without consuming tokens or updating `last_access`.
    pub(crate) fn peek(&self, params: &TatParams, now_nanos: u64) -> RateLimitDecision {
        if params.emission_interval_nanos == 0 {
            let consumed = self.tat_nanos.load(Ordering::Relaxed);
            let remaining = params.capacity.saturating_sub(consumed);
            return RateLimitDecision {
                permitted: remaining >= 1,
                retry_after: None,
                remaining: Some(remaining),
                limit: params.capacity,
                reset: None,
            };
        }

        let current_tat = self.tat_nanos.load(Ordering::Relaxed);
        let t = u128::from(params.emission_interval_nanos);
        let allow_at_most = u128::from(now_nanos) + params.tau_nanos;
        let remaining = ((allow_at_most.saturating_sub(u128::from(current_tat))) / t)
            .min(u128::from(params.capacity)) as u64;
        let base = u128::from(current_tat.max(now_nanos));
        let next_tat = base + t;
        let permitted = params.capacity >= 1 && next_tat <= allow_at_most;
        let retry_after = if permitted || params.capacity == 0 {
            None
        } else {
            let wait_nanos = (next_tat - allow_at_most).min(u128::from(u64::MAX)) as u64;
            Some(Duration::from_nanos(wait_nanos.max(1)))
        };
        let reset = Some(Duration::from_nanos(current_tat.saturating_sub(now_nanos)));

        RateLimitDecision {
            permitted,
            retry_after,
            remaining: Some(remaining),
            limit: params.capacity,
            reset,
        }
    }

    /// Attempt to consume `cost` tokens (caller guarantees `1 <= cost <= params.capacity`).
    #[inline]
    pub(crate) fn try_consume(
        &self,
        params: &TatParams,
        now_nanos: u64,
        cost: u64,
        track_access: bool,
    ) -> RateLimitDecision {
        if track_access {
            self.last_access_nanos.store(now_nanos, Ordering::Relaxed);
        }

        if params.emission_interval_nanos == 0 {
            loop {
                let consumed = self.tat_nanos.load(Ordering::Relaxed);
                let next = consumed.saturating_add(cost);
                if next > params.capacity {
                    return RateLimitDecision {
                        permitted: false,
                        retry_after: None,
                        remaining: Some(params.capacity.saturating_sub(consumed)),
                        limit: params.capacity,
                        reset: None,
                    };
                }
                if self
                    .tat_nanos
                    .compare_exchange_weak(consumed, next, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    return RateLimitDecision {
                        permitted: true,
                        retry_after: None,
                        remaining: Some(params.capacity - next),
                        limit: params.capacity,
                        reset: None,
                    };
                }
            }
        }

        let t = u128::from(params.emission_interval_nanos);
        let increment = u128::from(cost) * t;
        let allow_at_most = u128::from(now_nanos) + params.tau_nanos;

        loop {
            let current_tat = self.tat_nanos.load(Ordering::Relaxed);
            let base = u128::from(current_tat.max(now_nanos));
            let new_tat = base + increment;

            if new_tat > allow_at_most {
                let wait_nanos = (new_tat - allow_at_most).min(u128::from(u64::MAX)) as u64;
                let remaining = ((allow_at_most.saturating_sub(u128::from(current_tat))) / t)
                    .min(u128::from(params.capacity)) as u64;
                let reset = Some(Duration::from_nanos(current_tat.saturating_sub(now_nanos)));

                return RateLimitDecision {
                    permitted: false,
                    retry_after: Some(Duration::from_nanos(wait_nanos.max(1))),
                    remaining: Some(remaining),
                    limit: params.capacity,
                    reset,
                };
            }

            let new_tat_u64 = new_tat.min(u128::from(u64::MAX)) as u64;
            if self
                .tat_nanos
                .compare_exchange_weak(
                    current_tat,
                    new_tat_u64,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                let remaining =
                    ((allow_at_most - new_tat) / t).min(u128::from(params.capacity)) as u64;
                let reset = Some(Duration::from_nanos(new_tat_u64.saturating_sub(now_nanos)));

                return RateLimitDecision {
                    permitted: true,
                    retry_after: None,
                    remaining: Some(remaining),
                    limit: params.capacity,
                    reset,
                };
            }
        }
    }

    /// Put up to `tokens` tokens back, never raising the bucket above capacity.
    ///
    /// With a replenishing bucket the Theoretical Arrival Time moves earlier by
    /// `tokens * emission_interval`, but never earlier than `now_nanos` (a TAT
    /// at or before `now` already means "full"). Returns the number of tokens
    /// accepted, counting a token that only partly fitted as accepted, so
    /// `tokens - accepted` never overstates what was left over.
    pub(crate) fn refund(&self, params: &TatParams, now_nanos: u64, tokens: u64) -> u64 {
        if tokens == 0 {
            return 0;
        }

        if params.emission_interval_nanos == 0 {
            loop {
                let consumed = self.tat_nanos.load(Ordering::Relaxed);
                let accepted = tokens.min(consumed);
                if accepted == 0 {
                    return 0;
                }
                if self
                    .tat_nanos
                    .compare_exchange_weak(
                        consumed,
                        consumed - accepted,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    return accepted;
                }
            }
        }

        let t = u128::from(params.emission_interval_nanos);
        let wanted = u128::from(tokens) * t;
        loop {
            let current_tat = self.tat_nanos.load(Ordering::Relaxed);
            if current_tat <= now_nanos {
                return 0;
            }
            let debt = u128::from(current_tat - now_nanos);
            let applied = wanted.min(debt);
            // `applied <= debt <= u64::MAX`, so the cast is lossless.
            let new_tat = current_tat - applied as u64;
            if self
                .tat_nanos
                .compare_exchange_weak(current_tat, new_tat, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                // `applied <= tokens * t`, so the quotient is at most `tokens`.
                return applied.div_ceil(t) as u64;
            }
        }
    }

    /// Claim the whole tokens of refill that a full bucket could not hold.
    ///
    /// A replenishing bucket whose TAT lies before `now_nanos` has been full
    /// for `now - TAT`; that idle time is refill it had no room for. This moves
    /// the TAT forward by a whole number of emission intervals (the bucket
    /// stays full) and returns that number, so each nanosecond of overflow is
    /// claimed at most once. Buckets that never replenish return `0`.
    pub(crate) fn drain_overflow(&self, params: &TatParams, now_nanos: u64) -> u64 {
        let t = params.emission_interval_nanos;
        if t == 0 {
            return 0;
        }
        loop {
            let current_tat = self.tat_nanos.load(Ordering::Relaxed);
            if current_tat >= now_nanos {
                return 0;
            }
            let tokens = (now_nanos - current_tat) / t;
            if tokens == 0 {
                return 0;
            }
            // `tokens * t <= now - current_tat`, so this cannot overflow.
            let new_tat = current_tat + tokens * t;
            if self
                .tat_nanos
                .compare_exchange_weak(current_tat, new_tat, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return tokens;
            }
        }
    }

    /// Time from `now_nanos` until `tokens` tokens can be taken at once.
    ///
    /// `Some(Duration::ZERO)` if they are available now, `None` if they never
    /// will be (`tokens > capacity`, or a bucket that never replenishes and
    /// holds fewer).
    pub(crate) fn time_until(
        &self,
        params: &TatParams,
        now_nanos: u64,
        tokens: u64,
    ) -> Option<Duration> {
        if tokens == 0 {
            return Some(Duration::ZERO);
        }
        if tokens > params.capacity {
            return None;
        }
        if params.emission_interval_nanos == 0 {
            let consumed = self.tat_nanos.load(Ordering::Relaxed);
            return (params.capacity.saturating_sub(consumed) >= tokens).then_some(Duration::ZERO);
        }
        let t = u128::from(params.emission_interval_nanos);
        let current_tat = u128::from(self.tat_nanos.load(Ordering::Relaxed));
        let ready_at = current_tat + u128::from(tokens) * t;
        let allow_at_most = u128::from(now_nanos) + params.tau_nanos;
        let wait = ready_at.saturating_sub(allow_at_most);
        Some(Duration::from_nanos(wait.min(u128::from(u64::MAX)) as u64))
    }

    /// Restore the bucket to full. With a replenishing bucket the TAT becomes
    /// `now_nanos`, which also discards any overflow accrued before `now`.
    pub(crate) fn reset(&self, params: &TatParams, now_nanos: u64) {
        let value = if params.emission_interval_nanos == 0 {
            0
        } else {
            now_nanos
        };
        self.tat_nanos.store(value, Ordering::Release);
    }
}

/// Mask for amortized round-robin shard cleanup (`1` in `16` checks sweeps `16` shards).
const CLEANUP_SAMPLE_MASK: u64 = 15;

/// At the key cap, forced sweeps run at most once per `idle_ttl / 256`. Each
/// sweeps 16 of the 256 shards, so the whole map is covered every `idle_ttl / 16`.
const FORCED_SWEEPS_PER_TTL: u64 = 256;

/// Predicate for idle eviction at `now`: idle for `ttl` and fully recovered.
#[inline]
fn evictable_at(emission: u64, now: u64, ttl: Duration) -> impl Fn(&AtomicTatState) -> bool {
    let ttl_nanos = duration_to_nanos_sat(ttl);
    move |state| state.is_evictable(now, ttl_nanos, emission)
}

/// Keyed GCRA state shared by [`TokenBucket`](super::TokenBucket) and
/// [`LeakyBucket`](super::LeakyBucket): the sharded map, the clock, idle
/// eviction, and the optional key cap with its shared overflow bucket.
pub(crate) struct TatCore<K, C> {
    pub(crate) params: TatParams,
    clock: C,
    pub(crate) idle_ttl: Option<Duration>,
    shards: ShardedMap<K, AtomicTatState>,
    policy: KeyLimitPolicy,
    /// Shared bucket for keys over the cap (used with `SharedOverflow` only).
    overflow: AtomicTatState,
}

impl<K: RateLimitKey, C: Clock> TatCore<K, C> {
    pub(crate) fn new(params: TatParams, clock: C) -> Self {
        Self {
            params,
            clock,
            idle_ttl: None,
            shards: ShardedMap::new(),
            policy: KeyLimitPolicy::default(),
            overflow: AtomicTatState::new(0),
        }
    }

    /// Swap the time source. Tracked state is timed against the old clock, so
    /// it is discarded.
    pub(crate) fn with_clock<C2: Clock>(self, clock: C2) -> TatCore<K, C2> {
        TatCore {
            params: self.params,
            clock,
            idle_ttl: self.idle_ttl,
            shards: ShardedMap::with_max_keys(self.shards.max_keys),
            policy: self.policy,
            overflow: AtomicTatState::new(0),
        }
    }

    /// Cap the number of tracked keys. Tracked state is discarded.
    pub(crate) fn with_max_keys(mut self, max_keys: usize, policy: KeyLimitPolicy) -> Self {
        // `usize::MAX` is the "uncapped" sentinel; a cap that large is the same thing.
        self.shards = ShardedMap::with_max_keys(max_keys);
        self.policy = policy;
        self.overflow = AtomicTatState::new(0);
        self
    }

    #[inline]
    pub(crate) fn max_keys(&self) -> Option<usize> {
        self.shards.max_keys()
    }

    #[inline]
    pub(crate) fn key_limit_policy(&self) -> KeyLimitPolicy {
        self.policy
    }

    #[inline]
    pub(crate) fn clock(&self) -> &C {
        &self.clock
    }

    #[inline]
    fn now_nanos(&self) -> u64 {
        duration_to_nanos_sat(self.clock.now())
    }

    /// Check `cost` tokens for `key` and report which bucket answered.
    #[inline]
    pub(crate) fn check<Q>(&self, key: &Q, cost: u64) -> (RateLimitDecision, KeyAdmission)
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ToKey<K> + ?Sized,
    {
        if cost == 0 {
            return (
                zero_cost_decision(self.params.capacity),
                KeyAdmission::Tracked,
            );
        }

        let now = self.now_nanos();

        if cost > self.params.capacity {
            let existing_tat = self.shards.with_existing(key, |state| state.raw_tat());
            return (
                self.params.unfulfillable_decision(existing_tat, now),
                KeyAdmission::Tracked,
            );
        }

        let track_access = if let Some(ttl) = self.idle_ttl {
            self.shards.maybe_cleanup(
                CLEANUP_SAMPLE_MASK,
                evictable_at(self.params.emission_interval_nanos, now, ttl),
            );
            true
        } else {
            false
        };

        if self.shards.is_capped() {
            return self.check_capped(key, cost, now, track_access);
        }

        let decision = self.shards.with_or_insert(
            key,
            || AtomicTatState::new(now),
            |state| state.try_consume(&self.params, now, cost, track_access),
        );
        (decision, KeyAdmission::Tracked)
    }

    fn check_capped<Q>(
        &self,
        key: &Q,
        cost: u64,
        now: u64,
        track_access: bool,
    ) -> (RateLimitDecision, KeyAdmission)
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ToKey<K> + ?Sized,
    {
        let consume =
            |state: &AtomicTatState| state.try_consume(&self.params, now, cost, track_access);

        if let Some(decision) =
            self.shards
                .with_or_insert_capped(key, || AtomicTatState::new(now), consume)
        {
            return (decision, KeyAdmission::Tracked);
        }

        // The cap is reached and `key` is new. Idle eviction may be able to make room.
        if let Some(ttl) = self.idle_ttl {
            let interval = duration_to_nanos_sat(ttl) / FORCED_SWEEPS_PER_TTL;
            let freed = self.shards.forced_cleanup(
                now,
                interval,
                evictable_at(self.params.emission_interval_nanos, now, ttl),
            );
            if freed > 0 {
                if let Some(decision) =
                    self.shards
                        .with_or_insert_capped(key, || AtomicTatState::new(now), consume)
                {
                    return (decision, KeyAdmission::Tracked);
                }
            }
        }

        match self.policy {
            KeyLimitPolicy::Refuse => (self.params.refused_decision(), KeyAdmission::Refused),
            KeyLimitPolicy::SharedOverflow => (
                self.overflow.try_consume(&self.params, now, cost, false),
                KeyAdmission::Overflow,
            ),
        }
    }

    pub(crate) fn peek<Q>(&self, key: &Q) -> RateLimitDecision
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        let now = self.now_nanos();
        if let Some(decision) = self
            .shards
            .with_existing(key, |state| state.peek(&self.params, now))
        {
            return decision;
        }
        if self.shards.is_full() {
            return match self.policy {
                KeyLimitPolicy::Refuse => self.params.refused_decision(),
                KeyLimitPolicy::SharedOverflow => self.overflow.peek(&self.params, now),
            };
        }
        self.params.untouched_decision()
    }

    pub(crate) fn refund<Q>(&self, key: &Q, tokens: u64) -> u64
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        if tokens == 0 {
            return 0;
        }
        let now = self.now_nanos();
        self.shards
            .with_existing(key, |state| state.refund(&self.params, now, tokens))
            .unwrap_or(0)
    }

    pub(crate) fn refund_overflow(&self, tokens: u64) -> u64 {
        if tokens == 0 || !self.shards.is_capped() || self.policy != KeyLimitPolicy::SharedOverflow
        {
            return 0;
        }
        self.overflow.refund(&self.params, self.now_nanos(), tokens)
    }

    pub(crate) fn reset<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Ord + ?Sized,
    {
        self.shards.remove(key)
    }

    pub(crate) fn clear(&self) {
        self.shards.clear();
        self.overflow.reset(&self.params, self.now_nanos());
    }

    pub(crate) fn len(&self) -> usize {
        self.shards.len()
    }

    pub(crate) fn cleanup(&self) -> usize {
        let Some(ttl) = self.idle_ttl else {
            return 0;
        };
        let now = self.now_nanos();
        self.shards
            .cleanup_all(evictable_at(self.params.emission_interval_nanos, now, ttl))
    }
}

/// Scaled tokens accrued over `elapsed_nanos` at `rate_scaled` per second.
#[inline]
pub(crate) fn refill_tokens(elapsed_nanos: u64, rate_scaled: u64) -> u64 {
    if elapsed_nanos == 0 || rate_scaled == 0 {
        return 0;
    }
    let added = (u128::from(elapsed_nanos) * u128::from(rate_scaled)) / NANOS_PER_SEC;
    added.min(u128::from(u64::MAX)) as u64
}

/// Inverse of [`refill_tokens`]: nanos that `added` scaled tokens account for.
#[inline]
pub(crate) fn nanos_for_tokens(added: u64, rate_scaled: u64) -> u64 {
    if added == 0 || rate_scaled == 0 {
        return 0;
    }
    let nanos = (u128::from(added) * NANOS_PER_SEC) / u128::from(rate_scaled);
    nanos.min(u128::from(u64::MAX)) as u64
}

/// Wait until `tokens_needed` accrue at `rate_per_second`. Fractional, 1ms floor.
pub(crate) fn wait_for_tokens(tokens_needed: u64, rate_per_second: u64) -> Duration {
    if rate_per_second == 0 {
        return Duration::from_secs(1);
    }
    let seconds = tokens_needed as f64 / rate_per_second as f64;
    Duration::from_secs_f64(seconds.max(0.001))
}

/// Time until `missing` tokens refill. `None` if the bucket never refills.
pub(crate) fn time_until_full(missing: u64, rate_per_second: u64) -> Option<Duration> {
    if rate_per_second == 0 {
        return None;
    }
    if missing == 0 {
        return Some(Duration::from_secs(0));
    }
    Some(wait_for_tokens(missing, rate_per_second))
}

/// RFC 9110 delay-seconds / IETF RateLimit-Reset: integer seconds.
///
/// Positive sub-second waits round up to 1 so clients never see `0` and retry
/// immediately. A true zero duration stays 0 (bucket already full).
#[cfg(any(feature = "middleware", feature = "tonic-support"))]
pub(crate) fn http_seconds_ceil(d: Duration) -> u64 {
    if d.is_zero() {
        0
    } else {
        d.as_secs_f64().ceil().max(1.0) as u64
    }
}

/// Build the standard decision for [`ProbabilisticTokenBucket`](super::ProbabilisticTokenBucket).
///
/// When `cost > limit`, `retry_after` is `None` because the request can never succeed.
pub(crate) fn token_decision(
    permitted: bool,
    remaining: u64,
    limit: u64,
    rate_per_second: u64,
    cost: u64,
) -> RateLimitDecision {
    let retry_after = if !permitted && cost <= limit && rate_per_second > 0 {
        Some(wait_for_tokens(
            cost.saturating_sub(remaining),
            rate_per_second,
        ))
    } else {
        None
    };
    RateLimitDecision {
        permitted,
        retry_after,
        remaining: Some(remaining),
        limit,
        reset: time_until_full(limit.saturating_sub(remaining), rate_per_second),
    }
}

/// Decision for `cost == 0` (documented as invalid). Does not consume.
#[inline]
pub(crate) fn zero_cost_decision(limit: u64) -> RateLimitDecision {
    RateLimitDecision {
        permitted: false,
        retry_after: None,
        remaining: None,
        limit,
        reset: None,
    }
}

/// Stack-allocated textual representation of an [`IpAddr`] (at most 45 ASCII bytes),
/// avoiding heap allocation in HTTP and gRPC IP key extractors.
#[cfg(any(feature = "middleware", feature = "tonic-support"))]
#[derive(Clone, Copy)]
pub struct StackIp {
    buf: [u8; 45],
    len: u8,
}

#[cfg(any(feature = "middleware", feature = "tonic-support"))]
impl StackIp {
    /// Formats `ip` onto the stack without allocating on the heap.
    #[inline]
    pub fn from_ip(ip: IpAddr) -> Self {
        struct StackWriter<'a> {
            buf: &'a mut [u8],
            pos: usize,
        }
        impl fmt::Write for StackWriter<'_> {
            #[inline]
            fn write_str(&mut self, s: &str) -> fmt::Result {
                let bytes = s.as_bytes();
                let end = self.pos + bytes.len();
                if end > self.buf.len() {
                    return Err(fmt::Error);
                }
                self.buf[self.pos..end].copy_from_slice(bytes);
                self.pos = end;
                Ok(())
            }
        }

        let mut buf = [0u8; 45];
        let mut writer = StackWriter {
            buf: &mut buf,
            pos: 0,
        };
        let _ = fmt::Write::write_fmt(&mut writer, format_args!("{ip}"));
        let len = writer.pos as u8;
        Self { buf, len }
    }

    /// Returns the formatted IP address as a `&str`.
    #[inline]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.buf[..usize::from(self.len)]).unwrap_or("")
    }
}

#[cfg(any(feature = "middleware", feature = "tonic-support"))]
impl fmt::Debug for StackIp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

#[cfg(any(feature = "middleware", feature = "tonic-support"))]
impl fmt::Display for StackIp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.as_str(), f)
    }
}

#[cfg(any(feature = "middleware", feature = "tonic-support"))]
impl PartialEq for StackIp {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

#[cfg(any(feature = "middleware", feature = "tonic-support"))]
impl Eq for StackIp {}

#[cfg(any(feature = "middleware", feature = "tonic-support"))]
impl Hash for StackIp {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Barrier;

    type Map = ShardedMap<u64, AtomicTatState>;

    fn insert(map: &Map, key: u64) -> bool {
        map.with_or_insert_capped(&key, || AtomicTatState::new(0), |_| ())
            .is_some()
    }

    fn shard_index(map: &Map, key: u64) -> usize {
        (map.hasher.hash_one(key) >> 56) as usize
    }

    #[test]
    fn routing_is_seeded_per_instance_at_run_time() {
        // Shard routing: the same key lands in a different shard from one
        // instance to the next, so the seed is not a build-time constant.
        let routes: HashSet<usize> = (0..64).map(|_| shard_index(&Map::new(), 12_345)).collect();
        assert!(
            routes.len() > 16,
            "64 instances routed one key to only {} distinct shards",
            routes.len()
        );

        // Every call to `seeded_ahash()` yields a different state.
        let states: HashSet<u64> = (0..64)
            .map(|_| seeded_ahash().hash_one(12_345u64))
            .collect();
        assert_eq!(states.len(), 64);

        // Printed so that two runs of this test can be compared by hand:
        // the values differ from process to process.
        println!(
            "route={} hash={:016x}",
            shard_index(&Map::new(), 12_345),
            seeded_ahash().hash_one(12_345u64)
        );
    }

    #[test]
    fn uncapped_map_does_not_count_slots() {
        let map = Map::new();
        assert!(!map.is_capped());
        assert_eq!(map.max_keys(), None);
        for key in 0..100u64 {
            map.with_or_insert(&key, || AtomicTatState::new(0), |_| ());
        }
        assert!(map.remove(&3));
        assert!(!map.is_full());
        assert_eq!(map.reserved.load(Ordering::Relaxed), 0);
        map.clear();
        assert_eq!(map.len(), 0);
    }

    #[test]
    fn reserved_slots_track_entries_exactly() {
        let map = Map::with_max_keys(10);
        assert_eq!(map.max_keys(), Some(10));
        for key in 0..25u64 {
            assert_eq!(insert(&map, key), key < 10);
        }
        assert!(map.is_full());
        assert_eq!(map.len(), 10);
        assert_eq!(map.reserved.load(Ordering::Relaxed), 10);

        // Existing keys are still served at the cap.
        assert!(insert(&map, 4));

        assert!(map.remove(&4));
        assert!(!map.remove(&4));
        assert_eq!(map.reserved.load(Ordering::Relaxed), 9);
        assert!(!map.is_full());

        assert_eq!(map.cleanup_all(|_| true), 9);
        assert_eq!(map.reserved.load(Ordering::Relaxed), 0);

        for key in 0..10u64 {
            assert!(insert(&map, key));
        }
        map.clear();
        assert_eq!(map.len(), 0);
        assert_eq!(map.reserved.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn forced_cleanup_is_throttled() {
        // 4096 keys spread over all 256 shards; everything is evictable.
        let map = Map::with_max_keys(4_096);
        for key in 0..4_096u64 {
            assert!(insert(&map, key));
        }

        // The first forced sweep at the cap covers 16 of 256 shards.
        let first = map.forced_cleanup(1_000, 100, |_| true);
        assert!(first > 0 && first < 4_096, "swept {first}");
        assert_eq!(map.len(), 4_096 - first);
        assert_eq!(map.reserved.load(Ordering::Relaxed), 4_096 - first);

        // Until the interval has passed, further calls do nothing at all.
        for now in [1_000, 1_001, 1_050, 1_099, 0] {
            assert_eq!(map.forced_cleanup(now, 100, |_| true), 0);
        }
        assert_eq!(map.len(), 4_096 - first);

        // 16 sweeps, one interval apart, cover every shard.
        let mut now = 1_000;
        for _ in 0..15 {
            now += 100;
            let _ = map.forced_cleanup(now, 100, |_| true);
        }
        assert_eq!(map.len(), 0);
        assert_eq!(map.reserved.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn slots_never_leak_under_concurrent_insert_remove_and_sweep() {
        const THREADS: u64 = 12;
        const MAX_KEYS: usize = 50;

        for _ in 0..5 {
            let map = Arc::new(Map::with_max_keys(MAX_KEYS));
            let barrier = Arc::new(Barrier::new(THREADS as usize));
            let handles: Vec<_> = (0..THREADS)
                .map(|thread| {
                    let (map, barrier) = (map.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        barrier.wait();
                        let mut state = thread + 1;
                        for i in 0..20_000u64 {
                            state = state
                                .wrapping_mul(6_364_136_223_846_793_005)
                                .wrapping_add(1_442_695_040_888_963_407);
                            let key = (state >> 33) % 120;
                            match i % 8 {
                                0..=4 => {
                                    let _ = insert(&map, key);
                                }
                                5 | 6 => {
                                    let _ = map.remove(&key);
                                }
                                _ => {
                                    let _ = map.forced_cleanup(i, 3, |_| true);
                                }
                            }
                            // The hard bound, at every step of every thread.
                            assert!(map.reserved.load(Ordering::Relaxed) <= MAX_KEYS);
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }

            // Quiescent: every reserved slot is an entry and vice versa.
            assert_eq!(map.reserved.load(Ordering::Relaxed), map.len());
            assert!(map.len() <= MAX_KEYS);
        }
    }

    #[test]
    fn refund_and_drain_arithmetic_at_the_edges() {
        let (params, _, _) = TatParams::from_rate_per_sec(10, 1_000_000_000);
        assert_eq!(params.emission_interval_nanos, 1);
        let state = AtomicTatState::new(0);

        // Refund on a full bucket, including at the end of time.
        for now in [0, 1, u64::MAX] {
            assert_eq!(state.refund(&params, now, u64::MAX), 0);
        }

        // TAT at the very top of the range: nothing wraps.
        let _ = state.try_consume(&params, u64::MAX - 5, 10, false);
        assert_eq!(state.raw_tat(), u64::MAX);
        assert_eq!(state.refund(&params, u64::MAX - 5, u64::MAX), 5);
        assert_eq!(state.raw_tat(), u64::MAX - 5);
        assert_eq!(state.drain_overflow(&params, u64::MAX), 5);
        assert_eq!(state.drain_overflow(&params, u64::MAX), 0);
        assert_eq!(
            state.time_until(&params, 0, 10),
            Some(Duration::from_nanos(u64::MAX))
        );

        // Largest interval and capacity: products are computed in 128 bits.
        let params = TatParams::from_emission_interval(u64::MAX, Duration::MAX);
        let state = AtomicTatState::new(0);
        assert_eq!(state.refund(&params, 0, u64::MAX), 0);
        assert_eq!(
            state.time_until(&params, 0, MAX_TAT_BURST),
            Some(Duration::ZERO)
        );
        assert_eq!(state.drain_overflow(&params, u64::MAX), 1);
        assert_eq!(state.raw_tat(), u64::MAX);
    }
}
