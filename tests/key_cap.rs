//! The key cap (`max_keys`): behaviour at the cap, the stated bound under
//! concurrent inserts, and how room is reclaimed.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket, TokenBucket};
use tokio_rate_limit::clock::ManualClock;
use tokio_rate_limit::{Error, KeyAdmission, KeyLimitPolicy, RateLimiter};

fn capped(max_keys: usize, policy: KeyLimitPolicy) -> (TokenBucket<u64, ManualClock>, ManualClock) {
    let clock = ManualClock::new();
    let bucket = TokenBucket::<u64>::new_with_key(5, 1)
        .with_clock(clock.clone())
        .with_max_keys(max_keys, policy);
    (bucket, clock)
}

#[test]
fn uncapped_by_default() {
    let limiter = RateLimiter::builder()
        .requests_per_second(10)
        .burst(5)
        .build_with_key::<u64>()
        .unwrap();
    assert_eq!(limiter.algorithm().max_keys(), None);
    assert_eq!(
        limiter.algorithm().key_limit_policy(),
        KeyLimitPolicy::Refuse
    );
    for key in 0..10_000u64 {
        let (decision, admission) = limiter.check_with_admission(&key, 1);
        assert!(decision.permitted);
        assert_eq!(admission, KeyAdmission::Tracked);
    }
    assert_eq!(limiter.len(), 10_000);
    assert_eq!(limiter.refund_overflow(1), 0, "no overflow bucket");
}

#[test]
fn builder_wires_the_cap_and_rejects_zero() {
    let limiter = RateLimiter::builder()
        .requests_per_second(10)
        .burst(5)
        .max_keys(3)
        .key_limit_policy(KeyLimitPolicy::SharedOverflow)
        .build()
        .unwrap();
    assert_eq!(limiter.algorithm().max_keys(), Some(3));
    assert_eq!(
        limiter.algorithm().key_limit_policy(),
        KeyLimitPolicy::SharedOverflow
    );

    let error = RateLimiter::builder()
        .requests_per_second(10)
        .burst(5)
        .max_keys(0)
        .build()
        .unwrap_err();
    assert_eq!(
        error,
        Error::Config("max_keys must be greater than 0".to_string())
    );

    // The policy alone caps nothing.
    let uncapped = RateLimiter::builder()
        .requests_per_second(10)
        .burst(5)
        .key_limit_policy(KeyLimitPolicy::SharedOverflow)
        .build()
        .unwrap();
    assert_eq!(uncapped.algorithm().max_keys(), None);
}

#[test]
fn refuse_denies_new_keys_and_consumes_nothing() {
    let (bucket, _clock) = capped(2, KeyLimitPolicy::Refuse);

    assert!(bucket.check(&1).permitted);
    assert!(bucket.check(&2).permitted);

    for key in 3..50u64 {
        let (decision, admission) = bucket.check_with_admission(&key, 1);
        assert_eq!(admission, KeyAdmission::Refused);
        assert!(!decision.permitted);
        assert_eq!(decision.retry_after, None);
        assert_eq!(decision.remaining, Some(0));
        assert_eq!(decision.limit, 5);
        assert_eq!(decision.reset, None);
        // The plain check gives the same denial.
        assert_eq!(bucket.check(&key), decision);
        // And peek predicts it without tracking the key.
        assert_eq!(bucket.peek(&key), decision);
    }
    assert_eq!(bucket.len(), 2);

    // Tracked keys are untouched by the refusals: 4 of 5 tokens left each.
    for key in [1u64, 2] {
        let (decision, admission) = bucket.check_with_admission(&key, 1);
        assert_eq!(admission, KeyAdmission::Tracked);
        assert!(decision.permitted);
        assert_eq!(decision.remaining, Some(3));
    }
}

#[test]
fn shared_overflow_serves_all_untracked_keys_from_one_bucket() {
    let (bucket, clock) = capped(2, KeyLimitPolicy::SharedOverflow);

    assert!(bucket.check(&1).permitted);
    assert!(bucket.check(&2).permitted);

    // Five tokens for all other keys together.
    for (i, key) in (100..105u64).enumerate() {
        assert_eq!(bucket.peek(&key).remaining, Some(5 - i as u64));
        let (decision, admission) = bucket.check_with_admission(&key, 1);
        assert_eq!(admission, KeyAdmission::Overflow);
        assert!(decision.permitted);
        assert_eq!(decision.remaining, Some(4 - i as u64));
    }
    let (denied, admission) = bucket.check_with_admission(&999, 1);
    assert_eq!(admission, KeyAdmission::Overflow);
    assert!(!denied.permitted);
    assert_eq!(denied.retry_after, Some(Duration::from_secs(1)));
    assert_eq!(bucket.len(), 2, "overflow keys are never tracked");

    // The overflow bucket refills like any other (1 token per second).
    clock.advance(Duration::from_secs(2));
    assert!(bucket.check(&500).permitted);
    assert!(bucket.check(&501).permitted);
    assert!(!bucket.check(&502).permitted);

    // Tracked keys keep their own buckets.
    assert_eq!(bucket.peek(&1).remaining, Some(5));
}

#[test]
fn refund_goes_back_to_the_bucket_named_by_the_admission() {
    let (bucket, _clock) = capped(1, KeyLimitPolicy::SharedOverflow);

    let (_, own) = bucket.check_with_admission(&1, 2);
    let (_, shared) = bucket.check_with_admission(&2, 3);
    assert_eq!(own, KeyAdmission::Tracked);
    assert_eq!(shared, KeyAdmission::Overflow);
    assert_eq!(bucket.peek(&1).remaining, Some(3));
    assert_eq!(bucket.peek(&2).remaining, Some(2));

    // A keyed refund for an overflow key does nothing: it has no bucket.
    assert_eq!(bucket.refund(&2, 3), 0);
    assert_eq!(bucket.peek(&2).remaining, Some(2));

    assert_eq!(bucket.refund_overflow(3), 3);
    assert_eq!(bucket.peek(&2).remaining, Some(5));
    assert_eq!(bucket.refund_overflow(1), 0, "never above capacity");

    assert_eq!(bucket.refund(&1, 2), 2);
    assert_eq!(bucket.peek(&1).remaining, Some(5));

    // With the refuse policy there is no overflow bucket to refund.
    let (refusing, _clock) = capped(1, KeyLimitPolicy::Refuse);
    let _ = refusing.check(&1);
    let _ = refusing.check(&2);
    assert_eq!(refusing.refund_overflow(1), 0);
}

#[test]
fn zero_and_oversized_costs_never_take_a_slot() {
    let (bucket, _clock) = capped(1, KeyLimitPolicy::Refuse);

    for cost in [0, 6, u64::MAX] {
        let (decision, admission) = bucket.check_with_admission(&7, cost);
        assert!(!decision.permitted);
        assert_eq!(decision.retry_after, None);
        assert_eq!(admission, KeyAdmission::Tracked);
    }
    assert_eq!(bucket.len(), 0, "denied before any bucket was chosen");

    assert!(bucket.check(&7).permitted);
    assert_eq!(bucket.len(), 1);
}

#[test]
fn zero_max_keys_tracks_nothing() {
    let (refusing, _clock) = capped(0, KeyLimitPolicy::Refuse);
    assert!(!refusing.check(&1).permitted);
    assert_eq!(refusing.len(), 0);

    let (sharing, _clock) = capped(0, KeyLimitPolicy::SharedOverflow);
    for key in 0..5u64 {
        assert!(sharing.check(&key).permitted);
    }
    assert!(!sharing.check(&5).permitted);
    assert_eq!(sharing.len(), 0);
}

#[test]
fn reset_and_clear_free_room() {
    let (bucket, _clock) = capped(2, KeyLimitPolicy::SharedOverflow);
    let _ = bucket.check(&1);
    let _ = bucket.check(&2);
    assert_eq!(bucket.check_with_admission(&3, 1).1, KeyAdmission::Overflow);

    assert!(bucket.reset(&1));
    assert!(!bucket.reset(&1), "already gone");
    assert_eq!(bucket.check_with_admission(&3, 1).1, KeyAdmission::Tracked);
    assert_eq!(bucket.check_with_admission(&4, 1).1, KeyAdmission::Overflow);
    assert_eq!(bucket.len(), 2);

    // `clear` frees every slot and refills the overflow bucket.
    bucket.clear();
    assert_eq!(bucket.len(), 0);
    assert_eq!(bucket.check_with_admission(&10, 1).1, KeyAdmission::Tracked);
    assert_eq!(bucket.check_with_admission(&11, 1).1, KeyAdmission::Tracked);
    let (decision, admission) = bucket.check_with_admission(&12, 1);
    assert_eq!(admission, KeyAdmission::Overflow);
    assert_eq!(decision.remaining, Some(4), "overflow bucket was reset");

    // Slots are not leaked by repeated fill / clear cycles.
    for _ in 0..50 {
        bucket.clear();
        for key in 0..10u64 {
            let _ = bucket.check(&key);
        }
        assert_eq!(bucket.len(), 2);
    }
}

#[test]
fn without_idle_ttl_a_full_map_stays_full() {
    let (bucket, clock) = capped(2, KeyLimitPolicy::Refuse);
    let _ = bucket.check(&1);
    let _ = bucket.check(&2);
    clock.advance(Duration::from_secs(86_400));
    assert_eq!(bucket.cleanup(), 0);
    for _ in 0..2_000 {
        assert_eq!(bucket.check_with_admission(&3, 1).1, KeyAdmission::Refused);
    }
    assert_eq!(bucket.len(), 2);
}

fn capped_with_ttl(max_keys: usize) -> (TokenBucket<u64, ManualClock>, ManualClock) {
    let clock = ManualClock::new();
    // Burst 5 at 1 token/s, idle TTL 256 s (so forced sweeps are 1 s apart).
    let bucket = TokenBucket::<u64>::with_ttl_and_key(5, 1, Duration::from_secs(256))
        .with_clock(clock.clone())
        .with_max_keys(max_keys, KeyLimitPolicy::Refuse);
    (bucket, clock)
}

#[test]
fn explicit_cleanup_frees_room_for_new_keys() {
    let (bucket, clock) = capped_with_ttl(8);
    for key in 0..8u64 {
        assert!(bucket.check(&key).permitted);
    }
    assert_eq!(
        bucket.check_with_admission(&100, 1).1,
        KeyAdmission::Refused
    );

    // Idle for longer than the TTL (and long enough to have refilled).
    clock.advance(Duration::from_secs(300));
    assert_eq!(bucket.cleanup(), 8);
    assert_eq!(bucket.len(), 0);
    for key in 100..108u64 {
        assert_eq!(
            bucket.check_with_admission(&key, 1).1,
            KeyAdmission::Tracked
        );
    }
    assert_eq!(
        bucket.check_with_admission(&108, 1).1,
        KeyAdmission::Refused
    );
}

#[test]
fn idle_eviction_frees_room_at_the_cap_without_explicit_cleanup() {
    let (bucket, clock) = capped_with_ttl(8);
    for key in 0..8u64 {
        assert!(bucket.check(&key).permitted);
    }
    clock.advance(Duration::from_secs(300));

    // Every tracked key is now idle and full. A new key that meets the full
    // map triggers a bounded sweep of 16 of the 256 shards, at most once per
    // `idle_ttl / 256` (one second here), so within 16 such sweeps every shard
    // has been visited and the new key must have been admitted.
    let mut attempts = 0;
    let admitted = loop {
        attempts += 1;
        if bucket.check_with_admission(&1_000, 1).1 == KeyAdmission::Tracked {
            break true;
        }
        if attempts == 16 {
            break false;
        }
        clock.advance(Duration::from_secs(1));
    };
    assert!(admitted, "not admitted after {attempts} at-cap sweeps");
    assert!(bucket.len() <= 8);

    // A key that is still in debt is never evicted to make room, even when it
    // has been idle for longer than the TTL.
    let clock = ManualClock::new();
    let slow = TokenBucket::<u64>::with_period_and_ttl_and_key(
        5,
        Duration::from_secs(1_000),
        Duration::from_secs(256),
    )
    .with_clock(clock.clone())
    .with_max_keys(1, KeyLimitPolicy::Refuse);
    assert!(slow.check_with_cost(&1, 5).permitted);
    clock.advance(Duration::from_secs(600)); // past the TTL, far from recovered
    for _ in 0..40 {
        assert_eq!(slow.check_with_admission(&2, 1).1, KeyAdmission::Refused);
        clock.advance(Duration::from_secs(1));
    }
    assert_eq!(slow.cleanup(), 0);
    assert_eq!(slow.peek(&1).remaining, Some(0));
}

#[test]
fn cap_holds_under_concurrent_inserts_of_distinct_keys() {
    // 16 threads insert 4000 distinct keys each into a limiter capped at 1000
    // keys. Stated bound: the map never holds more than `max_keys` keys. With
    // distinct keys and no removals no slot is ever handed back, so exactly
    // `max_keys` keys must be admitted in total.
    const THREADS: u64 = 16;
    const PER_THREAD: u64 = 4_000;
    const MAX_KEYS: usize = 1_000;

    let limiter = Arc::new(
        RateLimiter::builder()
            .requests_per_second(10)
            .burst(5)
            .max_keys(MAX_KEYS)
            .build_with_key::<u64>()
            .unwrap(),
    );
    let barrier = Arc::new(Barrier::new(THREADS as usize + 1));
    let done = Arc::new(AtomicBool::new(false));
    let tracked = Arc::new(AtomicUsize::new(0));
    let refused = Arc::new(AtomicUsize::new(0));

    // Entries are only ever added in this test, so each shard's count only
    // grows and a sum read while inserts run can only lag behind, never
    // overshoot: the observer may assert the bound strictly.
    let observer = {
        let (limiter, barrier, done) = (limiter.clone(), barrier.clone(), done.clone());
        std::thread::spawn(move || {
            barrier.wait();
            let mut samples = 0u64;
            let mut max_seen = 0;
            while !done.load(Ordering::Acquire) {
                let len = limiter.len();
                assert!(len <= MAX_KEYS, "observed {len} keys, cap is {MAX_KEYS}");
                max_seen = max_seen.max(len);
                samples += 1;
            }
            (samples, max_seen)
        })
    };

    let workers: Vec<_> = (0..THREADS)
        .map(|thread| {
            let (limiter, barrier) = (limiter.clone(), barrier.clone());
            let (tracked, refused) = (tracked.clone(), refused.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let mut mine = Vec::new();
                for i in 0..PER_THREAD {
                    let key = thread * PER_THREAD + i;
                    let (decision, admission) = limiter.check_with_admission(&key, 1);
                    match admission {
                        KeyAdmission::Tracked => {
                            assert!(decision.permitted);
                            tracked.fetch_add(1, Ordering::Relaxed);
                            mine.push(key);
                        }
                        KeyAdmission::Refused => {
                            assert!(!decision.permitted);
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        other => panic!("unexpected admission {other:?}"),
                    }
                }
                mine
            })
        })
        .collect();

    let admitted: Vec<u64> = workers
        .into_iter()
        .flat_map(|worker| worker.join().unwrap())
        .collect();
    done.store(true, Ordering::Release);
    let (samples, max_seen) = observer.join().unwrap();

    assert!(samples > 0);
    assert!(max_seen <= MAX_KEYS);
    assert_eq!(limiter.len(), MAX_KEYS);
    assert_eq!(tracked.load(Ordering::Relaxed), MAX_KEYS);
    assert_eq!(
        refused.load(Ordering::Relaxed),
        (THREADS * PER_THREAD) as usize - MAX_KEYS
    );

    // The admitted keys are really tracked (one token used), the rest are not.
    let admitted: HashSet<u64> = admitted.into_iter().collect();
    assert_eq!(admitted.len(), MAX_KEYS);
    for key in &admitted {
        assert_eq!(limiter.peek(key).remaining, Some(4));
    }
}

#[test]
fn cap_holds_when_threads_race_for_the_same_keys() {
    // All threads insert the same 2000 keys, so inserts of one key race and
    // the losers hand their reserved slot back. The cap must still hold, no
    // slot may leak, and every token must have come from exactly one bucket.
    const THREADS: usize = 16;
    const KEYS: u64 = 2_000;
    const MAX_KEYS: usize = 500;
    const CAPACITY: u64 = 1_000_000;

    for round in 0..5 {
        // A manual clock that never moves: no refill during the test.
        let bucket = Arc::new(
            TokenBucket::<u64>::new_with_key(CAPACITY, 1)
                .with_clock(ManualClock::new())
                .with_max_keys(MAX_KEYS, KeyLimitPolicy::SharedOverflow),
        );
        let barrier = Arc::new(Barrier::new(THREADS));

        let workers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let (bucket, barrier) = (bucket.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    let mut tracked_keys = HashSet::new();
                    let (mut tracked, mut overflow) = (0u64, 0u64);
                    for i in 0..KEYS {
                        // Different order per thread.
                        let key = (i * 7 + thread as u64 * 131) % KEYS;
                        let (decision, admission) = bucket.check_with_admission(&key, 1);
                        assert!(decision.permitted);
                        match admission {
                            KeyAdmission::Tracked => {
                                tracked += 1;
                                tracked_keys.insert(key);
                            }
                            KeyAdmission::Overflow => overflow += 1,
                            other => panic!("unexpected admission {other:?}"),
                        }
                    }
                    (tracked_keys, tracked, overflow)
                })
            })
            .collect();

        let mut tracked_keys = HashSet::new();
        let (mut tracked, mut overflow) = (0u64, 0u64);
        for worker in workers {
            let (keys, t, o) = worker.join().unwrap();
            tracked_keys.extend(keys);
            tracked += t;
            overflow += o;
        }
        assert_eq!(tracked + overflow, THREADS as u64 * KEYS);

        // The bound, and one bucket per tracked key.
        let len = bucket.len();
        assert!(len <= MAX_KEYS, "round {round}: {len} keys");
        assert_eq!(tracked_keys.len(), len, "round {round}");

        // Tokens taken from tracked buckets match the tracked admissions.
        let used: u64 = tracked_keys
            .iter()
            .map(|key| CAPACITY - bucket.peek(key).remaining.unwrap())
            .sum();
        assert_eq!(used, tracked, "round {round}");

        // No slot leaked: the map can be filled to exactly the cap. Of these
        // `MAX_KEYS` new keys, `MAX_KEYS - len` fit; the other `len` overflow.
        for key in 1_000_000..1_000_000 + MAX_KEYS as u64 {
            let _ = bucket.check(&key);
        }
        assert_eq!(bucket.len(), MAX_KEYS, "round {round}");

        // The map is full now, so an unknown key peeks at the overflow bucket,
        // which holds what all overflow admissions left.
        assert_eq!(
            bucket.peek(&u64::MAX).remaining,
            Some(CAPACITY - overflow - len as u64),
            "round {round}"
        );
    }
}

#[test]
fn cap_holds_under_insert_and_reset_churn() {
    // Threads insert and remove keys concurrently. Afterwards no slot may have
    // leaked in either direction: the map fills to exactly the cap, and after
    // `clear` it does so again.
    const THREADS: u64 = 12;
    const MAX_KEYS: usize = 64;

    let bucket = Arc::new(
        TokenBucket::<u64>::new_with_key(5, 1).with_max_keys(MAX_KEYS, KeyLimitPolicy::Refuse),
    );
    let barrier = Arc::new(Barrier::new(THREADS as usize));
    let workers: Vec<_> = (0..THREADS)
        .map(|thread| {
            let (bucket, barrier) = (bucket.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let mut state = thread + 1;
                for i in 0..30_000u64 {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let key = (state >> 33) % 200;
                    match i % 4 {
                        0 | 1 => {
                            let _ = bucket.check(&key);
                        }
                        2 => {
                            let _ = bucket.reset(&key);
                        }
                        _ => {
                            let _ = bucket.refund(&key, 1);
                        }
                    }
                    if i % 5_000 == 0 && thread == 0 {
                        bucket.clear();
                    }
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }

    assert!(bucket.len() <= MAX_KEYS);
    for cycle in 0..3 {
        for key in 10_000..10_000 + 4 * MAX_KEYS as u64 {
            let _ = bucket.check(&key);
        }
        assert_eq!(bucket.len(), MAX_KEYS, "cycle {cycle}: slots leaked");
        bucket.clear();
        assert_eq!(bucket.len(), 0);
    }
}

#[test]
fn leaky_bucket_has_the_same_cap() {
    let clock = ManualClock::new();
    let bucket = LeakyBucket::<u64>::new_with_key(3, 1)
        .with_clock(clock.clone())
        .with_max_keys(1, KeyLimitPolicy::SharedOverflow);
    assert_eq!(bucket.max_keys(), Some(1));
    assert_eq!(bucket.key_limit_policy(), KeyLimitPolicy::SharedOverflow);

    assert_eq!(bucket.check_with_admission(&1, 1).1, KeyAdmission::Tracked);
    let (decision, admission) = bucket.check_with_admission(&2, 3);
    assert_eq!(admission, KeyAdmission::Overflow);
    assert!(decision.permitted);
    assert!(!bucket.check(&3).permitted);
    assert_eq!(bucket.refund_overflow(2), 2);
    assert_eq!(bucket.peek(&3).remaining, Some(2));
    assert_eq!(bucket.len(), 1);

    let refusing = LeakyBucket::<u64>::new_with_key(3, 1).with_max_keys(1, KeyLimitPolicy::Refuse);
    let _ = refusing.check(&1);
    assert_eq!(
        refusing.check_with_admission(&2, 1).1,
        KeyAdmission::Refused
    );
}

#[test]
fn acquire_returns_at_once_when_the_key_is_refused() {
    // A refusal has no `retry_after`, so the waiting methods must not hang.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let limiter = RateLimiter::builder()
            .requests_per_second(1)
            .burst(1)
            .max_keys(1)
            .build()
            .unwrap();
        assert!(limiter.acquire("a").await.permitted);
        let waited = tokio::time::timeout(Duration::from_secs(5), limiter.acquire("b")).await;
        assert!(!waited.expect("must not wait").permitted);
    });
}
