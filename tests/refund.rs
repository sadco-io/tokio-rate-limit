//! `refund`: exactness for the GCRA algorithms, the capacity bound, and safety
//! when the key is no longer tracked.

use std::sync::{Arc, Barrier};
use std::time::Duration;
use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket, ProbabilisticTokenBucket, TokenBucket};
use tokio_rate_limit::clock::ManualClock;
use tokio_rate_limit::RateLimiter;

fn limiter(
    burst: u64,
    interval: Duration,
) -> (RateLimiter<TokenBucket<u64, ManualClock>>, ManualClock) {
    let clock = ManualClock::new();
    let limiter = RateLimiter::builder()
        .replenish_interval(interval)
        .burst(burst)
        .build_with_key_and_clock::<u64, _>(clock.clone())
        .unwrap();
    (limiter, clock)
}

#[test]
fn refund_restores_what_a_check_took() {
    let (limiter, _clock) = limiter(10, Duration::from_secs(1));

    assert!(limiter.check_with_cost(&1, 7).permitted);
    assert_eq!(limiter.peek(&1).remaining, Some(3));
    assert_eq!(limiter.refund(&1, 7), 7);

    let peeked = limiter.peek(&1);
    assert_eq!(peeked.remaining, Some(10));
    assert_eq!(peeked.reset, Some(Duration::ZERO));
    assert!(limiter.check_with_cost(&1, 10).permitted);
}

#[test]
fn refund_never_raises_a_key_above_its_burst() {
    let (limiter, clock) = limiter(10, Duration::from_secs(1));

    // Nothing taken: nothing to give back, and the key is not created.
    assert_eq!(limiter.refund(&1, 5), 0);
    assert_eq!(limiter.len(), 0);

    assert!(limiter.check_with_cost(&1, 2).permitted);
    for tokens in [3, 1_000, u64::MAX] {
        let accepted = limiter.refund(&1, tokens);
        assert!(accepted <= 2);
        assert_eq!(limiter.peek(&1).remaining, Some(10));
    }

    // Still exactly the burst, now and after any amount of time.
    assert!(limiter.check_with_cost(&1, 10).permitted);
    assert!(!limiter.check(&1).permitted);
    assert_eq!(limiter.refund(&1, u64::MAX), 10);
    clock.advance(Duration::from_secs(1_000_000));
    assert_eq!(limiter.refund(&1, u64::MAX), 0);
    assert_eq!(limiter.peek(&1).remaining, Some(10));
    assert!(limiter.check_with_cost(&1, 10).permitted);
    assert!(!limiter.check(&1).permitted);
}

#[test]
fn refund_of_zero_is_a_no_op() {
    let (limiter, _clock) = limiter(3, Duration::from_secs(1));
    assert!(limiter.check_with_cost(&1, 3).permitted);
    assert_eq!(limiter.refund(&1, 0), 0);
    assert_eq!(limiter.peek(&1).remaining, Some(0));
}

#[test]
fn refund_after_partial_refill_accepts_only_what_is_missing() {
    let (limiter, clock) = limiter(10, Duration::from_secs(1));
    assert!(limiter.check_with_cost(&1, 4).permitted);

    // 2.5 s later 2.5 tokens are back; 1.5 are missing. Refunding all 4 fills
    // the bucket and reports 2 accepted (the half token counts as accepted).
    clock.advance(Duration::from_millis(2_500));
    assert_eq!(limiter.peek(&1).remaining, Some(8));
    assert_eq!(limiter.refund(&1, 4), 2);
    assert_eq!(limiter.peek(&1).remaining, Some(10));
    assert_eq!(limiter.peek(&1).reset, Some(Duration::ZERO));
}

#[test]
fn refund_is_an_exact_inverse_for_keyed_limiters() {
    // Key 1 takes tokens and gets them back; key 2 never took them. From the
    // refund on, the two keys must be indistinguishable.
    let mut seed = 0x1234_5678_9abc_def0u64;
    let mut next = move |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    };

    for _ in 0..500 {
        let burst = 1 + next(30);
        let interval_ms = 1 + next(5_000);
        let (limiter, clock) = limiter(burst, Duration::from_millis(interval_ms));

        for _ in 0..next(5) {
            let cost = 1 + next(burst);
            assert_eq!(
                limiter.check_with_cost(&1, cost),
                limiter.check_with_cost(&2, cost)
            );
            clock.advance(Duration::from_millis(next(interval_ms * 2)));
        }

        let cost = 1 + next(burst);
        let taken = limiter.check_with_cost(&1, cost).permitted;
        clock.advance(Duration::from_millis(next(interval_ms * (burst + 2))));
        if taken {
            assert!(limiter.refund(&1, cost) <= cost);
        }

        for _ in 0..10 {
            assert_eq!(limiter.peek(&1), limiter.peek(&2));
            let cost = 1 + next(burst);
            assert_eq!(
                limiter.check_with_cost(&1, cost),
                limiter.check_with_cost(&2, cost)
            );
            clock.advance(Duration::from_millis(next(interval_ms * 2)));
        }
    }
}

#[test]
fn refund_after_idle_eviction_is_safe() {
    let clock = ManualClock::new();
    let limiter = RateLimiter::from_algorithm(
        TokenBucket::<u64>::with_ttl_and_key(5, 1, Duration::from_secs(60))
            .with_clock(clock.clone()),
    );

    assert!(limiter.check_with_cost(&1, 3).permitted);
    assert_eq!(limiter.len(), 1);

    // The key goes idle, recovers, and is evicted before the caller refunds.
    clock.advance(Duration::from_secs(120));
    assert_eq!(limiter.cleanup(), 1);
    assert_eq!(limiter.len(), 0);

    // An evicted key is a full bucket: nothing to refund, nothing created.
    assert_eq!(limiter.refund(&1, 3), 0);
    assert_eq!(limiter.len(), 0);
    let fresh = limiter.check(&1);
    assert!(fresh.permitted);
    assert_eq!(fresh.remaining, Some(4), "a full burst, not more");
}

#[test]
fn refund_after_reset_or_clear_is_safe() {
    let (limiter, _clock) = limiter(5, Duration::from_secs(1));

    assert!(limiter.check_with_cost(&1, 5).permitted);
    assert!(limiter.reset(&1));
    assert_eq!(limiter.refund(&1, 5), 0);
    assert_eq!(limiter.len(), 0);

    assert!(limiter.check_with_cost(&2, 5).permitted);
    limiter.clear();
    assert_eq!(limiter.refund(&2, 5), 0);
    assert_eq!(limiter.len(), 0);
    assert_eq!(limiter.peek(&2).remaining, Some(5));
}

#[test]
fn refund_does_not_count_as_activity_for_idle_eviction() {
    let clock = ManualClock::new();
    let bucket = TokenBucket::<u64>::with_ttl_and_key(5, 1, Duration::from_secs(60))
        .with_clock(clock.clone());

    assert!(bucket.check_with_cost(&1, 5).permitted);
    clock.advance(Duration::from_secs(59));
    assert_eq!(bucket.refund(&1, 5), 0, "already refilled");
    clock.advance(Duration::from_secs(2));
    // Idle for 61 s since the check; the refund at 59 s did not reset that.
    assert_eq!(bucket.cleanup(), 1);
}

#[test]
fn refund_on_a_bucket_that_never_refills() {
    let clock = ManualClock::new();
    let bucket = TokenBucket::<u64>::new_with_key(5, 0).with_clock(clock.clone());

    assert!(bucket.check_with_cost(&1, 5).permitted);
    clock.advance(Duration::from_secs(1_000));
    assert!(!bucket.check(&1).permitted, "no refill at rate 0");

    assert_eq!(bucket.refund(&1, 2), 2);
    assert_eq!(bucket.peek(&1).remaining, Some(2));
    assert_eq!(bucket.refund(&1, u64::MAX), 3);
    assert_eq!(bucket.peek(&1).remaining, Some(5));
    assert_eq!(bucket.refund(&1, 1), 0);
}

#[test]
fn leaky_bucket_refund_removes_water() {
    let clock = ManualClock::new();
    let bucket = LeakyBucket::<u64>::new_with_key(10, 1).with_clock(clock.clone());

    assert!(bucket.check_with_cost(&1, 8).permitted);
    assert_eq!(bucket.peek(&1).remaining, Some(2));
    assert_eq!(bucket.refund(&1, 5), 5);
    assert_eq!(bucket.peek(&1).remaining, Some(7));
    assert_eq!(bucket.refund(&1, 100), 3);
    assert_eq!(bucket.peek(&1).remaining, Some(10));
    assert_eq!(bucket.refund(&2, 1), 0);
    assert_eq!(bucket.len(), 1);
}

#[test]
fn probabilistic_refund_is_exact_without_sampling_and_capped() {
    let clock = ManualClock::new();
    // `sample_rate = 1`: deterministic.
    let bucket = ProbabilisticTokenBucket::<u64>::new_with_key(10, 1, 1).with_clock(clock.clone());

    assert!(bucket.check_with_cost(&1, 6).permitted);
    assert_eq!(bucket.peek(&1).remaining, Some(4));
    assert_eq!(bucket.refund(&1, 6), 6);
    assert_eq!(bucket.peek(&1).remaining, Some(10));

    assert!(bucket.check_with_cost(&1, 2).permitted);
    assert_eq!(bucket.refund(&1, u64::MAX), 2);
    assert_eq!(bucket.peek(&1).remaining, Some(10));
    assert_eq!(bucket.refund(&1, 1), 0);

    // Refill and refund together still stop at capacity.
    assert!(bucket.check_with_cost(&1, 10).permitted);
    clock.advance(Duration::from_secs(4));
    assert_eq!(bucket.refund(&1, 10), 6);
    assert_eq!(bucket.peek(&1).remaining, Some(10));

    // Unknown keys are left alone.
    assert_eq!(bucket.refund(&2, 5), 0);
    assert_eq!(bucket.len(), 1);
    assert_eq!(bucket.refund_overflow(5), 0);
}

#[test]
fn concurrent_checks_and_refunds_stay_within_the_burst() {
    const THREADS: usize = 12;
    const BURST: u64 = 50;
    // A clock that never moves: no refill, so the accounting is exact.
    let (limiter, _clock) = limiter(BURST, Duration::from_secs(3_600));
    let limiter = Arc::new(limiter);
    let barrier = Arc::new(Barrier::new(THREADS));

    let workers: Vec<_> = (0..THREADS)
        .map(|thread| {
            let (limiter, barrier) = (limiter.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let mut kept = 0u64;
                for i in 0..20_000u64 {
                    let decision = limiter.check(&9);
                    assert!(decision.remaining.unwrap() <= BURST);
                    if decision.permitted {
                        // Keep roughly one token in a thousand, return the rest.
                        if (i + thread as u64) % 1_000 == 0 && kept < 2 {
                            kept += 1;
                        } else {
                            assert_eq!(limiter.refund(&9, 1), 1);
                        }
                    }
                }
                kept
            })
        })
        .collect();
    let kept: u64 = workers.into_iter().map(|w| w.join().unwrap()).sum();

    assert!(kept <= BURST);
    assert_eq!(limiter.peek(&9).remaining, Some(BURST - kept));
}
