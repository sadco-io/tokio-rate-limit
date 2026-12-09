//! The time source as a parameter: the default, `StdClock`, `ManualClock`,
//! custom clocks, clocks that go backwards, and very long idle periods.

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;
use tokio_rate_limit::algorithm::{Algorithm, LeakyBucket, ProbabilisticTokenBucket, TokenBucket};
use tokio_rate_limit::clock::{Clock, ManualClock, StdClock, TokioClock};
use tokio_rate_limit::{RateLimiter, RateLimiterConfig};

#[test]
fn existing_constructors_keep_their_types() {
    // These are the type names code written against earlier versions uses.
    let _: RateLimiter = RateLimiter::new(RateLimiterConfig {
        requests_per_second: 1,
        burst: 1,
    })
    .unwrap();
    let _: RateLimiter<TokenBucket<String>> = RateLimiter::builder()
        .requests_per_second(1)
        .burst(1)
        .build()
        .unwrap();
    let _: RateLimiter<TokenBucket<IpAddr>> = RateLimiter::builder()
        .per_minute(1)
        .burst(1)
        .build_with_key::<IpAddr>()
        .unwrap();
    let _: TokenBucket = TokenBucket::new(1, 1);
    let _: TokenBucket<u64> = TokenBucket::new_with_key(1, 1);
    let _: LeakyBucket = LeakyBucket::with_ttl(1, 1, Duration::from_secs(1));
    let _: ProbabilisticTokenBucket<u64> = ProbabilisticTokenBucket::new_with_key(1, 1, 1);
    // And the default clock is spelled out by the new parameter.
    let _: TokenBucket<String, TokioClock> = TokenBucket::new(1, 1);
    let _: RateLimiter<LeakyBucket<String, TokioClock>> =
        RateLimiter::from_algorithm(LeakyBucket::new(1, 1));
}

#[test]
fn default_clock_works_without_a_runtime() {
    // No Tokio runtime is running in this test.
    let limiter = RateLimiter::builder()
        .requests_per_second(1)
        .burst(2)
        .build()
        .unwrap();
    assert!(limiter.check("a").permitted);
    assert!(limiter.check("a").permitted);
    assert!(!limiter.check("a").permitted);
}

#[test]
fn std_clock_refills_in_real_time_without_a_runtime() {
    let limiter = RateLimiter::builder()
        .replenish_interval(Duration::from_millis(20))
        .burst(1)
        .build_with_key_and_clock::<String, _>(StdClock::new())
        .unwrap();

    assert!(limiter.check("a").permitted);
    let denied = limiter.check("a");
    assert!(!denied.permitted);
    std::thread::sleep(denied.retry_after.unwrap());
    assert!(limiter.check("a").permitted);
}

#[tokio::test(start_paused = true)]
async fn std_clock_ignores_tokios_paused_clock_and_the_default_follows_it() {
    let default = TokenBucket::new(1, 1);
    let std_clocked = TokenBucket::new(1, 1).with_clock(StdClock::new());
    assert!(default.check("a").permitted);
    assert!(std_clocked.check("a").permitted);

    tokio::time::advance(Duration::from_secs(10)).await;

    assert!(default.check("a").permitted, "follows tokio::time::advance");
    assert!(
        !std_clocked.check("a").permitted,
        "real time has not advanced by a second"
    );
}

#[test]
fn manual_clock_drives_every_algorithm() {
    let clock = ManualClock::new();
    let token = TokenBucket::new(2, 10).with_clock(clock.clone());
    let leaky = LeakyBucket::new(2, 10).with_clock(clock.clone());
    let sampled = ProbabilisticTokenBucket::new(2, 10, 1).with_clock(clock.clone());

    for _ in 0..2 {
        assert!(token.check("k").permitted);
        assert!(leaky.check("k").permitted);
        assert!(sampled.check("k").permitted);
    }
    assert!(!token.check("k").permitted);
    assert!(!leaky.check("k").permitted);
    assert!(!sampled.check("k").permitted);

    // 99 ms: not yet. 100 ms: exactly one token each.
    clock.advance(Duration::from_millis(99));
    assert!(!token.check("k").permitted);
    assert!(!leaky.check("k").permitted);
    clock.advance(Duration::from_millis(1));
    assert!(token.check("k").permitted);
    assert!(leaky.check("k").permitted);
    assert!(sampled.check("k").permitted);
    assert!(!token.check("k").permitted);
    assert!(!leaky.check("k").permitted);
    assert!(!sampled.check("k").permitted);

    assert_eq!(token.clock().now(), Duration::from_millis(100));
    assert_eq!(leaky.clock().now(), Duration::from_millis(100));
    assert_eq!(sampled.clock().now(), Duration::from_millis(100));
}

#[test]
fn with_clock_keeps_configuration_and_discards_state() {
    let clock = ManualClock::new();
    let original = TokenBucket::<IpAddr>::with_period_and_ttl_and_key(
        3,
        Duration::from_secs(6),
        Duration::from_secs(60),
    );
    let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
    assert!(original.check(&ip).permitted);

    let swapped = original.with_clock(clock.clone());
    assert_eq!(swapped.capacity(), 3);
    assert_eq!(swapped.emission_interval(), Some(Duration::from_secs(6)));
    assert_eq!(swapped.len(), 0, "state timed by the old clock is dropped");

    // The idle TTL came along: after 60 s idle (and refilled) the key expires.
    assert!(swapped.check(&ip).permitted);
    clock.advance(Duration::from_secs(61));
    assert_eq!(swapped.cleanup(), 1);
}

#[test]
fn custom_and_shared_clocks() {
    /// Counts every reading, and reports a fixed time.
    struct Counting(std::sync::atomic::AtomicU64);
    impl Clock for Counting {
        fn now(&self) -> Duration {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Duration::from_secs(5)
        }
    }

    let counting = Arc::new(Counting(Default::default()));
    let bucket = TokenBucket::new(1, 1).with_clock(counting.clone());
    assert!(bucket.check("a").permitted);
    assert!(!bucket.check("a").permitted);
    assert_eq!(counting.0.load(std::sync::atomic::Ordering::Relaxed), 2);

    // A trait object works too.
    let manual = ManualClock::new();
    let dynamic: Arc<dyn Clock> = Arc::new(manual.clone());
    let bucket = TokenBucket::new(1, 1).with_clock(dynamic);
    assert!(bucket.check("a").permitted);
    assert!(!bucket.check("a").permitted);
    manual.advance(Duration::from_secs(1));
    assert!(bucket.check("a").permitted);
}

#[test]
fn clock_going_backwards_never_grants_extra_tokens() {
    let clock = ManualClock::new();
    let limiter = RateLimiter::builder()
        .requests_per_second(1)
        .burst(5)
        .build_with_key_and_clock::<u64, _>(clock.clone())
        .unwrap();

    clock.set(Duration::from_secs(1_000));
    assert!(limiter.check_with_cost(&1, 5).permitted);
    assert!(!limiter.check(&1).permitted);

    // The clock jumps back by 10 minutes, then creeps forward again. Until it
    // passes the point where the tokens were taken, the key gets nothing.
    let mut granted = 0;
    for second in (400..=1_000).step_by(50) {
        clock.set(Duration::from_secs(second));
        let decision = limiter.check(&1);
        assert!(decision.remaining.unwrap() <= 5);
        assert!(limiter.peek(&1).remaining.unwrap() <= 5);
        if decision.permitted {
            granted += 1;
        }
    }
    assert_eq!(granted, 0, "a backwards clock must not refill");

    // Other keys, first seen while the clock is behind, get one burst and no more.
    clock.set(Duration::from_secs(400));
    assert!(limiter.check_with_cost(&2, 5).permitted);
    assert!(!limiter.check(&2).permitted);

    // Once time has really passed, refill resumes at the normal rate.
    clock.set(Duration::from_secs(1_003));
    for _ in 0..3 {
        assert!(limiter.check(&1).permitted);
    }
    assert!(!limiter.check(&1).permitted);
}

#[test]
fn backwards_clock_does_not_evict_or_underflow_idle_tracking() {
    let clock = ManualClock::new();
    let bucket = TokenBucket::<u64>::with_ttl_and_key(5, 1, Duration::from_secs(10))
        .with_clock(clock.clone());

    clock.set(Duration::from_secs(500));
    assert!(bucket.check(&1).permitted);

    // "Idle time" computed against an earlier reading saturates at zero.
    clock.set(Duration::from_secs(100));
    assert_eq!(bucket.cleanup(), 0);
    for key in 2..300u64 {
        let _ = bucket.check(&key); // runs the sampled sweeps
    }
    assert_eq!(bucket.len(), 299, "nothing was evicted");
    assert_eq!(bucket.peek(&1).remaining, Some(0), "withheld while behind");

    // Back at the original time the key is exactly where it was.
    clock.set(Duration::from_secs(500));
    assert_eq!(bucket.peek(&1).remaining, Some(4));
}

#[test]
fn long_idle_refills_to_the_burst_and_no_further() {
    let clock = ManualClock::new();
    let limiter = RateLimiter::builder()
        .requests_per_second(1_000)
        .burst(7)
        .build_with_key_and_clock::<u64, _>(clock.clone())
        .unwrap();

    assert!(limiter.check_with_cost(&1, 7).permitted);

    // A century, then the largest time a u64 of nanoseconds can hold.
    for idle in [
        Duration::from_secs(100 * 365 * 86_400),
        Duration::from_nanos(u64::MAX / 2),
    ] {
        clock.set(idle);
        let peeked = limiter.peek(&1);
        assert_eq!(peeked.remaining, Some(7));
        assert_eq!(peeked.reset, Some(Duration::ZERO));
        assert!(limiter.check_with_cost(&1, 7).permitted);
        assert!(!limiter.check(&1).permitted);
    }

    // At the saturated end of the range nothing panics and the bound holds.
    clock.set(Duration::MAX);
    assert!(limiter.peek(&1).remaining.unwrap() <= 7);
    assert!(limiter.check(&1).remaining.unwrap() <= 7);
    assert!(limiter.refund(&1, u64::MAX) <= 7);
}

#[test]
fn extreme_configuration_with_a_manual_clock_does_not_overflow() {
    let clock = ManualClock::new();
    let bucket = TokenBucket::<u64>::new_with_key(u64::MAX, u64::MAX).with_clock(clock.clone());
    let capacity = bucket.capacity();
    assert_eq!(capacity, u64::MAX / 2);

    for now in [0, 1, u64::MAX / 2, u64::MAX - 1, u64::MAX] {
        clock.set(Duration::from_nanos(now));
        for cost in [0, 1, capacity / 2, capacity, capacity + 1, u64::MAX] {
            let decision = bucket.check_with_cost(&1, cost);
            if let Some(remaining) = decision.remaining {
                assert!(remaining <= capacity);
            }
        }
        assert!(bucket.refund(&1, u64::MAX) <= capacity);
        assert!(bucket.peek(&1).remaining.unwrap() <= capacity);
    }
}

#[tokio::test(start_paused = true)]
async fn acquire_with_a_manual_clock_waits_on_tokios_timer() {
    // The clock decides refill; the waiting itself uses Tokio's timer. Advance
    // both together and `acquire` completes.
    let clock = ManualClock::new();
    let limiter = RateLimiter::builder()
        .requests_per_second(1)
        .burst(1)
        .build_with_key_and_clock::<String, _>(clock.clone())
        .unwrap();
    assert!(limiter.check("a").permitted);

    let waiter = {
        let limiter = limiter.clone();
        tokio::spawn(async move { limiter.acquire("a").await })
    };
    tokio::task::yield_now().await;
    clock.advance(Duration::from_secs(1));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(waiter.await.unwrap().permitted);
}
