//! `Bucket`: randomized comparison against a reference model, edge cases,
//! overflow arithmetic, a clock that goes backwards, and concurrency.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use tokio_rate_limit::Bucket;

fn nanos(n: u64) -> Duration {
    Duration::from_nanos(n)
}

/// SplitMix64: a small deterministic generator, so failures reproduce from the seed.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (`n > 0`).
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }
}

/// What the model says a check or peek returns.
#[derive(Debug, PartialEq, Eq)]
struct Expected {
    permitted: bool,
    retry_after: Option<Duration>,
    remaining: Option<u64>,
    reset: Option<Duration>,
}

/// Reference model: a textbook token bucket.
///
/// It stores a fill level and the time of the last update, and adds refill for
/// the time that passed before each operation. With a refill interval, the
/// level is kept in nanoseconds of refill (`interval` nanoseconds = 1 token),
/// which makes every quantity an exact integer. Refill that arrives while the
/// bucket is full is collected in `spill`.
///
/// The model shares no code and no representation with the GCRA
/// implementation, which stores a single "theoretical arrival time".
struct Model {
    capacity: u64,
    /// Nanoseconds per token; `0` means the bucket never refills.
    interval: u128,
    /// Fill level: nanoseconds of refill, or whole tokens when `interval == 0`.
    level: u128,
    last: u64,
    /// Refill (nanoseconds) the full bucket could not hold and nobody claimed.
    spill: u128,
}

impl Model {
    fn new(capacity: u64, interval: u64) -> Self {
        let interval = u128::from(interval);
        let full = if interval == 0 {
            u128::from(capacity)
        } else {
            u128::from(capacity) * interval
        };
        Self {
            capacity,
            interval,
            level: full,
            last: 0,
            spill: 0,
        }
    }

    fn full(&self) -> u128 {
        if self.interval == 0 {
            u128::from(self.capacity)
        } else {
            u128::from(self.capacity) * self.interval
        }
    }

    fn advance(&mut self, now: u64) {
        assert!(now >= self.last, "the model needs monotonic time");
        if self.interval != 0 {
            let elapsed = u128::from(now - self.last);
            let room = self.full() - self.level;
            if elapsed > room {
                self.spill += elapsed - room;
                self.level = self.full();
            } else {
                self.level += elapsed;
            }
        }
        self.last = now;
    }

    fn tokens(&self) -> u64 {
        // Without refill the level already counts whole tokens.
        self.level.checked_div(self.interval).unwrap_or(self.level) as u64
    }

    fn reset_in(&self) -> Option<Duration> {
        (self.interval != 0).then(|| nanos((self.full() - self.level) as u64))
    }

    /// Nanoseconds until `tokens` are available (`None` without refill).
    fn wait_for(&self, tokens: u64) -> Option<Duration> {
        (self.interval != 0).then(|| {
            let need = u128::from(tokens) * self.interval;
            nanos(need.saturating_sub(self.level) as u64)
        })
    }

    fn take(&mut self, now: u64, cost: u64) -> Expected {
        self.advance(now);
        if cost == 0 {
            return Expected {
                permitted: false,
                retry_after: None,
                remaining: None,
                reset: None,
            };
        }
        let need = if self.interval == 0 {
            u128::from(cost)
        } else {
            u128::from(cost) * self.interval
        };
        if cost <= self.capacity && self.level >= need {
            self.level -= need;
            self.spill = 0;
            return Expected {
                permitted: true,
                retry_after: None,
                remaining: Some(self.tokens()),
                reset: self.reset_in(),
            };
        }
        Expected {
            permitted: false,
            retry_after: if cost > self.capacity {
                None
            } else {
                self.wait_for(cost)
            },
            remaining: Some(self.tokens()),
            reset: self.reset_in(),
        }
    }

    fn peek(&mut self, now: u64) -> Expected {
        self.advance(now);
        let permitted = self.tokens() >= 1;
        Expected {
            permitted,
            retry_after: if permitted || self.capacity == 0 {
                None
            } else {
                self.wait_for(1)
            },
            remaining: Some(self.tokens()),
            reset: self.reset_in(),
        }
    }

    fn time_until(&mut self, now: u64, tokens: u64) -> Option<Duration> {
        self.advance(now);
        if tokens == 0 {
            return Some(Duration::ZERO);
        }
        if tokens > self.capacity {
            return None;
        }
        if self.interval == 0 {
            return (self.level >= u128::from(tokens)).then_some(Duration::ZERO);
        }
        self.wait_for(tokens)
    }

    fn refund(&mut self, now: u64, tokens: u64) -> u64 {
        self.advance(now);
        let room = self.full() - self.level;
        if self.interval == 0 {
            let added = u128::from(tokens).min(room);
            self.level += added;
            return added as u64;
        }
        let added = (u128::from(tokens) * self.interval).min(room);
        self.level += added;
        added.div_ceil(self.interval) as u64
    }

    fn drain_overflow(&mut self, now: u64) -> u64 {
        self.advance(now);
        if self.interval == 0 {
            return 0;
        }
        let tokens = self.spill / self.interval;
        self.spill -= tokens * self.interval;
        tokens as u64
    }

    fn reset(&mut self, now: u64) {
        self.advance(now);
        self.level = self.full();
        self.spill = 0;
    }
}

fn expected_of(decision: tokio_rate_limit::RateLimitDecision) -> Expected {
    Expected {
        permitted: decision.permitted,
        retry_after: decision.retry_after,
        remaining: decision.remaining,
        reset: decision.reset,
    }
}

/// One randomized run: a bucket with random parameters, `steps` random
/// operations at non-decreasing random times, every result compared.
fn run_against_model(seed: u64, steps: usize) -> usize {
    let mut rng = Rng(seed);

    let capacity = match rng.below(6) {
        0 => 1,
        1 => 2,
        2 => 1 + rng.below(10),
        3 => 1 + rng.below(1_000),
        4 => 1 + rng.below(1_000_000),
        _ => 0,
    };
    let interval = match rng.below(8) {
        0 => 0,
        1 => 1,
        2 => 1 + rng.below(10),
        3 => 1_000,
        4 => 1_000_000_000,
        5 => 1 + rng.below(1_000_000),
        6 => 1 + rng.below(60_000_000_000),
        _ => 3,
    };

    let bucket = if interval == 0 {
        Bucket::new(capacity, 0)
    } else {
        Bucket::with_period(capacity, nanos(interval))
    };
    let mut model = Model::new(capacity, interval);
    assert_eq!(bucket.capacity(), capacity);
    assert_eq!(
        bucket.emission_interval(),
        (interval != 0).then(|| nanos(interval))
    );

    let unit = interval.max(1);
    let mut now = 0u64;
    let mut compared = 0;

    for step in 0..steps {
        // Time steps: none, a fraction of a token, about a token, a few
        // tokens, around the whole burst, far beyond it.
        now += match rng.below(8) {
            0 | 1 => 0,
            2 => rng.below(unit),
            3 => unit,
            4 => rng.below(unit.saturating_mul(4).max(1)),
            5 => rng.below(
                unit.saturating_mul(capacity.max(1))
                    .saturating_mul(2)
                    .max(1),
            ),
            6 => unit.saturating_mul(capacity.max(1)) + rng.below(unit),
            _ => rng.below(1 << 40),
        };
        let at = nanos(now);

        // Costs and token counts: zero, one, small, around capacity, above it, huge.
        let amount = match rng.below(8) {
            0 => 0,
            1 | 2 => 1,
            3 => 1 + rng.below(4),
            4 => rng.below(capacity + 2),
            5 => capacity,
            6 => capacity + 1 + rng.below(5),
            _ => rng.pick(&[u64::MAX, u64::MAX / 2, 1 << 40]),
        };

        let context = |op: &str| {
            format!(
                "seed {seed} step {step}: {op} at {now} ns (capacity {capacity}, interval {interval} ns, amount {amount})"
            )
        };

        match rng.below(16) {
            0..=5 => assert_eq!(
                expected_of(bucket.check_with_cost(at, amount)),
                model.take(now, amount),
                "{}",
                context("check_with_cost")
            ),
            6 | 7 => assert_eq!(
                expected_of(bucket.check(at)),
                model.take(now, 1),
                "{}",
                context("check")
            ),
            8 | 9 => assert_eq!(
                bucket.refund(at, amount),
                model.refund(now, amount),
                "{}",
                context("refund")
            ),
            10 => assert_eq!(
                bucket.drain_overflow(at),
                model.drain_overflow(now),
                "{}",
                context("drain_overflow")
            ),
            11 => assert_eq!(
                expected_of(bucket.peek(at)),
                model.peek(now),
                "{}",
                context("peek")
            ),
            12 => {
                model.advance(now);
                assert_eq!(
                    bucket.available(at),
                    model.tokens(),
                    "{}",
                    context("available")
                );
            }
            13 | 14 => assert_eq!(
                bucket.time_until_available(at, amount),
                model.time_until(now, amount),
                "{}",
                context("time_until_available")
            ),
            _ => {
                if rng.below(4) == 0 {
                    bucket.reset(at);
                    model.reset(now);
                }
            }
        }
        compared += 1;

        // Invariant after every step.
        assert!(
            bucket.available(at) <= capacity,
            "{}",
            context("available <= capacity")
        );
    }
    compared
}

#[test]
fn matches_reference_model_on_random_operations() {
    let mut compared = 0;
    for seed in 0..2_000u64 {
        compared += run_against_model(seed.wrapping_mul(0x9e37_79b9) ^ 0xdead_beef, 300);
    }
    assert_eq!(compared, 2_000 * 300);
}

#[test]
fn time_until_available_is_tight() {
    // The reported wait is the earliest time at which the take succeeds:
    // one nanosecond earlier it is still denied.
    let mut rng = Rng(42);
    for _ in 0..5_000 {
        let capacity = 1 + rng.below(50);
        let interval = 2 + rng.below(1_000_000);
        let bucket = Bucket::with_period(capacity, nanos(interval));
        let start = rng.below(1 << 30);
        let _ = bucket.check_with_cost(nanos(start), 1 + rng.below(capacity));
        let want = 1 + rng.below(capacity);

        let wait = bucket
            .time_until_available(nanos(start), want)
            .expect("fits in capacity");
        let ready = nanos(start) + wait;
        if !wait.is_zero() {
            let early = ready - nanos(1);
            assert_eq!(
                bucket.time_until_available(early, want),
                Some(nanos(1)),
                "one nanosecond early"
            );
            assert!(bucket.available(early) < want);
        }
        assert!(bucket.check_with_cost(ready, want).permitted);
    }
}

#[test]
fn refund_of_a_take_is_an_exact_inverse() {
    // Two buckets see the same history, except that one of them also takes
    // tokens and later gets them back. From the refund on they must agree.
    let mut rng = Rng(7);
    for round in 0..3_000 {
        let capacity = 1 + rng.below(40);
        let interval = 1 + rng.below(1_000_000);
        let plain = Bucket::with_period(capacity, nanos(interval));
        let refunded = Bucket::with_period(capacity, nanos(interval));
        let mut now = rng.below(1 << 20);

        // Shared prefix.
        for _ in 0..rng.below(6) {
            let cost = 1 + rng.below(capacity);
            now += rng.below(interval * 3);
            assert_eq!(
                plain.check_with_cost(nanos(now), cost),
                refunded.check_with_cost(nanos(now), cost)
            );
        }

        // The extra take, and its refund some time later.
        let cost = 1 + rng.below(capacity);
        let taken = refunded.check_with_cost(nanos(now), cost).permitted;
        now += rng.below(interval * (capacity + 2));
        if taken {
            let accepted = refunded.refund(nanos(now), cost);
            assert!(accepted <= cost, "round {round}");
        }

        // Identical from here on.
        for _ in 0..12 {
            let at = nanos(now);
            assert_eq!(plain.peek(at), refunded.peek(at), "round {round}");
            assert_eq!(plain.available(at), refunded.available(at));
            let want = 1 + rng.below(capacity);
            assert_eq!(
                plain.time_until_available(at, want),
                refunded.time_until_available(at, want)
            );
            assert_eq!(
                plain.check_with_cost(at, want),
                refunded.check_with_cost(at, want),
                "round {round}"
            );
            now += rng.below(interval * 3);
        }
    }
}

#[test]
fn never_admits_more_than_the_bound_even_if_time_goes_backwards() {
    // Arbitrary, non-monotonic times. Whatever happens:
    //   - the bucket never reports more than `capacity` tokens;
    //   - tokens taken, minus tokens accepted back, never exceed the burst
    //     plus the refill up to the latest time the bucket has ever seen.
    let mut rng = Rng(99);
    for _ in 0..500 {
        let capacity = 1 + rng.below(20);
        let interval = 1 + rng.below(1_000);
        let bucket = Bucket::with_period(capacity, nanos(interval));
        let mut latest = 0u64;
        let mut taken = 0u128;
        let mut returned = 0u128;

        for _ in 0..400 {
            let now = rng.below(100_000);
            latest = latest.max(now);
            let at = nanos(now);
            match rng.below(5) {
                0..=2 => {
                    let cost = 1 + rng.below(capacity);
                    let decision = bucket.check_with_cost(at, cost);
                    if decision.permitted {
                        taken += u128::from(cost);
                    }
                    assert!(decision.remaining.unwrap() <= capacity);
                }
                3 => returned += u128::from(bucket.refund(at, rng.below(capacity + 3))),
                _ => {
                    let _ = bucket.drain_overflow(at);
                }
            }
            assert!(bucket.available(at) <= capacity);
            let bound = u128::from(capacity) + u128::from(latest / interval);
            assert!(
                taken - returned.min(taken) <= bound,
                "took {taken}, returned {returned}, bound {bound}"
            );
        }
    }
}

#[test]
fn clock_going_backwards_withholds_tokens_and_recovers() {
    let secs = Duration::from_secs;
    let bucket = Bucket::new(4, 1);

    assert!(bucket.check_with_cost(secs(100), 4).permitted);
    assert_eq!(bucket.available(secs(100)), 0);

    // Time jumps back: no refill is invented, and nothing underflows.
    assert_eq!(bucket.available(secs(40)), 0);
    let denied = bucket.check(secs(40));
    assert!(!denied.permitted);
    assert_eq!(denied.remaining, Some(0));
    // The wait is measured from the (earlier) time passed in.
    assert_eq!(denied.retry_after, Some(secs(61)));
    assert_eq!(bucket.time_until_available(secs(40), 1), Some(secs(61)));
    assert_eq!(bucket.refund(secs(40), 1), 1);
    assert_eq!(bucket.drain_overflow(secs(40)), 0);

    // Time catches up: the bucket continues from where it was (3 taken at 100 s).
    assert_eq!(bucket.available(secs(100)), 1);
    assert_eq!(bucket.available(secs(102)), 3);
    assert_eq!(bucket.available(secs(1_000)), 4);
}

#[test]
fn long_idle_fills_to_capacity_and_no_further() {
    let bucket = Bucket::new(5, 1_000);
    assert!(bucket.check_with_cost(Duration::ZERO, 5).permitted);

    // Idle for the longest time a u64 of nanoseconds can express, and beyond.
    for idle in [nanos(u64::MAX - 1), nanos(u64::MAX), Duration::MAX] {
        assert_eq!(bucket.available(idle), 5);
        assert_eq!(bucket.peek(idle).reset, Some(Duration::ZERO));
        assert_eq!(bucket.time_until_available(idle, 5), Some(Duration::ZERO));
    }

    // Taking after a very long idle works exactly.
    let late = nanos(u64::MAX / 2);
    let decision = bucket.check_with_cost(late, 5);
    assert!(decision.permitted);
    assert_eq!(decision.remaining, Some(0));
    assert!(!bucket.check(late).permitted);
    assert_eq!(bucket.available(late + Duration::from_millis(2)), 2);

    // At the very end of the representable range (584 years of nanoseconds)
    // the state saturates; results stay within the capacity.
    let end = bucket.check_with_cost(Duration::MAX, 5);
    assert!(end.remaining.unwrap() <= 5);
    assert!(bucket.available(Duration::MAX) <= 5);
}

#[test]
fn zero_and_oversized_costs_take_nothing() {
    let bucket = Bucket::new(3, 1);
    let now = Duration::from_secs(1);

    let zero = bucket.check_with_cost(now, 0);
    assert!(!zero.permitted);
    assert_eq!(zero.retry_after, None);
    assert_eq!(zero.remaining, None);
    assert_eq!(zero.limit, 3);

    for cost in [4, 1_000, u64::MAX / 2, u64::MAX] {
        let over = bucket.check_with_cost(now, cost);
        assert!(!over.permitted);
        assert_eq!(over.retry_after, None, "waiting cannot satisfy cost {cost}");
        assert_eq!(over.remaining, Some(3));
        assert_eq!(bucket.time_until_available(now, cost), None);
    }
    assert_eq!(bucket.available(now), 3, "nothing was consumed");

    assert_eq!(bucket.refund(now, 0), 0);
    assert_eq!(bucket.time_until_available(now, 0), Some(Duration::ZERO));
}

#[test]
fn zero_capacity_bucket_never_permits() {
    for bucket in [Bucket::new(0, 10), Bucket::new(0, 0)] {
        let now = Duration::from_secs(5);
        assert_eq!(bucket.capacity(), 0);
        assert!(!bucket.check(now).permitted);
        assert!(!bucket.peek(now).permitted);
        assert_eq!(bucket.available(now), 0);
        assert_eq!(bucket.refund(now, 10), 0);
        assert_eq!(bucket.available(now), 0);
        assert_eq!(bucket.time_until_available(now, 1), None);
    }
}

#[test]
fn extreme_parameters_do_not_overflow() {
    // Capacity and rate are clamped; arithmetic is done in 128 bits.
    let huge = Bucket::new(u64::MAX, u64::MAX);
    assert_eq!(huge.capacity(), u64::MAX / 2);
    assert_eq!(huge.emission_interval(), Some(nanos(1)));

    for now in [
        Duration::ZERO,
        nanos(u64::MAX / 2),
        nanos(u64::MAX),
        Duration::MAX,
    ] {
        let decision = huge.check_with_cost(now, u64::MAX / 2);
        assert!(decision.remaining.unwrap() <= huge.capacity());
        assert!(huge.available(now) <= huge.capacity());
        let _ = huge.refund(now, u64::MAX);
        assert!(huge.available(now) <= huge.capacity());
        let _ = huge.drain_overflow(now);
        let _ = huge.time_until_available(now, u64::MAX / 2);
        let _ = huge.peek(now);
    }

    // The slowest possible refill: one token per (saturated) u64::MAX nanoseconds.
    let slow = Bucket::with_period(u64::MAX, Duration::MAX);
    assert_eq!(slow.emission_interval(), Some(nanos(u64::MAX)));
    // Taking 1000 such tokens is more debt than the state can express; it
    // saturates, and everything stays within bounds.
    assert!(slow.check_with_cost(Duration::ZERO, 1_000).permitted);
    assert!(slow.available(Duration::ZERO) <= slow.capacity());
    assert!(slow.refund(Duration::ZERO, u64::MAX) <= 1_000);
    assert_eq!(slow.available(Duration::MAX), slow.capacity());
    assert!(slow.drain_overflow(Duration::MAX) <= 1);

    // A zero interval is raised to one nanosecond instead of dividing by zero.
    let fast = Bucket::with_period(2, Duration::ZERO);
    assert_eq!(fast.emission_interval(), Some(nanos(1)));
    assert!(fast.check_with_cost(Duration::ZERO, 2).permitted);
    assert_eq!(fast.available(nanos(2)), 2);
}

#[test]
fn refund_never_raises_above_capacity() {
    let now = Duration::from_secs(3);

    let refilling = Bucket::new(10, 5);
    assert_eq!(refilling.refund(now, u64::MAX), 0, "already full");
    assert!(refilling.check_with_cost(now, 6).permitted);
    assert_eq!(refilling.refund(now, u64::MAX), 6);
    assert_eq!(refilling.available(now), 10);
    assert_eq!(refilling.refund(now, 1), 0);
    // Over-refunding created no overflow to drain either.
    assert_eq!(refilling.drain_overflow(now), 0);

    let fixed = Bucket::new(10, 0);
    assert!(fixed.check_with_cost(now, 6).permitted);
    assert_eq!(fixed.refund(now, 4), 4);
    assert_eq!(fixed.refund(now, u64::MAX), 2);
    assert_eq!(fixed.available(now), 10);
}

#[test]
fn partly_fitting_refund_counts_as_accepted() {
    // 1 token per second; one token taken at t = 0, so half a token is
    // missing at t = 0.5 s. A refund of 3 fills that half and reports 1
    // accepted: 2 are left over for the caller, never 3.
    let bucket = Bucket::new(4, 1);
    assert!(bucket.check(Duration::ZERO).permitted);
    let half = Duration::from_millis(500);
    assert_eq!(bucket.available(half), 3);
    assert_eq!(bucket.refund(half, 3), 1);
    assert_eq!(bucket.available(half), 4);
    assert_eq!(bucket.peek(half).reset, Some(Duration::ZERO));
}

#[test]
fn spill_chain_conserves_tokens() {
    // Three buckets in a chain: what `a` cannot hold goes to `b`, what `b`
    // cannot hold goes to `c`. Tokens are neither created nor lost on the way.
    let secs = Duration::from_secs;
    let a = Bucket::new(2, 1);
    let b = Bucket::new(3, 0);
    let c = Bucket::new(100, 0);
    let _ = b.check_with_cost(secs(0), 3);
    let _ = c.check_with_cost(secs(0), 100);
    a.reset(secs(0));

    let mut produced = 0;
    for second in 1..=20u64 {
        let now = secs(second);
        let overflow = a.drain_overflow(now);
        produced += overflow;
        let into_b = b.refund(now, overflow);
        let into_c = c.refund(now, overflow - into_b);
        assert_eq!(into_b + into_c, overflow, "c has room for everything");
    }

    // `a` stayed full for 20 s at 1 token/s: 20 tokens overflowed.
    assert_eq!(produced, 20);
    assert_eq!(a.available(secs(20)), 2);
    assert_eq!(b.available(secs(20)), 3);
    assert_eq!(c.available(secs(20)), 17);

    // Taking from `a` stops the overflow until it is full again.
    assert!(a.check_with_cost(secs(20), 2).permitted);
    assert_eq!(a.drain_overflow(secs(21)), 0);
    assert_eq!(a.drain_overflow(secs(22)), 0);
    assert_eq!(a.drain_overflow(secs(23)), 1);
}

#[test]
fn overflow_is_handed_out_exactly_once() {
    // However the drains are spaced, their sum is the idle time in tokens.
    let mut rng = Rng(5);
    for _ in 0..2_000 {
        let interval = 1 + rng.below(10_000);
        let bucket = Bucket::with_period(1 + rng.below(9), nanos(interval));
        let start = rng.below(1 << 30);
        bucket.reset(nanos(start));

        let mut now = start;
        let mut drained = 0u64;
        for _ in 0..50 {
            now += rng.below(interval * 3);
            drained += bucket.drain_overflow(nanos(now));
        }
        assert_eq!(drained, (now - start) / interval);
    }
}

#[test]
fn concurrent_takes_admit_exactly_the_capacity() {
    const THREADS: usize = 16;
    let bucket = Arc::new(Bucket::new(10_000, 1));
    let barrier = Arc::new(Barrier::new(THREADS));
    let admitted = Arc::new(AtomicU64::new(0));

    let handles: Vec<_> = (0..THREADS)
        .map(|_| {
            let (bucket, barrier, admitted) = (bucket.clone(), barrier.clone(), admitted.clone());
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..5_000 {
                    if bucket.check(Duration::ZERO).permitted {
                        admitted.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }

    assert_eq!(admitted.load(Ordering::Relaxed), 10_000);
    assert_eq!(bucket.available(Duration::ZERO), 0);
}

#[test]
fn concurrent_take_and_refund_pairs_leave_the_bucket_full() {
    const THREADS: usize = 16;
    let bucket = Arc::new(Bucket::new(64, 1));
    let barrier = Arc::new(Barrier::new(THREADS));
    let now = Duration::from_secs(1);

    let handles: Vec<_> = (0..THREADS)
        .map(|thread| {
            let (bucket, barrier) = (bucket.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let mut pairs = 0u64;
                for i in 0..20_000u64 {
                    let cost = 1 + (i + thread as u64) % 5;
                    let decision = bucket.check_with_cost(now, cost);
                    assert!(decision.remaining.unwrap() <= 64);
                    if decision.permitted {
                        // Everything taken is still outstanding, so all of it fits.
                        assert_eq!(bucket.refund(now, cost), cost);
                        pairs += 1;
                    }
                }
                pairs
            })
        })
        .collect();
    let pairs: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();

    assert!(pairs > 0);
    assert_eq!(bucket.available(now), 64, "every take was refunded exactly");
    assert_eq!(bucket.peek(now).reset, Some(Duration::ZERO));
}
