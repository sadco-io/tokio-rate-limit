//! Benchmarks for the key cap, refunds and the single-bucket primitive
//!
//! Run with: cargo bench --bench key_cap_and_bucket
//!
//! - `capped/tracked` is the hot path of a limiter with `max_keys` (existing key)
//! - `capped/refused` and `capped/overflow` are the at-cap paths for a new key
//! - `uncapped/tracked` is the same check without a cap, for comparison
//! - `check_then_refund` is a check followed by a refund of its token
//! - `bucket/check` is one GCRA bucket without the key map

use criterion::{criterion_group, criterion_main, Criterion};
use std::hint::black_box;
use tokio_rate_limit::clock::{Clock, TokioClock};
use tokio_rate_limit::{Bucket, KeyLimitPolicy, RateLimiter};

fn key_cap(c: &mut Criterion) {
    let mut group = c.benchmark_group("key_cap");

    let uncapped = RateLimiter::builder()
        .requests_per_second(1_000_000)
        .burst(1_000_000)
        .build()
        .unwrap();
    group.bench_function("uncapped/tracked", |b| {
        b.iter(|| black_box(uncapped.check(black_box("test-key"))));
    });

    let capped = |policy| {
        let limiter = RateLimiter::builder()
            .requests_per_second(1_000_000)
            .burst(1_000_000)
            .max_keys(1)
            .key_limit_policy(policy)
            .build()
            .unwrap();
        let _ = limiter.check("test-key");
        limiter
    };

    let refusing = capped(KeyLimitPolicy::Refuse);
    group.bench_function("capped/tracked", |b| {
        b.iter(|| black_box(refusing.check(black_box("test-key"))));
    });
    group.bench_function("capped/refused", |b| {
        b.iter(|| black_box(refusing.check(black_box("other-key"))));
    });

    let sharing = capped(KeyLimitPolicy::SharedOverflow);
    group.bench_function("capped/overflow", |b| {
        b.iter(|| black_box(sharing.check(black_box("other-key"))));
    });

    group.finish();
}

fn refund(c: &mut Criterion) {
    let limiter = RateLimiter::builder()
        .requests_per_second(1_000_000)
        .burst(1_000_000)
        .build()
        .unwrap();
    c.bench_function("refund/check_then_refund", |b| {
        b.iter(|| {
            let decision = limiter.check(black_box("test-key"));
            black_box(limiter.refund(black_box("test-key"), 1));
            black_box(decision)
        });
    });
}

fn bucket(c: &mut Criterion) {
    let clock = TokioClock::new();
    let bucket = Bucket::new(1_000_000, 1_000_000);
    c.bench_function("bucket/check", |b| {
        b.iter(|| black_box(bucket.check(black_box(clock.now()))));
    });
}

criterion_group!(benches, key_cap, refund, bucket);
criterion_main!(benches);
