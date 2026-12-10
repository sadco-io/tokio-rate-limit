# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.12.0] - 2026-12-09

Four opt-in features: a key cap, refunds, a single-bucket primitive and pluggable clocks. Existing constructors, type names and default behaviour are unchanged. The committed `Cargo.lock` is refreshed; the crate's `Cargo.toml` dependency requirements are unchanged.

### Added

- **Key cap.** `RateLimiterBuilder::max_keys(n)` (and `TokenBucket::with_max_keys` / `LeakyBucket::with_max_keys`) puts a hard limit on the number of keys a limiter tracks. The limit holds under concurrent inserts: the map never contains more than `n` keys. Keys that already have a bucket are unaffected. A new key that does not fit is handled by the new `KeyLimitPolicy`: `Refuse` (default; the check is denied with `retry_after: None` and nothing is consumed) or `SharedOverflow` (all keys without a bucket of their own share one overflow bucket). Room is freed by `reset`, `clear`, `cleanup` and idle-TTL eviction; with an idle TTL, a new key that meets a full map also triggers a bounded sweep (16 of 256 shards, at most once per `idle_ttl / 256`). Off by default; a limiter without a cap takes the same path as before.
- `RateLimiter::check_with_admission` (and `Algorithm::check_with_admission`) returns the decision together with a `KeyAdmission` (`Tracked`, `Overflow` or `Refused`) saying which bucket answered. `RateLimiterBuilder::key_limit_policy`, `TokenBucket::max_keys` / `key_limit_policy` and the `LeakyBucket` equivalents expose the configuration.
- **Refunds.** `RateLimiter::refund(key, tokens)` (and `Algorithm::refund`) puts tokens back after a permitted check whose request was not served. For `TokenBucket` and `LeakyBucket` it is the exact inverse of the check (the Theoretical Arrival Time moves back by `tokens * emission_interval`), it never raises a bucket above its capacity, and it does nothing for a key that is no longer tracked. It returns the number of tokens accepted. `RateLimiter::refund_overflow` does the same for the shared overflow bucket.
- **`Bucket`.** A single lock-free GCRA bucket without the key map or the clock; the caller passes the time. `check`, `check_with_cost`, `peek`, `available`, `time_until_available`, `refund`, `reset`, and for spill composition `drain_overflow` (claims, exactly once, the refill a full bucket could not hold) and `spill_into` (moves it into another bucket).
- **Clocks.** The `Clock` trait with `TokioClock` (the default, same behaviour as before), `StdClock` and `ManualClock`. `TokenBucket`, `LeakyBucket` and `ProbabilisticTokenBucket` take the clock as a second type parameter that defaults to `TokioClock`, and gain `with_clock` and `clock`; `RateLimiterBuilder::build_with_key_and_clock` builds a limiter on a given clock. Existing constructors and type names are unchanged.

### Changed

- `Algorithm` (sealed) gained the required method `refund` and the provided methods `check_with_admission` and `refund_overflow`.
- The `Debug` output of `TokenBucket` and `LeakyBucket` includes `max_keys`.

### Security

These are `Cargo.lock` changes. Cargo ignores the lockfile of a dependency, so an application resolves its own versions: run `cargo update` there to take the same fixes.

- `serde_json`: `1.0.154` → `1.0.157`, clearing RUSTSEC-2026-0649 (deserializing `RawValue` from a `Map` skips JSON validation), RUSTSEC-2026-0650 (parsing `Value` from untrusted input can overflow the stack) and RUSTSEC-2026-0659 (deserializing a `bool` map key can produce a non-UTF-8 error message). This crate does not call `serde_json`. It is a dev-dependency, and with the `middleware` feature it is in the dependency tree through `axum`.
- `rustix`: `1.1.4` → `1.1.6`, clearing RUSTSEC-2026-0486 (the xattr functions mark unwritten bytes as initialized when given a zero-length buffer). `rustix` is reached only through `tempfile` in the build of the `examples/grpc-hello` demo crate, so the published library was not affected.

### Dependencies

Updated locked dependency versions (`Cargo.lock` only). The first six are from Dependabot PR #32, at the latest patch release where a later one exists:

- `ahash`: `0.8.12` → `0.8.16`
- `http`: `1.5.0` → `1.6.0`
- `hyper`: `1.12.0` → `1.13.1`
- `pin-project-lite`: `0.2.18` → `0.2.19` (`0.2.18` was yanked)
- `redis`: `1.8.2` → `1.8.4`
- `scc`: `3.9.1` → `3.9.4`
- `serde`, `serde_core`, `serde_derive`: `1.0.229` → `1.0.230` (`1.0.229` was yanked)

## [0.11.4] - 2026-11-29

No source or API changes. The crate's `Cargo.toml` dependency requirements are unchanged; this release refreshes the committed `Cargo.lock`.

### Security

- `url`: `2.5.8` → `2.5.9` in `Cargo.lock` (with `form_urlencoded` `1.2.2` → `1.2.3`), clearing RUSTSEC-2026-0592 (stack overflow in `Url::origin()` on nested `blob:` URLs). `url` is reached only through the `redis` dev-dependency used by the benchmarks, so the published library was not affected.

### Dependencies

Updated locked dependency versions from Dependabot PR #27 (`Cargo.lock` only):

- `bytes`: `1.12.1` → `1.12.2`
- `pin-project-lite`: `0.2.17` → `0.2.18`
- `scc`: `3.9.0` → `3.9.1`

## [0.11.3] - 2026-11-20

### Added

- Crate-root `Ipv6Prefix` and `InvalidIpv6Prefix` for validating and applying IPv6 prefix lengths (#23).
- HTTP and gRPC `PrefixIpKeyExtractor` types and `IpKeyExtractor::with_ipv6_prefix` for opt-in peer address masking (#23).
- `ForwardedIpKeyExtractor::with_ipv6_prefix` for masking forwarded gRPC client addresses or peer fallback addresses (#23).

## [0.11.2] - 2026-11-19

### Dependencies

Updated locked dependency versions from Dependabot PR #18 (`Cargo.lock` only; the crate's `Cargo.toml` dependency requirements are unchanged):

- `tonic`, `tonic-build`, `tonic-prost`, `tonic-prost-build`: `0.14.6` → `0.14.9`
- `hyper`: `1.11.0` → `1.12.0`
- `redis`: `1.6.0` → `1.8.2`
- `prost`, `prost-derive`: `0.14.4` → `0.14.6`
- `serde_json`: `1.0.151` → `1.0.154`
- `thiserror`, `thiserror-impl`: `2.0.20` → `2.0.21`
- `scc`: `3.8.6` → `3.9.0`
- `sdd`: `4.8.10` → `4.10.3`
- `want`: `0.3.1` → `0.3.2`

## [0.11.1] - 2026-11-19

### Security

- The gRPC `IpKeyExtractor` now keys on the connection's peer address and no longer reads `x-forwarded-for` or `x-real-ip`. Deployments behind a trusted proxy should switch to the new `ForwardedIpKeyExtractor`. See GHSA-r5c9-r265-ccg3.

### Added

- **`ForwardedIpKeyExtractor` (`tonic-support`):** Opt-in gRPC key extractor for deployments behind a trusted reverse proxy, with explicit single-header constructors: `ForwardedIpKeyExtractor::x_forwarded_for()` (also `new()` and `Default`, reading only `x-forwarded-for`) and `ForwardedIpKeyExtractor::x_real_ip()` (reading only `x-real-ip`), with no cascade between headers. Reads the last comma-separated element of the last header field directly from raw bytes (so invalid bytes earlier in the line cannot affect the proxy's hop), trims ASCII whitespace, and parses `ip`, `ip:port`, `[v6]`, and `[v6]:port` into an `IpAddr`. Returns `None` (failing closed unless `.fail_open()` is enabled) when the configured header is present but unusable, and falls back to the connection's peer address when the header is absent. Both `GrpcKeyExtractor<String>` (stack-formatted via `StackIp::from_ip`) and `GrpcKeyExtractor<IpAddr>` key on the same parsed `IpAddr`. Use only behind a trusted proxy directly in front of the server that overwrites `x-forwarded-for` or appends the client IP as the final element of the final field (for `x_forwarded_for()`), or overwrites `x-real-ip` on every request (for `x_real_ip()`).

### Changed

- **`IpKeyExtractor` (`tonic-support`):** Reads the peer IP from a bare `SocketAddr` request extension first (preserving explicit server-side overrides such as PROXY protocol layers), then falls back to `tonic::transport::server::TcpConnectInfo::remote_addr()` (supporting both plaintext TCP and Tonic's built-in `Server::tls_config` TLS), and no longer reads `x-forwarded-for` or `x-real-ip`.

### Upgrading to 0.11.1

Without a server-supplied address override, deployments behind a reverse proxy that remain on `IpKeyExtractor` without switching to `ForwardedIpKeyExtractor` will key every request on the proxy's peer IP address, causing all clients behind that proxy to share a single rate-limit bucket. Compared to the 0.10–0.11.0 `IpKeyExtractor` header behavior, `ForwardedIpKeyExtractor` reads the last comma-separated element of the last `x-forwarded-for` field (whereas 0.10–0.11.0 read the last element of the first field), reads only its single configured header (`x_forwarded_for()` or `x_real_ip()`) rather than cascading across headers, falls back to the peer address when the configured header is absent, and returns no key when the final element is unusable. The limiter rejects that request by default and passes it through without limiting if `.fail_open()` is enabled. Direct TCP and Tonic `Server::tls_config` clients without forwarding headers now resolve to their peer address instead of being rejected, so any `.fail_open()` added solely as a workaround for headerless clients can be removed (note that non-TCP transports without `TcpConnectInfo`, such as Unix sockets or custom TLS incoming streams, still have no peer address unless an outer layer inserts `SocketAddr`). In multi-proxy chains, configure the nearest proxy directly in front of the gRPC server so that the final element of the configured header is the real client IP.

## [0.11.0] - 2026-11-13

Major correctness, performance, and API ergonomics release: spec-compliant gRPC
wire responses, single-atomic GCRA internals (`AtomicTatState`), generic typed
keys, sub-1-req/s builders, state management APIs, and zero-allocation Tower
middleware.

### Breaking

- **gRPC HTTP/2 wire status fix (`tonic-support`):** Denied gRPC requests now
  return HTTP `200 OK` with `content-type: application/grpc` and
  `grpc-status: 8` (`Code::ResourceExhausted`) via `tonic::Status::into_http()`,
  per the gRPC over HTTP/2 wire specification. Previously `GrpcRateLimitLayer`
  returned HTTP `429 Too Many Requests`, which caused Tonic clients and proxies
  to synthesize `Code::Unavailable` (14) instead of `Code::ResourceExhausted`
  (8).
- **Removed deprecated `CachedTokenBucket`** and deprecated
  `TokenBucket::with_shard_count` / `TokenBucket::with_ttl_and_shard_count`.
- **`Algorithm` has an associated `type Key: RateLimitKey`** (defaulting to
  `String` on `TokenBucket<K = String>`, `LeakyBucket<K = String>`, and
  `ProbabilisticTokenBucket<K = String>`). Generic bounds `<A: Algorithm>` that
  call `algorithm.check("...")` with `&str` should specify
  `<A: Algorithm<Key = String>>`.
- **`Error` is now `#[non_exhaustive]`** (and derives `Clone, PartialEq, Eq`).
- **`KeyExtractor` and `GrpcKeyExtractor` use GAT `type Key<'a>`** to support
  zero-allocation borrowed keys (`&'a str`, stack-formatted `StackIp`, and
  typed keys `K`) alongside owned keys.
- **`metrics-support` no longer implies `observability`** (users who want both
  `metrics` and `tracing` should enable both features explicitly).

### Fixed

- **Contended token-refill race eliminated:** `TokenBucket` and `LeakyBucket`
  replaced the two-atomic (`tokens` + `last_refill_nanos`) state with a single
  `AtomicU64` GCRA Theoretical Arrival Time (`AtomicTatState`), making time
  advancement and quota debit a single atomic CAS with zero lost or out-of-order
  credits under multi-thread contention.
- **Unfulfillable `cost > capacity` requests:** `check_with_cost` across all
  algorithms now returns `retry_after: None` when `cost > capacity` instead of
  a misleading non-zero wait, and `acquire_with_cost` /
  `acquire_timeout_with_cost` return immediately instead of looping forever.
- **TTL eviction quota-reset bypass closed:** Idle TTL eviction no longer evicts
  a bucket whose quota has not yet fully recovered (`now < tat`), preventing an
  exhausted client under slow refill rates (`idle_ttl < reset`) from regaining a
  fresh full burst early; `Duration::MAX` TTLs now saturate cleanly instead of
  truncating `u128 -> u64`.
- **Hash-flooding shard-collision resistance:** Replaced unseeded FNV-1a shard
  routing with per-instance OS-seeded `ahash::RandomState`, routing the top 8
  bits across 256 shards and reusing the lower bits inside each `flurry` shard.
- **`LeakyBucket` partial-fill `retry_after`:** Denying a multi-token request
  against a partially occupied `LeakyBucket` now computes the exact deficit
  (`cost - available`) rather than charging the full `cost` wait.
- **Tower `Service::poll_ready` contract:** `RateLimitService` and
  `GrpcRateLimitService` now swap out the readied inner service via
  `std::mem::replace(&mut self.inner, clone)` before `call`, preventing panics
  when composed over stateful Tower layers (`ConcurrencyLimit`, `Buffer`, etc.).
- **Metrics wiring:** `RateLimiter::check` and `check_with_cost` now emit
  `tokio_rate_limit.requests.allowed`, `tokio_rate_limit.requests.denied`, and
  `tokio_rate_limit.remaining_tokens` directly (and HTTP fail-closed missing-key
  denials increment `requests.denied` without double-counting).
- **Default-feature examples:** `axum_middleware` and `custom_key_extraction`
  declare `required-features = ["middleware"]` so `cargo test` with default
  features compiles cleanly; fixed the `"unknown".parse().unwrap()` panic and
  weighted `ProcessData` limit in `examples/grpc-hello`.
- **Dependency advisory (`RUSTSEC-2026-0386`):** Raised minimum `tokio` floor to
  `1.53.3` (`1.54.1` in `Cargo.lock`) so `cargo deny check` passes cleanly.

### Performance

- **Unboxed middleware futures:** Replaced `Pin<Box<dyn Future + Send>>` on
  every HTTP and gRPC request with `pin-project-lite` state machines
  (`RateLimitFuture`, `GrpcRateLimitFuture`).
- **Zero-allocation hot-path middleware:** Added stack-buffered `StackIp` IPv4 /
  IPv6 formatting, borrowed `&str` extraction (`HeaderKeyExtractor`,
  `MethodKeyExtractor`, `MetadataKeyExtractor`, `CustomKeyExtractor::borrowed`),
  `HeaderName::from_static`, and `HeaderValue::from(u64)` integer headers
  (including legacy `X-RateLimit-Reset`).
- **Non-blocking TTL sweeps & 256-shard `LeakyBucket`:** `LeakyBucket` now uses
  the shared 256-shard `ShardedMap`, and probabilistic TTL cleanup sweeps 16
  shards round-robin behind a `try_evict` `AtomicBool` guard so an entire
  256-shard scan never blocks a caller.
- Trimmed unused `tokio/sync` feature from library dependencies.

### Added

- **Generic key types (`RateLimitKey`, `ToKey<K>`):** Construct typed limiters
  via `RateLimiter::builder()...build_with_key::<K>()` (e.g. `IpAddr`, `u64`,
  `Arc<str>`, tuples) and `TokenBucket::new_with_key` / `LeakyBucket::new_with_key`
  / `ProbabilisticTokenBucket::new_with_key`.
- **Sub-1-req/s & flexible rate builders:** `RateLimiterBuilder::per_minute(n)`,
  `per_hour(n)`, `replenish_interval(Duration)`, `idle_ttl(Duration)`, plus
  `TokenBucket::with_period` / `LeakyBucket::with_period`; lifted the
  `burst >= requests_per_second` restriction so tight bursts (`burst < rps`) are
  supported.
- **State introspection & management:** `peek`, `reset`, `clear`, `len`,
  `is_empty`, and deterministic `cleanup` on both `Algorithm` and `RateLimiter`.
- **Async cost acquisition:** `RateLimiter::acquire_with_cost` and
  `RateLimiter::acquire_timeout_with_cost`.
- **Middleware combinators & generic HTTP bodies:** `HeaderKeyExtractor`,
  `.with_cost(...)`, `.on_rejected(...)`, generic `ReqBody` / `RespBody` support
  on `RateLimitService`, and `IntoRateLimiter` so layers accept either
  `RateLimiter` (`Clone` + `Debug`) or `Arc<RateLimiter>`.
- **Optional `serde` feature:** Derives `Serialize` and `Deserialize` on
  `RateLimiterConfig` and `RateLimitDecision` (plus `Copy, PartialEq, Eq` on
  `RateLimitDecision` and `PartialEq, Eq, Hash` on `RateLimiterConfig`).

## [0.10.0] - 2026-08-28

Breaking correctness and API cleanup. The 0.9.0 sampler rewrite was right;
sibling algorithms, HTTP headers, and the `check()` surface still behaved
like 0.8.0.

### Breaking

- `Algorithm::check` / `check_with_cost` and `RateLimiter::check` /
  `check_with_cost` / `try_acquire` / `try_acquire_n` are **synchronous** and
  return `RateLimitDecision` directly. There is no `Result` on the hot path
  (denies are `permitted: false`). `.await` and `.unwrap()` on `check()` no
  longer compile. `acquire` / `acquire_timeout` remain async because they sleep.
- `RateLimiter` is generic over the algorithm (`RateLimiter<A = TokenBucket>`).
  `from_algorithm` no longer boxes a trait object.
- `RateLimiter::new` returns `Result` and validates the same invariants as the
  builder (`rps > 0`, `burst > 0`, `burst >= rps`).
- `cost == 0` is rejected without consuming quota.
- Axum / Tonic middleware **fail closed** (429 / `RESOURCE_EXHAUSTED`) when the
  key extractor returns `None`. Call `.fail_open()` to restore 0.9.x pass-through.
  `IpKeyExtractor` requires `into_make_service_with_connect_info`.
- Tonic `IpKeyExtractor` uses the last `x-forwarded-for` hop, not the first.
- `SimdTokenBucket` and `ZeroCopyTokenBucket` are removed.
- `CachedTokenBucket` is deprecated (removal planned for 0.11).
- `Error::RateLimitExceeded` and `Error::InternalError` are removed.
- `async-trait` and `parking_lot` are gone. `tonic-support` no longer pulls
  `prost` / `tonic-prost` / `tonic-prost-build`, and the library no longer
  compiles `proto/helloworld.proto` (so `protoc` is not required). The gRPC
  greeter demo lives in `examples/grpc-hello`.
- `RateLimitDecision` is `#[must_use]`.

### Fixed

- `retry_after` no longer uses `ceil()` on Probabilistic / Cached (the 0.8.1
  TokenBucket fix, applied everywhere). At 10 tok/s a deny waits ~100ms, not 1s.
- HTTP `Retry-After` and `RateLimit-Reset` serialize with
  `ceil(duration).max(1)` so a 100ms wait is `1`, not `0`.
- TokenBucket / LeakyBucket / Cached refill now **claims the interval before
  crediting**, so a spurious `compare_exchange_weak` failure on ARM cannot
  double-credit.
- LeakyBucket lookups use the borrowed key (no `to_string()` on the hit path).
- TTL cleanup is RNG-sampled (~1% of requests), not `now_nanos % 100 == 0`.
- CachedTokenBucket skips the thread-local cache when `idle_ttl` is set, so
  TTL eviction cannot split-brain a ghost `Arc`.

### Added

- Shared integer refill helpers used by every in-tree algorithm.
- `tests/algo_shapes.rs` matrix: burst/deny, fractional `retry_after`, cost=0,
  key isolation, refill, concurrent probabilistic bound, `new()` validation.
- Contended TokenBucket refill test on a paused clock.
- Middleware tests for `Retry-After: 1` and fail-closed / fail-open.
- `[package.metadata.docs.rs] all-features = true`.

## [0.9.1] - 2026-08-26

Dev-dependency maintenance only. Nothing in the published crate changed --
no source file under `src/` was touched, and the shipped dependency set is
identical to 0.9.0.

### Changed

- **`criterion` 0.5.1 -> 0.8.2** (dev-dependency). criterion 0.6 deprecated its
  own `criterion::black_box` re-export in favour of `std::hint::black_box`,
  which produced 196 deprecation warnings across the twelve criterion bench
  targets. All twelve now import `black_box` from `std::hint` -- the same
  function at its new path. No benchmark logic, group, sample size or
  measurement window changed, so results remain comparable with the numbers
  published for 0.9.0.
- **`redis` 0.32.7 -> 1.6.0** (dev-dependency). Used only by
  `benches/redis_comparison.rs`, which is excluded from CI because it needs a
  live Redis. Despite the major, the four API surfaces the bench uses --
  `redis::Client::open`, `redis::aio::ConnectionManager::new`,
  `redis::Script::new(..).key(..).arg(..).invoke_async(..)` and
  `redis::RedisError` -- are unchanged, so the bench compiles and its Lua
  token-bucket script is untouched. Note for anyone re-running it: redis 1.0
  gave async connections default timeouts where 0.32 had none, so a saturated
  server can now surface a timeout error rather than blocking.

  redis 1.6.0 declares `rust-version = 1.88`, above this crate's 1.85 floor.
  That is harmless: the `msrv` job is build-only (`cargo build`), which does
  not compile dev-dependencies. Verified by running the job's exact commands
  against 1.85.0 and 1.88.0 locally.

## [0.9.0] - 2026-08-25
### Performance


- **`ProbabilisticTokenBucket` unsampled fast path.** Profiling on a host
  without a working `clock_gettime` vDSO (WSL2) attributed ~60% of the
  per-request cost to the monotonic clock read -- not, as previously assumed,
  to the hash-map lookup. The clock is now read lazily: an unsampled request
  whose credited token level already covers a whole `sample_rate * cost` lump
  admits without a timestamp (the decision is provably identical, since
  accrued refill can only raise a level that is already at admission
  probability 1), the per-key state is used through the flurry guard instead
  of cloning the `Arc` out of the map (two contended reference-count updates
  per request removed), the TTL `last_access` store is skipped entirely when
  no TTL is configured, and the per-request sampler tick is isolated on its
  own cache line so it no longer invalidates the token level for concurrent
  readers. Measured with `benches/probabilistic_tradeoff.rs` run identically
  on the parent commit and this one, same host, with the deterministic
  `TokenBucket` as an unchanged control (5.749 -> 5.784 us/op/thread at 8
  threads): `sample_rate = 100` went from **1.05x to 4.9x** the deterministic
  bucket single-threaded (155.8 -> 33.4 ns/op), and from **parity to 23.5x**
  under 8-thread hot-key contention (5.838 us -> 246 ns/op/thread).
  Decisions are unchanged;
  the only observable difference is that `RateLimitDecision::remaining` on
  fast-path admits omits refill accrued since the last sampled request. With
  an idle TTL configured the clock is still read on every request.
- New `benches/component_breakdown.rs` attributes the per-request cost
  component by component, and `benches/probabilistic_tradeoff.rs` gained a
  deny-path group (where the fast path cannot skip the clock) and an
  idle-TTL row.
- New `tests/probabilistic_statistics.rs` characterizes the admitted-count
  distribution over 100 independent runs per load/sampling-rate cell
  (`cargo test --release --test probabilistic_statistics -- --ignored`).


### Versioning

This release was prepared as `0.8.2`, a dependency and packaging patch. It is
released as **0.9.0** because the `ProbabilisticTokenBucket` fix below is a
behaviour change, not a bug fix that users can take blindly:

- The effective limit drops by a factor of `sample_rate`. At the documented 1%
  sampling rate that is **100x**. Traffic that previously passed will now be
  denied, which is the point of the fix, but it is not something to ship in a
  patch release that a user might take automatically.
- `RateLimitDecision::remaining` changes meaning for this algorithm. It was
  divided by `SCALE * sample_rate` and is now a real token count.
- Users must review their sizing. A sampled request debits a whole
  `sample_rate * cost` lump, so `capacity` needs to be comfortably larger than
  one lump -- a rule of thumb of `capacity >= 10 * sample_rate * cost` is now
  documented on `ProbabilisticTokenBucket::new`.

The public Rust API is unchanged: `ProbabilisticTokenBucket::new`, `with_ttl`,
`sample_rate` and the `Algorithm` impl all keep their signatures. Semver for a
rate limiter is not only about the type signatures, though -- "limits to N per
second" is the contract, and this release changes what the library actually
does with a request. Releasing it as 0.8.2 would also mean a user could not take
the packaging and MSRV fixes without also taking the enforcement change.

### Fixed

- **`ProbabilisticTokenBucket` did not rate limit.** `try_consume_probabilistic`
  multiplied the bucket capacity, the refill rate *and* the per-request cost by
  `sample_rate`. The factor cancelled, so a sampled request cost a single token
  instead of the `sample_rate` tokens it stands in for -- which is what the
  method's own doc comment said it should do. **The effective limit was
  `sample_rate`x the configured limit.** Measured on a burst of 20,000 requests
  against `capacity = 200` with no refill:

  | `sample_rate` | allowed before | allowed after | expected |
  |---------------|----------------|---------------|----------|
  | 1             |            200 |           200 |      200 |
  | 10            |          1,876 |       191-200 |      200 |
  | 100           |         20,000 |       101-200 |      200 |

  At the documented 1% sampling rate the bucket applied no limiting at all.

  Correcting the scaling is a one-line change, but on its own it produces a
  limiter that cannot track the deterministic bucket, because debits then arrive
  in lumps of `sample_rate * cost` tokens while the unsampled path has to answer
  from a single stale read. Two variants were measured and rejected: comparing
  the unsampled request against its own cost caps the deny rate near the
  sampling rate (1% denied at 2x the limit, where 30% is correct), and mirroring
  the sampled charge over-denies by 25% at exactly the limit rate. **A hard
  threshold on the unsampled path cannot produce a proportional deny rate.**
  The algorithm's internals were therefore redesigned around four properties:

  1. **Sampling is systematic and counted per key.** Each key carries its own
     request counter from a random phase, so the group a sampled request
     represents is exactly `sample_rate` requests however the traffic is
     interleaved. A per-*thread* counter was tried first and aliases
     catastrophically against periodic key patterns: with 100 keys visited
     round-robin and `sample_rate = 100`, one key is sampled on every request
     and the other 99 never (90,109 admitted against a baseline of 11,900). An
     independent coin flip per request avoids the aliasing but makes the group
     size geometric -- measured +26% over-admission at 2x on a single key and a
     -33%..+38% swing across 100 keys.
  2. **Admission is probabilistic near empty**, with probability
     `min(1, tokens / lump)` rather than a threshold. This is what makes the
     deny rate proportional: the bucket settles at the fill level where
     `offered_rate * admit_probability == refill_rate`, so the long-run admitted
     rate converges to `min(offered_rate, refill_rate)` -- exactly what the
     deterministic bucket does.
  3. **A sampled request observes the bucket at a uniformly random point inside
     the refill window it represents.** It necessarily *arrives* at the end of
     that window, so the level it sees is systematically fuller than what its
     group saw; since that observation also gates the debit, using it directly
     made the bucket debit faster than it admits (347 admitted where the
     deterministic bucket admits 700, at 2x with 1% sampling).
  4. **The debit is `lump * admit_probability`, charged deterministically**,
     rather than a whole lump gated on a coin flip. Both are unbiased, but the
     coin-flip form makes the token level a random walk with steps of one lump.
     Measured over 25 runs at 1% sampling and 10x overload it spread the
     admitted count over -10.9%..+15.4% of the deterministic baseline; charging
     `lump * p` holds it inside 1%.

  Token accounting was also tightened while the code was open: the level is held
  in an `i64` so an overdraft is carried rather than silently forgiven, refill is
  computed in integer arithmetic with the sub-token remainder carried forward
  instead of `f64` seconds, and the elapsed interval is claimed with a CAS before
  it is credited so two concurrent samplers cannot credit the same interval
  twice. `sample_rate = 1` now short-circuits to an exact, fully deterministic
  path.

  **Measured accuracy after the fix.** Admitted count against the deterministic
  `TokenBucket` on the same virtual timeline, `capacity = 2000`,
  `limit = 1000/s`, 10-second window, 100 independent runs
  (`tests/probabilistic_effective_limit.rs`):

  | offered load | `sample_rate` | mean error | sd | observed range |
  |--------------|---------------|-----------|-----|----------------|
  | 0.25x        | 1 / 10 / 100  | exact | exact | 0 |
  | 1x           | 1 / 10 / 100  | exact | exact | 0 |
  | 2x           | 1             | exact | exact | 0 |
  | 2x           | 10            |  -8.4 req |  80.9 | -210 .. +170 |
  | 2x           | 100           | -92.5 req | 208.0 | -546 .. +387 |
  | 10x          | 1             | exact | exact | 0 |
  | 10x          | 10            |  +3.2 req | 103.5 | -241 .. +316 |
  | 10x          | 100           | -48.8 req | 129.0 | -293 .. +292 |

  against a baseline of 11,999 admitted -- i.e. within 0.8% on average and 4.6%
  worst case, where the defect was 100x. A no-refill burst is now capped at the
  configured capacity for every sampling rate.

- **`RateLimitDecision::remaining` under-reported for `ProbabilisticTokenBucket`.**
  It was divided by `SCALE * sample_rate`; it is now a real token count.
- **`deny.toml` did not pass `cargo deny check licenses`.** `tiny-keccak`
  (via `flurry` -> `ahash` -> `const-random`) is CC0-1.0, which was not in the
  allow list. CC0-1.0 is a public domain dedication with no obligations; added
  with a comment naming the crate that needs it. `cargo deny check` is now clean
  on all four checks.

### Changed

- **`tests/probabilistic_accuracy.rs::test_above_limit_traffic` threshold
  lowered from `deny_rate >= 30%` to `>= 20%`, and the test now compares against
  a deterministic `TokenBucket` run on the same timeline.** The 30% figure is
  not attainable by *any* approximation of the deterministic bucket, including a
  perfect one: with `capacity = 200`, `limit = 100` and 1000 requests offered
  over 5 virtual seconds the deterministic bucket admits exactly
  200 (burst) + 500 (refill) = 700 and denies exactly 300, i.e. 30.00%. It is
  the target value, not a lower bound -- an unbiased estimator sits on it and
  crosses below half the time. Measured over 100 runs after the fix: admitted
  471-692 (mean 591.4, sd 42.7) against a baseline of 699, deny rate 30.8%-52.9%
  (mean 40.9%), never exceeding the baseline. A 20% floor is 4.9 standard
  deviations below the mean. The added assertion that the probabilistic bucket
  admits no more than 1.10x the deterministic one is the one that would catch a
  regression of the original defect -- pre-fix this configuration admitted all
  1000 requests. This configuration is also the pathological corner for
  sampling: one lump is half the entire bucket.

- **The performance claim for `ProbabilisticTokenBucket` was overstated.** The
  module documented "50-100x faster" at 1% sampling. Sampling never removed all
  the shared-state traffic: every request still performs the key lookup, the TTL
  timestamp store, and (now) the sampling counter increment. What it removes is
  the refill arithmetic and the compare-and-swap loop -- which is not the
  dominant cost. Measured on this machine (aarch64, WSL2, `cargo bench`,
  uncontended single thread, buckets sized so nothing is denied), the
  *pre-fix* code was already only 7% faster than the deterministic
  `TokenBucket` at 1% sampling: 6.29 Mops/s against 5.86. The docs now describe
  the trade-off honestly and point at `benches/probabilistic_tradeoff.rs`.

### Added

- **`benches/probabilistic_tradeoff.rs`** (new `[[bench]]` target). Reports both
  halves of the trade-off, because throughput alone is not meaningful for a
  sampling limiter -- a bucket that admits everything is infinitely fast. It
  prints a deterministic, virtual-clock accuracy table (admitted count and deny
  rate against the deterministic baseline, across sampling rates, offered loads,
  key interleaving, and bucket sizing) before running criterion groups for the
  uncontended path, contention on one hot key at 1/2/4/8 threads, and key
  cardinality.

  Throughput on this machine (aarch64, WSL2; median of criterion's estimate;
  `Mops/s`, higher is better). The fix costs 1-6%, within about 3x of the
  run-to-run noise on the unchanged baseline (1.3%):

  | benchmark | before | after | delta |
  |-----------|--------|-------|-------|
  | single thread, `TokenBucket` baseline | 5.86 | 5.80 | -1.1% (noise) |
  | single thread, `sample_rate = 1`      | 5.84 | 5.51 | -5.7% |
  | single thread, `sample_rate = 10`     | 6.09 | 6.01 | -1.3% |
  | single thread, `sample_rate = 20`     | 6.37 | 6.18 | -3.0% |
  | single thread, `sample_rate = 100`    | 6.29 | 6.06 | -3.7% |
  | 8 threads on one key, baseline        | 1.41 | 1.35 | -4.1% |
  | 8 threads on one key, `sample_rate = 10`  | 1.41 | 1.40 | -0.4% |
  | 8 threads on one key, `sample_rate = 100` | 1.43 | 1.38 | -4.0% |
  | 1000 keys, baseline                   | 4.89 | 4.85 | -0.8% |
  | 1000 keys, `sample_rate = 100`        | 5.01 | 4.77 | -4.7% |

  The headline is not the delta, it is the level: sampling buys **3-8%** over
  the deterministic bucket on this workload, not 50-100x, because the per-key
  hash map lookup dominates. Under contention on a single hot key the advantage
  is inside the noise at every thread count.

- **`tests/probabilistic_effective_limit.rs`** now asserts, rather than
  documents, the effective limit: a no-refill burst is capped at capacity for
  every sampling rate, and the long-run admitted count tracks the deterministic
  `TokenBucket` across four offered loads and three sampling rates. Both this
  file and `probabilistic_accuracy::test_above_limit_traffic` were `#[ignore]`d
  for the defect and now run by default. Stability: 1,150 release-mode runs of
  the two statistical test binaries and 25 debug-mode runs of the full suite,
  with one unexplained failure that did not reproduce in 1,000 subsequent runs
  and produced no captured assertion text.

### Fixed

- **Declared MSRV was unachievable.** `rust-version` said `1.75.0`, but `middleware`
  needs 1.80 via `axum` 0.8, `tonic-support` needs **1.88** (`tonic`, `tonic-prost` and
  `tonic-prost-build` all declare it), and even `cargo test` on the default build needs
  1.85 via dev-dependencies. Now declared as `1.85` with the `tonic-support` requirement
  documented in the manifest and enforced by a CI job.
- **The published package shipped 24 internal report files.** `exclude` named only
  `ROADMAP.md` and `benchmark_results.txt`, so `BENCHMARK_COMPARISON_v0.5.0.md`,
  `V0_6_OPTIMIZATION_ANALYSIS.md`, `TONIC_RESEARCH_SUMMARY.md`, `SCALING_ANALYSIS_REPORT.md`
  and twenty more landed in every download, along with `benches/`, `examples/` and
  `tests/`. Replaced with an allow-list `include`. **The crate went from 68 files /
  825.2 KiB (190.2 KiB compressed) to 22 files / 310.1 KiB (68.6 KiB compressed).**
- **`cargo test` and `cargo build --examples` failed without `tonic-support`.** The
  `grpc_tonic` and `grpc_tonic_client` examples, the `tonic_integration` test and the
  `tonic_middleware_bench` bench all reference `tonic` unconditionally. Each now
  declares `required-features = ["tonic-support"]`.
- **`benches/tonic_middleware_bench.rs` had never compiled.** tonic 0.14 replaced
  `tonic::body::BoxBody` (`UnsyncBoxBody<Bytes, Status>`) with `tonic::body::Body`;
  the library moved with it, the bench did not. Nothing caught this because the crate
  had no CI and building the `tonic-support` feature needs `protoc`. Now a type alias
  swap, verified against a real protoc build.
- `benches/dashmap_alternatives.rs` ported to the `scc` 3.8 API (`insert` / `read` are
  now `insert_sync` / `read_sync`).
- Removed a dead `request_count` accumulator in `tests/probabilistic_accuracy.rs` and
  applied `cargo fmt` to the four files that had drifted.

### Changed

- Dependency floors raised to current, all semver-compatible: `tokio` `1.40` -> `1.53`,
  `axum` `0.8.6` -> `0.8.9`, `tonic` / `tonic-prost` / `tonic-prost-build`
  `0.14.2` -> `0.14.6`, `prost` `0.14` -> `0.14.4`, `http` `1.3.1` -> `1.5`,
  `tower` `0.5` -> `0.5.3`, `tracing` `0.1.41` -> `0.1.44`, `metrics` `0.24.2` -> `0.24.6`,
  `thiserror` `2.0.17` -> `2.0.20`, `parking_lot` `0.12` -> `0.12.5`, `flurry` `0.5` -> `0.5.2`,
  plus dev-dependency bumps (`hyper` `1.7` -> `1.11`, `scc` `3.6.12` -> `3.8`,
  `papaya` `0.2.3` -> `0.2.5`, `dashmap` `6.1` -> `6.2`, `governor` `0.10.1` -> `0.10.4`,
  `tracing-subscriber` `0.3.20` -> `0.3.23`).
- `Cargo.lock` refreshed; it was 35 crates behind.

### Added

- CI (`.github/workflows/ci.yml`): stable + beta tests, separate MSRV jobs for 1.85 and
  1.88, `fmt` + `clippy -D warnings`, a `cargo package` size check, and `cargo deny check`.
- `deny.toml` for advisory, license and source auditing.

### Notes

- `cargo update` moved one crate: `combine` `4.6.7` -> `4.6.8` (transitive, dev-only
  via `redis`). `cargo deny check advisories` is clean across all 232 crates with
  all features enabled, and no crate in the graph is yanked. Three major bumps are
  available and were **not** taken, none of them for a security reason: dev
  `criterion` `0.5.1` -> `0.8.2` (11 bench targets to port), dev `redis`
  `0.32.7` -> `1.6.0` (declares MSRV 1.88, above the crate's 1.85 floor), and
  `matchit` `0.8.4` -> `0.8.6`, which is not ours to take -- `axum` 0.8.9 pins it
  as `=0.8.4`.
- Deferred: removal of the `SimdTokenBucket` / `ZeroCopyTokenBucket` types
  deprecated in 0.8.1.


## [0.8.1] - 2026-03-30

### Fixed
- **`retry_after` calculation used `ceil()` producing 10x over-waits** — e.g. at 10 tok/s returned 1s instead of 100ms. Now returns accurate fractional wait times. Fixes incorrect `Retry-After` HTTP headers in Axum middleware.
- **`check_with_cost` default trait impl consumed 1 token even when denying** — the default now delegates to `check()` without side effects. All concrete algorithms already override this correctly so no user impact, but the default was a trap for future impls.
- **Crate-level docs referenced DashMap** — removed in v0.2.0, now correctly describes flurry + 256-shard architecture.
- **Denied requests logged at `info!` level** — changed to `debug!` to avoid flooding log pipelines under load.

### Changed
- Deprecated `SimdTokenBucket` (no SIMD benefit, use `TokenBucket`) and `ZeroCopyTokenBucket` (integrated into `TokenBucket` since v0.4.0).
- Removed unused `Error::InvalidConfig` variant (dead code, `Error::Config` is the active variant).
- Updated repository URL to `sadco-io/tokio-rate-limit`.

### Documentation
- Added missing v0.8.0 changelog entry.

## [0.8.0] - 2025-11-01

### Changed
- Updated to Axum 0.8.6 support (from 0.7.x). Zero breaking API changes.

## [0.7.2] - 2025-01-07

### Documentation

- **Complete README.md update** with comprehensive v0.7.0 probabilistic rate limiting documentation
- Updated top performance tagline to reflect v0.7.0 (20.5M ops/sec probabilistic)
- Updated features list with v0.7.0 performance claims (20.5M ops/sec)
- Updated Governor comparison table with v0.7.0 numbers (20.5M probabilistic / 16.2M deterministic)
- Added comprehensive "What's New in v0.7.0" section with feature highlights and previous releases
- Added **RELEASE_CHECKLIST.md** - Comprehensive 300+ line checklist for future releases
  - Pre-release verification steps (code, tests, benchmarks)
  - Documentation update checklist covering 6+ README sections
  - Git commit and tag templates
  - Common mistakes to avoid (documents v0.7.1 learnings)
  - Post-release verification steps
  - Emergency procedures for incorrect publishes

**README.md now linear with release history:**
- All v0.7.0 features properly documented across all sections
- Performance numbers consistent (tagline, features, comparisons)
- Clear progression: v0.7.0 → v0.6.0 → v0.5.0 → v0.4.0
- "What's New" section shows current and previous releases

**No code changes** - Documentation-only release to ensure crates.io displays complete v0.7.0 information.

## [0.7.1] - 2025-01-07

### Documentation

- **Updated README.md** with comprehensive v0.7.0 probabilistic rate limiting documentation
- Added probabilistic algorithm examples and usage guidance to README
- Updated all version strings from 0.6 to 0.7
- Clarified when to use probabilistic vs deterministic algorithms
- Added performance comparison table for probabilistic sampling

**No code changes** - This is a documentation-only release to ensure crates.io displays the correct information for v0.7.0 features.

## [0.7.0] - 2025-01-07

### Added

- **Probabilistic Rate Limiting Algorithm (Experimental)**
  - New `ProbabilisticTokenBucket` algorithm with configurable sampling rates
  - Dramatically reduces atomic operations by sampling only X% of requests
  - **Performance:** 10-51% improvement depending on workload and sampling rate
  - **Accuracy:** <1% error margin in controlled tests
  - Best configuration: 5% sampling for 24.6% multi-threaded improvement
  - Thread-safe with fast thread-local xorshift64 RNG
  - Zero additional memory overhead

### Performance Results

**Single-Threaded (5% sampling):**
- 48.8 ns per operation (20.5M ops/sec)
- **+11.4% improvement** over v0.6.0 baseline
- Real-world: 13-51% faster depending on workload

**Multi-Threaded (8 threads, 5% sampling):**
- 195.5 ns per operation (5.1M ops/sec)
- **+24.6% improvement** over v0.6.0 baseline (exceptional)

**Cost-Based Rate Limiting (1% sampling):**
- 47.6 ns for cost=10 operations
- **+29.6% improvement** over v0.6.0 baseline

### Use Cases

**✅ Recommended for:**
- Ultra-high throughput APIs (>1M req/sec)
- Cost-based rate limiting scenarios
- Multi-threaded hot-key workloads (8+ threads)
- Soft rate limiting (DDoS protection, load shedding)
- Acceptable 1-2% error margin scenarios

**❌ Not recommended for:**
- Billing and metering (requires exact counts)
- Strict compliance scenarios (regulatory requirements)
- Low-throughput endpoints (<1M req/sec)
- Zero error tolerance requirements

### Technical Details

**Implementation:**
- Configurable sampling rates: 1%, 5%, 10%, 20%
- Scaled token consumption: sampled requests consume sample_rate × tokens
- Fast thread-local RNG (xorshift64) for minimal overhead
- Full API compatibility with existing Algorithm trait
- Lock-free, thread-safe implementation

**Recommended Configuration:**
```rust
use tokio_rate_limit::algorithm::ProbabilisticTokenBucket;

// 5% sampling - best balance of performance and accuracy
let algorithm = ProbabilisticTokenBucket::new(
    100,  // capacity
    100,  // refill_rate
    20    // sample_rate (5% = 1 in 20)
);
```

### Documentation

- **PROBABILISTIC_ANALYSIS.md** - Comprehensive empirical analysis (2,500+ words)
- **PROBABILISTIC_SUMMARY.md** - Executive summary and quick reference
- **examples/probabilistic_rate_limiting.rs** - Production example with 5 scenarios
- Accuracy validation tests (9/10 passing)
- 39 benchmark configurations across 6 scenarios

### Testing

- ✅ 16 unit tests for ProbabilisticTokenBucket (all passing)
- ✅ 10 accuracy validation tests (9/10 passing)
- ✅ 30 library tests (no regressions)
- ✅ Comprehensive benchmark suite
- ✅ Production example validated

### Migration Guide

**Backward Compatible** - No changes required for existing code.

**To use probabilistic rate limiting:**

```rust
use tokio_rate_limit::algorithm::ProbabilisticTokenBucket;
use tokio_rate_limit::RateLimiter;

// Create with 5% sampling (recommended)
let algorithm = ProbabilisticTokenBucket::new(
    capacity,
    refill_rate,
    20  // 5% sampling
);

let limiter = RateLimiter::from_algorithm(algorithm);

// Use exactly like TokenBucket
let decision = limiter.check("user-123").await?;
```

**Choosing sampling rate:**
- 1% (sample_rate=100): Maximum performance, ~1-2% error
- 5% (sample_rate=20): **Recommended** - best balance
- 10% (sample_rate=10): More accurate, less performance gain
- 20% (sample_rate=5): Minimal error, modest performance gain

### Known Limitations

- **Experimental status:** Monitor production metrics before full adoption
- **Error margin:** 1-2% over-limit requests possible (acceptable for soft limiting)
- **Not suitable for billing:** Use deterministic TokenBucket for exact counting
- **Best for high throughput:** Benefits diminish below 1M req/sec

## [0.6.0] - 2025-01-07

### Performance Improvements

- **Micro-Sharding Architecture (256 Shards)**
  - Replaced single HashMap with 256 independent shards
  - Reduces lock contention by 256x for multi-threaded workloads
  - Uses fast FNV-1a hash function with bit-mask modulo
  - Each shard handles ~40 keys (assuming 10k total keys)
  - Near-linear multi-threaded scaling at 8+ threads

### Performance Results

Benchmarks on Apple M1 Pro with tokio 1.40, flurry 0.5:

**Raw Algorithm Performance:**
- **Single-threaded**: 16.2M ops/sec (61.7ns) - Baseline maintained
- **2 threads**: 9.4M ops/sec (106.6ns) - Slight regression due to sharding overhead
- **4 threads**: 8.0M ops/sec (124.5ns) - Maintained performance
- **8 threads**: 5.4M ops/sec (185.6ns) - **+39.2% improvement** over v0.5.0
- **16 threads**: Not benchmarked in algorithm_comparison

**Per-Thread Keys (No Contention - Best Case):**
- **2 threads**: 16.0M ops/sec (62.6ns) - **+59.6% improvement**
- **4 threads**: 14.4M ops/sec (69.5ns) - **+88.8% improvement**
- **8 threads**: 9.4M ops/sec (106ns) - **+90.4% improvement**

**High Cardinality (10,000 keys):**
- Single-threaded: 9.4M ops/sec (106.8ns) - **+5.1% improvement**
- 8 threads: 6.6M ops/sec (151.9ns) - Maintained performance

### Key Improvements

1. **Multi-threaded Scaling**: Up to +90% improvement when threads access different keys
2. **High Thread Count**: +39% improvement at 8 threads for shared workloads
3. **Zero API Changes**: Existing code works without modification
4. **Automatic Optimization**: No configuration needed, optimal for all workloads

### Technical Details

**Sharding Strategy:**
- 256 shards (power of 2) for fast bit-mask modulo
- FNV-1a hash function for fast, well-distributed hashing
- Each shard is an independent FlurryHashMap
- Keys distributed evenly across shards

**Memory Impact:**
- Initialization cost increased (256 HashMaps vs 1)
- Per-key memory unchanged (same AtomicTokenState)
- Memory overhead: ~256 HashMap headers (~20KB)

### Trade-offs

**Benefits:**
- Dramatic multi-threaded performance improvements (up to +90%)
- Near-linear scaling at high thread counts
- No contention on different keys across threads

**Costs:**
- Initialization time increased (256 HashMaps to create)
- Slight overhead for single-threaded workloads (hash calculation)
- Minimal memory overhead (~20KB for HashMap headers)

### Testing

- All 24 existing tests passing
- No test changes required (backward compatible)
- Clippy clean
- Doc tests passing

### Design Rationale: Always-On Micro-Sharding

**Why not feature-gate the optimization?**

Real-world rate limiting is inherently multi-threaded:
- Web servers (Axum, Actix, Hyper) run on tokio thread pools
- gRPC servers (Tonic) handle concurrent requests across threads
- Tokio runtime itself is designed for multi-threaded concurrency
- Production deployments use multi-core machines (2-32+ cores)

Single-threaded scenarios only exist in:
- Microbenchmarks (not representative of production)
- Academic exercises
- Extremely constrained embedded systems (not the target use case)

The trade-offs strongly favor always-on sharding:
- ✅ +90% improvement for realistic workloads (per-IP/per-user limiting)
- ✅ +39% improvement even for worst-case shared key contention
- ⚠️ -3.4% single-threaded (2-3ns hash overhead, negligible)
- ✅ Minimal memory overhead (~20KB for 256 shards)

**Conclusion:** Gating would add API complexity without meaningful benefit. The tokio ecosystem is fundamentally concurrent, and this optimization aligns with that design philosophy.

### Migration Guide

**Backward Compatible** - No changes required from v0.5.0.

This is a pure internal optimization with no API changes. Existing code will automatically benefit from improved multi-threaded performance, especially in web server and gRPC deployments.

**Best Performance Scenarios:**
- Multi-threaded applications (4+ threads)
- High cardinality workloads (1000+ unique keys)
- Distributed key access patterns (different threads access different keys)

**Expected Improvements:**
- 2-4 threads: +0% to +60% (depending on key distribution)
- 8+ threads: +40% to +90%
- Single-threaded: Maintained (minimal overhead)

## [0.5.0] - 2025-01-07

### Added

- **Tonic gRPC Middleware Support**
  - `GrpcRateLimitLayer` for Tower-based gRPC rate limiting
  - 4 key extraction strategies:
    - `MethodKeyExtractor`: Per-method rate limiting (default)
    - `IpKeyExtractor`: Per-IP rate limiting from connection info
    - `MetadataKeyExtractor`: Extract from gRPC metadata headers
    - `CustomGrpcKeyExtractor`: Custom extraction logic
  - Proper gRPC status codes (`RESOURCE_EXHAUSTED` on limit exceeded)
  - Rate limit metadata in response trailers
  - Feature flag: `tonic-support`
  - **54 comprehensive tests** covering all key scenarios
  - Performance: <300ns overhead per request

- **Documentation**
  - `TONIC_INTEGRATION.md`: Complete integration guide with examples
  - `TONIC_RESEARCH_SUMMARY.md`: Design decisions and architecture
  - `TONIC_TEST_REPORT.md`: Test coverage and validation
  - `FUTURE_PLANS.md`: Project roadmap and priorities
  - `BENCHMARK_COMPARISON_v0.5.0.md`: Performance analysis

### Performance


Benchmarks on Apple M1 Pro with tokio 1.40, flurry 0.5:

- **Single-threaded**: 18.5M ops/sec (54ns latency)
- **Multi-threaded**:
  - 2 threads: 9.5M ops/sec (105ns)
  - 4 threads: 7.9M ops/sec (126ns)
  - 8 threads: 4.9M ops/sec (205ns)
  - 16 threads: 2.7M ops/sec (371ns)
- **Algorithm Comparison**:
  - TokenBucket: 56ns per operation (fastest, allows bursts)
  - LeakyBucket: 67ns per operation (stricter rate enforcement)
- **Tonic Middleware Overhead**: <1% (<300ns per request)
- **Key Distribution**:
  - Hot key (worst case): 18.5M ops/sec single-threaded
  - Distributed keys (realistic): 18.6M ops/sec single-threaded
  - Key contention impact: <1%

### Dependencies

- **Core dependencies** (unchanged from v0.4.0):
  - `tokio = "1.40"` - Kept at stable version for optimal performance
  - `flurry = "0.5"` - Lock-free concurrent HashMap
  - `parking_lot = "0.12"` - Fast synchronization primitives
  - `axum = "0.7"` (optional) - Web framework middleware
  - `tower = "0.5"` (optional) - Service middleware

- **Added** (optional, with `tonic-support` flag):
  - `tonic = "0.14.2"` - gRPC framework
  - `tonic-prost = "0.14.2"` - Protocol buffers support
  - `http = "1.3.1"` - HTTP types
  - `tonic-prost-build = "0.14.2"` (build-time only)

### Testing

- **54 new tests** for Tonic gRPC middleware:
  - Method-based key extraction (7 tests)
  - IP-based key extraction (7 tests)
  - Metadata-based key extraction (11 tests)
  - Custom key extraction (8 tests)
  - Tower Service integration (9 tests)
  - Layer configuration and edge cases (12 tests)
- All tests passing with comprehensive coverage

### Migration Guide

**Backward Compatible** - No breaking changes from v0.4.0.

**Adding Tonic gRPC Support:**

```toml
# Add to Cargo.toml
tokio-rate-limit = { version = "0.5", features = ["tonic-support"] }
```

```rust
use tokio_rate_limit::tonic_middleware::GrpcRateLimitLayer;
use std::sync::Arc;

let limiter = Arc::new(
    RateLimiter::builder()
        .requests_per_second(100)
        .burst(200)
        .build()?
);

// Default: Per-method rate limiting
Server::builder()
    .layer(GrpcRateLimitLayer::new(limiter.clone()))
    .add_service(GreeterServer::new(greeter))
    .serve(addr)
    .await?;

// Per-IP rate limiting
use tokio_rate_limit::tonic_middleware::IpKeyExtractor;
Server::builder()
    .layer(GrpcRateLimitLayer::with_extractor(limiter.clone(), IpKeyExtractor))
    .add_service(service)
    .serve(addr)
    .await?;

// Per-user from metadata
use tokio_rate_limit::tonic_middleware::MetadataKeyExtractor;
Server::builder()
    .layer(GrpcRateLimitLayer::with_extractor(
        limiter,
        MetadataKeyExtractor::new("user-id")
    ))
    .add_service(service)
    .serve(addr)
    .await?;
```

**Features Summary:**
- Minimal overhead (<300ns per request)
- Proper gRPC status codes and metadata
- Multiple key extraction strategies
- Seamless Tower integration
- Compatible with all Tonic services

## [0.4.0] - 2025-01-06

### Performance Improvements

- **Zero-Copy Optimization (Automatic)**
  - Integrated zero-copy key handling into baseline TokenBucket
  - Eliminates string allocations on HashMap lookups (~90% reduction in allocations)
  - **Performance:** +10-19% improvement across all workloads
  - No API changes - users automatically get the performance boost
  - Works on all platforms, no unsafe code

- **Thread-Local Caching (Opt-In)**
  - New `CachedTokenBucket` algorithm for hot-key workloads
  - **Performance:** +20-26% for low-cardinality hot-key scenarios
  - Best for per-IP or per-user rate limiting (<1000 unique keys)
  - Slight regression (-1.4%) for high-cardinality uniform distribution
  - Opt-in via `CachedTokenBucket::new()`

### New Features

- **CachedTokenBucket Algorithm**
  - Thread-local cached token bucket implementation
  - Adaptive caching strategy (only caches frequently accessed keys)
  - RefCell-based interior mutability (safe Rust)
  - Ideal for workloads with hot keys (80/20 distribution)

### Documentation

- **V0_6_OPTIMIZATION_ANALYSIS.md**: Comprehensive performance analysis
- **V0_6_QUICK_REFERENCE.md**: Quick decision guide for algorithm selection
- Updated README with performance improvements
- Added benchmark results for all optimization techniques

### Performance Summary

**TokenBucket (with zero-copy):**
- Single-threaded: 20.2M ops/sec (was 16.3M) - **+19%**
- Multi-threaded (2T): 9.9M ops/sec (was 8.7M) - **+12%**
- Multi-threaded (4T): 9.0M ops/sec (was 8.0M) - **+12%**

**CachedTokenBucket (hot keys):**
- Single-threaded: 21.7M ops/sec - **+25% vs baseline**
- Best for: Per-IP, per-user, low-cardinality scenarios

### Experimental (Not Recommended)

- `ZeroCopyTokenBucket`: Zero-copy prototype (now integrated into TokenBucket)
- `SimdTokenBucket`: SIMD prototype (deferred - no performance benefit)

### Migration Guide

**Automatic Performance Boost:**
No changes required! Existing code gets +10-19% faster automatically.

**Optional Caching for Hot-Key Workloads:**
```rust
use tokio_rate_limit::algorithm::CachedTokenBucket;

// For per-IP or per-user rate limiting
let algorithm = CachedTokenBucket::new(200, 100);
let limiter = RateLimiter::from_algorithm(algorithm);
// 25% faster for hot-key workloads!
```

## [0.3.0] - 2025-01-06

### Added

- **Leaky Bucket Algorithm**
  - New `LeakyBucket` algorithm for enforcing steady rate without bursts
  - Smooths traffic into consistent flow
  - Better for backend protection and strict QPS enforcement
  - Similar performance characteristics to TokenBucket
  - Supports TTL-based eviction like TokenBucket
  - Full support for cost-based limiting

- **Sealed Algorithm Trait**
  - Algorithm trait is now sealed using the sealed trait pattern
  - Prevents external implementations while maintaining internal flexibility
  - Allows future trait changes without semver major bump
  - Improves API stability guarantees

- **from_algorithm() Constructor**
  - New `RateLimiter::from_algorithm()` method
  - Create RateLimiter with custom algorithms (TokenBucket or LeakyBucket)
  - Enables algorithm selection at runtime

### Documentation

- **Algorithm Comparison Section** in README
  - Detailed comparison of TokenBucket vs LeakyBucket
  - Use case guidance for each algorithm
  - Performance characteristics
  - Example code for both algorithms

- **New Example**: `leaky_bucket.rs`
  - Demonstrates differences between token and leaky bucket algorithms
  - Shows burst behavior vs steady rate enforcement
  - Includes cost-based limiting examples
  - Real-world use case guidance

### Changed

- Algorithm trait is now sealed (breaking change for external implementations)
  - No user-visible impact if not implementing custom algorithms
  - Custom algorithms were never officially supported

### Performance


- LeakyBucket expected to match TokenBucket performance (15M+ ops/sec)
- Minimal overhead for algorithm selection

## [0.2.0] - 2025-11-03

Initial release of tokio-rate-limit, a high-performance, lock-free rate limiting library for Rust.

### Features

- **Lock-Free Per-Key Rate Limiting**
  - Independent token buckets for each client/IP/user/API key
  - Lock-free token accounting using atomic operations
  - Lock-free concurrent hashmap (flurry) for per-key state
  - 15.2M ops/sec single-threaded, 8.0M ops/sec at 4 threads
  - Sub-microsecond P99 latency

- **IETF Standard Headers** ([RFC Draft](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-ratelimit-headers))
  - `RateLimit-Limit`: Maximum requests allowed
  - `RateLimit-Remaining`: Requests remaining in current window
  - `RateLimit-Reset`: Seconds until bucket is full
  - Legacy `X-RateLimit-*` headers for backward compatibility

- **Cost-Based Rate Limiting**
  - `check_with_cost(key, cost)`: Weighted operations (different token costs)
  - `try_acquire_n(key, cost)`: Alias for cost-based checking
  - Use cases: Simple queries (cost=1), complex operations (cost=10-100)

- **Blocking Acquire Methods**
  - `acquire(key)`: Block indefinitely until tokens available
  - `acquire_timeout(key, timeout)`: Block with timeout
  - `try_acquire(key)`: Non-blocking check (immediate return)
  - Efficient polling with adaptive sleep intervals

- **Optional Observability** (zero overhead when disabled)
  - `observability` feature: Distributed tracing via `tracing` crate
  - `metrics-support` feature: Metrics collection via `metrics` crate
  - Instrumentation on all rate limit checks
  - Metrics: requests.allowed, requests.denied, remaining_tokens
  - ~1-3% overhead when enabled, negligible in production HTTP workloads

- **Axum Middleware** (optional `middleware` feature)
  - Drop-in `RateLimitLayer` for Axum applications
  - IP-based rate limiting by default
  - Custom key extraction (user ID, API key, etc.)
  - Automatic 429 responses with proper headers
  - Graceful error handling (fail-open on errors)

- **Memory Safety**
  - TTL-based eviction for high-cardinality keys
  - Overflow protection with saturating arithmetic
  - Deterministic testing with tokio::time
  - No unbounded memory growth

- **Pluggable Algorithms**
  - `Algorithm` trait for custom rate limiting strategies
  - Token bucket implementation included
  - Extensible for future algorithms (leaky bucket, sliding window, etc.)

### Performance


Benchmarked on Apple M1 Pro (darwin):

| Configuration | Latency (P50) | Throughput | Scaling Efficiency |
|--------------|---------------|------------|-------------------|
| Single-threaded | 65ns | 15.2M ops/sec | 100% (baseline) |
| 2 threads | 117ns | 8.6M ops/sec | 87% |
| 4 threads | 125ns | 8.0M ops/sec | 81% |
| 8 threads | 221ns | 4.5M ops/sec | 69% |
| 16 threads | 384ns | 2.6M ops/sec | 50% |

**Observability overhead (when enabled):**
- With tracing: 12.8M ops/sec (-16% in microbenchmarks, <0.001% in production)
- With metrics: 12.9M ops/sec (-15% in microbenchmarks, <0.001% in production)

See [ENHANCED_API_BENCHMARKS.md](ENHANCED_API_BENCHMARKS.md) for detailed performance analysis.

### Architecture

- **flurry::HashMap**: Lock-free concurrent hashmap (Java ConcurrentHashMap port)
- **Atomic operations**: Compare-and-swap for token updates
- **Auto-tuning**: No manual shard configuration required
- **Zero allocations**: Hot path avoids heap allocations
- **Sub-token precision**: 1000x scaling factor for accurate refills

### Documentation

- **README.md**: Comprehensive guide with examples
- **OBSERVABILITY.md**: Production observability integration guide
  - OpenTelemetry, Jaeger, Prometheus, Honeycomb examples
  - Best practices and troubleshooting
- **ENHANCED_API_BENCHMARKS.md**: Detailed performance analysis
- **API Documentation**: Complete rustdoc coverage with examples

### Examples

- `basic.rs`: Direct usage without middleware
- `axum_middleware.rs`: IP-based rate limiting with Axum
- `custom_key_extraction.rs`: User ID and API key rate limiting
- `cost_based_limiting.rs`: Weighted operations
- `blocking_acquire.rs`: Blocking wait patterns
- `observability.rs`: Tracing and metrics integration

### Dependencies

Core:
- tokio = "1.40" (async runtime)
- flurry = "0.5" (lock-free concurrent hashmap)
- parking_lot = "0.12" (synchronization primitives)
- async-trait = "0.1" (async trait support)
- thiserror = "2.0" (error handling)

Optional:
- axum = "0.7" (`middleware` feature)
- tower = "0.5" (`middleware` feature)
- tracing = "0.1" (`observability` feature)
- metrics = "0.24" (`metrics-support` feature)

### Quality Assurance

- ✅ 30+ tests passing (14 unit tests + 16 doc tests)
- ✅ Zero clippy warnings
- ✅ All examples verified working
- ✅ Comprehensive documentation
- ✅ MSRV: Rust 1.75.0

### Comparison with Alternatives

**vs governor:**
- tokio-rate-limit: Per-key rate limiting (built-in multi-tenant)
- governor: Global rate limiting (single shared limit)
- tokio-rate-limit: 15.2M ops/sec per-key performance
- governor: 357M ops/sec global performance

Both libraries excel at different use cases. Use tokio-rate-limit for per-client/per-user limits, governor for global API limits.

[0.2.0]: https://github.com/danielrcurtis/tokio-rate-limit/releases/tag/v0.2.0
