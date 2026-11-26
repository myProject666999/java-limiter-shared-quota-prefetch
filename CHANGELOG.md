# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `SharedQuotaLimiter` — a fixed-window limiter whose budget is shared between instances through a
  `QuotaStore`. Permits are fetched in batches and spent locally, so the store is called once per
  batch, not once per request. Window ids come from an injected `java.time.Clock`
  (`floorDiv(clock.millis(), windowMillis)`), the batch is clamped to `max(1, limit / 2)`, unspent
  permits are forfeited at the boundary, and `close()` returns the remaining balance to the store.
  Store failures never reach the caller and can be handled with `REJECT` (default) or
  `CONSERVATIVE_SHARE`; the degraded state exposes only the exception class name.
- `QuotaStore` — the two-operation interface an external backend implements: atomic
  `acquire(window, limit, requested)` and same-window `release(window, permits)`.
- `InMemoryQuotaStore` — a `synchronized` map implementing `QuotaStore`, for tests, examples and
  single-process use. It evicts expired windows, so at most two windows are tracked at any time.
- 32 new tests bringing the suite to 90 cases: batching across instances, boundary-crossing fetches,
  concurrent fetch ownership, close/acquire interleavings, clock-skew window ids and store-failure
  handling, all driven by a mutable `Clock` and no `sleep`.

### Notes

- `SharedQuotaLimiter` is not added to the `RateLimiters` factory or to the shared contract test: a
  fresh instance has a zero local balance until its first fetch, while that test requires a free
  permit right after construction.

## [1.0.0] — 2026-10-21

First release: one module, one jar, zero third-party runtime dependencies.

### Added

- `RateLimiter` interface with `tryAcquire()`, atomic multi-permit `tryAcquire(int)`, parking
  `tryAcquire(int, long, TimeUnit)`, `availablePermits()` and `name()`.
- `TokenBucketLimiter` — average rate with a configurable burst, implemented with lock-free virtual
  scheduling (GCRA): one `AtomicLong` and one compare-and-set per request, no refill thread.
- `LeakyBucketLimiter` — strictly even pacing that never accumulates a burst.
- `SlidingWindowLimiter` — at most N permits in any rolling window, 10 slots by default, fail-closed
  under contention so the limit is never exceeded.
- `FixedWindowLimiter` — whole state in one `AtomicLong`, the cheapest implementation.
- `ConcurrencyLimiter` — caps how many permits are held at once (bulkhead), with `release()`,
  `execute()`/`call()` helpers and an `AutoCloseable` `Permit` for try-with-resources.
- `WarmUpTokenBucketLimiter` — starts at one third of the configured rate (cold factor 3) and ramps up
  linearly over a warm-up period, with the burst budget shrinking in step.
- `RateLimiters` factory with per-second convenience overloads.
- 58 JUnit 5 tests, including concurrency tests that assert a limit holds when many threads race for
  the last permits.
- Bilingual documentation site (`docs/en`, `docs/zh-CN`) published at <https://limiter.wordtk.com>.

### Notes

- Bytecode target is Java 8 (class file version 52) with
  `Automatic-Module-Name: io.github.onblog.limiter`, so the same artifact runs on Java 8 through 25 on
  both the classpath and the module path.
- Limiters are thread-safe, allocate nothing per call, start no threads, and keep no state beyond a
  few `long`s.
