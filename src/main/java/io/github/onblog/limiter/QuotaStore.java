package io.github.onblog.limiter;

/**
 * Central backing store for a {@link SharedQuotaLimiter}.
 *
 * <p>This is deliberately tiny: the library does not ship a Redis, ZooKeeper or database backend,
 * it only defines the two operations such a backend has to provide atomically. An implementation
 * keyed by window id is enough, because every instance derives the same window id from wall-clock
 * time. A single {@link #acquire} call is the only round-trip on the request path; permits are taken
 * in batches and spent locally, so the store sees one call per batch, not one per request.
 *
 * <p>Contract:
 *
 * <ul>
 *   <li>{@link #acquire(long, int, int)} is atomic: concurrent callers, in this process or in other
 *       processes, must never let the total granted in one window exceed {@code limit}.</li>
 *   <li>{@link #release(long, int)} is atomic and only affects the named window. Releasing permits
 *       into a window that has already expired may be ignored.</li>
 *   <li>No method blocks for longer than the backend round-trip. The limiter calls them from
 *       request threads and treats a {@link RuntimeException} as "the store is unavailable".</li>
 * </ul>
 *
 * <p>The only implementation shipped with the library is {@link InMemoryQuotaStore}, which is meant
 * for tests, examples and single-process use, not for coordinating real deployments.
 */
public interface QuotaStore {

    /**
     * Atomically takes up to {@code requested} permits for {@code window}, never exceeding
     * {@code limit} permits granted in that window in total.
     *
     * @param window    full window id, milliseconds since the epoch divided by the window length
     * @param limit     total permits allowed in the window
     * @param requested permits to take, positive
     * @return how many permits were actually taken, between {@code 0} and {@code requested}
     */
    int acquire(long window, int limit, int requested);

    /**
     * Returns permits that were taken for {@code window} but will not be used.
     *
     * <p>The limiter calls this when it closes with an unspent local balance, and when a batch
     * fetched across a window boundary can no longer be used.
     *
     * @param window  full window id the permits were taken for
     * @param permits permits to return, positive
     */
    void release(long window, int permits);
}
