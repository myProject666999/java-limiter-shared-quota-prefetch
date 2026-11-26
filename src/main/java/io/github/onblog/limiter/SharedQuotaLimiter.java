package io.github.onblog.limiter;

import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Fixed-window limiter that shares one budget between instances through a {@link QuotaStore}.
 *
 * <p>Every other limiter in this library keeps its counter inside one JVM, so five instances of a
 * service enforce five times the configured rate. This limiter fixes that without putting the store
 * on the request path: it takes permits from the centralized store in batches and spends them
 * locally, so the store sees one call per batch, not one per request.
 *
 * <pre>{@code
 * // 100 permits per aligned second in total, across every instance sharing the store.
 * // Each instance takes at most 10 at a time and spends them without another round-trip.
 * QuotaStore store = new InMemoryQuotaStore();          // replace with a real backend in production
 * SharedQuotaLimiter limiter =
 *         SharedQuotaLimiter.create("api", 100, Duration.ofSeconds(1), 10, store);
 * if (limiter.tryAcquire()) {
 *     handleRequest();
 * }
 * }</pre>
 *
 * <h2>Windows and the clock</h2>
 *
 * <p>Window ids come from wall-clock time, not {@link System#nanoTime()} as in
 * {@link FixedWindowLimiter}: every instance must agree on "which window is this", and a per-machine
 * monotonic clock cannot provide that. The id is
 * {@code Math.floorDiv(clock.millis(), windowMillis)}. A window length that is not a whole number of
 * milliseconds is rejected with {@link IllegalArgumentException}; flooring would silently leave
 * windows of unequal length. The clock is injected, which is also what makes the tests deterministic.
 *
 * <p>Clock skew between instances moves window boundaries by that skew. If one instance runs
 * {@code s} milliseconds fast, then across the skew region the two instances can spend the budget of
 * the same real window in two different window ids: one real second may contain at most
 * {@code limit * (1 + ceil(s / windowMillis))} permits. Concretely, with a 1 s window, a 40 ms skew
 * and {@code limit = 100}, any real 1 s contains at most 200 permits, and the extra window exists only
 * for 40 ms at the boundary. Keep skew well below the window length.
 *
 * <h2>Local state and batching</h2>
 *
 * <p>The local balance is one {@link AtomicLong}: the high 32 bits hold the <em>truncated</em> window
 * id (the low 32 bits of the full id), the low 32 bits hold the unspent balance. Only the tag is
 * truncated — the store always receives the full id. A permit is spent with a single compare-and-set,
 * so the fast path never locks and never calls the store.
 *
 * <p>The batch is configurable but clamped to {@code max(1, limit / 2)}, so a single instance can
 * never take the whole budget: with {@code limit = 100} and five instances, a batch of 30 would let
 * the first instance monopolize most of the window and leave the rest rejected. With the clamp, a
 * batch of 100 becomes 50 and a batch of 5 with {@code limit = 1} becomes 1. When a request asks for
 * more than one batch, the limiter asks the store for exactly the requested number.
 *
 * <p>Unspent local permits are forfeited when the window rolls over: at most one effective batch per
 * instance per window can be wasted. They are never pushed back into the old window, because by then
 * that window is over.
 *
 * <h2>Concurrency and failure</h2>
 *
 * <p>At most one store fetch is in flight per instance, and a second thread never waits for it. That
 * second thread fails closed instead: both threads observe the short balance because both arrived
 * before the batch landed, and blocking would tie up a caller on a remote round-trip. The difference
 * is deliberate — a waiting thread might succeed once the batch arrives, while this one is rejected
 * and retries from the caller, but the store is still called exactly once for the round.
 *
 * <p>A batch fetched just before a boundary still belongs to the window it was fetched for. It is
 * tagged with that window locally and never counts towards the next one, so the next window starts at
 * zero and its store counter stays untouched until a fetch is made for it.
 *
 * <p>A {@link RuntimeException} from the store never crashes the caller. By default the request is
 * rejected ({@link StoreFailurePolicy#REJECT}); {@link StoreFailurePolicy#CONSERVATIVE_SHARE} instead
 * admits while this instance has granted less than {@code limit / expectedInstances} in the window,
 * counting permits it had already obtained from the store. The conservative share is opt-in because
 * it can exceed the intended per-instance share after a mid-window failure; failing closed cannot.
 * Once the store answers again the permits admitted while degraded are back-filled into the store
 * before any new batch is taken, and the back-filled permits are not used for admission. If the
 * window no longer has room for the whole back-fill, the remainder stays pending and is retried on
 * the next fetch, so the store is never charged past its limit.
 *
 * <p>Nothing is logged, in keeping with the rest of the library. The failure state is exposed by
 * {@link #isDegraded()}, {@link #storeFailureCount()} and {@link #lastStoreFailure()}, which only ever
 * expose the exception's class name — never its message, which for a backend client can contain a
 * connection string and credentials.
 *
 * <p>{@link #availablePermits()} reports only the current window's local balance and never touches
 * the store; once the clock has moved to a new window it reports {@code 0} until that window is
 * fetched.
 *
 * <p>Call {@link #close()} to stop the limiter and return its unspent local balance to the store.
 * After closing, {@link #tryAcquire(int)} always returns {@code false} and
 * {@link #availablePermits()} is {@code 0}; a fetch that was in flight when the limiter closed is
 * returned to the store instead of being left in the closed instance.
 *
 * <p>Instances are thread-safe and safe to share across threads. The limiter is not registered with
 * {@link RateLimiters}, and is intentionally absent from the shared contract test: a fresh instance
 * has a local balance of {@code 0} until its first fetch, while the other limiters all start with a
 * free permit.
 */
public final class SharedQuotaLimiter implements RateLimiter, AutoCloseable {

    private static final long COUNTER_MASK = 0xFFFFFFFFL;

    /** What to do when the {@link QuotaStore} throws. */
    public enum StoreFailurePolicy {
        /** Reject the request. The global limit can never be exceeded. This is the default. */
        REJECT,
        /**
         * Admit locally while this instance has granted less than {@code limit / expectedInstances}
         * in the window, including permits it already obtained from the store.
         */
        CONSERVATIVE_SHARE
    }

    private final String name;
    private final int maxPermits;
    private final long windowMillis;
    private final int batchSize;
    private final int expectedInstances;
    private final QuotaStore store;
    private final Clock clock;
    private final StoreFailurePolicy failurePolicy;

    /** High 32 bits: truncated window id. Low 32 bits: local balance. */
    private final AtomicLong state = new AtomicLong();

    /** High 32 bits: truncated window id. Low 32 bits: permits admitted in that window. */
    private final AtomicLong granted = new AtomicLong();

    /** Guards the install/close hand-off; the per-permit fast path never takes it. */
    private final Object lifecycle = new Object();

    private final AtomicBoolean fetching = new AtomicBoolean();
    private final AtomicInteger storeFailures = new AtomicInteger();
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Full window id the current local balance was fetched for. Guarded by {@link #lifecycle}. */
    private volatile long balanceWindow;

    /** Permits admitted while degraded in {@link #degradedWindow} that the store has not seen yet. */
    private int degradedWindow;
    private int degradedPermits;
    private volatile boolean degraded;

    /** Only the class name: an exception message may contain credentials. */
    private volatile String lastStoreFailure;

    private SharedQuotaLimiter(Builder builder) {
        this.name = Checks.name(builder.name);
        this.maxPermits = Checks.positive(builder.maxPermits, "maxPermits");
        this.windowMillis = windowMillis(builder.window);
        this.expectedInstances = Checks.positive(builder.expectedInstances, "expectedInstances");
        this.store = builder.store;
        this.clock = builder.clock;
        this.failurePolicy = builder.failurePolicy;
        int configuredBatch = Checks.positive(builder.batch, "batch");
        this.batchSize = Math.min(configuredBatch, Math.max(1, maxPermits / 2));
    }

    /**
     * Starts building a limiter. The store is required; everything else has a default.
     *
     * @param name       human-readable name used in logs and metrics
     * @param maxPermits permits allowed in one window across all instances
     * @param window     length of the window, a whole number of milliseconds
     * @param store      shared backing store, must not be null
     * @return a builder
     */
    public static Builder builder(String name, int maxPermits, Duration window, QuotaStore store) {
        return new Builder(name, maxPermits, window, store);
    }

    /**
     * Creates a limiter with the system clock, a single expected instance and fail-closed behaviour.
     *
     * @param name       human-readable name used in logs and metrics
     * @param maxPermits permits allowed in one window across all instances
     * @param window     length of the window, a whole number of milliseconds
     * @param batch      configured batch size, clamped to {@code max(1, maxPermits / 2)}
     * @param store      shared backing store, must not be null
     * @return a new limiter
     */
    public static SharedQuotaLimiter create(String name, int maxPermits, Duration window, int batch,
                                            QuotaStore store) {
        return builder(name, maxPermits, window, store).batch(batch).build();
    }

    @Override
    public String name() {
        return name;
    }

    /** @return the total permits allowed in one window across all instances */
    public int maxPermits() {
        return maxPermits;
    }

    /** @return the effective batch size, after clamping to {@code max(1, maxPermits / 2)} */
    public int batchSize() {
        return batchSize;
    }

    /** @return the window length in milliseconds */
    public long windowMillis() {
        return windowMillis;
    }

    /** @return whether the most recent store call failed; does not call the store */
    public boolean isDegraded() {
        return degraded;
    }

    /** @return how many store calls have failed since this limiter was created */
    public int storeFailureCount() {
        return storeFailures.get();
    }

    /**
     * Class name of the most recent store exception, or {@code null} if none has happened.
     *
     * <p>The message is deliberately not kept: it can contain a connection string with credentials.
     *
     * @return the exception's class name, never its message
     */
    public String lastStoreFailure() {
        return lastStoreFailure;
    }

    /** @return whether {@link #close()} has been called */
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public int availablePermits() {
        if (closed.get()) {
            return 0;
        }
        long value = state.get();
        if ((value >>> 32) != currentWindowBits()) {
            return 0;
        }
        int free = (int) (value & COUNTER_MASK);
        return free > 0 ? free : 0;
    }

    @Override
    public boolean tryAcquire(int permits) {
        Checks.positive(permits, "permits");
        if (closed.get() || permits > maxPermits) {
            return false;
        }
        // The window is fixed once, here, and travels with the fetch: a batch fetched for window w
        // must be tagged w even if the clock crosses a boundary while the store call is in flight.
        long windowFull = currentWindowFull();
        long windowBits = windowFull & COUNTER_MASK;
        if (consume(windowBits, permits)) {
            return true;
        }
        return fetch(windowFull, windowBits, permits);
    }

    /**
     * Stops the limiter and returns its unspent local balance to the store.
     *
     * <p>Idempotent. A store failure while returning the balance is recorded but not thrown, and the
     * limiter still ends up closed with an empty local balance.
     */
    @Override
    public void close() {
        synchronized (lifecycle) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            long value = state.getAndSet(0);
            int balance = (int) (value & COUNTER_MASK);
            // A balance left over from an earlier window is already forfeited at the boundary: it is
            // discarded, not pushed back into the old window.
            if (balance > 0 && (value >>> 32) == currentWindowBits()) {
                releaseQuietly(balanceWindow, balance);
            }
        }
    }

    /** Spends permits from the current local balance without touching the store. */
    private boolean consume(long windowBits, int permits) {
        while (true) {
            long value = state.get();
            if ((value >>> 32) != windowBits) {
                return false;
            }
            int balance = (int) (value & COUNTER_MASK);
            if (balance < permits) {
                return false;
            }
            if (state.compareAndSet(value, value - permits)) {
                recordGrant(windowBits, permits);
                return true;
            }
        }
    }

    /** Fetches a batch for {@code windowFull}; at most one fetch runs at a time per instance. */
    private boolean fetch(long windowFull, long windowBits, int permits) {
        if (closed.get() || !fetching.compareAndSet(false, true)) {
            return false;
        }
        try {
            if (closed.get()) {
                return false;
            }
            int windowTag = (int) windowBits;
            if (degradedWindow != windowTag) {
                // Degraded permits of an older window can no longer be recorded there.
                degradedWindow = windowTag;
                degradedPermits = 0;
            }
            if (degradedPermits > 0) {
                // Record what was admitted while degraded before taking anything new. Permits that the
                // store could not take back stay pending and are retried on the next fetch; either
                // way the back-filled permits are never used for admission.
                int pending = degradedPermits;
                try {
                    degradedPermits = pending - store.acquire(windowFull, maxPermits, pending);
                } catch (RuntimeException e) {
                    return storeFailed(windowTag, permits, e);
                }
            }

            int want = permits > batchSize ? permits : batchSize;
            int got;
            try {
                got = store.acquire(windowFull, maxPermits, want);
                storeSucceeded();
            } catch (RuntimeException e) {
                return storeFailed(windowTag, permits, e);
            }

            if (got > 0) {
                synchronized (lifecycle) {
                    if (closed.get()) {
                        releaseQuietly(windowFull, got);
                        return false;
                    }
                    install(windowBits, windowFull, got);
                }
            }
            return consume(windowBits, permits);
        } finally {
            fetching.set(false);
        }
    }

    /** Adds a fetched batch to the local balance, tagged with the window it was fetched for. */
    private void install(long windowBits, long windowFull, int got) {
        balanceWindow = windowFull;
        while (true) {
            long value = state.get();
            int balance = (value >>> 32) == windowBits ? (int) (value & COUNTER_MASK) : 0;
            long next = (windowBits << 32) | (((long) balance + got) & COUNTER_MASK);
            if (state.compareAndSet(value, next)) {
                return;
            }
        }
    }

    /** Records a grant for the conservative-share accounting; also used by the fetched path. */
    private void recordGrant(long windowBits, int permits) {
        while (true) {
            long value = granted.get();
            long next = (value >>> 32) == windowBits
                    ? value + permits
                    : (windowBits << 32) | (((long) permits) & COUNTER_MASK);
            if (granted.compareAndSet(value, next)) {
                return;
            }
        }
    }

    /** Permits admitted in the given window, including the ones obtained from the store. */
    private int grantedCount(long windowBits) {
        long value = granted.get();
        return (value >>> 32) == windowBits ? (int) (value & COUNTER_MASK) : 0;
    }

    private boolean storeFailed(int windowTag, int permits, RuntimeException failure) {
        degraded = true;
        lastStoreFailure = failure.getClass().getName();
        storeFailures.incrementAndGet();
        if (failurePolicy == StoreFailurePolicy.REJECT) {
            return false;
        }
        long windowBits = (long) windowTag & COUNTER_MASK;
        // A share below one still admits nothing: admission is all-or-nothing per request.
        int share = maxPermits / expectedInstances;
        int alreadyGranted = grantedCount(windowBits);
        if (alreadyGranted + permits > share || alreadyGranted + permits > maxPermits) {
            return false;
        }
        recordGrant(windowBits, permits);
        degradedPermits += permits; // Best-effort back-fill when the store recovers.
        return true;
    }

    private void storeSucceeded() {
        degraded = false;
    }

    /** Returns permits without letting a store failure reach the caller. */
    private void releaseQuietly(long windowFull, int permits) {
        try {
            store.release(windowFull, permits);
        } catch (RuntimeException e) {
            degraded = true;
            lastStoreFailure = e.getClass().getName();
            storeFailures.incrementAndGet();
        }
    }

    private long currentWindowFull() {
        return Math.floorDiv(clock.millis(), windowMillis);
    }

    private long currentWindowBits() {
        return currentWindowFull() & COUNTER_MASK;
    }

    @Override
    public String toString() {
        return "SharedQuotaLimiter{name='" + name + "', maxPermits=" + maxPermits
                + ", windowMillis=" + windowMillis + ", batch=" + batchSize
                + ", closed=" + closed.get() + ", degraded=" + degraded
                + ", storeFailures=" + storeFailures.get()
                + ", lastStoreFailure=" + lastStoreFailure + '}';
    }

    private static long windowMillis(Duration window) {
        if (window == null) {
            throw new IllegalArgumentException("window must not be null");
        }
        if (window.isZero() || window.isNegative()) {
            throw new IllegalArgumentException("window must be > 0 but was " + window);
        }
        if (window.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException("window must be a whole number of milliseconds but was " + window);
        }
        long millis;
        try {
            millis = window.toMillis();
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("window is too large: " + window, e);
        }
        if (millis <= 0) {
            throw new IllegalArgumentException("window must be at least 1ms but was " + window);
        }
        return millis;
    }

    /** Builder for {@link SharedQuotaLimiter}. */
    public static final class Builder {

        private final String name;
        private final int maxPermits;
        private final Duration window;
        private final QuotaStore store;

        private int batch = -1;
        private Clock clock = Clock.systemUTC();
        private int expectedInstances = 1;
        private StoreFailurePolicy failurePolicy = StoreFailurePolicy.REJECT;

        private Builder(String name, int maxPermits, Duration window, QuotaStore store) {
            if (store == null) {
                throw new IllegalArgumentException("store must not be null");
            }
            this.name = name;
            this.maxPermits = maxPermits;
            this.window = window;
            this.store = store;
        }

        /** Configured batch size; defaults to {@code max(1, maxPermits / 2)} before clamping. */
        public Builder batch(int batch) {
            this.batch = batch;
            return this;
        }

        /** Clock used for window ids; defaults to {@link Clock#systemUTC()}. */
        public Builder clock(Clock clock) {
            if (clock == null) {
                throw new IllegalArgumentException("clock must not be null");
            }
            this.clock = clock;
            return this;
        }

        /** Number of instances expected to share the store, used by the conservative share. */
        public Builder expectedInstances(int expectedInstances) {
            this.expectedInstances = expectedInstances;
            return this;
        }

        /** What to do when the store throws; defaults to {@link StoreFailurePolicy#REJECT}. */
        public Builder onStoreFailure(StoreFailurePolicy failurePolicy) {
            if (failurePolicy == null) {
                throw new IllegalArgumentException("failurePolicy must not be null");
            }
            this.failurePolicy = failurePolicy;
            return this;
        }

        public SharedQuotaLimiter build() {
            if (batch < 0) {
                batch = Math.max(1, maxPermits / 2);
            }
            return new SharedQuotaLimiter(this);
        }
    }
}
