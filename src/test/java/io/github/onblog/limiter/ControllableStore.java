package io.github.onblog.limiter;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * A {@link QuotaStore} wrapper that can block inside {@code acquire}, fail on demand, and record
 * every call. Lets a test reproduce a slow round-trip, an unavailable backend, and an exact call
 * count without sleeping.
 */
final class ControllableStore implements QuotaStore {

    private final QuotaStore delegate;
    private final List<Long> acquiredWindows = new ArrayList<Long>();
    private volatile CountDownLatch acquireStarted;
    private volatile CountDownLatch acquireRelease;
    private volatile RuntimeException failure;

    ControllableStore(QuotaStore delegate) {
        this.delegate = delegate;
    }

    /** Makes the next and every later {@code acquire} block until {@link #unblockAcquire()}. */
    void blockNextAcquire() {
        acquireStarted = new CountDownLatch(1);
        acquireRelease = new CountDownLatch(1);
    }

    /** Waits until an {@code acquire} has entered the store. */
    boolean awaitAcquireEntered(long timeoutMillis) throws InterruptedException {
        CountDownLatch started = acquireStarted;
        return started != null && started.await(timeoutMillis, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /** Lets a blocked {@code acquire} continue. */
    void unblockAcquire() {
        CountDownLatch release = acquireRelease;
        if (release != null) {
            release.countDown();
        }
    }

    /** Makes every later store call throw the given exception. */
    void failWith(RuntimeException failure) {
        this.failure = failure;
    }

    /** Stops failing. */
    void recover() {
        this.failure = null;
    }

    synchronized int acquireCalls() {
        return acquiredWindows.size();
    }

    synchronized List<Long> acquiredWindows() {
        return new ArrayList<Long>(acquiredWindows);
    }

    @Override
    public int acquire(long window, int limit, int requested) {
        CountDownLatch release = acquireRelease;
        if (release != null) {
            CountDownLatch started = acquireStarted;
            if (started != null) {
                started.countDown();
            }
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while blocked in the store", e);
            }
        }
        RuntimeException f = failure;
        if (f != null) {
            throw f;
        }
        synchronized (this) {
            acquiredWindows.add(window);
        }
        return delegate.acquire(window, limit, requested);
    }

    @Override
    public void release(long window, int permits) {
        RuntimeException f = failure;
        if (f != null) {
            throw f;
        }
        delegate.release(window, permits);
    }

    int granted(long window) {
        return delegate instanceof InMemoryQuotaStore
                ? ((InMemoryQuotaStore) delegate).granted(window)
                : -1;
    }
}
