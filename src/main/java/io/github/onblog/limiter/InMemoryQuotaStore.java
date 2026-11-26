package io.github.onblog.limiter;

import java.util.HashMap;
import java.util.Map;

/**
 * A {@link QuotaStore} kept in one {@link HashMap}. For tests, examples and single-process use only.
 *
 * <p>This is the reference implementation of the store contract, not a production backend: it only
 * coordinates threads inside this JVM. A real deployment needs the same two atomic operations
 * against Redis ({@code INCRBY} with a cap, or a Lua script), a database row, or whatever shared
 * storage it already runs. The library ships no such client on purpose — it has zero runtime
 * dependencies.
 *
 * <p>Concurrency is handled by making the two operations {@code synchronized}. That is more than
 * enough for an in-memory example; the request path in {@link SharedQuotaLimiter} touches the store
 * once per batch, not once per request, so this lock is not on the per-permit hot path.
 *
 * <p>Entries for expired windows are removed on every {@link #acquire(long, int, int)}: only the
 * named window and the one before it are kept, so a long-running process cannot grow this map
 * without bound. The previous window is kept because a batch fetched just before a boundary may
 * still be returned by {@link #release(long, int)} shortly after it. As a result, after advancing
 * one thousand windows the map holds at most two entries.
 */
public final class InMemoryQuotaStore implements QuotaStore {

    private final Map<Long, Integer> granted = new HashMap<Long, Integer>();

    @Override
    public synchronized int acquire(long window, int limit, int requested) {
        if (requested <= 0 || limit <= 0) {
            return 0;
        }
        evictBefore(window);
        Integer current = granted.get(window);
        int used = current == null ? 0 : current;
        int available = limit - used;
        if (available <= 0) {
            return 0;
        }
        int taken = Math.min(requested, available);
        granted.put(window, used + taken);
        return taken;
    }

    @Override
    public synchronized void release(long window, int permits) {
        if (permits <= 0) {
            return;
        }
        Integer current = granted.get(window);
        if (current == null) {
            return; // The window is gone; its quota has already expired.
        }
        int updated = current - permits;
        if (updated <= 0) {
            granted.remove(window);
        } else {
            granted.put(window, updated);
        }
    }

    /**
     * How many permits have been handed out for {@code window} and not returned.
     *
     * <p>Read-only helper for tests and examples; it is not part of the {@link QuotaStore} contract.
     *
     * @param window full window id
     * @return permits currently charged to that window, zero if the window is unknown
     */
    public synchronized int granted(long window) {
        Integer current = granted.get(window);
        return current == null ? 0 : current;
    }

    /** Number of windows currently tracked. Package-private, for the eviction test. */
    synchronized int trackedWindows() {
        return granted.size();
    }

    private void evictBefore(long window) {
        granted.keySet().removeIf(key -> key < window - 1);
    }
}
