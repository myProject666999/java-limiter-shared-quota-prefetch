package io.github.onblog.limiter;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class InMemoryQuotaStoreTest {

    @Test
    void neverGrantsMoreThanTheLimitInOneWindow() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        assertEquals(60, store.acquire(1L, 100, 60));
        assertEquals(40, store.acquire(1L, 100, 60), "only the remainder may be taken");
        assertEquals(0, store.acquire(1L, 100, 1));
        assertEquals(100, store.granted(1L));
    }

    @Test
    void releaseReturnsPermitsToTheSameWindowOnly() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        store.acquire(1L, 100, 30);
        store.release(1L, 10);
        assertEquals(20, store.granted(1L));
        assertEquals(80, store.acquire(1L, 100, 100));

        store.release(2L, 5); // unknown window: ignored
        assertEquals(0, store.granted(2L));
    }

    @Test
    void expiredWindowsAreEvictedSoTheMapStaysBounded() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        for (long window = 0; window < 1000L; window++) {
            store.acquire(window, 100, 1);
        }
        assertEquals(2, store.trackedWindows(), "only the current and previous window are kept");
    }
}
