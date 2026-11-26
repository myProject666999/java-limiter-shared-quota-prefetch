package io.github.onblog.limiter;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SharedQuotaLimiterTest {

    private static final Duration SECOND = Duration.ofSeconds(1);
    private static final long EPOCH_2026_01_01 = 1767225600000L;
    private static final long WINDOW_1S = 1767225600L;         // 1767225600000 / 1000
    private static final long WINDOW_100MS = 17672256000L;     // 1767225600000 / 100

    // ---- window ids and the clock ---------------------------------------------------------------

    @Test
    void windowIdIsTheFullEpochMillisOverWindowAndStoredUntruncated() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, Duration.ofMillis(100), store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();

        assertTrue(limiter.tryAcquire());

        assertEquals(17672256000L, WINDOW_100MS);
        assertEquals(492386816, (int) WINDOW_100MS, "the truncated local tag, for reference");
        assertEquals(WINDOW_100MS, store.acquiredWindows().get(0),
                "the store must receive the untruncated window id");
    }

    @Test
    void rejectsWindowLengthsThatAreNotWholeMilliseconds() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        assertThrows(IllegalArgumentException.class,
                () -> SharedQuotaLimiter.builder("t", 10, Duration.ofNanos(1500), store).build());
        assertThrows(IllegalArgumentException.class,
                () -> SharedQuotaLimiter.builder("t", 10, Duration.ZERO, store).build());
        assertThrows(IllegalArgumentException.class,
                () -> SharedQuotaLimiter.builder("t", 10, SECOND, null).build());
        assertThrows(IllegalArgumentException.class,
                () -> SharedQuotaLimiter.builder("t", 10, SECOND, store).batch(0).build());
    }

    @Test
    void availablePermitsReportsOnlyTheCurrentLocalBalance() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND,
                new InMemoryQuotaStore()).clock(clock).batch(10).build();

        assertEquals(0, limiter.availablePermits(), "a fresh instance has a zero local balance");
        assertTrue(limiter.tryAcquire());
        assertEquals(9, limiter.availablePermits(), "the fetched batch, minus the permit spent");

        clock.advanceMillis(1000);
        assertEquals(0, limiter.availablePermits(), "a new window starts with no local balance");
    }

    // ---- batch clamping -------------------------------------------------------------------------

    @Test
    void batchIsClampedToAtMostHalfTheLimit() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store).batch(100).build();
        assertEquals(50, limiter.batchSize(), "a batch of 100 is clamped to limit / 2");
    }

    @Test
    void batchIsAtLeastOne() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        assertEquals(1, SharedQuotaLimiter.builder("t", 1, SECOND, store).batch(5).build().batchSize());
        assertEquals(1, SharedQuotaLimiter.builder("t", 3, SECOND, store).batch(30).build().batchSize());
    }

    // ---- batching between instances -------------------------------------------------------------

    @Test
    void instanceFetchesExactlyTheBatchThenFetchesAgain() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter a = SharedQuotaLimiter.builder("a", 100, SECOND, store)
                .clock(clock).batch(10).build();

        for (int i = 0; i < 10; i++) {
            assertTrue(a.tryAcquire(), "permit " + i + " comes from the local batch");
        }
        assertEquals(1, store.acquireCalls(), "the ten local permits needed one store call");
        assertEquals(10, backing.granted(WINDOW_1S));

        assertTrue(a.tryAcquire(), "the eleventh permit triggers a second fetch");
        assertEquals(2, store.acquireCalls());
        assertEquals(20, backing.granted(WINDOW_1S), "the store now shows 20 taken, 80 left");
    }

    @Test
    void twoInstancesAlternatingNeverExceedTheSharedLimit() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter a = SharedQuotaLimiter.builder("a", 100, SECOND, store)
                .clock(clock).batch(10).build();
        SharedQuotaLimiter b = SharedQuotaLimiter.builder("b", 100, SECOND, store)
                .clock(clock).batch(10).build();

        int grantedTotal = 0;
        for (int i = 0; i < 100; i++) {
            boolean granted = (i % 2 == 0) ? a.tryAcquire() : b.tryAcquire();
            if (granted) {
                grantedTotal++;
            }
        }
        assertEquals(100, grantedTotal, "exactly the shared limit is granted in the window");
        assertFalse(a.tryAcquire(), "the 101st is refused on A");
        assertFalse(b.tryAcquire(), "the 101st is refused on B");

        clock.advanceMillis(1000);
        assertTrue(a.tryAcquire(), "a new window starts over");
    }

    // ---- multi-permit and fragmentation ---------------------------------------------------------

    @Test
    void rejectsRequestsLargerThanTheLimit() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 10, SECOND, store).batch(5).build();
        assertFalse(limiter.tryAcquire(11));
        assertEquals(0, store.acquireCalls(), "a request above the limit is refused without asking the store");
    }

    @Test
    void permitsEqualToLimitOrBatchOrAboveBatchAreAllHonoured() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);

        SharedQuotaLimiter equalLimit = SharedQuotaLimiter.builder("limit", 100, SECOND,
                new InMemoryQuotaStore()).clock(clock).batch(10).build();
        assertTrue(equalLimit.tryAcquire(100), "a request equal to the limit asks the store for all of it");

        SharedQuotaLimiter equalBatch = SharedQuotaLimiter.builder("batch", 100, SECOND,
                new InMemoryQuotaStore()).clock(clock).batch(10).build();
        assertTrue(equalBatch.tryAcquire(10), "a request equal to the batch is one fetch");
        assertEquals(0, equalBatch.availablePermits());

        SharedQuotaLimiter aboveBatch = SharedQuotaLimiter.builder("above", 100, SECOND,
                new InMemoryQuotaStore()).clock(clock).batch(10).build();
        assertTrue(aboveBatch.tryAcquire(25), "a request above the batch asks the store for exactly 25");
        assertEquals(0, aboveBatch.availablePermits());
    }

    @Test
    void permitsAboveTheBatchAreTakenInOneFetchOfTheExactSize() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();

        assertTrue(limiter.tryAcquire(25));
        assertEquals(1, store.acquireCalls());
        assertEquals(25, store.granted(WINDOW_1S), "the store was asked for exactly 25, not a batch");
    }

    @Test
    void permitsAboveTheBatchAreRejectedWhenTheStoreCannotCoverThem() {
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        backing.acquire(WINDOW_1S, 100, 96);      // another instance already took 96; four remain
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter b = SharedQuotaLimiter.builder("b", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();

        // B asks for 25 in one fetch, gets the 4 that are left, and the request itself is refused.
        assertFalse(b.tryAcquire(25));
        assertEquals(4, b.availablePermits(), "the partial four stay local, so single permits can use them");
        assertEquals(100, backing.granted(WINDOW_1S));
        for (int i = 0; i < 4; i++) {
            assertTrue(b.tryAcquire());
        }
        assertFalse(b.tryAcquire());
    }

    @Test
    void multiPermitRequestsCanFragmentTheLocalBalance() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter a = SharedQuotaLimiter.builder("a", 100, SECOND, store)
                .clock(clock).batch(10).build();
        SharedQuotaLimiter b = SharedQuotaLimiter.builder("b", 100, SECOND, store)
                .clock(clock).batch(10).build();

        // A drains the shared store in batches, ending with 4 unspent locally.
        for (int i = 0; i < 96; i++) {
            assertTrue(a.tryAcquire());
        }
        assertEquals(4, a.availablePermits(), "A has four left locally");
        assertEquals(100, backing.granted(WINDOW_1S), "the store has handed out everything");

        assertFalse(b.tryAcquire(5), "B cannot fetch five: the store is empty");
        assertEquals(4, a.availablePermits(), "A can still spend its four local permits");
        for (int i = 0; i < 4; i++) {
            assertTrue(a.tryAcquire());
        }
        assertFalse(a.tryAcquire());
        assertEquals(100, 96 + 4, "all one hundred permits of the window were admitted");
    }

    // ---- window rollover ------------------------------------------------------------------------

    @Test
    void unspentLocalBalanceIsForfeitedAtTheBoundaryAndNotPushedBack() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(clock).batch(10).build();

        assertTrue(limiter.tryAcquire());
        assertEquals(9, limiter.availablePermits());

        clock.advanceMillis(1000);
        assertEquals(0, limiter.availablePermits());
        assertTrue(limiter.tryAcquire());
        assertEquals(9, limiter.availablePermits(), "the new window gets a fresh batch");
        assertEquals(10, backing.granted(WINDOW_1S));
        assertEquals(10, backing.granted(WINDOW_1S + 1),
                "the old batch is wasted, not returned: ten charged in each window");
    }

    @Test
    void batchFetchedAcrossTheBoundaryStaysInTheOldWindow() throws Exception {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01 + 999); // 999ms: last ms of window w
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(clock).batch(10).build();

        store.blockNextAcquire();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicInteger results = new AtomicInteger();
            CountDownLatch done = new CountDownLatch(1);
            pool.execute(() -> {
                results.set(limiter.tryAcquire() ? 1 : 0);
                done.countDown();
            });
            assertTrue(store.awaitAcquireEntered(5), "the fetch is in flight for window w");
            clock.advanceMillis(2);                 // the boundary is crossed while the call runs
            store.unblockAcquire();
            assertTrue(done.await(5, TimeUnit.SECONDS));
            assertEquals(1, results.get(), "the permit itself is granted");

            assertEquals(0, limiter.availablePermits(),
                    "the fetched ten belong to window w, so window w+1 shows no local balance");
            assertEquals(10, backing.granted(WINDOW_1S), "they are charged to window w");
            assertEquals(0, backing.granted(WINDOW_1S + 1),
                    "the store's window w+1 has not been touched");

            assertTrue(limiter.tryAcquire(), "the next request fetches for window w+1");
            assertEquals(10, backing.granted(WINDOW_1S));
            assertEquals(10, backing.granted(WINDOW_1S + 1));
        } finally {
            pool.shutdownNow();
        }
    }

    // ---- concurrency ----------------------------------------------------------------------------

    @Test
    void onlyOneFetchIsInFlightAndTheSecondCallerIsRejected() throws Exception {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        final SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();

        store.blockNextAcquire();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicBoolean first = new AtomicBoolean();
            CountDownLatch firstDone = new CountDownLatch(1);
            pool.execute(() -> {
                first.set(limiter.tryAcquire());
                firstDone.countDown();
            });
            assertTrue(store.awaitAcquireEntered(5), "the first caller owns the fetch");

            assertFalse(limiter.tryAcquire(), "the second caller does not wait; it fails closed");

            store.unblockAcquire();
            assertTrue(firstDone.await(5, TimeUnit.SECONDS), "the first caller finishes once unblocked");
            assertTrue(first.get(), "the first caller is granted from the fetched batch");
            assertEquals(1, store.acquireCalls(), "exactly one store call for the round");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void storeGrantedCountMatchesThePermitsTwoInstancesActuallyAdmitted() throws Exception {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        final SharedQuotaLimiter a = SharedQuotaLimiter.builder("a", 100, SECOND, store)
                .clock(clock).batch(10).build();
        final SharedQuotaLimiter b = SharedQuotaLimiter.builder("b", 100, SECOND, store)
                .clock(clock).batch(10).build();

        final AtomicInteger granted = new AtomicInteger();
        final CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (final SharedQuotaLimiter limiter : new SharedQuotaLimiter[]{a, b}) {
                pool.execute(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < 200; i++) {
                        if (limiter.tryAcquire()) {
                            granted.incrementAndGet();
                        }
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }

        assertEquals(100, granted.get(), "the shared limit holds under concurrency");
        assertEquals(100, backing.granted(WINDOW_1S),
                "what the store charged equals what the instances admitted");
    }

    @Test
    void closingOneInstanceReturnsItsBalanceForTheOtherToFetch() throws Exception {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter a = SharedQuotaLimiter.builder("a", 100, SECOND, store)
                .clock(clock).batch(10).build();
        SharedQuotaLimiter b = SharedQuotaLimiter.builder("b", 100, SECOND, store)
                .clock(clock).batch(10).build();

        assertTrue(a.tryAcquire());
        assertEquals(9, a.availablePermits());
        a.close();
        assertEquals(1, backing.granted(WINDOW_1S), "A returned its unspent nine, keeping the one it spent");

        for (int i = 0; i < 10; i++) {
            assertTrue(b.tryAcquire(), "B picks up the returned permits");
        }
        assertEquals(11, backing.granted(WINDOW_1S), "one admitted by A plus ten by B");
    }

    // ---- close ----------------------------------------------------------------------------------

    @Test
    void closeRejectsEverythingAfterwards() {
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND,
                new InMemoryQuotaStore()).clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();
        assertTrue(limiter.tryAcquire());

        limiter.close();
        limiter.close(); // idempotent

        assertTrue(limiter.isClosed());
        assertEquals(0, limiter.availablePermits());
        assertFalse(limiter.tryAcquire());
        assertFalse(limiter.tryAcquire(5));
    }

    @Test
    void closeDuringAnInFlightFetchReturnsTheBatchToTheStore() throws Exception {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        final SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(clock).batch(10).build();

        store.blockNextAcquire();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            AtomicBoolean result = new AtomicBoolean(true);
            CountDownLatch done = new CountDownLatch(1);
            pool.execute(() -> {
                result.set(limiter.tryAcquire());
                done.countDown();
            });
            assertTrue(store.awaitAcquireEntered(5));

            limiter.close();
            store.unblockAcquire();
            assertTrue(done.await(5, TimeUnit.SECONDS));

            assertFalse(result.get(), "a batch that returns after close is not granted");
            assertEquals(0, limiter.availablePermits());
            assertEquals(0, backing.granted(WINDOW_1S),
                    "the batch fetched for the closed instance is returned to the store");
        } finally {
            pool.shutdownNow();
        }
    }

    // ---- store failure --------------------------------------------------------------------------

    @Test
    void rejectPolicyFailsClosedOnStoreError() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();
        store.failWith(new IllegalStateException("down"));

        assertFalse(limiter.tryAcquire(), "the default policy rejects");
        assertTrue(limiter.isDegraded());
        assertEquals(1, limiter.storeFailureCount());
        assertEquals("java.lang.IllegalStateException", limiter.lastStoreFailure());
    }

    @Test
    void conservativeShareCountsPermitsAlreadyObtainedFromTheStore() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).expectedInstances(4)
                .onStoreFailure(SharedQuotaLimiter.StoreFailurePolicy.CONSERVATIVE_SHARE).build();

        for (int i = 0; i < 30; i++) {
            assertTrue(limiter.tryAcquire(), "permits fetched before the failure are admitted");
        }
        store.failWith(new IllegalStateException("down"));

        assertFalse(limiter.tryAcquire(),
                "thirty admitted already exceeds limit/expectedInstances = 25, so nothing more is admitted");
        assertTrue(limiter.isDegraded());
    }

    @Test
    void conservativeShareAdmitsWithinTheShareWhileDegraded() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).expectedInstances(4)
                .onStoreFailure(SharedQuotaLimiter.StoreFailurePolicy.CONSERVATIVE_SHARE).build();
        store.failWith(new IllegalStateException("down"));

        int admitted = 0;
        for (int i = 0; i < 100; i++) {
            if (limiter.tryAcquire()) {
                admitted++;
            }
        }
        assertEquals(25, admitted, "degraded admissions stop at limit / expectedInstances");
    }

    @Test
    void degradationBackFillsToTheStoreWhenItRecovers() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).expectedInstances(4)
                .onStoreFailure(SharedQuotaLimiter.StoreFailurePolicy.CONSERVATIVE_SHARE).build();

        store.failWith(new IllegalStateException("down"));
        int degradedAdmitted = 0;
        for (int i = 0; i < 30; i++) {
            if (limiter.tryAcquire()) {
                degradedAdmitted++;
            }
        }
        assertEquals(25, degradedAdmitted);

        store.recover();
        assertTrue(limiter.tryAcquire(), "the store is back; the next request can fetch");
        assertFalse(limiter.isDegraded());

        // The 25 admitted while degraded were recorded first; the fresh batch of 10 sits on top.
        assertEquals(35, store.granted(WINDOW_1S));
    }

    @Test
    void conservativeShareResetsInTheNextWindow() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(clock).batch(10).expectedInstances(4)
                .onStoreFailure(SharedQuotaLimiter.StoreFailurePolicy.CONSERVATIVE_SHARE).build();
        store.failWith(new IllegalStateException("down"));

        int firstWindow = 0;
        for (int i = 0; i < 100; i++) {
            if (limiter.tryAcquire()) {
                firstWindow++;
            }
        }
        assertEquals(25, firstWindow, "the share bounds the first window");
        assertFalse(limiter.tryAcquire(), "the first window's share is exhausted");

        clock.advanceMillis(1000);
        int secondWindow = 0;
        for (int i = 0; i < 100; i++) {
            if (limiter.tryAcquire()) {
                secondWindow++;
            }
        }
        assertEquals(25, secondWindow, "the conservative share is per window, so it resets");
    }

    @Test
    void rejectingShareBelowOneAdmitsNothing() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 3, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(1).expectedInstances(4)
                .onStoreFailure(SharedQuotaLimiter.StoreFailurePolicy.CONSERVATIVE_SHARE).build();
        store.failWith(new IllegalStateException("down"));

        assertFalse(limiter.tryAcquire(), "limit / expectedInstances floors to zero, so nothing is admitted");
    }

    @Test
    void closeForfeitsABalanceFromAnExpiredWindow() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(clock).batch(10).build();

        assertTrue(limiter.tryAcquire());            // ten fetched for window w, one spent
        clock.advanceMillis(1000);                   // window w is now over

        limiter.close();
        assertEquals(10, backing.granted(WINDOW_1S),
                "the nine left over from window w are forfeited, not pushed back into w");
        assertEquals(0, backing.granted(WINDOW_1S + 1));
    }

    @Test
    void incompleteBackFillIsRetriedAndNeverOverrunsTheWindow() {
        MutableClock clock = new MutableClock(EPOCH_2026_01_01);
        InMemoryQuotaStore backing = new InMemoryQuotaStore();
        ControllableStore store = new ControllableStore(backing);
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(clock).batch(10).expectedInstances(4)
                .onStoreFailure(SharedQuotaLimiter.StoreFailurePolicy.CONSERVATIVE_SHARE).build();

        store.failWith(new IllegalStateException("down"));
        for (int i = 0; i < 30; i++) {
            limiter.tryAcquire();                    // 25 admitted while degraded, none recorded
        }
        // Another instance has meanwhile filled the window to 90, leaving only 10 of room.
        backing.acquire(WINDOW_1S, 100, 90);

        store.recover();
        assertFalse(limiter.tryAcquire(),
                "the back-fill takes 10 of the 25 pending, the window is full, so the request is refused");
        assertEquals(100, backing.granted(WINDOW_1S), "10 of the 25 pending permits were recorded");

        // Room appears again: the remaining 15 pending permits are recorded, then a batch is fetched.
        backing.release(WINDOW_1S, 30);
        assertTrue(limiter.tryAcquire());
        assertEquals(95, backing.granted(WINDOW_1S),
                "70 left + 15 back-filled + a batch of 10 = 95; the admitted 25 are all on the books");
    }

    @Test
    void storeFailureNeverThrowsAndToStringHidesTheMessage() {
        ControllableStore store = new ControllableStore(new InMemoryQuotaStore());
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 100, SECOND, store)
                .clock(new MutableClock(EPOCH_2026_01_01)).batch(10).build();
        store.failWith(new IllegalStateException("redis://admin:s3cr3t@10.0.0.5:6379"));

        assertFalse(limiter.tryAcquire());
        assertFalse(limiter.toString().contains("s3cr3t"), "toString must not leak the message");
        assertFalse(limiter.lastStoreFailure().contains("s3cr3t"));
        assertEquals("java.lang.IllegalStateException", limiter.lastStoreFailure());
    }

    @Test
    void initialStateIsClean() {
        SharedQuotaLimiter limiter = SharedQuotaLimiter.builder("t", 10, SECOND, new InMemoryQuotaStore())
                .clock(new MutableClock(EPOCH_2026_01_01)).build();
        assertFalse(limiter.isDegraded());
        assertEquals(0, limiter.storeFailureCount());
        assertNull(limiter.lastStoreFailure());
        assertEquals("t", limiter.name());
        assertEquals(10, limiter.maxPermits());
    }
}
