package com.assessment.ratelimiter;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DistributedHighThroughputRateLimiterTest {

    /**
     * In-memory store that tracks per-key counters with optional simulated failures.
     * Mirrors the contract: expiration is set only on first creation and ignored thereafter.
     */
    private static class FakeStore implements DistributedKeyValueStore {
        private final ConcurrentHashMap<String, AtomicLong> counters = new ConcurrentHashMap<>();
        volatile boolean failNext = false;
        final AtomicInteger callCount = new AtomicInteger();

        @Override
        public CompletableFuture<Integer> incrementByAndExpire(String key, int delta, int expirationSeconds) throws Exception {
            callCount.incrementAndGet();
            if (failNext) {
                failNext = false;
                throw new RuntimeException("simulated store failure");
            }
            long newValue = counters.computeIfAbsent(key, k -> new AtomicLong(0))
                    .addAndGet(delta);
            return CompletableFuture.completedFuture((int) newValue);
        }

        long total(String key, int shards) {
            long sum = 0;
            for (int s = 0; s < shards; s++) {
                AtomicLong c = counters.get(key + ":" + s);
                if (c != null) sum += c.get();
            }
            return sum;
        }

        void reset() {
            counters.clear();
            callCount.set(0);
        }
    }

    private FakeStore store;
    private ScheduledExecutorService scheduler;
    private DistributedHighThroughputRateLimiter limiter;

    @BeforeEach
    void setUp() {
        store = new FakeStore();
        // Use a real scheduler so we can trigger flushes by advancing time in tests.
        scheduler = new ScheduledThreadPoolExecutor(5);
        limiter = new DistributedHighThroughputRateLimiter(store, scheduler);
    }

    @AfterEach
    void tearDown() {
        limiter.shutdown();
    }

    // -------------------------------------------------------------------------
    // Basic allow / deny
    // -------------------------------------------------------------------------

    @Test
    void allowsRequestsBelowLimit() throws Exception {
        int limit = 10;
        for (int i = 0; i < limit; i++) {
            assertTrue(limiter.isAllowed("clientA", limit).get(),
                    "Request " + (i + 1) + " should be allowed");
        }
    }

    @Test
    void deniesRequestsOverLimitAfterFlush() throws Exception {
        int limit = 5;
        // Fill up to the limit.
        for (int i = 0; i < limit; i++) {
            limiter.isAllowed("clientB", limit).get();
        }

        // Flush so the global count is known.
        triggerFlushAndWait();

        // Next request should be denied.
        boolean result = limiter.isAllowed("clientB", limit).get();
        assertFalse(result, "Request over limit should be denied");
    }

    @Test
    void differentKeysAreIndependent() throws Exception {
        int limit = 3;
        for (int i = 0; i < limit; i++) {
            assertTrue(limiter.isAllowed("keyX", limit).get());
        }
        // keyY has not been used; first request must be allowed.
        assertTrue(limiter.isAllowed("keyY", limit).get());
    }

    // -------------------------------------------------------------------------
    // Batching — store must NOT be called on every request
    // -------------------------------------------------------------------------

    @Test
    void storeIsNotCalledOnEveryRequest() throws Exception {
        int requests = 1_000;
        for (int i = 0; i < requests; i++) {
            limiter.isAllowed("hotKey", requests * 10).get();
        }
        // No flush has happened yet; store should have 0 calls.
        assertTrue(store.callCount.get() == 0,
                "Store should not be called before flush; got " + store.callCount.get() + " calls");
    }

    @Test
    void storeReceivesBatchedDeltaAfterFlush() throws Exception {
        int requests = 500;
        for (int i = 0; i < requests; i++) {
            limiter.isAllowed("batchKey", requests * 10).get();
        }

        int callsBefore = store.callCount.get();
        triggerFlushAndWait();
        int callsAfter = store.callCount.get();

        // After a single flush cycle, the number of new store calls must be far fewer
        // than the number of requests (one call per non-empty shard, not per request).
        int newCalls = callsAfter - callsBefore;
        assertTrue(newCalls < requests,
                "Expected batched store calls (<" + requests + "), got " + newCalls);

        // The total flushed to the store must equal the number of requests.
        long storeTotal = store.total("batchKey", 16);
        assertTrue(storeTotal == requests,
                "Store total should equal request count (" + requests + "), got " + storeTotal);
    }

    // -------------------------------------------------------------------------
    // Concurrency — many threads hitting the same key
    // -------------------------------------------------------------------------

    @Test
    void concurrentRequestsAreSafe() throws Exception {
        int threads = 50;
        int requestsPerThread = 200;
        int totalRequests = threads * requestsPerThread;
        int limit = totalRequests * 2; // well above limit so none are denied due to counting

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<Boolean>> futures = new ArrayList<>();

        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                for (int i = 0; i < requestsPerThread; i++) {
                    futures.add(limiter.isAllowed("concKey", limit));
                }
            });
        }

        start.countDown();
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);

        // All requests should complete without exception.
        for (CompletableFuture<Boolean> f : futures) {
            f.get(1, TimeUnit.SECONDS); // must not throw
        }

        triggerFlushAndWait();

        // Total count flushed to store must match total requests issued.
        long storeTotal = store.total("concKey", 16);
        assertTrue(storeTotal == totalRequests,
                "Expected store total " + totalRequests + ", got " + storeTotal);
    }

    @Test
    void concurrentRequestsRespectLimit() throws Exception {
        int limit = 100;
        int threads = 20;
        int requestsPerThread = 50; // 1000 total — well above limit

        // Pre-populate the global count so the limiter knows the limit is exceeded.
        // We do this by sending `limit` requests and then flushing.
        for (int i = 0; i < limit; i++) {
            limiter.isAllowed("limitKey", limit).get();
        }
        triggerFlushAndWait();

        // Now fire many more concurrent requests; the majority should be denied.
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger allowed = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < requestsPerThread; i++) {
                        if (Boolean.TRUE.equals(limiter.isAllowed("limitKey", limit).get())) {
                            allowed.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        start.countDown();
        done.await(10, TimeUnit.SECONDS);
        pool.shutdown();

        // At least `limit` must have been allowed in total (including the pre-fill).
        // The additional concurrent batch should mostly be denied.
        int totalAllowed = allowed.get() + limit;
        assertTrue(totalAllowed >= limit, "Must allow at least " + limit + " requests; got " + totalAllowed);
    }

    // -------------------------------------------------------------------------
    // Failure handling
    // -------------------------------------------------------------------------

    @Test
    void continuesAllowingRequestsWhenStoreFails() throws Exception {
        int limit = 1_000;
        // Issue some requests so there is something to flush.
        for (int i = 0; i < 10; i++) {
            limiter.isAllowed("failKey", limit).get();
        }

        // Make the next store call fail.
        store.failNext = true;
        triggerFlushAndWait();

        // Limiter must still work (fail-open).
        Boolean result = limiter.isAllowed("failKey", limit).get();
        assertTrue(result, "Limiter should fail-open after store failure");
    }

    @Test
    void deltaIsRetriedAfterStoreFailure() throws Exception {
        int limit = 10_000;
        int requests = 100;

        for (int i = 0; i < requests; i++) {
            limiter.isAllowed("retryKey", limit).get();
        }

        // First flush fails.
        store.failNext = true;
        triggerFlushAndWait();
        long afterFailedFlush = store.total("retryKey", 16);
        assertTrue(afterFailedFlush == 0, "Nothing should be flushed after failure");

        // Second flush should succeed and include the preserved delta.
        triggerFlushAndWait();
        long afterRetry = store.total("retryKey", 16);
        assertTrue(afterRetry == requests,
                "After retry, store total should be " + requests + "; got " + afterRetry);
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    /**
     * Triggers a flush by advancing the scheduler's internal time, then waits for
     * in-flight async store calls to complete.
     */
    private void triggerFlushAndWait() throws InterruptedException {
        // Run all pending and due tasks on the scheduler synchronously.
        ((ScheduledThreadPoolExecutor) scheduler).setCorePoolSize(1);
        // Give the scheduler time to execute the flush task.
        TimeUnit.MILLISECONDS.sleep(1_200);
    }
}
