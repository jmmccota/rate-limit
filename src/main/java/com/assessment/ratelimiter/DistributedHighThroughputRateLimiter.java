package com.assessment.ratelimiter;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

public class DistributedHighThroughputRateLimiter {

    private static final int WINDOW_SECONDS = 60;

    /**
     * Number of shards per key.
     */
    private static final int NUM_SHARDS = 16;

    /**
     * How often the background thread flushes local counts to the store.
     * Lower values improve accuracy; higher values reduce store load.
     */
    private static final long FLUSH_INTERVAL_MS = 1_000; // 1000ms we can make it faster by reducing to 50ms for example.

    private final DistributedKeyValueStore store;
    private final ScheduledExecutorService scheduler;

    /**
     * Per (key, shard) local pending count — not yet flushed to the store.
     * LongAdder is optimised for high-contention increment-only use.
     */
    private final ConcurrentHashMap<String, LongAdder> localCounters = new ConcurrentHashMap<>();

    /**
     * Last known global count returned by the store for each (key, shard).
     * Written only by the flush thread; read by any thread in isAllowed.
     */
    private final ConcurrentHashMap<String, Long> globalCounts = new ConcurrentHashMap<>();

    public DistributedHighThroughputRateLimiter(DistributedKeyValueStore store) {
        this(store, Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "rate-limiter-flush");
            t.setDaemon(true);
            return t;
        }));
    }

    /** Package-private constructor to allow injecting a controlled scheduler in tests. */
    protected DistributedHighThroughputRateLimiter(DistributedKeyValueStore store, ScheduledExecutorService scheduler) {
        this.store = store;
        this.scheduler = scheduler;
        scheduler.scheduleAtFixedRate(this::flushAll, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Returns a future that resolves to `true` if the request should be allowed.
     *
     * This method is non-blocking: it increments a local `LongAdder` and reads 
     * the last-known global count — both O(1) in-memory operations with no network I/O.
     *
     * @param key identifies the rate-limited entity (e.g. client ID)
     * @param limit maximum allowed requests per 60-second window
     */
    public CompletableFuture<Boolean> isAllowed(String key, int limit) {
        // Distribute to a shard to spread write contention on flush.
        int shard = selectShard(key);
        String shardKey = shardKey(key, shard);

        // Increment local counter for this shard.
        localCounters.computeIfAbsent(shardKey, k -> new LongAdder()).increment();

        // Estimate current global usage = last flushed total (all shards) + local pending.
        long estimatedTotal = estimatedTotal(key, limit);

        // We compare against the per-shard limit portion to avoid requiring a cross-shard
        // read on every request. Instead, sum all shards known globals + local deltas.
        return CompletableFuture.completedFuture(estimatedTotal <= limit);
    }

    /**
     * Sums the last-known global counts for all shards of `key` plus any un-flushed
     * local deltas. This gives a conservative (slightly over-counting) estimate of how
     * many requests have been seen globally in the current window.
     */
    private long estimatedTotal(String key, int limit) {
        long total = 0;
        for (int s = 0; s < NUM_SHARDS; s++) {
            String sk = shardKey(key, s);
            total += globalCounts.getOrDefault(sk, 0L);
            LongAdder adder = localCounters.get(sk);
            if (adder != null) {
                total += adder.longValue();
            }
        }
        return total;
    }

    /**
     * Iterates over all tracked shard keys and flushes any pending local counts to the
     * distributed store. Called by the background scheduler thread.
     *
     * The delta is snapshotted atomically via `LongAdder#sumThenReset()` so
     * in-flight increments during the flush are not lost.
     */
    private void flushAll() {
        for (String shardKey : localCounters.keySet()) {
            LongAdder adder = localCounters.get(shardKey);
            if (adder == null) { 
                continue; 
            }

            long delta = adder.sumThenReset();
            if (delta == 0) { 
                continue; 
            }

            try {
                store.incrementByAndExpire(shardKey, (int) Math.min(delta, Integer.MAX_VALUE), WINDOW_SECONDS)
                        .whenComplete((newGlobal, ex) -> {
                            if (ex != null) {
                                // Restore the delta so it is retried next cycle.
                                // Fail-open: we do NOT block future requests; we just keep
                                // using the stale global count until the store recovers.
                                adder.add(delta);
                            } else if (newGlobal != null) {
                                globalCounts.put(shardKey, (long) newGlobal);
                            }
                        });
            } catch (Exception e) {
                // incrementByAndExpire may throw synchronously; same recovery as above.
                adder.add(delta);
            }
        }
    }

    /** Exposed for clean teardown in tests. */
    public void shutdown() {
        scheduler.shutdown();
    }

    // --- helpers --- In a real implementation, we might want a more sophisticated sharding strategy to avoid hotspots.

    private static int selectShard(String key) {
        // Spread keys uniformly across shards using the key's hash.
        // This is deterministic per JVM run, which is fine — the store handles the sum.
        return Math.abs(key.hashCode() % NUM_SHARDS);
    }

    private static String shardKey(String key, int shard) {
        return key + ":" + shard;
    }
}
