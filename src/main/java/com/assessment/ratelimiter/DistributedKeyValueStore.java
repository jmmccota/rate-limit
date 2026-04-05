package com.assessment.ratelimiter;

import java.util.concurrent.CompletableFuture;

public interface DistributedKeyValueStore {
    /**
     * Increments the value at `key` by `delta` and returns the new total.
     * If the key does not exist it is initialised to 0 before incrementing.
     * `expirationSeconds` is set ONLY on first creation; subsequent calls ignore it.
     * The key is automatically deleted after expiration.
     */
    CompletableFuture<Integer> incrementByAndExpire(String key, int delta, int expirationSeconds) throws Exception;
}
