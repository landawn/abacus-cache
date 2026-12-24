/*
 * Copyright 2025 Haiyang Li. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.cache;

/**
 * Immutable measurements from {@link LocalCache#stats()} or {@link CaffeineCache#stats()}.
 * Request a new snapshot to see later activity. A producer can sample individual counters
 * at different times, so concurrent operations may affect only some measurements.
 *
 * <p>Interpret capacity in the units of the configured eviction policy. For a weight-bounded
 * Caffeine cache it measures weight, while {@link #size()} counts entries. A capacity of
 * zero can indicate an unbounded cache or an explicit zero limit. Caffeine's hit, miss
 * and eviction counts remain zero unless statistics recording is enabled.
 * A bulk lookup can count several hits and misses. Caffeine reports activity across
 * the whole delegate, including direct access by other callers. Its wrapper tracks
 * successful writes separately, counting each entry it writes through a bulk or
 * conditional operation even when the delegate has statistics disabled.
 *
 * <p>Off-heap caches expose {@link OffHeapCacheStats} separately. The common {@link Cache}
 * interface has no statistics method.
 *
 * <p>Inspired by <a href="https://github.com/ben-manes/caffeine">Caffeine</a>'s cache statistics concept.
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // Create a cache and perform operations
 * LocalCache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
 * cache.put("user1", new User("Alice", 25));
 * cache.put("user2", new User("Bob", 30));
 * cache.get("user1");   // hit
 * cache.get("user3");   // miss
 *
 * // Get statistics snapshot
 * CacheStats stats = cache.stats();
 *
 * // Calculate cache hit rate (the helper avoids long overflow in hitCount + missCount)
 * double hitRate = stats.hitRate();
 * System.out.printf("Cache hit rate: %.2f%%%n", hitRate * 100);
 *
 * // This LocalCache measures both size and capacity in entries. For a weighted Caffeine cache,
 * // compare the delegate's weighted size to its maximum weight instead.
 * if (stats.capacity() > 0) {
 *     double utilizationPercent = (double) stats.size() / stats.capacity() * 100;
 *     System.out.printf("Cache utilization: %d/%d entries (%.1f%%)%n",
 *         stats.size(), stats.capacity(), utilizationPercent);
 * } else {
 *     System.out.printf("Cache size: %d entries (capacity unreported)%n", stats.size());
 * }
 *
 * // Monitor memory usage
 * if (stats.maxMemory() > 0 && stats.dataSize() >= 0) {
 *     double memoryUsagePercent = (double) stats.dataSize() / stats.maxMemory() * 100;
 *     System.out.printf("Memory usage: %d/%d bytes (%.1f%%)%n",
 *         stats.dataSize(), stats.maxMemory(), memoryUsagePercent);
 * }
 *
 * // Evictions include ordinary expiration as well as capacity pressure.
 * System.out.printf("Requests: %d, evictions: %d%n", stats.getCount(), stats.evictionCount());
 * cache.close();
 * }</pre>
 *
 * @param capacity the capacity reported by the cache adapter; depending on the backing cache this
 *                 may be an entry limit, another policy limit, or {@code 0} when unbounded/unreported.
 *                 Must be non-negative.
 * @param size the reported entry count, which may be an estimate and may include expired
 *             entries awaiting cleanup. Must be non-negative.
 * @param putCount the cumulative count of successful writes reported by the adapter. Must be non-negative.
 * @param getCount the cumulative number of recorded lookups. Must be non-negative.
 *                 The built-in adapters report {@code hitCount + missCount} (saturated at
 *                 {@link Long#MAX_VALUE} by {@link CaffeineCache}); the record does not enforce that relationship.
 * @param hitCount the number of recorded lookups that found an entry. A pool hit can count
 *                 even when a pre-existing adapter in a supplied pool wraps {@code null}.
 *                 Must be non-negative. Not checked against {@code getCount}.
 * @param missCount the number of recorded lookups that found no available entry.
 *                  Must be non-negative. Not checked against {@code getCount}.
 * @param evictionCount the number of automatic removals reported by the cache, including
 *                      capacity eviction, expiration, and collection of weak or soft references
 *                      where supported. Must be non-negative.
 * @param maxMemory the configured limit in bytes, or {@code -1} when unlimited or unreported.
 *                  A configured limit does not imply that the memory is reserved.
 * @param dataSize the reported size in bytes, or {@code -1} when unmeasured. A pool can measure
 *                 entries at admission without imposing a limit. Later changes to mutable
 *                 values may leave those measurements unchanged.
 * @see Cache
 * @see LocalCache#stats()
 * @see CaffeineCache#stats()
 */
public record CacheStats(int capacity, int size, long putCount, long getCount, long hitCount, long missCount, long evictionCount, long maxMemory,
        long dataSize) {

    /**
     * Compact constructor that enforces the documented non-negative invariant on every component
     * except {@code maxMemory} and {@code dataSize}, which additionally allow {@code -1} as a
     * sentinel for an absent memory limit or an unmeasured data size. The cross-component
     * relationship {@code getCount == hitCount + missCount} is intentionally <em>not</em> enforced:
     * {@link CaffeineCache} saturates {@code getCount} at {@link Long#MAX_VALUE} once the sum would
     * overflow, and a custom producer may sample the counters independently of each other.
     *
     * @throws IllegalArgumentException if any non-memory component is negative, or if
     *         {@code maxMemory} or {@code dataSize} is less than {@code -1}
     */
    public CacheStats {
        if (capacity < 0 || size < 0 || putCount < 0 || getCount < 0 || hitCount < 0 || missCount < 0 || evictionCount < 0 || maxMemory < -1 || dataSize < -1) {
            throw new IllegalArgumentException("CacheStats components must be non-negative (maxMemory/dataSize may also be -1 for 'not tracked'); got capacity="
                    + capacity + ", size=" + size + ", putCount=" + putCount + ", getCount=" + getCount + ", hitCount=" + hitCount + ", missCount=" + missCount
                    + ", evictionCount=" + evictionCount + ", maxMemory=" + maxMemory + ", dataSize=" + dataSize);
        }
    }

    /**
     * Returns the cache hit rate as a fraction in {@code [0.0, 1.0]}.
     * Uses the recorded hits and misses even when {@link #getCount()} has saturated.
     *
     * <pre>{@code
     * CacheStats sample = new CacheStats(100, 2, 2, 4, 3, 1, 0, -1, -1);
     * sample.hitRate();    // returns 0.75 for three hits in four lookups
     * }</pre>
     *
     * @return the ratio of {@code hitCount} to {@code hitCount + missCount}, or {@code 0.0} when
     *         {@code hitCount + missCount == 0}
     * @see #missRate()
     */
    public double hitRate() {
        // Convert before adding so two valid, non-negative long counters cannot overflow their
        // denominator and produce a negative or out-of-range rate.
        final double requestCount = (double) hitCount + missCount;
        return requestCount == 0.0D ? 0.0D : hitCount / requestCount;
    }

    /**
     * Returns the cache miss rate as a fraction in {@code [0.0, 1.0]}.
     * A cache with no recorded lookups reports zero for both rates.
     *
     * <pre>{@code
     * CacheStats idle = new CacheStats(100, 0, 0, 0, 0, 0, 0, -1, -1);
     * idle.hitRate();    // returns 0.0
     * idle.missRate();   // also returns 0.0
     * }</pre>
     *
     * @return the ratio of {@code missCount} to {@code hitCount + missCount}, or {@code 0.0} when
     *         {@code hitCount + missCount == 0}
     * @see #hitRate()
     */
    public double missRate() {
        final double requestCount = (double) hitCount + missCount;
        return requestCount == 0.0D ? 0.0D : missCount / requestCount;
    }
}
