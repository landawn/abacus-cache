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
 * An immutable snapshot of cache statistics at a specific point in time.
 * This record provides comprehensive metrics about cache performance and usage,
 * including hit rates, miss counts, evictions, and memory consumption.
 *
 * <p>As a Java record, this class automatically generates the following members:
 * <ul>
 *   <li>Accessor methods: {@code capacity()}, {@code size()}, {@code putCount()}, {@code getCount()},
 *       {@code hitCount()}, {@code missCount()}, {@code evictionCount()}, {@code maxMemory()}, {@code dataSize()}.</li>
 *   <li>{@code equals(Object)}: compares all components for equality.</li>
 *   <li>{@code hashCode()}: generates a hash code based on all components.</li>
 *   <li>{@code toString()}: returns a string representation of all components.</li>
 * </ul>
 *
 * <p>Instances are immutable and thread-safe. Once created, the captured values cannot change;
 * to get updated statistics, call the implementation's {@code stats()} method again to obtain a
 * new snapshot. {@code stats()} is not part of the {@link Cache} interface: {@link LocalCache#stats()}
 * and {@link CaffeineCache#stats()} return this record, the off-heap caches return the separate
 * {@link OffHeapCacheStats} record, and {@link Ehcache} and {@link DistributedCache} expose no snapshot.
 *
 * <p><b>Statistics categories:</b>
 * <ul>
 *   <li><b>Capacity metrics:</b> {@code capacity()} (adapter-reported policy limit) and {@code size()} (current number of entries).</li>
 *   <li><b>Operation counts:</b> {@code putCount()} (total puts) and {@code getCount()} (total gets).</li>
 *   <li><b>Performance metrics:</b> {@code hitCount()} (values found) and {@code missCount()} (values absent, not necessarily failed operations).</li>
 *   <li><b>Eviction metrics:</b> {@code evictionCount()} (total entries removed by eviction).</li>
 *   <li><b>Memory metrics:</b> {@code maxMemory()} (maximum allowed memory) and {@code dataSize()} (current memory usage).</li>
 * </ul>
 *
 * <p><b>Thread Safety:</b> Instances are immutable and thread-safe; multiple threads may read
 * the statistics concurrently without external synchronization.
 *
 * <p><b>&#9888;&#65039; Adapter-reported metrics:</b> values reflect what the backing implementation
 * exposes. For example, an unbounded adapter may report {@code capacity == 0}, and an adapter
 * with statistics recording disabled may report zero operation counters even after use. Treat
 * zero as an implementation-specific reported value, not universally as proof that no capacity
 * or operations exist.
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
 * // Check cache utilization. Capacity 0 can mean unbounded/unreported, so do not divide by it.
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
 * // Evictions may reflect capacity pressure or ordinary expiration.
 * if (stats.evictionCount() > 0) {
 *     System.out.println("Warning: Cache is experiencing evictions: " + stats.evictionCount());
 *     System.out.println("Review capacity and expiration settings if the hit rate is too low");
 * }
 *
 * // Note: this record does not enforce getCount() == hitCount() + missCount() or
 * // dataSize() <= maxMemory(). LocalCache and CaffeineCache derive getCount() from the hit and miss
 * // counts of the same snapshot (CaffeineCache saturating it at Long.MAX_VALUE), but a custom producer
 * // may sample them independently, and under concurrent load the hit and miss counts are not read
 * // atomically with size(), putCount(), or evictionCount(), so do not assert cross-counter relationships.
 * double requestCount = (double) stats.hitCount() + stats.missCount();
 * System.out.printf("Requests: %.0f, reported: %d%n", requestCount, stats.getCount());
 * }</pre>
 *
 * @param capacity the capacity reported by the cache adapter; depending on the backing cache this
 *                 may be an entry limit, another policy limit, or {@code 0} when unbounded/unreported.
 *                 Must be non-negative.
 * @param size the current number of entries stored in the cache at the time of this snapshot. This count
 *             may transiently include expired entries that have not yet been evicted. Must be non-negative.
 * @param putCount the cumulative put count reported by the adapter. Must be non-negative.
 * @param getCount the cumulative get count reported by the adapter. Must be non-negative.
 *                 The built-in adapters report {@code hitCount + missCount} (saturated at
 *                 {@link Long#MAX_VALUE} by {@link CaffeineCache}); the record does not enforce that relationship.
 * @param hitCount the number of get operations that successfully found and returned a cached value.
 *                 Must be non-negative. Not checked against {@code getCount}.
 * @param missCount the number of get operations that did not find a cached value (cache miss).
 *                  Must be non-negative. Not checked against {@code getCount}.
 * @param evictionCount the total number of entries that have been evicted from the cache due to
 *                      capacity constraints or expiration policies (TTL or idle timeout).
 *                      Must be non-negative.
 * @param maxMemory the maximum memory in bytes allocated for the cache. A value of {@code -1} indicates
 *                  that no memory limit is configured or that the underlying cache does not track memory
 *                  usage. Must be {@code -1} or non-negative.
 * @param dataSize the total size in bytes of all data currently stored in the cache at the time
 *                 of this snapshot. Should not exceed {@code maxMemory} if memory limits are
 *                 enforced; a value of {@code -1} indicates that the underlying cache does not
 *                 track memory usage. Must be {@code -1} or non-negative.
 * @see Cache
 * @see LocalCache#stats()
 * @see CaffeineCache#stats()
 */
public record CacheStats(int capacity, int size, long putCount, long getCount, long hitCount, long missCount, long evictionCount, long maxMemory,
        long dataSize) {

    /**
     * Compact constructor that enforces the documented non-negative invariant on every component
     * except {@code maxMemory} and {@code dataSize}, which additionally allow {@code -1} as a
     * sentinel meaning "not tracked by the underlying cache implementation". The cross-component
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
     * The rate is computed as {@code hitCount / ((double) hitCount + missCount)}.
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
     * The rate is computed as {@code missCount / ((double) hitCount + missCount)}.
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
