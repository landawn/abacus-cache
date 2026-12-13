/*
 * Copyright (C) 2017 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.cache;

import java.util.concurrent.RejectedExecutionException;

/**
 * Legacy name for an on-heap {@link LocalCache}. To migrate a no-argument construction,
 * use {@code new LocalCache<>(1024, 60_000L)}. Both other constructors accept the same
 * arguments as their {@code LocalCache} counterparts.
 *
 * @param <K> the key type
 * @param <V> the value type
 * @see LocalCache
 * @see CacheFactory
 *
 * @deprecated this is a compatibility wrapper, not a real Chronicle-Map adapter; its name collides
 *             with the unrelated OpenHFT {@code net.openhft.chronicle.map.ChronicleMap} and its
 *             behavior is plain {@link LocalCache}. Use {@link LocalCache} (or
 *             {@link CacheFactory#createLocalCache(int, long)}) directly instead. Scheduled for removal.
 */
@Deprecated(since = "2.8.1", forRemoval = true)
public class ChronicleMap<K, V> extends LocalCache<K, V> {

    /**
     * Creates a local cache with a capacity of 1024 entries,
     * an eviction scan delay of 60,000 ms (1 minute), and the default TTL/idle times defined by
     * {@link Cache#DEFAULT_LIVE_TIME} (3 hours) and {@link Cache#DEFAULT_MAX_IDLE_TIME} (30 minutes).
     *
     * <p>The equivalent construction after migration is
     * <pre>{@code
     * LocalCache<String, String> map = new LocalCache<>(1024, 60_000L);
     * try {
     *     map.put("k", "v");
     *     String value = map.getOrNull("k");
     * } finally {
     *     map.close();
     * }
     * }</pre>
     *
     * @throws RejectedExecutionException if the pool's maintenance scheduler rejects the eviction task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers
     *         its shutdown hook
     */
    public ChronicleMap() throws RejectedExecutionException, IllegalStateException {
        this(1024, 60_000L);
    }

    /**
     * Creates a local cache with the specified capacity and eviction delay,
     * using the default TTL/idle times defined by {@link Cache#DEFAULT_LIVE_TIME} (3 hours)
     * and {@link Cache#DEFAULT_MAX_IDLE_TIME} (30 minutes).
     *
     * <p>To migrate, pass the same arguments to {@link LocalCache#LocalCache(int, long)}.
     * For example, {@code new LocalCache<>(64, 0L)} keeps capacity eviction and on-access
     * expiration while disabling periodic scans.
     *
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @param evictDelay the delay in milliseconds between eviction runs (must be non-negative;
     *                   0 disables the background expiry scan, while capacity eviction and on-access expiry still apply)
     * @throws IllegalArgumentException if capacity is not positive or evictDelay is negative
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the pool's maintenance scheduler rejects the eviction task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers
     *         its shutdown hook
     */
    public ChronicleMap(final int capacity, final long evictDelay) throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        super(capacity, evictDelay);
    }

    /**
     * Creates a local cache with custom capacity, eviction delay, and default timings.
     * These defaults are used when entries are added via {@link #put(Object, Object)} without
     * explicit expiration; individual entries can override them by calling
     * {@link #put(Object, Object, long, long)}.
     *
     * <p>The same defaults and overrides apply after migrating to {@link LocalCache}.
     * <pre>{@code
     * LocalCache<String, String> map = new LocalCache<>(2_048, 30_000L, 3_600_000L, 300_000L);
     * try {
     *     map.put("user", "abc");                          // one hour TTL, five minutes idle
     *     map.put("session", "abc", 10_000L, 5_000L);      // ten seconds TTL, five seconds idle
     * } finally {
     *     map.close();
     * }
     * }</pre>
     *
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @param evictDelay the delay in milliseconds between eviction runs (must be non-negative;
     *                   0 disables the background expiry scan, while capacity eviction and on-access expiry still apply)
     * @param defaultLiveTime default TTL in milliseconds for entries added without explicit
     *                        expiration (0 or negative for no TTL expiration)
     * @param defaultMaxIdleTime default max idle time in milliseconds for entries added without
     *                           explicit expiration (0 or negative for no idle timeout)
     * @throws IllegalArgumentException if capacity is not positive or evictDelay is negative
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the pool's maintenance scheduler rejects the eviction task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers
     *         its shutdown hook
     */
    public ChronicleMap(final int capacity, final long evictDelay, final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        super(capacity, evictDelay, defaultLiveTime, defaultMaxIdleTime);
    }
}
