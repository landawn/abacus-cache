/*
 * Copyright (C) 2015 HaiYang Li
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

import static com.landawn.abacus.cache.DistributedCacheClient.DEFAULT_TIMEOUT;

import java.lang.reflect.Modifier;
import java.util.HexFormat;
import java.util.concurrent.RejectedExecutionException;

import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.TypeAttrParser;

/**
 * Creates local, off-heap and distributed caches and adapts configured Caffeine and Ehcache
 * instances. Use the typed factories to supply objects directly or {@link #createCache(String)}
 * to read a provider specification from trusted configuration.
 *
 * <p>Time arguments are in milliseconds. Native capacities count 1 MiB segments, while
 * local capacity counts entries. Retain caches for reuse and call {@link Cache#close()}
 * when their owning component shuts down. See each factory for ownership of supplied resources.
 *
 * <p>Choose a factory according to the resources the cache should own.
 * <ul>
 * <li>Local caches close the underlying pool, including one supplied by the caller.</li>
 * <li>Off-heap caches release their native memory. Budget heap space for keys and metadata too.</li>
 * <li>The Caffeine and Ehcache factories leave the supplied delegate under caller control.</li>
 * <li>Distributed caches disconnect their client. Server entries keep their existing expiration.</li>
 * </ul>
 *
 * @see LocalCache
 * @see OffHeapCache
 * @see ForeignMemoryOffHeapCache
 * @see CaffeineCache
 * @see Ehcache
 * @see DistributedCache
 * @see SpyMemcached
 * @see JRedis
 * @see JRedisCluster
 */
public final class CacheFactory {

    private CacheFactory() {
    }

    /**
     * Creates a new LocalCache with the specified capacity and eviction delay.
     * Uses default TTL ({@link Cache#DEFAULT_LIVE_TIME}, 3 hours) and default idle time
     * ({@link Cache#DEFAULT_MAX_IDLE_TIME}, 30 minutes).
     *
     * <p>The eviction delay controls how frequently the cache scans for and removes
     * expired entries. A value of 0 disables the periodic eviction scan; entries can
     * still be lazily evicted when accessed.
     *
     * <pre>{@code
     * LocalCache<String, String> cache = CacheFactory.createLocalCache(1000, 60_000);
     * try {
     *     cache.put("color", "blue");     // uses the default lifetime and idle timeout
     *     cache.getOrNull("color");       // returns "blue"
     * } finally {
     *     cache.close();                  // releases the pool and stops periodic eviction
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @param evictDelay the delay in milliseconds between eviction runs (0 to disable periodic eviction, must be non-negative)
     * @return a new LocalCache instance with the specified configuration
     * @throws IllegalArgumentException if {@code capacity} is not positive or {@code evictDelay} is negative
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the pool's maintenance scheduler rejects the eviction task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers its shutdown hook
     * @see #createLocalCache(int, long, long, long)
     * @see #createLocalCache(KeyedObjectPool)
     * @see #createLocalCache(KeyedObjectPool, long, long)
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final int capacity, final long evictDelay)
            throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        return new LocalCache<>(capacity, evictDelay);
    }

    /**
     * Creates a local cache with configurable expiration and periodic maintenance. An entry
     * expires when its age or time since last access exceeds the corresponding limit.
     * Both limits can be disabled independently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, String> cache = CacheFactory.createLocalCache(128, 0, 60_000, 5_000);
     * try {
     *     cache.put("theme", "blue");   // expires at one minute or after five idle seconds, whichever comes first
     * } finally {
     *     cache.close();                // closes the local pool
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @param evictDelay the delay in milliseconds between eviction runs (0 to disable periodic eviction, must be non-negative)
     * @param defaultLiveTime the default time-to-live in milliseconds for entries added without explicit TTL (0 or negative for no expiration)
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries added without explicit idle time (0 or negative for no idle timeout)
     * @return a new LocalCache instance with the specified configuration
     * @throws IllegalArgumentException if {@code capacity} is not positive or {@code evictDelay} is negative
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the pool's maintenance scheduler rejects the eviction task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers its shutdown hook
     * @see #createLocalCache(int, long)
     * @see #createLocalCache(KeyedObjectPool)
     * @see #createLocalCache(KeyedObjectPool, long, long)
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final int capacity, final long evictDelay, final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        return new LocalCache<>(capacity, evictDelay, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * Uses the supplied pool for all storage, capacity, and maintenance decisions, with the
     * framework default TTL ({@link Cache#DEFAULT_LIVE_TIME}) and idle time ({@link Cache#DEFAULT_MAX_IDLE_TIME}).
     * Closing the returned cache closes this pool. Give it a dedicated pool.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, String> cache = CacheFactory.createLocalCache(pool);
     * cache.close();     // closes the supplied pool
     * pool.isClosed();   // returns true
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param pool the pre-configured KeyedObjectPool to use for managing cache entries (must not be null)
     * @return a new LocalCache instance configured with the specified pool
     * @throws IllegalArgumentException if pool is null
     * @see #createLocalCache(KeyedObjectPool, long, long)
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final KeyedObjectPool<K, PoolableAdapter<V>> pool) throws IllegalArgumentException {
        return new LocalCache<>(pool);
    }

    /**
     * Uses the supplied pool for all storage, capacity and maintenance decisions.
     * Closing the returned cache closes this pool. Give it a dedicated pool.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, String> cache = CacheFactory.createLocalCache(pool, 0, 30_000);
     * try {
     *     cache.put("theme", "blue");   // uses only a 30-second idle timeout
     * } finally {
     *     cache.close();                // releases the supplied pool
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param pool the pre-configured KeyedObjectPool to use for managing cache entries (must not be null)
     * @param defaultLiveTime the default time-to-live in milliseconds for entries added without explicit TTL (0 or negative for no expiration)
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries added without explicit idle time (0 or negative for no idle timeout)
     * @return a new LocalCache instance configured with the specified pool
     * @throws IllegalArgumentException if pool is null
     * @see #createLocalCache(int, long)
     * @see #createLocalCache(int, long, long, long)
     * @see #createLocalCache(KeyedObjectPool)
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final KeyedObjectPool<K, PoolableAdapter<V>> pool, final long defaultLiveTime,
            final long defaultMaxIdleTime) throws IllegalArgumentException {
        return new LocalCache<>(pool, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * Creates a new {@link OffHeapCache} with the specified off-heap capacity, using the default
     * eviction delay (3000 ms) and the framework default TTL ({@link Cache#DEFAULT_LIVE_TIME}) and idle time
     * ({@link Cache#DEFAULT_MAX_IDLE_TIME}). The cache stores values in native (off-heap) memory using
     * {@code sun.misc.Unsafe}, so on JDK 24+ run it with {@code --sun-misc-unsafe-memory-access=allow}
     * (see {@link OffHeapCache}); for the {@code java.lang.foreign} (Foreign Function &amp; Memory) backend,
     * which needs no such flag, use {@link #createForeignMemoryOffHeapCache(int)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(16);
     * try {
     *     cache.stats().allocatedMemory();   // returns 16_777_216 bytes
     * } finally {
     *     cache.close();                     // releases the native region
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @return a new OffHeapCache instance with the specified capacity
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if the native allocation cannot be reserved, or if the Java heap cannot
     *         hold the per-megabyte segment bookkeeping
     * @throws IllegalStateException if shutdown-hook registration is attempted during JVM shutdown
     * @throws RejectedExecutionException if the maintenance scheduler rejects the eviction task (this
     *         overload always schedules one, using the default eviction delay)
     * @see #createOffHeapCache(int, long)
     * @see #createOffHeapCache(int, long, long, long)
     * @see OffHeapCache#builder()
     */
    public static <K, V> OffHeapCache<K, V> createOffHeapCache(final int capacityInMB)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        return new OffHeapCache<>(capacityInMB);
    }

    /**
     * Creates a new {@link OffHeapCache} with the specified off-heap capacity and eviction delay,
     * using the framework default TTL ({@link Cache#DEFAULT_LIVE_TIME}) and idle time
     * ({@link Cache#DEFAULT_MAX_IDLE_TIME}).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(16, 0);
     * try {
     *     cache.put("index", bytes);   // uses default expiration even with periodic scanning disabled
     * } finally {
     *     cache.close();               // releases the native region
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @param evictDelay the delay in milliseconds between eviction runs; {@code 0} or a negative
     *                   value disables periodic eviction
     * @return a new OffHeapCache instance with the specified configuration
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if the native allocation cannot be reserved, or if the Java heap cannot
     *         hold the per-megabyte segment bookkeeping
     * @throws IllegalStateException if shutdown-hook registration is attempted during JVM shutdown
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance
     *         scheduler rejects its task
     * @see #createOffHeapCache(int)
     * @see #createOffHeapCache(int, long, long, long)
     */
    public static <K, V> OffHeapCache<K, V> createOffHeapCache(final int capacityInMB, final long evictDelay)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        return new OffHeapCache<>(capacityInMB, evictDelay);
    }

    /**
     * Creates a new {@link OffHeapCache} with fully customized off-heap capacity, eviction delay,
     * and default expiration behavior.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(16, 5_000, 60_000, 0);
     * try {
     *     cache.put("index", bytes);   // expires after a minute, independent of access
     * } finally {
     *     cache.close();               // cancels maintenance and frees native memory
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @param evictDelay the delay in milliseconds between eviction runs; {@code 0} or a negative
     *                   value disables periodic eviction
     * @param defaultLiveTime the default time-to-live in milliseconds for entries added without explicit TTL (0 or negative for no expiration)
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries added without explicit idle time (0 or negative for no idle timeout)
     * @return a new OffHeapCache instance with the specified configuration
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if the native allocation cannot be reserved, or if the Java heap cannot
     *         hold the per-megabyte segment bookkeeping
     * @throws IllegalStateException if shutdown-hook registration is attempted during JVM shutdown
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance
     *         scheduler rejects its task
     * @see #createOffHeapCache(int)
     * @see #createOffHeapCache(int, long)
     */
    public static <K, V> OffHeapCache<K, V> createOffHeapCache(final int capacityInMB, final long evictDelay, final long defaultLiveTime,
            final long defaultMaxIdleTime) throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        return new OffHeapCache<>(capacityInMB, evictDelay, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * Allocates a shared foreign-memory arena and checks for expired entries every three seconds.
     * Entries default to a three-hour lifetime and a 30-minute idle timeout, matching
     * {@link #createOffHeapCache(int)}. The arena is zero-filled at construction.
     * Use {@link ForeignMemoryOffHeapCache#builder()} to configure serialization or a secondary store.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * ForeignMemoryOffHeapCache<String, byte[]> cache = CacheFactory.createForeignMemoryOffHeapCache(16);
     * try {
     *     cache.stats().allocatedMemory();   // returns 16_777_216 bytes
     * } finally {
     *     cache.close();                     // closes the shared arena
     * }
     * }</pre>
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @return a cache backed by the Java Foreign Function &amp; Memory API
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if allocation of the arena or its metadata fails
     * @throws IllegalStateException if JVM shutdown prevents shutdown hook registration
     * @throws RejectedExecutionException if the maintenance scheduler rejects the task
     * @see #createForeignMemoryOffHeapCache(int, long)
     * @see #createForeignMemoryOffHeapCache(int, long, long, long)
     * @see ForeignMemoryOffHeapCache#builder()
     */
    public static <K, V> ForeignMemoryOffHeapCache<K, V> createForeignMemoryOffHeapCache(final int capacityInMB)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        return new ForeignMemoryOffHeapCache<>(capacityInMB);
    }

    /**
     * Creates a foreign-memory cache with a custom maintenance interval and the same
     * expiration defaults as {@link #createForeignMemoryOffHeapCache(int)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * ForeignMemoryOffHeapCache<String, byte[]> cache = CacheFactory.createForeignMemoryOffHeapCache(16, 0);
     * try {
     *     cache.getOrNull("index");   // checks expiry on access even with periodic scanning disabled
     * } finally {
     *     cache.close();              // closes the shared arena
     * }
     * }</pre>
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @param evictDelay milliseconds between maintenance passes, or a non-positive value to disable them
     * @return a new foreign-memory cache
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if allocation of the arena or its metadata fails
     * @throws IllegalStateException if JVM shutdown prevents shutdown hook registration
     * @throws RejectedExecutionException if enabled maintenance cannot be scheduled
     * @see #createForeignMemoryOffHeapCache(int)
     * @see #createForeignMemoryOffHeapCache(int, long, long, long)
     */
    public static <K, V> ForeignMemoryOffHeapCache<K, V> createForeignMemoryOffHeapCache(final int capacityInMB, final long evictDelay)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        return new ForeignMemoryOffHeapCache<>(capacityInMB, evictDelay);
    }

    /**
     * Creates a foreign-memory cache with explicit maintenance and expiration settings.
     * Disabling maintenance still allows expiry on access and eviction under memory pressure.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * ForeignMemoryOffHeapCache<String, byte[]> cache = CacheFactory.createForeignMemoryOffHeapCache(16, 5_000, 0, 60_000);
     * try {
     *     cache.put("index", bytes);   // expires after one idle minute, with no absolute lifetime limit
     * } finally {
     *     cache.close();               // cancels maintenance and closes the arena
     * }
     * }</pre>
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @param evictDelay milliseconds between maintenance passes, or a non-positive value to disable them
     * @param defaultLiveTime default lifetime in milliseconds, or a non-positive value for no age limit
     * @param defaultMaxIdleTime default idle timeout in milliseconds, or a non-positive value for no idle limit
     * @return a new foreign-memory cache
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if allocation of the arena or its metadata fails
     * @throws IllegalStateException if JVM shutdown prevents shutdown hook registration
     * @throws RejectedExecutionException if enabled maintenance cannot be scheduled
     * @see #createForeignMemoryOffHeapCache(int)
     * @see #createForeignMemoryOffHeapCache(int, long)
     */
    public static <K, V> ForeignMemoryOffHeapCache<K, V> createForeignMemoryOffHeapCache(final int capacityInMB, final long evictDelay,
            final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        return new ForeignMemoryOffHeapCache<>(capacityInMB, evictDelay, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * Wraps a pre-configured Caffeine cache as a framework {@link Cache} via {@link CaffeineCache}.
     * Configure size limits, expiration, and {@code recordStats()} on the Caffeine instance before
     * passing it in: the wrapper ignores the per-entry {@code liveTime}/{@code maxIdleTime} arguments.
     *
     * <p><b>Shared-instance impact:</b> Closing the returned {@link CaffeineCache} detaches the
     * wrapper and leaves {@code caffeineCache} and its entries intact (matching {@link #createEhcache}).
     * Use {@link CaffeineCache#CaffeineCache(com.github.benmanes.caffeine.cache.Cache, boolean)} with
     * {@code invalidateOnClose = true} to invalidate delegate entries on close.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * com.github.benmanes.caffeine.cache.Cache<String, User> delegate =
     *         com.github.benmanes.caffeine.cache.Caffeine.newBuilder().maximumSize(1000).recordStats().build();   // enables hit and miss counts
     * CaffeineCache<String, User> cache = CacheFactory.createCaffeineCache(delegate);
     * cache.close();   // the owner can still use the delegate
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param caffeineCache the underlying Caffeine cache instance to wrap (must not be null)
     * @return a new CaffeineCache wrapping the provided Caffeine instance
     * @throws IllegalArgumentException if {@code caffeineCache} is null
     */
    public static <K, V> CaffeineCache<K, V> createCaffeineCache(final com.github.benmanes.caffeine.cache.Cache<K, V> caffeineCache)
            throws IllegalArgumentException {
        return new CaffeineCache<>(caffeineCache);
    }

    /**
     * Wraps a pre-configured Ehcache 3.x cache as a framework {@link Cache} via {@link Ehcache}.
     * Configure tiers, expiration, and loaders/writers on the Ehcache instance (and its
     * {@code CacheManager}) before passing it in: the wrapper ignores the per-entry
     * {@code liveTime}/{@code maxIdleTime} arguments.
     *
     * <p><b>Shared-instance impact:</b> Closing the returned wrapper neither clears nor closes
     * {@code ehcache}; its lifecycle stays with its {@code CacheManager} or, for a standalone
     * {@link org.ehcache.UserManagedCache}, with the code that built it (matching
     * {@link #createCaffeineCache}). Use {@link Ehcache#Ehcache(org.ehcache.UserManagedCache, boolean)}
     * with {@code closeOnClose = true} to close a standalone {@code UserManagedCache} when the wrapper
     * closes.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * org.ehcache.Cache<String, User> delegate = cacheManager.getCache("users", String.class, User.class);
     * Ehcache<String, User> cache = CacheFactory.createEhcache(delegate);
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param ehcache the underlying Ehcache 3.x cache instance to wrap (must not be null)
     * @return a new Ehcache wrapper around the provided Ehcache instance
     * @throws IllegalArgumentException if {@code ehcache} is null
     */
    public static <K, V> Ehcache<K, V> createEhcache(final org.ehcache.Cache<K, V> ehcache) throws IllegalArgumentException {
        return new Ehcache<>(ehcache);
    }

    /**
     * Wraps and takes ownership of a client with no key prefix. Keys use Base64 encoding.
     * The read circuit opens after 100 consecutive failures with a retry delay of 1,000 ms.
     * Closing the returned cache disconnects the client.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCache<String, String> cache = CacheFactory.createDistributedCache(client);
     * try {
     *     cache.getOrNull("abc");   // sends "YWJj" when the read circuit is closed
     * } finally {
     *     cache.close();            // disconnects the supplied client
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param client the distributed cache client to wrap (must not be null)
     * @return a new DistributedCache instance wrapping the provided client
     * @throws IllegalArgumentException if client is null
     * @see #createDistributedCache(DistributedCacheClient, String)
     * @see #createDistributedCache(DistributedCacheClient, String, int, long)
     * @see #createDistributedCache(DistributedCacheClient, String, int, long, long)
     * @see #createCache(String)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client) throws IllegalArgumentException {
        return new DistributedCache<>(client);
    }

    /**
     * Wraps a client with the default read circuit breaker and a literal key prefix.
     * Use a distinct prefix ending with a delimiter outside the Base64 alphabet, such as
     * {@code "users:"}. A prefix does not limit the scope of {@link DistributedCache#clear()}.
     *
     * <p>Only successful construction transfers ownership. Closing the cache disconnects the client.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCache<String, String> cache = CacheFactory.createDistributedCache(client, "colors:");
     * try {
     *     cache.remove("abc");   // removes the entry for "colors:YWJj"
     * } finally {
     *     cache.close();         // disconnects the supplied client
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param client the distributed cache client to wrap (must not be null)
     * @param keyPrefix the key prefix to prepend to all keys (can be empty string or null for no prefix)
     * @return a new DistributedCache instance wrapping the provided client with the specified key prefix
     * @throws IllegalArgumentException if client is null, or if keyPrefix contains a non-printable-ASCII
     *         character, a space, or a control character
     * @see #createDistributedCache(DistributedCacheClient)
     * @see #createDistributedCache(DistributedCacheClient, String, int, long)
     * @see #createDistributedCache(DistributedCacheClient, String, int, long, long)
     * @see #createCache(String)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client, final String keyPrefix)
            throws IllegalArgumentException {
        return new DistributedCache<>(client, keyPrefix);
    }

    /**
     * Wraps a client with a configurable read circuit breaker. See {@link DistributedCache#getOrNull}
     * for how reads count failures, recover and interact with concurrent operations. Writes always
     * go to the client.
     *
     * <p>Only successful construction transfers ownership. Closing the cache disconnects the client.
     *
     * <pre>{@code
     * DistributedCache<String, User> users = CacheFactory.createDistributedCache(
     *         new JRedis<User>("localhost:6379"), "users:", 50, 2000);   // probe again after 2 seconds
     * try {
     *     users.getOrNull("123");   // returns null on a miss or a suppressed read failure
     * } finally {
     *     users.close();            // disconnects the owned Redis client
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param client the distributed cache client to wrap (must not be null)
     * @param keyPrefix the key prefix to prepend to all keys (can be empty string or null for no prefix)
     * @param maxFailuresBeforeCircuitOpen number of consecutive read failures that opens the circuit
     *                             (must be non-negative); {@code 0} and {@code 1} both open it on the first failure
     * @param retryDelay milliseconds before retrying from the most recent failure, or zero to try every read
     * @return a new DistributedCache instance with custom circuit breaker configuration
     * @throws IllegalArgumentException if {@code client} is {@code null}, {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character, {@code maxFailuresBeforeCircuitOpen}
     *         is negative, or {@code retryDelay} is negative
     * @see #createDistributedCache(DistributedCacheClient)
     * @see #createDistributedCache(DistributedCacheClient, String)
     * @see #createDistributedCache(DistributedCacheClient, String, int, long, long)
     * @see #createCache(String)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client, final String keyPrefix,
            final int maxFailuresBeforeCircuitOpen, final long retryDelay) throws IllegalArgumentException {
        return new DistributedCache<>(client, keyPrefix, maxFailuresBeforeCircuitOpen, retryDelay);
    }

    /**
     * Wraps a client with a configurable read circuit breaker and default entry time-to-live.
     *
     * <p>Only successful construction transfers ownership. Closing the cache disconnects the client.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCache<String, String> cache = CacheFactory.createDistributedCache(client, "colors:", 3, 2_000, 60_000);
     * try {
     *     cache.put("theme", "blue");   // sends the default lifetime of one minute
     * } finally {
     *     cache.close();                // leaves stored entries to expire on the server
     * }
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param client the distributed cache client to wrap (must not be null)
     * @param keyPrefix the key prefix to prepend to all keys (can be empty string or null for no prefix)
     * @param maxFailuresBeforeCircuitOpen number of consecutive read failures that opens the circuit
     *                             (must be non-negative); {@code 0} and {@code 1} both open it on the first failure
     * @param retryDelay milliseconds before retrying from the most recent failure, or zero to try every read
     * @param defaultLiveTime default time-to-live in milliseconds for entries added via {@link Cache#put(Object, Object)}
     *                        ({@code 0} or negative for no expiration)
     * @return a new DistributedCache instance with custom circuit breaker and default TTL configuration
     * @throws IllegalArgumentException if {@code client} is {@code null}, {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character, {@code maxFailuresBeforeCircuitOpen}
     *         is negative, or {@code retryDelay} is negative
     * @see #createDistributedCache(DistributedCacheClient, String, int, long)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client, final String keyPrefix,
            final int maxFailuresBeforeCircuitOpen, final long retryDelay, final long defaultLiveTime) throws IllegalArgumentException {
        return new DistributedCache<>(client, keyPrefix, maxFailuresBeforeCircuitOpen, retryDelay, defaultLiveTime);
    }

    /**
     * Creates a cache from a trusted configuration string. Built-in provider names are
     * case-insensitive. Custom providers can run application code when instantiated.
     *
     * <p>Use {@code Memcached}, {@code Redis} (standalone shards) or {@code RedisCluster}
     * followed by a parenthesized server list, optional key prefix and optional timeout.
     * Put space-separated {@code host:port} addresses in the first argument. Use ASCII whitespace
     * for separators. Control characters other than ASCII whitespace, non-ASCII spaces and
     * unpaired UTF-16 surrogates are invalid anywhere in a built-in specification. Use brackets
     * around IPv6 literals. In Memcached and standalone Redis specifications, a comma starts
     * the next argument, so a second address after a comma becomes the prefix.
     *
     * <p>The Memcached provider uses {@link SpyMemcached}'s default redistribution policy.
     * With several servers, an immediate read can miss a write sent to an alternate while
     * the primary was connecting. To keep single-key operations on the primary, pass a
     * {@link SpyMemcached} configured with {@code FailureMode.Retry} to
     * {@link #createDistributedCache(DistributedCacheClient)}.
     *
     * <pre>{@code
     * String provider = "Memcached(host1:11211 host2:11211,users:)";
     * Cache<String, User> users = CacheFactory.createCache(provider);
     * try {
     *     users.getOrNull("123");   // reads a key in the users: namespace
     * } finally {
     *     users.close();            // stops the client's I/O thread
     * }
     * }</pre>
     *
     * <p>A lone option containing decimal digits and an optional sign is a timeout in milliseconds.
     * For example, {@code Redis(localhost:6379,5000)} sets a timeout. Supply a timeout after
     * a numeric prefix, as in {@code Redis(localhost:6379,123,5000)}. Quoting a number does
     * not change how it is classified. The default timeout is {@value DistributedCacheClient#DEFAULT_TIMEOUT} ms.
     * Timeouts must be positive, with a maximum of {@link Integer#MAX_VALUE} for Redis clients.
     * Redis applies the timeout separately to waiting for a connection, connecting and socket reads.
     * For Memcached, queue admission and value decoding can add time to the response wait.
     * The timeout is independent of the default lifetime of entries written with
     * {@link Cache#put(Object, Object)}, which is {@link Cache#DEFAULT_LIVE_TIME}.
     *
     * <p>Redis Cluster also accepts consecutive comma-separated seed endpoints. The first
     * non-endpoint ends the seed list. Additional seeds must have a valid canonical port (without
     * leading zeros) and a hostname, a dotted-quad IPv4 address without zero padding, or a
     * bracketed IPv6 literal. An IPv6 zone such as {@code %eth0} may follow the address
     * inside the brackets. URI separators such as {@code ?}, {@code #} and {@code @}
     * are invalid in the zone. An additional host consisting only of digits and dots must be a full
     * IPv4 address without a trailing dot. Other numeric forms, such as {@code 127.1:7000},
     * {@code 10.1.2.3.:7000}, or {@code tenant:001}, are interpreted as prefixes. Group servers in
     * the first argument to pass their addresses directly to the client. A final numeric option
     * immediately after an additional seed is ambiguous. For example, in
     * {@code RedisCluster(host:7000,tenant:1,1000)} the middle argument could be a seed or a
     * prefix. Group all seeds in the first argument, as in
     * {@code RedisCluster(host1:7000 host2:7000,3000)}, or supply a distinct prefix as in
     * {@code RedisCluster(host1:7000,host2:7000,users:,3000)}.
     *
     * <p>For a custom implementation supply its full binary or canonical class name. The class
     * is loaded without initialization, first by the library loader and then, if necessary, by
     * the thread context loader. It must be a concrete top-level or static nested {@link Cache}.
     * {@link TypeAttrParser} passes generic type arguments as leading strings, followed by a
     * string per constructor argument or one array of argument strings. For a parameterized
     * nested class, only the innermost class's type arguments are passed. Use empty parentheses
     * or a bare class name to invoke a no-argument constructor. The specification
     * {@code com.example.Caches.CustomCache(a,b)} passes two arguments to a custom cache.
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param provider the cache provider specification string in format "ClassName(param1,param2,...)" (must not be null, empty, or blank)
     * @return a new Cache instance configured according to the specification
     * @throws IllegalArgumentException if a required argument is missing, malformed, ambiguous
     *         or out of range, or the custom provider cannot be found or linked, has an unsupported
     *         type or lacks a matching constructor
     * @throws IllegalStateException for the Redis and RedisCluster providers, if the optional Kryo dependency
     *         (required by the Jedis cache clients) is not on the classpath or cannot be initialized
     * @throws UncheckedIOException if creating the Memcached client's selector or sockets fails
     * @throws RuntimeException if Redis client-pool setup, RedisCluster seed resolution, or initial
     *         topology discovery fails, or if reflective construction cannot access the custom cache's
     *         matching constructor or that constructor throws. A {@code RuntimeException} thrown by that
     *         constructor propagates as is; a checked exception or an {@link Error} (including a
     *         {@link LinkageError} raised while the constructor body runs) arrives wrapped in a
     *         {@code RuntimeException} whose cause is the original
     * @throws ExceptionInInitializerError if initialization of the custom cache class throws an exception.
     *         An {@link Error} raised by a static initializer propagates directly. After either failure,
     *         further attempts to initialize that class fail with {@link NoClassDefFoundError}
     * @see #createDistributedCache(DistributedCacheClient)
     * @see #createDistributedCache(DistributedCacheClient, String)
     * @see #createLocalCache(int, long)
     */
    public static <K, V> Cache<K, V> createCache(final String provider)
            throws IllegalArgumentException, IllegalStateException, UncheckedIOException, RuntimeException {
        if (Strings.isBlank(provider)) {
            throw new IllegalArgumentException("Provider specification cannot be null, empty, or blank");
        }

        final TypeAttrParser attrResult;

        try {
            attrResult = TypeAttrParser.parse(provider);
        } catch (final IllegalArgumentException e) {
            throw e;
        } catch (final RuntimeException e) {
            // The parser reports malformed DSL (e.g. an unbalanced parenthesis) as an
            // IllegalArgumentException itself. Any other low-level parser failure is surfaced as the
            // documented IllegalArgumentException instead of leaking the parser's internal exception.
            throw new IllegalArgumentException("Failed to parse provider specification: " + provider, e);
        }

        if (attrResult == null) {
            throw new IllegalArgumentException("Failed to parse provider specification: " + provider);
        }

        final String className = attrResult.getClassName();

        if (Strings.isEmpty(className)) {
            throw new IllegalArgumentException("Invalid provider specification: class name cannot be empty");
        }

        final boolean memcached = DistributedCacheClient.MEMCACHED.equalsIgnoreCase(className);
        final boolean redis = DistributedCacheClient.REDIS.equalsIgnoreCase(className);
        final boolean cluster = DistributedCacheClient.REDIS_CLUSTER.equalsIgnoreCase(className);

        if (memcached || redis || cluster) {
            if (N.notEmpty(attrResult.getTypeParameters())) {
                throw new IllegalArgumentException("Built-in provider does not accept type parameters: " + provider);
            }

            // Validate all options before a client can start a thread or discover cluster topology.
            // The parser strips Unicode whitespace from unquoted field boundaries. Inspect
            // the original text too, so a malformed host or prefix cannot silently change.
            checkConfigurationCharacters(provider, "provider specification");
            final ProviderParameters options = parseProviderParameters(className, attrResult.getParameters(), cluster);
            final DistributedCacheClient<V> client;

            if (memcached) {
                client = new SpyMemcached<>(options.serverUrl(), options.timeout());
            } else {
                final int timeout = checkRedisTimeout(options.timeout());
                client = redis ? new JRedis<>(options.serverUrl(), timeout) : new JRedisCluster<>(options.serverUrl(), timeout);
            }

            return newDistributedCacheOrDisconnect(client, options.keyPrefix());
        } else {
            final Class<?> cls = loadCustomCacheClass(className);

            if (!Cache.class.isAssignableFrom(cls)) {
                throw new IllegalArgumentException("Custom cache class must implement Cache: " + className);
            }

            final boolean unsupported;

            try {
                // Reject interfaces, abstract classes, enums, and non-static inner/local/anonymous classes
                // before TypeAttrParser.newInstance: otherwise an enum or inner class fails with a misleading
                // constructor error or triggers enclosing-class instantiation/static initialization first.
                unsupported = Modifier.isAbstract(cls.getModifiers()) || cls.isEnum() || cls.isLocalClass() || cls.isAnonymousClass()
                        || (cls.isMemberClass() && !Modifier.isStatic(cls.getModifiers()));

                // A class that loads can still refer to a missing enclosing class or constructor parameter
                // type. Link it here, which does not initialize it, so that such a failure is reported as an
                // unusable provider and stays distinct from an Error raised by its static initializer.
                cls.getDeclaredConstructors();
            } catch (final LinkageError e) {
                throw new IllegalArgumentException("Cannot link custom cache class: " + className, e);
            }

            if (unsupported) {
                throw new IllegalArgumentException("Custom cache class must be a concrete class (top-level or static nested, non-enum): " + className);
            }

            @SuppressWarnings("unchecked")
            final Cache<K, V> cache = TypeAttrParser.newInstance((Class<Cache<K, V>>) cls, provider);
            return cache;
        }
    }

    /**
     * Resolves a custom provider class without initializing it. Type validation must happen before
     * arbitrary user-selected static initialization: otherwise even a class that does not implement
     * {@link Cache} can execute its static initializer merely by appearing in configuration.
     *
     * @param className the fully qualified name of the custom cache class
     * @return the resolved, uninitialized class
     * @throws IllegalArgumentException if the class cannot be found, or its class file cannot be loaded
     *         (a {@link LinkageError}), by this library's classloader or by the thread context classloader
     */
    private static Class<?> loadCustomCacheClass(final String className) throws IllegalArgumentException {
        final ClassLoader libraryClassLoader = CacheFactory.class.getClassLoader();
        final ClassNotFoundException primaryFailure;

        try {
            return forNameWithoutInitializing(className, libraryClassLoader);
        } catch (final ClassNotFoundException e) {
            primaryFailure = e;
        }

        // In layered-classloader deployments (servlet containers, OSGi, some Spring Boot
        // setups), the user's custom cache class may be visible only to the application's
        // context classloader, so fall back to it before giving up. Loading remains deliberately
        // non-initializing; TypeAttrParser.newInstance initializes a validated Cache when needed.
        final ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();

        if (contextClassLoader != null && contextClassLoader != libraryClassLoader) {
            try {
                return forNameWithoutInitializing(className, contextClassLoader);
            } catch (final ClassNotFoundException contextFailure) {
                CacheCleanup.suppressOnce(primaryFailure, contextFailure);
            }
        }

        throw new IllegalArgumentException("Cannot find class: " + className, primaryFailure);
    }

    /**
     * Loads a class through {@code classLoader} without initializing it, accepting a nested class by
     * either its binary name ({@code com.example.Caches$MyCache}) or its canonical, dot-separated name
     * ({@code com.example.Caches.MyCache}).
     *
     * @param className the binary or canonical class name
     * @param classLoader the class loader to use
     * @return the resolved, uninitialized class
     * @throws ClassNotFoundException if no spelling can be loaded. The cause is the exact-name
     *         failure. Alternate spellings that found an unloadable class are reported as suppressed
     *         exceptions on this lookup's exception.
     */
    private static Class<?> forNameWithoutInitializing(final String className, final ClassLoader classLoader) throws ClassNotFoundException {
        try {
            return Class.forName(className, false, classLoader);
        } catch (final ClassNotFoundException | LinkageError e) {
            // A loader may cache its exception. Keep all diagnostics on a per-lookup wrapper so
            // retries and the context loader never append failures to a long-lived throwable.
            final ClassNotFoundException failure = new ClassNotFoundException(className, e);

            // Class.forName accepts only binary names, but the DSL accepted the canonical spelling of a
            // nested class while resolution went through ClassUtil.forName, and TypeAttrParser itself
            // normalizes "Owner<...>.Member" to the dotted "Owner.Member". Retry with the rightmost
            // remaining '.' turned into '$', innermost nesting level first, as ClassUtil.forName does.
            final StringBuilder binaryName = new StringBuilder(className);
            for (int dot = className.lastIndexOf('.'); dot > 0; dot = className.lastIndexOf('.', dot - 1)) {
                binaryName.setCharAt(dot, '$');

                try {
                    return Class.forName(binaryName.toString(), false, classLoader);
                } catch (final LinkageError linkage) {
                    // A wrong-case file name, missing superclass or unsupported class version
                    // can affect just this spelling. Still try the other names and loader.
                    failure.addSuppressed(new ClassNotFoundException(binaryName.toString(), linkage));
                } catch (final ClassNotFoundException retryFailure) {
                    // A custom loader may attach details or reuse one miss for multiple spellings.
                    if (retryFailure != e && retryFailure.getCause() != null) {
                        CacheCleanup.suppressOnce(failure, retryFailure);
                    }
                }
            }

            throw failure;
        }
    }

    /**
     * Wraps a client created by this factory and disconnects it if wrapper construction fails. The
     * clients are constructed eagerly ({@code SpyMemcached} spawns its IO thread,
     * {@code JRedisCluster} discovers cluster topology), so any constructor failure after that point
     * must not leave a live client thread/socket behind. Callers validate the key prefix with
     * {@link DistributedCache#checkKeyPrefix(String)} before building the client, so this cleanup is a
     * safeguard for unexpected failures (for example, an {@link Error}). It preserves a pending
     * interrupt and restores the interrupt flag if construction or cleanup throws {@link InterruptedException}.
     *
     * @param client the freshly constructed client to wrap
     * @param keyPrefix the key prefix, already validated, or {@code null} for no prefix
     * @return the wrapping {@link DistributedCache}
     * @throws IllegalArgumentException if {@code client} is {@code null}, or if {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character (the client is disconnected first)
     */
    private static <K, V> DistributedCache<K, V> newDistributedCacheOrDisconnect(final DistributedCacheClient<V> client, final String keyPrefix)
            throws IllegalArgumentException {
        try {
            return new DistributedCache<>(client, keyPrefix);
        } catch (final Throwable e) {
            CacheCleanup.collect(e, client::disconnect);
            throw e;
        }
    }

    /**
     * All built-in providers take a server list followed by an optional prefix and timeout.
     * Only Redis Cluster accepts additional comma-separated endpoints outside the first argument.
     * Once a token is classified as a prefix, only a timeout may follow it.
     */
    private static ProviderParameters parseProviderParameters(final String provider, final String[] parameters, final boolean cluster) {
        if (N.isEmpty(parameters)) {
            throw new IllegalArgumentException("Invalid provider specification: missing parameters");
        }
        if (Strings.isBlank(parameters[0])) {
            throw new IllegalArgumentException("Invalid provider specification: server URL cannot be empty or blank");
        }

        int seeds = 1;
        while (cluster && seeds < parameters.length && isRedisClusterSeedNodeParameter(parameters[seeds])) {
            seeds++;
        }

        final String url;
        if (seeds == 1) {
            url = parameters[0];
        } else {
            final StringBuilder joined = new StringBuilder(parameters[0]);
            for (int i = 1; i < seeds; i++) {
                joined.append(',').append(stripAsciiWhitespace(parameters[i]));
            }
            url = joined.toString();
        }
        return switch (parameters.length - seeds) {
            case 0 -> new ProviderParameters(url, null, DEFAULT_TIMEOUT);
            case 1 -> {
                final String option = parameters[seeds];
                if (!looksLikeTimeoutParameter(option)) {
                    yield new ProviderParameters(url, DistributedCache.checkKeyPrefix(option), DEFAULT_TIMEOUT);
                }

                // An endpoint-shaped prefix followed by a timeout looks just like another seed.
                // Silently choosing either interpretation can change the namespace of every key.
                if (seeds > 1) {
                    throw new IllegalArgumentException("Ambiguous RedisCluster parameters: " + Strings.join(parameters) + ". The token '"
                            + parameters[seeds - 1] + "' before the numeric timeout could be a seed node or a key prefix."
                            + " Group seeds as RedisCluster(host1:7000 host2:7000,3000) or use a distinct prefix such as tenant:1:.");
                }
                yield new ProviderParameters(url, null, parseTimeoutParameter(option));
            }
            case 2 -> new ProviderParameters(url, DistributedCache.checkKeyPrefix(parameters[seeds]), parseTimeoutParameter(parameters[seeds + 1]));
            default -> throw new IllegalArgumentException("Unsupported parameters for " + provider + ": " + Strings.join(parameters)
                    + (cluster ? ". Expected " + provider + "(seedNodes...[,keyPrefix[,timeout]]). The first non-endpoint ends the seed list."
                            : ". Expected " + provider + "(serverUrl[,keyPrefix[,timeout]])"));
        };
    }

    /**
     * Whether {@code address} is a syntactically complete IPv6 address (RFC 4291 text form): eight
     * groups of one to four hex digits, or fewer with exactly one {@code ::}, optionally ending in an
     * embedded dotted-quad IPv4 address that counts as two groups. Pure syntax; no name resolution.
     */
    static boolean isIpv6Address(final String address) {
        final int len = address.length();

        // The longest form has six four-digit groups followed by a dotted-quad IPv4 address.
        if (len < 2 || len > 45) {
            return false;
        }

        int groups = 0;
        boolean compressed = false;
        int i = 0;

        if (address.startsWith("::")) {
            compressed = true;
            i = 2;

            if (i == len) {
                return true;
            }
        } else if (address.charAt(0) == ':') {
            return false;
        }

        while (i < len) {
            final int groupStart = i;

            while (i < len && HexFormat.isHexDigit(address.charAt(i))) {
                i++;
            }

            if (i < len && address.charAt(i) == '.') {
                // An embedded IPv4 address must be the final component.
                if (!isIpv4Address(address.substring(groupStart))) {
                    return false;
                }

                groups += 2;
                break;
            }

            final int digits = i - groupStart;

            if (digits == 0 || digits > 4) {
                return false;
            }

            groups++;

            if (i == len) {
                break;
            }

            if (address.charAt(i) != ':') {
                return false;
            }

            i++;

            if (i < len && address.charAt(i) == ':') {
                if (compressed) {
                    return false; // only one "::" is allowed
                }

                compressed = true;
                i++;
            } else if (i == len) {
                return false; // a single trailing ':'
            }
        }

        return compressed ? groups <= 7 : groups == 8;
    }

    /**
     * Whether {@code address} is a dotted-quad IPv4 address in the strict RFC 3986 {@code dec-octet}
     * form: four octets in [0, 255], each one to three digits with no leading zero (so "0" is valid
     * but "00", "01", and "000000000000001" are not).
     */
    private static boolean isIpv4Address(final String address) {
        int octets = 0;
        int value = -1;
        int digits = 0;

        for (int i = 0, len = address.length(); i <= len; i++) {
            final char ch = i < len ? address.charAt(i) : '.';

            if (ch == '.') {
                if (value < 0 || ++octets > 4) {
                    return false;
                }

                value = -1;
                digits = 0;
            } else if (ch >= '0' && ch <= '9') {
                // Bound the octet's length and reject leading zeros: the value check alone would let
                // an arbitrarily long zero-prefixed octet such as 000000000000001 through.
                if (++digits > 3 || value == 0) {
                    return false;
                }

                value = value < 0 ? ch - '0' : value * 10 + (ch - '0');

                if (value > 255) {
                    return false;
                }
            } else {
                return false;
            }
        }

        return octets == 4;
    }

    private static boolean isRedisClusterSeedNodeParameter(final String parameter) {
        if (Strings.isEmpty(parameter)) {
            return false;
        }

        // Strip only ASCII whitespace (never control characters such as NUL) so malformed
        // quoted tokens like "\u0000127.0.0.2:7000" are never accepted as seed nodes.
        final String endpoint = stripAsciiWhitespace(parameter);
        final int portSeparatorIndex = endpoint.lastIndexOf(':');

        // Use the same port grammar as the client. Misclassifying "tenant:001" as
        // another seed silently removes the prefix from every key.
        if (portSeparatorIndex <= 0 || parseRedisPort(endpoint, portSeparatorIndex + 1) < 0) {
            return false;
        }

        if (endpoint.charAt(0) == '[') {
            // Only a complete IPv6 literal makes a seed node. A merely colon-bearing token such as
            // [a:b:c] is a key prefix; classifying it as a seed would silently drop the namespace.
            return portSeparatorIndex >= 4 && endpoint.charAt(portSeparatorIndex - 1) == ']'
                    && isBracketedIpv6Host(endpoint.substring(1, portSeparatorIndex - 1));
        }

        return isSeedHost(endpoint.substring(0, portSeparatorIndex));
    }

    /** Parses a canonical decimal port at the end of an endpoint, returning -1 for a non-port. */
    static int parseRedisPort(final String endpoint, final int start) {
        final int end = endpoint.length();
        if (start >= end || end - start > 5 || endpoint.charAt(start) == '0') {
            return -1;
        }

        int port = 0;
        for (int i = start; i < end; i++) {
            final char ch = endpoint.charAt(i);
            if (ch < '0' || ch > '9') {
                return -1;
            }
            port = port * 10 + (ch - '0');
        }

        return port <= 65535 ? port : -1;
    }

    static boolean isRedisHostDelimiter(final char ch) {
        return ":[],/\\?#@%".indexOf(ch) >= 0;
    }

    /**
     * Validates the contents of a bracketed {@code [ipv6]} or {@code [ipv6%zone]} host literal
     * without performing DNS resolution.
     */
    static boolean isBracketedIpv6Host(final String literal) {
        final int zoneIndex = literal.indexOf('%');

        if (zoneIndex >= 0) {
            if (zoneIndex == literal.length() - 1) {
                return false;
            }

            for (int i = zoneIndex + 1; i < literal.length(); i++) {
                final char ch = literal.charAt(i);

                // A zone is part of the host. Reject the same URI and list separators
                // as in an unbracketed hostname, including for additional cluster seeds.
                if (ch <= ' ' || ch >= 127 || isRedisHostDelimiter(ch)) {
                    return false;
                }
            }
        }

        return isIpv6Address(zoneIndex >= 0 ? literal.substring(0, zoneIndex) : literal);
    }

    private static boolean isSeedHost(final String host) {
        // An unusable additional seed silently discards a possible key prefix when discovery
        // succeeds via another server. Only DNS names may have a final root dot.
        final int end = host.endsWith(".") ? host.length() - 1 : host.length();
        if (end <= 0 || end > 253) {
            return false;
        }

        boolean numeric = true;
        boolean hasLetterOrDigit = false;
        int labelStart = 0;
        for (int i = 0; i <= end; i++) {
            final char ch = i == end ? '.' : host.charAt(i);
            if (ch == '.') {
                if (!hasLetterOrDigit || i - labelStart > 63 || host.charAt(labelStart) == '-' || host.charAt(i - 1) == '-') {
                    return false;
                }
                labelStart = i + 1;
                hasLetterOrDigit = false;
            } else if (ch >= '0' && ch <= '9') {
                hasLetterOrDigit = true;
            } else if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')) {
                hasLetterOrDigit = true;
                numeric = false;
            } else if (ch == '-' || ch == '_') {
                numeric = false;
            } else {
                return false; // Includes unbracketed IPv6.
            }
        }

        // The JDK also accepts abbreviated IPv4 forms such as 127.1. Treating arbitrary
        // numeric labels as hostnames would consume a prefix and silently switch namespaces.
        return !numeric || isIpv4Address(host);
    }

    private static boolean looksLikeTimeoutParameter(final String parameter) {
        return !Strings.isEmpty(parameter) && isSignedDecimalDigits(stripAsciiWhitespace(parameter));
    }

    /** Strips only standard ASCII whitespace characters, preserving control characters such as NUL so they fail validation. */
    private static String stripAsciiWhitespace(final String value) {
        int start = 0;
        int end = value.length();
        while (start < end && isAsciiWhitespace(value.charAt(start))) {
            start++;
        }
        while (end > start && isAsciiWhitespace(value.charAt(end - 1))) {
            end--;
        }
        return start == 0 && end == value.length() ? value : value.substring(start, end);
    }

    private static boolean isAsciiWhitespace(final int ch) {
        return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f' || ch == '\u000B';
    }

    // Address splitters can silently trim controls such as NUL, yet treat a non-ASCII
    // space as part of a hostname. Reject both before splitting or resolving any endpoint.
    static void checkServerListCharacters(final String serverUrl) {
        checkConfigurationCharacters(serverUrl, cs.serverUrl);
    }

    private static void checkConfigurationCharacters(final String value, final String name) {
        N.checkArgNotNull(value, name);
        for (int i = 0; i < value.length();) {
            final int ch = value.codePointAt(i);
            if (!isAsciiWhitespace(ch) && (Character.isISOControl(ch) || Character.isSpaceChar(ch) || Character.getType(ch) == Character.SURROGATE)) {
                throw new IllegalArgumentException("Invalid character in " + name + " at index " + i);
            }
            i += Character.charCount(ch);
        }
    }

    private static boolean isSignedDecimalDigits(final String value) {
        if (value.isEmpty()) {
            return false;
        }

        int index = 0;
        final char first = value.charAt(0);

        if (first == '+' || first == '-') {
            if (value.length() == 1) {
                return false;
            }

            index = 1;
        }

        for (; index < value.length(); index++) {
            final char ch = value.charAt(index);

            if (ch < '0' || ch > '9') {
                return false;
            }
        }

        return true;
    }

    /** Validated options for a built-in provider, before opening the client. */
    private record ProviderParameters(String serverUrl, String keyPrefix, long timeout) {
    }

    // Keep the range check independent of optional Jedis and Kryo classes. A malformed
    // provider should report its configuration error even when those libraries are absent.
    static int checkRedisTimeout(final long timeout) {
        N.checkArgPositive(timeout, cs.timeout);
        if (timeout > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("timeout exceeds maximum value: " + timeout + " (max: " + Integer.MAX_VALUE + ")");
        }
        return (int) timeout;
    }

    /**
     * Parses the optional timeout token from a {@code createCache(String)} provider specification,
     * shared by the Memcached, Redis, and RedisCluster branches to keep their parsing identical.
     *
     * @param timeoutValue the raw timeout token (in milliseconds); surrounding whitespace, which only a
     *                     quoted DSL argument can retain, is ignored exactly as by the disambiguation predicate
     * @return the parsed, strictly-positive timeout
     * @throws IllegalArgumentException if the token is not an optional sign followed by decimal
     *         digits, does not fit in a {@code long}, or is not positive
     */
    private static long parseTimeoutParameter(final String timeoutValue) throws IllegalArgumentException {
        // Accept exactly what looksLikeTimeoutParameter recognizes - an optional sign followed by
        // decimal digits - so the parser and the disambiguation predicate stay consistent.
        // Numbers.toLong alone would also accept hexadecimal forms and a trailing 'L'
        // ("0x1F4", "5000L"), which the predicate deliberately does not treat as timeouts; letting
        // those through here would make a token's meaning depend on which code path examined it.
        final String trimmed = timeoutValue == null ? "" : stripAsciiWhitespace(timeoutValue);

        if (!isSignedDecimalDigits(trimmed)) {
            throw new IllegalArgumentException("Invalid timeout parameter: " + timeoutValue + " (expected an optional sign followed by decimal digits)");
        }

        final long timeout;

        try {
            timeout = Long.parseLong(trimmed);
        } catch (final NumberFormatException e) {
            throw new IllegalArgumentException("Invalid timeout parameter: " + timeoutValue, e);
        }

        N.checkArgPositive(timeout, cs.timeout);

        return timeout;
    }
}
