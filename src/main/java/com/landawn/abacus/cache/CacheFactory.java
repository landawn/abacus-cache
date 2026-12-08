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
import java.util.concurrent.RejectedExecutionException;
import java.util.function.LongFunction;

import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.TypeAttrParser;

/**
 * Factory class for creating various types of cache implementations.
 * This factory provides convenient methods to create local and distributed caches
 * with different configurations. It supports both programmatic creation and
 * string-based configuration for dynamic cache instantiation.
 *
 * <p>Supported cache types:
 * <ul>
 * <li>LocalCache - In-memory cache with eviction support</li>
 * <li>OffHeapCache - Off-heap (native memory) cache</li>
 * <li>CaffeineCache / Ehcache - wrappers around a pre-configured Caffeine or Ehcache 3.x instance</li>
 * <li>DistributedCache - Wrapper for distributed cache clients</li>
 * <li>Memcached - Via SpyMemcached client</li>
 * <li>Redis - Via JRedis client (standalone)</li>
 * <li>Redis Cluster - Via JRedisCluster client</li>
 * <li>Custom implementations via class name</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // Create local cache
 * LocalCache<String, User> localCache = CacheFactory.createLocalCache(
 *     1000,     // capacity
 *     60000,    // evict delay (1 minute)
 *     3600000,  // default TTL (1 hour)
 *     1800000   // default idle time (30 minutes)
 * );
 *
 * // Create distributed cache with Memcached. Multiple servers are SPACE-separated:
 * // a comma would make the second address be parsed as the key-prefix parameter.
 * Cache<String, User> memcached = CacheFactory.createCache(
 *     "Memcached(localhost:11211 localhost:11212)"
 * );
 *
 * // Create distributed cache with Redis and key prefix
 * Cache<String, User> redis = CacheFactory.createCache(
 *     "Redis(localhost:6379,myapp:cache:,5000)"
 * );
 * }</pre>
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

    /**
     * Private constructor to prevent instantiation of this utility class.
     */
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
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create cache with 1000 entries capacity, checking for expired entries every minute
     * LocalCache<String, User> cache = CacheFactory.createLocalCache(1000, 60000); // returns a non-null LocalCache
     * cache.put("user:123", user);                                                 // returns true (entry stored)
     * User retrieved = cache.getOrNull("user:123");                                // returns the stored user (null if absent/expired)
     *
     * // Edge cases (validated by the underlying constructor):
     * CacheFactory.createLocalCache(0, 60000);      // throws IllegalArgumentException (capacity must be positive)
     * CacheFactory.createLocalCache(1000, -1);      // throws IllegalArgumentException (evictDelay must be non-negative)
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
     * @see #createLocalCache(KeyedObjectPool, long, long)
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final int capacity, final long evictDelay)
            throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        return new LocalCache<>(capacity, evictDelay);
    }

    /**
     * Creates a new LocalCache with fully customized parameters.
     * This method provides complete control over cache capacity, eviction timing, and expiration behavior.
     *
     * <p>The defaultLiveTime (TTL) determines how long an entry remains in the cache from the time
     * it was added, regardless of access. The defaultMaxIdleTime determines how long an entry can
     * remain in the cache without being accessed before it expires.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create session cache: 500 capacity, check every 30s, expire after 30min or 15min idle
     * LocalCache<String, Session> cache = CacheFactory.createLocalCache(
     *     500,                                // capacity: 500 entries max
     *     30000,                              // evictDelay: check every 30 seconds
     *     1800000,                            // defaultLiveTime: 30 minutes TTL
     *     900000                              // defaultMaxIdleTime: 15 minutes idle timeout
     * );                                      // returns a non-null LocalCache
     * cache.put("session:abc123", session);   // returns true; uses default TTL and idle time
     *
     * // Edge case: capacity must be positive (TTL/idle of 0 are accepted as "no expiration")
     * CacheFactory.createLocalCache(0, 30000, 1800000, 900000);   // throws IllegalArgumentException (capacity must be positive)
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
     * @see #createLocalCache(KeyedObjectPool, long, long)
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final int capacity, final long evictDelay, final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        return new LocalCache<>(capacity, evictDelay, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * Creates a new LocalCache with a custom KeyedObjectPool.
     * This method is for advanced use cases requiring custom pool implementations for
     * fine-grained control over cache entry management, pooling strategies, or integration
     * with existing pool infrastructure.
     *
     * <p>The provided pool must be configured to handle PoolableAdapter objects and will
     * be used directly by the cache for all entry storage and retrieval operations.
     * The pool's capacity and eviction settings will override any defaults.
     *
     * <p><b>Ownership transfer:</b> The returned cache assumes ownership of {@code pool};
     * closing the cache closes the supplied pool. Do not share it with a component whose lifetime
     * extends beyond the cache.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create custom pool with specific configuration
     * KeyedObjectPool<String, PoolableAdapter<User>> customPool =
     *     PoolFactory.createKeyedObjectPool(1000, 60000);   // capacity 1000, 60s eviction delay
     *
     * // Create cache using the custom pool
     * LocalCache<String, User> cache = CacheFactory.createLocalCache(
     *     customPool,              // custom pool implementation (leads, so it cannot be confused
     *                              //   positionally with the capacity-first overloads)
     *     3600000,                 // defaultLiveTime: 1 hour
     *     1800000                  // defaultMaxIdleTime: 30 minutes
     * );                           // returns a non-null LocalCache backed by customPool
     * cache.put("user:123", user); // returns true (entry stored in customPool)
     *
     * // Edge case: a null pool is rejected
     * CacheFactory.createLocalCache((KeyedObjectPool<String, PoolableAdapter<User>>) null, 3600000L, 1800000L);
     *     // throws IllegalArgumentException (pool must not be null)
     * }</pre>
     *
     * <p><b>Parameter order:</b> unlike the {@code (capacity, evictDelay, ...)} overloads, this method
     * leads with the {@code pool} so the two {@code long} timing parameters cannot be mistaken for
     * {@code capacity}/{@code evictDelay}.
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
     */
    public static <K, V> LocalCache<K, V> createLocalCache(final KeyedObjectPool<K, PoolableAdapter<V>> pool, final long defaultLiveTime,
            final long defaultMaxIdleTime) throws IllegalArgumentException {
        return new LocalCache<>(defaultLiveTime, defaultMaxIdleTime, pool);
    }

    /**
     * Creates a new {@link OffHeapCache} with the specified off-heap capacity, using the default
     * eviction delay (3000 ms) and the framework default TTL ({@link Cache#DEFAULT_LIVE_TIME}) and idle time
     * ({@link Cache#DEFAULT_MAX_IDLE_TIME}). The cache stores values in native (off-heap) memory using
     * {@code sun.misc.Unsafe}, so on JDK 24+ run it with {@code --sun-misc-unsafe-memory-access=allow}
     * (see {@link OffHeapCache}); for the {@code java.lang.foreign} (Foreign Function &amp; Memory) backend,
     * which needs no such flag, use {@link ForeignMemoryOffHeapCache#builder()} directly.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(64);
     * cache.put("blob:1", new byte[1024]);
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the total off-heap memory to allocate, in megabytes (must be positive)
     * @return a new OffHeapCache instance with the specified capacity
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if the native allocation cannot be reserved, or if the Java heap cannot
     *         hold the per-megabyte segment bookkeeping
     * @throws RejectedExecutionException if the maintenance scheduler rejects the eviction task (this
     *         overload always schedules one, using the default eviction delay)
     * @throws IllegalStateException if shutdown-hook registration is attempted during JVM shutdown
     * @see #createOffHeapCache(int, long)
     * @see #createOffHeapCache(int, long, long, long)
     * @see OffHeapCache#builder()
     */
    public static <K, V> OffHeapCache<K, V> createOffHeapCache(final int capacityInMB)
            throws IllegalArgumentException, OutOfMemoryError, RejectedExecutionException, IllegalStateException {
        return new OffHeapCache<>(capacityInMB);
    }

    /**
     * Creates a new {@link OffHeapCache} with the specified off-heap capacity and eviction delay,
     * using the framework default TTL ({@link Cache#DEFAULT_LIVE_TIME}) and idle time
     * ({@link Cache#DEFAULT_MAX_IDLE_TIME}).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(64, 60_000L);
     * cache.put("blob:1", new byte[1024]);
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the total off-heap memory to allocate, in megabytes (must be positive)
     * @param evictDelay the delay in milliseconds between eviction runs; {@code 0} or a negative
     *                   value disables periodic eviction
     * @return a new OffHeapCache instance with the specified configuration
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if the native allocation cannot be reserved, or if the Java heap cannot
     *         hold the per-megabyte segment bookkeeping
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance
     *         scheduler rejects its task
     * @throws IllegalStateException if shutdown-hook registration is attempted during JVM shutdown
     * @see #createOffHeapCache(int)
     * @see #createOffHeapCache(int, long, long, long)
     */
    public static <K, V> OffHeapCache<K, V> createOffHeapCache(final int capacityInMB, final long evictDelay)
            throws IllegalArgumentException, OutOfMemoryError, RejectedExecutionException, IllegalStateException {
        return new OffHeapCache<>(capacityInMB, evictDelay);
    }

    /**
     * Creates a new {@link OffHeapCache} with fully customized off-heap capacity, eviction delay,
     * and default expiration behavior.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(64, 60_000L, 3_600_000L, 1_800_000L);
     * cache.put("blob:1", new byte[1024]);
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the total off-heap memory to allocate, in megabytes (must be positive)
     * @param evictDelay the delay in milliseconds between eviction runs; {@code 0} or a negative
     *                   value disables periodic eviction
     * @param defaultLiveTime the default time-to-live in milliseconds for entries added without explicit TTL (0 or negative for no expiration)
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries added without explicit idle time (0 or negative for no idle timeout)
     * @return a new OffHeapCache instance with the specified configuration
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if the native allocation cannot be reserved, or if the Java heap cannot
     *         hold the per-megabyte segment bookkeeping
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance
     *         scheduler rejects its task
     * @throws IllegalStateException if shutdown-hook registration is attempted during JVM shutdown
     * @see #createOffHeapCache(int)
     * @see #createOffHeapCache(int, long)
     */
    public static <K, V> OffHeapCache<K, V> createOffHeapCache(final int capacityInMB, final long evictDelay, final long defaultLiveTime,
            final long defaultMaxIdleTime) throws IllegalArgumentException, OutOfMemoryError, RejectedExecutionException, IllegalStateException {
        return new OffHeapCache<>(capacityInMB, evictDelay, defaultLiveTime, defaultMaxIdleTime);
    }

    /**
     * Wraps a pre-configured Caffeine cache as a framework {@link Cache} via {@link CaffeineCache}.
     * Configure size limits, expiration, and {@code recordStats()} on the Caffeine instance before
     * passing it in: the wrapper ignores the per-entry {@code liveTime}/{@code maxIdleTime} arguments.
     *
     * <p><b>&#9888;&#65039; Shared-instance impact:</b> Closing the returned {@link CaffeineCache}
     * invalidates every entry in {@code caffeineCache}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * com.github.benmanes.caffeine.cache.Cache<String, User> delegate =
     *         com.github.benmanes.caffeine.cache.Caffeine.newBuilder().maximumSize(1000).recordStats().build();
     * CaffeineCache<String, User> cache = CacheFactory.createCaffeineCache(delegate);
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
     * <p><b>Shared-instance impact:</b> unlike {@link #createCaffeineCache}, closing the returned
     * wrapper neither clears nor closes {@code ehcache}; its lifecycle stays with its {@code CacheManager}.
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
     * Creates a DistributedCache wrapper for a distributed cache client.
     * The wrapper provides a Cache interface implementation around the distributed cache client,
     * adding Base64 key encoding (with optional verbatim key prefixing via overloaded factory methods)
     * and a circuit breaker pattern on read operations for resilience against cascading failures.
     *
     * <p><b>&#9888;&#65039; Ownership transfer:</b> The returned {@link DistributedCache} takes ownership
     * of {@code client}; calling {@link Cache#close()} disconnects it.
     *
     * <p>This is the simplest way to create a distributed cache, using default settings:
     * <ul>
     * <li>No key prefix (keys are Base64-encoded only)</li>
     * <li>Default circuit breaker configuration (max 100 consecutive failures, 1000ms retry delay)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create Memcached client and wrap it
     * SpyMemcached<User> memcachedClient = new SpyMemcached<>("localhost:11211", 5000);
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(memcachedClient);   // returns a non-null DistributedCache
     *
     * // Use the cache
     * cache.put("user:123", user, 3600000, 0);      // returns true (sent to the wrapped client)
     * User retrieved = cache.getOrNull("user:123"); // returns the value, or null if absent/circuit-open
     *
     * // Edge case: a null client is rejected
     * CacheFactory.createDistributedCache((DistributedCacheClient<User>) null);   // throws IllegalArgumentException (client must not be null)
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param client the distributed cache client to wrap (must not be null)
     * @return a new DistributedCache instance wrapping the provided client
     * @throws IllegalArgumentException if client is null
     * @see #createDistributedCache(DistributedCacheClient, String)
     * @see #createDistributedCache(DistributedCacheClient, String, int, long)
     * @see #createCache(String)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client) throws IllegalArgumentException {
        return new DistributedCache<>(client);
    }

    /**
     * Creates a DistributedCache with a key prefix for namespace isolation.
     * Each cache key is Base64-encoded, then the literal prefix is prepended.
     * Use distinct prefixes ending in a delimiter outside the Base64 alphabet, such as {@code ':'},
     * to separate applications or modules sharing the same cache server. Uses default circuit breaker configuration
     * (max 100 consecutive failures, 1000ms retry delay).
     *
     * <p><b>&#9888;&#65039; Ownership transfer:</b> The returned {@link DistributedCache} takes ownership
     * of {@code client}; calling {@link Cache#close()} disconnects it. If this method throws (for example,
     * for a rejected {@code keyPrefix}), {@code client} is left connected and stays owned by the caller.
     *
     * <p>Key prefixing is useful for:
     * <ul>
     * <li>Multi-tenant applications sharing a cache server</li>
     * <li>Different environments (dev, staging, prod) using the same cache infrastructure</li>
     * <li>Logical separation of different cache regions within an application</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create Redis client
     * JRedis<Session> redisClient = new JRedis<>("localhost:6379", 3000);
     *
     * // Create cache with namespace prefix
     * DistributedCache<String, Session> cache =
     *     CacheFactory.createDistributedCache(redisClient, "myapp:sessions:");   // returns a non-null DistributedCache
     *
     * // Keys are automatically prefixed and Base64-encoded
     * cache.put("user123", session, 3600000, 0);    // returns true
     * // Actual cache key: "myapp:sessions:" + Base64("user123")
     * Session s = cache.getOrNull("user123");        // returns the value, or null if absent/circuit-open
     *
     * // Pass null or an empty string as the second argument when an unprefixed cache is desired.
     *
     * // Edge case: a null client is rejected
     * CacheFactory.createDistributedCache((DistributedCacheClient<Session>) null, "myapp:");   // throws IllegalArgumentException (client must not be null)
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
     * @see #createCache(String)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client, final String keyPrefix)
            throws IllegalArgumentException {
        return new DistributedCache<>(client, keyPrefix);
    }

    /**
     * Creates a DistributedCache with custom circuit breaker configuration.
     * This method allows fine-tuning of the circuit breaker pattern for distributed
     * cache read operations, which protects against cascading failures when the
     * distributed cache becomes unavailable.
     *
     * <p>The circuit breaker pattern works as follows:
     * <ul>
     * <li>When consecutive failures reach {@code maxFailuresBeforeCircuitOpen}, the circuit opens
     *     ({@code 0} means the first recorded failure)
     *     and read operations return {@code null} immediately without attempting cache access</li>
     * <li>After {@code retryDelay} milliseconds since the last failure, ALL subsequent reads
     *     attempt the cache again (there is no half-open single-probe gate; size the delay
     *     accordingly if the backend is sensitive to retry bursts)</li>
     * <li>Successful reads reset the failure counter and close the circuit; writes do not alter it</li>
     * </ul>
     *
     * <p><b>&#9888;&#65039; Ownership transfer:</b> The returned {@link DistributedCache} takes ownership
     * of {@code client}; calling {@link Cache#close()} disconnects it. If this method throws (for example,
     * for a rejected {@code keyPrefix} or a negative circuit-breaker argument), {@code client} is left
     * connected and stays owned by the caller.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create Redis client
     * JRedis<User> redisClient = new JRedis<>("localhost:6379", 3000);
     *
     * // Create cache with custom circuit breaker configuration
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(
     *     redisClient,
     *     "app:",    // Key prefix for namespace isolation
     *     50,        // Open circuit after 50 consecutive failures
     *     2000       // Wait 2 seconds before attempting retry after circuit opens
     * );             // returns a non-null DistributedCache
     *
     * // Circuit breaker protects against cascading failures on reads
     * User user = new User();
     * cache.put("user:123", user, 3600000, 0);         // returns true
     * User cached = cache.getOrNull("user:123");       // returns the value, or null if absent/circuit-open
     *
     * // Edge cases (validated by the underlying constructor):
     * CacheFactory.createDistributedCache(redisClient, "app:", -1, 2000);   // throws IllegalArgumentException (maxFailuresBeforeCircuitOpen must be non-negative)
     * CacheFactory.createDistributedCache(redisClient, "app:", 50, -1);     // throws IllegalArgumentException (retryDelay must be non-negative)
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param client the distributed cache client to wrap (must not be null)
     * @param keyPrefix the key prefix to prepend to all keys (can be empty string or null for no prefix)
     * @param maxFailuresBeforeCircuitOpen the maximum number of consecutive failures before the circuit breaker opens
     *                             (must be non-negative); {@code 0} opens it after the first recorded backend failure
     * @param retryDelay the delay in milliseconds before attempting a retry after the circuit breaker opens (must be non-negative)
     * @return a new DistributedCache instance with custom circuit breaker configuration
     * @throws IllegalArgumentException if {@code client} is {@code null}, {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character, {@code maxFailuresBeforeCircuitOpen}
     *         is negative, or {@code retryDelay} is negative
     * @see #createDistributedCache(DistributedCacheClient)
     * @see #createDistributedCache(DistributedCacheClient, String)
     * @see #createCache(String)
     */
    public static <K, V> DistributedCache<K, V> createDistributedCache(final DistributedCacheClient<V> client, final String keyPrefix,
            final int maxFailuresBeforeCircuitOpen, final long retryDelay) throws IllegalArgumentException {
        return new DistributedCache<>(client, keyPrefix, maxFailuresBeforeCircuitOpen, retryDelay);
    }

    /**
     * Creates a cache instance from a string specification.
     * This method supports dynamic cache creation based on configuration strings,
     * making it ideal for configuration-driven cache setup. The method parses the
     * provider string and instantiates the appropriate cache implementation.
     *
     * <p>This method is particularly useful for:
     * <ul>
     * <li>Loading cache configuration from properties files or environment variables</li>
     * <li>Runtime cache selection based on deployment environment</li>
     * <li>Configuring cache settings without code changes</li>
     * </ul>
     *
     * <p><b>Supported formats:</b>
     * <ul>
     * <li>{@code Memcached(serverUrl)} - Creates SpyMemcached client with default timeout (1000ms)</li>
     * <li>{@code Memcached(serverUrl,keyPrefix)} - With key prefix for namespace isolation and default timeout</li>
     * <li>{@code Memcached(serverUrl,keyPrefix,timeout)} - With key prefix and custom timeout in milliseconds</li>
     * <li>{@code Redis(serverUrl)} - Creates JRedis client (standalone, client-side sharding) with default timeout (1000ms);
     *     like Memcached, multiple standalone servers are SPACE-separated within the DSL (a comma would make the
     *     second address be parsed as the key-prefix parameter)</li>
     * <li>{@code Redis(serverUrl,keyPrefix)} - With key prefix for namespace isolation and default timeout</li>
     * <li>{@code Redis(serverUrl,keyPrefix,timeout)} - With key prefix and custom timeout in milliseconds</li>
     * <li>{@code RedisCluster(serverUrl)} - Creates JRedisCluster client (client-side routing to Redis Cluster hash slots) with default timeout (1000ms); serverUrl is a comma- or space-separated list of cluster seed nodes</li>
     * <li>{@code RedisCluster(serverUrl,keyPrefix)} - With key prefix for namespace isolation and default timeout</li>
     * <li>{@code RedisCluster(serverUrl,keyPrefix,timeout)} - With key prefix and custom timeout in milliseconds</li>
     * <li>{@code com.example.CustomCache(params...)} - Custom implementation with fully qualified class name
     *     (a nested class may be named by its binary name, {@code com.example.Outer$CustomCache}, or its
     *     canonical name, {@code com.example.Outer.CustomCache}). The class is instantiated through a
     *     constructor taking one {@code String} per parameter, or else a single {@code String[]}; generic type
     *     parameters, if given (e.g. {@code CustomCache<String,User>(host)}), are passed as additional leading
     *     {@code String} arguments, as {@link TypeAttrParser} does</li>
     * </ul>
     *
     * <p><b>Numeric second parameter (Memcached/Redis):</b> in the two-parameter forms, an all-digit
     * second parameter (an optional sign followed by decimal digits) is interpreted as the timeout
     * rather than the key prefix: {@code Redis(localhost:6379,5000)} configures a 5-second timeout
     * with no prefix. An all-digit key prefix must use the explicit three-parameter layout, e.g.
     * {@code Redis(localhost:6379,123,1000)}. Timeout tokens are strictly decimal, including tokens
     * with leading zeros: {@code 01000} means 1000 milliseconds. Radix prefixes and a trailing
     * {@code L} (e.g. {@code 0x1F4}, {@code 5000L}) are rejected.
     *
     * <p><b>RedisCluster seed-node vs. key-prefix disambiguation:</b> because the cluster seed list may itself
     * be comma-separated (e.g. {@code RedisCluster(host1:7000,host2:7000,myPrefix:,3000)}), consecutive
     * parameters after the first are treated as additional seed nodes while they are syntactically valid
     * {@code host:port} endpoints. This includes ordinary alphabetic DNS names such as {@code primary:7000},
     * IPv4/FQDN hosts, and bracketed IPv6 literals. The first non-endpoint parameter is the key prefix, and
     * a final all-digit token following nothing but seed nodes is the timeout (so
     * {@code RedisCluster(host1:7000 host2:7000,3000)} - seed nodes space-separated in the first
     * parameter - configures a timeout with no prefix). A specification whose final token is all-digit
     * while the token before it is a valid endpoint - e.g. {@code RedisCluster(host1:7000,host2:7000,3000)}
     * or {@code RedisCluster(host:7000,tenant:1,1000)} - is rejected as ambiguous: the endpoint-shaped
     * token could be either an additional seed node or the key prefix, and either silent reading would
     * break the other intent. Put all seed nodes space-separated in the first parameter, or use a key
     * prefix that is not host:port-shaped (a trailing {@code ':'} suffices, e.g. {@code tenant:1:}).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Memcached with single server and default timeout; the result is a DistributedCache
     * Cache<String, User> cache1 = CacheFactory.createCache("Memcached(localhost:11211)");   // returns a non-null DistributedCache
     *
     * // Redis with key prefix and custom 5-second timeout
     * Cache<String, Session> cache2 = CacheFactory.createCache(
     *     "Redis(localhost:6379,app:cache:,5000)"
     * );                                            // returns a non-null DistributedCache
     *
     * // Multiple Memcached servers (space-separated in serverUrl)
     * Cache<String, Object> cache3 = CacheFactory.createCache(
     *     "Memcached(host1:11211 host2:11211,myprefix:,3000)"
     * );                                            // returns a non-null DistributedCache
     *
     * // Provider name matching is case-insensitive
     * Cache<String, Object> cache4 = CacheFactory.createCache("memcached(localhost:11211)");   // returns a non-null DistributedCache
     *
     * // Custom cache implementation (fully qualified class name implementing Cache)
     * Cache<String, Object> cache5 = CacheFactory.createCache(
     *     "com.mycompany.CustomCache(param1,param2)"
     * );                                            // returns an instance of the named Cache class
     * // Edge cases (all throw IllegalArgumentException):
     * CacheFactory.createCache(null);                                       // "Provider specification cannot be null, empty, or blank"
     * CacheFactory.createCache("");                                         // "Provider specification cannot be null, empty, or blank"
     * CacheFactory.createCache("Memcached()");                              // "missing parameters" (the parser yields an empty parameter list)
     * CacheFactory.createCache("Memcached(localhost:11211,p:,0)");          // non-positive timeout rejected
     * CacheFactory.createCache("Memcached(localhost:11211,p:,abc)");        // "Invalid timeout parameter: abc"
     * CacheFactory.createCache("Memcached(localhost:11211,p:,0x1F4)");      // "Invalid timeout parameter" (decimal digits only)
     * CacheFactory.createCache("RedisCluster(h1:7000,h2:7000,3000)");       // "Ambiguous RedisCluster parameters" (endpoint-shaped token before the timeout)
     * CacheFactory.createCache("Memcached(a:11211,b,1000,extra)");          // "Unsupported parameters" (more than 3)
     * CacheFactory.createCache("Memcached(localhost:11211,app:");           // unbalanced parenthesis -> "Malformed type attribute: missing closing ')'"
     * CacheFactory.createCache("com.example.NoSuchCache(host)");            // "Cannot find class: com.example.NoSuchCache"
     * CacheFactory.createCache("java.lang.String(host)");                   // "Custom cache class must implement Cache"
     * }</pre>
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param provider the cache provider specification string in format "ClassName(param1,param2,...)" (must not be null, empty, or blank)
     * @return a new Cache instance configured according to the specification
     * @throws IllegalArgumentException if the provider string is null, empty, or blank, cannot be parsed, or has an
     *         empty class name; for the built-in providers (Memcached/Redis/RedisCluster), also if generic type
     *         parameters are specified, if it has no
     *         parameters, has an empty or blank server URL, specifies an unsupported or (for RedisCluster) ambiguous
     *         parameter layout or an additional RedisCluster seed node that is not a {@code host:port} endpoint,
     *         specifies a timeout that is not an optional sign followed by decimal digits, does not fit in a
     *         {@code long}, or is not positive, if the client constructor rejects the server URL (no valid
     *         server address or, for Memcached, a hostname that cannot be resolved) or the timeout (a Redis/RedisCluster
     *         timeout above {@link Integer#MAX_VALUE}), or if the key prefix contains a non-printable-ASCII character, a space, or a control character (checked
     *         before any client is built, so no connection is opened); for custom classes, also if the class cannot
     *         be found under the given name (checked against this library's classloader, then the thread
     *         context classloader; this includes a {@link NoClassDefFoundError} raised while loading it,
     *         e.g. for a name differing only in letter case on a case-insensitive file system, which is kept
     *         as the cause or as a suppressed exception; any other {@link LinkageError} while loading, such as
     *         {@link UnsupportedClassVersionError} or {@link ClassFormatError}, means the class exists but
     *         cannot be used and propagates unchanged), does
     *         not implement {@link Cache}, is an interface, abstract class, enum, or non-static inner/local/anonymous
     *         class, or declares no constructor matching
     *         the specified parameters. A
     *         candidate class is loaded without running its static initializer until after this type check. A
     *         custom cache class with a no-arg constructor may be specified without parameters, e.g.
     *         {@code "com.example.MyCache()"}
     * @throws IllegalStateException for the Redis and RedisCluster providers, if the optional Kryo dependency
     *         (required by the Jedis cache clients) is not on the classpath or cannot be initialized
     * @throws UncheckedIOException if creating the Memcached client's selector or sockets fails
     * @throws RuntimeException if Redis client-pool setup, RedisCluster seed resolution, or initial
     *         topology discovery fails, or if reflective construction cannot access the custom cache's
     *         matching constructor or that constructor throws. A {@code RuntimeException} thrown by that
     *         constructor propagates as is; a checked exception or an {@link Error} (including a
     *         {@link LinkageError} raised while the constructor body runs) arrives wrapped in a
     *         {@code RuntimeException} whose cause is the original
     * @throws ExceptionInInitializerError if the custom cache class's static initializer, which first runs
     *         when the validated class is instantiated, throws (later attempts in the same JVM then fail with
     *         {@link NoClassDefFoundError}); unlike an Error thrown by the constructor body, it propagates unwrapped
     * @see #createDistributedCache(DistributedCacheClient)
     * @see #createDistributedCache(DistributedCacheClient, String)
     * @see #createLocalCache(int, long)
     */
    public static <K, V> Cache<K, V> createCache(final String provider) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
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

        final String[] parameters = attrResult.getParameters();

        final boolean isBuiltInProvider = DistributedCacheClient.MEMCACHED.equalsIgnoreCase(className)
                || DistributedCacheClient.REDIS.equalsIgnoreCase(className) || DistributedCacheClient.REDIS_CLUSTER.equalsIgnoreCase(className);

        if (isBuiltInProvider) {
            if (N.notEmpty(attrResult.getTypeParameters())) {
                throw new IllegalArgumentException("Built-in provider does not accept type parameters: " + provider);
            }

            // These validations apply only to the built-in providers; a custom Cache class may
            // legitimately take no parameters at all (or a first parameter that is not a URL).
            if (N.isEmpty(parameters)) {
                throw new IllegalArgumentException("Invalid provider specification: missing parameters");
            }

            final String url = parameters[0];

            if (Strings.isBlank(url)) {
                throw new IllegalArgumentException("Invalid provider specification: server URL cannot be empty or blank");
            }

            if (DistributedCacheClient.MEMCACHED.equalsIgnoreCase(className)) {
                return createMemcachedOrRedisCache("Memcached", parameters, timeout -> new SpyMemcached<>(url, timeout));
            } else if (DistributedCacheClient.REDIS.equalsIgnoreCase(className)) {
                return createMemcachedOrRedisCache("Redis", parameters, timeout -> new JRedis<>(url, timeout));
            } else {
                final RedisClusterParameters redisClusterParameters = parseRedisClusterParameters(parameters);

                // A null keyPrefix means "no prefix", so the no-prefix case needs no separate branch.
                // The prefix is checked before cluster topology discovery starts.
                final String keyPrefix = DistributedCache.checkKeyPrefix(redisClusterParameters.keyPrefix());

                return newDistributedCacheOrDisconnect(new JRedisCluster<>(redisClusterParameters.serverUrl(), redisClusterParameters.timeout()), keyPrefix);
            }
        } else {
            final Class<?> cls = loadCustomCacheClass(className);

            if (!Cache.class.isAssignableFrom(cls)) {
                throw new IllegalArgumentException("Custom cache class must implement Cache: " + className);
            }

            // Reject interfaces, abstract classes, enums, and non-static inner/local/anonymous classes
            // before TypeAttrParser.newInstance: otherwise an enum or inner class fails with a misleading
            // constructor error or triggers enclosing-class instantiation/static initialization first.
            if (Modifier.isAbstract(cls.getModifiers()) || cls.isEnum() || cls.isLocalClass() || cls.isAnonymousClass()
                    || (cls.isMemberClass() && !Modifier.isStatic(cls.getModifiers()))) {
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
     * @throws IllegalArgumentException if the class cannot be found (including a {@link NoClassDefFoundError}
     *         while loading it) by this library's classloader or by the thread context classloader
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
                // Custom/layered class loaders are allowed to reuse exception instances.
                // Guard against Throwable's illegal self-suppression edge case.
                if (contextFailure != primaryFailure) {
                    primaryFailure.addSuppressed(contextFailure);
                }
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
     * @throws ClassNotFoundException if no spelling of {@code className} can be loaded; this is the
     *         failure for the name exactly as given, with the {@code NoClassDefFoundError}-backed failures
     *         of the alternate spellings attached as suppressed exceptions
     */
    private static Class<?> forNameWithoutInitializing(final String className, final ClassLoader classLoader) throws ClassNotFoundException {
        try {
            return loadWithoutInitializing(className, classLoader);
        } catch (final ClassNotFoundException e) {
            // Class.forName accepts only binary names, but the DSL accepted the canonical spelling of a
            // nested class while resolution went through ClassUtil.forName, and TypeAttrParser itself
            // normalizes "Owner<...>.Member" to the dotted "Owner.Member". Retry with the rightmost
            // remaining '.' turned into '$', innermost nesting level first, as ClassUtil.forName does.
            String binaryName = className;
            int lastPeriodIndex;

            while ((lastPeriodIndex = binaryName.lastIndexOf('.')) > 0) {
                binaryName = binaryName.substring(0, lastPeriodIndex) + '$' + binaryName.substring(lastPeriodIndex + 1);

                try {
                    return loadWithoutInitializing(binaryName, classLoader);
                } catch (final ClassNotFoundException retryFailure) {
                    // Try the next enclosing level. A plain miss is expected for every wrong spelling,
                    // but a converted NoClassDefFoundError (which carries a cause) means this spelling
                    // found a class file that could not be loaded: keep that diagnostic. A custom loader
                    // may reuse one exception instance for every miss; self-suppression would throw
                    // IllegalArgumentException and abort the remaining spellings.
                    if (retryFailure != e && retryFailure.getCause() != null) {
                        e.addSuppressed(retryFailure);
                    }
                }
            }

            throw e;
        }
    }

    /**
     * {@code Class.forName(className, false, classLoader)} that also reports a
     * {@link NoClassDefFoundError} as a {@link ClassNotFoundException}.
     *
     * @param className the binary class name
     * @param classLoader the class loader to use
     * @return the resolved, uninitialized class
     * @throws ClassNotFoundException if the class cannot be found, or its class file cannot be defined
     *         under {@code className} (the {@code NoClassDefFoundError} is the cause)
     */
    private static Class<?> loadWithoutInitializing(final String className, final ClassLoader classLoader) throws ClassNotFoundException {
        try {
            return Class.forName(className, false, classLoader);
        } catch (final NoClassDefFoundError e) {
            // On a case-insensitive file system a name that differs only in case (e.g. "mycache")
            // finds MyCache.class, which the loader then rejects with "NoClassDefFoundError (wrong
            // name: ...)"; a class whose superclass is not visible to this loader fails the same way.
            // Either way the class cannot be loaded under this name here. Letting the Error escape
            // would skip the remaining spellings and the context-classloader fallback, and would
            // bypass the documented IllegalArgumentException.
            throw new ClassNotFoundException(className, e);
        }
    }

    /**
     * Wraps a client created by this factory and disconnects it if wrapper construction fails. The
     * clients are constructed eagerly ({@code SpyMemcached} spawns its IO thread,
     * {@code JRedisCluster} discovers cluster topology), so any constructor failure after that point
     * must not leave a live client thread/socket behind. Callers validate the key prefix with
     * {@link DistributedCache#checkKeyPrefix(String)} before building the client, so this cleanup is a
     * safeguard for unexpected failures (for example, an {@link Error}). It leaves the caller's
     * interrupt status as it found it.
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
        } catch (final RuntimeException | Error e) {
            if (client != null) {
                // A pending interrupt must survive this cleanup. Disconnecting a Jedis client closes its
                // connection pools; closing the JVM's last commons-pool2 pool cancels the shared evictor,
                // whose EvictionTimer.cancel swallows the InterruptedException of its termination wait
                // and so clears the caller's interrupt status.
                final boolean interrupted = Thread.currentThread().isInterrupted();

                try {
                    client.disconnect();
                } catch (final RuntimeException | Error disconnectFailure) {
                    // Throwable.addSuppressed rejects self-suppression. A VM under severe resource
                    // pressure may reuse an Error instance, so cleanup must never replace the
                    // construction failure with IllegalArgumentException.
                    if (disconnectFailure != e) {
                        e.addSuppressed(disconnectFailure);
                    }
                } finally {
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }

            throw e;
        }
    }

    /**
     * Shared implementation of the Memcached and Redis provider branches of
     * {@code createCache(String)}, which differ only in the client they construct and the provider
     * name in their error messages. The layout is {@code provider(serverUrl[,keyPrefix[,timeout]])}.
     *
     * @param provider the provider name used in error messages
     * @param parameters the parsed provider parameters; {@code parameters[0]} is the server URL
     * @param clientFactory creates the client for a given timeout in milliseconds
     * @return the wrapping {@link DistributedCache}
     * @throws IllegalArgumentException if more than three parameters are given, if the timeout token is
     *         invalid (see {@link #parseTimeoutParameter(String)}), if {@code clientFactory} rejects the server
     *         URL or timeout, or if the key prefix is rejected by {@link DistributedCache#checkKeyPrefix(String)}
     *         (checked, like the timeout token, before {@code clientFactory} runs)
     * @throws UncheckedIOException if the Memcached client factory cannot create its selector or sockets
     * @throws RuntimeException if {@code clientFactory} fails to construct the client for any other reason
     */
    private static <K, V> DistributedCache<K, V> createMemcachedOrRedisCache(final String provider, final String[] parameters,
            final LongFunction<? extends DistributedCacheClient<V>> clientFactory) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        if (parameters.length == 1) {
            return newDistributedCacheOrDisconnect(clientFactory.apply(DEFAULT_TIMEOUT), null);
        } else if (parameters.length == 2) {
            // An all-digit second parameter is a timeout, not a key prefix: "(url,5000)"
            // virtually always means a custom timeout, and silently binding "5000" as the
            // key namespace would corrupt every generated key. An all-digit key prefix
            // must use the explicit three-parameter layout, e.g. "(url,123,1000)".
            if (looksLikeTimeoutParameter(parameters[1])) {
                return newDistributedCacheOrDisconnect(clientFactory.apply(parseTimeoutParameter(parameters[1])), null);
            }

            final String keyPrefix = DistributedCache.checkKeyPrefix(parameters[1]);

            return newDistributedCacheOrDisconnect(clientFactory.apply(DEFAULT_TIMEOUT), keyPrefix);
        } else if (parameters.length == 3) {
            // Both the prefix and the timeout are checked before the client opens connections.
            final String keyPrefix = DistributedCache.checkKeyPrefix(parameters[1]);
            final long timeout = parseTimeoutParameter(parameters[2]);

            return newDistributedCacheOrDisconnect(clientFactory.apply(timeout), keyPrefix);
        } else {
            throw new IllegalArgumentException("Unsupported parameters for " + provider + ": " + Strings.join(parameters) + ". Expected " + provider
                    + "(serverUrl[,keyPrefix[,timeout]])");
        }
    }

    /**
     * RedisCluster serverUrl itself is a comma-separated host:port seed list, so split provider
     * parameters that still look like Redis cluster nodes are treated as part of serverUrl rather
     * than as the keyPrefix. A final all-digit token is the timeout; when the token before such a
     * timeout is itself endpoint-shaped, the specification is rejected as ambiguous (extra seed
     * node vs. endpoint-shaped prefix) rather than silently resolved either way.
     *
     * @param parameters the parsed provider parameters; {@code parameters[0]} is the first seed-node parameter
     * @return the seed-node server URL, key prefix ({@code null} for none), and timeout
     * @throws IllegalArgumentException if an all-digit final token follows an endpoint-shaped token (ambiguous),
     *         if the timeout token is invalid (see {@link #parseTimeoutParameter(String)}), if the key prefix is
     *         not in the expected position, or if an additional seed-node parameter is not a {@code host:port} endpoint
     */
    private static RedisClusterParameters parseRedisClusterParameters(final String[] parameters) throws IllegalArgumentException {
        final int parameterCount = parameters.length;
        int keyPrefixIndex = -1;
        int seedParameterCount = parameterCount;
        long timeout = DEFAULT_TIMEOUT;
        boolean hasExplicitTimeout = false;

        if (parameterCount >= 3) {
            final boolean penultimateIsSeedNode = isRedisClusterSeedNodeParameter(parameters[parameterCount - 2]);

            // An all-digit final token following an endpoint-shaped token is irreducibly ambiguous:
            // "(seed, seed, timeout)" and "(seed, endpoint-shaped-prefix, timeout)" are the same
            // shape with opposite intents, and either silent reading breaks the other silently (a
            // demoted seed changes the key namespace of every entry; a promoted prefix is quietly
            // tolerated as one unreachable seed once topology discovery succeeds through the real
            // ones). Reject it with instructions for expressing both intents unambiguously.
            if (penultimateIsSeedNode) {
                if (looksLikeTimeoutParameter(parameters[parameterCount - 1])) {
                    throw new IllegalArgumentException("Ambiguous RedisCluster parameters: " + Strings.join(parameters) + ". The token '"
                            + parameters[parameterCount - 2] + "' before the numeric timeout is a valid host:port endpoint, so it could be either an additional"
                            + " seed node or the key prefix. If it is a seed node, put all seed nodes space-separated in the first parameter, e.g."
                            + " RedisCluster(host1:7000 host2:7000,3000). If it is the key prefix, use a prefix that is not host:port-shaped (a trailing ':'"
                            + " suffices, e.g. tenant:1:), or build the client programmatically via new JRedisCluster(...) and CacheFactory.createDistributedCache(...)");
                }
            } else {
                // The penultimate token is not an endpoint, so the final token can only be its timeout.
                keyPrefixIndex = parameterCount - 2;
                seedParameterCount = keyPrefixIndex;
                timeout = parseTimeoutParameter(parameters[parameterCount - 1]);
                hasExplicitTimeout = true;
            }
        }

        if (keyPrefixIndex < 0) {
            for (int i = 1; i < parameterCount; i++) {
                if (!isRedisClusterSeedNodeParameter(parameters[i])) {
                    keyPrefixIndex = i;
                    seedParameterCount = i;
                    break;
                }
            }
        }

        if (keyPrefixIndex < 0) {
            return new RedisClusterParameters(joinRedisClusterServerUrl(parameters, parameterCount), null, DEFAULT_TIMEOUT);
        }

        // A final all-digit token that follows nothing but seed nodes is a timeout, not a key
        // prefix: "(seeds..., 3000)" configures a custom timeout with no prefix, consistent with
        // the Memcached/Redis two-parameter forms. An all-digit key prefix must use the explicit
        // three-parameter layout, e.g. "(seeds,123,3000)".
        if (keyPrefixIndex == parameterCount - 1 && looksLikeTimeoutParameter(parameters[keyPrefixIndex])) {
            return new RedisClusterParameters(joinRedisClusterServerUrl(parameters, keyPrefixIndex), null, parseTimeoutParameter(parameters[keyPrefixIndex]));
        }

        final int expectedLastIndex = hasExplicitTimeout ? parameterCount - 2 : parameterCount - 1;

        if (keyPrefixIndex != expectedLastIndex) {
            throw new IllegalArgumentException("Unsupported parameters for RedisCluster: " + Strings.join(parameters)
                    + ". For RedisCluster the layout is (seedNodes...,keyPrefix,timeout): the first parameter that does not look like a host:port endpoint"
                    + " ends the seed list and is taken as the key prefix. To avoid ambiguity, put all seed nodes space-separated in the first parameter,"
                    + " e.g. RedisCluster(host1:7000 host2:7000,myPrefix:,3000)");
        }

        if (hasExplicitTimeout) {
            for (int i = 1; i < seedParameterCount; i++) {
                if (!isRedisClusterSeedNodeParameter(parameters[i])) {
                    throw new IllegalArgumentException(
                            "Invalid RedisCluster seed node: " + parameters[i] + ". Additional comma-separated seed nodes must use host:port syntax");
                }
            }
        }

        return new RedisClusterParameters(joinRedisClusterServerUrl(parameters, seedParameterCount), parameters[keyPrefixIndex], timeout);
    }

    /**
     * Whether {@code address} is a syntactically complete IPv6 address (RFC 4291 text form): eight
     * groups of one to four hex digits, or fewer with exactly one {@code ::}, optionally ending in an
     * embedded dotted-quad IPv4 address that counts as two groups. Pure syntax; no name resolution.
     */
    static boolean isIpv6Address(final String address) {
        final int len = address.length();

        if (len < 2) {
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

            while (i < len && Character.digit(address.charAt(i), 16) >= 0 && address.charAt(i) < 128) {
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

        final String endpoint = parameter.trim();
        final int portSeparatorIndex = endpoint.lastIndexOf(':');

        if (portSeparatorIndex <= 0 || portSeparatorIndex == endpoint.length() - 1) {
            return false;
        }

        long port = 0;

        for (int i = portSeparatorIndex + 1; i < endpoint.length(); i++) {
            final char ch = endpoint.charAt(i);

            if (ch < '0' || ch > '9') {
                return false;
            }

            port = (port * 10) + ch - '0';

            // Early exit also prevents a pathological digit run from overflowing past 2^64 and
            // wrapping back into the valid range (e.g. "p:18446744073709551617" wraps to exactly 1).
            if (port > 65535) {
                return false;
            }
        }

        if (port <= 0) {
            return false;
        }

        final String host = endpoint.substring(0, portSeparatorIndex);

        if (host.startsWith("[") || host.endsWith("]")) {
            if (host.length() < 3 || !host.startsWith("[") || !host.endsWith("]")) {
                return false;
            }

            // Only a complete IPv6 literal makes a seed node. A merely colon-bearing token such as
            // [a:b:c] is a key prefix; classifying it as a seed would silently drop the namespace.
            final String literal = host.substring(1, host.length() - 1);
            final int zoneIndex = literal.indexOf('%');

            if (zoneIndex >= 0) {
                // RFC 6874 zone ID: non-empty, printable ASCII without whitespace, delimiters, or brackets.
                if (zoneIndex == literal.length() - 1) {
                    return false;
                }

                for (int i = zoneIndex + 1; i < literal.length(); i++) {
                    final char ch = literal.charAt(i);

                    if (ch <= ' ' || ch >= 127 || ch == ',' || ch == '[' || ch == ']' || ch == ':' || ch == '%') {
                        return false;
                    }
                }
            }

            return isIpv6Address(zoneIndex >= 0 ? literal.substring(0, zoneIndex) : literal);
        }

        // Unbracketed IPv6 is deliberately rejected because its final colon cannot be
        // distinguished reliably from the host/port separator.
        if (host.indexOf(':') >= 0) {
            return false;
        }

        // Reject punctuation-only or malformed host tokens (e.g. "---", "___", ".host", "a..b", and,
        // per DNS label, "a.-bad" or "bad-.a") so key prefixes like "---:1" are not misclassified as
        // cluster seed nodes. Each dot-separated label must be non-empty and must not start or end
        // with '-'; a single trailing dot (a fully qualified name) is accepted.
        boolean hasAlphaNumeric = false;
        int labelStart = 0;

        for (int i = 0; i <= host.length(); i++) {
            final char ch = i < host.length() ? host.charAt(i) : '.';

            if (ch == '.') {
                if (i == labelStart) {
                    // An empty label: leading dot or "..". Only the end-of-host sentinel after a
                    // trailing dot may close an empty label.
                    if (i < host.length() || i == 0) {
                        return false;
                    }
                } else if (host.charAt(labelStart) == '-' || host.charAt(i - 1) == '-') {
                    return false;
                }

                labelStart = i + 1;
            } else if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')) {
                hasAlphaNumeric = true;
            } else if (ch != '-' && ch != '_') {
                return false;
            }
        }

        return hasAlphaNumeric;
    }

    private static boolean looksLikeTimeoutParameter(final String parameter) {
        return !Strings.isEmpty(parameter) && isSignedDecimalDigits(parameter.trim());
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

    private static String joinRedisClusterServerUrl(final String[] parameters, final int length) {
        return Strings.join(parameters, 0, length, ",");
    }

    /** The parsed components of a {@code RedisCluster(...)} provider specification. */
    private record RedisClusterParameters(String serverUrl, String keyPrefix, long timeout) {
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
        final String trimmed = timeoutValue == null ? "" : timeoutValue.trim();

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
