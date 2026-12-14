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
 * <pre>{@code
 * LocalCache<String, User> local = CacheFactory.createLocalCache(1000, 60_000);
 * Cache<String, User> remote = CacheFactory.createCache("Redis(localhost:6379,users:,5000)");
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
     * Creates a local cache with configurable expiration and periodic maintenance. An entry
     * expires when its age or time since last access exceeds the corresponding limit.
     * Both limits can be disabled independently.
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
     * Uses the supplied pool for all storage, capacity, and maintenance decisions, with the
     * framework default TTL ({@link Cache#DEFAULT_LIVE_TIME}) and idle time ({@link Cache#DEFAULT_MAX_IDLE_TIME}).
     * Closing the returned cache closes this pool. Give it a dedicated pool.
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
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the number of 1 MiB segments to allocate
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
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param capacityInMB the number of 1 MiB segments to allocate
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
     * Allocates a shared foreign-memory arena and checks for expired entries every three seconds.
     * Entries default to a three-hour lifetime and a 30-minute idle timeout, matching
     * {@link #createOffHeapCache(int)}. The arena is zero-filled at construction.
     * Use {@link ForeignMemoryOffHeapCache#builder()} to configure serialization or a secondary store.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @return a cache backed by the Java Foreign Function &amp; Memory API
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if allocation of the arena or its metadata fails
     * @throws RejectedExecutionException if the maintenance scheduler rejects the task
     * @throws IllegalStateException if JVM shutdown prevents shutdown hook registration
     * @see #createForeignMemoryOffHeapCache(int, long)
     * @see #createForeignMemoryOffHeapCache(int, long, long, long)
     * @see ForeignMemoryOffHeapCache#builder()
     */
    public static <K, V> ForeignMemoryOffHeapCache<K, V> createForeignMemoryOffHeapCache(final int capacityInMB)
            throws IllegalArgumentException, OutOfMemoryError, RejectedExecutionException, IllegalStateException {
        return new ForeignMemoryOffHeapCache<>(capacityInMB);
    }

    /**
     * Creates a foreign-memory cache with a custom maintenance interval and the same
     * expiration defaults as {@link #createForeignMemoryOffHeapCache(int)}.
     *
     * @param <K> the key type
     * @param <V> the value type
     * @param capacityInMB the number of 1 MiB segments to allocate
     * @param evictDelay milliseconds between maintenance passes, or a non-positive value to disable them
     * @return a new foreign-memory cache
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if allocation of the arena or its metadata fails
     * @throws RejectedExecutionException if enabled maintenance cannot be scheduled
     * @throws IllegalStateException if JVM shutdown prevents shutdown hook registration
     * @see #createForeignMemoryOffHeapCache(int)
     * @see #createForeignMemoryOffHeapCache(int, long, long, long)
     */
    public static <K, V> ForeignMemoryOffHeapCache<K, V> createForeignMemoryOffHeapCache(final int capacityInMB, final long evictDelay)
            throws IllegalArgumentException, OutOfMemoryError, RejectedExecutionException, IllegalStateException {
        return new ForeignMemoryOffHeapCache<>(capacityInMB, evictDelay);
    }

    /**
     * Creates a foreign-memory cache with explicit maintenance and expiration settings.
     * Disabling maintenance still allows expiry on access and eviction under memory pressure.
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
     * @throws RejectedExecutionException if enabled maintenance cannot be scheduled
     * @throws IllegalStateException if JVM shutdown prevents shutdown hook registration
     * @see #createForeignMemoryOffHeapCache(int)
     * @see #createForeignMemoryOffHeapCache(int, long)
     */
    public static <K, V> ForeignMemoryOffHeapCache<K, V> createForeignMemoryOffHeapCache(final int capacityInMB, final long evictDelay,
            final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, OutOfMemoryError, RejectedExecutionException, IllegalStateException {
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
     * <p><b>Shared-instance impact:</b> closing the returned wrapper neither clears nor closes
     * {@code ehcache}; its lifecycle stays with its {@code CacheManager} (matching {@link #createCaffeineCache}).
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
     * Wraps a client with the default read circuit breaker and a literal key prefix.
     * Use a distinct prefix ending with a delimiter outside the Base64 alphabet, such as
     * {@code "users:"}. A prefix does not limit the scope of {@link DistributedCache#clear()}.
     *
     * <p>Only successful construction transfers ownership. Closing the cache disconnects the client.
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
     * Wraps a client with a configurable read circuit breaker. See {@link DistributedCache#getOrNull}
     * for how reads count failures, recover and interact with concurrent operations. Writes always
     * go to the client.
     *
     * <p>Only successful construction transfers ownership. Closing the cache disconnects the client.
     *
     * <pre>{@code
     * DistributedCache<String, User> users = CacheFactory.createDistributedCache(
     *         new JRedis<User>("localhost:6379"), "users:", 50, 2000);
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
     * <pre>{@code
     * CacheFactory.createCache("Memcached(host1:11211 host2:11211,users:)");
     * CacheFactory.createCache("Redis(localhost:6379,5000)");
     * CacheFactory.createCache("Redis(localhost:6379,123,5000)");
     * CacheFactory.createCache("RedisCluster(host1:7000 host2:7000,3000)");
     * CacheFactory.createCache("RedisCluster(host1:7000,host2:7000,users:,3000)");
     * CacheFactory.createCache("com.example.Caches.CustomCache(a,b)");
     * }</pre>
     *
     * <p>A lone option containing decimal digits and an optional sign is a timeout in milliseconds.
     * To use a numeric prefix, supply the timeout explicitly. The default is {@value DistributedCacheClient#DEFAULT_TIMEOUT} ms.
     * Timeouts must be positive, with a maximum of {@link Integer#MAX_VALUE} for Redis clients.
     * Redis applies the timeout separately to waiting for a connection, connecting and socket reads.
     *
     * <p>Redis Cluster also accepts consecutive comma-separated seed endpoints. The first
     * non-endpoint ends the seed list. Additional seeds must have a valid canonical port (without
     * leading zeros) and a hostname, a dotted-quad IPv4 address without zero padding, or a
     * bracketed IPv6 literal. An additional host consisting only of digits and dots must be a full
     * IPv4 address without a trailing dot. Other numeric forms, such as {@code 127.1:7000},
     * {@code 10.1.2.3.:7000}, or {@code tenant:001}, are interpreted as prefixes. Group servers in
     * the first argument to pass their addresses directly to the client. A final numeric option
     * immediately after an additional seed is ambiguous. For example, in
     * {@code RedisCluster(host:7000,tenant:1,1000)} the middle argument could be a seed or a
     * prefix. Group all seeds in the first argument, or use a prefix such as {@code tenant:1:}.
     *
     * <p>For a custom implementation supply its full binary or canonical class name. The class
     * is loaded without initialization, first by the library loader and then, if necessary, by
     * the thread context loader. It must be a concrete top-level or static nested {@link Cache}.
     * {@link TypeAttrParser} passes generic type arguments as leading strings, followed by a
     * string per constructor argument or one array of argument strings. Use empty parentheses
     * or a bare class name to invoke a no-argument constructor.
     *
     * @param <K> the type of keys maintained by the cache
     * @param <V> the type of cached values
     * @param provider the cache provider specification string in format "ClassName(param1,param2,...)" (must not be null, empty, or blank)
     * @return a new Cache instance configured according to the specification
     * @throws IllegalArgumentException if a required argument is missing, malformed, ambiguous
     *         or out of range, or the custom provider is unavailable, has an unsupported type
     *         or lacks a matching constructor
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
            // A pending interrupt must survive this cleanup. Disconnecting a Jedis client closes its
            // connection pools; closing the JVM's last commons-pool2 pool cancels the shared evictor,
            // whose EvictionTimer.cancel swallows the InterruptedException of its termination wait
            // and so clears the caller's interrupt status.
            boolean interrupted = e instanceof InterruptedException || Thread.currentThread().isInterrupted();

            try {
                client.disconnect();
            } catch (final Throwable disconnectFailure) {
                // A client implemented in another JVM language can throw an undeclared
                // InterruptedException. Preserve the original failure and the interrupt.
                interrupted |= disconnectFailure instanceof InterruptedException;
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

        if (portSeparatorIndex <= 0 || portSeparatorIndex == endpoint.length() - 1) {
            return false;
        }

        // Reject leading zeros on additional seed ports (e.g. "tenant:001" or "host:07000")
        // so zero-padded tenant/shard key prefixes are not misclassified as seed nodes.
        if (endpoint.charAt(portSeparatorIndex + 1) == '0') {
            return false;
        }

        int port = 0;

        for (int i = portSeparatorIndex + 1; i < endpoint.length(); i++) {
            final char ch = endpoint.charAt(i);

            if (ch < '0' || ch > '9') {
                return false;
            }

            port = (port * 10) + ch - '0';

            // Check each digit so even an arbitrarily long port cannot overflow.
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
            return isBracketedIpv6Host(host.substring(1, host.length() - 1));
        }

        return isSeedHost(host);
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

                if (ch <= ' ' || ch >= 127 || ch == ',' || ch == '[' || ch == ']' || ch == ':' || ch == '%' || ch == '/') {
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
