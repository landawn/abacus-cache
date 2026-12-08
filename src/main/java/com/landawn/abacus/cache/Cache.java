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

import java.util.Set;
import java.util.concurrent.RejectedExecutionException;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Properties;
import com.landawn.abacus.util.u.Optional;

/**
 * The core interface for all cache implementations in the Abacus framework.
 * Defines the contract for caching systems, providing both synchronous
 * and asynchronous operations, configurable expiration policies, and property management.
 * Implementations may load missing values or suppress backend failures on reads, and may reject
 * enumeration operations. Consult the selected implementation before depending on these behaviors.
 *
 * <p>Key features:
 * <ul>
 * <li>Synchronous and asynchronous operations</li>
 * <li>Time-to-live (TTL) and idle timeout support</li>
 * <li>Optional-based API for null-safe operations</li>
 * <li>Property bag for custom configuration</li>
 * <li>An explicit shutdown operation for retiring a cache early when its owner requires it</li>
 * </ul>
 *
 * <p>Example usage:
 * <pre>{@code
 * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
 * 
 * // Synchronous operations
 * cache.put("user:123", user);
 * Optional<User> cached = cache.get("user:123");
 * 
 * // Asynchronous operations
 * ContinuableFuture<Boolean> future = cache.asyncPut("user:456", anotherUser);
 * future.thenRunAsync(success -> System.out.println("Cached: " + success));
 * 
 * // Custom expiration
 * cache.put("temp:data", data, 5000, 2000);   // 5s TTL, 2s idle timeout
 * }</pre>
 *
 * @param <K> the key type
 * @param <V> the value type
 * @see LocalCache
 * @see DistributedCache
 * @see CacheFactory
 */
public interface Cache<K, V> {

    /**
     * Default time-to-live for cache entries: 3 hours (in milliseconds).
     * It is the default of {@link AbstractCache}'s no-argument constructor and of the constructors
     * that take no explicit expiration defaults, such as {@link LocalCache#LocalCache(int, long)}. It is
     * not universal: the off-heap cache builders default to no expiration, and {@link CaffeineCache}
     * and {@link Ehcache} ignore per-entry expiration altogether.
     */
    long DEFAULT_LIVE_TIME = 3 * 60 * 60 * 1000L;

    /**
     * Default maximum idle time for cache entries: 30 minutes (in milliseconds).
     * Applied in the same places as {@link #DEFAULT_LIVE_TIME}; implementations that ignore
     * {@code maxIdleTime} (such as {@link DistributedCache}) ignore it too.
     */
    long DEFAULT_MAX_IDLE_TIME = 30 * 60 * 1000L;

    /**
     * Retrieves a value from the cache wrapped in an Optional.
     * Wraps the result of {@link #getOrNull(Object)} in an {@link Optional}, including a value
     * supplied by a read-through cache loader when the implementation supports loading.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Returns {@code Optional.empty()} when no value is available after any implementation-specific loading</li>
     * <li>An absent or expired entry may trigger a cache loader; a loaded value is wrapped in the Optional</li>
     * <li>Also returns {@code Optional.empty()} for a present entry explicitly mapped to {@code null}
     *     when the implementation permits null values. Whether {@link #containsKey(Object)} can
     *     distinguish that mapping is implementation-specific</li>
     * <li>May update the last-access time for idle-timeout tracking (implementation-specific)</li>
     * <li>A missing key alone is not an error, but loading or backend access may fail as documented below</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // Basic retrieval with functional approach
     * Optional<User> user = cache.get("user:123");
     * user.ifPresent(u -> System.out.println("Found: " + u.getName()));
     *
     * // With default value
     * User result = cache.get("user:123").orElse(defaultUser);
     *
     * // Chaining operations
     * String userName = cache.get("user:123")
     *     .map(User::getName)
     *     .orElse("Unknown");
     * }</pre>
     *
     * @param key the cache key to look up; null-handling is implementation-defined (most implementations reject null)
     * @return an Optional containing the non-null value returned by {@code getOrNull}, whether cached
     *         or loaded, or an empty Optional when that method returns {@code null}
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null} and the implementation rejects
     *         {@code null} keys, as all built-in implementations do, or the key cannot be encoded for its backend
     * @throws RuntimeException if the implementation propagates a backend read, deserialization, or cache-loader failure
     * @see #getOrNull(Object)
     * @see #asyncGet(Object)
     */
    Optional<V> get(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Retrieves a value from the cache directly, returning {@code null} when no value is available.
     * This method is named {@code getOrNull} to coexist with {@link #get(Object)},
     * which returns {@code Optional<V>}, and avoids the overhead of allocating an
     * {@link Optional} wrapper.
     * An implementation with read-through loading may load an absent or expired entry before returning.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Returns {@code null} when a missing or expired entry is not replaced by a loaded value</li>
     * <li>Also returns {@code null} for a stored null value or a suppressed backend failure where supported</li>
     * <li>May update the last-access time for idle-timeout tracking (implementation-specific)</li>
     * <li>A missing key alone is not an error, but loading or backend access may fail as documented below</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // Basic retrieval with null check
     * User user = cache.getOrNull("user:123");
     * if (user != null) {
     *     System.out.println(user.getName());
     * }
     *
     * // Cache-aside with database fallback
     * User result = cache.getOrNull("user:123");
     * if (result == null) {
     *     result = loadFromDatabase("user:123");
     *     if (result != null) {
     *         cache.put("user:123", result);
     *     }
     * }
     * }</pre>
     *
     * @param key the cache key to look up; null-handling is implementation-defined (most implementations reject null)
     * @return the cached or loaded value, or {@code null} when no value is available; implementations
     *         that suppress backend failures may also return {@code null} for those failures
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null} and the implementation rejects
     *         {@code null} keys, as all built-in implementations do, or the key cannot be encoded for its backend
     * @throws RuntimeException if the implementation propagates a backend read, deserialization, or cache-loader failure
     * @see #get(Object)
     * @see #asyncGetOrNull(Object)
     */
    @MayReturnNull
    V getOrNull(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Stores a key-value pair in the cache using the implementation's default expiration settings.
     * If the operation succeeds and the key already exists, its value is replaced and its
     * expiration is reset.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>A successful write overwrites any existing entry with the same key</li>
     * <li>A successful write resets the implementation's applicable expiration counters</li>
     * <li>May trigger eviction of other entries if cache capacity is reached</li>
     * <li>May return {@code false} when storage is rejected; backend failures may also throw</li>
     * <li>Whether a rejected write keeps a previous mapping for the key is implementation-defined:
     *     {@link LocalCache} can drop it (its pool detaches the old entry before admitting the new
     *     one), while the off-heap caches such as {@link OffHeapCache} leave it in place. That covers
     *     the write itself only: a write rejected for lack of memory may also start an eviction pass
     *     (unless one is running or finished moments ago), which may then evict the previous mapping
     *     like any other entry</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // Basic put operation
     * User user = loadFromDatabase("user:123");
     * boolean success = cache.put("user:123", user);
     * if (success) {
     *     System.out.println("User cached successfully");
     * }
     *
     * // Update existing entry
     * User updatedUser = loadFromDatabase("user:123");
     * cache.put("user:123", updatedUser);   // Replaces previous value
     *
     * // Cache-aside pattern
     * User cachedUser = cache.getOrNull("user:123");
     * if (cachedUser == null) {
     *     cachedUser = loadFromDatabase("user:123");
     *     if (cachedUser != null) {
     *         cache.put("user:123", cachedUser);
     *     }
     * }
     * }</pre>
     *
     * @param key the cache key to store the value under; null-handling is implementation-defined (most implementations reject null)
     * @param value the value to cache; null-handling is implementation-defined
     * @return {@code true} if the implementation reports success, {@code false} if storage was rejected.
     *         Success does not guarantee retention: eviction, expiration, concurrent changes, or a
     *         backend resilience policy may discard the entry. Backend failures may throw an exception
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null} and the implementation
     *         rejects that {@code null} argument; all built-in implementations reject a {@code null} key,
     *         and all except {@link DistributedCache} (which leaves {@code null} values to its client)
     *         also reject a {@code null} value. The implementation may also reject a key or configured
     *         default expiration that its backend cannot encode
     * @throws UnsupportedOperationException if the implementation or its backing client does not support writes
     * @throws RuntimeException if the implementation propagates a backend write, serialization, or cache callback failure
     * @throws StackOverflowError if Kryo serialization (used by the Kryo-backed distributed clients and, by
     *         default, the off-heap caches) encounters a cycle made only of collections, maps, or arrays in
     *         {@code value}
     * @see #put(Object, Object, long, long)
     * @see #asyncPut(Object, Object)
     */
    boolean put(final K key, final V value) throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError;

    /**
     * Stores a key-value pair in the cache with custom expiration settings.
     * If the write succeeds and the key already exists, its value and expiration settings are
     * replaced; whether a rejected write keeps the previous mapping is implementation-defined, as
     * described for {@link #put(Object, Object)}.
     * The entry is evicted when either the TTL elapses (measured from insertion)
     * or the idle time is exceeded (measured from last access), whichever happens first.
     *
     * <p><b>Expiration Semantics:</b>
     * <ul>
     * <li><b>liveTime (TTL):</b> Absolute expiration time from insertion. For implementations that
     *     support per-entry TTL, a value {@code <= 0} means no per-entry TTL and is not rejected.</li>
     * <li><b>maxIdleTime:</b> Expiration based on last access. Entry is removed if not accessed within this duration.
     *     <b>Not supported by all implementations</b> — distributed caches (e.g. Memcached, Redis) typically ignore
     *     this parameter. Check the implementing class's documentation.</li>
     * <li>If both are set, the entry expires when either condition is met (whichever comes first).</li>
     * </ul>
     *
     * <p><b>&#9888;&#65039; Implementation-dependent expiration:</b> adapters backed by cache-level expiry
     * configuration, including {@link CaffeineCache} and {@link Ehcache}, ignore both timing
     * arguments. Distributed implementations generally support TTL but ignore {@code maxIdleTime}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // Session with 1 hour TTL, 30 minute idle timeout
     * cache.put("session:abc", session, 3600000, 1800000);
     *
     * // Temporary data with 5 second TTL, no idle timeout
     * cache.put("temp:data", data, 5000, 0);
     *
     * // Short-lived data that expires quickly if unused
     * cache.put("otp:token", token, 300000, 60000);   // 5min TTL, 1min idle
     * }</pre>
     *
     * @param key the cache key to store the value under; null-handling is implementation-defined (most implementations reject null)
     * @param value the value to cache; null-handling is implementation-defined
     * @param liveTime the requested time-to-live in milliseconds from insertion; where per-entry TTL
     *                 is supported, a value {@code <= 0} means no per-entry TTL
     * @param maxIdleTime the maximum idle time in milliseconds since last access; a value {@code <= 0} means
     *                    no idle timeout where supported; this parameter may be ignored by the implementation
     * @return {@code true} if the implementation reports success, {@code false} if storage was rejected.
     *         Success does not guarantee retention: eviction, expiration, concurrent changes, or a
     *         backend resilience policy may discard the entry. Backend failures may throw an exception
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null} and the implementation
     *         rejects that {@code null} argument; all built-in implementations reject a {@code null} key,
     *         and all except {@link DistributedCache} (which leaves {@code null} values to its client)
     *         also reject a {@code null} value. Implementations may also reject a key or {@code liveTime}
     *         their backend cannot encode (e.g. {@link DistributedCache} with a {@code liveTime} beyond
     *         the client's expiration range)
     * @throws UnsupportedOperationException if the implementation or its backing client does not support writes
     * @throws RuntimeException if the implementation propagates a backend write, serialization, or cache callback failure
     * @throws StackOverflowError if Kryo serialization (used by the Kryo-backed distributed clients and, by
     *         default, the off-heap caches) encounters a cycle made only of collections, maps, or arrays in
     *         {@code value}
     * @see #put(Object, Object)
     * @see #asyncPut(Object, Object, long, long)
     */
    boolean put(final K key, final V value, long liveTime, long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError;

    /**
     * Removes an entry from the cache.
     * Idempotent: removing a key that is not present has no effect and does not throw.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Removes the entry if the key exists</li>
     * <li>Does nothing if the key does not exist (no error)</li>
     * <li>Safe to call multiple times with the same key</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // Basic removal
     * cache.remove("user:123");   // Removes if exists, no error if not
     *
     * // Invalidate on update failure
     * boolean updated = updateUser(userId);
     * if (!updated) {
     *     cache.remove("user:" + userId);
     * }
     * }</pre>
     *
     * @param key the cache key to remove; null-handling is implementation-defined (most implementations reject null)
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null} and the implementation rejects
     *         {@code null} keys, as all built-in implementations do, or the key cannot be encoded for its backend
     * @throws UnsupportedOperationException if the implementation or its backing client does not support removals
     * @throws RuntimeException if the implementation propagates a backend deletion or cache-writer failure
     * @see #clear()
     * @see #containsKey(Object)
     * @see #asyncRemove(Object)
     */
    void remove(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Returns whether the cache contains an entry for the specified key.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Returns {@code true} if the implementation currently considers the key present</li>
     * <li>Returns {@code false} if the key does not exist</li>
     * <li>Whether the call updates access time / LRU ordering / idle counters is implementation-defined</li>
     * <li>Whether expired-but-not-yet-evicted entries are visible here is implementation-defined</li>
     * <li>Whether the call is side-effect-free is implementation-defined: some implementations
     *     (e.g. {@link LocalCache}) reclaim an expired entry they encounter here, so a probe can
     *     change {@link #size()}</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * if (cache.containsKey("user:123")) {
     *     System.out.println("User is cached");
     * }
     *
     * if (!cache.containsKey("config:settings")) {
     *     cache.put("config:settings", loadConfigFromFile());
     * }
     * }</pre>
     *
     * @param key the cache key to check for; null-handling is implementation-defined (most implementations reject null)
     * @return {@code true} if the implementation currently considers an entry for the key present;
     *         visibility of expired or null-valued entries is implementation-specific
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null} and the implementation rejects
     *         {@code null} keys, as all built-in implementations do, or the key cannot be encoded for its backend
     * @throws RuntimeException if the implementation propagates a backend lookup, deserialization, or cache-loader failure
     * @see #get(Object)
     * @see #asyncContainsKey(Object)
     */
    boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Asynchronously retrieves a value from the cache wrapped in an Optional.
     * Asynchronous counterpart of {@link #get(Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.asyncGet("user:123")
     *      .thenRunAsync(opt -> opt.ifPresent(u -> System.out.println("Found: " + u.getName())));
     *
     * // Block and transform the result
     * String name = cache.asyncGet("user:123")
     *      .get()                                 // throws InterruptedException, ExecutionException
     *      .map(User::getName)
     *      .orElse("Unknown");
     * }</pre>
     *
     * @param key the cache key to look up; null-handling is implementation-defined (most implementations reject null)
     * @return a ContinuableFuture that completes with the Optional returned by {@link #get(Object)},
     *         including any loaded value. The future completes exceptionally if the underlying call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the retrieval task
     * @see #get(Object)
     * @see #asyncGetOrNull(Object)
     */
    ContinuableFuture<Optional<V>> asyncGet(final K key) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously retrieves a value from the cache, returning {@code null} on a miss.
     * Asynchronous counterpart of {@link #getOrNull(Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.asyncGetOrNull("user:123")
     *      .thenRunAsync(user -> {
     *          if (user != null) {
     *              process(user);
     *          }
     *      });
     * }</pre>
     *
     * @param key the cache key to look up; null-handling is implementation-defined (most implementations reject null)
     * @return a ContinuableFuture that completes with the value returned by {@link #getOrNull(Object)},
     *         including any loaded value or {@code null}. The future completes exceptionally if the
     *         underlying call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the retrieval task
     * @see #getOrNull(Object)
     * @see #asyncGet(Object)
     */
    ContinuableFuture<V> asyncGetOrNull(final K key) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously stores a key-value pair using the implementation's default expiration settings.
     * Asynchronous counterpart of {@link #put(Object, Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.asyncPut("user:123", user)
     *      .thenRunAsync(success -> {
     *          if (success) {
     *              log("User cached successfully");
     *          }
     *      });
     * }</pre>
     *
     * @param key the cache key to store the value under; null-handling is implementation-defined (most implementations reject null)
     * @param value the value to cache; null-handling is implementation-defined
     * @return a ContinuableFuture that completes with {@code true} on success, {@code false} otherwise.
     *         The future completes exceptionally if the underlying {@code put} call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the storage task
     * @see #put(Object, Object)
     * @see #asyncPut(Object, Object, long, long)
     */
    ContinuableFuture<Boolean> asyncPut(final K key, final V value) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously stores a key-value pair with custom expiration settings.
     * Asynchronous counterpart of {@link #put(Object, Object, long, long)}; see that method for
     * the semantics of {@code liveTime} and {@code maxIdleTime}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // Session with 1 hour TTL, 30 minute idle timeout
     * cache.asyncPut("session:abc", session, 3600000, 1800000)
     *      .thenRunAsync(success -> log("Session cached: " + success));
     *
     * // Short-lived temporary data. Inspect the result: a no-argument continuation would
     * // also run when the put is rejected (the future completes normally with false).
     * cache.asyncPut("temp:data", data, 5000, 0)
     *      .thenRunAsync(stored -> log(stored ? "Temporary data cached for 5 seconds" : "Temporary data rejected"));
     * }</pre>
     *
     * @param key the cache key to store the value under; null-handling is implementation-defined (most implementations reject null)
     * @param value the value to cache; null-handling is implementation-defined
     * @param liveTime the requested time-to-live in milliseconds from insertion; where per-entry TTL
     *                 is supported, a value {@code <= 0} means no per-entry TTL
     * @param maxIdleTime the maximum idle time in milliseconds since last access; a value {@code <= 0} means
     *                    no idle timeout where supported; this parameter may be ignored by the implementation
     * @return a ContinuableFuture that completes with {@code true} on success, {@code false} otherwise.
     *         The future completes exceptionally if the underlying {@code put} call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the storage task
     * @see #put(Object, Object, long, long)
     * @see #asyncPut(Object, Object)
     */
    ContinuableFuture<Boolean> asyncPut(final K key, final V value, long liveTime, long maxIdleTime) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously removes an entry from the cache.
     * Asynchronous counterpart of {@link #remove(Object)}; idempotent.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.asyncRemove("user:123")
     *      .thenRunAsync(() -> log("User removed from cache"));
     * }</pre>
     *
     * @param key the cache key to remove; null-handling is implementation-defined (most implementations reject null)
     * @return a ContinuableFuture that completes (with a {@code null} result) when the removal
     *         has finished. The future completes exceptionally if the underlying {@code remove}
     *         call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the removal task
     * @see #remove(Object)
     * @see #asyncPut(Object, Object)
     */
    ContinuableFuture<Void> asyncRemove(final K key) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously checks if the cache contains a specific key.
     * Asynchronous counterpart of {@link #containsKey(Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.asyncContainsKey("user:123")
     *      .thenRunAsync(exists -> log("User exists in cache: " + exists));
     * }</pre>
     *
     * @param key the cache key to check for; null-handling is implementation-defined (most implementations reject null)
     * @return a ContinuableFuture that completes with the result of {@link #containsKey(Object)}.
     *         The future completes exceptionally if the underlying call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the lookup task
     * @see #containsKey(Object)
     * @see #asyncGet(Object)
     */
    ContinuableFuture<Boolean> asyncContainsKey(final K key) throws IllegalStateException, RejectedExecutionException;

    /**
     * Returns a set of the keys currently in the cache.
     * Whether the returned set is a live view or a snapshot, whether it includes
     * expired-but-not-yet-evicted entries, and the cost of producing it are all
     * implementation-defined.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * Set<String> keys = cache.keySet();
     * keys.forEach(key -> System.out.println("Cached key: " + key));
     *
     * // The returned Set may be a snapshot, an unmodifiable set, or a live view. Copy it before
     * // traversing while invalidating entries, and call remove() on the cache itself.
     * Set.copyOf(cache.keySet()).stream()
     *     .filter(key -> key.startsWith("temp:"))
     *     .forEach(cache::remove);
     * }</pre>
     *
     * @return a set of cache keys; whether expired entries are included is implementation-defined
     * @throws IllegalStateException if the cache has been closed
     * @throws UnsupportedOperationException if the operation is not supported by this implementation
     *         (e.g., {@link DistributedCache}, {@link CaffeineCache}, and {@link Ehcache} always throw it)
     * @see #size()
     * @see #containsKey(Object)
     */
    Set<K> keySet() throws IllegalStateException, UnsupportedOperationException;

    /**
     * Returns the number of entries currently in the cache.
     * Whether the count includes expired-but-not-yet-evicted entries and whether it is
     * exact or approximate are implementation-defined.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * int count = cache.size();
     * System.out.println("Cache contains " + count + " entries");
     *
     * if (cache.size() > threshold) {
     *     cache.clear();
     * }
     * }</pre>
     *
     * @return the number of cache entries (may be an estimate depending on implementation)
     * @throws IllegalStateException if the cache has been closed
     * @throws UnsupportedOperationException if the operation is not supported by this implementation
     *         (e.g., {@link DistributedCache} and {@link Ehcache} always throw it)
     * @see #keySet()
     * @see #clear()
     */
    int size() throws IllegalStateException, UnsupportedOperationException;

    /**
     * Removes all entries in the implementation-defined scope of this cache. For implementations
     * that support {@link #size()}, it normally returns 0 afterward, subject to concurrent insertions
     * and backend consistency. Some distributed implementations support {@code clear()} while still
     * not supporting {@code size()}. Cache configuration and {@link #getProperties() properties} are
     * not affected.
     *
     * <p>May be expensive for very large caches and for distributed cache backends.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.clear();
     * System.out.println("Cache size after clear: " + cache.size());   // typically 0
     *
     * if (configChanged()) {
     *     cache.clear();
     *     log("Cache cleared due to configuration change");
     * }
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed
     * @throws UnsupportedOperationException if the operation is not supported by this implementation
     *         (e.g., some distributed cache backends)
     * @throws RuntimeException if the implementation propagates a backend flush or entry-removal failure
     * @see #remove(Object)
     * @see #size()
     */
    void clear() throws IllegalStateException, UnsupportedOperationException, RuntimeException;

    /**
     * Explicitly shuts down this cache before the end of its normal owner-managed lifecycle.
     * This operation is intended for early retirement of a cache instance, such as when replacing
     * a dynamically configured cache or stopping the component that owns it. It is not a
     * {@link java.lang.AutoCloseable} contract and does not make {@code Cache} eligible for
     * try-with-resources.
     *
     * <p>After shutdown, the cache cannot be reopened; subsequent data operations throw
     * {@link IllegalStateException} as documented on each method (a custom implementation may
     * instead behave as if empty). An operation the implementation does not support at all, such as
     * {@link #keySet()} or {@link #size()} on {@link Ehcache}, keeps throwing
     * {@link UnsupportedOperationException} after shutdown. The asynchronous operations of
     * implementations based on {@link AbstractCache} report the closed state through their returned
     * future instead of throwing. This method is expected to be idempotent —
     * calling it more than once has no additional effect.
     *
     * <p><b>Typical resource cleanup:</b>
     * <ul>
     * <li>Releases cached entries and associated memory</li>
     * <li>Stops background eviction threads (if any)</li>
     * <li>Closes connections to remote cache servers (for distributed caches)</li>
     * <li>Releases file handles or other system resources</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = cacheRegistry.get("users");
     * // ... the owning component uses the cache over its normal lifetime ...
     *
     * // Explicit early shutdown when the owner retires this cache instance.
     * if (cacheRegistry.remove("users", cache)) {
     *     cache.close();
     * }
     * }</pre>
     *
     * @throws IllegalStateException if the implementation rejects a close invoked reentrantly from a cache operation or callback
     * @throws RuntimeException if the implementation propagates a failure while releasing cache storage or backend connections
     * @see #isClosed()
     */
    void close() throws IllegalStateException, RuntimeException;

    /**
     * Returns whether the cache has entered its closed state. Once closed, the cache cannot be reopened.
     * A rejected {@link #close()} call may leave it open; a cleanup failure after closure takes effect
     * may leave it closed even though {@code close()} threw an exception.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * if (cache.isClosed()) {
     *     System.out.println("Cache has already been retired");
     * } else {
     *     cache.put("key", value);
     * }
     * }</pre>
     *
     * @return {@code true} if the cache is closed, {@code false} otherwise
     * @see #close()
     */
    boolean isClosed();

    /**
     * Returns the mutable property bag for this cache instance. Properties are independent of
     * cache entries: they live only in memory and are useful for custom configuration or
     * metadata attached to the cache. The same instance is returned for the lifetime of the cache.
     * Thread-safety of the bag and its collection-view iterators is implementation-defined.
     * Implementations based on {@link AbstractCache} synchronize individual map operations and
     * provide {@link Properties#copy()} for stable traversal, but their live-view iterators,
     * spliterators, and streams still must not race with mutation.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * Properties<String, Object> props = cache.getProperties();
     * props.put("description", "User cache for active sessions");
     * props.put("region", "us-west-2");
     *
     * String description = (String) cache.getProperties().get("description");
     * }</pre>
     *
     * @return the properties container for this cache; never {@code null}
     * @see #getProperty(String)
     * @see #setProperty(String, Object)
     */
    Properties<String, Object> getProperties();

    /**
     * Retrieves a property value by name. Equivalent to {@code getProperties().get(propName)}.
     * The return type is an unchecked cast to {@code T}; because the cast is erased at runtime,
     * any {@link ClassCastException} surfaces at the call site, not inside this method.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     * cache.setProperty("description", "User cache");
     * cache.setProperty("maxRetries", 3);
     *
     * String description = cache.getProperty("description");
     * Integer retries = cache.getProperty("maxRetries");
     *
     * String unknown = cache.getProperty("nonExistent");   // null
     * }</pre>
     *
     * @param <T> the expected type of the property value (caller responsibility)
     * @param propName the property name to look up; null-handling is implementation-defined
     *                 (implementations extending {@link AbstractCache} accept {@code null})
     * @return the property value cast to {@code T}, or {@code null} if no such property is set
     *         (or if the property was mapped to {@code null})
     * @see #getProperties()
     * @see #setProperty(String, Object)
     */
    @MayReturnNull
    <T> T getProperty(String propName);

    /**
     * Sets a property value. While the cache is open, this has the same map effect as
     * {@code getProperties().put(propName, propValue)}. The previous value (if any) is returned as
     * an unchecked cast to {@code T}; any {@link ClassCastException} surfaces at the call site, not
     * inside this method. Unlike mutation through the directly exposed property map, this
     * convenience method rejects calls after the cache is closed.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * cache.setProperty("description", "User cache for session data");
     * cache.setProperty("maxRetries", 3);
     *
     * // Update returns the old value
     * String oldDescription = cache.setProperty("description", "Updated description");
     * // oldDescription == "User cache for session data"
     *
     * // First set returns null
     * String prev = cache.setProperty("newProperty", "value");   // prev is null
     * }</pre>
     *
     * @param <T> the expected type of the previous property value (caller responsibility)
     * @param propName the property name to set; null-handling is implementation-defined
     *                 (implementations extending {@link AbstractCache} accept {@code null})
     * @param propValue the property value to set (may be {@code null})
     * @return the previous value associated with this property name, or {@code null} if there was none
     *         (or if the property was previously mapped to {@code null})
     * @throws IllegalStateException if the cache has been closed (property reads remain usable;
     *         direct mutation through the map returned by {@link #getProperties()} is not routed
     *         through this lifecycle check)
     * @see #getProperty(String)
     * @see #removeProperty(String)
     */
    @MayReturnNull
    <T> T setProperty(String propName, Object propValue) throws IllegalStateException;

    /**
     * Removes a property by name. While the cache is open, this has the same map effect as
     * {@code getProperties().remove(propName)}. Idempotent: removing an absent property returns
     * {@code null} and has no other effect. Unlike mutation through the directly exposed property
     * map, this convenience method rejects calls after the cache is closed.
     * The removed value is returned as an unchecked cast to {@code T}; any
     * {@link ClassCastException} surfaces at the call site, not inside this method.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     * cache.setProperty("description", "User cache");
     *
     * String oldValue = cache.removeProperty("description");   // "User cache"
     * String notFound = cache.removeProperty("nonExistent");   // null
     * }</pre>
     *
     * @param <T> the expected type of the removed property value (caller responsibility)
     * @param propName the property name to remove; null-handling is implementation-defined
     *                 (implementations extending {@link AbstractCache} accept {@code null})
     * @return the previous value associated with this property name, or {@code null} if there was none
     *         (or if the property was mapped to {@code null})
     * @throws IllegalStateException if the cache has been closed (property reads remain usable;
     *         direct mutation through the map returned by {@link #getProperties()} is not routed
     *         through this lifecycle check)
     * @see #getProperty(String)
     * @see #setProperty(String, Object)
     */
    @MayReturnNull
    <T> T removeProperty(String propName) throws IllegalStateException;
}
