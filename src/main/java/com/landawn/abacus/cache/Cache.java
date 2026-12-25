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
 * A key-value cache with synchronous and asynchronous access. For portable behavior,
 * use non-null keys and values. A read can trigger a loader, and a miss can also represent
 * a backend failure if the implementation suppresses it. Check the implementation's
 * expiration policy and the scope of {@link #clear()} before sharing storage.
 *
 * <p>Built-in caches support concurrent operations. Sequences such as checking
 * {@link #containsKey(Object)} and then writing a value can interleave with other calls.
 * Stop submitting work and finish outstanding operations before retiring the cache with
 * {@link #close()}.
 *
 * <p>Implementations based on {@link AbstractCache} share a bounded executor. When all workers
 * are busy and its queue is full, an asynchronous call throws {@link RejectedExecutionException}
 * before returning a future. Once accepted, the task reports any exception from the
 * underlying operation through the future. Independently submitted operations may execute in any order.
 * Wait for a write to complete before submitting a read that depends on it. A task
 * receives the original key and value references, so keep them stable while it runs.
 * Cancelling the future can leave a started operation running. A write or removal
 * may still take effect even if cancellation succeeds.
 * Avoid waiting for nested asynchronous cache calls from these workers. If all workers
 * block, queued operations cannot start.
 *
 * <p>Keep the original future when adding a callback. By default, a call such as
 * {@code future.thenRunAsync(...)} immediately submits another task to the same executor, which
 * occupies a worker while it waits for the original operation. Rejection of
 * that callback leaves the original operation in progress or already completed. Check the
 * original future before deciding whether to retry a write or removal.
 *
 * <p>Example usage
 * <pre>{@code
 * Cache<String, String> cache = CacheFactory.createLocalCache(1000, 60_000);
 * try {
 *     ContinuableFuture<Boolean> write = cache.asyncPut("color", "blue", 5000, 2000);
 *     if (write.get()) {
 *         // The entry can still expire or be evicted between the write and read.
 *         String color = cache.get("color").orElse("unknown");
 *     }
 * } finally {
 *     cache.close();
 * }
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
     * Default time-to-live of three hours, in milliseconds. This is the default of
     * {@link AbstractCache}'s no-argument constructor, {@link LocalCache#LocalCache(int)},
     * {@link LocalCache#LocalCache(int, long)}, {@link LocalCache#LocalCache(com.landawn.abacus.pool.KeyedObjectPool)},
     * {@link CacheFactory#createLocalCache(int, long)},
     * {@link CacheFactory#createLocalCache(com.landawn.abacus.pool.KeyedObjectPool)},
     * {@link DistributedCache} (unless a custom {@code defaultLiveTime} is supplied), and the one- and
     * two-argument off-heap factory methods in {@link CacheFactory} ({@link CacheFactory#createOffHeapCache(int)},
     * {@link CacheFactory#createOffHeapCache(int, long)},
     * {@link CacheFactory#createForeignMemoryOffHeapCache(int)}, and
     * {@link CacheFactory#createForeignMemoryOffHeapCache(int, long)}).
     * The off-heap builders default to no expiration. {@link CaffeineCache} and {@link Ehcache}
     * ignore the timing arguments to {@code put} and use their delegates' expiry policies.
     */
    long DEFAULT_LIVE_TIME = 3 * 60 * 60 * 1000L;

    /**
     * Default idle timeout of 30 minutes, in milliseconds. This applies to the same constructors and
     * factory methods as {@link #DEFAULT_LIVE_TIME}, except implementations such as
     * {@link DistributedCache} that ignore {@code maxIdleTime}.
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
     * User result = user.orElse(defaultUser);
     *
     * // Reuse the same lookup when transforming its value.
     * String userName = user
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
    Optional<V> get(K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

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
     * User user = cache.getOrNull("user:123");
     * if (user == null) {
     *     user = loadFromDatabase("user:123");
     *     if (user != null) {
     *         cache.put("user:123", user);
     *     }
     * }
     * if (user != null) {
     *     System.out.println(user.getName());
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
    V getOrNull(K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Stores a key-value pair in the cache using the implementation's default expiration settings.
     * The backend determines whether an update resets an existing entry's expiration.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>A successful write overwrites any existing entry with the same key</li>
     * <li>Adapters with a cache-level expiration policy follow that policy on updates</li>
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
     * @throws RejectedExecutionException if an off-heap cache cannot submit a pressure eviction task
     * @throws RuntimeException if the implementation propagates a backend write, serialization, or cache callback failure
     * @throws StackOverflowError if Kryo serialization (used by the Kryo-backed distributed clients and, by
     *         default, the off-heap caches) encounters a cycle made only of collections, maps, or arrays in
     *         {@code value}
     * @see #put(Object, Object, long, long)
     * @see #asyncPut(Object, Object)
     */
    boolean put(K key, V value) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException, RejectedExecutionException,
            RuntimeException, StackOverflowError;

    /**
     * Stores a key-value pair in the cache with custom expiration settings.
     * Where supported, these settings replace the previous per-entry expiration settings.
     * An expired entry can remain in storage until a lookup or cleanup pass reclaims it.
     * See {@link #put(Object, Object)} for the effect of a rejected replacement.
     *
     * <p>A positive {@code liveTime} limits the entry's age. A positive
     * {@code maxIdleTime} limits the time since creation or the last qualifying access.
     * Either limit can cause expiration. The backend determines when timing starts.
     * For example, {@link LocalCache} starts both timers before its pool admits the entry,
     * so time waiting for the pool can consume part or all of a short lifetime.
     * A nonpositive duration disables the corresponding per-entry limit.
     *
     * <p><b>&#9888;&#65039; Implementation-dependent expiration:</b> adapters backed by cache-level expiry
     * configuration, including {@link CaffeineCache} and {@link Ehcache}, ignore both timing
     * arguments. Distributed implementations generally support TTL but ignore {@code maxIdleTime}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // One hour from creation, or 30 minutes without a read.
     * cache.put("user:123", user, 3_600_000, 1_800_000);
     *
     * // Five seconds from creation, regardless of reads.
     * cache.put("user:456", anotherUser, 5000, 0);
     *
     * // Only the idle timeout applies.
     * cache.put("user:789", thirdUser, 0, 60_000);
     * }</pre>
     *
     * @param key the cache key to store the value under; null-handling is implementation-defined (most implementations reject null)
     * @param value the value to cache; null-handling is implementation-defined
     * @param liveTime the requested lifetime in milliseconds from entry creation. A nonpositive value
     *                 disables per-entry TTL where supported.
     * @param maxIdleTime the requested idle limit in milliseconds from creation or the last qualifying
     *                    access. A nonpositive value disables per-entry idle expiration where supported.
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
     * @throws RejectedExecutionException if an off-heap cache cannot submit a pressure eviction task
     * @throws RuntimeException if the implementation propagates a backend write, serialization, or cache callback failure
     * @throws StackOverflowError if Kryo serialization (used by the Kryo-backed distributed clients and, by
     *         default, the off-heap caches) encounters a cycle made only of collections, maps, or arrays in
     *         {@code value}
     * @see #put(Object, Object)
     * @see #asyncPut(Object, Object, long, long)
     */
    boolean put(K key, V value, long liveTime, long maxIdleTime) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException,
            RejectedExecutionException, RuntimeException, StackOverflowError;

    /**
     * Removes an entry from the cache.
     * Absence alone is not an error. A backend may still issue a delete for a missing key.
     * For example, {@link Ehcache} can invoke a configured writer on every removal, and
     * the writer can fail even if there was no cached entry.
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
    void remove(K key) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException, RuntimeException;

    /**
     * Returns whether the cache contains an entry for the specified key.
     *
     * <p>If you need the value, call {@link #get(Object)} once. A separate probe can
     * double the work and the entry can change between calls. {@link DistributedCache}
     * performs a full read, including deserialization, and can return {@code false} for
     * a suppressed failure or an open circuit breaker.
     *
     * <p>Access time, eviction order and the visibility of expired entries depend on
     * the backend. For example, the default {@link LocalCache} pool reclaims an expired
     * entry during a probe, which can reduce {@link #size()}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * if (cache.containsKey("user:123")) {
     *     System.out.println("User is cached");
     * }
     *
     * // Use get() directly if you need the value. A key can disappear after this check.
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
    boolean containsKey(K key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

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
    ContinuableFuture<Optional<V>> asyncGet(K key) throws IllegalStateException, RejectedExecutionException;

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
    ContinuableFuture<V> asyncGetOrNull(K key) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously stores a key-value pair using the implementation's default expiration settings.
     * Asynchronous counterpart of {@link #put(Object, Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * ContinuableFuture<Boolean> write = cache.asyncPut("user:123", user);
     * try {
     *     write.thenRunAsync(stored -> log("Write accepted: " + stored));
     * } catch (RejectedExecutionException callbackRejected) {
     *     // The write was accepted. Inspect its result without submitting it again.
     *     log("Write accepted: " + write.get());
     * }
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
    ContinuableFuture<Boolean> asyncPut(K key, V value) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously stores a key-value pair with custom expiration settings.
     * Asynchronous counterpart of {@link #put(Object, Object, long, long)}; see that method for
     * the semantics of {@code liveTime} and {@code maxIdleTime}.
     * In {@link AbstractCache}, time spent waiting in the executor queue precedes entry
     * creation and does not count toward either timeout.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * // One hour from creation, or 30 minutes without a read.
     * cache.asyncPut("user:123", user, 3_600_000, 1_800_000)
     *      .thenRunAsync(success -> log("User cached: " + success));
     *
     * // A rejected write can complete normally with false.
     * cache.asyncPut("user:456", anotherUser, 5000, 0)
     *      .thenRunAsync(stored -> log(stored ? "Write accepted" : "Write rejected"));
     * }</pre>
     *
     * @param key the cache key to store the value under; null-handling is implementation-defined (most implementations reject null)
     * @param value the value to cache; null-handling is implementation-defined
     * @param liveTime the requested lifetime in milliseconds from entry creation. A nonpositive value
     *                 disables per-entry TTL where supported.
     * @param maxIdleTime the requested idle limit in milliseconds from creation or the last qualifying
     *                    access. A nonpositive value disables per-entry idle expiration where supported.
     * @return a ContinuableFuture that completes with {@code true} on success, {@code false} otherwise.
     *         The future completes exceptionally if the underlying {@code put} call throws.
     * @throws IllegalStateException if the implementation's asynchronous executor has been shut down before submission
     * @throws RejectedExecutionException if the executor rejects the storage task
     * @see #put(Object, Object, long, long)
     * @see #asyncPut(Object, Object)
     */
    ContinuableFuture<Boolean> asyncPut(K key, V value, long liveTime, long maxIdleTime) throws IllegalStateException, RejectedExecutionException;

    /**
     * Asynchronously removes an entry from the cache.
     * Asynchronous counterpart of {@link #remove(Object)}, with the same backend side effects.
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
    ContinuableFuture<Void> asyncRemove(K key) throws IllegalStateException, RejectedExecutionException;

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
    ContinuableFuture<Boolean> asyncContainsKey(K key) throws IllegalStateException, RejectedExecutionException;

    /**
     * Returns a set of the keys currently in the cache.
     * {@link LocalCache} and the built-in off-heap caches return detached sets that can
     * include expired entries awaiting eviction. A concurrent change may or may not
     * appear in the result. Other implementations may return a live view.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> cache = CacheFactory.createLocalCache(1000, 60000);
     *
     * Set<String> keys = cache.keySet();
     * keys.forEach(key -> System.out.println("Cached key: " + key));
     *
     * // This local cache returned a snapshot. Remove entries through the cache.
     * keys.stream()
     *     .filter(key -> key.startsWith("temp:"))
     *     .forEach(cache::remove);
     * }</pre>
     *
     * @return a set of cache keys, possibly including expired entries
     * @throws IllegalStateException if the operation is supported and the cache has been closed
     * @throws UnsupportedOperationException if the implementation does not support key enumeration.
     *         {@link CaffeineCache}, {@link DistributedCache} and {@link Ehcache} always throw it,
     *         including after shutdown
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
     * @throws IllegalStateException if the operation is supported and the cache has been closed
     * @throws UnsupportedOperationException if the operation is not supported by this implementation
     *         (e.g., {@link DistributedCache} and {@link Ehcache} always throw it, including after shutdown)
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
     * <p><strong>Shared storage:</strong> {@link DistributedCache#clear()} requests a
     * backend-wide flush, including keys outside the configured prefix. On a shared server
     * this can delete other applications' entries. To invalidate specific keys, use
     * {@link #remove(Object)}. A failed bulk operation can leave a partially cleared cache.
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
     * future if submission succeeds. Repeated calls after a successful close have no additional
     * effect. Concurrent calls may return before the caller performing cleanup finishes.
     *
     * <p>Check ownership before sharing a backend. {@link LocalCache} closes its pool,
     * including a caller-supplied pool. {@link CaffeineCache} detaches its delegate by default
     * (and invalidates all delegate entries when constructed with {@code invalidateOnClose = true}),
     * while {@link Ehcache} detaches its delegate by default (and closes a {@code UserManagedCache}
     * when constructed with {@code closeOnClose = true}). {@link DistributedCache} disconnects
     * the client and leaves server entries in place. Off-heap caches release their native
     * storage and close any supplied {@link OffHeapStore}.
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
     * Returns whether the cache has entered its closed state. A concurrent close can make
     * a {@code false} result stale before the next operation. Once closed, the cache cannot
     * be reopened. A rejected {@link #close()} call may leave it open. A cleanup failure after
     * closure takes effect may leave it closed even though {@code close()} threw an exception.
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
     * provide {@link Properties#copy()} and snapshot-based {@code forEach} for stable traversal, but their live-view iterators,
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
     * convenience method rejects calls after the cache is closed. Implementations such as
     * {@link LocalCache} also reject calls during close, before {@link #isClosed()} returns {@code true}.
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
     * assert "User cache for session data".equals(oldDescription);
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
     * @throws IllegalStateException if the cache is closed or rejects mutations while closing.
     *         Property reads remain usable and direct mutation through the map returned by
     *         {@link #getProperties()} bypasses this lifecycle check.
     * @see #getProperty(String)
     * @see #removeProperty(String)
     */
    @MayReturnNull
    <T> T setProperty(String propName, Object propValue) throws IllegalStateException;

    /**
     * Removes a property by name. While the cache is open, this has the same map effect as
     * {@code getProperties().remove(propName)}. Idempotent: removing an absent property returns
     * {@code null} and has no other effect. Unlike mutation through the directly exposed property
     * map, this convenience method rejects calls after the cache is closed. Implementations such as
     * {@link LocalCache} also reject calls during close, before {@link #isClosed()} returns {@code true}.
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
     * @throws IllegalStateException if the cache is closed or rejects mutations while closing.
     *         Property reads remain usable and direct mutation through the map returned by
     *         {@link #getProperties()} bypasses this lifecycle check.
     * @see #getProperty(String)
     * @see #setProperty(String, Object)
     */
    @MayReturnNull
    <T> T removeProperty(String propName) throws IllegalStateException;
}
