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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Map;
import java.util.Set;

import org.ehcache.Cache;
import org.ehcache.UserManagedCache;
import org.ehcache.spi.loaderwriter.BulkCacheLoadingException;
import org.ehcache.spi.loaderwriter.BulkCacheWritingException;
import org.ehcache.spi.loaderwriter.CacheLoadingException;
import org.ehcache.spi.loaderwriter.CacheWritingException;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.annotation.UnsupportedOperation;
import com.landawn.abacus.util.N;

/**
 * Adapts an Ehcache 3.x instance to the Abacus {@link com.landawn.abacus.cache.Cache Cache}
 * interface. A configured loader can supply missing values on reads. By default, closing the
 * wrapper releases its reference to the cache and leaves the entries and manager intact; use
 * {@link #Ehcache(UserManagedCache, boolean)} with {@code closeOnClose = true} to also close a
 * standalone {@link UserManagedCache} when this wrapper closes.
 * Keep the delegate available until wrapper operations finish. Removing the delegate from
 * its manager can make entry operations fail while {@link #isClosed()} still returns
 * {@code false}, because that method reports the wrapper's lifecycle.
 *
 * <p>Configure an {@link org.ehcache.expiry.ExpiryPolicy} on the Ehcache builder to control
 * each entry's lifetime. The wrapper ignores the {@code liveTime} and {@code maxIdleTime}
 * arguments to {@link #put(Object, Object, long, long)}.
 *
 * <p>The adapter also exposes {@link #putIfAbsent(Object, Object)}, {@link #remove(Object, Object)},
 * {@link #replace(Object, Object)}, {@link #replace(Object, Object, Object)}, {@link #getAll(Set)},
 * {@link #putAll(Map)} and {@link #removeAll(Set)}. To obtain statistics, use the
 * {@code StatisticsService} registered on the owning {@code CacheManager}.
 *
 * <p>Keep the input collections and their contents stable until a bulk call returns.
 * The wrapper checks for nulls before passing the same collection to Ehcache. This avoids
 * copying the entire batch. A loader or writer failure may leave partial results.
 *
 * <p><b>&#9888;&#65039; Store failures with a cache writer:</b> When an internal store operation fails,
 * for example because a value is too large for the off-heap tier, Ehcache's default resilience strategy
 * recovers by removing the key. If a cache writer is configured, that removal also calls the writer's
 * {@code delete}. A read, or a {@code put} that returns {@code true}, can therefore delete the record
 * from the backing system. Size the tiers for the largest value, or configure a custom
 * {@code ResilienceStrategy} that does not remove through the writer.
 *
 * <p><b>Application-wide usage example:</b>
 * <pre>{@code
 * // Create cache using Ehcache 3.x API
 * CacheManager cacheManager = CacheManagerBuilder.newCacheManagerBuilder()
 *     .withCache("personCache",
 *         CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, Person.class,
 *             ResourcePoolsBuilder.heap(100)))
 *     .build(true);
 * org.ehcache.Cache<String, Person> ehcache =
 *     cacheManager.getCache("personCache", String.class, Person.class);
 *
 * // Wrap with Abacus Cache interface
 * Ehcache<String, Person> cache = new Ehcache<>(ehcache);
 * try {
 *     cache.put("key1", new Person());
 *     Person retrieved = cache.getOrNull("key1");
 * } finally {
 *     cache.close();
 *     cacheManager.close();   // Only the manager's owner should do this.
 * }
 * }</pre>
 *
 * @param <K> the type of keys used to identify cache entries
 * @param <V> the type of values stored in the cache
 * @see AbstractCache
 * @see org.ehcache.Cache
 */
public class Ehcache<K, V> extends AbstractCache<K, V> {

    private static final VarHandle CACHE_IMPL = fieldHandle(MethodHandles.lookup(), "cacheImpl", Cache.class);

    /**
     * The underlying Ehcache 3.x instance that this wrapper delegates supported operations to,
     * or {@code null} once {@link #close()} has retired this wrapper (releasing the delegate graph).
     */
    private volatile Cache<K, V> cacheImpl;

    /** Whether {@link #close()} also closes a wrapped {@link UserManagedCache}. */
    private final boolean closeOnClose;

    /**
     * Creates a new Ehcache wrapper instance.
     * The underlying Ehcache instance should be pre-configured with desired
     * storage tiers, eviction policies, expiration settings, and loaders/writers.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CacheManager cacheManager = CacheManagerBuilder.newCacheManagerBuilder()
     *     .withCache("userCache",
     *         CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, User.class,
     *             ResourcePoolsBuilder.heap(1000)))
     *     .build(true);   // initializes the manager
     * try {
     *     org.ehcache.Cache<String, User> delegate =
     *         cacheManager.getCache("userCache", String.class, User.class);   // retrieves the configured cache
     *     Ehcache<String, User> cache = new Ehcache<>(delegate);
     *     cache.close();   // detaches the wrapper and leaves the managed cache available
     * } finally {
     *     cacheManager.close();   // releases the underlying resources
     * }
     * }</pre>
     *
     * @param cache the underlying Ehcache instance to wrap (must not be {@code null})
     * @throws IllegalArgumentException if {@code cache} is {@code null}
     */
    public Ehcache(final Cache<K, V> cache) throws IllegalArgumentException {
        super(0L, 0L);

        cacheImpl = N.checkArgNotNull(cache, cs.cache);
        closeOnClose = false;
    }

    /**
     * Creates a new Ehcache wrapper over a standalone {@link UserManagedCache} with optional
     * lifecycle ownership transfer.
     *
     * <p>When {@code closeOnClose} is {@code true}, calling {@link #close()} detaches this wrapper
     * and invokes {@link UserManagedCache#close()} on the wrapped cache once, releasing its
     * underlying storage tiers and threads. When {@code false}, {@link #close()} only detaches
     * this wrapper, leaving the {@code UserManagedCache} open.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * UserManagedCache<String, User> managed = UserManagedCacheBuilder
     *     .newUserManagedCacheBuilder(String.class, User.class)
     *     .build(true);   // initializes the standalone cache
     * Ehcache<String, User> cache = new Ehcache<>(managed, true);
     * try {
     *     cache.put("user:1", user);   // stores the user in managed
     * } finally {
     *     cache.close();               // closes managed as well
     * }
     * }</pre>
     *
     * @param cache the standalone {@link UserManagedCache} to wrap (must not be {@code null})
     * @param closeOnClose {@code true} to close {@code cache} when {@link #close()} is called;
     *                     {@code false} to detach without closing it
     * @throws IllegalArgumentException if {@code cache} is {@code null}
     */
    public Ehcache(final UserManagedCache<K, V> cache, final boolean closeOnClose) throws IllegalArgumentException {
        super(0L, 0L);

        cacheImpl = N.checkArgNotNull(cache, cs.cache);
        this.closeOnClose = closeOnClose;
    }

    /**
     * Retrieves a value from the cache by its key.
     * This method may trigger a cache loader if configured in the underlying Ehcache.
     * The operation may update the entry's access time depending on the configured expiry
     * (time-to-idle) policy.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent access to cache entries.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("userId123", user);                // returns true; seeds an entry
     * User found = cache.getOrNull("userId123");   // returns the stored user
     * User missing = cache.getOrNull("absent");    // returns null if no loader supplies a value
     *
     * cache.getOrNull(null);                        // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be returned (must not be {@code null})
     * @return the cached or loaded value, or {@code null} if neither is available.
     *         On an internal {@code StoreAccessException}, Ehcache's default resilience
     *         strategy consults the loader when configured and otherwise returns {@code null}
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws ClassCastException if {@code key} or a loaded value does not match the underlying cache's configured types
     * @throws CacheLoadingException if the cache loader fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while retrieving the entry
     */
    @MayReturnNull
    @Override
    public V getOrNull(final K key) throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheLoadingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        return cache.get(key);
    }

    /**
     * Stores a key-value pair in the cache.
     * If the key already exists, its value will be replaced.
     *
     * <p>
     * <b>&#9888;&#65039; Expiration arguments are ignored:</b> Ehcache's expiration policy is configured at cache creation time.
     * The liveTime and maxIdleTime parameters are ignored by this implementation.
     * Expiration is determined by the configured policy, which may vary its duration by entry.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent updates to cache entries.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * User user = new User("John", "john@example.com");
     * // Note: liveTime and maxIdleTime are ignored by Ehcache (expiration is cache-level config)
     * boolean stored = cache.put("userId123", user, 0, 0);   // returns true
     * cache.put("userId123", new User("Jane"), 0, 0);        // returns true; replaces the existing value
     *
     * cache.put(null, user, 0, 0);                            // throws IllegalArgumentException (null key)
     * cache.put("userId123", null, 0, 0);                     // throws IllegalArgumentException (null value)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated (must not be {@code null})
     * @param value the cache value to be associated with the specified key (must not be {@code null}; this wrapper rejects {@code null} values with {@code IllegalArgumentException})
     * @param liveTime the time-to-live in milliseconds (ignored; configure expiration via the Ehcache builder)
     * @param maxIdleTime the maximum idle time in milliseconds (ignored; configure expiration via the Ehcache builder)
     * @return {@code true} whenever the call returns normally. This reports that Ehcache accepted
     *         the operation, not that the value is durably stored: under Ehcache's default (robust)
     *         resilience strategy, an internal store failure ({@code StoreAccessException}) is
     *         routed to the resilience strategy and the call still returns normally, so {@code true}
     *         can be reported while the mapping was not actually retained. {@code true} is likewise
     *         reported when the configured {@code ExpiryPolicy} returns a zero creation/update
     *         duration, or when a byte-sized heap tier rejects the value as too large; in both cases
     *         Ehcache discards the new mapping and any previous one. This wrapper cannot detect these
     *         cases; if a store failure matters, configure a custom {@code ResilienceStrategy} on the
     *         Ehcache instance
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws ClassCastException if {@code key} or {@code value} does not match the underlying cache's configured types
     * @throws CacheWritingException if the cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while storing the entry
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        cache.put(key, value);

        return true;
    }

    /**
     * Removes the mapping for a key from the cache if it is present.
     * A configured writer receives a delete even for a missing key. A write-through failure
     * propagates to this caller or, for {@link #asyncRemove(Object)}, through its future.
     * Write-behind queues the delete for later delivery, so completion only confirms submission.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent removal of cache entries.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("userId123", user);         // returns true; seeds an entry
     * cache.remove("userId123");            // a later read may invoke a loader
     * cache.remove("absent");               // a configured writer still receives a delete
     *
     * cache.remove(null);             // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose mapping is to be removed from the cache (must not be {@code null})
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws ClassCastException if {@code key} does not match the underlying cache's configured key type
     * @throws CacheWritingException if the cache writer fails
     * @throws RuntimeException if the configured resilience strategy fails while handling a store failure
     */
    @Override
    public void remove(final K key) throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        cache.remove(key);
    }

    /**
     * Checks if the cache contains a mapping for the specified key.
     * This method tests for the presence of a key without retrieving its value.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. However, the result may become
     * stale immediately in concurrent scenarios due to other threads modifying the cache.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("userId123", user);                       // returns true; seeds an entry
     * boolean present = cache.containsKey("userId123");   // returns true
     * boolean absent = cache.containsKey("missing");      // returns false
     *
     * cache.containsKey(null);                            // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose presence in the cache is to be tested (must not be {@code null})
     * @return {@code true} if the cache currently has a live (non-expired) mapping for the specified
     *         key; {@code false} otherwise. An entry that has passed its expiry is reported as absent,
     *         and the check does not count as an access for time-to-idle purposes, so it does not
     *         extend the entry's lifetime. It never consults a cache loader, and an internal store
     *         failure handled by Ehcache's default resilience strategy is also reported as {@code false}.
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws ClassCastException if {@code key} does not match the underlying cache's configured key type
     * @throws RuntimeException if the configured resilience strategy fails while handling a store failure
     */
    @Override
    public boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException, ClassCastException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        return cache.containsKey(key);
    }

    /**
     * Delegates to Ehcache's atomic {@code putIfAbsent}. A cache miss can trigger a load.
     * If the loader supplies a value, Ehcache returns it without writing the candidate.
     * Expiration, eviction, and resilience policies still apply, so this operation alone
     * cannot guarantee exclusive locking or exactly-once initialization of external resources.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     *
     * // Without a loader and assuming the entry is retained
     * User previous = cache.putIfAbsent("user:123", newUser);   // returns null; newUser is stored
     *
     * // Second insert for the same key: existing value returned, cache left unchanged
     * User existing = cache.putIfAbsent("user:123", otherUser); // returns newUser; cache unchanged
     * cache.getOrNull("user:123");                              // returns newUser (not otherUser)
     *
     * cache.putIfAbsent(null, newUser);                         // throws IllegalArgumentException (null key)
     * cache.putIfAbsent("user:123", null);                      // throws IllegalArgumentException (null value)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated (must not be {@code null})
     * @param value the cache value to be associated with the specified key (must not be {@code null}; this wrapper rejects {@code null} values with {@code IllegalArgumentException})
     * @return the existing or loaded value, or {@code null} if neither was available.
     *         A {@code null} result does not guarantee retention. A zero creation duration
     *         from the configured {@code ExpiryPolicy} or a store failure handled by
     *         Ehcache's default resilience strategy can also yield {@code null}
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws ClassCastException if {@code key}, {@code value}, or a loaded value does not match the underlying cache's configured types
     * @throws CacheLoadingException if the cache loader fails
     * @throws CacheWritingException if the cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while conditionally storing the entry
     */
    @MayReturnNull
    public V putIfAbsent(final K key, final V value)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheLoadingException, CacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        return cache.putIfAbsent(key, value);
    }

    /**
     * Atomically removes the entry if its value matches {@code value}. When loading is enabled
     * for atomic operations, a miss can load a value before the comparison. A match can then
     * trigger the writer's delete, and a mismatch can leave the loaded value cached.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("user:1", alice);      // installs the value to compare
     * cache.remove("user:1", bob);     // returns false (value mismatch)
     * cache.remove("user:1", alice);   // returns true (entry removed)
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param value the expected current value (must not be {@code null})
     * @return {@code true} if the entry was removed, {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not available
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws ClassCastException if {@code key}, {@code value}, or a loaded value does not match the underlying cache's configured types
     * @throws CacheLoadingException if a configured cache loader fails
     * @throws CacheWritingException if a configured cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails
     */
    public boolean remove(final K key, final V value)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheLoadingException, CacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        return cache.remove(key, value);
    }

    /**
     * Atomically replaces a cached or loaded value. When loading is enabled for atomic
     * operations, a miss can load a value and cause a write of the replacement.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * // Assume an empty cache with no loader.
     * cache.replace("user:1", alice);   // returns null and leaves the key absent
     * cache.put("user:1", alice);       // creates the entry
     * cache.replace("user:1", bob);     // returns alice and stores bob
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param value the replacement value (must not be {@code null})
     * @return the previous cached or loaded value, or {@code null} if neither was available
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not available
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws ClassCastException if {@code key}, {@code value}, or a loaded value does not match the underlying cache's configured types
     * @throws CacheLoadingException if a configured cache loader fails
     * @throws CacheWritingException if a configured cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails
     */
    @MayReturnNull
    public V replace(final K key, final V value)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheLoadingException, CacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        return cache.replace(key, value);
    }

    /**
     * Atomically replaces the entry if its value matches {@code oldValue}. When loading is
     * enabled for atomic operations, the comparison can use a value loaded on a miss.
     * Even a failed comparison can populate the cache with that value.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("user:1", alice);              // installs the expected value
     * cache.replace("user:1", bob, charlie);   // returns false (value mismatch)
     * cache.replace("user:1", alice, bob);     // returns true (updated to bob)
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param oldValue the expected current value (must not be {@code null})
     * @param newValue the replacement value (must not be {@code null})
     * @return {@code true} if the value was replaced, {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not available
     * @throws IllegalArgumentException if {@code key}, {@code oldValue}, or {@code newValue} is {@code null}
     * @throws ClassCastException if {@code key}, {@code oldValue}, {@code newValue}, or a loaded value does not match the underlying cache's configured types
     * @throws CacheLoadingException if a configured cache loader fails
     * @throws CacheWritingException if a configured cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails
     */
    public boolean replace(final K key, final V oldValue, final V newValue)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, CacheLoadingException, CacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(oldValue, cs.oldValue);
        N.checkArgNotNull(newValue, cs.newValue);

        return cache.replace(key, oldValue, newValue);
    }

    /**
     * Retrieves multiple values from the cache in a single bulk call.
     * Ehcache's built-in stores still process the requested keys one at a time.
     *
     * <p>How a configured cache loader is consulted for missing keys depends on its Ehcache
     * configuration:
     * <ul>
     *   <li>Without write-behind: its {@code loadAll} is invoked once per missing key, rather than
     *       once for the whole set.</li>
     *   <li>With write-behind (batched or not): its individual {@code load} is invoked once per
     *       missing key, except that a key whose write or delete is still queued for the writer is
     *       answered from that pending operation (its value, or {@code null} for a pending delete)
     *       without consulting the loader.</li>
     * </ul>
     *
     * <p>Ehcache 3 normally returns a map that contains an entry for every requested key, mapping
     * unresolved or absent keys to {@code null}. When a cache loader is configured and the store
     * fails, though, its resilience strategy returns whatever the loader's {@code loadAll} returned,
     * which may omit keys. Either way, do not rely on {@code result.containsKey(k)} meaning
     * "present" or "absent": check {@code result.get(k) == null} instead.
     *
     * <p><b>&#9888;&#65039; Partial result:</b> If bulk loading fails, some requested keys may
     * already have succeeded. Inspect the success and failure maps carried by
     * {@link BulkCacheLoadingException} before deciding whether to retry.
     *
     * <p><b>Note:</b> This adapter method is not part of the base {@link com.landawn.abacus.cache.Cache Cache}
     * interface; it delegates to Ehcache's native {@code getAll}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent bulk operations.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("user:1", alice);         // returns true; seeds an entry
     * cache.put("user:2", bob);           // returns true; seeds an entry
     *
     * Set<String> keys = Set.of("user:1", "user:2", "user:3");
     * Map<String, User> results = cache.getAll(keys);   // size 3: an entry for every requested key
     * results.get("user:1");                            // returns alice
     * results.get("user:3");                            // returns null (requested but absent; no loader)
     * results.containsKey("user:3");                    // returns true (key present, mapped to a null value)
     *
     * cache.getAll(null);                               // throws IllegalArgumentException (null keys)
     * }</pre>
     *
     * @param keys the set of cache keys to retrieve; must not be {@code null} and must not contain a {@code null} element
     * @return a map keyed by the requested keys, with each value being the cached value or
     *         {@code null} if the key is not present in the cache (subject to the cache-loader
     *         semantics described above). Treat it as read-only: for an empty {@code keys} set,
     *         Ehcache returns an immutable empty map
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code keys} is {@code null} or contains a {@code null} element
     * @throws ClassCastException if a key in {@code keys} does not match the underlying cache's configured key type
     * @throws BulkCacheLoadingException if the bulk cache loader fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while retrieving the entries
     */
    public Map<K, V> getAll(final Set<? extends K> keys)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, BulkCacheLoadingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        validateKeys(keys);

        return cache.getAll(keys);
    }

    /**
     * Stores multiple key-value pairs in the cache in a single bulk call.
     * Ehcache's built-in stores still process the entries one key at a time. Existing entries are
     * overwritten.
     *
     * <p>How a configured cache writer sees the entries depends on its Ehcache configuration:
     * <ul>
     *   <li>Write-through (the default): its {@code writeAll} is invoked synchronously once per
     *       entry, rather than once for the whole map.</li>
     *   <li>Write-behind without batching: the writes are queued and delivered asynchronously as
     *       individual {@code write} calls.</li>
     *   <li>Write-behind with batching: the writes are queued and delivered asynchronously in
     *       {@code writeAll} batches of up to the configured batch size, which may combine entries
     *       from several calls (and, with coalescing, keep only the latest operation per key).</li>
     * </ul>
     *
     * <p><b>&#9888;&#65039; Partial write:</b> A {@link BulkCacheWritingException} can report
     * both successful and failed entries; the operation is not all-or-nothing. An internal store
     * failure, such as a value of the wrong type or (without a cache writer) a failing copier, goes
     * to Ehcache's resilience strategy instead. The default strategy can return normally after
     * dropping the requested keys from the cache, including mappings that existed before the call.
     *
     * <p><b>Note:</b> This adapter method is not part of the base {@link com.landawn.abacus.cache.Cache Cache}
     * interface; it delegates to Ehcache's native {@code putAll}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent bulk operations.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * Map<String, User> users = new HashMap<>();
     * users.put("user:1", new User("John"));   // add to the batch map
     * users.put("user:2", new User("Jane"));   // add to the batch map
     * cache.putAll(users);                     // both entries stored (any existing keys are overwritten)
     * cache.getOrNull("user:1");               // returns the John user
     *
     * cache.putAll(null);             // throws IllegalArgumentException (null entries)
     * }</pre>
     *
     * @param entries the map of key-value pairs to store; must not be {@code null} and must not contain
     *                a {@code null} key or {@code null} value
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code entries} is {@code null} or contains a {@code null} key or {@code null} value
     * @throws ClassCastException if a key in {@code entries} does not match the underlying cache's configured key type
     * @throws BulkCacheWritingException if the bulk cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while storing the entries,
     *         unless the resilience strategy absorbs the copier failure as described above
     */
    public void putAll(final Map<? extends K, ? extends V> entries)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, BulkCacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(entries, cs.entries);
        validateNonNullEntries(entries);

        cache.putAll(entries);
    }

    /**
     * Removes multiple keys from the cache in a single bulk call.
     * Ehcache's built-in stores still process the keys one at a time. Absence alone is not an error.
     *
     * <p>A configured cache writer receives a delete for every requested key, including keys that
     * are not present. How the deletes arrive depends on its Ehcache configuration:
     * <ul>
     *   <li>Write-through (the default): its {@code deleteAll} is invoked synchronously once per
     *       key, rather than once for the whole set.</li>
     *   <li>Write-behind without batching: the deletes are queued and delivered asynchronously as
     *       individual {@code delete} calls.</li>
     *   <li>Write-behind with batching: the deletes are queued and delivered asynchronously in
     *       {@code deleteAll} batches of up to the configured batch size, which may combine keys
     *       from several calls (and, with coalescing, keep only the latest operation per key).</li>
     * </ul>
     *
     * <p><b>&#9888;&#65039; Partial removal:</b> A {@link BulkCacheWritingException} can report
     * both successful and failed removals; the operation is not all-or-nothing.
     *
     * <p><b>Note:</b> This adapter method is not part of the base {@link com.landawn.abacus.cache.Cache Cache}
     * interface; it delegates to Ehcache's native {@code removeAll}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent bulk operations.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("user:1", alice);         // returns true; seeds an entry
     * cache.put("user:2", bob);           // returns true; seeds an entry
     *
     * Set<String> keysToRemove = Set.of("user:1", "user:2");
     * cache.removeAll(keysToRemove);                 // both entries removed
     * cache.getOrNull("user:1");                     // returns null unless a loader supplies a value
     * cache.removeAll(Set.of("absent"));             // a configured writer still receives a delete
     *
     * cache.removeAll(null);                         // throws IllegalArgumentException (null keys)
     * }</pre>
     *
     * @param keys the set of cache keys to remove; must not be {@code null} and must not contain a {@code null} element
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws IllegalArgumentException if {@code keys} is {@code null} or contains a {@code null} element
     * @throws ClassCastException if a key in {@code keys} does not match the underlying cache's configured key type
     * @throws BulkCacheWritingException if the bulk cache writer fails
     * @throws RuntimeException if the configured resilience strategy fails while handling a store failure
     */
    public void removeAll(final Set<? extends K> keys)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, BulkCacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        validateKeys(keys);

        cache.removeAll(keys);
    }

    /**
     * Key enumeration is unsupported. Building a key set would require scanning the
     * storage tiers and retaining all keys in heap memory.
     *
     * <p><b>Alternatives:</b> Use the underlying Ehcache entry iterator when a scan is acceptable,
     * or a cache implementation that supports key iteration (such as {@link LocalCache}).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * try {
     *     cache.keySet();   // throws UnsupportedOperationException (the wrapper avoids a full scan)
     * } catch (UnsupportedOperationException expected) {
     *     // Use LocalCache or iterate the underlying org.ehcache.Cache directly when a scan is acceptable.
     * }
     * }</pre>
     *
     * @return this method never returns normally; it always throws
     * @throws UnsupportedOperationException always thrown, because materializing a key set would require a full scan of all Ehcache storage tiers
     */
    @UnsupportedOperation
    @Override
    public Set<K> keySet() throws UnsupportedOperationException {
        throw new UnsupportedOperationException(
                "keySet() is not supported by Ehcache - materializing a key set would require a full scan of all storage tiers");
    }

    /**
     * Size reporting is unsupported. Ehcache 3.x has no native entry count and a full
     * scan can require disk I/O.
     *
     * <p><b>Alternatives:</b> Use a cache implementation that supports size reporting (such as
     * {@link LocalCache} or {@link CaffeineCache}), or query Ehcache's {@code StatisticsService}
     * registered on your {@code CacheManager}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * try {
     *     cache.size();   // throws UnsupportedOperationException (Ehcache 3.x has no size API)
     * } catch (UnsupportedOperationException expected) {
     *     // Use LocalCache/CaffeineCache or query Ehcache's StatisticsService on the CacheManager.
     * }
     * }</pre>
     *
     * @return this method never returns normally; it always throws
     * @throws UnsupportedOperationException always thrown, because the underlying Ehcache 3.x API does not provide size reporting
     */
    @UnsupportedOperation
    @Override
    public int size() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("size() is not supported by Ehcache - the underlying Ehcache 3.x API does not provide size reporting");
    }

    /**
     * Removes all entries from the cache.
     * This operation invalidates all cached key-value pairs immediately across all storage tiers
     * (on-heap, off-heap, disk). This is a potentially expensive operation for large caches.
     *
     * <p><b>&#9888;&#65039; Global, non-transactional operation:</b> Concurrent writes may remain
     * after this call, and Ehcache does not invoke the configured cache writer or publish
     * removal events for entries discarded by {@code clear()}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * execution of the clear operation.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("userId123", user);        // returns true; seeds an entry
     * cache.clear();                       // removes all entries from the cache
     * cache.getOrNull("userId123");        // returns null unless a loader supplies a value
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed, or if the underlying Ehcache instance is not
     *         available (for example, it was removed from or closed with its {@code CacheManager})
     * @throws RuntimeException if the configured resilience strategy fails while handling a store failure during clearing
     */
    @Override
    public void clear() throws IllegalStateException, RuntimeException {
        openCache().clear();
    }

    /**
     * Closes this wrapper and releases its reference to the underlying Ehcache instance.
     * When constructed with {@link #Ehcache(Cache)}, the underlying Ehcache instance is NOT cleared
     * or disposed because its lifecycle is owned by the {@code CacheManager} that created it (or, for
     * a {@code UserManagedCache}, by the code that built it) — multiple wrappers may share the same
     * Ehcache instance, and its owner is free to keep using it directly after this wrapper is closed.
     * When constructed with {@link #Ehcache(UserManagedCache, boolean)} and {@code closeOnClose = true},
     * closing this wrapper also closes the standalone {@code UserManagedCache} once. After closing,
     * supported entry operations reject calls with {@link IllegalStateException}; {@link #isClosed()}
     * remains available, while {@link #keySet()} and {@link #size()} remain unsupported.
     *
     * <p>One caller atomically detaches the delegate. If that caller also closes a
     * {@code UserManagedCache}, it can block during cleanup and retains any pending interrupt.
     * Repeated calls return immediately, even while cleanup is still running or after it
     * fails. An operation that captured the delegate before close may finish afterward.
     * Calls that start after close returns observe the cleared volatile reference and are rejected.
     * Application-wide wrappers normally remain active for the application lifetime; use this
     * method only for deliberate early decommissioning after all wrapper users have stopped.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> applicationCache = new Ehcache<>(ehcache);
     * applicationCache.put("userId123", user);   // returns true
     *
     * // Deliberately retire the wrapper early, after all application users have stopped.
     * applicationCache.close();                 // does not dispose the manager-owned Ehcache
     * applicationCache.close();                 // idempotent no-op
     * applicationCache.getOrNull("userId123");  // throws IllegalStateException (wrapper closed)
     * }</pre>
     *
     * @throws RuntimeException if {@code closeOnClose} is {@code true} and closing the wrapped
     *         {@code UserManagedCache} fails; the wrapper remains closed and detached
     */
    @Override
    public void close() throws RuntimeException {
        final Cache<?, ?> delegate = (Cache<?, ?>) CACHE_IMPL.getAndSet(this, null);
        if (closeOnClose && delegate instanceof final UserManagedCache<?, ?> managed) {
            CacheCleanup.run(managed::close);
        }
    }

    /**
     * Checks whether this wrapper has detached its delegate. A {@code true} result
     * can precede completion of an owned delegate's cleanup. A {@code false} result
     * does not guarantee that the delegate's manager is still running.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     * The backing reference is declared {@code volatile} to ensure visibility across threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * boolean closed = cache.isClosed();   // returns false (freshly created)
     * if (!cache.isClosed()) {
     *     User user = cache.getOrNull("userId123");   // the wrapper or manager could close concurrently
     * }
     *
     * cache.close();                       // deliberately retire the application wrapper early
     * closed = cache.isClosed();           // returns true
     * }</pre>
     *
     * @return {@code true} if {@link #close()} has been called on this wrapper; {@code false} otherwise
     *         (does not reflect whether the underlying Ehcache was closed or removed via its {@code CacheManager})
     */
    @Override
    public boolean isClosed() {
        return cacheImpl == null;
    }

    /**
     * Asserts that this cache has not been closed.
     * This utility method is invoked by cache operations that need to verify the cache
     * is still operational; it provides a consistent way to enforce the closed-state
     * contract across cache methods. It reads the {@code volatile} delegate reference to
     * ensure visibility across threads.
     *
     * <p>Note: {@link #keySet()} and {@link #size()} do not call this method because
     * they always throw {@link UnsupportedOperationException} regardless of whether
     * the cache is open.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe due to the {@code volatile}
     * delegate reference.
     *
     * @throws IllegalStateException if the cache has been closed via {@link #close()}
     */
    protected void assertNotClosed() throws IllegalStateException {
        if (cacheImpl == null) {
            throw new IllegalStateException("This cache has been closed");
        }
    }

    private Cache<K, V> openCache() throws IllegalStateException {
        // Avoid a redundant second volatile read on direct Ehcache instances while still
        // honoring custom assertNotClosed() overrides in subclasses.
        if (getClass() != Ehcache.class) {
            assertNotClosed();
        }
        // close() can detach the delegate between the overridable check and this read.
        final Cache<K, V> cache = cacheImpl;
        if (cache == null) {
            throw new IllegalStateException("This cache has been closed");
        }

        return cache;
    }
}
