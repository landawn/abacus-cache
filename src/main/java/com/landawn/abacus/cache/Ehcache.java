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

import java.util.Map;
import java.util.Set;

import org.ehcache.Cache;
import org.ehcache.spi.loaderwriter.BulkCacheLoadingException;
import org.ehcache.spi.loaderwriter.BulkCacheWritingException;
import org.ehcache.spi.loaderwriter.CacheLoadingException;
import org.ehcache.spi.loaderwriter.CacheWritingException;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.annotation.UnsupportedOperation;
import com.landawn.abacus.util.N;

/**
 * A wrapper implementation that adapts Ehcache 3.x to the Abacus
 * {@link com.landawn.abacus.cache.Cache Cache} interface.
 * Ehcache is a widely-used, standards-based caching library for Java with support for
 * multiple tiers of storage (on-heap, off-heap, disk) and enterprise features.
 * This class provides a bridge between Ehcache's API and the standardized Cache interface,
 * allowing Ehcache to be used seamlessly within the Abacus caching framework.
 *
 * <p>
 * <b>&#9888;&#65039; Expiration arguments are ignored:</b> This wrapper does not forward the
 * {@code liveTime} and {@code maxIdleTime} parameters in {@link #put(Object, Object, long, long)}.
 * Configure an {@link org.ehcache.expiry.ExpiryPolicy} when building the Ehcache instance instead;
 * that policy can choose different expiration durations for different entries.
 *
 * <p>
 * Ehcache features available through the underlying instance (bulk operations and {@code putIfAbsent}
 * are surfaced directly by this wrapper; the remaining capabilities are configured on the Ehcache
 * instance you pass in):
 * <ul>
 * <li>Multi-tier storage (on-heap, off-heap, disk)</li>
 * <li>Cache-through and cache-aside patterns with loaders/writers</li>
 * <li>Bulk operations ({@code getAll}, {@code putAll}, {@code removeAll})</li>
 * <li>Atomic operations like putIfAbsent</li>
 * <li>JSR-107 (JCache) compliance (through Ehcache's separate JCache provider; this wrapper itself
 *     takes a native {@code org.ehcache.Cache}, not a {@code javax.cache.Cache})</li>
 * </ul>
 *
 * <p><b>No {@code stats()} method (by design):</b> unlike {@link LocalCache} and {@link CaffeineCache},
 * this wrapper does not expose a {@link CacheStats} snapshot. Ehcache 3.x statistics are produced by a
 * {@code StatisticsService} registered on the {@code CacheManager}, not by the {@code org.ehcache.Cache}
 * instance this wrapper holds, and the wrapper also cannot report entry count (see {@link #size()}).
 * A fabricated all-zero snapshot would be misleading, so {@code stats()} is intentionally omitted; obtain
 * statistics through the Ehcache {@code StatisticsService} on your {@code CacheManager} if required.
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
 * Person person = new Person();
 * cache.put("key1", person, 0, 0);   // TTL params ignored, use cache-level config
 * Person retrieved = cache.getOrNull("key1");
 * }</pre>
 *
 * @param <K> the type of keys used to identify cache entries
 * @param <V> the type of values stored in the cache
 * @see AbstractCache
 * @see org.ehcache.Cache
 */
public class Ehcache<K, V> extends AbstractCache<K, V> {

    /**
     * The underlying Ehcache 3.x instance that this wrapper delegates supported operations to,
     * or {@code null} once {@link #close()} has retired this wrapper (releasing the delegate graph).
     */
    private volatile Cache<K, V> cacheImpl;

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
     *     .build(true);   // build the cache manager
     * org.ehcache.Cache<String, User> ehcache =
     *     cacheManager.getCache("userCache", String.class, User.class);
     *
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);   // wraps the Ehcache instance
     * boolean closed = cache.isClosed();                      // returns false (freshly created)
     *
     * new Ehcache<>((org.ehcache.Cache<String, User>) null);  // throws IllegalArgumentException (null cache)
     * }</pre>
     *
     * @param cache the underlying Ehcache instance to wrap (must not be {@code null})
     * @throws IllegalArgumentException if {@code cache} is {@code null}
     */
    public Ehcache(final Cache<K, V> cache) throws IllegalArgumentException {
        cacheImpl = N.checkArgNotNull(cache, cs.cache);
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
     * cache.put("userId123", user, 0, 0);          // returns true; seeds an entry
     * User found = cache.getOrNull("userId123");   // returns the stored user
     * User missing = cache.getOrNull("absent");    // returns null if no loader supplies a value
     *
     * cache.getOrNull(null);                        // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be returned (must not be {@code null})
     * @return the value associated with the specified key, or {@code null} if not found, expired, or evicted.
     *         Without a cache loader, Ehcache's default (robust) resilience strategy also turns an internal
     *         store failure ({@code StoreAccessException}) into {@code null} instead of throwing; with a
     *         loader, that strategy answers from the loader instead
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
     * This operation is idempotent - removing a non-existent key leaves the cache unchanged and does
     * not throw. If a cache writer is configured, a delete for that key is still issued to it
     * (synchronously with write-through; queued and delivered later with write-behind).
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent removal of cache entries.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("userId123", user, 0, 0);   // returns true; seeds an entry
     * cache.remove("userId123");            // entry removed; getOrNull("userId123") now returns null
     * cache.remove("absent");               // idempotent: removing a missing key is a no-op (no exception)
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
     * @throws RuntimeException if a configured copier or resilience strategy fails while removing the entry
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
     * cache.put("userId123", user, 0, 0);                 // returns true; seeds an entry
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
     * @throws RuntimeException if a configured copier or resilience strategy fails while checking the entry
     */
    @Override
    public boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException, ClassCastException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        return cache.containsKey(key);
    }

    /**
     * Atomically puts a value if the key is not already present.
     * This operation is atomic and thread-safe, ensuring that concurrent operations
     * maintain consistency. If the key already exists, the existing value is returned
     * unchanged. A configured cache loader may supply that existing value even on a cache miss.
     * Expiration, eviction, and resilience policies still apply, so this operation alone does not
     * guarantee exclusive locking or exactly-once initialization of external resources.
     *
     * <p><b>Note:</b> This is an Ehcache-specific method not present in the base Cache interface,
     * leveraging Ehcache's native atomic operations for optimal performance.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     *
     * // First insert: key absent, value is stored and null is returned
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
     * @return the previous value associated with the specified key, or {@code null} if there was no live
     *         mapping. {@code null} does not by itself prove that {@code value} was retained: as with
     *         {@link #put(Object, Object, long, long)}, a zero creation duration from the configured
     *         {@code ExpiryPolicy}, or a store failure handled by Ehcache's default (robust) resilience
     *         strategy, also yields {@code null} without retaining the value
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
     * <p><b>Note:</b> This is an Ehcache-specific method not present in the base Cache interface,
     * delegating to Ehcache's native {@code getAll}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent bulk operations.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("user:1", alice, 0, 0);   // returns true; seeds an entry
     * cache.put("user:2", bob, 0, 0);     // returns true; seeds an entry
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
     * @throws ClassCastException if a key in {@code keys} or a loaded value does not match the underlying cache's configured types
     * @throws BulkCacheLoadingException if the bulk cache loader fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while retrieving the entries
     */
    public Map<K, V> getAll(final Set<? extends K> keys)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, BulkCacheLoadingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(keys, cs.keys);
        N.checkElementNotNull(keys, cs.keys);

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
     * both successful and failed entries; the operation is not all-or-nothing.
     *
     * <p><b>Note:</b> This is an Ehcache-specific method not present in the base Cache interface,
     * delegating to Ehcache's native {@code putAll}.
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
     * @throws ClassCastException if a key or value in {@code entries} does not match the underlying cache's configured types
     * @throws BulkCacheWritingException if the bulk cache writer fails
     * @throws RuntimeException if a configured copier or resilience strategy fails while storing the entries
     */
    public void putAll(final Map<? extends K, ? extends V> entries)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, BulkCacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(entries, cs.entries);

        if (!entries.isEmpty()) {
            entries.forEach((key, value) -> {
                if (key == null) {
                    throw new IllegalArgumentException("null key is found in entries");
                }

                if (value == null) {
                    throw new IllegalArgumentException("null value is found in entries");
                }
            });
        }

        cache.putAll(entries);
    }

    /**
     * Removes multiple keys from the cache in a single bulk call.
     * Ehcache's built-in stores still process the keys one at a time. The operation is idempotent -
     * non-existent keys leave the cache unchanged and do not cause an exception.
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
     * <p><b>Note:</b> This is an Ehcache-specific method not present in the base Cache interface,
     * delegating to Ehcache's native {@code removeAll}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Ehcache guarantees thread-safe
     * concurrent bulk operations.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * cache.put("user:1", alice, 0, 0);   // returns true; seeds an entry
     * cache.put("user:2", bob, 0, 0);     // returns true; seeds an entry
     *
     * Set<String> keysToRemove = Set.of("user:1", "user:2");
     * cache.removeAll(keysToRemove);                 // both entries removed
     * cache.getOrNull("user:1");                     // returns null
     * cache.removeAll(Set.of("absent"));             // idempotent: non-existent keys are ignored (no exception)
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
     * @throws RuntimeException if a configured copier or resilience strategy fails while removing the entries
     */
    public void removeAll(final Set<? extends K> keys)
            throws IllegalStateException, IllegalArgumentException, ClassCastException, BulkCacheWritingException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(keys, cs.keys);
        N.checkElementNotNull(keys, cs.keys);

        cache.removeAll(keys);
    }

    /**
     * Returns the set of keys in the cache.
     * This operation is not supported by the Ehcache wrapper because Ehcache 3.x does not provide
     * an efficient API for retrieving all keys. Key iteration would require materializing all keys
     * from potentially multiple storage tiers (on-heap, off-heap, disk), which could be extremely
     * expensive in terms of memory and performance. For distributed or disk-backed caches, this
     * operation would require scanning entire storage tiers.
     *
     * <p><b>Why Not Supported:</b>
     * <ul>
     * <li>Ehcache 3.x only offers entry iteration ({@code Iterable<Cache.Entry>}), which would
     *     require a full O(n) scan of all storage tiers to materialize a key set</li>
     * <li>Multi-tier storage makes key enumeration prohibitively expensive</li>
     * <li>Memory overhead of materializing all keys could exceed available heap</li>
     * <li>For disk/distributed tiers, full scans would severely impact performance</li>
     * <li>Inconsistent with Ehcache's design philosophy of avoiding full cache scans</li>
     * </ul>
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
     * Returns the number of entries in the cache.
     * This operation is not supported by the Ehcache wrapper because Ehcache 3.x does not provide
     * a size() method or equivalent API to efficiently count cache entries. Computing the size would
     * require a full traversal of Ehcache's entry iterator across all storage tiers (on-heap,
     * off-heap, and disk) and would be prohibitively expensive for large caches.
     *
     * <p><b>Why Not Supported:</b>
     * <ul>
     * <li>Ehcache 3.x API does not provide a size(), count(), or estimatedSize() method</li>
     * <li>Multi-tier storage (on-heap, off-heap, disk) makes accurate counting complex</li>
     * <li>The only alternative is the entry iterator ({@code Iterable<Cache.Entry>}), and a full
     *     iteration of all storage tiers would be prohibitively expensive</li>
     * <li>For disk-backed or distributed caches, counting could require extensive I/O operations</li>
     * <li>Result would be stale immediately in highly concurrent scenarios</li>
     * </ul>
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
     * cache.put("userId123", user, 0, 0);  // returns true; seeds an entry
     * cache.clear();                       // removes all entries from the cache
     * cache.getOrNull("userId123");        // returns null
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
     * The underlying Ehcache instance is NOT cleared or disposed
     * because its lifecycle is owned by the {@code CacheManager} that created it (or, for a
     * {@code UserManagedCache}, by the code that built it) —
     * multiple wrappers may share the same Ehcache instance, and its owner is free to
     * keep using it directly after this wrapper is closed. After closing, supported entry
     * operations reject calls with {@link IllegalStateException}; {@link #isClosed()} remains
     * available, while {@link #keySet()} and {@link #size()} remain unsupported.
     *
     * <p><b>Thread Safety:</b> This method is lock-free, thread-safe, and idempotent.
     * Calling it multiple times has no additional effect beyond the first invocation and will not throw exceptions.
     * Closing is a wrapper-state transition, not a quiescence barrier for the caller-owned Ehcache:
     * an operation that captured the delegate before a concurrent close may finish afterward.
     * Calls that start after close returns observe the cleared volatile reference and are rejected.
     * Application-wide wrappers normally remain active for the application lifetime; use this
     * method only for deliberate early decommissioning after all wrapper users have stopped.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> applicationCache = new Ehcache<>(ehcache);
     * applicationCache.put("userId123", user, 0, 0);   // returns true
     *
     * // Deliberately retire the wrapper early, after all application users have stopped.
     * applicationCache.close();                 // does not dispose the manager-owned Ehcache
     * applicationCache.close();                 // idempotent no-op
     * applicationCache.getOrNull("userId123");  // throws IllegalStateException (wrapper closed)
     * }</pre>
     *
     */
    @Override
    public void close() {
        cacheImpl = null;
    }

    /**
     * Checks if the cache has been closed.
     * Returns {@code true} if {@link #close()} has been called on this cache, {@code false} otherwise.
     * This method can be used to verify cache state before performing operations,
     * though most operations will throw {@link IllegalStateException} if the cache is closed.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     * The backing reference is declared {@code volatile} to ensure visibility across threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Ehcache<String, User> cache = new Ehcache<>(ehcache);
     * boolean closed = cache.isClosed();   // returns false (freshly created)
     * if (!cache.isClosed()) {
     *     User user = cache.getOrNull("userId123");   // safe to use while the cache is open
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
        assertNotClosed();

        final Cache<K, V> cache = cacheImpl;
        if (cache == null) {
            throw new IllegalStateException("This cache has been closed");
        }

        return cache;
    }
}
