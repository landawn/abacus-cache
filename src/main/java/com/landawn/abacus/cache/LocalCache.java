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
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.PoolStats;
import com.landawn.abacus.pool.Poolable;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.util.N;

/**
 * An in-memory cache backed by a {@link KeyedObjectPool}. The default pool is thread-safe and
 * retains the original keys and values. Keep keys' equality and hash codes stable while
 * cached, and coordinate access to mutable values separately.
 *
 * <p>Call {@link #close()} when the cache is retired. The default pool registers a JVM
 * shutdown hook that retains the pool and its entries even if periodic eviction is disabled.
 * The hook thread also inherits the creating thread's {@link InheritableThreadLocal} values and
 * keeps them until close, so avoid creating a long-lived cache on a thread carrying request state.
 *
 * <p><b>Capacity eviction:</b> when the cache is full, storing a <i>new</i> key makes the default
 * pool evict a batch of entries before admitting it: {@code max(1, 20%)} of the current entries,
 * choosing those with the oldest last-access time (as updated by {@link #get(Object)} and
 * {@link #getOrNull(Object)}, not by {@link #containsKey(Object)}). A single insert into a full cache of 1000 entries therefore leaves
 * 801 entries (200 evicted plus the new one), and the evicted ones are counted in {@link #stats()}.
 * Replacing an existing key never evicts other entries in the default pool. A custom pool
 * supplied via {@link #LocalCache(KeyedObjectPool, long, long)} determines the cache's
 * concurrency guarantees and eviction policy.
 *
 * <p>The default pool measures TTL and idle time using {@link System#currentTimeMillis()}.
 * The timers start when {@link #put(Object, Object, long, long)} wraps the value, before
 * the pool accepts it. An entry expires when elapsed time exceeds either limit. Moving the clock
 * forward can expire entries early, and moving it back can delay expiration.
 *
 * <p><b>Concurrency:</b> the default pool guards its entries with a single lock, so every entry
 * operation, reads included, is serialized and throughput does not grow with the number of threads.
 * For read-heavy workloads under high concurrency, prefer {@link CaffeineCache}.
 *
 * <p>Example of an application-wide cache:
 * <pre>{@code
 * // Create cache with 1000 max entries, 60 second eviction delay
 * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
 *
 * // Cache with custom TTL and idle time
 * User user = new User();
 * cache.put("user:123", user, 3600000, 1800000);   // 1 hour TTL, 30 min idle
 *
 * // Retrieve from cache
 * User cached = cache.getOrNull("user:123");
 *
 * // Get cache statistics
 * CacheStats stats = cache.stats();
 * System.out.println("Hit rate: " + stats.hitRate());
 * }</pre>
 *
 * @param <K> the type of keys used to identify cache entries
 * @param <V> the type of values stored in the cache
 * @see AbstractCache
 * @see KeyedObjectPool
 * @see CacheStats
 */
public class LocalCache<K, V> extends AbstractCache<K, V> {

    private static final VarHandle CLOSING = fieldHandle(MethodHandles.lookup(), "closing", boolean.class);

    private volatile KeyedObjectPool<K, PoolableAdapter<V>> pool;

    // Read by openPool() so new operations are rejected as soon as shutdown starts.
    private volatile boolean closing;

    /**
     * Creates a new LocalCache with the specified capacity and default settings:
     * a 3-second eviction delay, a 3-hour TTL ({@link Cache#DEFAULT_LIVE_TIME}),
     * and a 30-minute idle timeout ({@link Cache#DEFAULT_MAX_IDLE_TIME}).
     *
     * <p><b>Thread Safety:</b> This cache is fully thread-safe for concurrent access.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000);
     * cache.stats().capacity();          // returns 1000
     * cache.put("user:123", user);       // returns true; uses 3h TTL, 30min idle by default
     *
     * new LocalCache<>(0);               // throws IllegalArgumentException (capacity must be positive)
     * }</pre>
     *
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @throws IllegalArgumentException if {@code capacity} is not positive
     * @throws RejectedExecutionException if the shared eviction executor rejects the periodic task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers
     *         its shutdown hook
     */
    public LocalCache(final int capacity) throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        this(capacity, 3000L, DEFAULT_LIVE_TIME, DEFAULT_MAX_IDLE_TIME);
    }

    /**
     * Creates a new LocalCache with specified capacity and eviction delay.
     * Uses default TTL of 3 hours (10,800,000 milliseconds) and default idle time of 30 minutes
     * (1,800,000 milliseconds) as defined by {@link Cache#DEFAULT_LIVE_TIME} and
     * {@link Cache#DEFAULT_MAX_IDLE_TIME}. The eviction delay determines how frequently
     * the cache scans for expired entries to reclaim memory.
     *
     * <p>This constructor provides a simple way to create a cache with standard expiration
     * settings, ideal for most use cases where entries should remain cached for a few hours.
     *
     * <p><b>Thread Safety:</b> This cache is fully thread-safe for concurrent access.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create cache with 1000 max entries, check every 60 seconds for expired entries
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.stats().capacity();          // returns 1000
     * User user = new User("John", 30);
     * cache.put("user:123", user);       // returns true; uses 3h TTL, 30min idle by default
     *
     * // Retrieve the cached user
     * User cached = cache.getOrNull("user:123");   // returns the stored user (not null)
     * if (cached != null) {
     *     System.out.println("Found user: " + cached);   // prints "Found user: ..."
     * }
     *
     * // Edge cases (validated by the constructor):
     * new LocalCache<>(0, 60000);        // throws IllegalArgumentException (capacity must be positive)
     * new LocalCache<>(1000, -1);        // throws IllegalArgumentException (evictDelay must be non-negative)
     * }</pre>
     *
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @param evictDelay the delay in milliseconds between background scans for expired entries (must be non-negative;
     *                   0 disables the scan, while capacity eviction and on-access expiry still apply)
     * @throws IllegalArgumentException if capacity is not positive or evictDelay is negative
     * @throws RejectedExecutionException if {@code evictDelay > 0} and the shared eviction executor rejects the periodic task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers
     *         its shutdown hook
     */
    public LocalCache(final int capacity, final long evictDelay) throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        this(capacity, evictDelay, DEFAULT_LIVE_TIME, DEFAULT_MAX_IDLE_TIME);
    }

    /**
     * Creates a new LocalCache with fully customized parameters.
     * This constructor allows complete control over cache behavior including
     * capacity, eviction timing, and default expiration settings. Entries exceeding
     * either the TTL or idle timeout are reclaimed when next accessed via
     * {@link #get(Object)}, {@link #getOrNull(Object)}, or {@link #containsKey(Object)}, and otherwise during the
     * periodic eviction process (only if {@code evictDelay > 0}).
     *
     * <p>The defaultLiveTime and defaultMaxIdleTime parameters set the default expiration
     * behavior for entries added using {@link #put(Object, Object)}. Individual entries
     * can override these defaults by using {@link #put(Object, Object, long, long)}.
     *
     * <p><b>Thread Safety:</b> This cache is fully thread-safe for concurrent access.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create cache with custom settings: 5000 capacity, 30s eviction check, 2h TTL, 30min idle
     * LocalCache<String, Data> cache = new LocalCache<>(5000, 30000, 7200000, 1800000);
     * cache.stats().capacity();          // returns 5000
     *
     * // Entry added without explicit times uses defaults (2h TTL, 30min idle)
     * cache.put("data:1", data1);        // returns true
     *
     * // Override defaults for specific entry (10 second TTL, no idle timeout)
     * cache.put("data:2", data2, 10000, 0);   // returns true
     *
     * // Edge cases (validated by the constructor):
     * new LocalCache<>(0, 30000, 7200000, 1800000);    // throws IllegalArgumentException (capacity must be positive)
     * new LocalCache<>(5000, -1, 7200000, 1800000);    // throws IllegalArgumentException (evictDelay must be non-negative)
     * }</pre>
     *
     * @param capacity the maximum number of entries the cache can hold (must be positive)
     * @param evictDelay the delay in milliseconds between background scans for expired entries (must be non-negative;
     *                   0 disables the scan, while capacity eviction and on-access expiry still apply)
     * @param defaultLiveTime the default time-to-live in milliseconds for entries (0 or negative for no TTL expiration)
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries (0 or negative for no idle timeout)
     * @throws IllegalArgumentException if capacity is not positive or evictDelay is negative
     * @throws RejectedExecutionException if {@code evictDelay > 0} and the shared eviction executor rejects the periodic task
     * @throws IllegalStateException if the JVM is already shutting down when the underlying pool registers
     *         its shutdown hook
     */
    public LocalCache(final int capacity, final long evictDelay, final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, RejectedExecutionException, IllegalStateException {
        super(defaultLiveTime, defaultMaxIdleTime);

        N.checkArgPositive(capacity, cs.capacity);
        N.checkArgNotNegative(evictDelay, cs.evictDelay);

        pool = PoolFactory.createKeyedObjectPool(capacity, evictDelay);
    }

    /**
     * Creates a new LocalCache with a custom KeyedObjectPool and default expiration settings
     * ({@link Cache#DEFAULT_LIVE_TIME} and {@link Cache#DEFAULT_MAX_IDLE_TIME}).
     *
     * <p><b>Thread Safety:</b> This cache is fully thread-safe if the provided pool is thread-safe.
     *
     * <p><b>&#9888;&#65039; Ownership transfer:</b> This cache assumes ownership of {@code pool}.
     * Calling {@link #close()} closes the supplied pool, so it must not be shared with a
     * component whose lifetime extends beyond this cache.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * KeyedObjectPool<String, PoolableAdapter<User>> customPool =
     *     PoolFactory.createKeyedObjectPool(1000, 60000);   // scans for expired entries once a minute
     * LocalCache<String, User> cache = new LocalCache<>(customPool);
     * try {
     *     cache.put("user:123", user);   // returns true
     * } finally {
     *     cache.close();                 // closes customPool too
     * }
     *
     * new LocalCache<String, User>((KeyedObjectPool<String, PoolableAdapter<User>>) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param pool the pre-configured KeyedObjectPool to use for storage (must not be {@code null})
     * @throws IllegalArgumentException if {@code pool} is {@code null}
     */
    public LocalCache(final KeyedObjectPool<K, PoolableAdapter<V>> pool) throws IllegalArgumentException {
        this(pool, DEFAULT_LIVE_TIME, DEFAULT_MAX_IDLE_TIME);
    }

    /**
     * Creates a new LocalCache with a custom KeyedObjectPool.
     * This constructor is useful for advanced use cases where you need
     * custom pool configuration or behavior, such as custom eviction strategies,
     * monitoring hooks, or specialized memory management. The provided pool
     * must be properly configured and ready for use.
     *
     * <p>Existing pool entries retain their own expiration settings. The defaults
     * apply to subsequent calls to {@link #put(Object, Object)}. A pre-existing
     * adapter wrapping {@code null} counts as present for {@link #containsKey(Object)}
     * even though {@link #get(Object)} returns an empty optional.
     *
     * <p><b>Thread Safety:</b> This cache is fully thread-safe if the provided pool is thread-safe.
     *
     * <p><b>&#9888;&#65039; Ownership transfer:</b> This cache assumes ownership of {@code pool}.
     * Calling {@link #close()} closes the supplied pool, so it must not be shared with a
     * component whose lifetime extends beyond this cache.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create a custom pool with specific configuration
     * KeyedObjectPool<String, PoolableAdapter<User>> customPool =
     *     PoolFactory.createKeyedObjectPool(1000, 60000);   // capacity 1000, 60s eviction delay
     *
     * // Create cache with 1 hour default TTL and 30 minute idle time
     * LocalCache<String, User> cache = new LocalCache<>(customPool, 3600000, 1800000);
     *
     * // Use the cache normally
     * cache.put("user:123", user);                    // returns true
     * User retrieved = cache.getOrNull("user:123");   // returns the stored user
     *
     * // Edge: a null pool is rejected.
     * new LocalCache<>(null, 3600000L, 1800000L);     // throws IllegalArgumentException (pool must not be null)
     * }</pre>
     *
     * @param pool the pre-configured KeyedObjectPool to use for storage (must not be {@code null})
     * @param defaultLiveTime the default time-to-live in milliseconds for entries (0 or negative for no TTL expiration)
     * @param defaultMaxIdleTime the default maximum idle time in milliseconds for entries (0 or negative for no idle timeout)
     * @throws IllegalArgumentException if {@code pool} is {@code null}
     */
    public LocalCache(final KeyedObjectPool<K, PoolableAdapter<V>> pool, final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException {
        super(defaultLiveTime, defaultMaxIdleTime);

        this.pool = N.checkArgNotNull(pool, cs.pool);
    }

    /**
     * Retrieves a value from the cache by its key.
     * This operation updates the last access time for idle timeout calculation,
     * resetting the idle timer for the entry. If the entry has exceeded its TTL
     * or idle timeout, or has been evicted, {@code null} will be returned. An expired
     * entry is reclaimed immediately when accessed by this method, or otherwise during
     * the next background eviction cycle (if {@code evictDelay > 0}).
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("user:123", new User("John"));       // seed an entry; returns true
     *
     * // Retrieve from cache
     * User user = cache.getOrNull("user:123");       // returns the stored User (and resets its idle timer)
     * if (user != null) {
     *     System.out.println("Found: " + user.getName());   // prints "Found: John"
     * } else {
     *     System.out.println("Cache miss - need to load from database");   // not reached here (entry present)
     * }
     *
     * cache.getOrNull("absent");                     // returns null (key not present)
     * cache.getOrNull(null);                         // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be returned (must not be null)
     * @return the value wrapped by the pool entry, or {@code null} if the entry is absent, expired,
     *         or already held a {@code null} value in a caller-supplied pool
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     */
    @MayReturnNull
    @Override
    public V getOrNull(final K key) throws IllegalStateException, IllegalArgumentException {
        final KeyedObjectPool<K, PoolableAdapter<V>> current = openPool();
        N.checkArgNotNull(key, cs.key);

        final PoolableAdapter<V> entry = current.get(key);
        return entry == null ? null : entry.value();
    }

    /**
     * Stores a key-value pair in the cache with custom expiration settings.
     * If the key already exists, its value and expiration settings will be replaced.
     * The entry will be evicted when either the TTL expires (time since creation)
     * or the idle time is exceeded (time since last access via {@link #get(Object)} or {@link #getOrNull(Object)}).
     *
     * <p>A nonpositive {@code liveTime} disables age-based expiration. A nonpositive
     * {@code maxIdleTime} disables idle expiration. Even with both disabled, capacity
     * pressure or a custom pool's memory limit can evict the entry.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * User user = new User("John");
     *
     * // Store with 1 hour TTL and 30 minute idle timeout
     * boolean success = cache.put("user:123", user, 3600000, 1800000);   // returns true
     * if (success) {
     *     System.out.println("Entry cached successfully");   // prints this branch
     * } else {
     *     System.out.println("Entry rejected by the pool");   // possible if the entry expired before admission
     * }
     *
     * // Temporary data with 5 second TTL, no idle timeout
     * User tempUser = new User("Temp");
     * cache.put("temp:data", tempUser, 5000, 0);     // returns true (maxIdleTime <= 0 means "no idle timeout")
     *
     * // Permanent entry (no TTL or idle timeout, evicted only when cache is full)
     * User admin = new User("Admin");
     * cache.put("user:admin", admin, 0, 0);          // returns true (both <= 0 means "no expiration")
     *
     * // A null value is rejected, consistent with the other in-memory caches (CaffeineCache, Ehcache, OffHeapCache).
     * cache.put("nullable", (User) null, 1000, 1000);   // throws IllegalArgumentException (value must not be null)
     *
     * cache.put(null, user, 1000, 1000);             // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * <p><b>&#9888;&#65039; Replacement failure:</b> The underlying pool (including the default
     * {@code GenericKeyedObjectPool}) removes an existing mapping <i>before</i>
     * checking whether its replacement can be stored. If the pool then rejects the new entry
     * (for example a memory limit configured on a custom pool, or the entry expiring by the time the
     * pool re-checks it under its lock), this method returns {@code false} and the previous mapping
     * is no longer present. The default pool never rejects a same-key replacement for capacity,
     * because detaching the previous mapping frees its slot.
     * By contrast, if the new entry is rejected up front because it is already expired at the
     * pool's initial check (only possible with a millisecond-scale {@code liveTime} or
     * {@code maxIdleTime}, both measured from the moment the entry is created), any previous
     * mapping is retained.
     *
     * @param key the cache key with which the specified value is to be associated (must not be null)
     * @param value the cache value to be associated with the specified key (must not be null)
     * @param liveTime the time-to-live in milliseconds from entry creation (0 or negative for no TTL expiration)
     * @param maxIdleTime the maximum idle time in milliseconds since last access (0 or negative for no idle timeout)
     * @return {@code true} if the entry was successfully stored; {@code false} if the underlying pool rejected the entry
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime) throws IllegalStateException, IllegalArgumentException {
        final KeyedObjectPool<K, PoolableAdapter<V>> current = openPool();
        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        // A liveTime/maxIdleTime of 0 or negative means "no expiration" per the Cache contract.
        // The underlying ActivityPrint requires strictly positive values, so translate
        // non-positive values to Long.MAX_VALUE (effectively infinite), matching the semantics
        // used by Poolable.wrap(value).
        final long effectiveLiveTime = liveTime <= 0 ? Long.MAX_VALUE : liveTime;
        final long effectiveMaxIdleTime = maxIdleTime <= 0 ? Long.MAX_VALUE : maxIdleTime;

        return current.put(key, Poolable.wrap(value, effectiveLiveTime, effectiveMaxIdleTime));
    }

    /**
     * Removes the mapping for a key from the cache if it is present.
     * Removing an absent key has no effect. A concurrent write can restore the mapping
     * before a later call to {@link #containsKey(Object)}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("user:123", user);                  // seed an entry; returns true
     *
     * // Remove the entry
     * cache.remove("user:123");                     // entry gone afterwards
     * User removed = cache.getOrNull("user:123");   // returns null
     * cache.containsKey("user:123");                // returns false
     *
     * // Removing again is safe and has no effect
     * cache.remove("user:123");                     // no error, silent no-op
     *
     * cache.remove(null);                           // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose mapping is to be removed from the cache (must not be null)
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     */
    @Override
    public void remove(final K key) throws IllegalStateException, IllegalArgumentException {
        final KeyedObjectPool<K, PoolableAdapter<V>> current = openPool();
        N.checkArgNotNull(key, cs.key);

        current.remove(key);
    }

    /**
     * Checks if the cache contains a mapping for the specified key.
     * This method verifies that the key exists and has not expired. Returns {@code false}
     * if the entry has expired or been evicted. Unlike {@link #get(Object)} and {@link #getOrNull(Object)}, this method
     * peeks at the entry without updating its last-access time, so it does not reset the idle
     * timer or otherwise extend the entry's lifetime.
     *
     * <p><b>&#9888;&#65039; Not a side-effect-free probe:</b> per the {@link KeyedObjectPool#peek(Object)}
     * contract, an entry found to have expired is removed and destroyed by this call before
     * {@code false} is returned. Probing an expired key therefore reclaims it immediately, which can
     * be observed as a drop in {@link #size()} and {@link #keySet()} and an increment in
     * {@link #stats()}{@code .evictionCount()} (without affecting hit/miss counts). This differs from
     * the off-heap caches, whose {@code containsKey} leaves an expired entry for the next maintenance pass.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("user:123", user);                  // seed an entry; returns true
     *
     * cache.containsKey("user:123");                // returns true
     * cache.containsKey("absent");                  // returns false
     *
     * if (cache.containsKey("user:123")) {
     *     System.out.println("User exists in cache");      // prints this branch
     *     User cachedUser = cache.getOrNull("user:123");   // returns the stored user
     * } else {
     *     System.out.println("User not in cache - loading from database");   // not reached here (key present)
     *     User loadedUser = loadFromDatabase("user:123");
     *     cache.put("user:123", loadedUser);   // would re-cache on a miss
     * }
     *
     * cache.containsKey(null);                      // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose presence in the cache is to be tested (must not be null)
     * @return {@code true} if the cache contains a mapping for the specified key and it has not expired; {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     */
    @Override
    public boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException {
        final KeyedObjectPool<K, PoolableAdapter<V>> current = openPool();
        N.checkArgNotNull(key, cs.key);

        return current.peek(key) != null;
    }

    /**
     * Returns a set of all keys currently in the cache.
     * The {@link KeyedObjectPool#keySet()} contract defines the returned set as a snapshot taken at
     * the time of the call: subsequent cache changes are not reflected in it, and changes to the
     * returned set do not propagate back to the cache. This applies both to the default
     * {@code GenericKeyedObjectPool} and to conforming custom pools supplied via
     * {@link #LocalCache(KeyedObjectPool, long, long)}. The set may include keys for expired entries
     * that have not yet been evicted.
     *
     * <p>Use this method to enumerate all cached keys, inspect cache contents,
     * or perform bulk operations. Be aware that accessing values for returned keys
     * may still return {@code null} if entries have expired between obtaining the key set
     * and accessing the values.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("user:1", user1);   // returns true
     * cache.put("user:2", user2);   // returns true
     * cache.put("user:3", user3);   // returns true
     *
     * // Get all keys and iterate
     * Set<String> keys = cache.keySet();
     * keys.size();                                                     // returns 3
     * System.out.println("Cache contains " + keys.size() + " keys");   // prints "Cache contains 3 keys"
     * for (String key : keys) {
     *     User user = cache.getOrNull(key);
     *     if (user != null) {                                                  // Entry may have expired
     *         System.out.println("Key: " + key + ", User: " + user.getName()); // prints one line per live entry
     *     }
     * }
     *
     * // The set is a snapshot: later cache changes are not reflected in it.
     * cache.put("user:4", user4);                   // returns true
     * keys.size();                                  // still returns 3 (snapshot taken earlier)
     *
     * // Filter keys by pattern
     * keys.stream()
     *     .filter(key -> key.startsWith("user:"))   // all 3 keys match
     *     .forEach(key -> System.out.println("User key: " + key));   // prints each "user:" key
     * }</pre>
     *
     * @return a set containing all cache keys (including potentially expired entries that haven't been evicted yet)
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public Set<K> keySet() throws IllegalStateException {
        return openPool().keySet();
    }

    /**
     * Returns the current number of entries in the cache.
     * This count may include expired entries that have not been evicted yet
     * by the background eviction process, so the actual number of accessible
     * (non-expired) entries may be lower. For the maximum capacity of the cache,
     * use {@code stats().capacity()}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("user:1", user1);   // returns true
     * cache.put("user:2", user2);   // returns true
     * cache.put("user:3", user3);   // returns true
     *
     * int count = cache.size();                                     // returns 3
     * System.out.println("Cache contains " + count + " entries");   // prints "Cache contains 3 entries"
     *
     * // Check cache utilization
     * CacheStats stats = cache.stats();
     * stats.capacity();                                                                   // returns 1000
     * double utilization = (double) cache.size() / stats.capacity() * 100;                // 0.3
     * System.out.println("Cache utilization: " + String.format("%.2f%%", utilization));   // prints "Cache utilization: 0.30%"
     * }</pre>
     *
     * @return the number of entries currently in the cache (including potentially expired entries that haven't been evicted yet)
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public int size() throws IllegalStateException {
        return openPool().size();
    }

    /**
     * Removes all entries from the cache immediately.
     * The default pool detaches all entries under one lock. A custom pool supplies
     * its own concurrency guarantees. After this operation completes,
     * {@link #size()} will return 0 (unless concurrent put operations occur during
     * or immediately after the clear). This is useful for cache invalidation scenarios
     * where all cached data needs to be refreshed.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("user:1", user1);   // returns true
     * cache.put("user:2", user2);   // returns true
     * cache.put("user:3", user3);   // returns true
     *
     * cache.size();                                          // returns 3
     * System.out.println("Before clear: " + cache.size());   // prints "Before clear: 3"
     * cache.clear();                                         // removes all cached entries
     * cache.size();                                          // returns 0
     * System.out.println("After clear: " + cache.size());    // prints "After clear: 0"
     *
     * // Common use case: invalidate cache after data update
     * updateDatabase();   // persist changes first (application-supplied helper)
     * cache.clear();      // invalidate all cached users
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public void clear() throws IllegalStateException {
        openPool().clear();
    }

    /**
     * Returns comprehensive statistics about cache performance and usage.
     * The statistics include capacity, current size, operation counts (get/put),
     * hit/miss counts, eviction counts, and memory usage metrics. This is a
     * relatively inexpensive operation that provides a snapshot of cache metrics
     * at the time of the call.
     *
     * <p>These are the pool's counters. A supplied pool can report activity from
     * before this cache was constructed. {@link #clear()} removes entries without
     * resetting the default pool's cumulative counters.
     *
     * <p><b>Statistics provided:</b>
     * <ul>
     * <li><b>capacity</b> - Maximum number of entries the cache can hold</li>
     * <li><b>size</b> - Current number of entries in the cache (may include expired entries)</li>
     * <li><b>putCount</b> - Total number of successful put operations since pool creation
     *     (puts rejected by the pool, e.g. by its capacity or memory limit or because the entry
     *     had already expired, are not counted)</li>
     * <li><b>getCount</b> - Total number of get operations (hits + misses)</li>
     * <li><b>hitCount</b> - Number of successful cache hits (entry found and not expired)</li>
     * <li><b>missCount</b> - Number of cache misses (entry not found or expired)</li>
     * <li><b>evictionCount</b> - Number of entries evicted (due to capacity, TTL, or idle timeout)</li>
     * <li><b>maxMemory</b> - The pool's memory limit, or {@code -1} if none is configured
     *     (always {@code -1} for the default pool)</li>
     * <li><b>dataSize</b> - Sum of the entry sizes measured at admission, or {@code -1} if
     *     the pool does not measure entries (including the default pool). A custom pool can
     *     measure entries without setting a memory limit. Mutating an admitted value does
     *     not refresh its measured size.</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.put("a", user);          // putCount becomes 1
     * cache.getOrNull("a");          // hit; getCount/hitCount each become 1
     * cache.getOrNull("missing");    // miss; getCount becomes 2, missCount becomes 1
     *
     * CacheStats stats = cache.stats();
     * stats.capacity();              // returns 1000
     *
     * // Calculate and display hit rate
     * double hitRate = stats.hitRate();                                            // 0.5
     * System.out.println("Hit rate: " + String.format("%.2f%%", hitRate * 100));   // prints "Hit rate: 50.00%"
     *
     * // Display cache utilization
     * System.out.println("Cache size: " + stats.size() + "/" + stats.capacity());   // prints "Cache size: 1/1000"
     * double utilization = (double) stats.size() / stats.capacity() * 100;          // 0.1
     * System.out.println("Utilization: " + String.format("%.2f%%", utilization));   // prints "Utilization: 0.10%"
     *
     * // Display operation counts
     * System.out.println("Total get operations: " + stats.getCount());   // prints "Total get operations: 2"
     * System.out.println("Total put operations: " + stats.putCount());   // prints "Total put operations: 1"
     * System.out.println("Evictions: " + stats.evictionCount());         // prints "Evictions: 0"
     *
     * // Monitor cache effectiveness
     * if (hitRate < 0.5) {                                                                       // false here (hitRate == 0.5)
     *     System.out.println("Warning: Low hit rate - consider increasing cache size or TTL");   // not reached here
     * }
     *
     * // Note: calling stats() after close() throws IllegalStateException.
     * }</pre>
     *
     * @return a snapshot of current cache statistics including capacity, size, hit/miss counts, and eviction metrics
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if the underlying pool cannot construct a valid statistics snapshot,
     *         for example because an operation counter overflowed or its memory accounting is inconsistent
     * @see CacheStats
     * @see PoolStats
     */
    public CacheStats stats() throws IllegalStateException, IllegalArgumentException {
        final PoolStats poolStats = openPool().stats();

        // Defensive only: PoolStats (a final record) already rejects maxMemory/dataSize below -1, and
        // a dataSize of -1 together with a memory limit, so a real pool throws inside pool.stats()
        // rather than returning a drifted snapshot. Anything below -1 that still arrives is mapped
        // onto CacheStats' "not tracked" sentinel instead of failing CacheStats' own validation.
        return new CacheStats(poolStats.capacity(), poolStats.size(), poolStats.putCount(), poolStats.getCount(), poolStats.hitCount(), poolStats.missCount(),
                poolStats.evictionCount(), Math.max(-1L, poolStats.maxMemory()), Math.max(-1L, poolStats.dataSize()));
    }

    /**
     * Closes the underlying object pool. The default pool cancels its eviction task,
     * removes its shutdown hook, and clears all entries. Subsequent data operations
     * ({@code get}/{@code getOrNull}/{@code put}/{@code remove}/{@code containsKey}/{@code keySet}/{@code size}/{@code clear}/{@code stats})
     * throw {@link IllegalStateException} from this cache's own state check (before argument validation
     * or pool delegation).
     *
     * <p>The cache releases its reference to the pool on successful close or when the
     * pool confirms it has closed despite a cleanup failure. A subsequent close skips
     * a detached pool. If shutdown fails and the pool stays open or its state cannot
     * be determined, a later call can retry shutdown. A failure checking the state is
     * suppressed on the original shutdown failure. The caller retains its interrupt
     * status even if shutdown or the state check consumes a pending interrupt.
     * Local caches are commonly application-scoped. Call this method
     * only when deliberately decommissioning one before process termination and no component
     * will use it again. It is not per-operation or per-request cleanup. A pool created by
     * {@code PoolFactory}, including the default one, also registers a JVM shutdown hook that closes
     * it during JVM shutdown, so code running in another shutdown hook may find this cache already closed.
     *
     * <p><b>&#9888;&#65039; Discarding without closing:</b> that shutdown hook (and, when
     * {@code evictDelay > 0}, the pool's scheduled eviction task) keeps the pool strongly reachable,
     * so dropping the cache can leave its pool reachable until JVM exit. Entries remain until
     * evicted, potentially until shutdown if periodic eviction is disabled.
     * Close every cache instance created dynamically (for example one per tenant or per
     * reconfiguration) when it is retired.
     *
     * <p>One caller performs shutdown. Concurrent or recursive calls return immediately while
     * that attempt is in progress, even if it later fails. New entry operations and calls to
     * {@link #setProperty(String, Object)} and {@link #removeProperty(String)} are rejected during
     * shutdown. If the pool stays open after a failed attempt, they become available again.
     * Stop submitting work before closing the cache.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> applicationCache = new LocalCache<>(1000, 60000);
     * applicationCache.put("user:123", user);                  // returns true
     * User cached = applicationCache.getOrNull("user:123");    // returns the stored user
     *
     * // Deliberately retire the application cache early, after all users have stopped.
     * applicationCache.close();       // also stops and closes the owned pool
     * applicationCache.isClosed();    // returns true
     *
     * // After close, query methods such as size()/keySet()/stats() throw IllegalStateException.
     * applicationCache.size();        // throws IllegalStateException (cache is closed)
     *
     * applicationCache.close();       // idempotent no-op after the first call
     * }</pre>
     *
     * @throws RuntimeException if the pool fails during shutdown
     */
    @Override
    public void close() {
        // A caller can hold the public cache monitor while waiting for a worker to
        // close it. Claim this attempt without taking that monitor or blocking a peer.
        if (!CLOSING.compareAndSet(this, false, true)) {
            return;
        }

        final KeyedObjectPool<K, PoolableAdapter<V>> current = pool;
        try {
            if (current == null) {
                return;
            }
            // Pool.close() is idempotent. A failing state probe must not prevent the
            // owner from releasing the pool, so only ask for its state after a failure.
            CacheCleanup.run(current::close);
            pool = null;
        } catch (final Throwable failure) {
            // A pool can commit closure before a cleanup callback fails. Detach it
            // in that case, but keep a still-open pool reachable for a retry.
            CacheCleanup.collect(failure, () -> {
                if (current.isClosed()) {
                    pool = null;
                }
            });
            throw failure;
        } finally {
            closing = false;
        }
    }

    /**
     * Checks whether the cache or its pool has been closed. This includes closure by
     * the pool's JVM shutdown hook or by code that supplied a custom pool.
     * A concurrent close can make a {@code false} result stale before the next operation.
     * Once closed, the cache cannot be reopened.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * LocalCache<String, User> cache = new LocalCache<>(1000, 60000);
     * cache.isClosed();              // returns false (freshly created)
     *
     * // Use the cache while open
     * cache.put("user:123", user);   // returns true
     *
     * // Verify state after deliberate early decommissioning
     * cache.close();                 // explicitly retires the application cache (idempotent)
     * cache.isClosed();              // returns true
     * }</pre>
     *
     * @return {@code true} if this cache or its underlying pool is closed
     */
    @Override
    public boolean isClosed() {
        final KeyedObjectPool<K, PoolableAdapter<V>> current = pool;
        return current == null || current.isClosed();
    }

    @Override
    boolean isClosingOrClosed() {
        // A failed pool shutdown can be retried. Block property writes during the attempt
        // without reporting a permanent transition through isClosed() until it commits.
        return closing || isClosed();
    }

    /**
     * Capture the delegate once so a concurrent close cannot null it between validation and use.
     *
     * @throws IllegalStateException if the cache has been closed
     */
    private KeyedObjectPool<K, PoolableAdapter<V>> openPool() throws IllegalStateException {
        // If shutdown is already running, don't capture a pool it is about to detach.
        if (closing) {
            throw new IllegalStateException("This cache has been closed");
        }
        final KeyedObjectPool<K, PoolableAdapter<V>> current = pool;
        // Recheck before calling even isClosed() on a custom pool. That call could
        // otherwise block behind a close callback that started during the lookup.
        if (current == null || closing || current.isClosed()) {
            throw new IllegalStateException("This cache has been closed");
        }
        return current;
    }
}
