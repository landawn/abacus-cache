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

import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

import com.github.benmanes.caffeine.cache.Cache;
import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.annotation.UnsupportedOperation;
import com.landawn.abacus.util.N;

/**
 * A wrapper implementation that adapts a Caffeine cache to the Abacus
 * {@link com.landawn.abacus.cache.Cache Cache} interface.
 * Caffeine is a high-performance, near-optimal caching library for Java 11 and later.
 * This class bridges Caffeine's API and the standardized {@code Cache} interface,
 * allowing Caffeine to be used seamlessly within the Abacus caching framework.
 *
 * <p>
 * <b>&#9888;&#65039; Per-entry expiration is ignored:</b> This wrapper does not use Caffeine's per-entry expiration API
 * ({@code Policy.expireVariably()}, available when the cache is built with
 * {@code expireAfter(Expiry)}). The {@code liveTime} and {@code maxIdleTime} parameters
 * in the {@link #put(Object, Object, long, long)} method are therefore ignored.
 * Configure expiration settings when building the Caffeine cache instance instead.
 *
 * <p>
 * Caffeine features available through the wrapped instance (statistics are surfaced directly by
 * {@link #stats()} and {@link #caffeineStats()}; the remaining capabilities are configured on the
 * {@code Caffeine} builder that created the instance you pass in):
 * <ul>
 * <li>Automatic eviction based on size, weight, time, or references</li>
 * <li>Concurrent performance close to ConcurrentHashMap</li>
 * <li>Statistics collection when the instance is built with {@code recordStats()}</li>
 * <li>Window TinyLFU eviction policy for near-optimal hit rate</li>
 * </ul>
 *
 * <p><b>Application-wide usage example:</b>
 * <pre>{@code
 * import com.github.benmanes.caffeine.cache.Cache;
 * import com.github.benmanes.caffeine.cache.Caffeine;
 * import java.util.concurrent.TimeUnit;
 *
 * Cache<String, User> caffeine = Caffeine.newBuilder()
 *     .maximumSize(10000)
 *     .expireAfterWrite(10, TimeUnit.MINUTES)
 *     .recordStats()
 *     .build();
 *
 * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeine);
 * cache.put("user:123", user, 0, 0);
 *
 * // Framework statistics (consistent type with LocalCache.stats())
 * CacheStats stats = cache.stats();
 * System.out.println("Hit rate: " + stats.hitRate());
 *
 * // Caffeine-native statistics (load counts, average load penalty, ...)
 * var nativeStats = cache.caffeineStats();
 * }</pre>
 *
 * @param <K> the type of keys used to identify cache entries
 * @param <V> the type of values stored in the cache
 * @see AbstractCache
 * @see CacheStats
 * @see com.github.benmanes.caffeine.cache.Cache
 * @see com.github.benmanes.caffeine.cache.Caffeine
 */
public class CaffeineCache<K, V> extends AbstractCache<K, V> {

    /** The underlying Caffeine cache instance that this wrapper delegates supported operations to. */
    private final Cache<K, V> cacheImpl;

    /**
     * Counts successful put operations. Caffeine's own statistics do not track puts, so this wrapper
     * maintains the count itself to populate {@link #stats()}'s {@code putCount}.
     */
    private final LongAdder putCount = new LongAdder();

    /** Flag indicating whether this cache wrapper has been closed via {@link #close()}. */
    private final AtomicBoolean isClosed = new AtomicBoolean();

    /**
     * Creates a new CaffeineCache wrapper instance.
     * The underlying Caffeine cache should be pre-configured with desired
     * eviction policies, maximum size, and expiration settings.
     *
     * <p><b>&#9888;&#65039; Shared-instance impact:</b> Deliberately decommissioning this wrapper through
     * {@link #close()} invalidates every entry in the supplied Caffeine cache. Do not share that
     * instance with components that expect its entries to survive this wrapper's lifetime.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * import com.github.benmanes.caffeine.cache.Cache;
     * import com.github.benmanes.caffeine.cache.Caffeine;
     * import java.util.concurrent.TimeUnit;
     *
     * Cache<String, User> caffeine = Caffeine.newBuilder()
     *     .maximumSize(1000)
     *     .expireAfterWrite(10, TimeUnit.MINUTES)
     *     .build();                                                        // build the pre-configured Caffeine instance
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeine);   // wrap it (cache.isClosed() == false)
     *
     * new CaffeineCache<String, User>((Cache<String, User>) null);   // throws IllegalArgumentException (null cache)
     * }</pre>
     *
     * @param cache the underlying Caffeine cache instance to wrap (must not be {@code null})
     * @throws IllegalArgumentException if {@code cache} is {@code null}
     */
    public CaffeineCache(final Cache<K, V> cache) throws IllegalArgumentException {
        cacheImpl = N.checkArgNotNull(cache, cs.cache);
    }

    /**
     * Retrieves a value from the cache by its key.
     * Delegates to Caffeine's {@code getIfPresent}, which never loads an absent entry. On a
     * {@code LoadingCache} built with {@code refreshAfterWrite}, however, a hit on an entry that is
     * due for refresh may still trigger Caffeine's asynchronous reload of that entry.
     * Unlike {@link #containsKey(Object)}, this is a recorded read: a hit refreshes the entry's
     * access time (extending an {@code expireAfterAccess} deadline, or applying a variable
     * {@code expireAfterRead}) and informs size-based eviction, and with {@code recordStats()}
     * every call counts as a hit or a miss.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently
     * from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:123", user, 0, 0);                 // seed one entry
     * User retrieved = cache.getOrNull("user:123");      // returns the stored user (hit)
     * if (retrieved != null) {
     *     System.out.println("Found user: " + retrieved.getName());   // prints "Found user: ..."
     * } else {
     *     System.out.println("Cache miss - entry not found or evicted");   // not reached in this scenario (hit)
     * }
     *
     * User absent = cache.getOrNull("user:999");         // returns null (miss; getIfPresent does not load)
     * cache.getOrNull((String) null);                    // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be returned (must not be {@code null})
     * @return the value associated with the specified key, or {@code null} if not found, expired, or evicted
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws RuntimeException if the configured ticker or variable-expiration callback fails while reading the entry
     */
    @MayReturnNull
    @Override
    public V getOrNull(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);

        return cacheImpl.getIfPresent(key);
    }

    /**
     * Stores a key-value pair in the cache.
     * If the key already exists, its value will be replaced atomically.
     *
     * <p><b>&#9888;&#65039; Per-entry expiration is ignored:</b> This wrapper does not use Caffeine's per-entry expiration API
     * ({@code Policy.expireVariably()}), so the {@code liveTime} and {@code maxIdleTime}
     * parameters are ignored by this implementation. All entries use the cache-wide
     * expiration settings configured when building the Caffeine instance.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently
     * from multiple threads. The underlying Caffeine cache handles synchronization. If this
     * operation races with {@link #close()}, it removes its own late write when that mapping is
     * still current and then throws {@link IllegalStateException}. If that cleanup itself fails (for
     * example, a custom {@code Ticker} or delegate throws while probing or removing),
     * the late write can remain visible through the caller-owned Caffeine cache, and the cleanup
     * failure is attached to the {@code IllegalStateException} as suppressed. A newer mapping with a different
     * value instance written directly through the caller-owned Caffeine cache is left completely
     * untouched - the closed-state cleanup probes it quietly, without recording statistics or
     * refreshing its expiration metadata. As with any value-based conditional removal, an ABA
     * rewrite of the same instance (or an equals-equal instance written between the probe and the
     * removal) is indistinguishable.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Configure expiration at cache creation time
     * Cache<String, User> caffeine = Caffeine.newBuilder()
     *     .expireAfterWrite(10, TimeUnit.MINUTES)
     *     .build();                                            // expiry lives on the builder, not per-entry
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeine);
     *
     * // liveTime and maxIdleTime parameters are ignored
     * boolean stored = cache.put("user:123", user, 0, 0);     // returns true
     * cache.put("user:456", anotherUser, 3600000, 1800000);   // returns true; time params still ignored
     * cache.put("user:123", updatedUser, 0, 0);               // returns true; replaces existing value atomically
     *
     * // null key or null value are both rejected
     * cache.put((String) null, user, 0, 0);                   // throws IllegalArgumentException (null key)
     * cache.put("user:789", (User) null, 0, 0);               // throws IllegalArgumentException (null value)
     *
     * // All entries expire based on the cache-level configuration (10 minutes)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated (must not be {@code null})
     * @param value the cache value to be associated with the specified key (must not be {@code null}; this wrapper rejects {@code null} values with {@code IllegalArgumentException})
     * @param liveTime the time-to-live in milliseconds (ignored; configure expiration via the Caffeine builder)
     * @param maxIdleTime the maximum idle time in milliseconds (ignored; configure expiration via the Caffeine builder)
     * @return {@code true} whenever the call returns normally. This reports that Caffeine accepted the
     *         write, not that the entry is retained: a size- or weight-bounded cache may evict it at once
     *         (for example, with {@code maximumSize(0)} or an entry heavier than {@code maximumWeight})
     * @throws IllegalStateException if the cache has been closed, including when {@link #close()} runs concurrently
     *         with this put (a late write that is still current is removed before the exception is thrown;
     *         if that removal fails, the write may remain and the failure is attached as suppressed)
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}, or the configured weigher returns a negative weight
     * @throws RuntimeException if the configured ticker, weigher, or variable-expiration callback fails while storing the entry
     */
    @SuppressWarnings("unused")
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        // Expiration is configured on the wrapped Caffeine cache; its Cache API has no
        // per-write TTL/max-idle parameters to which these arguments could be delegated.
        cacheImpl.put(key, value);

        // close() marks the wrapper closed before invalidating the cache. A put can pass the
        // initial check, pause, and then write after that invalidation. Recheck the atomic flag
        // and remove such a late write so a closed wrapper cannot retain an entry. Remove only the
        // exact value instance written by this call: because callers can also retain and use the
        // supplied Caffeine cache directly, an unconditional invalidate(key) could erase a newer
        // direct write of a different instance that won the race after this put completed. A
        // same-instance ABA rewrite cannot be distinguished without controlling all delegate
        // writers. This keeps the normal path lock-free; only a put that observes closure needs
        // conditional removal.
        //
        // The probe must be Policy.getIfPresentQuietly (documented side-effect-free), not
        // asMap().computeIfPresent with an identity check: Caffeine processes a computeIfPresent
        // that returns the same instance as an update - resetting the entry's access/write times
        // (extending expireAfterAccess/expireAfterWrite) and, with recordStats(), logging a
        // synthetic loadSuccess/loadFailure - so a closed wrapper would measurably mutate a newer
        // mapping it explicitly disclaims ownership of. An equals-equal different instance written
        // between the probe and the conditional remove is indistinguishable, same as the ABA case.
        if (isClosed.get()) {
            final IllegalStateException closedException = new IllegalStateException("This cache has been closed");

            // A custom Ticker or delegate can throw while probing or removing the late write;
            // attach that failure as suppressed rather than masking the closed state.
            try {
                if (cacheImpl.policy().getIfPresentQuietly(key) == value) {
                    cacheImpl.asMap().remove(key, value);
                }
            } catch (final RuntimeException e) {
                closedException.addSuppressed(e);
            }

            throw closedException;
        }

        putCount.increment();

        return true;
    }

    /**
     * Removes the mapping for a key from the cache if it is present.
     * This triggers immediate removal from the cache rather than just marking
     * the entry for eviction. If the key is not found, the operation completes
     * silently without throwing an exception.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently
     * from multiple threads. An operation that passes its open-state check before a concurrent
     * {@link #close()} may finish afterward and remove a mapping from the caller-owned delegate.
     * Stop all wrapper users before reusing the delegate after this wrapper's lifetime.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:123", user, 0, 0);              // seed one entry
     * cache.remove("user:123");                       // invalidates the mapping
     * User retrieved = cache.getOrNull("user:123");   // returns null (entry gone)
     *
     * // Removing non-existent key is safe
     * cache.remove("user:999");                       // no error, silent no-op
     * cache.remove((String) null);                    // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose mapping is to be removed from the cache (must not be {@code null})
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws RuntimeException if the configured ticker fails while invalidating the entry
     */
    @Override
    public void remove(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);

        cacheImpl.invalidate(key);
    }

    /**
     * Checks if the cache contains a mapping for the specified key.
     * This method inspects the underlying {@code asMap()} view, which does <i>not</i>
     * record a read access or update Caffeine's frequency sketch, so it does not
     * influence access-based eviction or pollute hit/miss statistics.
     *
     * <p>Note that {@code asMap().containsKey()} evaluates expiration against the cache's
     * ticker (a logically expired entry reports {@code false}), but it does not record an
     * access or update statistics. When it finds a logically expired or reference-collected
     * entry, Caffeine schedules its maintenance task on the cache's configured executor (which
     * runs on the calling thread for a same-thread executor such as {@code Runnable::run}).
     * As with any concurrent map query, a concurrent update may change the result immediately.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently
     * from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:123", user, 0, 0);              // seed one entry
     * if (cache.containsKey("user:123")) {            // returns true (mapping present)
     *     System.out.println("User exists in cache"); // this branch runs
     * } else {
     *     System.out.println("User not in cache or has expired");   // not reached in this scenario (present)
     * }
     *
     * boolean absent = cache.containsKey("user:999"); // returns false (no mapping)
     * cache.containsKey((String) null);               // throws IllegalArgumentException (null key)
     * }</pre>
     *
     * @param key the cache key whose presence in the cache is to be tested (must not be {@code null})
     * @return {@code true} if the underlying {@code asMap()} view holds a live (non-expired)
     *         mapping for the key; {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} is {@code null}
     * @throws RuntimeException if the configured ticker fails while checking the entry's expiration
     */
    @Override
    public boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);

        return cacheImpl.asMap().containsKey(key);
    }

    /**
     * Unsupported by this implementation; always throws {@link UnsupportedOperationException}.
     * Caffeine does expose key iteration via {@code asMap().keySet()}, but this wrapper
     * deliberately does not surface it. If key iteration is required, use the underlying
     * Caffeine instance directly or a different cache implementation (e.g., {@link LocalCache}).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * try {
     *     Set<String> keys = cache.keySet();   // throws UnsupportedOperationException (always, even when open)
     * } catch (UnsupportedOperationException e) {
     *     System.out.println("Key iteration is not supported in CaffeineCache");   // this branch runs
     *     // Use a different cache implementation if key iteration is required
     * }
     * }</pre>
     *
     * @return this method never returns normally; it always throws
     * @throws UnsupportedOperationException always, because this wrapper does not support key enumeration
     */
    @UnsupportedOperation
    @Override
    public Set<K> keySet() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("keySet() is not supported by CaffeineCache");
    }

    /**
     * Returns the estimated number of entries in the cache.
     * This is an approximation and may include entries that have expired but have not yet
     * been removed by Caffeine's housekeeping. Concurrent updates can also change the count
     * immediately after it is observed.
     * The underlying {@code long} estimate is clamped to {@code [0, Integer.MAX_VALUE]}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently
     * from multiple threads without blocking.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * int empty = cache.size();                                                 // returns 0 (no entries yet)
     * cache.put("user:123", user1, 0, 0);                                       // seed first entry
     * cache.put("user:456", user2, 0, 0);                                       // seed second entry
     * int count = cache.size();                                                 // returns approximately 2 (estimate, never negative)
     * System.out.println("Cache contains approximately " + count + " entries"); // prints "...approximately 2..."
     * }</pre>
     *
     * @return the estimated number of cache entries
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public int size() throws IllegalStateException {
        assertNotClosed();

        return Math.clamp(cacheImpl.estimatedSize(), 0, Integer.MAX_VALUE);
    }

    /**
     * Removes all entries from the cache.
     * Invalidates every cached key-value pair. The actual reclamation of memory
     * may be performed asynchronously by Caffeine's cleanup process, but all entries
     * are logically invalidated by the time this method returns.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. Concurrent put operations may add new
     * entries while the clear is in progress. An operation that passes its open-state check before
     * a concurrent {@link #close()} may finish afterward and invalidate caller-owned delegate
     * entries. Stop all wrapper users before reusing the delegate after this wrapper's lifetime.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:123", user1, 0, 0);                   // seed first entry
     * cache.put("user:456", user2, 0, 0);                   // seed second entry
     * System.out.println("Before clear: " + cache.size());  // prints approximately 2
     * cache.clear();                                        // removes all cached entries
     * System.out.println("After clear: " + cache.size());   // prints approximately 0
     * User gone = cache.getOrNull("user:123");              // returns null (all entries invalidated)
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed
     * @throws RuntimeException if the configured ticker fails while invalidating entries
     */
    @Override
    public void clear() throws IllegalStateException, RuntimeException {
        assertNotClosed();

        cacheImpl.invalidateAll();
    }

    /**
     * Closes this cache wrapper and invalidates entries currently present in the supplied Caffeine
     * cache.
     * After closing, newly started operations that read or mutate entries throw {@link IllegalStateException};
     * {@link #stats()}, {@link #caffeineStats()}, and {@link #isClosed()} remain available,
     * while {@link #keySet()} remains unsupported.
     * This method invalidates all entries and marks the wrapper as closed. It neither closes nor
     * relinquishes the underlying Caffeine cache (Caffeine caches do not implement
     * {@link AutoCloseable}); callers that supplied the delegate may continue using it directly.
     *
     * <p><b>&#9888;&#65039; Shared-instance impact:</b> Invalidation affects every user of the supplied
     * Caffeine cache, not only this wrapper. Entries written directly to the delegate after that
     * invalidation are outside the closed wrapper's ownership and may remain present. An in-flight
     * {@code put}, {@code remove}, or {@code clear} may still affect them; stop all wrapper users before
     * reusing the delegate.
     * Application-wide wrappers normally remain active for the application lifetime; use this
     * method only for deliberate early decommissioning after all wrapper users have stopped.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and idempotent. Calling it again has no
     * additional effect and does not throw. One call atomically marks the wrapper closed and then
     * invalidates the delegate. A repeated call returns immediately, even if that first
     * invalidation is still running. Closing is not a quiescence barrier: an operation that passed
     * its open-state check before close may finish afterward. No wrapper lock is held while
     * invoking the delegate, so synchronous removal listeners can reenter this wrapper without
     * introducing a lock-order cycle with Caffeine's internal maintenance locks.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> applicationCache = new CaffeineCache<>(caffeineInstance);
     * applicationCache.put("user:123", user, 0, 0);             // seed one entry
     * User retrieved = applicationCache.getOrNull("user:123");  // returns the stored user
     *
     * // Deliberately retire the application wrapper early, after all users have stopped.
     * applicationCache.close();       // marks the wrapper closed and invalidates delegate entries
     * applicationCache.close();       // idempotent no-op
     *
     * // After closing, operations throw IllegalStateException
     * try {
     *     applicationCache.getOrNull("user:123");   // throws IllegalStateException
     * } catch (IllegalStateException e) {
     *     System.out.println("Cache is closed");   // this branch runs
     * }
     * }</pre>
     *
     * @throws RuntimeException if the configured ticker fails while invalidating entries; the wrapper remains closed
     */
    @Override
    public void close() throws RuntimeException {
        if (!isClosed.compareAndSet(false, true)) {
            return;
        }

        // Publish closure before invalidating so new calls fail and a concurrent put can clean up
        // its own late write. Never hold a wrapper lock across delegate calls: a same-thread
        // removal listener can run under Caffeine's eviction lock and reenter close/remove/clear,
        // including after a direct write through the caller-retained delegate. A wrapper lock
        // would invert that order against another thread invalidating entries and deadlock.
        cacheImpl.invalidateAll();
    }

    /**
     * Returns whether this cache has been closed.
     * Use this method to check cache state before performing operations; otherwise,
     * most operations will throw {@link IllegalStateException} once the cache is closed.
     * Returns {@code true} if {@link #close()} has been called on this cache.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     * The atomic flag ensures visibility across threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * if (!cache.isClosed()) {                 // evaluates to true on a fresh cache, so this branch runs
     *     cache.put("user:123", user, 0, 0);   // seed one entry
     * } else {
     *     System.out.println("Cache is closed, cannot perform operation");   // not reached on a fresh cache
     * }
     *
     * cache.close();                       // deliberately retire the application wrapper early
     * boolean closed = cache.isClosed();   // returns true
     * }</pre>
     *
     * @return {@code true} if {@link #close()} has been called; {@code false} if the cache is still operational
     */
    @Override
    public boolean isClosed() {
        return isClosed.get();
    }

    /**
     * Returns a snapshot of this cache's statistics in the framework's {@link CacheStats} form.
     * This standardized form is consistent with {@link LocalCache#stats()} and the rest of the cache family.
     *
     * <p>Hit/miss/eviction counts come from Caffeine and are only meaningful if the underlying cache
     * was built with {@code recordStats()} (otherwise they are zero). {@code putCount} is tracked by
     * this wrapper. Because the Caffeine counters (and {@code size}) belong to the supplied cache, they
     * also reflect activity performed directly on it or through other wrappers, whereas
     * {@code putCount} counts only successful puts made through this wrapper.
     * {@code capacity} is the Caffeine eviction maximum when an eviction bound is configured
     * — the maximum entry count for a size-bounded cache, or the maximum total weight for a weight-bounded
     * cache (a weight, not an entry count) — clamped to {@link Integer#MAX_VALUE} when the configured
     * maximum exceeds it (possible for either bound, because Caffeine accepts {@code long} maximums).
     * It is {@code 0} when the cache is unbounded, or when it is explicitly bounded at zero
     * ({@code maximumSize(0)} or {@code maximumWeight(0)}). {@code maxMemory}
     * and {@code dataSize} are reported as {@code -1} ("not tracked") because Caffeine does not expose
     * byte-level usage.
     * For the full set of Caffeine-native metrics (load counts, average load penalty, etc.), use
     * {@link #caffeineStats()}.
     *
     * <p>This method does not check whether the cache has been closed.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and returns a point-in-time snapshot;
     * the individual counters are sampled non-atomically and may be transiently inconsistent
     * with each other under concurrent activity.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeine);   // caffeine built with recordStats()
     * cache.put("user:123", user, 0, 0);                                   // seed one entry
     * cache.getOrNull("user:123");                                         // hit
     * cache.getOrNull("user:999");                                         // miss
     *
     * CacheStats stats = cache.stats();
     * System.out.println("Hit rate: " + stats.hitRate());     // [0.0, 1.0]
     * System.out.println("Hits: " + stats.hitCount());        // >= 1 here
     * System.out.println("Puts: " + stats.putCount());        // >= 1 here
     * }</pre>
     *
     * @return a framework {@link CacheStats} snapshot at the time of invocation; never {@code null}
     * @see #caffeineStats()
     * @see LocalCache#stats()
     */
    public CacheStats stats() {
        final com.github.benmanes.caffeine.cache.stats.CacheStats caffeineStats = cacheImpl.stats();

        final var eviction = cacheImpl.policy().eviction();
        final int capacity = eviction.isPresent() ? Math.clamp(eviction.get().getMaximum(), 0, Integer.MAX_VALUE) : 0;
        final int size = Math.clamp(cacheImpl.estimatedSize(), 0, Integer.MAX_VALUE);
        final long puts = putCount.sum();
        final long safePutCount = puts >= 0L ? puts : Long.MAX_VALUE;

        return new CacheStats(capacity, size, safePutCount, caffeineStats.requestCount(), caffeineStats.hitCount(), caffeineStats.missCount(),
                caffeineStats.evictionCount(), -1L, -1L);
    }

    /**
     * Returns the underlying Caffeine-native statistics object, exposing metrics that the framework
     * {@link CacheStats} does not carry (load count, load success/failure, average load penalty, etc.).
     * Statistics are only meaningful if the underlying cache was built with {@code recordStats()};
     * otherwise all counters are zero. This method does not check whether the cache has been closed.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and returns a point-in-time snapshot;
     * Caffeine documents that the counters are read non-atomically and may be transiently
     * inconsistent with each other under concurrent activity.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * com.github.benmanes.caffeine.cache.stats.CacheStats nativeStats = cache.caffeineStats();
     * System.out.println("Average load penalty: " + nativeStats.averageLoadPenalty() + " ns");
     * System.out.println("Load success count: " + nativeStats.loadSuccessCount());
     * }</pre>
     *
     * @return a snapshot of the Caffeine-native statistics (all zeros if recordStats() was not enabled)
     * @see #stats()
     * @see com.github.benmanes.caffeine.cache.Cache#stats()
     */
    public com.github.benmanes.caffeine.cache.stats.CacheStats caffeineStats() {
        return cacheImpl.stats();
    }

    /**
     * Asserts that this cache has not been closed.
     * This utility method is invoked by cache operations that need to verify the cache
     * is still operational; it provides a consistent way to enforce the closed-state
     * contract across cache methods. It reads the atomic {@code isClosed} flag to
     * ensure visibility across threads.
     *
     * <p>Note: {@link #keySet()} does not call this method because it always throws
     * {@link UnsupportedOperationException} regardless of whether the cache is open.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe due to the atomic {@code isClosed} flag.
     *
     * @throws IllegalStateException if the cache has been closed via {@link #close()}
     */
    protected void assertNotClosed() throws IllegalStateException {
        if (isClosed.get()) {
            throw new IllegalStateException("This cache has been closed");
        }
    }
}
