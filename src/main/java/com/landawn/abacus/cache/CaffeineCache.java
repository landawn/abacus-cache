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
 * Adapts a preconfigured Caffeine cache to the Abacus {@link com.landawn.abacus.cache.Cache Cache}
 * interface. Reads use {@code getIfPresent}, so a missing key never invokes a loader.
 * Closing this wrapper invalidates all entries in the supplied cache, including entries
 * written by other users of the same instance.
 *
 * <p>Configure expiration on the Caffeine builder. Its policy, including a custom
 * {@code Expiry}, determines each entry's lifetime. The wrapper ignores the
 * {@code liveTime} and {@code maxIdleTime} arguments to {@link #put(Object, Object, long, long)}.
 *
 * <p>Enable {@code recordStats()} on the builder to populate the hit, miss and eviction
 * counters in {@link #stats()} and {@link #caffeineStats()}.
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
     * each completed lookup counts as a hit or a miss. On the {@code synchronous()} view of
     * an asynchronous cache, an unfinished value counts as a miss and the lookup returns
     * {@code null} immediately.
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
     * @return the available value, or {@code null} if absent, expired, evicted, or still loading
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
     * <p>This wrapper ignores {@code liveTime} and {@code maxIdleTime}. The supplied cache's
     * expiry policy, including any variable expiry callback, governs the new entry.
     *
     * <p>If this method observes a concurrent {@link #close()} after writing, it tries to remove
     * the late write and throws {@link IllegalStateException}. A delegate that throws during
     * the write may already have published the mapping. The wrapper also attempts cleanup in
     * that case and rethrows the delegate's original failure. A failed cleanup may leave the
     * entry visible in the supplied cache. The original failure carries any cleanup failure
     * as a suppressed exception.
     *
     * <p>Cleanup checks the mapped value's identity without recording a read or extending its
     * lifetime. It skips a different instance, even one that compares equal. A rewrite of the
     * same instance or an equal replacement between the check and conditional removal cannot
     * be distinguished from this write.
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
     * @throws IllegalStateException if the wrapper observes closure before the write or after
     *         the delegate returns normally. A delegate failure takes precedence over concurrent closure
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}, or the configured weigher returns a negative weight
     * @throws RuntimeException if the configured ticker, weigher, or variable-expiration callback fails while storing the entry
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        try {
            cacheImpl.put(key, value);
        } catch (final Throwable failure) {
            // A delegate can publish the mapping and then fail during post-write processing.
            if (isClosed.get()) {
                discardLateWrite(key, value, failure);
            }
            throw failure;
        }

        // close() may have invalidated everything between the initial check and this write.
        if (isClosed.get()) {
            final IllegalStateException closedException = new IllegalStateException("This cache has been closed");
            discardLateWrite(key, value, closedException);
            throw closedException;
        }

        putCount.increment();

        return true;
    }

    private void discardLateWrite(final K key, final V value, final Throwable failure) {
        // A quiet identity check preserves a newer value's expiration and load statistics.
        // The conditional remove still cannot distinguish an equal replacement after the probe.
        try {
            if (cacheImpl.policy().getIfPresentQuietly(key) == value) {
                cacheImpl.asMap().remove(key, value);
            }
        } catch (final Throwable cleanupFailure) {
            // Preserve the first failure even if the delegate rethrows the same instance.
            if (cleanupFailure != failure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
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
     * Checks the supplied cache's {@code asMap()} view without recording a read, updating
     * hit/miss statistics, or extending idle time. An expired entry reports {@code false}.
     * The probe can trigger maintenance on the configured executor, including on the caller's
     * thread with {@code Runnable::run}.
     *
     * <p>When wrapping an asynchronous Caffeine cache's {@code synchronous()} view, both
     * this probe and {@link #getOrNull(Object)} treat an unfinished value as absent, even
     * though the pending mapping can contribute to {@link #size()}.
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
     * been removed by Caffeine's housekeeping. A synchronous view of an asynchronous cache can
     * also count pending values. Concurrent updates can change the count immediately after it is observed.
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
     * The wrapper keeps a reference to the delegate so statistics remain live. Retaining a
     * closed wrapper also retains the delegate, its callbacks and any entries added later.
     * Keep a {@link CacheStats} snapshot instead if only historical measurements are needed.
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
     * This is a snapshot. A concurrent {@link #close()} can invalidate the cache immediately
     * after this method returns {@code false}.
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
     * <p>After {@link #close()}, the delegate counters and estimated size still reflect
     * direct use of the delegate. The wrapper's put count excludes those writes.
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
