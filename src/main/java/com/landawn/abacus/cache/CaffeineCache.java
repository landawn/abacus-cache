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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;

import com.github.benmanes.caffeine.cache.Cache;
import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.annotation.UnsupportedOperation;
import com.landawn.abacus.util.N;

/**
 * Adapts a preconfigured Caffeine cache to the Abacus {@link com.landawn.abacus.cache.Cache Cache}
 * interface. Reads use {@code getIfPresent}, so a missing key never invokes a loader.
 *
 * <p>By default, {@link #close()} detaches this wrapper from the supplied Caffeine cache and leaves
 * its entries intact, matching {@link Ehcache}. Use {@link #CaffeineCache(Cache, boolean)} with
 * {@code invalidateOnClose = true} when this wrapper exclusively owns the delegate and should
 * invalidate all entries on closure.
 *
 * <p>Configure expiration on the Caffeine builder. Its policy, including a custom
 * {@code Expiry}, determines each entry's lifetime. The wrapper ignores the
 * {@code liveTime} and {@code maxIdleTime} arguments to {@link #put(Object, Object, long, long)}.
 *
 * <p>Enable {@code recordStats()} on the builder to populate the hit, miss and eviction
 * counters in {@link #stats()} and {@link #caffeineStats()}.
 *
 * <p>The adapter also exposes {@link #putIfAbsent(Object, Object)}, {@link #remove(Object, Object)},
 * {@link #replace(Object, Object)}, {@link #replace(Object, Object, Object)}, {@link #getAll(Set)},
 * {@link #putAll(Map)}, and {@link #removeAll(Set)}.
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
 * cache.put("user:123", user);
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

    private static final VarHandle CACHE_IMPL;

    static {
        try {
            CACHE_IMPL = MethodHandles.lookup().findVarHandle(CaffeineCache.class, "cacheImpl", Cache.class);
        } catch (final ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    /**
     * The underlying Caffeine cache instance that this wrapper delegates supported operations to,
     * or {@code null} once {@link #close()} has retired this wrapper (releasing the delegate graph).
     */
    private volatile Cache<K, V> cacheImpl;

    /** Whether {@link #close()} invalidates all entries in the supplied Caffeine cache. */
    private final boolean invalidateOnClose;

    /**
     * Counts successful put operations performed through this wrapper. Caffeine's own statistics
     * do not track puts, so this wrapper maintains the count itself to populate {@link #stats()}'s
     * {@code putCount}.
     */
    private final LongAdder putCount = new LongAdder();

    /**
     * Creates a new CaffeineCache wrapper that detaches from the supplied cache on {@link #close()}
     * without invalidating its entries.
     *
     * <p>The underlying Caffeine cache should be pre-configured with desired eviction policies,
     * maximum size, and expiration settings.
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
        this(cache, false);
    }

    /**
     * Creates a new CaffeineCache wrapper with explicit control over whether {@link #close()}
     * invalidates all entries in the supplied Caffeine cache.
     *
     * <p><b>&#9888;&#65039; Shared-instance impact:</b> Passing {@code invalidateOnClose = true}
     * causes {@link #close()} to invalidate every entry in the supplied Caffeine cache. Only enable
     * this when the wrapper exclusively owns the delegate and no other component expects its entries
     * to survive this wrapper's lifetime.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Cache<String, User> caffeine = Caffeine.newBuilder().maximumSize(1000).build();
     * CaffeineCache<String, User> owned = new CaffeineCache<>(caffeine, true);
     * owned.put("user:123", user);
     * owned.close();   // detaches wrapper and invalidates all entries in caffeine
     * }</pre>
     *
     * @param cache the underlying Caffeine cache instance to wrap (must not be {@code null})
     * @param invalidateOnClose {@code true} to call {@code cache.invalidateAll()} on {@link #close()};
     *                          {@code false} to detach without modifying entries in {@code cache}
     * @throws IllegalArgumentException if {@code cache} is {@code null}
     */
    public CaffeineCache(final Cache<K, V> cache, final boolean invalidateOnClose) throws IllegalArgumentException {
        super(0L, 0L);

        cacheImpl = N.checkArgNotNull(cache, cs.cache);
        this.invalidateOnClose = invalidateOnClose;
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
     * cache.put("user:123", user);                       // seed one entry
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
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        return cache.getIfPresent(key);
    }

    /**
     * Stores a key-value pair in the cache.
     * If the key already exists, its value will be replaced atomically.
     *
     * <p>This wrapper ignores {@code liveTime} and {@code maxIdleTime}. The supplied cache's
     * expiry policy, including any variable expiry callback, governs the new entry.
     *
     * <p>When constructed with {@code invalidateOnClose = true}, if this method observes a
     * concurrent {@link #close()} after writing, it tries to remove the late write and throws
     * {@link IllegalStateException}. A delegate that throws during the write may already have
     * published the mapping; the wrapper also attempts cleanup in that case and rethrows the
     * delegate's original failure, attaching any cleanup failure as a suppressed exception.
     * Cleanup checks the mapped value's identity without recording a read or extending its
     * lifetime and skips a different instance, even one that compares equal. When wrapping an
     * {@code AsyncCache.synchronous()} view with {@code invalidateOnClose = true}, avoid writing
     * directly to the delegate concurrently with {@code close()}, as Caffeine's conditional
     * {@code asMap().remove(key, value)} joins any newly installed in-flight future for that key.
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
     * @throws IllegalStateException if the wrapper observes closure before the write, or (when
     *         {@code invalidateOnClose} is {@code true}) after the delegate returns normally. A delegate
     *         failure takes precedence over concurrent closure
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}, or the configured weigher returns a negative weight
     * @throws RuntimeException if the configured ticker, weigher, or variable-expiration callback fails while storing the entry
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        try {
            cache.put(key, value);
        } catch (final Throwable failure) {
            // A delegate can publish the mapping and then fail during post-write processing.
            if (invalidateOnClose && cacheImpl == null) {
                discardLateWrite(cache, key, value, failure);
            }
            throw failure;
        }

        // When invalidateOnClose is enabled, close() may have invalidated everything between
        // the initial check and this write; clean up the late write and fail the caller.
        if (invalidateOnClose && cacheImpl == null) {
            final IllegalStateException closedException = new IllegalStateException("This cache has been closed");
            discardLateWrite(cache, key, value, closedException);
            throw closedException;
        }

        putCount.increment();

        return true;
    }

    private void discardLateWrite(final Cache<K, V> cache, final K key, final V value, final Throwable failure) {
        // A quiet identity check preserves a newer value's expiration and load statistics.
        // The conditional remove still cannot distinguish an equal replacement after the probe.
        try {
            if (cache.policy().getIfPresentQuietly(key) == value) {
                cache.asMap().remove(key, value);
            }
        } catch (final Throwable cleanupFailure) {
            // Preserve the first failure even if the delegate rethrows the same instance.
            if (cleanupFailure != failure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
    }

    private void discardWrittenEntries(final Cache<K, V> cache, final List<Map.Entry<? extends K, ? extends V>> written, final Throwable failure) {
        if (written == null) {
            return;
        }
        for (final Map.Entry<? extends K, ? extends V> entry : written) {
            discardLateWrite(cache, entry.getKey(), entry.getValue(), failure);
        }
    }

    /**
     * Atomically associates the specified key with the given value if it is not already mapped.
     * Delegates to Caffeine's {@code asMap().putIfAbsent(key, value)}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and atomic on the underlying Caffeine map.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * User prev = cache.putIfAbsent("user:123", user1);     // returns null; user1 is stored
     * User existing = cache.putIfAbsent("user:123", user2); // returns user1; cache unchanged
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param value the value to associate if the key is absent (must not be {@code null})
     * @return the previous value associated with {@code key}, or {@code null} if there was no mapping
     * @throws IllegalStateException if the cache has been closed, or (when {@code invalidateOnClose}
     *         is {@code true}) if a concurrent {@link #close()} completes before this insertion finishes
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws RuntimeException if a configured ticker, weigher, or expiry callback fails
     */
    @MayReturnNull
    public V putIfAbsent(final K key, final V value) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        final V previous;
        try {
            previous = cache.asMap().putIfAbsent(key, value);
        } catch (final Throwable failure) {
            if (invalidateOnClose && cacheImpl == null) {
                discardLateWrite(cache, key, value, failure);
            }
            throw failure;
        }

        if (previous == null) {
            if (invalidateOnClose && cacheImpl == null) {
                final IllegalStateException closedException = new IllegalStateException("This cache has been closed");
                discardLateWrite(cache, key, value, closedException);
                throw closedException;
            }
            putCount.increment();
        }
        return previous;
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
     * cache.put("user:123", user);                    // seed one entry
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
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        cache.invalidate(key);
    }

    /**
     * Atomically removes the entry for a key only if it is currently mapped to the specified value.
     * Delegates to Caffeine's {@code asMap().remove(key, value)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:123", user1);
     * cache.remove("user:123", user2);   // returns false (value mismatch)
     * cache.remove("user:123", user1);   // returns true (entry removed)
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param value the expected value currently associated with {@code key} (must not be {@code null})
     * @return {@code true} if the entry was removed, {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws RuntimeException if a configured ticker or callback fails
     */
    public boolean remove(final K key, final V value) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        return cache.asMap().remove(key, value);
    }

    /**
     * Atomically replaces the entry for a key only if it is currently mapped to some value.
     * Delegates to Caffeine's {@code asMap().replace(key, value)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.replace("user:123", user1);   // returns null (key absent; cache unchanged)
     * cache.put("user:123", user1);
     * cache.replace("user:123", user2);   // returns user1; user2 is stored
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param value the replacement value (must not be {@code null})
     * @return the previous value associated with {@code key}, or {@code null} if there was no mapping
     * @throws IllegalStateException if the cache has been closed, or (when {@code invalidateOnClose}
     *         is {@code true}) if a concurrent {@link #close()} completes before this replacement finishes
     * @throws IllegalArgumentException if {@code key} or {@code value} is {@code null}
     * @throws RuntimeException if a configured ticker, weigher, or expiry callback fails
     */
    @MayReturnNull
    public V replace(final K key, final V value) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(value, cs.value);

        final V previous;
        try {
            previous = cache.asMap().replace(key, value);
        } catch (final Throwable failure) {
            if (invalidateOnClose && cacheImpl == null) {
                discardLateWrite(cache, key, value, failure);
            }
            throw failure;
        }

        if (previous != null) {
            if (invalidateOnClose && cacheImpl == null) {
                final IllegalStateException closedException = new IllegalStateException("This cache has been closed");
                discardLateWrite(cache, key, value, closedException);
                throw closedException;
            }
            putCount.increment();
        }
        return previous;
    }

    /**
     * Atomically replaces the entry for a key only if it is currently mapped to {@code oldValue}.
     * Delegates to Caffeine's {@code asMap().replace(key, oldValue, newValue)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:123", user1);
     * cache.replace("user:123", user2, user3);   // returns false (value mismatch)
     * cache.replace("user:123", user1, user2);   // returns true (updated to user2)
     * }</pre>
     *
     * @param key the cache key (must not be {@code null})
     * @param oldValue the expected current value (must not be {@code null})
     * @param newValue the replacement value (must not be {@code null})
     * @return {@code true} if the value was replaced, {@code false} otherwise
     * @throws IllegalStateException if the cache has been closed, or (when {@code invalidateOnClose}
     *         is {@code true}) if a concurrent {@link #close()} completes before this replacement finishes
     * @throws IllegalArgumentException if {@code key}, {@code oldValue}, or {@code newValue} is {@code null}
     * @throws RuntimeException if a configured ticker, weigher, or expiry callback fails
     */
    public boolean replace(final K key, final V oldValue, final V newValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);
        N.checkArgNotNull(oldValue, cs.oldValue);
        N.checkArgNotNull(newValue, cs.newValue);

        final boolean replaced;
        try {
            replaced = cache.asMap().replace(key, oldValue, newValue);
        } catch (final Throwable failure) {
            if (invalidateOnClose && cacheImpl == null) {
                discardLateWrite(cache, key, newValue, failure);
            }
            throw failure;
        }

        if (replaced) {
            if (invalidateOnClose && cacheImpl == null) {
                final IllegalStateException closedException = new IllegalStateException("This cache has been closed");
                discardLateWrite(cache, key, newValue, closedException);
                throw closedException;
            }
            putCount.increment();
        }
        return replaced;
    }

    /**
     * Retrieves all present values for the requested keys in a single call.
     * Delegates to Caffeine's {@code getAllPresent(keys)}, which never loads missing entries
     * and omits absent or expired keys from the returned map.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.put("user:1", alice);
     * Map<String, User> found = cache.getAll(Set.of("user:1", "user:2"));   // contains only "user:1"
     * }</pre>
     *
     * @param keys the keys to look up (must not be {@code null} and must not contain {@code null})
     * @return an unmodifiable map of the keys present in the cache to their values
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code keys} is {@code null} or contains a {@code null} element
     * @throws RuntimeException if a configured ticker or expiry callback fails
     */
    public Map<K, V> getAll(final Set<? extends K> keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(keys, cs.keys);
        N.checkElementNotNull(keys, cs.keys);

        return cache.getAllPresent(keys);
    }

    /**
     * Stores all entries from the given map in the cache.
     * All keys and values are validated non-{@code null} before any write starts. Entries are then
     * stored individually so {@link #stats()}'s {@code putCount} reflects entries actually written
     * even if a weigher, ticker, or expiry callback fails mid-batch (earlier entries remain stored).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.putAll(Map.of("user:1", alice, "user:2", bob));
     * }</pre>
     *
     * @param entries the key-value pairs to store (must not be {@code null} and must not contain {@code null} keys or values)
     * @throws IllegalStateException if the cache has been closed, or (when {@code invalidateOnClose}
     *         is {@code true}) if a concurrent {@link #close()} completes before this batch finishes
     * @throws IllegalArgumentException if {@code entries} is {@code null} or contains a {@code null} key or value
     * @throws RuntimeException if a configured ticker, weigher, or expiry callback fails
     */
    public void putAll(final Map<? extends K, ? extends V> entries) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(entries, cs.entries);
        validateNonNullEntries(entries);

        if (entries.isEmpty()) {
            return;
        }

        // Write individually (matching Caffeine's own default Cache.putAll) so putCount accurately
        // tracks entries stored before a mid-batch callback failure and concurrent invalidateOnClose
        // stops promptly and discards all entries written by this call.
        final List<Map.Entry<? extends K, ? extends V>> written = invalidateOnClose ? new ArrayList<>(entries.size()) : null;
        for (final Map.Entry<? extends K, ? extends V> entry : entries.entrySet()) {
            final K key = entry.getKey();
            final V value = entry.getValue();
            if (key == null) {
                throw new IllegalArgumentException("null key is found in entries");
            }
            if (value == null) {
                throw new IllegalArgumentException("null value is found in entries");
            }

            try {
                cache.put(key, value);
            } catch (final Throwable failure) {
                if (invalidateOnClose && cacheImpl == null) {
                    discardLateWrite(cache, key, value, failure);
                    discardWrittenEntries(cache, written, failure);
                }
                throw failure;
            }

            if (invalidateOnClose && cacheImpl == null) {
                final IllegalStateException closedException = new IllegalStateException("This cache has been closed");
                discardLateWrite(cache, key, value, closedException);
                discardWrittenEntries(cache, written, closedException);
                throw closedException;
            }

            if (written != null) {
                written.add(entry);
            }
            putCount.increment();
        }
    }

    /**
     * Invalidates all entries for the specified keys.
     * Delegates to Caffeine's {@code invalidateAll(keys)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * cache.putAll(Map.of("user:1", alice, "user:2", bob));
     * cache.removeAll(Set.of("user:1", "user:2"));
     * }</pre>
     *
     * @param keys the keys to invalidate (must not be {@code null} and must not contain {@code null})
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if {@code keys} is {@code null} or contains a {@code null} element
     * @throws RuntimeException if a configured ticker fails
     */
    public void removeAll(final Set<? extends K> keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(keys, cs.keys);
        N.checkElementNotNull(keys, cs.keys);

        cache.invalidateAll(keys);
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
     * cache.put("user:123", user);                    // seed one entry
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
        final Cache<K, V> cache = openCache();

        N.checkArgNotNull(key, cs.key);

        return cache.asMap().containsKey(key);
    }

    /**
     * Unsupported by this adapter. Caffeine's {@code asMap().keySet()} uses reference identity when
     * {@code weakKeys()} is configured (which cannot be detected through Caffeine's public API), so
     * copying keys into a value-equality {@link Set} snapshot would silently drop distinct equal
     * weak keys and violate key identity semantics. Callers needing a live weakly-consistent key
     * view can inspect {@code asMap().keySet()} on the underlying Caffeine instance directly.
     *
     * @return never returns normally; always throws {@link UnsupportedOperationException}
     * @throws UnsupportedOperationException always
     */
    @UnsupportedOperation
    @Override
    public Set<K> keySet() throws UnsupportedOperationException {
        throw new UnsupportedOperationException();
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
     * cache.put("user:123", user1);                                             // seed first entry
     * cache.put("user:456", user2);                                             // seed second entry
     * int count = cache.size();                                                 // returns approximately 2 (estimate, never negative)
     * System.out.println("Cache contains approximately " + count + " entries"); // prints "...approximately 2..."
     * }</pre>
     *
     * @return the estimated number of cache entries
     * @throws IllegalStateException if the cache has been closed
     */
    @Override
    public int size() throws IllegalStateException {
        return Math.clamp(openCache().estimatedSize(), 0, Integer.MAX_VALUE);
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
     * cache.put("user:123", user1);                         // seed first entry
     * cache.put("user:456", user2);                         // seed second entry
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
        openCache().invalidateAll();
    }

    /**
     * Closes this cache wrapper and releases its strong reference to the underlying Caffeine cache.
     * When constructed with {@code invalidateOnClose = true}, also invalidates all entries currently
     * present in the supplied Caffeine cache; otherwise leaves the delegate and its entries intact.
     * After closing, all supported data and statistics operations ({@code get}, {@code getOrNull},
     * {@code put}, {@code remove}, {@code containsKey}, {@code size}, {@code clear}, {@code stats},
     * {@code caffeineStats}, and the bulk/conditional methods) throw {@link IllegalStateException},
     * {@link #keySet()} continues to throw {@link UnsupportedOperationException}, and
     * {@link #isClosed()} remains available.
     *
     * <p><b>Thread Safety:</b> This method is lock-free, thread-safe, and idempotent. Calling it
     * again has no additional effect and does not throw. One call atomically detaches the delegate
     * reference and (when {@code invalidateOnClose} is {@code true}) invalidates it. A repeated
     * call returns immediately, even if that first invalidation is still running. Closing is not a
     * quiescence barrier: an operation that captured the delegate before close may finish afterward.
     * No wrapper lock is held while invoking the delegate, so synchronous removal listeners can
     * reenter this wrapper without introducing a lock-order cycle with Caffeine's internal locks.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> applicationCache = new CaffeineCache<>(caffeineInstance);
     * applicationCache.put("user:123", user);                   // seed one entry
     * User retrieved = applicationCache.getOrNull("user:123");  // returns the stored user
     *
     * // Deliberately retire the application wrapper early, after all users have stopped.
     * applicationCache.close();       // detaches wrapper (and invalidates if invalidateOnClose == true)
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
     * @throws RuntimeException if {@code invalidateOnClose} is {@code true} and the configured ticker
     *         fails while invalidating entries; the wrapper remains closed and detached
     */
    @Override
    public void close() throws RuntimeException {
        // Atomically detach cacheImpl so the delegate graph can be collected once closed, and so
        // exactly one caller performs invalidation without holding a wrapper lock across callbacks.
        final Cache<K, V> delegate = (Cache<K, V>) CACHE_IMPL.getAndSet(this, null);
        if (delegate == null) {
            return;
        }

        if (invalidateOnClose) {
            delegate.invalidateAll();
        }
    }

    /**
     * Returns whether this cache has been closed.
     * This is a snapshot. A concurrent {@link #close()} can retire the wrapper immediately
     * after this method returns {@code false}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently.
     * The backing reference is declared {@code volatile} to ensure visibility across threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeineInstance);
     * if (!cache.isClosed()) {                 // evaluates to true on a fresh cache, so this branch runs
     *     cache.put("user:123", user);         // seed one entry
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
        return cacheImpl == null;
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
     * <p><b>Thread Safety:</b> This method is thread-safe and returns a point-in-time snapshot;
     * the individual counters are sampled non-atomically and may be transiently inconsistent
     * with each other under concurrent activity.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * CaffeineCache<String, User> cache = new CaffeineCache<>(caffeine);   // caffeine built with recordStats()
     * cache.put("user:123", user);                                         // seed one entry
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
     * @throws IllegalStateException if the cache has been closed
     * @see #caffeineStats()
     * @see LocalCache#stats()
     */
    public CacheStats stats() throws IllegalStateException {
        final Cache<K, V> cache = openCache();
        final com.github.benmanes.caffeine.cache.stats.CacheStats caffeineStats = cache.stats();

        final var eviction = cache.policy().eviction();
        final int capacity = eviction.isPresent() ? Math.clamp(eviction.get().getMaximum(), 0, Integer.MAX_VALUE) : 0;
        final int size = Math.clamp(cache.estimatedSize(), 0, Integer.MAX_VALUE);
        final long puts = putCount.sum();
        final long safePutCount = puts >= 0L ? puts : Long.MAX_VALUE;

        return new CacheStats(capacity, size, safePutCount, caffeineStats.requestCount(), caffeineStats.hitCount(), caffeineStats.missCount(),
                caffeineStats.evictionCount(), -1L, -1L);
    }

    /**
     * Returns the underlying Caffeine-native statistics object, exposing metrics that the framework
     * {@link CacheStats} does not carry (load count, load success/failure, average load penalty, etc.).
     * Statistics are only meaningful if the underlying cache was built with {@code recordStats()};
     * otherwise all counters are zero.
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
     * @throws IllegalStateException if the cache has been closed
     * @see #stats()
     * @see com.github.benmanes.caffeine.cache.Cache#stats()
     */
    public com.github.benmanes.caffeine.cache.stats.CacheStats caffeineStats() throws IllegalStateException {
        return openCache().stats();
    }

    /**
     * Asserts that this cache has not been closed.
     * This utility method is invoked by cache operations that need to verify the cache
     * is still operational; it provides a consistent way to enforce the closed-state
     * contract across cache methods. It reads the {@code volatile} delegate reference to
     * ensure visibility across threads.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe due to the {@code volatile} delegate reference.
     *
     * @throws IllegalStateException if the cache has been closed via {@link #close()}
     */
    protected void assertNotClosed() throws IllegalStateException {
        if (cacheImpl == null) {
            throw new IllegalStateException("This cache has been closed");
        }
    }

    private Cache<K, V> openCache() throws IllegalStateException {
        // Avoid a redundant second volatile read on direct CaffeineCache instances while still
        // honoring custom assertNotClosed() overrides in subclasses.
        if (getClass() != CaffeineCache.class) {
            assertNotClosed();
        }
        final Cache<K, V> cache = cacheImpl;
        if (cache == null) {
            throw new IllegalStateException("This cache has been closed");
        }
        return cache;
    }
}
