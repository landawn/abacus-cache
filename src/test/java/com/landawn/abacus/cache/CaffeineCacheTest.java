/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.landawn.abacus.util.Suppliers;

class CaffeineCacheTest {

    // Construction

    @Test
    void constructorNullCache() {
        assertThrows(IllegalArgumentException.class, () -> new CaffeineCache<String, String>(null));
    }

    // Reads

    @Test
    void getOrNullMissing() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertNull(cache.getOrNull("missing"));
        } finally {
            cache.close();
        }
    }

    /**
     * Regression coverage for the asymmetric null-key handling defect.
     *
     * <p>Before the fix {@link CaffeineCache#put(Object, Object, long, long)} explicitly rejected
     * null keys with {@code IllegalArgumentException}, but the read-side methods
     * ({@code getOrNull}, {@code remove}, {@code containsKey}) delegated straight to Caffeine,
     * which raises an unrelated {@code NullPointerException}. The fix harmonises the contract so
     * every key-taking operation rejects nulls with the same {@code IllegalArgumentException}.
     */
    @Test
    void getOrNullNullKey() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(null));
        } finally {
            cache.close();
        }
    }

    /**
     * Pins the documented read semantics: getOrNull is a recorded read (it counts a hit or miss and
     * extends an expireAfterAccess deadline), whereas containsKey is a quiet probe that does neither.
     */
    @Test
    void getOrNullIsARecordedReadButContainsKeyIsQuiet() {
        final AtomicLong nanos = new AtomicLong(TimeUnit.HOURS.toNanos(1));
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = Caffeine.newBuilder()
                .ticker(nanos::get)
                .executor(Runnable::run)
                .expireAfterAccess(10, TimeUnit.SECONDS)
                .recordStats()
                .<String, String> build();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate);

        try {
            cache.put("probed", "v", 0, 0);
            cache.put("read", "v", 0, 0);

            nanos.addAndGet(TimeUnit.SECONDS.toNanos(6));
            assertTrue(cache.containsKey("probed"));
            assertEquals("v", cache.getOrNull("read"));

            // 12s after the writes: only the entry read through getOrNull had its 10s idle deadline extended.
            nanos.addAndGet(TimeUnit.SECONDS.toNanos(6));
            assertFalse(cache.containsKey("probed"), "containsKey must not extend expireAfterAccess");
            assertTrue(cache.containsKey("read"), "getOrNull must extend expireAfterAccess");

            final CacheStats stats = cache.stats();
            assertEquals(1L, stats.getCount(), "only getOrNull records a request; containsKey does not");
            assertEquals(1L, stats.hitCount());
            assertEquals(0L, stats.missCount());
        } finally {
            cache.close();
        }
    }

    /** getOrNull delegates to getIfPresent and containsKey to the asMap view: neither loads through a LoadingCache. */
    @Test
    void getOrNullAndContainsKeyNeverLoadThroughLoadingCache() {
        final AtomicInteger loads = new AtomicInteger();
        final com.github.benmanes.caffeine.cache.LoadingCache<String, String> delegate = Caffeine.newBuilder().recordStats().build(key -> {
            loads.incrementAndGet();
            return "loaded-" + key;
        });
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate);

        try {
            assertNull(cache.getOrNull("absent"));
            assertFalse(cache.containsKey("absent"));
            assertFalse(cache.get("absent").isPresent());
            assertEquals(0, loads.get(), "the wrapper's reads must not invoke the CacheLoader");

            assertEquals("loaded-direct", delegate.get("direct")); // the caller-owned delegate still loads
            assertEquals("loaded-direct", cache.getOrNull("direct"));
            assertEquals(1, loads.get());
        } finally {
            cache.close();
        }
    }

    @Test
    void pendingAsyncValueCountsTowardsSizeButIsUnavailableToSynchronousReads() {
        final var delegate = Caffeine.newBuilder().recordStats().<String, String> buildAsync();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate.synchronous());
        final CompletableFuture<String> pending = new CompletableFuture<>();
        try {
            delegate.put("k", pending);
            assertEquals(1, cache.size());
            assertFalse(cache.containsKey("k"));
            assertNull(cache.getOrNull("k"));
            assertEquals(1, cache.stats().missCount());

            pending.complete("value");
            assertTrue(cache.containsKey("k"));
            assertEquals("value", cache.getOrNull("k"));
            assertEquals(1, cache.stats().hitCount());
        } finally {
            pending.complete("value");
            cache.close();
        }
    }

    // Writes

    @Test
    void putAndGetOrNull() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertTrue(cache.put("k", "v", 0, 0));
            assertEquals("v", cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void putNullKey() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertThrows(IllegalArgumentException.class, () -> cache.put(null, "v", 0, 0));
        } finally {
            cache.close();
        }
    }

    /**
     * Null values are now rejected up-front with {@link IllegalArgumentException} (consistent with the
     * null-key contract), rather than surfacing as an unrelated {@code NullPointerException} from the
     * underlying Caffeine cache.
     */
    @Test
    void putNullValue() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertThrows(IllegalArgumentException.class, () -> cache.put("k", null, 0, 0));
        } finally {
            cache.close();
        }
    }

    // Removals

    @Test
    void clearRemovesEntries() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            cache.put("k", "v", 0, 0);
            cache.clear();
            assertNull(cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void removeDeletesEntry() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            cache.put("k", "v", 0, 0);
            cache.remove("k");
            assertNull(cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void removeNullKey() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
        } finally {
            cache.close();
        }
    }

    // Membership and views

    @Test
    void containsKeyNullKey() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
        } finally {
            cache.close();
        }
    }

    @Test
    void containsKeyReportsPresence() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            cache.put("k", "v", 0, 0);
            assertTrue(cache.containsKey("k"));
            assertFalse(cache.containsKey("missing"));
        } finally {
            cache.close();
        }
    }

    @Test
    void keySetIsUnsupportedIncludingForWeakKeysCaches() {
        final CaffeineCache<String, String> cache = newCache();
        try {
            cache.put("a", "1");
            final UnsupportedOperationException failure = assertThrows(UnsupportedOperationException.class, cache::keySet);
            assertEquals("keySet() is not supported by CaffeineCache - use asMap().keySet() on the underlying Caffeine cache", failure.getMessage());
        } finally {
            cache.close();
        }

        final com.github.benmanes.caffeine.cache.Cache<Object, String> weakDelegate = Caffeine.newBuilder().weakKeys().build();
        final CaffeineCache<Object, String> weakCache = new CaffeineCache<>(weakDelegate);
        try {
            weakCache.put(new String("dup"), "v1");
            weakCache.put(new String("dup"), "v2");
            assertThrows(UnsupportedOperationException.class, weakCache::keySet);
        } finally {
            weakCache.close();
        }
    }

    @Test
    void putAllCountsEntriesWrittenBeforeMidBatchCallbackFailure() {
        final RuntimeException weigherFailure = new IllegalStateException("weigher failed on second entry");
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = Caffeine.newBuilder()
                .maximumWeight(100)
                .recordStats()
                .weigher((final String k, final String v) -> {
                    if ("k2".equals(k)) {
                        throw weigherFailure;
                    }
                    return 1;
                })
                .build();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate);
        try {
            final Map<String, String> ordered = new java.util.LinkedHashMap<>();
            ordered.put("k1", "v1");
            ordered.put("k2", "v2");

            assertSame(weigherFailure, assertThrows(IllegalStateException.class, () -> cache.putAll(ordered)));
            assertEquals("v1", cache.getOrNull("k1"));
            assertEquals(1, cache.size());
            assertEquals(1L, cache.stats().putCount(), "putCount must reflect the entry written before the mid-batch failure");
        } finally {
            cache.close();
        }
    }

    @Test
    void getAllDeduplicatesByEqualityEvenWhenTheDelegateUsesWeakKeys() {
        final CaffeineCache<String, String> cache = new CaffeineCache<>(Caffeine.newBuilder().weakKeys().recordStats().build());
        try {
            final String first = new String("key");
            final String second = new String("key");
            final Set<String> keys = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            keys.add(first);
            keys.add(second);
            cache.put(first, "one");
            cache.put(second, "two");

            final Map<String, String> hits = cache.getAll(keys);
            assertEquals(1, hits.size());
            assertEquals(1L, cache.stats().getCount());
            assertEquals("one", cache.getOrNull(first));
            assertEquals("two", cache.getOrNull(second));
        } finally {
            cache.close();
        }
    }

    @Test
    void putAllPrevalidationRejectsLaterNullKeyOrValueWithoutWritingEarlierEntries() {
        final CaffeineCache<String, String> cache = newCache();
        try {
            final Map<String, String> laterNullKey = new java.util.LinkedHashMap<>();
            laterNullKey.put("k1", "v1");
            laterNullKey.put(null, "v2");
            assertThrows(IllegalArgumentException.class, () -> cache.putAll(laterNullKey));
            assertFalse(cache.containsKey("k1"), "earlier valid entry must not be written when a later key is null");
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().putCount());

            final Map<String, String> laterNullValue = new java.util.LinkedHashMap<>();
            laterNullValue.put("k1", "v1");
            laterNullValue.put("k2", null);
            assertThrows(IllegalArgumentException.class, () -> cache.putAll(laterNullValue));
            assertFalse(cache.containsKey("k1"), "earlier valid entry must not be written when a later value is null");
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().putCount());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void putAllCleansUpOnlyTheWriteThatRacedWithClose(final boolean failAfterPublishing) {
        final com.github.benmanes.caffeine.cache.Cache<String, String> real = Caffeine.newBuilder().build();
        final var delegate = Mockito.spy(real);
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final Map<String, String> batch = new java.util.LinkedHashMap<>();
        batch.put("first", "shared");
        batch.put("second", "late");
        batch.put("third", "skipped");
        final RuntimeException failure = new RuntimeException("failed after publishing");

        doAnswer(invocation -> {
            cache.close();
            assertNull(real.getIfPresent("first"));
            // The delegate can be repopulated with the very same object, e.g. an interned string.
            real.put("first", "shared");
            real.put("second", "late");
            if (failAfterPublishing) {
                throw failure;
            }
            return null;
        }).when(delegate).put("second", "late");

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> cache.putAll(batch));
        if (failAfterPublishing) {
            assertSame(failure, thrown);
        } else {
            assertInstanceOf(IllegalStateException.class, thrown);
        }
        assertEquals(Map.of("first", "shared"), real.asMap());
        verify(delegate, never()).put("third", "skipped");
    }

    @Test
    void putAllStopsIfAnOwnedDelegateIsDetachedDuringSourceTraversal() {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = Caffeine.newBuilder().build();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final Map<String, String> batch = new java.util.LinkedHashMap<>() {
            @Override
            public Set<Map.Entry<String, String>> entrySet() {
                cache.close();
                delegate.put("key", "newer");
                return super.entrySet();
            }
        };
        batch.put("key", "stale");
        assertThrows(IllegalStateException.class, () -> cache.putAll(batch));
        assertEquals("newer", delegate.getIfPresent("key"));
    }

    @Test
    void putIfAbsentOnAnExistingEntryExtendsIdleTimeWithoutCountingAHitOrWrite() {
        final AtomicLong nanos = new AtomicLong(TimeUnit.HOURS.toNanos(1));
        final CaffeineCache<String, String> cache = new CaffeineCache<>(
                Caffeine.newBuilder().ticker(nanos::get).executor(Runnable::run).expireAfterAccess(10, TimeUnit.SECONDS).recordStats().build());
        try {
            assertNull(cache.putIfAbsent("key", "original"));
            nanos.addAndGet(TimeUnit.SECONDS.toNanos(6));
            assertEquals("original", cache.putIfAbsent("key", "candidate"));
            nanos.addAndGet(TimeUnit.SECONDS.toNanos(6));
            assertTrue(cache.containsKey("key"));
            assertEquals(0, cache.stats().getCount());
            assertEquals(1, cache.stats().putCount());
            nanos.addAndGet(TimeUnit.SECONDS.toNanos(5));
            assertFalse(cache.containsKey("key"));
        } finally {
            cache.close();
        }
    }

    @Test
    void bulkAndConditionalOperationsWorkAndUpdatePutCount() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertNull(cache.putIfAbsent("a", "1"));
            assertEquals("1", cache.putIfAbsent("a", "2"));
            assertEquals("1", cache.getOrNull("a"));

            assertFalse(cache.remove("a", "wrong"));
            assertTrue(cache.remove("a", "1"));
            assertNull(cache.getOrNull("a"));

            assertNull(cache.replace("a", "1"));
            cache.put("a", "1");
            assertEquals("1", cache.replace("a", "2"));
            assertFalse(cache.replace("a", "wrong", "3"));
            assertTrue(cache.replace("a", "2", "3"));
            assertEquals("3", cache.getOrNull("a"));

            cache.putAll(Map.of("b", "20", "c", "30"));
            assertEquals(Map.of("a", "3", "b", "20"), cache.getAll(Set.of("a", "b", "missing")));

            cache.removeAll(Set.of("a", "b"));
            assertFalse(cache.containsKey("a"));
            assertFalse(cache.containsKey("b"));
            assertTrue(cache.containsKey("c"));

            assertThrows(IllegalArgumentException.class, () -> cache.putIfAbsent(null, "1"));
            assertThrows(IllegalArgumentException.class, () -> cache.putIfAbsent("a", null));
            assertThrows(IllegalArgumentException.class, () -> cache.remove(null, "1"));
            assertThrows(IllegalArgumentException.class, () -> cache.remove("a", null));
            assertThrows(IllegalArgumentException.class, () -> cache.replace(null, "1"));
            assertThrows(IllegalArgumentException.class, () -> cache.replace("a", null));
            assertThrows(IllegalArgumentException.class, () -> cache.replace(null, "1", "2"));
            assertThrows(IllegalArgumentException.class, () -> cache.replace("a", null, "2"));
            assertThrows(IllegalArgumentException.class, () -> cache.replace("a", "1", null));
            assertThrows(IllegalArgumentException.class, () -> cache.getAll(null));
            assertThrows(IllegalArgumentException.class, () -> cache.putAll(null));
            assertThrows(IllegalArgumentException.class, () -> cache.removeAll(null));
        } finally {
            cache.close();
        }
    }

    @Test
    void size() {
        final CaffeineCache<String, String> cache = newCache();

        try {
            assertEquals(0, cache.size());
            cache.put("a", "1", 0, 0);
            cache.put("b", "2", 0, 0);
            // estimatedSize() is the backing map's mapping count, which a put updates synchronously;
            // only eviction and expiration are deferred to maintenance (neither applies below the bound).
            assertEquals(2, cache.size());
            cache.remove("a");
            assertEquals(1, cache.size());
        } finally {
            cache.close();
        }
    }

    // Statistics

    @Test
    void sizeAndStatisticsSaturateAtThePublicIntegerLimit() {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = Mockito
                .spy(Caffeine.newBuilder().maximumSize(Long.MAX_VALUE).<String, String> build());
        Mockito.doReturn(Long.MAX_VALUE).when(delegate).estimatedSize();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate);
        try {
            assertEquals(Integer.MAX_VALUE, cache.size());
            assertEquals(Integer.MAX_VALUE, cache.stats().size());
            assertEquals(Integer.MAX_VALUE, cache.stats().capacity());
        } finally {
            cache.close();
        }
    }

    /** Caffeine accepts {@code long} maximums, so even an entry-count bound can exceed the int capacity field. */
    @Test
    void statsCapacityClampedForLongSizeBound() {
        final CaffeineCache<String, String> cache = new CaffeineCache<>(Caffeine.newBuilder().maximumSize(3_000_000_000L).build());

        try {
            assertEquals(Integer.MAX_VALUE, cache.stats().capacity());
        } finally {
            cache.close();
        }
    }

    @Test
    void weightedCapacityAndWrapperPutsRemainAvailableWithoutRecordingDelegateStats() {
        // Weight and entry count use different units. A zero-weight entry consumes no capacity.
        final CaffeineCache<String, String> cache = new CaffeineCache<>(
                Caffeine.newBuilder().maximumWeight(1).weigher((String key, String value) -> value.length()).executor(Runnable::run).build());
        try {
            assertTrue(cache.put("empty", ""));
            assertTrue(cache.put("one", "a"));
            assertEquals("a", cache.getOrNull("one"));
            assertNull(cache.getOrNull("missing"));
            assertEquals(new CacheStats(1, 2, 2L, 0L, 0L, 0L, 0L, -1L, -1L), cache.stats());
        } finally {
            cache.close();
        }
    }

    /**
     * Content-level stats mapping (previously only non-nullness was asserted): capacity from the
     * eviction policy's maximum, wrapper-tracked putCount, Caffeine-tracked hit/miss/request
     * counts, and the -1 "not tracked" sentinels for maxMemory/dataSize.
     */
    @Test
    void statsContentReflectsTraffic() {
        final CaffeineCache<String, String> cache = newCache(); // maximumSize(100), recordStats()

        try {
            assertTrue(cache.put("a", "1"));
            assertEquals("1", cache.getOrNull("a"));
            assertNull(cache.getOrNull("missing"));

            final CacheStats stats = cache.stats();
            assertEquals(100, stats.capacity());
            assertEquals(1, stats.size());
            assertEquals(1L, stats.putCount());
            assertEquals(2L, stats.getCount());
            assertEquals(1L, stats.hitCount());
            assertEquals(1L, stats.missCount());
            assertEquals(-1L, stats.maxMemory(), "memory is not tracked: -1 sentinel");
            assertEquals(-1L, stats.dataSize(), "data size is not tracked: -1 sentinel");

            final com.github.benmanes.caffeine.cache.stats.CacheStats nativeStats = cache.caffeineStats();
            assertEquals(1L, nativeStats.hitCount());
            assertEquals(1L, nativeStats.missCount());
        } finally {
            cache.close();
        }
    }

    // Lifecycle

    @Test
    void closeIsIdempotent() {
        final CaffeineCache<String, String> cache = newCache();
        assertFalse(cache.isClosed());
        cache.close();
        cache.close();
        assertTrue(cache.isClosed());
    }

    @Test
    void operationsAfterCloseThrow() throws Exception {
        final CaffeineCache<String, String> cache = newCache();
        cache.close();
        assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
        assertThrows(IllegalStateException.class, () -> cache.put("k", "v", 0, 0));
        assertThrows(IllegalStateException.class, () -> cache.remove("k"));
        assertThrows(IllegalStateException.class, () -> cache.containsKey("k"));
        assertThrows(UnsupportedOperationException.class, cache::keySet);
        assertThrows(IllegalStateException.class, cache::size);
        assertThrows(IllegalStateException.class, cache::clear);
        assertThrows(IllegalStateException.class, cache::stats);
        assertThrows(IllegalStateException.class, cache::caffeineStats);
        assertThrows(IllegalStateException.class, () -> cache.putIfAbsent("k", "v"));
        assertThrows(IllegalStateException.class, () -> cache.remove("k", "v"));
        assertThrows(IllegalStateException.class, () -> cache.replace("k", "v"));
        assertThrows(IllegalStateException.class, () -> cache.replace("k", "v", "v2"));
        assertThrows(IllegalStateException.class, () -> cache.getAll(Set.of("k")));
        assertThrows(IllegalStateException.class, () -> cache.putAll(Map.of("k", "v")));
        assertThrows(IllegalStateException.class, () -> cache.removeAll(Set.of("k")));

        final java.lang.reflect.Field field = CaffeineCache.class.getDeclaredField("cacheImpl");
        field.setAccessible(true);
        assertNull(field.get(cache), "close() must release its strong reference to the underlying Caffeine cache");
    }

    @Test
    void defaultCloseDetachesWithoutInvalidatingDelegateAndInvalidationOptInClearsDelegate() {
        final com.github.benmanes.caffeine.cache.Cache<String, String> shared = Caffeine.newBuilder().maximumSize(10).recordStats().build();
        final CaffeineCache<String, String> detached = new CaffeineCache<>(shared);
        assertEquals(0L, detached.defaultLiveTime);
        assertEquals(0L, detached.defaultMaxIdleTime);
        detached.put("k", "v");
        detached.close();

        assertTrue(detached.isClosed());
        assertEquals("v", shared.getIfPresent("k"), "default close() must leave caller-owned delegate entries intact");
        assertThrows(IllegalStateException.class, detached::stats);
        assertThrows(IllegalStateException.class, detached::caffeineStats);

        final CaffeineCache<String, String> owned = new CaffeineCache<>(shared, true);
        owned.put("k2", "v2");
        owned.close();
        assertTrue(owned.isClosed());
        assertFalse(shared.asMap().containsKey("k"), "invalidateOnClose=true must invalidate delegate entries");
        assertFalse(shared.asMap().containsKey("k2"));
    }

    // Concurrency

    @Test
    void subclassCloseDuringAdmissionDoesNotAllowAnotherOperationOrPropertyWrite() {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = Caffeine.newBuilder().build();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate) {
            @Override
            protected void assertNotClosed() {
                super.assertNotClosed();
                close();
            }
        };
        cache.setProperty("region", "east");
        assertThrows(IllegalStateException.class, () -> cache.put("k", "v"));
        assertTrue(cache.isClosed());
        assertNull(delegate.getIfPresent("k"));
        assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
        assertThrows(IllegalStateException.class, () -> cache.removeProperty("region"));
        assertEquals("east", cache.getProperty("region"));
    }

    @SuppressWarnings("unchecked")
    @Test
    void clearAdmittedBeforeCloseCanFinishAfterCloseReturns() throws InterruptedException {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final AtomicInteger invalidateAllCalls = new AtomicInteger();
        final CountDownLatch clearStarted = new CountDownLatch(1);
        final CountDownLatch allowClearToFinish = new CountDownLatch(1);
        final CountDownLatch closeStarted = new CountDownLatch(1);
        final CountDownLatch closeFinished = new CountDownLatch(1);

        doAnswer(invocation -> {
            if (invalidateAllCalls.incrementAndGet() == 1) {
                clearStarted.countDown();
                assertTrue(allowClearToFinish.await(5, TimeUnit.SECONDS));
            }

            return null;
        }).when(delegate).invalidateAll();

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final Thread clearThread = new Thread(cache::clear);
        final Thread closeThread = new Thread(() -> {
            closeStarted.countDown();
            cache.close();
            closeFinished.countDown();
        });

        try {
            clearThread.start();
            assertTrue(clearStarted.await(5, TimeUnit.SECONDS));
            closeThread.start();

            assertTrue(closeStarted.await(5, TimeUnit.SECONDS));
            assertTrue(closeFinished.await(5, TimeUnit.SECONDS), "close must not hold a wrapper lock while an admitted clear is in the delegate");
            assertTrue(clearThread.isAlive(), "the admitted clear remains paused after close returns");
            assertTrue(cache.isClosed());
            allowClearToFinish.countDown();

            clearThread.join(5_000L);
            closeThread.join(5_000L);
            assertFalse(clearThread.isAlive());
            assertFalse(closeThread.isAlive());
            assertEquals(2, invalidateAllCalls.get(), "both the admitted clear and the one-time close invalidate the delegate");
        } finally {
            allowClearToFinish.countDown();
            clearThread.join(5_000L);
            closeThread.join(5_000L);
            cache.close();
        }
    }

    /** Once close publishes its state, failed calls must not wait for its delegate cleanup. */
    @Test
    @SuppressWarnings("unchecked")
    void closedRemoveAndClearDoNotWaitForCloseCleanup() throws Exception {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final CountDownLatch closing = new CountDownLatch(1);
        final CountDownLatch finishClose = new CountDownLatch(1);
        doAnswer(invocation -> {
            closing.countDown();
            assertTrue(finishClose.await(10, TimeUnit.SECONDS));
            return null;
        }).when(delegate).invalidateAll();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            final Future<?> close = executor.submit(cache::close);
            assertTrue(closing.await(5, TimeUnit.SECONDS));
            assertTrue(cache.isClosed());
            final Future<?> rejected = executor.submit(() -> {
                cache.close(); // A repeated close must not wait for the first invalidation either.
                assertThrows(IllegalStateException.class, () -> cache.remove(null));
                assertThrows(IllegalStateException.class, cache::clear);
            });
            rejected.get(5, TimeUnit.SECONDS);
            verify(delegate).invalidateAll();
            verify(delegate, never()).invalidate(org.mockito.ArgumentMatchers.any());
            finishClose.countDown();
            close.get(5, TimeUnit.SECONDS);
        } finally {
            finishClose.countDown();
            executor.shutdownNow();
            cache.close();
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void closeRacingInFlightClearDoesNotWaitAndReentrantCloseIsNoOp() throws InterruptedException {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final AtomicInteger invalidateAllCalls = new AtomicInteger();
        final AtomicReference<CaffeineCache<String, String>> cacheRef = new AtomicReference<>();
        final CountDownLatch outerClearEnteredDelegate = new CountDownLatch(1);
        final CountDownLatch allowReentrantClose = new CountDownLatch(1);
        final CountDownLatch reentrantCloseReturned = new CountDownLatch(1);

        doAnswer(invocation -> {
            if (invalidateAllCalls.incrementAndGet() == 1) {
                outerClearEnteredDelegate.countDown();
                assertTrue(allowReentrantClose.await(5, TimeUnit.SECONDS));
                cacheRef.get().close();
                reentrantCloseReturned.countDown();
            }

            return null;
        }).when(delegate).invalidateAll();

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        cacheRef.set(cache);
        final Thread clearThread = new Thread(cache::clear);
        final Thread competingCloseThread = new Thread(cache::close);
        // Daemon threads let a locking regression fail instead of hanging the whole test fork.
        clearThread.setDaemon(true);
        competingCloseThread.setDaemon(true);

        clearThread.start();
        assertTrue(outerClearEnteredDelegate.await(5, TimeUnit.SECONDS));
        // The competing close is the FIRST close: it wins the state transition while the clear is
        // still inside the delegate. The close later issued from that delegate callback is the
        // repeated one and must return without invalidating again.
        competingCloseThread.start();

        competingCloseThread.join(5_000L);
        assertFalse(competingCloseThread.isAlive(), "close is a state transition, not a wait for an admitted clear");
        assertTrue(cache.isClosed());

        allowReentrantClose.countDown();
        assertTrue(reentrantCloseReturned.await(5, TimeUnit.SECONDS), "delegate callback must be able to reenter close without lock inversion");

        clearThread.join(5_000L);
        competingCloseThread.join(5_000L);
        assertFalse(clearThread.isAlive());
        assertFalse(competingCloseThread.isAlive());
        assertTrue(cache.isClosed());
        assertEquals(2, invalidateAllCalls.get(), "only the outer clear and the first close invalidate; the reentrant close is a no-op");
    }

    /**
     * The post-close cleanup must be side-effect-free on the delegate: it probes with the
     * documented no-side-effect {@code Policy.getIfPresentQuietly} and issues at most one
     * conditional remove. The previous {@code computeIfPresent} cleanup was processed by Caffeine
     * as an update even when it kept the mapping - refreshing the newer entry's expiration
     * metadata and, with {@code recordStats()}, logging a synthetic loadSuccess (kept) or
     * loadFailure (removed). Real-Caffeine load counters pin both cleanup branches at zero.
     */
    @Test
    void putRacingCloseCleanupRecordsNoLoadStatsOnRealCaffeine() throws Exception {
        // Branch 1: cleanup finds its own write current and removes it -> no loadFailure.
        runRealCaffeineCleanupScenario(false);
        // Branch 2: cleanup finds a newer direct write and keeps it -> no loadSuccess.
        runRealCaffeineCleanupScenario(true);
    }

    @SuppressWarnings("unchecked")
    @Test
    void putRacingCloseDoesNotRemoveNewerDelegateValue() throws InterruptedException {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final ConcurrentMap<String, String> delegateMap = new ConcurrentHashMap<>();
        final CountDownLatch putStarted = new CountDownLatch(1);
        final CountDownLatch allowPutToFinish = new CountDownLatch(1);

        Mockito.when(delegate.asMap()).thenReturn(delegateMap);
        stubQuietProbe(delegate, delegateMap);
        doAnswer(invocation -> {
            putStarted.countDown();
            assertTrue(allowPutToFinish.await(5, TimeUnit.SECONDS));

            // The wrapper's late write lands after close() invalidated the delegate. Before the
            // wrapper can perform its closed-state cleanup, a direct delegate user replaces it.
            // Cleanup must not erase that newer, externally-owned mapping.
            delegateMap.put("k", "v");
            delegateMap.put("k", "newer-direct-value");
            return null;
        }).when(delegate).put("k", "v");

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final AtomicReference<Throwable> putFailure = new AtomicReference<>();
        final Thread putThread = new Thread(() -> {
            try {
                cache.put("k", "v", 0, 0);
            } catch (final Throwable e) {
                putFailure.set(e);
            }
        });

        try {
            putThread.start();
            assertTrue(putStarted.await(5, TimeUnit.SECONDS));

            cache.close();
            allowPutToFinish.countDown();
            putThread.join(5_000L);

            assertFalse(putThread.isAlive());
            assertInstanceOf(IllegalStateException.class, putFailure.get());
            assertEquals("newer-direct-value", delegateMap.get("k"));
            verify(delegate).invalidateAll();
        } finally {
            allowPutToFinish.countDown();
            putThread.join(5_000L);
            cache.close();
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void putRacingCloseRemovesOwnLateWrite() throws InterruptedException {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final ConcurrentMap<String, String> delegateMap = new ConcurrentHashMap<>();
        final CountDownLatch putStarted = new CountDownLatch(1);
        final CountDownLatch allowPutToFinish = new CountDownLatch(1);

        Mockito.when(delegate.asMap()).thenReturn(delegateMap);
        stubQuietProbe(delegate, delegateMap);
        doAnswer(invocation -> {
            putStarted.countDown();
            assertTrue(allowPutToFinish.await(5, TimeUnit.SECONDS));
            delegateMap.put("k", "v");
            return null;
        }).when(delegate).put("k", "v");

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final AtomicReference<Throwable> putFailure = new AtomicReference<>();
        final Thread putThread = new Thread(() -> {
            try {
                cache.put("k", "v", 0, 0);
            } catch (final Throwable e) {
                putFailure.set(e);
            }
        });

        try {
            putThread.start();
            assertTrue(putStarted.await(5, TimeUnit.SECONDS));

            cache.close();
            allowPutToFinish.countDown();
            putThread.join(5_000L);

            assertFalse(putThread.isAlive());
            assertInstanceOf(IllegalStateException.class, putFailure.get());
            assertFalse(delegateMap.containsKey("k"));
            verify(delegate).invalidateAll();
        } finally {
            allowPutToFinish.countDown();
            putThread.join(5_000L);
            cache.close();
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void putRacingClosePreservesIllegalStateExceptionWhenCleanupThrows() throws InterruptedException {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final CountDownLatch putStarted = new CountDownLatch(1);
        final CountDownLatch allowPutToFinish = new CountDownLatch(1);
        final RuntimeException cleanupFailure = new RuntimeException("ticker failed during post-close probe");

        Mockito.when(delegate.policy()).thenThrow(cleanupFailure);
        doAnswer(invocation -> {
            putStarted.countDown();
            assertTrue(allowPutToFinish.await(5, TimeUnit.SECONDS));
            return null;
        }).when(delegate).put("k", "v");

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final AtomicReference<Throwable> putFailure = new AtomicReference<>();
        final Thread putThread = new Thread(() -> {
            try {
                cache.put("k", "v", 0, 0);
            } catch (final Throwable e) {
                putFailure.set(e);
            }
        });

        try {
            putThread.start();
            assertTrue(putStarted.await(5, TimeUnit.SECONDS));

            cache.close();
            allowPutToFinish.countDown();
            putThread.join(5_000L);

            assertFalse(putThread.isAlive());
            final IllegalStateException thrown = assertInstanceOf(IllegalStateException.class, putFailure.get());
            assertEquals(1, thrown.getSuppressed().length);
            org.junit.jupiter.api.Assertions.assertSame(cleanupFailure, thrown.getSuppressed()[0]);
        } finally {
            allowPutToFinish.countDown();
            putThread.join(5_000L);
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "putIfAbsent", "replace", "compareAndReplace" })
    @SuppressWarnings("unchecked")
    void failingConditionalWriteRacingCloseDiscardsItsLatePublication(final String operation) {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final ConcurrentMap<String, String> map = Mockito.spy(new ConcurrentHashMap<>());
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        Mockito.when(delegate.asMap()).thenReturn(map);
        stubQuietProbe(delegate, map);
        final IllegalStateException failure = new IllegalStateException("post-write failure");
        final org.mockito.stubbing.Answer<Object> publishAndFail = _ -> {
            cache.close();
            map.put("k", "late");
            throw failure;
        };
        doAnswer(publishAndFail).when(map).putIfAbsent("k", "late");
        doAnswer(publishAndFail).when(map).replace("k", "late");
        doAnswer(publishAndFail).when(map).replace("k", "old", "late");
        try {
            assertSame(failure, assertThrows(IllegalStateException.class, () -> {
                switch (operation) {
                    case "putIfAbsent" -> cache.putIfAbsent("k", "late");
                    case "replace" -> cache.replace("k", "late");
                    case "compareAndReplace" -> cache.replace("k", "old", "late");
                    default -> throw new AssertionError(operation);
                }
            }));
            assertTrue(cache.isClosed());
            assertTrue(map.isEmpty());
            verify(map).remove("k", "late");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void failedPutRacingCloseCleansUpOnlyItsOwnPublishedWrite(final boolean replaced) {
        final com.github.benmanes.caffeine.cache.Cache<String, String> real = Caffeine.newBuilder().recordStats().build();
        final AtomicReference<CaffeineCache<String, String>> wrapper = new AtomicReference<>();
        final RuntimeException failure = new RuntimeException("post-write failure");
        final String replacement = new StringBuilder("late").toString(); // Equal content, distinct mapping.
        final CaffeineCache<String, String> cache = new CaffeineCache<>(new ForwardingCaffeineCache(real) {
            @Override
            public void put(final String key, final String value) {
                wrapper.get().close();
                super.put(key, value);
                if (replaced) {
                    super.put(key, replacement);
                }
                throw failure;
            }
        }, true);
        wrapper.set(cache);

        assertSame(failure, assertThrows(RuntimeException.class, () -> cache.put("key", "late")));
        assertTrue(cache.isClosed());
        assertSame(replaced ? replacement : null, real.policy().getIfPresentQuietly("key"));
        assertEquals(0L, real.stats().requestCount());
        assertEquals(0L, real.stats().loadCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void failedPutRacingClosePreservesTheWriteFailureWhenCleanupFails(final boolean sameFailure) {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final RuntimeException failure = new RuntimeException("write failed");
        final Throwable probe = sameFailure ? failure : new AssertionError("cleanup failed");
        doAnswer(invocation -> {
            cache.close();
            throw failure;
        }).when(delegate).put("k", "v");
        Mockito.when(delegate.policy()).thenThrow(probe);

        assertSame(failure, assertThrows(RuntimeException.class, () -> cache.put("k", "v")));
        assertEquals(sameFailure ? 0 : 1, failure.getSuppressed().length);
        if (!sameFailure) {
            assertSame(probe, failure.getSuppressed()[0]);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void failedPutInOpenCacheDoesNotTriggerCleanup(final boolean invalidateOnClose) {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, invalidateOnClose);
        final IllegalArgumentException failure = new IllegalArgumentException("invalid weight");
        Mockito.doThrow(failure).when(delegate).put("k", "v");
        try {
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> cache.put("k", "v")));
            verify(delegate, never()).policy();
            verify(delegate, never()).asMap();
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedLateWritePreservesAnInterruptionDuringCleanup() {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final RuntimeException failure = new RuntimeException("write failed");
        final InterruptedException interrupted = new InterruptedException("checking publication");
        doAnswer(call -> {
            cache.close();
            throw failure;
        }).when(delegate).put("k", "v");
        Mockito.when(delegate.policy()).thenAnswer(call -> {
            throw interrupted;
        });
        try {
            assertSame(failure, assertThrows(RuntimeException.class, () -> cache.put("k", "v")));
            assertSame(interrupted, failure.getSuppressed()[0]);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void removalListenerCloseDoesNotDeadlockWithConcurrentClear() throws InterruptedException {
        assertRemovalListenerDoesNotDeadlock(false, false, "close");
    }

    @Test
    void removalListenerCloseDoesNotDeadlockWithConcurrentClose() throws InterruptedException {
        assertRemovalListenerDoesNotDeadlock(true, false, "close");
    }

    @SuppressWarnings("unchecked")
    @Test
    void removeAdmittedBeforeCloseCanFinishAfterCloseReturns() throws InterruptedException {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final AtomicInteger invalidateCalls = new AtomicInteger();
        final AtomicInteger invalidateAllCalls = new AtomicInteger();
        final CountDownLatch removeStarted = new CountDownLatch(1);
        final CountDownLatch allowRemoveToFinish = new CountDownLatch(1);
        final CountDownLatch closeFinished = new CountDownLatch(1);
        final AtomicReference<Throwable> removeFailure = new AtomicReference<>();

        doAnswer(invocation -> {
            invalidateCalls.incrementAndGet();
            removeStarted.countDown();
            assertTrue(allowRemoveToFinish.await(5, TimeUnit.SECONDS));
            return null;
        }).when(delegate).invalidate("k");
        doAnswer(invocation -> {
            invalidateAllCalls.incrementAndGet();
            return null;
        }).when(delegate).invalidateAll();

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final Thread removeThread = new Thread(() -> {
            try {
                cache.remove("k");
            } catch (final Throwable e) {
                removeFailure.set(e);
            }
        });
        final Thread closeThread = new Thread(() -> {
            cache.close();
            closeFinished.countDown();
        });

        try {
            removeThread.start();
            assertTrue(removeStarted.await(5, TimeUnit.SECONDS));
            closeThread.start();

            // The remove passed its open-state check before close, so close neither waits for it
            // nor makes it fail; it completes against the delegate after close has returned.
            assertTrue(closeFinished.await(5, TimeUnit.SECONDS), "close must not wait for an admitted remove in the delegate");
            assertTrue(removeThread.isAlive(), "the admitted remove remains paused after close returns");
            assertTrue(cache.isClosed());
            assertEquals(1, invalidateAllCalls.get(), "close invalidates the delegate once without waiting for the remove");
            allowRemoveToFinish.countDown();

            removeThread.join(5_000L);
            closeThread.join(5_000L);
            assertFalse(removeThread.isAlive());
            assertFalse(closeThread.isAlive());
            assertNull(removeFailure.get(), "an admitted remove completes normally even though close returned first");
            assertEquals(1, invalidateCalls.get());
            assertThrows(IllegalStateException.class, () -> cache.remove("k"), "a remove started after close is rejected");
            assertEquals(1, invalidateCalls.get(), "a rejected remove never reaches the delegate");
        } finally {
            allowRemoveToFinish.countDown();
            removeThread.join(5_000L);
            closeThread.join(5_000L);
            cache.close();
        }
    }

    /** Argument validation must not wait for an in-flight destructive delegate call (the wrapper holds no lifecycle lock). */
    @Test
    @SuppressWarnings("unchecked")
    void removeRejectsNullBeforeWaitingForDestructiveOperation() throws Exception {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final CountDownLatch clearing = new CountDownLatch(1);
        final CountDownLatch finishClear = new CountDownLatch(1);
        doAnswer(invocation -> {
            clearing.countDown();
            assertTrue(finishClear.await(10, TimeUnit.SECONDS));
            return null;
        }).when(delegate).invalidateAll();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            final Future<?> clear = executor.submit(cache::clear);
            assertTrue(clearing.await(5, TimeUnit.SECONDS));
            final Future<?> rejected = executor.submit(() -> assertThrows(IllegalArgumentException.class, () -> cache.remove(null)));
            rejected.get(5, TimeUnit.SECONDS);
            verify(delegate).invalidateAll();
            Mockito.verifyNoMoreInteractions(delegate);
            finishClear.countDown();
            clear.get(5, TimeUnit.SECONDS);
        } finally {
            finishClear.countDown();
            executor.shutdownNow();
            cache.close();
        }
    }

    @Test
    void retainedDelegateRemovalListenerDoesNotDeadlockWithConcurrentClear() throws InterruptedException {
        for (final String listenerOperation : new String[] { "close", "clear", "remove" }) {
            assertRemovalListenerDoesNotDeadlock(false, true, listenerOperation);
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void statsAndSizeClampNegativeDelegateEstimatesAndSaturatePutCount() throws Exception {
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = mock(com.github.benmanes.caffeine.cache.Cache.class);
        final com.github.benmanes.caffeine.cache.Policy<String, String> policy = mock(com.github.benmanes.caffeine.cache.Policy.class);
        final com.github.benmanes.caffeine.cache.Policy.Eviction<String, String> eviction = mock(com.github.benmanes.caffeine.cache.Policy.Eviction.class);

        Mockito.when(delegate.estimatedSize()).thenReturn(-5L);
        Mockito.when(delegate.stats()).thenReturn(com.github.benmanes.caffeine.cache.stats.CacheStats.empty());
        Mockito.when(delegate.policy()).thenReturn(policy);
        Mockito.when(policy.eviction()).thenReturn(java.util.Optional.of(eviction));
        Mockito.when(eviction.getMaximum()).thenReturn(-10L);

        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate);
        try {
            final java.lang.reflect.Field putCountField = CaffeineCache.class.getDeclaredField("putCount");
            putCountField.setAccessible(true);
            final java.util.concurrent.atomic.LongAdder adder = (java.util.concurrent.atomic.LongAdder) putCountField.get(cache);
            adder.add(Long.MAX_VALUE);
            adder.increment(); // overflows signed long to Long.MIN_VALUE

            assertEquals(0, cache.size());
            final CacheStats stats = cache.stats();
            assertEquals(0, stats.size());
            assertEquals(0, stats.capacity());
            assertEquals(Long.MAX_VALUE, stats.putCount());
        } finally {
            cache.close();
        }
    }

    private CaffeineCache<String, String> newCache() {
        // Use a Supplier to create the underlying Caffeine instance, exercising the Suppliers helper.
        final Supplier<com.github.benmanes.caffeine.cache.Cache<String, String>> supplier = Suppliers
                .of(() -> Caffeine.newBuilder().maximumSize(100).recordStats().build());
        return new CaffeineCache<>(supplier.get());
    }

    /** The closed-state cleanup probes via {@code Policy.getIfPresentQuietly}; mocks must stub it. */
    @SuppressWarnings("unchecked")
    private static void stubQuietProbe(final com.github.benmanes.caffeine.cache.Cache<String, String> delegate,
            final ConcurrentMap<String, String> delegateMap) {
        final com.github.benmanes.caffeine.cache.Policy<String, String> delegatePolicy = mock(com.github.benmanes.caffeine.cache.Policy.class);
        Mockito.when(delegate.policy()).thenReturn(delegatePolicy);
        Mockito.when(delegatePolicy.getIfPresentQuietly("k")).thenAnswer(invocation -> delegateMap.get("k"));
    }

    private void runRealCaffeineCleanupScenario(final boolean directWriteReplacesLateWrite) throws Exception {
        final com.github.benmanes.caffeine.cache.Cache<String, String> real = com.github.benmanes.caffeine.cache.Caffeine.newBuilder().recordStats().build();
        final CountDownLatch putStarted = new CountDownLatch(1);
        final CountDownLatch allowPutToFinish = new CountDownLatch(1);

        final com.github.benmanes.caffeine.cache.Cache<String, String> latchingDelegate = new ForwardingCaffeineCache(real) {
            @Override
            public void put(final String key, final String value) {
                putStarted.countDown();

                try {
                    assertTrue(allowPutToFinish.await(5, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }

                super.put(key, value);

                if (directWriteReplacesLateWrite) {
                    // A direct delegate user replaces the late write before the wrapper's cleanup.
                    // Built via StringBuilder so it is guaranteed to be a distinct String instance.
                    super.put(key, new StringBuilder("newer-direct-value").toString());
                }
            }
        };

        final CaffeineCache<String, String> cache = new CaffeineCache<>(latchingDelegate, true);
        final AtomicReference<Throwable> putFailure = new AtomicReference<>();
        final Thread putThread = new Thread(() -> {
            try {
                cache.put("k", "v", 0, 0);
            } catch (final Throwable e) {
                putFailure.set(e);
            }
        });

        try {
            putThread.start();
            assertTrue(putStarted.await(5, TimeUnit.SECONDS));

            cache.close();
            allowPutToFinish.countDown();
            putThread.join(5_000L);

            assertFalse(putThread.isAlive());
            assertInstanceOf(IllegalStateException.class, putFailure.get());

            if (directWriteReplacesLateWrite) {
                assertEquals("newer-direct-value", real.asMap().get("k"), "the newer direct write must survive the cleanup");
            } else {
                assertFalse(real.asMap().containsKey("k"), "the wrapper's own late write must be removed");
            }

            assertEquals(0L, real.stats().loadSuccessCount(), "cleanup must not record a synthetic load success");
            assertEquals(0L, real.stats().loadFailureCount(), "cleanup must not record a synthetic load failure");
            assertThrows(IllegalStateException.class, cache::stats);
        } finally {
            allowPutToFinish.countDown();
            putThread.join(5_000L);
            cache.close();
        }
    }

    /** Forwards every {@code Cache} method to a real Caffeine instance; tests override what they latch. */
    private static class ForwardingCaffeineCache implements com.github.benmanes.caffeine.cache.Cache<String, String> {
        private final com.github.benmanes.caffeine.cache.Cache<String, String> real;

        ForwardingCaffeineCache(final com.github.benmanes.caffeine.cache.Cache<String, String> real) {
            this.real = real;
        }

        @Override
        public String getIfPresent(final String key) {
            return real.getIfPresent(key);
        }

        @Override
        public String get(final String key, final java.util.function.Function<? super String, ? extends String> mappingFunction) {
            return real.get(key, mappingFunction);
        }

        @Override
        public Map<String, String> getAllPresent(final Iterable<? extends String> keys) {
            return real.getAllPresent(keys);
        }

        @Override
        public Map<String, String> getAll(final Iterable<? extends String> keys,
                final java.util.function.Function<? super Set<? extends String>, ? extends Map<? extends String, ? extends String>> mappingFunction) {
            return real.getAll(keys, mappingFunction);
        }

        @Override
        public void put(final String key, final String value) {
            real.put(key, value);
        }

        @Override
        public void putAll(final Map<? extends String, ? extends String> map) {
            real.putAll(map);
        }

        @Override
        public void invalidate(final String key) {
            real.invalidate(key);
        }

        @Override
        public void invalidateAll(final Iterable<? extends String> keys) {
            real.invalidateAll(keys);
        }

        @Override
        public void invalidateAll() {
            real.invalidateAll();
        }

        @Override
        public long estimatedSize() {
            return real.estimatedSize();
        }

        @Override
        public com.github.benmanes.caffeine.cache.stats.CacheStats stats() {
            return real.stats();
        }

        @Override
        public ConcurrentMap<String, String> asMap() {
            return real.asMap();
        }

        @Override
        public void cleanUp() {
            real.cleanUp();
        }

        @Override
        public com.github.benmanes.caffeine.cache.Policy<String, String> policy() {
            return real.policy();
        }
    }

    private void assertRemovalListenerDoesNotDeadlock(final boolean competingClose, final boolean directWrite, final String listenerOperation)
            throws InterruptedException {
        final CountDownLatch listenerEntered = new CountDownLatch(1);
        final CountDownLatch allowListenerOperation = new CountDownLatch(1);
        final AtomicReference<CaffeineCache<String, String>> cacheRef = new AtomicReference<>();
        final AtomicReference<Throwable> listenerFailure = new AtomicReference<>();
        final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        final AtomicReference<Throwable> competingFailure = new AtomicReference<>();
        final com.github.benmanes.caffeine.cache.Cache<String, String> delegate = Caffeine.newBuilder()
                .maximumSize(1)
                .executor(Runnable::run)
                .<String, String> removalListener((key, value, cause) -> {
                    if (!cause.wasEvicted()) {
                        return;
                    }

                    // Unlike evictionListener, removalListener permits cache modification. With
                    // this supported same-thread executor it still runs under Caffeine's eviction
                    // lock, so a wrapper lifecycle lock must not introduce the reverse lock order.
                    listenerEntered.countDown();
                    try {
                        assertTrue(allowListenerOperation.await(10, TimeUnit.SECONDS));
                        if ("close".equals(listenerOperation)) {
                            cacheRef.get().close();
                        } else if ("clear".equals(listenerOperation)) {
                            cacheRef.get().clear();
                        } else {
                            cacheRef.get().remove("second");
                        }
                    } catch (final Throwable e) {
                        listenerFailure.set(e);
                    }
                })
                .build();
        final CaffeineCache<String, String> cache = new CaffeineCache<>(delegate, true);
        cacheRef.set(cache);
        cache.put("first", "first");
        final Thread writer = new Thread(() -> {
            try {
                if (directWrite) {
                    delegate.put("second", "second");
                } else {
                    cache.put("second", "second");
                }
            } catch (final Throwable e) {
                writerFailure.set(e);
            }
        }, "caffeine-removal-listener-writer");
        final Thread competing = new Thread(() -> {
            try {
                if (competingClose) {
                    cache.close();
                } else {
                    cache.clear();
                }
            } catch (final Throwable e) {
                competingFailure.set(e);
            }
        }, "caffeine-competing-destructive-operation");
        // A regression forms an uninterruptible ReentrantLock cycle. Daemon threads allow the
        // failing test fork to exit; never invoke close again on that deadlocked instance.
        writer.setDaemon(true);
        competing.setDaemon(true);

        try {
            writer.start();
            assertTrue(listenerEntered.await(5, TimeUnit.SECONDS));
            competing.start();

            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (competing.getState() != Thread.State.WAITING && competing.isAlive() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertEquals(Thread.State.WAITING, competing.getState(), "the competing operation must reach the locked delegate");
            allowListenerOperation.countDown();

            writer.join(5_000L);
            competing.join(5_000L);
            assertFalse(writer.isAlive(), "removalListener " + listenerOperation + " must not deadlock with a concurrent destructive operation");
            assertFalse(competing.isAlive(), "the competing destructive operation must finish");
            assertNull(listenerFailure.get());
            assertNull(competingFailure.get());
            if (!directWrite && "close".equals(listenerOperation) && writerFailure.get() != null) {
                assertInstanceOf(IllegalStateException.class, writerFailure.get(), "an in-flight put may observe the callback's close");
            } else {
                assertNull(writerFailure.get());
            }
            assertEquals("close".equals(listenerOperation), cache.isClosed());
            assertEquals(0, delegate.estimatedSize());
        } finally {
            allowListenerOperation.countDown();
            if (!writer.isAlive() && !competing.isAlive()) {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void concurrentCloseWithInvalidateOnCloseDiscardsLateWritesFromPutIfAbsentReplaceAndPutAll() {
        // 1. putIfAbsent: close() finishes invalidateAll(), then the late write lands in delegate
        final com.github.benmanes.caffeine.cache.Cache<String, String> real1 = Caffeine.newBuilder().build();
        final java.util.concurrent.ConcurrentMap<String, String> map1 = Mockito.spy(real1.asMap());
        final com.github.benmanes.caffeine.cache.Cache<String, String> del1 = Mockito.spy(real1);
        Mockito.when(del1.asMap()).thenReturn(map1);
        final CaffeineCache<String, String> c1 = new CaffeineCache<>(del1, true);
        doAnswer(inv -> {
            c1.close();
            return real1.asMap().putIfAbsent("k1", "v1");
        }).when(map1).putIfAbsent("k1", "v1");
        assertThrows(IllegalStateException.class, () -> c1.putIfAbsent("k1", "v1"));
        assertTrue(c1.isClosed());
        assertNull(real1.getIfPresent("k1"));

        // 2. replace(k, v): close() finishes invalidateAll(), then the late replacement lands in delegate
        final com.github.benmanes.caffeine.cache.Cache<String, String> real2 = Caffeine.newBuilder().build();
        final java.util.concurrent.ConcurrentMap<String, String> map2 = Mockito.spy(real2.asMap());
        final com.github.benmanes.caffeine.cache.Cache<String, String> del2 = Mockito.spy(real2);
        Mockito.when(del2.asMap()).thenReturn(map2);
        final CaffeineCache<String, String> c2 = new CaffeineCache<>(del2, true);
        doAnswer(inv -> {
            c2.close();
            real2.put("k2", "new");
            return "old";
        }).when(map2).replace("k2", "new");
        assertThrows(IllegalStateException.class, () -> c2.replace("k2", "new"));
        assertTrue(c2.isClosed());
        assertNull(real2.getIfPresent("k2"));

        // 3. replace(k, oldV, newV): close() finishes invalidateAll(), then the late CAS replacement lands
        final com.github.benmanes.caffeine.cache.Cache<String, String> real3 = Caffeine.newBuilder().build();
        final java.util.concurrent.ConcurrentMap<String, String> map3 = Mockito.spy(real3.asMap());
        final com.github.benmanes.caffeine.cache.Cache<String, String> del3 = Mockito.spy(real3);
        Mockito.when(del3.asMap()).thenReturn(map3);
        final CaffeineCache<String, String> c3 = new CaffeineCache<>(del3, true);
        doAnswer(inv -> {
            c3.close();
            real3.put("k3", "new");
            return true;
        }).when(map3).replace("k3", "old", "new");
        assertThrows(IllegalStateException.class, () -> c3.replace("k3", "old", "new"));
        assertTrue(c3.isClosed());
        assertNull(real3.getIfPresent("k3"));

        // 4. putAll: close() finishes invalidateAll() mid-batch; written entry is discarded and subsequent entries are not written
        final com.github.benmanes.caffeine.cache.Cache<String, String> real4 = Caffeine.newBuilder().build();
        final com.github.benmanes.caffeine.cache.Cache<String, String> del4 = Mockito.spy(real4);
        final CaffeineCache<String, String> c4 = new CaffeineCache<>(del4, true);
        final Map<String, String> batch = new java.util.LinkedHashMap<>();
        batch.put("k4", "v4");
        batch.put("k5", "v5");
        doAnswer(inv -> {
            c4.close();
            real4.put("k4", "v4");
            return null;
        }).when(del4).put("k4", "v4");
        assertThrows(IllegalStateException.class, () -> c4.putAll(batch));
        assertTrue(c4.isClosed());
        assertNull(real4.getIfPresent("k4"));
        assertNull(real4.getIfPresent("k5"));
        verify(del4, never()).put("k5", "v5");
    }
}
