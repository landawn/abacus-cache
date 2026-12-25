/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.landawn.abacus.pool.EvictionPolicy;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.PoolStats;
import com.landawn.abacus.pool.PoolableAdapter;

class LocalCacheTest {

    // Construction

    @Test
    void capacityOnlyConstructorCreatesAUsablePoolOfTheRequestedSize() {
        final LocalCache<String, String> capCache = new LocalCache<>(16);
        try {
            assertEquals(16, capCache.stats().capacity());
            assertTrue(capCache.put("a", "1"));
            assertEquals("1", capCache.getOrNull("a"));
        } finally {
            capCache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, -1 })
    void constructorRejectsNonPositiveCapacity(final int capacity) {
        assertThrows(IllegalArgumentException.class, () -> new LocalCache<String, String>(capacity, 0));
    }

    @Test
    void constructorRejectsNegativeEvictionDelay() {
        assertThrows(IllegalArgumentException.class, () -> new LocalCache<String, String>(100, -1));
    }

    @Test
    void constructorsRejectANullPool() {
        assertThrows(IllegalArgumentException.class, () -> new LocalCache<String, String>(null, 0L, 0L));
        assertThrows(IllegalArgumentException.class, () -> new LocalCache<String, String>(null));
    }

    @Test
    void poolOnlyConstructorUsesTheDefaultExpirationLimits() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = PoolFactory.createKeyedObjectPool(8, 0);
        final LocalCache<String, String> poolCache = new LocalCache<>(pool);
        try {
            assertEquals(Cache.DEFAULT_LIVE_TIME, poolCache.defaultLiveTime);
            assertEquals(Cache.DEFAULT_MAX_IDLE_TIME, poolCache.defaultMaxIdleTime);
            assertTrue(poolCache.put("b", "2"));
            assertEquals("2", poolCache.getOrNull("b"));
        } finally {
            poolCache.close();
        }
    }

    @Test
    void customPoolStoresAndReturnsValuesWithExplicitDefaults() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = PoolFactory.createKeyedObjectPool(50, 0);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 60_000L, 30_000L);
        try {
            assertTrue(cache.put("k", "v"));
            assertEquals("v", cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void preexistingNullValuedPoolEntryCountsAsAHitAndClearKeepsPoolCounters() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = PoolFactory.createKeyedObjectPool(8, 0);
        final PoolableAdapter<String> entry = PoolableAdapter.of(null);
        pool.put("key", entry);
        final LocalCache<String, String> cache = new LocalCache<>(pool);
        try {
            assertTrue(cache.containsKey("key"));
            assertFalse(cache.get("key").isPresent());
            assertThrows(IllegalArgumentException.class, () -> cache.put("key", null));
            cache.clear();
            assertEquals(0, cache.size());
            final CacheStats stats = cache.stats();
            assertEquals(1L, stats.putCount());
            assertEquals(1L, stats.hitCount());
            assertEquals(0L, stats.missCount());
        } finally {
            cache.close();
        }
    }

    // put with explicit expiration limits

    // Poolable.wrap requires positive durations even though the cache accepts disabled limits.
    @ParameterizedTest(name = "{0}, liveTime = {2}, maxIdleTime = {3}")
    @CsvSource({ "k, v, -1, -1", "user:123, John, 3600000, 1800000", "config:app, configData, 0, 0", "temp:data, data, 0, 5000" })
    void putStoresValuesWithPositiveOrDisabledExpirationLimits(final String key, final String value, final long liveTime, final long maxIdleTime) {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            assertTrue(cache.put(key, value, liveTime, maxIdleTime));
            assertEquals(value, cache.getOrNull(key));
            assertTrue(cache.containsKey(key));
        } finally {
            cache.close();
        }
    }

    /**
     * Pins the dependency's overflow-safe expiration arithmetic: createdTime + Long.MAX_VALUE must
     * not wrap around and make a "never expires" entry look expired immediately.
     */
    @Test
    void putMaxValueTimesDoNotOverflowIntoExpiry() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            assertTrue(cache.put("k", "v", Long.MAX_VALUE, Long.MAX_VALUE));
            assertTrue(cache.containsKey("k"));
            assertEquals("v", cache.getOrNull("k"));
            assertEquals(0L, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    /** A non-positive liveTime disables only the TTL: a positive maxIdleTime must still expire the entry. */
    @Test
    void putNonPositiveLiveTimeIdleTimeoutStillApplies() throws Exception {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            assertTrue(cache.put("k", "v", 0, 50));

            awaitCondition("idle entry to expire", () -> !cache.containsKey("k"));

            assertNull(cache.getOrNull("k"));
            assertEquals(0, cache.size());
        } finally {
            cache.close();
        }
    }

    // put at capacity and replacement failures

    /**
     * Pins the documented replacement semantics against the default pool: replacing an existing key
     * in a full cache detaches the old mapping first, so the replacement is admitted without a
     * capacity rejection and without evicting an unrelated entry.
     */
    @ParameterizedTest(name = "capacity = {0}")
    @ValueSource(ints = { 2, 10 })
    void replacementInAFullCacheCountsAWriteWithoutEviction(final int capacity) {
        final LocalCache<String, String> cache = new LocalCache<>(capacity, 0);
        try {
            for (int i = 0; i < capacity; i++) {
                assertTrue(cache.put("k" + i, "v" + i));
            }

            final int replacedIndex = capacity / 3;
            assertTrue(cache.put("k" + replacedIndex, "replaced"));

            assertEquals(capacity, cache.size());
            assertEquals(0L, cache.stats().evictionCount());
            assertEquals(capacity + 1L, cache.stats().putCount());
            for (int i = 0; i < capacity; i++) {
                final String key = "k" + i;
                assertTrue(cache.containsKey(key));
                assertEquals(i == replacedIndex ? "replaced" : "v" + i, cache.getOrNull(key));
            }
        } finally {
            cache.close();
        }
    }

    /**
     * Pins the documented capacity eviction of the default pool: admitting a new key into a full
     * cache evicts {@code max(1, 20%)} of the entries, choosing the oldest last-access times.
     */
    @Test
    void putNewKeyIntoFullCacheEvictsLeastRecentlyAccessedBatch() {
        final LocalCache<String, String> cache = new LocalCache<>(10, 0);
        try {
            for (int i = 0; i < 10; i++) {
                assertTrue(cache.put("k" + i, "v" + i));
            }

            // Give k2..k9 a strictly later last-access time than k0 and k1.
            awaitClockTick();
            for (int i = 2; i < 10; i++) {
                assertNotNull(cache.getOrNull("k" + i));
            }

            assertTrue(cache.put("new", "v"));

            assertEquals(9, cache.size());
            assertEquals(2L, cache.stats().evictionCount());
            assertFalse(cache.containsKey("k0"));
            assertFalse(cache.containsKey("k1"));
            assertTrue(cache.containsKey("new"));
            for (int i = 2; i < 10; i++) {
                assertTrue(cache.containsKey("k" + i));
            }
        } finally {
            cache.close();
        }
    }

    /**
     * Pins the replacement-failure semantics documented on {@link LocalCache#put(Object, Object, long, long)}
     * and referenced by the {@link Cache#put(Object, Object)} contract: the pool detaches the previous
     * mapping before admitting its replacement, so a replacement rejected by a memory limit leaves the
     * key unmapped rather than keeping the old value. The detached entry is a replacement, not an eviction.
     */
    @Test
    void rejectedReplacementDropsThePreviousMapping() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = PoolFactory.createKeyedObjectPool(10, 0, EvictionPolicy.LAST_ACCESS_TIME, 100L,
                (key, wrapper) -> wrapper.value().length());
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0L, 0L);
        try {
            assertTrue(cache.put("k", "small"));
            assertFalse(cache.put("k", "x".repeat(101)), "a value larger than the whole memory limit is never admitted");

            assertNull(cache.getOrNull("k"));
            assertFalse(cache.containsKey("k"));
            assertEquals(0, cache.size());

            final CacheStats stats = cache.stats();
            assertEquals(1L, stats.putCount());
            assertEquals(0L, stats.evictionCount());
            assertEquals(100L, stats.maxMemory());
            assertEquals(0L, stats.dataSize());
        } finally {
            cache.close();
        }
    }

    // remove

    @Test
    void removeClearsTheDefaultMappingAndUpdatesSize() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            assertTrue(cache.put("a", "1"));
            assertEquals("1", cache.getOrNull("a"));

            cache.remove("a");
            assertNull(cache.getOrNull("a"));
            assertEquals(0, cache.size());
        } finally {
            cache.close();
        }
    }

    // containsKey

    /**
     * Pins the documented rule that {@code containsKey} does not refresh last-access time: entries
     * probed only with {@code containsKey} stay the oldest and are the ones evicted.
     */
    @Test
    void containsKeyDoesNotProtectAnEntryFromCapacityEviction() {
        final LocalCache<String, String> cache = new LocalCache<>(10, 0);
        try {
            for (int i = 0; i < 10; i++) {
                assertTrue(cache.put("k" + i, "v" + i));
            }

            awaitClockTick();
            // k2..k9 are read, which refreshes their last-access time.
            for (int i = 2; i < 10; i++) {
                assertNotNull(cache.getOrNull("k" + i));
            }

            // Probed last: if containsKey refreshed access, k0 and k1 would become the newest
            // entries and k2/k3 would be evicted instead.
            awaitClockTick();
            assertTrue(cache.containsKey("k0"));
            assertTrue(cache.containsKey("k1"));

            assertTrue(cache.put("new", "v"));

            assertEquals(2L, cache.stats().evictionCount());
            assertFalse(cache.containsKey("k0"));
            assertFalse(cache.containsKey("k1"));
            for (int i = 2; i < 10; i++) {
                assertTrue(cache.containsKey("k" + i));
            }
        } finally {
            cache.close();
        }
    }

    /**
     * Pins the documented "not a side-effect-free probe" behavior: containsKey on an expired entry
     * reclaims it as an eviction (visible in size, keySet and evictionCount) without counting a get.
     */
    @Test
    void containsKeyReclaimsAnExpiredEntryAsAnEvictionWithoutCountingAGet() throws Exception {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            assertTrue(cache.put("expiring", "1", 5, 0));
            assertTrue(cache.put("live", "2"));

            awaitCondition("TTL entry to expire", () -> !cache.containsKey("expiring"));

            assertFalse(cache.containsKey("expiring"));
            assertEquals(1, cache.size());
            assertEquals(Set.of("live"), cache.keySet());

            final CacheStats stats = cache.stats();
            assertEquals(1L, stats.evictionCount());
            assertEquals(0L, stats.getCount());
            assertEquals(0L, stats.hitCount());
            assertEquals(0L, stats.missCount());

            assertNull(cache.getOrNull("expiring"));
        } finally {
            cache.close();
        }
    }

    // keySet and size

    @Test
    void keySetAndSizeReflectBothStoredEntries() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            cache.put("a", "1");
            cache.put("b", "2");
            assertEquals(2, cache.size());
            final Set<String> keys = cache.keySet();
            assertEquals(2, keys.size());
            assertTrue(keys.contains("a"));
            assertTrue(keys.contains("b"));
        } finally {
            cache.close();
        }
    }

    /** Pins the documented snapshot semantics of keySet() for the default pool, in both directions. */
    @Test
    void keySetIsADetachedSnapshot() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            cache.put("a", "1");
            cache.put("b", "2");

            final Set<String> keys = cache.keySet();
            cache.put("c", "3");
            cache.remove("a");
            assertEquals(Set.of("a", "b"), keys, "later cache changes must not show through the snapshot");

            keys.remove("b");
            keys.add("z");
            assertEquals(Set.of("b", "c"), cache.keySet(), "changes to the snapshot must not reach the cache");
            assertEquals("2", cache.getOrNull("b"));
            assertNull(cache.getOrNull("z"));
        } finally {
            cache.close();
        }
    }

    // clear

    @Test
    void clearRemovesEntries() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            cache.put("a", "1");
            cache.put("b", "2");
            cache.clear();
            assertEquals(0, cache.size());
        } finally {
            cache.close();
        }
    }

    // stats

    @Test
    void statsReportsCounters() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        try {
            cache.put("a", "1");
            cache.getOrNull("a");
            cache.getOrNull("missing");
            final CacheStats stats = cache.stats();
            assertNotNull(stats);
            assertEquals(100, stats.capacity());
            assertEquals(1, stats.size());
            assertEquals(1, stats.putCount());
            assertEquals(2, stats.getCount());
            assertEquals(1, stats.hitCount());
            assertEquals(1, stats.missCount());
            // Documented: the default pool tracks no memory, so both report the -1 sentinel.
            assertEquals(-1L, stats.maxMemory());
            assertEquals(-1L, stats.dataSize());
        } finally {
            cache.close();
        }
    }

    @Test
    void measuredPoolWithoutALimitReportsBytesAtAdmissionUntilTheNextPut() {
        final KeyedObjectPool<String, PoolableAdapter<ByteBuffer>> pool = PoolFactory.createKeyedObjectPool(2, 0, EvictionPolicy.LAST_ACCESS_TIME, 0L,
                (key, wrapper) -> wrapper.value().remaining());
        final LocalCache<String, ByteBuffer> cache = new LocalCache<>(pool, 0L, 0L);
        try {
            final ByteBuffer value = ByteBuffer.allocate(8);
            assertTrue(cache.put("k", value));
            value.position(3);
            assertSame(value, cache.getOrNull("k"));
            assertEquals(-1, cache.stats().maxMemory());
            assertEquals(8, cache.stats().dataSize());

            assertTrue(cache.put("k", value));
            assertEquals(5, cache.stats().dataSize());
            cache.remove("k");
            assertEquals(0, cache.stats().dataSize());
        } finally {
            cache.close();
        }
    }

    /**
     * Regression test for the stats() crash on drifted memory accounting.
     *
     * <p>A custom or otherwise non-standard pool can report drifted memory accounting. Current
     * {@link PoolStats} constructors validate these fields, so a mock is used to exercise the
     * adapter's defensive normalization directly. Before the fix, {@code LocalCache.stats()}
     * forwarded the raw negative values into {@code CacheStats}, whose compact constructor threw
     * {@code IllegalArgumentException} — so a pure monitoring call crashed. The fix clamps
     * {@code maxMemory}/{@code dataSize} to the {@code -1} "not tracked" sentinel.
     */
    @Test
    @SuppressWarnings("unchecked")
    void statsNegativePoolMemoryAccountingClampedInsteadOfThrowing() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final PoolStats poolStats = mock(PoolStats.class);
        when(poolStats.capacity()).thenReturn(100);
        when(poolStats.size()).thenReturn(1);
        when(poolStats.putCount()).thenReturn(2L);
        when(poolStats.getCount()).thenReturn(3L);
        when(poolStats.hitCount()).thenReturn(2L);
        when(poolStats.missCount()).thenReturn(1L);
        when(poolStats.evictionCount()).thenReturn(0L);
        when(poolStats.maxMemory()).thenReturn(-7L);
        when(poolStats.dataSize()).thenReturn(-5L);
        when(pool.stats()).thenReturn(poolStats);

        final LocalCache<String, String> cache = new LocalCache<>(pool, 60_000L, 30_000L);
        try {
            final CacheStats stats = assertDoesNotThrow(cache::stats);
            assertEquals(100, stats.capacity());
            assertEquals(-1, stats.maxMemory());
            assertEquals(-1, stats.dataSize());
        } finally {
            cache.close();
        }
    }

    /**
     * stats() passes a valid pool snapshot through unchanged. Drifted memory accounting never reaches
     * it from a real pool, because PoolStats itself rejects it (the second half of this test pins that
     * assumption); the defensive -1 mapping in stats() is covered by
     * statsNegativePoolMemoryAccountingClampedInsteadOfThrowing.
     */
    @Test
    @SuppressWarnings("unchecked")
    void statsPassesThroughPoolSnapshotBecausePoolStatsRejectsDriftedMemoryAccounting() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        when(pool.stats()).thenReturn(new PoolStats(100, 1, 2L, 3L, 2L, 1L, 0L, 1024L, 512L));

        final LocalCache<String, String> cache = new LocalCache<>(pool, 60_000L, 30_000L);
        try {
            assertEquals(new CacheStats(100, 1, 2L, 3L, 2L, 1L, 0L, 1024L, 512L), cache.stats());
        } finally {
            cache.close();
        }

        for (final long drifted : new long[] { -2L, -5L }) {
            assertThrows(IllegalArgumentException.class, () -> new PoolStats(100, 1, 2L, 3L, 2L, 1L, 0L, 1024L, drifted), "dataSize=" + drifted);
        }

        assertThrows(IllegalArgumentException.class, () -> new PoolStats(100, 1, 2L, 3L, 2L, 1L, 0L, 1024L, -1L),
                "a memory limit implies tracking, so -1 must be rejected");
    }

    // close and isClosed

    /** Pins the documented ownership transfer: closing the cache closes the supplied pool. */
    @Test
    void closeClosesTheSuppliedPool() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = PoolFactory.createKeyedObjectPool(10, 0);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0L, 0L);
        cache.put("k", "v");

        cache.close();

        assertTrue(pool.isClosed());
        assertThrows(IllegalStateException.class, pool::size);
    }

    @Test
    @SuppressWarnings("unchecked")
    void recursivePoolShutdownClosesTheDelegateOnce() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        Mockito.doAnswer(invocation -> {
            cache.close();
            return null;
        }).when(pool).close();

        cache.close();
        assertTrue(cache.isClosed());
        Mockito.verify(pool).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void poolShutdownCanWaitForAWorkerThatClosesTheCache() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        Mockito.doAnswer(invocation -> {
            final FutureTask<Void> worker = new FutureTask<>(cache::close, null);
            Thread.startVirtualThread(worker);
            // Bound the wait so a regression cannot deadlock the test JVM.
            worker.get(5, TimeUnit.SECONDS);
            return null;
        }).doNothing().when(pool).close();

        cache.close();
        assertTrue(cache.isClosed());
        Mockito.verify(pool).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void inFlightOperationKeepsItsPoolReferenceWhenCloseDetachesIt() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        // Model a close between observing an open pool and dispatching the operation.
        when(pool.isClosed()).thenAnswer(invocation -> {
            cache.close();
            return false;
        });
        final IllegalStateException closed = new IllegalStateException("pool closed");
        when(pool.size()).thenThrow(closed);

        assertSame(closed, assertThrows(IllegalStateException.class, cache::size));
        assertTrue(cache.isClosed());
        assertThrows(IllegalStateException.class, cache::size);
        Mockito.verify(pool).size();
    }

    @Test
    @SuppressWarnings("unchecked")
    void shutdownDoesNotDependOnAWorkingStateProbe() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        when(pool.isClosed()).thenThrow(new IllegalStateException("state unavailable"));

        cache.close();
        cache.close();
        assertTrue(cache.isClosed());
        Mockito.verify(pool).close();
        Mockito.verify(pool, Mockito.never()).isClosed();
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedPoolCleanupDetachesAnAlreadyClosedPool() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        final IllegalStateException failure = new IllegalStateException("cleanup failed");
        when(pool.isClosed()).thenReturn(true).thenThrow(new AssertionError("pool should be detached"));
        Mockito.doThrow(failure).when(pool).close();

        assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
        assertTrue(cache.isClosed());
        cache.close();
        assertThrows(IllegalStateException.class, cache::size);
        Mockito.verify(pool).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void failedStateCheckPreservesTheShutdownFailureAndAllowsRetry(final boolean sameFailure) {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        final IllegalStateException failure = new IllegalStateException("shutdown failed");
        final IllegalStateException earlier = new IllegalStateException("earlier cleanup failure");
        failure.addSuppressed(earlier);
        final IllegalStateException probe = sameFailure ? failure : new IllegalStateException("state unknown");
        when(pool.isClosed()).thenThrow(probe);
        Mockito.doThrow(failure).doThrow(failure).doNothing().when(pool).close();

        // A retry can see the exact same two exception objects from a custom pool.
        assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
        assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
        assertEquals(sameFailure ? 1 : 2, failure.getSuppressed().length);
        assertSame(earlier, failure.getSuppressed()[0]);
        if (!sameFailure) {
            assertSame(probe, failure.getSuppressed()[1]);
        }
        cache.close();
        assertTrue(cache.isClosed());
        Mockito.verify(pool, Mockito.times(3)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedPoolShutdownPreservesInterruptionDuringStateCheck() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool);
        final IllegalStateException failure = new IllegalStateException("cleanup failed");
        final InterruptedException probe = new InterruptedException("interrupted while checking state");
        Mockito.doThrow(failure).doNothing().when(pool).close();
        when(pool.isClosed()).thenAnswer(call -> {
            throw probe;
        });

        try {
            assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
            assertSame(probe, failure.getSuppressed()[0]);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            cache.close();
        }
        assertTrue(cache.isClosed());
    }

    @Test
    @SuppressWarnings("unchecked")
    void closeKeepsAPendingInterruptEvenWhenThePoolConsumesIt() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool);
        Mockito.doAnswer(call -> {
            Thread.interrupted();
            return null;
        }).when(pool).close();
        Thread.currentThread().interrupt();
        try {
            cache.close();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        assertTrue(cache.isClosed());
    }

    @Test
    @SuppressWarnings("unchecked")
    void undeclaredStateFailureDoesNotMaskTheOriginalCleanupFailure() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        final IOException failure = new IOException("cleanup failed");
        final IOException probe = new IOException("state unknown");
        // A non-Java implementation may throw a checked exception from either callback.
        Mockito.doAnswer(invocation -> {
            throw failure;
        }).doNothing().when(pool).close();
        when(pool.isClosed()).thenAnswer(invocation -> {
            throw probe;
        });

        assertSame(failure, assertThrows(IOException.class, cache::close));
        assertSame(probe, failure.getSuppressed()[0]);
        cache.close();
        assertTrue(cache.isClosed());
        Mockito.verify(pool, Mockito.times(2)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    void closeRetriesFailedShutdownAndReleasesACustomPoolOnlyOnce() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0, 0);
        Mockito.doThrow(new IllegalStateException("busy")).doNothing().when(pool).close();

        assertThrows(IllegalStateException.class, cache::close);
        assertFalse(cache.isClosed());
        cache.close();
        cache.close();
        assertTrue(cache.isClosed());
        Mockito.verify(pool, Mockito.times(2)).close();
        assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void operationsRejectedWhileCloseIsInProgress() throws Exception {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final CountDownLatch closeEntered = new CountDownLatch(1);
        final CountDownLatch finishClose = new CountDownLatch(1);
        final AtomicBoolean firstClose = new AtomicBoolean(true);

        Mockito.doAnswer(invocation -> {
            if (firstClose.compareAndSet(true, false)) {
                closeEntered.countDown();
                assertTrue(finishClose.await(5, TimeUnit.SECONDS));
                throw new IllegalStateException("shutdown failed");
            }
            return null;
        }).when(pool).close();
        when(pool.isClosed()).thenReturn(false);

        final LocalCache<String, String> cache = new LocalCache<>(pool, 0L, 0L);
        cache.setProperty("region", "east");
        final FutureTask<Throwable> closeTask = new FutureTask<>(() -> {
            try {
                cache.close();
                return null;
            } catch (final Throwable t) {
                return t;
            }
        });
        final Thread closingThread = new Thread(closeTask);
        closingThread.start();
        try {
            assertTrue(closeEntered.await(5, TimeUnit.SECONDS));
            // A concurrent close() returns immediately, and subsequent operations must NOT slip into the closing pool.
            cache.close();
            assertThrows(IllegalStateException.class, () -> cache.put("k", "v"));
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
            assertThrows(IllegalStateException.class, cache::size);
            assertThrows(IllegalStateException.class, () -> cache.setProperty("region", "west"));
            assertThrows(IllegalStateException.class, () -> cache.removeProperty("region"));
            assertEquals("east", cache.getProperty("region"));
            Mockito.verify(pool, Mockito.never()).size();
            Mockito.verify(pool, Mockito.never()).get("k");

            // Allow first close to fail with pool still open; retry must still succeed.
            finishClose.countDown();
            assertInstanceOf(IllegalStateException.class, closeTask.get(5, TimeUnit.SECONDS));
            assertFalse(cache.isClosed());
            assertEquals("east", cache.setProperty("region", "west"));
            assertEquals("west", cache.removeProperty("region"));
            cache.close();
            assertTrue(cache.isClosed());
        } finally {
            finishClose.countDown();
            closingThread.join(5_000L);
        }
    }

    /** The state check runs before argument validation: a closed cache reports ISE even for a null key/value. */
    @Test
    void keyOperationsAfterCloseNullArgsThrowIllegalStateExceptionFirst() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.getOrNull(null));
        assertThrows(IllegalStateException.class, () -> cache.put(null, null, 1000, 1000));
        assertThrows(IllegalStateException.class, () -> cache.remove(null));
        assertThrows(IllegalStateException.class, () -> cache.containsKey(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void allDataOperationsAfterCloseThrowEvenWithPermissiveCustomPool() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = mock(KeyedObjectPool.class);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 60_000L, 30_000L);
        cache.close();

        assertThrows(IllegalStateException.class, cache::keySet);
        assertThrows(IllegalStateException.class, cache::size);
        assertThrows(IllegalStateException.class, cache::clear);
        assertThrows(IllegalStateException.class, cache::stats);
        Mockito.verify(pool, Mockito.never()).keySet();
        Mockito.verify(pool, Mockito.never()).size();
        Mockito.verify(pool, Mockito.never()).clear();
        Mockito.verify(pool, Mockito.never()).stats();
    }

    /** Every data operation documents and enforces {@code @throws IllegalStateException} after close. */
    @Test
    void operationsAfterCloseThrowIllegalStateException() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        cache.put("k", "v");
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
        assertThrows(IllegalStateException.class, () -> cache.put("k", "v2"));
        assertThrows(IllegalStateException.class, () -> cache.remove("k"));
        assertThrows(IllegalStateException.class, () -> cache.containsKey("k"));
        assertThrows(IllegalStateException.class, cache::keySet);
        assertThrows(IllegalStateException.class, cache::size);
        assertThrows(IllegalStateException.class, cache::clear);
        assertThrows(IllegalStateException.class, cache::stats);
    }

    @Test
    void isClosedReflectsLifecycle() {
        final LocalCache<String, String> cache = new LocalCache<>(100, 0);
        assertFalse(cache.isClosed());
        cache.close();
        assertTrue(cache.isClosed());
        assertDoesNotThrow(cache::close, "close() is idempotent");
        assertTrue(cache.isClosed());
    }

    /** Pins the documented rule that isClosed() also reports a supplied pool closed directly by its supplier. */
    @Test
    void closingTheSuppliedPoolDirectlyClosesTheCache() {
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = PoolFactory.createKeyedObjectPool(10, 0);
        final LocalCache<String, String> cache = new LocalCache<>(pool, 0L, 0L);
        cache.put("k", "v");

        pool.close();

        assertTrue(cache.isClosed());
        assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
        assertThrows(IllegalStateException.class, () -> cache.setProperty("p", "v"));
        assertDoesNotThrow(cache::close);
    }

    @Test
    @SuppressWarnings("unchecked")
    void concurrentFailedCloseAndReadObserveConsistentState() throws Exception {
        final RuntimeException closeFailure = new RuntimeException("close busy") {
            private static final long serialVersionUID = 1L;

            @Override
            public Throwable fillInStackTrace() {
                return this;
            }
        };
        final AtomicBoolean allowClose = new AtomicBoolean();
        final KeyedObjectPool<String, PoolableAdapter<String>> pool = (KeyedObjectPool<String, PoolableAdapter<String>>) Proxy.newProxyInstance(
                KeyedObjectPool.class.getClassLoader(), new Class<?>[] { KeyedObjectPool.class }, (proxy, method, args) -> switch (method.getName()) {
                    case "close" -> {
                        if (!allowClose.get()) {
                            throw closeFailure;
                        }
                        yield null;
                    }
                    case "isClosed" -> false;
                    case "size" -> 1;
                    default -> throw new UnsupportedOperationException(method.getName());
                });

        final LocalCache<String, String> cache = new LocalCache<>(pool, 0L, 0L);
        final AtomicBoolean done = new AtomicBoolean();
        final AtomicReference<Throwable> closerFailure = new AtomicReference<>();
        final CountDownLatch closerStarted = new CountDownLatch(1);
        final Thread closer = new Thread(() -> {
            closerStarted.countDown();
            while (!done.get()) {
                try {
                    cache.close();
                } catch (final RuntimeException e) {
                    if (e != closeFailure) {
                        closerFailure.set(e);
                        break;
                    }
                }
            }
        }, "local-cache-close-race");
        closer.start();

        try {
            assertTrue(closerStarted.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < 100_000; i++) {
                try {
                    assertEquals(1, cache.size());
                } catch (final IllegalStateException expected) {
                    // Concurrent close attempt was active when openPool() checked closing.
                }
            }
        } finally {
            done.set(true);
            closer.join(5_000L);
            allowClose.set(true);
            cache.close();
        }

        assertFalse(closer.isAlive());
        assertNull(closerFailure.get());
        assertTrue(cache.isClosed());
    }

    // Timing helper

    private static void awaitClockTick() {
        final long now = System.currentTimeMillis();
        awaitCondition("pool access timestamps to advance", () -> System.currentTimeMillis() > now);
    }
}
