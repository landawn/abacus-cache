/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/** Reads of store-owned bytes, stale disk mappings and interruptions. */
class OffHeapCacheDiskReadTest {

    // getOrNull

    /** A store may retain and return its own array; disk reads must never expose that mutable array. */
    @Test
    void diskReadReturnsDefensiveCopy() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final byte[] expected = { 1, 2, 3, 4 };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("k", expected));

            final byte[] firstRead = cache.getOrNull("k");
            firstRead[0] = 99;

            assertArrayEquals(expected, cache.getOrNull("k"), "mutating a returned value must not alter the disk-resident cache entry");
            assertArrayEquals(expected, backing.get("k"), "the store's retained array must remain private");
        } finally {
            cache.close();
        }
    }

    @Test
    void corruptedStoreValueIsRejectedAndTheMappingCanRecover() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("key", new byte[] { 1, 2, 3 }));
            backing.put("key", new byte[] { 9 });
            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
            assertTrue(failure.getMessage().contains("does not match expected size"));
            backing.put("key", new byte[] { 1, 2, 3 });
            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("key"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void missingStoreBytesRetireTheMappingWithoutAnEvictionOrSecondRead(final boolean timed) throws Exception {
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((key, value, size) -> 2)
                .statsTimeOnDisk(timed)
                .build();
        try {
            assertTrue(cache.put("missing", new byte[] { 1 }));
            assertNull(cache.getOrNull("missing"));
            assertFalse(cache.containsKey("missing"));

            final OffHeapCacheStats afterFirstMiss = cache.stats();
            assertEquals(1L, afterFirstMiss.getCount());
            assertEquals(0L, afterFirstMiss.hitCount());
            assertEquals(1L, afterFirstMiss.missCount());
            assertEquals(0L, afterFirstMiss.hitCountFromDisk());
            assertEquals(0L, afterFirstMiss.sizeOnDisk());
            assertEquals(0L, afterFirstMiss.dataSizeOnDisk());
            assertEquals(0L, afterFirstMiss.dataSize());
            assertEquals(0L, afterFirstMiss.evictionCount());

            assertNull(cache.getOrNull("missing"));
            verify(store).get("missing");
            verify(store, Mockito.never()).remove("missing");
            assertEquals(2L, cache.stats().getCount());
            assertEquals(0L, cache.stats().hitCount());
            assertEquals(0L, cache.stats().hitCountFromDisk());
            assertEquals(0L, cache.stats().sizeOnDisk());
            assertEquals(0L, cache.stats().dataSizeOnDisk());
            assertEquals(0L, cache.stats().dataSize());
            assertEquals(0L, cache.stats().evictionCount());
            assertEquals(2L, cache.stats().missCount());

            assertTrue(cache.put("expired", new byte[] { 2 }, 60_000, 0));
            setActivityTime(entriesOf(cache).get("expired").activityPrint, "createdTime", 0);
            assertNull(cache.getOrNull("expired"));
            verify(store, Mockito.never()).get("expired");
            verify(store).remove("expired");
            assertEquals(1, cache.stats().evictionCountFromDisk());
            // A sub-millisecond sample is indistinguishable from no read in MinMaxAvg.
            final Field times = AbstractOffHeapCache.class.getDeclaredField("readFromDiskTimes");
            times.setAccessible(true);
            final Object timing = times.get(cache);
            final Field count = timing.getClass().getDeclaredField("count");
            count.setAccessible(true);
            assertEquals(timed ? 1 : 0, ((LongAdder) count.get(timing)).sum());
        } finally {
            cache.close();
        }
    }

    /**
     * A disk lookup that finds an already-freed entry (the state a getOrNull racing an eviction
     * observes just after its map lookup) must read as a miss WITHOUT touching the store: the
     * freed entry's store bytes may already belong to nobody (or, under a same-key replacement,
     * to a newer entry).
     */
    @Test
    void freedDiskEntryReadsAsMissWithoutTouchingStore() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger storeReads = new AtomicInteger();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                storeReads.incrementAndGet();
                return backing.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("key"));
            assertEquals(1, storeReads.get());

            // Mark the disk entry freed in place while the map still holds it.
            final AbstractOffHeapCache.Entry<byte[]> entry = entriesOf(cache).get("key");
            assertNotNull(entry);
            entry.freed = true;

            assertNull(cache.getOrNull("key"), "a freed disk entry must read as a miss");
            assertEquals(1, storeReads.get(), "the store-less early return must not touch the store");
        } finally {
            cache.close();
        }
    }

    /** A stale disk miss must not detach and reinsert a concurrently installed replacement. */
    @Test
    void staleDiskReadDoesNotReinsertConcurrentReplacement() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean blockFirstRead = new AtomicBoolean(true);
        final CountDownLatch firstReadEntered = new CountDownLatch(1);
        final CountDownLatch releaseFirstRead = new CountDownLatch(1);
        final ExecutorService executor = Executors.newFixedThreadPool(2);

        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                if (blockFirstRead.compareAndSet(true, false)) {
                    firstReadEntered.countDown();
                    try {
                        assertTrue(releaseFirstRead.await(10, TimeUnit.SECONDS));
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return null;
                }

                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };

        try {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(store)
                    .storeSelector((k, v, size) -> 2)
                    .build();

            try {
                assertTrue(cache.put("k", new byte[] { 1 }));
                final Future<byte[]> staleRead = executor.submit(() -> cache.getOrNull("k"));
                assertTrue(firstReadEntered.await(5, TimeUnit.SECONDS));

                final byte[] replacement = { 2, 2 };
                final AtomicReference<Thread> replacementThread = new AtomicReference<>();
                final Future<Boolean> replacementPut = executor.submit(() -> {
                    replacementThread.set(Thread.currentThread());
                    return cache.put("k", replacement);
                });
                awaitCondition("replacement to wait behind the stale read", () -> {
                    final Thread t = replacementThread.get();
                    return t != null && (t.getState() == Thread.State.WAITING || t.getState() == Thread.State.BLOCKED);
                });
                releaseFirstRead.countDown();

                assertNull(staleRead.get(5, TimeUnit.SECONDS));
                assertTrue(replacementPut.get(5, TimeUnit.SECONDS));
                assertEquals(2L, cache.stats().putCount(), "stale cleanup must not count a remove/reinsert of the replacement as another put");
                assertArrayEquals(replacement, cache.getOrNull("k"));
            } finally {
                releaseFirstRead.countDown();
                cache.close();
            }
        } finally {
            releaseFirstRead.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    // Interrupted store calls

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void interruptedDiskOnlyCallbacksPreserveTheSignalAndPriorMapping(final boolean write) {
        final OffHeapStore<String> store = mock();
        final InterruptedException interrupted = new InterruptedException("store operation interrupted");
        final byte[] prior = { 1 };
        when(store.put(any(), any())).thenReturn(true);
        when(store.get("key")).thenReturn(prior);
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(store)
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("key", prior));
            if (write) {
                when(store.put(any(), any())).thenAnswer(_ -> {
                    throw interrupted;
                });
                assertSame(interrupted, assertThrows(InterruptedException.class, () -> cache.put("key", new byte[] { 2 })));
            } else {
                when(store.get("key")).thenAnswer(_ -> {
                    throw interrupted;
                }).thenReturn(prior);
                assertSame(interrupted, assertThrows(InterruptedException.class, () -> cache.getOrNull("key")));
            }
            assertTrue(Thread.interrupted());
            assertEquals(1, cache.stats().putCount());
            assertEquals(0, cache.stats().getCount());
            assertArrayEquals(prior, cache.getOrNull("key"));
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }
}
