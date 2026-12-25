/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestStores.newIdentityStore;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestStores.newRemoveFailingStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestKeys.CollidingComparableKey;
import com.landawn.abacus.cache.OffHeapTestKeys.ThrowingHashKey;
import com.landawn.abacus.cache.OffHeapTestStores.StoreError;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/** Store removal, guarded retries and orphaned keys during clear and close. */
class OffHeapCacheStoreCleanupTest {

    // remove

    /**
     * Deterministic regression for the detached-free race: a {@code remove(key)} whose disk
     * cleanup is delayed (its entry monitor is pinned) must not delete the store bytes a
     * concurrent same-key disk put writes. The remove now frees inside the per-key compute, so
     * the racing put serializes behind it and the final state is the put's value — both in the
     * map and in the store.
     */
    @Test
    void removeRacingSameKeyDiskPutCannotDeleteNewBytes() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CountDownLatch entryLocked = new CountDownLatch(1);
        final CountDownLatch releaseEntry = new CountDownLatch(1);
        final ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2)
                    .build();

            Thread monitorHolder = null;
            try {
                assertTrue(cache.put("k", new byte[] { 1 }));

                final AbstractOffHeapCache.Entry<byte[]> priorEntry = entriesOf(cache).get("k");
                monitorHolder = new Thread(() -> {
                    synchronized (priorEntry) {
                        entryLocked.countDown();
                        try {
                            assertTrue(releaseEntry.await(10, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }, "offheap-test-remove-race-holder");
                monitorHolder.start();
                assertTrue(entryLocked.await(5, TimeUnit.SECONDS));

                // The remove enters the per-key compute (owning the bin) and blocks on the pinned
                // entry monitor; the same-key disk put then queues behind it on the bin.
                final AtomicReference<Thread> removingThread = new AtomicReference<>();
                final Future<?> removeResult = executor.submit(() -> {
                    removingThread.set(Thread.currentThread());
                    cache.remove("k");
                });
                awaitCondition("remove to block on the entry monitor",
                        () -> removingThread.get() != null && removingThread.get().getState() == Thread.State.BLOCKED);
                final byte[] newValue = { 2, 2 };
                final AtomicReference<Thread> puttingThread = new AtomicReference<>();
                final Future<Boolean> putResult = executor.submit(() -> {
                    puttingThread.set(Thread.currentThread());
                    return cache.put("k", newValue);
                });
                awaitCondition("put to block behind remove", () -> puttingThread.get() != null && puttingThread.get().getState() == Thread.State.BLOCKED);

                releaseEntry.countDown();
                removeResult.get(5, TimeUnit.SECONDS);
                assertTrue(putResult.get(5, TimeUnit.SECONDS));
                monitorHolder.join(5_000L);

                assertArrayEquals(newValue, cache.getOrNull("k"), "the put's value must survive the racing remove's disk cleanup");
                assertArrayEquals(newValue, backing.get("k"), "the put's store bytes must survive the racing remove's disk cleanup");
            } finally {
                releaseEntry.countDown();
                if (monitorHolder != null) {
                    monitorHolder.join(5_000L);
                }
                cache.close();
            }
        } finally {
            releaseEntry.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** An {@link Error} from the store's {@code remove} propagates from remove() and leaves the entry readable and removable. */
    @Test
    void removeStoreErrorLeavesDiskEntryLiveAndRetryable() {
        final Map<String, byte[]> stored = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new AssertionError("forced store remove failure")))
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
            failingRemoves.set(1);

            assertThrows(AssertionError.class, () -> cache.remove("k"));
            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"), "the entry must stay readable after the failed removal");
            assertEquals(1, cache.size());
            assertEquals(1L, cache.stats().sizeOnDisk());

            cache.remove("k");

            assertNull(cache.getOrNull("k"));
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());
            assertFalse(stored.containsKey("k"));
        } finally {
            cache.close();
        }
    }

    /**
     * A checked exception thrown undeclared by the store's {@code remove} is an ordinary removal
     * failure. The cache logs it, removes the mapping and retries cleanup at close.
     */
    @Test
    void removeLogsUndeclaredCheckedStoreExceptionAndDropsMapping() {
        final Map<String, byte[]> stored = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new IOException("forced store remove failure")))
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            failingRemoves.set(1);

            assertDoesNotThrow(() -> cache.remove("k"));
            assertEquals(0, failingRemoves.get());
            assertNull(cache.getOrNull("k"));
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());
            assertTrue(stored.containsKey("k"), "the first removal failed");
        } finally {
            cache.close();
        }
        assertTrue(stored.isEmpty(), "close must retry the failed removal before closing the store");
    }

    // Guarded retries

    @Test
    @SuppressWarnings("unchecked")
    void retryAfterFailedRemovalCannotDeleteNewDiskMappingForAnEqualKey() {
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        final AssertionError aborted = new AssertionError("abort clear with the replacement still mapped");
        when(store.put(eq("key"), any(byte[].class))).thenReturn(true);
        when(store.remove("key")).thenThrow(new IllegalStateException("unavailable")).thenThrow(aborted).thenReturn(true);
        when(store.get("key")).thenReturn(new byte[] { 2 });
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            cache.remove("key");
            assertNull(cache.getOrNull("key"));
            assertTrue(cache.put(new String("key"), new byte[] { 2 }));

            // An Error keeps the replacement live but still runs the old removal's retry.
            assertSame(aborted, assertThrows(AssertionError.class, cache::clear));
            verify(store, times(2)).remove("key");
            assertArrayEquals(new byte[] { 2 }, cache.getOrNull("key"));
            assertEquals(1, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
        }
        verify(store, times(3)).remove("key");
    }

    @Test
    void clearRetriesRemovalAfterExpiryAndPromotionWithoutCountingExtraEvictions() throws Exception {
        final Map<String, byte[]> stored = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger(2);
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new IllegalStateException("temporary failure")))
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        try {
            // Force real spillover, then free room for one of the two entries to be promoted.
            assertTrue(cache.put("filler", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            assertTrue(cache.put("expired", new byte[] { 1 }, 60_000L, 0));
            assertTrue(cache.put("promoted", new byte[] { 2 }));
            cache.remove("filler");
            setActivityTime(entriesOf(cache).get("expired").activityPrint, "createdTime", 0L);

            assertNull(cache.getOrNull("expired"));
            assertArrayEquals(new byte[] { 2 }, cache.getOrNull("promoted"));
            assertEquals(0, failingRemoves.get());
            assertEquals(2, stored.size());
            assertEquals(1, cache.size());
            assertEquals(0, cache.stats().sizeOnDisk());
            assertArrayEquals(new byte[] { 2 }, cache.getOrNull("promoted"));
            assertEquals(1, cache.stats().hitCountFromDisk(), "the second read should use the promoted entry");

            cache.clear();
            assertTrue(stored.isEmpty());
            assertEquals(0, cache.size());
            assertEquals(1, cache.stats().evictionCount());
            assertEquals(1, cache.stats().evictionCountFromDisk());
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    @Test
    void clearRetriesFailedStoreRemovalAfterDiskToMemoryReplacement() {
        final Map<String, byte[]> stored = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger(2);
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new IllegalStateException("temporary failure")))
                .storeSelector((key, value, size) -> size == 1 ? 2 : 1)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            assertTrue(cache.put("k", new byte[] { 2, 3 }));
            assertArrayEquals(new byte[] { 1 }, stored.get("k"));
            assertArrayEquals(new byte[] { 2, 3 }, cache.getOrNull("k"));
            assertEquals(0, cache.stats().sizeOnDisk());
            cache.clear();
            assertEquals(0, failingRemoves.get(), "clear must attempt cleanup even after the in-memory mapping is dropped");
            assertTrue(stored.containsKey("k"), "the first retry also failed");
            cache.clear();
            assertTrue(stored.isEmpty(), "the new in-memory entry has no store bytes of its own to remove");
            assertEquals(0, cache.size());
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: clear() returned as soon as removing a live entry threw (here an Error from the
     * store, which leaves that entry mapped), without retrying the recorded keys. A clear() that
     * keeps failing on one entry then never reached their bytes while the cache stayed open.
     */
    @Test
    void clearStillRetriesOrphanedStoreBytesWhenRemovingALiveEntryFails() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final AtomicBoolean failLiveRemoval = new AtomicBoolean();
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class),
                newIdentityStoreFailingRemovalOf(backing, key -> failLiveRemoval.get() && "live".equals(key)));
        try {
            putCollidingEntries(cache, 16);
            final CollidingComparableKey orphan = orphanStoreBytes(cache, 1_000, 1).get(0);
            orphan.allowComparisons(Integer.MAX_VALUE); // its retry can now succeed
            assertTrue(cache.put("live", new byte[] { 7 }));

            failLiveRemoval.set(true);
            final StoreError failure = assertThrows(StoreError.class, cache::clear);
            assertEquals(0, failure.getSuppressed().length, "the retry itself succeeded");
            assertFalse(backing.containsKey(orphan), "the recorded key must be retried although an entry removal failed");
            assertTrue(cache.containsKey("live"), "the Error leaves the live entry mapped");
        } finally {
            failLiveRemoval.set(false);
            cache.close();
        }

        assertTrue(backing.isEmpty());
    }

    /** An Error from one retried removal is rethrown only after every other recorded key was tried. */
    @Test
    void retriedRemovalErrorIsRethrownOnlyAfterEveryRecordedKeyWasTried() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final AtomicReference<Object> failingKey = new AtomicReference<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class),
                newIdentityStoreFailingRemovalOf(backing, key -> key == failingKey.get()));
        try {
            putCollidingEntries(cache, 16);
            final List<CollidingComparableKey> orphans = orphanStoreBytes(cache, 1_000, 2);
            orphans.forEach(key -> key.allowComparisons(Integer.MAX_VALUE));
            failingKey.set(orphans.get(0));

            assertThrows(StoreError.class, cache::clear);
            assertFalse(backing.containsKey(orphans.get(1)), "the other recorded key must still be retried");
            assertTrue(backing.containsKey(orphans.get(0)));

            failingKey.set(null);
            cache.clear();
            assertTrue(backing.isEmpty(), "the failed key stays recorded for the next clear()");
        } finally {
            cache.close();
        }
    }

    @Test
    void retrySummaryPreservesInterruptEvenWhenALaterRemovalIsInterrupted() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final IllegalStateException firstRetry = new IllegalStateException("still offline");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        // The retry order is unspecified. Make the second retry the interrupted one in either order.
        when(store.remove(any())).thenThrow(new IllegalStateException("offline"))
                .thenThrow(new IllegalStateException("offline"))
                .thenThrow(firstRetry)
                .thenAnswer(_ -> {
                    throw new InterruptedException("second retry interrupted");
                })
                .thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            for (final String key : List.of("one", "two")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
                cache.remove(key);
            }
            cache.clear();
            assertTrue(Thread.interrupted(), "summarizing the first failure must not lose another retry's interrupt");
            verify(logger).warn(contains("2 of 2 off-heap cache keys"), eq(firstRetry));
            cache.clear();
            verify(store, times(6)).remove(any());
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void failingRetrySummaryCannotHideAStoreErrorOrLoseTheKeys() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final AssertionError fatal = new AssertionError("disk error");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("one")).thenThrow(new IllegalStateException()).thenThrow(fatal).thenReturn(true);
        when(store.remove("two")).thenThrow(new IllegalStateException()).thenThrow(new IllegalStateException()).thenReturn(true);
        final IllegalStateException diagnostic = new IllegalStateException("appender unavailable");
        doThrow(diagnostic).when(logger).warn(contains("orphaned OffHeapStore bytes"), any(Throwable.class));

        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            for (final String key : List.of("one", "two")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
                cache.remove(key);
            }
            assertSame(fatal, assertThrows(AssertionError.class, cache::clear));
            assertArrayEquals(new Throwable[] { diagnostic }, fatal.getSuppressed());
            cache.clear();
            verify(store, times(3)).remove("one");
            verify(store, times(3)).remove("two");
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void clearDoesNotImmediatelyRetryLiveDiskEntriesWhoseRemovalJustFailed() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final AtomicBoolean offline = new AtomicBoolean(true);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenAnswer(_ -> {
            if (offline.get()) {
                throw new IllegalStateException("store offline");
            }
            return true;
        });

        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            final List<String> keys = List.of("k1", "k2", "k3");
            for (final String key : keys) {
                assertTrue(cache.put(key, new byte[] { 1 }));
            }

            // First clear() attempts each live disk entry once and defers failed keys to the next clear()/close().
            cache.clear();
            for (final String key : keys) {
                verify(store, times(1)).remove(key);
            }
            verify(logger, times(1)).warn(contains("3 occurrences"), isA(IllegalStateException.class));
            verify(logger, times(0)).warn(contains("orphaned OffHeapStore bytes could not be removed"), any(Throwable.class));

            // Once the store recovers, the next clear() retries and removes all three orphaned keys.
            offline.set(false);
            cache.clear();
            for (final String key : keys) {
                verify(store, times(2)).remove(key);
            }
        } finally {
            offline.set(false);
            cache.close();
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,true", "true,false", "false,true", "false,false" })
    void clearRemovesReinsertedDiskKeyOnlyOnce(final boolean sameInstance, final boolean failAgain) {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final AtomicInteger calls = new AtomicInteger();
        when(store.remove("key")).thenAnswer(_ -> {
            if (calls.incrementAndGet() <= (failAgain ? 2 : 1)) {
                throw new IllegalStateException("store unavailable");
            }
            return true;
        });
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            cache.remove("key");
            // The new disk mapping owns the bytes even when the retry holds an equal, distinct key.
            assertTrue(cache.put(sameInstance ? "key" : new String("key"), new byte[] { 2 }));
            cache.clear();
            assertEquals(0, cache.size());
            assertEquals(2, calls.get(), "the live sweep must be the only removal during this clear");
            cache.clear();
            assertEquals(failAgain ? 3 : 2, calls.get(), "retry only a failed sweep");
        } finally {
            cache.close();
        }
        assertEquals(failAgain ? 3 : 2, calls.get(), "a successful deletion must leave no stale retry for close");
    }

    @Test
    void failedOwnerLookupDoesNotSkipTheLiveSweepOrOtherRetries() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final ThrowingHashKey orphan = new ThrowingHashKey();
        when(store.remove(orphan)).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        when(store.remove("reused")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put(orphan, new byte[] { 1 }));
            cache.remove(orphan);
            assertTrue(cache.put("reused", new byte[] { 2 }));
            cache.remove("reused");
            assertTrue(cache.put("reused", new byte[] { 3 }));
            final AssertionError error = new AssertionError("lookup failed");
            orphan.throwOnNextHashCalls(1, error);
            assertSame(error, assertThrows(AssertionError.class, cache::clear));
            assertEquals(0, cache.size());
            verify(store, times(2)).remove(orphan);
            verify(store, times(2)).remove("reused");
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void discardReownedStoreKeysDefersOnlyFirstErrorAndPreservesLookupInterrupt() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final ThrowingHashKey err1 = new ThrowingHashKey();
        final ThrowingHashKey err2 = new ThrowingHashKey();
        final ThrowingHashKey interruptedKey = new ThrowingHashKey();
        when(store.remove(any())).thenThrow(new IllegalStateException("offline"))
                .thenThrow(new IllegalStateException("offline"))
                .thenThrow(new IllegalStateException("offline"))
                .thenReturn(true);

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            for (final ThrowingHashKey key : List.of(err1, err2, interruptedKey)) {
                assertTrue(cache.put(key, new byte[] { 1 }));
                cache.remove(key);
            }
            assertTrue(cache.put("live", new byte[] { 2 }));

            err1.throwOnNextHashCalls(1, new AssertionError("first lookup error"));
            err2.throwOnNextHashCalls(1, new AssertionError("second lookup error"));
            interruptedKey.throwOnNextHashCalls(1, new InterruptedException("lookup interrupted"));

            Thread.interrupted();
            assertThrows(AssertionError.class, cache::clear);
            assertTrue(Thread.interrupted(), "an InterruptedException during re-ownership lookup must preserve the interrupt status");
            assertEquals(0, cache.size());
            verify(store, times(2)).remove(err1);
            verify(store, times(2)).remove(err2);
            verify(store, times(2)).remove(interruptedKey);
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void discardReownedStoreKeysKeepsOrphansNowMappedInMemoryOrMarkedFreed() throws Exception {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("mem")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        when(store.remove("freed")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        when(store.remove("live")).thenReturn(true);

        final AtomicBoolean routeMemToMemory = new AtomicBoolean(false);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store,
                (key, value, size) -> "mem".equals(key) && routeMemToMemory.get() ? 1 : 2);
        try {
            assertTrue(cache.put("mem", new byte[] { 1 }));
            cache.remove("mem");
            assertTrue(cache.put("freed", new byte[] { 1 }));
            cache.remove("freed");

            routeMemToMemory.set(true);
            assertTrue(cache.put("mem", new byte[] { 2 }));
            assertTrue(cache.put("freed", new byte[] { 2 }));
            entriesOf(cache).get("freed").freed = true;
            assertTrue(cache.put("live", new byte[] { 3 }));

            cache.clear();
            verify(store, times(2)).remove("mem");
            verify(store, times(2)).remove("freed");
            verify(store, times(1)).remove("live");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void orphanRetryRespectsConcurrentDiskReownershipAndRemovesFreedDiskMapping(final boolean markFreed) {
        final Map<Object, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean failFirstOrphanRemove = new AtomicBoolean(true);
        final AtomicInteger orphanRetryRemoves = new AtomicInteger();
        final AtomicReference<Runnable> onLiveRemove = new AtomicReference<>(() -> {
        });
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public boolean put(final Object key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final Object key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final Object key) {
                if ("k".equals(key)) {
                    if (failFirstOrphanRemove.compareAndSet(true, false)) {
                        throw new IllegalStateException("offline");
                    }
                    orphanRetryRemoves.incrementAndGet();
                    return backing.remove(key) != null;
                }
                if ("live".equals(key)) {
                    onLiveRemove.getAndSet(() -> {
                    }).run();
                }
                return backing.remove(key) != null;
            }
        };

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            cache.remove("k");
            assertTrue(cache.put("live", new byte[] { 2 }));

            onLiveRemove.set(() -> {
                assertTrue(cache.put("k", new byte[] { 9 }));
                if (markFreed) {
                    try {
                        entriesOf(cache).get("k").freed = true;
                    } catch (final ReflectiveOperationException e) {
                        throw new AssertionError(e);
                    }
                }
            });

            cache.clear();
            if (markFreed) {
                assertEquals(1, orphanRetryRemoves.get());
                assertFalse(backing.containsKey("k"));
            } else {
                assertEquals(0, orphanRetryRemoves.get());
                assertArrayEquals(new byte[] { 9 }, cache.getOrNull("k"));
            }
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void clearPreservesPreExistingInterruptAcrossOrphanRetry(final boolean consumeInterruptInStore) {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("orphan")).thenThrow(new IllegalStateException("offline")).thenAnswer(_ -> {
            if (consumeInterruptInStore) {
                Thread.interrupted();
            }
            return true;
        });

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("orphan", new byte[] { 1 }));
            cache.remove("orphan");

            Thread.currentThread().interrupt();
            cache.clear();
            assertTrue(Thread.interrupted(), "clear() must keep the thread interrupted after orphan retry");
            verify(store, times(2)).remove("orphan");
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void clearPreservesInterruptedExceptionFromLiveSweepAcrossOrphanRetry() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("orphan")).thenThrow(new IllegalStateException("offline")).thenReturn(true);

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("orphan", new byte[] { 1 }));
            cache.remove("orphan");

            final ThrowingHashKey live = new ThrowingHashKey();
            assertTrue(cache.put(live, new byte[] { 2 }));
            final InterruptedException sweepInterrupted = new InterruptedException("sweep interrupted");
            live.throwOnNextHashCalls(1, sweepInterrupted);

            Thread.interrupted();
            assertSame(sweepInterrupted, assertThrows(InterruptedException.class, cache::clear));
            assertTrue(Thread.interrupted(), "clear() must restore the interrupt status when the live sweep threw InterruptedException");
            verify(store, times(2)).remove("orphan");
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    // Orphan tracking and warning thresholds

    /**
     * While recorded keys keep failing their retry, every clear() re-records them; that must not
     * repeat the high-water warnings already logged, and the failures are summarized in one warning
     * per clear() instead of one per key. Once a clear() has removed them all, the count restarts.
     */
    @Test
    void highWaterWarningsDoNotRepeatWhileRetriesFailAndRestartOnceAllAreRemoved() throws Exception {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, newIdentityStore(backing));
        final int threshold = AbstractOffHeapCache.ORPHANED_STORE_KEYS_WARN_THRESHOLD;

        try {
            putCollidingEntries(cache, 16);
            final List<CollidingComparableKey> orphaned = orphanStoreBytes(cache, 1_000, threshold);
            verify(logger, times(1)).warn(startsWith(threshold + " off-heap cache keys have orphaned OffHeapStore bytes"));

            final Field keys = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            keys.setAccessible(true);
            final Object largeSet = keys.get(cache);
            orphaned.forEach(key -> key.failHashCode(true)); // every retry fails and re-records its key
            cache.clear();
            cache.clear();
            assertSame(largeSet, keys.get(cache), "a persistent outage should reuse the table");
            assertEquals(threshold, backing.size());
            verify(logger, times(1)).warn(contains("off-heap cache keys have orphaned OffHeapStore bytes"));
            verify(logger, times(2)).warn(
                    eq(threshold + " of " + threshold
                            + " off-heap cache keys with orphaned OffHeapStore bytes could not be removed; retrying on the next clear() or close()"),
                    isA(IllegalStateException.class));

            orphaned.forEach(key -> key.failHashCode(false));
            cache.clear(); // every retry succeeds
            assertTrue(backing.isEmpty());
            assertNotSame(largeSet, keys.get(cache), "a recovered cache should release the large table");

            putCollidingEntries(cache, 16);
            orphanStoreBytes(cache, 5_000, threshold);
            verify(logger, times(2)).warn(startsWith(threshold + " off-heap cache keys have orphaned OffHeapStore bytes"));
        } finally {
            cache.close();
        }

        assertTrue(backing.isEmpty());
    }

    /**
     * Concurrent clear() calls share the lifecycle read lock. While one is still retrying the keys it
     * drained, a second call can find the set empty or successfully drain a smaller batch. Neither
     * should restart the high-water count, or the first call's failed retries would log the 1,024 warning again.
     */
    @Test
    void concurrentClearDoesNotRestartTheWarningWhileAnotherIsStillRetrying() throws Exception {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final OffHeapStore<Object> identityStore = newIdentityStore(backing);
        final AtomicBoolean failOrphanRemovals = new AtomicBoolean();
        final Integer extraKey = 0; // A separate map bin from the blocked colliding keys.
        final AtomicBoolean failExtraOnce = new AtomicBoolean(true);
        final CountDownLatch retryEntered = new CountDownLatch(1);
        final CountDownLatch releaseRetry = new CountDownLatch(1);
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public boolean put(final Object key, final byte[] value) {
                return identityStore.put(key, value);
            }

            @Override
            public byte[] get(final Object key) {
                return identityStore.get(key);
            }

            @Override
            public boolean remove(final Object key) {
                if (extraKey.equals(key) && failExtraOnce.getAndSet(false)) {
                    throw new IllegalStateException("temporary removal failure");
                }

                if (failOrphanRemovals.get() && key instanceof final CollidingComparableKey colliding && colliding.id >= 1_000) {
                    if (retryEntered.getCount() > 0) {
                        retryEntered.countDown();

                        try {
                            releaseRetry.await(10, TimeUnit.SECONDS);
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }

                    throw new IllegalStateException("store remove failed");
                }

                return identityStore.remove(key);
            }
        };
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        final int threshold = AbstractOffHeapCache.ORPHANED_STORE_KEYS_WARN_THRESHOLD;

        try {
            putCollidingEntries(cache, 16);
            orphanStoreBytes(cache, 1_000, threshold);
            verify(logger, times(1)).warn(startsWith(threshold + " off-heap cache keys have orphaned OffHeapStore bytes"));

            failOrphanRemovals.set(true);
            final Future<?> retryingClear = executor.submit(cache::clear);
            assertTrue(retryEntered.await(10, TimeUnit.SECONDS), "the first clear() must reach its retries");

            cache.clear(); // finds the set empty while the first call still holds every drained key
            assertTrue(cache.put(extraKey, new byte[] { 1 }));
            cache.remove(extraKey);
            assertTrue(backing.containsKey(extraKey));
            cache.clear(); // finishes its own batch while the first one is still outstanding
            assertFalse(backing.containsKey(extraKey));
            releaseRetry.countDown();
            retryingClear.get(10, TimeUnit.SECONDS);

            assertEquals(threshold, backing.size(), "every retry failed and re-recorded its key");
            verify(logger, times(1)).warn(startsWith(threshold + " off-heap cache keys have orphaned OffHeapStore bytes"));
        } finally {
            releaseRetry.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            failOrphanRemovals.set(false);
            cache.close();
        }

        assertTrue(backing.isEmpty());
    }

    /**
     * Regression: the keys awaiting a retried removal used to be capped at 1,024, so the bytes of
     * every further key survived clear() and close(). Every recorded key's bytes must be removed,
     * however many there are, and the growth stays visible: a warning each time the count doubles
     * from 1,024.
     */
    @Test
    void everyOrphanedStoreKeyIsRemovedByCloseWithoutABound() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, newIdentityStore(backing));
        final int failedPuts = 2 * AbstractOffHeapCache.ORPHANED_STORE_KEYS_WARN_THRESHOLD + 52;

        try {
            putCollidingEntries(cache, 16);

            for (int i = 0; i < failedPuts; i++) {
                final CollidingComparableKey key = new CollidingComparableKey(1_000 + i, Integer.MAX_VALUE);
                assertFalse(cache.containsKey(key));
                key.allowComparisons(key.comparisons()); // the insertion and the cleanup's lookup both fail
                assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            }

            assertEquals(16 + failedPuts, backing.size());
            assertEquals(16, cache.size());
            verify(logger).warn(startsWith("1024 off-heap cache keys have orphaned OffHeapStore bytes"));
            verify(logger).warn(startsWith("2048 off-heap cache keys have orphaned OffHeapStore bytes"));
            verify(logger, times(2)).warn(contains("off-heap cache keys have orphaned OffHeapStore bytes"));
        } finally {
            cache.close();
        }

        assertTrue(backing.isEmpty(), "close() must remove the bytes of every recorded key");
    }

    /**
     * A recorded key whose retried removal fails again stays recorded, and clear() does not fail
     * because of it. close() then removes its bytes directly: with every operation excluded and
     * every mapping released, no per-key lookup is needed.
     */
    @Test
    void orphanedStoreBytesWhoseRetryFailsAreRemovedByClose() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, newIdentityStore(backing));
        try {
            putCollidingEntries(cache, 16);

            final CollidingComparableKey key = new CollidingComparableKey(16, Integer.MAX_VALUE);
            assertFalse(cache.containsKey(key));
            key.allowComparisons(key.comparisons()); // the insertion and the cleanup's lookup both fail
            assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            assertTrue(backing.containsKey(key));

            key.failHashCode(true); // every later lookup of this key fails, including clear()'s retry
            cache.clear();
            cache.clear();
            assertEquals(1, backing.size());
            assertTrue(backing.containsKey(key), "a failed retry must leave the bytes for a later attempt");
            verify(logger, times(2)).warn(
                    eq("1 of 1 off-heap cache keys with orphaned OffHeapStore bytes could not be removed; retrying on the next clear() or close()"),
                    isA(IllegalStateException.class));

            cache.close();
            assertTrue(backing.isEmpty(), "close() must remove the recorded key's bytes directly");
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void recordOrphanedStoreKeyDeduplicatesSameIdentityAndSaturatesWarningThreshold() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenThrow(new IllegalStateException("offline"));

        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            final String sameKey = "same";
            assertTrue(cache.put(sameKey, new byte[] { 1 }));
            cache.remove(sameKey);
            assertTrue(cache.put(sameKey, new byte[] { 2 }));
            cache.remove(sameKey);

            final Field warnAtField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            warnAtField.setAccessible(true);
            final int halfMaxPlusOne = Integer.MAX_VALUE / 2 + 1;
            warnAtField.setInt(cache, halfMaxPlusOne);

            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new AbstractSet<Object>() {
                @Override
                public boolean add(final Object e) {
                    return true;
                }

                @Override
                public Iterator<Object> iterator() {
                    return Collections.emptyIterator();
                }

                @Override
                public int size() {
                    return halfMaxPlusOne;
                }
            });

            assertTrue(cache.put("trigger", new byte[] { 3 }));
            cache.remove("trigger");

            assertEquals(Integer.MAX_VALUE, warnAtField.getInt(cache));
            verify(logger).warn(startsWith(halfMaxPlusOne + " off-heap cache keys have orphaned OffHeapStore bytes"));
        } finally {
            cache.close();
        }
    }

    // Failures during retry bookkeeping

    /**
     * When re-recording a key aborts the orphan retry, the thrown failure carries that key's removal
     * failure and the first earlier one as suppressed. Like the summary warning, it deliberately keeps
     * no later failures (here the second key's), so thousands of failing keys cannot pile up on what is
     * most likely an OutOfMemoryError.
     */
    @Test
    void abortedOrphanRetryKeepsTheCurrentAndFirstEarlierRemovalFailure() throws Exception {
        final List<String> removalOrder = new CopyOnWriteArrayList<>();
        final OffHeapStore<String> failingStore = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                removalOrder.add(key);
                throw new IllegalStateException("store remove down: " + key);
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(failingStore).build();
        try {
            final Set<String> backing = new LinkedHashSet<>(List.of("k1", "k2", "k3"));
            installOrphanSetFailingAddOnCall(cache, backing, 3, "simulated OOM re-recording the third failed orphan");

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, cache::clear);
            assertEquals(List.of("k1", "k2", "k3"), removalOrder);
            assertEquals(List.of("store remove down: k3", "store remove down: k1"), Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList());
            assertEquals(Set.of("k1", "k2", "k3"), backing, "every key stays recorded for the next retry");
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: a store that rethrows one Error instance filled both earlier-failure slots with it,
     * so an aborted orphan retry attached that Error twice and lost the first distinct failure.
     */
    @Test
    void abortedOrphanRetryKeepsDistinctFailuresWhenTheStoreRethrowsOneError() throws Exception {
        final AssertionError sharedError = new AssertionError("store Error, rethrown for every key");
        final AtomicBoolean failRemovals = new AtomicBoolean(true);
        final OffHeapStore<String> failingStore = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                if (!failRemovals.get()) {
                    return true;
                }
                if (key.equals("k1") || key.equals("k2")) {
                    throw sharedError;
                }
                throw new IllegalStateException("store remove down: " + key);
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(failingStore).build();
        try {
            final Set<String> backing = new LinkedHashSet<>(List.of("k1", "k2", "k3", "k4"));
            installOrphanSetFailingAddOnCall(cache, backing, 4, "simulated OOM re-recording the fourth failed orphan");

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, cache::clear);
            assertEquals(List.of("store remove down: k4", "store Error, rethrown for every key", "store remove down: k3"),
                    Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList());
        } finally {
            failRemovals.set(false); // close() rethrows a store Error for the still-recorded keys
            cache.close();
        }
    }

    @Test
    void abortedOrphanRetryPreservesUnprocessedKeysWhenReRecordingThrows() throws Exception {
        final OffHeapStore<String> failingStore = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                throw new IllegalStateException("store remove down");
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(failingStore).build();
        try {
            final Set<String> backing = Collections.newSetFromMap(new IdentityHashMap<>());
            backing.add("k1");
            backing.add("k2");
            installOrphanSetFailingAddOnCall(cache, backing, 1, "simulated OOM re-recording first failed orphan");

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, cache::clear);
            assertEquals(2, backing.size(), "both the failing key and remaining unprocessed keys must be preserved in orphanedStoreKeys");
            // Regression: the bookkeeping failure used to reach the caller alone, hiding the store's removal error.
            assertEquals(List.of("store remove down"), Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(),
                    "the removal failure must be attached to the bookkeeping failure");
        } finally {
            cache.close();
        }
    }

    @Test
    void clearSweepsLiveEntriesWhenDrainingOrphanedKeysThrows() throws Exception {
        final Map<Object, byte[]> backing = new ConcurrentHashMap<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), OffHeapTestStores.newIdentityStore(backing));
        final AtomicBoolean failDrain = new AtomicBoolean(true);
        final OutOfMemoryError drainOom = new OutOfMemoryError("cannot drain orphaned keys");
        try {
            assertTrue(cache.put("live", new byte[] { 1 }));

            final Set<Object> orphans = new LinkedHashSet<>(List.of("orphan"));
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new AbstractSet<Object>() {
                @Override
                public Object[] toArray() {
                    if (failDrain.get()) {
                        throw drainOom;
                    }
                    return orphans.toArray();
                }

                @Override
                public Iterator<Object> iterator() {
                    return orphans.iterator();
                }

                @Override
                public int size() {
                    return orphans.size();
                }

                @Override
                public void clear() {
                    orphans.clear();
                }
            });

            assertSame(drainOom, assertThrows(OutOfMemoryError.class, cache::clear));
            assertEquals(0, cache.size(), "live entries must still be swept when draining orphaned keys fails");
            assertFalse(backing.containsKey("live"));
        } finally {
            failDrain.set(false);
            cache.close();
        }
    }

    @Test
    void clearRestoresUnretriedOrphanedKeysWhenSweepAbortsBeforeRetry() throws Exception {
        final Map<String, byte[]> storeBacking = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(storeBacking))
                .build();
        try {
            storeBacking.put("k1", new byte[] { 1 });
            storeBacking.put("k2", new byte[] { 2 });
            final Set<String> orphanBacking = new LinkedHashSet<>(List.of("k1", "k2"));
            installOrphanSetFailingAddOnCall(cache, orphanBacking, 1, "simulated OOM restoring first unretried orphan");

            final OutOfMemoryError stepOom = new OutOfMemoryError("cannot allocate cleanup step");
            try (MockedStatic<CacheCleanup> cleanup = Mockito.mockStatic(CacheCleanup.class, Mockito.CALLS_REAL_METHODS)) {
                cleanup.when(() -> CacheCleanup.collect(any(), any())).thenThrow(stepOom);
                assertSame(stepOom, assertThrows(OutOfMemoryError.class, cache::clear));
            }

            final Field inProgressField = AbstractOffHeapCache.class.getDeclaredField("orphanRetriesInProgress");
            inProgressField.setAccessible(true);
            assertEquals(0, inProgressField.getInt(cache));
            assertEquals(Set.of("k2"), orphanBacking, "best-effort restoration must preserve subsequent keys even if one add throws");

            // A subsequent normal clear retries the restored key and removes its store bytes.
            cache.clear();
            assertFalse(storeBacking.containsKey("k2"));
        } finally {
            cache.close();
        }
    }

    @Test
    void abortedOrphanRetryIgnoresOomWhileReinsertingUnprocessedKeys() throws Exception {
        final OffHeapStore<String> failingStore = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                throw new IllegalStateException("store remove down");
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(failingStore).build();
        try {
            final Set<String> backing = new LinkedHashSet<>(List.of("k1", "k2"));
            final AtomicInteger adds = new AtomicInteger();
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new AbstractSet<String>() {
                @Override
                public boolean add(final String e) {
                    final int call = adds.incrementAndGet();
                    if (call <= 2) {
                        throw new OutOfMemoryError("simulated OOM on add #" + call);
                    }
                    return backing.add(e);
                }

                @Override
                public Iterator<String> iterator() {
                    return backing.iterator();
                }

                @Override
                public int size() {
                    return backing.size();
                }

                @Override
                public void clear() {
                    backing.clear();
                }
            });

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, cache::clear);
            assertEquals("simulated OOM on add #1", failure.getMessage());
            assertEquals(Set.of("k2"), backing, "later unprocessed keys must still be preserved after an OOM during re-insertion");
        } finally {
            cache.close();
        }
    }

    @Test
    void clearRestoresInterruptConsumedDuringEmptyOrphanRetryBookkeeping() throws Exception {
        final AtomicBoolean consumedInterrupt = new AtomicBoolean();
        final OffHeapStore<Object> store = OffHeapTestStores.newIdentityStore(new ConcurrentHashMap<>());
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            // Re-insert "k" as a live disk entry while also having "k" in orphanedStoreKeys so
            // discardReownedStoreKeys empties orphanedToRetry and retryOrphanedStoreKeys runs on an empty list.
            assertTrue(cache.put("k", new byte[] { 1 }));
            final Set<Object> backing = new LinkedHashSet<>(List.of("k"));
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new AbstractSet<Object>() {
                @Override
                public boolean isEmpty() {
                    if (backing.isEmpty() && Thread.interrupted()) {
                        consumedInterrupt.set(true);
                    }
                    return backing.isEmpty();
                }

                @Override
                public Iterator<Object> iterator() {
                    return backing.iterator();
                }

                @Override
                public int size() {
                    return backing.size();
                }

                @Override
                public void clear() {
                    backing.clear();
                }
            });

            Thread.currentThread().interrupt();
            try {
                cache.clear();
                assertTrue(consumedInterrupt.get(), "empty orphan retry bookkeeping should observe and clear the pending interrupt");
                assertTrue(Thread.currentThread().isInterrupted(), "clear must restore an interrupt cleared during empty orphan retry");
            } finally {
                Thread.interrupted();
            }
        } finally {
            cache.close();
        }
    }

    @Test
    void clearKeepsExistingOrphanSetWhenShrinkingAfterFullRecoveryThrowsOom() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean failFirstRemove = new AtomicBoolean(true);
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                if (failFirstRemove.compareAndSet(true, false)) {
                    throw new IllegalStateException("temporary failure");
                }
                return backing.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, s) -> 2)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            cache.remove("k");
            assertTrue(backing.containsKey("k"));

            final Field warnAtField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            warnAtField.setAccessible(true);
            final int raisedThreshold = AbstractOffHeapCache.ORPHANED_STORE_KEYS_WARN_THRESHOLD * 2;
            warnAtField.setInt(cache, raisedThreshold);

            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            final Object originalSet = orphansField.get(cache);

            try (var _ = Mockito.mockConstruction(IdentityHashMap.class, (map, context) -> {
                if (List.of(1).equals(context.arguments())) {
                    when(map.isEmpty()).thenThrow(new OutOfMemoryError("cannot shrink orphan set"));
                }
            })) {
                assertDoesNotThrow(cache::clear);
            }

            assertTrue(backing.isEmpty());
            assertSame(originalSet, orphansField.get(cache));
            assertEquals(raisedThreshold, warnAtField.getInt(cache));
        } finally {
            cache.close();
        }
    }

    // Fixtures

    private static void installOrphanSetFailingAddOnCall(final AbstractOffHeapCache<String, ?> cache, final Set<String> backing, final int failOnAddCall,
            final String oomMessage) throws ReflectiveOperationException {
        final AtomicInteger adds = new AtomicInteger();
        final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
        orphansField.setAccessible(true);
        orphansField.set(cache, new AbstractSet<String>() {
            @Override
            public boolean add(final String e) {
                if (adds.incrementAndGet() == failOnAddCall) {
                    throw new OutOfMemoryError(oomMessage);
                }
                return backing.add(e);
            }

            @Override
            public Iterator<String> iterator() {
                return backing.iterator();
            }

            @Override
            public int size() {
                return backing.size();
            }

            @Override
            public void clear() {
                backing.clear();
            }
        });
    }

    /** Maps {@code count} colliding keys (ids from 0), enough for their shared bin to be a tree. */
    private static void putCollidingEntries(final AbstractOffHeapCache<Object, byte[]> cache, final int count) {
        for (int id = 0; id < count; id++) {
            assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
        }
    }

    /**
     * Makes {@code count} disk puts whose tree insertion and cleanup lookup both fail, leaving their
     * store bytes orphaned and their keys recorded. Requires the colliding bin to be a tree already.
     */
    private static List<CollidingComparableKey> orphanStoreBytes(final AbstractOffHeapCache<Object, byte[]> cache, final int firstId, final int count) {
        final List<CollidingComparableKey> keys = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            final CollidingComparableKey key = new CollidingComparableKey(firstId + i, Integer.MAX_VALUE);
            assertFalse(cache.containsKey(key));
            key.allowComparisons(key.comparisons()); // every comparison after the put's lookup fails
            assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            keys.add(key);
        }

        return keys;
    }

    /** {@link OffHeapTestStores#newIdentityStore} whose {@code remove} throws a {@link StoreError} for keys matching {@code failRemoval}. */
    private static OffHeapStore<Object> newIdentityStoreFailingRemovalOf(final Map<Object, byte[]> backing, final Predicate<Object> failRemoval) {
        final OffHeapStore<Object> identityStore = newIdentityStore(backing);

        return new OffHeapStore<>() {
            @Override
            public boolean put(final Object key, final byte[] value) {
                return identityStore.put(key, value);
            }

            @Override
            public byte[] get(final Object key) {
                return identityStore.get(key);
            }

            @Override
            public boolean remove(final Object key) {
                if (failRemoval.test(key)) {
                    throw new StoreError("store remove failed for " + key);
                }

                return identityStore.remove(key);
            }
        };
    }
}
