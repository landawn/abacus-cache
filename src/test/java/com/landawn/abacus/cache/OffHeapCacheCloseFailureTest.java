/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertReleasedConfiguration;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.failNextWarningQueue;
import static com.landawn.abacus.cache.OffHeapTestSupport.lifecycleLockOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.sneakyThrow;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestStores.StoreError;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/** Failure ordering, interrupt preservation and resource release during shutdown. */
class OffHeapCacheCloseFailureTest {

    // Resource cleanup after failures

    @Test
    void closeContinuesCleanupAfterANativeReleaseRuntimeFailure() throws Exception {
        final IllegalStateException failure = new IllegalStateException("native release failed after freeing memory");
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000, 0,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, null) {
            @Override
            protected void deallocate() {
                super.deallocate();
                throw failure;
            }
        };
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
            assertTrue(cache.isClosed());
            assertTrue(entriesOf(cache).isEmpty());
            verify(store).close();
        } finally {
            assertDoesNotThrow(cache::close);
        }
    }

    @Test
    void closeClearsExistingEntryIndexWhenAllocatingReplacementMapThrowsOom() throws Exception {
        final AtomicInteger deallocateCalls = new AtomicInteger();
        final AtomicInteger storeCloseCalls = new AtomicInteger();
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final Object key) {
                return null;
            }

            @Override
            public boolean put(final Object key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final Object key) {
                return true;
            }

            @Override
            public void close() {
                storeCloseCalls.incrementAndGet();
            }
        };
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(OffHeapCacheCloseFailureTest.class), store) {
            @Override
            protected void deallocate() {
                deallocateCalls.incrementAndGet();
            }
        };
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            final ConcurrentHashMap<Object, AbstractOffHeapCache.Entry<byte[]>> originalEntries = entriesOf(cache);
            final OutOfMemoryError oom = new OutOfMemoryError("cannot allocate replacement entry index");
            final OutOfMemoryError thrown;
            try (var _ = Mockito.mockConstruction(ConcurrentHashMap.class, context -> {
                throw oom;
            })) {
                thrown = assertThrows(OutOfMemoryError.class, cache::close);
            }
            assertSame(oom, thrown);
            assertSame(originalEntries, entriesOf(cache));
            assertTrue(originalEntries.isEmpty(), "entries.clear() must release keys and metadata when map replacement fails");
            assertTrue(cache.isClosed());
            assertEquals(1, deallocateCalls.get());
            assertEquals(1, storeCloseCalls.get());
        } finally {
            assertDoesNotThrow(cache::close);
        }
    }

    @Test
    void closeContinuesEntryCleanupAfterAnErrorAndClearsTheIndex() throws Exception {
        final AssertionError sharedFailure = new AssertionError("forced store cleanup failure");
        final AtomicInteger removeAttempts = new AtomicInteger();
        final AtomicInteger deallocateCalls = new AtomicInteger();
        final AtomicInteger storeCloseCalls = new AtomicInteger();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return new byte[] { 1 };
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                removeAttempts.incrementAndGet();
                throw sharedFailure;
            }

            @Override
            public void close() {
                storeCloseCalls.incrementAndGet();
                throw sharedFailure;
            }
        };
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, (key, value, size) -> 2) {
            @Override
            protected void deallocate() {
                deallocateCalls.incrementAndGet();
                super.deallocate();
            }
        };
        try {
            assertTrue(cache.put("first", new byte[] { 1 }));
            assertTrue(cache.put("second", new byte[] { 2 }));

            assertSame(sharedFailure, assertThrows(AssertionError.class, cache::close));

            assertEquals(2, removeAttempts.get(), "a failed entry cleanup must not skip subsequent entries");
            assertEquals(0, sharedFailure.getSuppressed().length, "a reused failure must never suppress itself");
            assertEquals(1, deallocateCalls.get(), "native memory must still be released after entry cleanup errors");
            assertEquals(1, storeCloseCalls.get(), "the store must still be closed after entry cleanup errors");
            assertTrue(cache.isClosed());
            assertTrue(entriesOf(cache).isEmpty(), "failed cleanup must not retain cache keys and entry metadata");
        } finally {
            cache.close();
        }
        assertEquals(1, deallocateCalls.get(), "a second close must not free native memory twice");
        assertEquals(1, storeCloseCalls.get(), "a second close must remain a no-op");
    }

    @Test
    void closeContinuesReleasingEntriesAndTheStoreWhenDiagnosticsFail() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        doThrow(new IllegalStateException("store unavailable")).when(store).remove(any());
        final IllegalStateException logFailure = new IllegalStateException("logging backend failed");
        doThrow(logFailure).when(logger).warn(anyString(), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            assertTrue(cache.put("first", new byte[] { 1 }));
            assertTrue(cache.put("second", new byte[] { 2 }));
            assertSame(logFailure, assertThrows(IllegalStateException.class, cache::close));
            assertTrue(cache.isClosed());
            assertTrue(entriesOf(cache).isEmpty());
            verify(store, times(2)).remove(any());
            verify(store).close();
            assertEquals(0, logFailure.getSuppressed().length);
        } finally {
            assertDoesNotThrow(cache::close);
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void closeLogsDiskRemovalRuntimeFailuresAndStillClosesBothBackends(final OffHeapBackend backend) throws Exception {
        final AtomicInteger removeAttempts = new AtomicInteger();
        final AtomicInteger storeCloseCalls = new AtomicInteger();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return new byte[] { 1 };
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                removeAttempts.incrementAndGet();
                throw new IllegalStateException("store is unavailable for removal");
            }

            @Override
            public void close() {
                assertEquals(2, removeAttempts.get(), "all disk entries must be attempted before the store closes");
                storeCloseCalls.incrementAndGet();
            }
        };
        final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.FOREIGN_MEMORY
                ? ForeignMemoryOffHeapCache.<String, byte[]> builder()
                        .capacityInMB(1)
                        .evictDelay(0)
                        .offHeapStore(store)
                        .storeSelector((key, value, size) -> 2)
                        .build()
                : OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(store).storeSelector((key, value, size) -> 2).build();
        try {
            assertTrue(cache.put("first", new byte[] { 1 }));
            assertTrue(cache.put("second", new byte[] { 2 }));

            assertDoesNotThrow(cache::close);

            assertTrue(cache.isClosed());
            assertTrue(entriesOf(cache).isEmpty());
            assertEquals(1, storeCloseCalls.get());
        } finally {
            cache.close();
        }
        assertEquals(2, removeAttempts.get(), "a second close must not retry discarded entries");
        assertEquals(1, storeCloseCalls.get());
    }

    @Test
    void closePreservesDistinctEntryAndResourceCleanupFailures() throws Exception {
        final AssertionError firstEntryFailure = new AssertionError("first disk removal failed");
        final AssertionError secondEntryFailure = new AssertionError("second disk removal failed");
        final IllegalStateException deallocationFailure = new IllegalStateException("native cleanup failed after releasing memory");
        final IllegalArgumentException storeCloseFailure = new IllegalArgumentException("store close failed");
        final AtomicInteger cleanupSteps = new AtomicInteger();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return new byte[] { 1 };
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final String key) {
                throw cleanupSteps.incrementAndGet() == 1 ? firstEntryFailure : secondEntryFailure;
            }

            @Override
            public void close() {
                assertEquals(3, cleanupSteps.getAndIncrement(), "the store must close after both disk removals and native cleanup");
                throw storeCloseFailure;
            }
        };
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, (key, value, size) -> key.equals("memory") ? 1 : 2) {
            @Override
            protected void deallocate() {
                super.deallocate();
                assertEquals(2, cleanupSteps.getAndIncrement(), "both disk removals must be attempted before native cleanup");
                throw deallocationFailure;
            }
        };
        try {
            assertTrue(cache.put("first", new byte[] { 1 }));
            assertTrue(cache.put("second", new byte[] { 2 }));
            assertTrue(cache.put("memory", new byte[] { 3 }));
            final AbstractOffHeapCache.Entry<byte[]> memoryEntry = entriesOf(cache).get("memory");

            assertSame(firstEntryFailure, assertThrows(AssertionError.class, cache::close));

            assertArrayEquals(new Throwable[] { secondEntryFailure, deallocationFailure, storeCloseFailure }, firstEntryFailure.getSuppressed());
            assertTrue(memoryEntry.freed, "disk cleanup errors must not skip memory entries");
            assertTrue(entriesOf(cache).isEmpty());
            assertEquals(4, cleanupSteps.get());
        } finally {
            cache.close();
        }
        assertEquals(4, cleanupSteps.get(), "a second close must not retry any resource cleanup");
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void closeRunsDeallocateAndStoreCloseWhenEarlierCleanupThrowsUndeclaredCheckedException(final boolean failInDeallocate) {
        final AtomicBoolean deallocated = new AtomicBoolean();
        final AtomicBoolean storeClosed = new AtomicBoolean();
        final IOException undeclared = new IOException("undeclared checked failure");
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final Object key) {
                return null;
            }

            @Override
            public boolean put(final Object key, final byte[] value) {
                return true;
            }

            @Override
            public boolean remove(final Object key) {
                if (!failInDeallocate) {
                    sneakyThrow(undeclared);
                }
                return false;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };

        final AbstractOffHeapCache<Object, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, failInDeallocate ? null : (k, v, s) -> 2,
                LoggerFactory.getLogger(OffHeapCacheCloseFailureTest.class)) {
            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
                deallocated.set(true);
                if (failInDeallocate) {
                    sneakyThrow(undeclared);
                }
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            }
        };

        try {
            if (failInDeallocate) {
                final Throwable thrown = assertThrows(IOException.class, cache::close);
                assertSame(undeclared, thrown);
                assertTrue(storeClosed.get(), "offHeapStore.close() must still run after an undeclared checked exception from deallocate()");
            } else {
                assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
                // free() logs checked Exception from store.remove while deallocate() and store.close() still run.
                cache.close();
                assertTrue(deallocated.get());
                assertTrue(storeClosed.get());
            }
        } finally {
            cache.close();
        }
    }

    // Orphaned keys and suppressed failures

    @Test
    void closeRetainsEachStoreFailureOnceAcrossEntriesOrphanedKeysAndStoreShutdown() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        final StoreError first = new StoreError("first failure");
        final StoreError earlier = new StoreError("earlier cleanup");
        first.addSuppressed(earlier);
        final StoreError repeated = new StoreError("backend unavailable");
        final StoreError distinct = new StoreError("backend unavailable");
        final AtomicInteger attempts = new AtomicInteger();
        when(store.remove(any())).thenThrow(new IllegalStateException("busy")).thenAnswer(_ -> {
            throw switch (attempts.getAndIncrement()) {
                case 0 -> first;
                case 2 -> distinct;
                case 3 -> new IllegalStateException("removal needs a warning");
                default -> repeated;
            };
        });
        doThrow(repeated).when(store).close();
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            assertTrue(cache.put("orphan", new byte[] { 1 }));
            cache.remove("orphan"); // The store rejected removal. Close must retry it after releasing all entries.
            // Warnings run after the lifecycle lock is released. A failure already seen during
            // store cleanup must not be attached again by the deferred warning.
            doThrow(repeated).when(logger).warn(anyString(), isA(IllegalStateException.class));
            for (int i = 0; i < 32; i++) {
                assertTrue(cache.put(i, new byte[] { 2 }));
            }

            assertSame(first, assertThrows(StoreError.class, cache::close));
            assertArrayEquals(new Throwable[] { earlier, repeated, distinct }, first.getSuppressed());
            assertEquals(33, attempts.get());
            verify(logger, times(2)).warn(anyString(), isA(IllegalStateException.class));
            verify(store).close();
            assertReleasedConfiguration(cache);
        } finally {
            cache.close();
        }
    }

    @Test
    void closeKeepsTryingOrphanedKeysAfterAStoreErrorAndStillClosesTheStore() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        final Error first = new StoreError("first retry");
        final Error second = new StoreError("second retry");
        when(store.remove(any())).thenThrow(new IllegalStateException("busy"), new IllegalStateException("busy"), first, second);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            for (final String key : List.of("a", "b")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
                cache.remove(key);
            }
            assertSame(first, assertThrows(StoreError.class, cache::close));
            assertArrayEquals(new Throwable[] { second }, first.getSuppressed());
            verify(store, times(2)).remove("a");
            verify(store, times(2)).remove("b");
            verify(store).close();
            assertTrue(cache.isClosed());
        } finally {
            cache.close();
        }
    }

    /** With no heap left to record a second failure, close must still release the native region: no later close retries it. */
    @Test
    void closeReleasesEveryResourceWhenRecordingAFailureRunsOutOfMemory() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        final Error first = new StoreError("first removal");
        when(store.remove(any())).thenThrow(first, new StoreError("second removal"), new StoreError("third removal"));
        final AtomicInteger deallocations = new AtomicInteger();
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store) {
            @Override
            protected void deallocate() {
                deallocations.incrementAndGet();
            }
        };
        try {
            for (final String key : List.of("a", "b", "c")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
            }
            final Throwable thrown;
            // Simulate the allocation failure in the failure accumulator without exhausting the test JVM.
            try (var _ = Mockito.mockConstruction(IdentityHashMap.class,
                    (map, _) -> when(map.put(any(), any())).thenThrow(new OutOfMemoryError("cannot record failure")))) {
                thrown = assertThrows(Error.class, cache::close);
            }
            assertEquals(1, deallocations.get());
            verify(store, times(3)).remove(any());
            verify(store).close();
            assertReleasedConfiguration(cache);
            assertSame(first, thrown);
        } finally {
            cache.close();
        }
    }

    @Test
    void closeKeepsTheFirstFailureWhenAttachingADeferredWarningRunsOutOfMemory() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        final Error first = new StoreError("first removal");
        when(store.remove(any())).thenThrow(first, new IllegalStateException("offline"));
        final IllegalStateException diagnostic = new IllegalStateException("appender failed");
        doThrow(diagnostic).when(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            assertTrue(cache.put("a", new byte[] { 1 }));
            assertTrue(cache.put("b", new byte[] { 2 }));
            // Deferred warnings run outside the lifecycle lock and the close step accumulator.
            try (MockedStatic<CacheCleanup> cleanup = Mockito.mockStatic(CacheCleanup.class, Mockito.CALLS_REAL_METHODS)) {
                cleanup.when(() -> CacheCleanup.suppressOnce(eq(first), eq(diagnostic))).thenThrow(new OutOfMemoryError("cannot attach diagnostic"));
                assertSame(first, assertThrows(Error.class, cache::close));
                cleanup.verify(() -> CacheCleanup.suppressOnce(first, diagnostic));
                assertEquals(0, first.getSuppressed().length);
            }
            verify(store).close();
            assertReleasedConfiguration(cache);
        } finally {
            cache.close();
        }
    }

    // Interruption during cleanup

    @ParameterizedTest
    @ValueSource(strings = { "remove", "clear", "close-remove", "close-store" })
    void cleanupPreservesAnExistingInterruptConsumedByTheStore(final String operation) {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenAnswer(_ -> {
            if (!"close-store".equals(operation)) {
                Thread.interrupted();
            }
            return true;
        });
        Mockito.doAnswer(_ -> {
            if ("close-store".equals(operation)) {
                Thread.interrupted();
            }
            return null;
        }).when(store).close();

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            Thread.currentThread().interrupt();
            switch (operation) {
                case "remove" -> cache.remove("key");
                case "clear" -> cache.clear();
                default -> cache.close();
            }
            assertTrue(Thread.interrupted());
            verify(store).remove("key");
            cache.close();
            verify(store).close();
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void closePreservesInterruptThatRemainsSetThroughoutShutdown() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenReturn(true);

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            Thread.currentThread().interrupt();
            cache.close();
            assertTrue(Thread.interrupted());
            verify(store).remove("key");
            verify(store).close();
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void closePreservesAnInterruptReceivedWhileWaitingForTheLifecycleLock() throws Exception {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        when(store.remove(any())).thenAnswer(_ -> Thread.interrupted());
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        final ReentrantReadWriteLock lifecycle = lifecycleLockOf(cache);
        final FutureTask<Boolean> close = new FutureTask<>(() -> {
            cache.close();
            return Thread.interrupted();
        });
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            lifecycle.readLock().lock();
            try {
                final Thread writer = Thread.startVirtualThread(close);
                awaitCondition("close queued behind reader", () -> lifecycle.hasQueuedThread(writer));
                writer.interrupt();
            } finally {
                lifecycle.readLock().unlock();
            }
            assertTrue(close.get(5, TimeUnit.SECONDS));
            verify(store).remove("key");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "true,false", "false,true", "true,true" })
    void laterStoreRemovalCannotConsumeAnInterruptRaisedByAnEarlierRemoval(final boolean orphaned, final boolean clear) {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any())).thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            when(store.remove(any())).thenThrow(new IllegalStateException("unavailable"));
            for (final String key : List.of("a", "b")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
                if (orphaned) {
                    cache.remove(key);
                }
            }
            // The order of the keys is immaterial. The first callback signals and the second consumes it.
            Mockito.doAnswer(_ -> {
                Thread.currentThread().interrupt();
                return true;
            }).doAnswer(_ -> Thread.interrupted()).when(store).remove(any());
            if (clear) {
                cache.clear();
            } else {
                cache.close();
            }
            assertTrue(Thread.interrupted());
            verify(store, times(orphaned ? 4 : 2)).remove(any());
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void closePreservesAnInterruptionFromNativeCleanupThroughStoreShutdown() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final InterruptedException interrupted = new InterruptedException("native cleanup interrupted");
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store) {
            @Override
            protected void deallocate() {
                sneakyThrow(interrupted);
            }
        };
        try {
            assertSame(interrupted, assertThrows(InterruptedException.class, cache::close));
            assertTrue(Thread.interrupted());
            verify(store).close();
            assertReleasedConfiguration(cache);
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void closePreservesInterruptedStoreCloseSuppressedByAnEarlierFailure() {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final AssertionError failure = new AssertionError("remove failed");
        final InterruptedException interrupted = new InterruptedException("store shutdown interrupted");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenThrow(failure);
        Mockito.doAnswer(_ -> {
            throw interrupted;
        }).when(store).close();

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            assertSame(failure, assertThrows(AssertionError.class, cache::close));
            assertArrayEquals(new Throwable[] { interrupted }, failure.getSuppressed());
            assertTrue(Thread.interrupted());
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void closeFailuresRecordDoesNotDuplicateExistingSuppressedAfterOutOfMemoryError() throws Exception {
        final Class<?> closeFailuresClass = Class.forName(AbstractOffHeapCache.class.getName() + "$CloseFailures");
        final Constructor<?> ctor = closeFailuresClass.getDeclaredConstructor();
        ctor.setAccessible(true);
        final Object accumulator = ctor.newInstance();
        final Method record = closeFailuresClass.getDeclaredMethod("record", Throwable.class);
        record.setAccessible(true);

        final StoreError first = new StoreError("first");
        final StoreError existing = new StoreError("existing suppressed");
        first.addSuppressed(existing);
        final StoreError second = new StoreError("second");

        record.invoke(accumulator, first);
        // Simulate OOM while seeding the deduplication map from first.getSuppressed().
        try (var _ = Mockito.mockConstruction(IdentityHashMap.class,
                (map, _) -> when(map.put(any(), any())).thenThrow(new OutOfMemoryError("cannot seed map")))) {
            record.invoke(accumulator, second);
        }
        // Recording the already-suppressed failure afterward must not append a duplicate.
        record.invoke(accumulator, existing);
        assertArrayEquals(new Throwable[] { existing }, first.getSuppressed());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void closePreservesUndeclaredInterruptedExceptionWhenQueueingRemovalWarningThrowsOom(final boolean orphaned) throws Exception {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final InterruptedException interrupted = new InterruptedException("store remove interrupted");
        if (orphaned) {
            when(store.remove("k")).thenThrow(new IllegalStateException("initial remove failed")).thenAnswer(_ -> {
                throw interrupted;
            });
        } else {
            when(store.remove("k")).thenAnswer(_ -> {
                throw interrupted;
            });
        }

        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        final OutOfMemoryError warningOom = new OutOfMemoryError("cannot allocate cleanupWarnings entry");
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            if (orphaned) {
                cache.remove("k");
            }
            Thread.interrupted();
            failNextWarningQueue(cache, warningOom);
            assertSame(warningOom, assertThrows(OutOfMemoryError.class, cache::close));
            assertTrue(Thread.interrupted(), "close() must preserve the undeclared InterruptedException even when warning queueing throws OOM");
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }
}
