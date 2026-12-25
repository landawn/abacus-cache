/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestStores.newRemoveFailingStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.failNextWarningQueue;
import static com.landawn.abacus.cache.OffHeapTestSupport.installFailingReclamation;
import static com.landawn.abacus.cache.OffHeapTestSupport.lifecycleLockOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.putToDiskMethod;
import static com.landawn.abacus.cache.OffHeapTestSupport.runMaintenance;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.sneakyThrow;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestCaches.PromotionCopyOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestKeys.CollidingComparableKey;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.type.Type;

/** Deferred cleanup diagnostics, including reentrant loggers and failures after retirement. */
class OffHeapCacheCleanupWarningTest {

    // Entry retirement

    @Test
    void mapFailureAfterRetirementKeepsWarningsInterruptAndReplacement() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final InterruptedException interrupted = new InterruptedException("interrupted store removal");
        final AssertionError diagnostic = new AssertionError("appender failed");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenAnswer(_ -> {
            throw interrupted;
        }).thenReturn(true);
        doThrow(diagnostic).when(logger).warn(anyString(), eq(interrupted));

        final AtomicInteger tier = new AtomicInteger(2);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store, (key, value, size) -> tier.get());
        try {
            final Field threshold = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            threshold.setAccessible(true);
            threshold.setInt(cache, 1);
            // Grow the table, then build a bin of eight keys. Replacing the last key
            // treeifies the bin after compute has published the replacement.
            for (int i = 10; i < 40; i++) {
                assertTrue(cache.put(i, new byte[] { 0 }));
            }
            for (int i = 1; i < 8; i++) {
                assertTrue(cache.put(new CollidingComparableKey(i, 0), new byte[] { 1 }));
            }
            final CollidingComparableKey last = new CollidingComparableKey(8, 0);
            assertTrue(cache.put(last, new byte[] { 1 }));
            tier.set(1);
            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(last, new byte[] { 2 }));
            assertTrue(Thread.interrupted());
            assertEquals("forced compareTo failure", failure.getMessage());
            assertArrayEquals(new Throwable[] { diagnostic }, failure.getSuppressed());
            verify(logger).warn(startsWith("1 off-heap cache keys have orphaned"));
            verify(logger).warn(anyString(), eq(interrupted));
            assertArrayEquals(new byte[] { 2 }, cache.getOrNull(last));
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void diskRemovalWarningCanReadTheRetiredKeyAndCannotUndoRemoval() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("k")).thenThrow(new IllegalStateException("try again")).thenReturn(true);

        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            final AtomicBoolean observed = new AtomicBoolean();
            Mockito.doAnswer(call -> {
                // Guard the read so a regression fails the test without blocking on our own write hold.
                if (cache.size() == 0 && !cache.containsKey("k")) {
                    observed.set(cache.getOrNull("k") == null);
                }
                Thread.interrupted(); // An appender waiting on its queue can clear the caller's flag.
                throw new IllegalStateException("appender unavailable");
            }).when(logger).warn(anyString(), any(Throwable.class));

            assertTrue(cache.put("k", new byte[] { 1 }));
            Thread.currentThread().interrupt();
            try {
                cache.remove("k");
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertTrue(observed.get(), "logging must see the completed retirement");
            assertTrue(cache.keySet().isEmpty());
            cache.clear();
            verify(store, times(2)).remove("k");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void diskCleanupWarningsCanWaitForAnotherThreadToReadTheRemovedKey(final boolean expiry) throws Exception {
        final Logger logger = mock(Logger.class);
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final IllegalStateException failure = new IllegalStateException("try again");
        final OffHeapStore<String> store = newRemoveFailingStore(backing, new AtomicInteger(1), failure);
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(store, (key, value, size) -> 2, logger);
        try {
            // Exercise both warnings on the same failed removal.
            final Field threshold = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            threshold.setAccessible(true);
            threshold.setInt(cache, 1);
            final List<Boolean> observations = new ArrayList<>();
            final Answer<Void> probe = call -> {
                // A same-thread read can reenter the map's bin lock. A second thread would block on it.
                final FutureTask<Boolean> read = new FutureTask<>(() -> cache.containsKey("k"));
                Thread.startVirtualThread(read);
                observations.add(read.get(5, TimeUnit.SECONDS));
                return null;
            };
            Mockito.doAnswer(probe).when(logger).warn(contains("orphaned OffHeapStore bytes"));
            Mockito.doAnswer(probe).when(logger).warn(anyString(), eq(failure));

            assertTrue(cache.put("k", new byte[] { 1 }));
            if (expiry) {
                setActivityTime(entriesOf(cache).get("k").activityPrint, "createdTime", 0L);
                assertNull(cache.getOrNull("k"));
            } else {
                cache.remove("k");
            }

            assertEquals(List.of(false, false), observations, "both warnings must see a completed removal without blocking the reader");
            assertTrue(cache.keySet().isEmpty());
            assertTrue(backing.containsKey("k"));
            cache.clear();
            assertTrue(backing.isEmpty());
        } finally {
            cache.close();
        }
    }

    @Test
    void diskCleanupWarningCanWaitForAReadBehindAQueuedClose() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        final ReentrantReadWriteLock lifecycle = lifecycleLockOf(cache);
        final FutureTask<Void> close = new FutureTask<>(cache::close, null);
        try {
            when(store.remove("k")).thenAnswer(_ -> {
                final Thread writer = Thread.startVirtualThread(close);
                awaitCondition("close queued behind removal", () -> lifecycle.hasQueuedThread(writer));
                throw new IllegalStateException("store unavailable");
            }).thenReturn(true);
            final AtomicBoolean observed = new AtomicBoolean();
            Mockito.doAnswer(_ -> {
                // getOrNull needs a lifecycle read hold. A queued writer prevents a new reader
                // from entering until the original remover drops its own read hold.
                final FutureTask<?> reader = new FutureTask<>(() -> assertThrows(IllegalStateException.class, () -> cache.getOrNull("k")));
                Thread.startVirtualThread(reader);
                reader.get(5, TimeUnit.SECONDS);
                observed.set(true);
                return null;
            }).when(logger).warn(anyString(), any(Throwable.class));

            assertTrue(cache.put("k", new byte[] { 1 }));
            cache.remove("k");
            close.get(5, TimeUnit.SECONDS);
            assertTrue(observed.get(), "the appender must be able to wait for the reader");
            verify(store, times(2)).remove("k");
        } finally {
            cache.close();
        }
    }

    // Bulk and nested cleanup

    @ParameterizedTest
    @ValueSource(strings = { "clear", "maintenance", "close" })
    void bulkCleanupSummarizesRepeatedFailuresAfterUnlocking(final String operation) throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenThrow(new IllegalStateException("offline")).thenThrow(new IllegalStateException("still offline")).thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            final ReentrantReadWriteLock lifecycle = lifecycleLockOf(cache);
            final List<String> messages = new ArrayList<>();
            Mockito.doAnswer(call -> {
                if (lifecycle.getReadHoldCount() == 0 && !lifecycle.isWriteLockedByCurrentThread()) {
                    messages.add(call.getArgument(0));
                }
                return null;
            }).when(logger).warn(anyString(), any(Throwable.class));

            assertTrue(cache.put("one", new byte[] { 1 }));
            assertTrue(cache.put("two", new byte[] { 2 }));
            // The third removal succeeds and must not inherit the previous key's failure.
            assertTrue(cache.put("three", new byte[] { 3 }));
            switch (operation) {
                case "clear" -> cache.clear();
                case "close" -> cache.close();
                case "maintenance" -> {
                    for (final var entry : entriesOf(cache).values()) {
                        setActivityTime(entry.activityPrint, "createdTime", 0L);
                    }
                    runMaintenance(cache);
                }
                default -> throw new AssertionError(operation);
            }
            assertEquals(1, messages.size());
            assertTrue(messages.getFirst().contains("2 occurrences"));
            assertTrue(entriesOf(cache).isEmpty());
        } finally {
            cache.close();
        }
    }

    @Test
    void nestedRemovalDefersItsWarningUntilTheOuterReadUnlocks() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("nested")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            final ReentrantReadWriteLock lifecycle = lifecycleLockOf(cache);
            final List<Integer> readHolds = new ArrayList<>();
            Mockito.doAnswer(_ -> readHolds.add(lifecycle.getReadHoldCount())).when(logger).warn(anyString(), any(Throwable.class));
            when(store.get("outer")).thenAnswer(_ -> {
                cache.remove("nested");
                // This independent read must neither consume nor publish the outer thread's pending warning.
                final FutureTask<byte[]> peer = new FutureTask<>(() -> cache.getOrNull("absent"));
                Thread.startVirtualThread(peer);
                assertNull(peer.get(5, TimeUnit.SECONDS));
                assertTrue(readHolds.isEmpty());
                return new byte[] { 1 };
            });
            assertTrue(cache.put("outer", new byte[] { 1 }));
            assertTrue(cache.put("nested", new byte[] { 2 }));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("outer"));
            assertEquals(List.of(0), readHolds);
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void nestedCloseInsideStoreRemoveDefersWarningUntilOuterCloseUnlocks() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final AtomicReference<HeapOffHeapCache> owner = new AtomicReference<>();
        final AtomicInteger removeCalls = new AtomicInteger();
        when(store.remove(any())).thenAnswer(_ -> {
            if (removeCalls.incrementAndGet() == 1) {
                throw new IllegalStateException("offline");
            }
            owner.get().close();
            return true;
        });

        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        owner.set(cache);
        try {
            final ReentrantReadWriteLock lifecycle = lifecycleLockOf(cache);
            final List<Boolean> writeLockedDuringWarn = new ArrayList<>();
            Mockito.doAnswer(_ -> {
                writeLockedDuringWarn.add(lifecycle.isWriteLockedByCurrentThread());
                return null;
            }).when(logger).warn(anyString(), any(Throwable.class));

            assertTrue(cache.put("one", new byte[] { 1 }));
            assertTrue(cache.put("two", new byte[] { 2 }));
            cache.close();

            assertEquals(List.of(false), writeLockedDuringWarn, "nested close must not deliver warnings while the write lock is still held");
            verify(store, times(2)).remove(any());
            verify(store).close();
        } finally {
            cache.close();
        }
    }

    @Test
    void caughtNestedFailureCannotAbsorbAnOuterOperationsLoggerError() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final AssertionError fatal = new AssertionError("disk error");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("one")).thenThrow(new IllegalStateException()).thenThrow(fatal).thenReturn(true);
        when(store.remove("two")).thenThrow(new IllegalStateException()).thenThrow(new IllegalStateException()).thenReturn(true);
        final AssertionError diagnostic = new AssertionError("appender failed");
        doThrow(diagnostic).when(logger).warn(contains("orphaned OffHeapStore bytes"), any(Throwable.class));

        final AtomicReference<HeapOffHeapCache> owner = new AtomicReference<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store, (key, value, size) -> {
            if ("outer".equals(key)) {
                assertSame(fatal, assertThrows(AssertionError.class, owner.get()::clear));
            }
            return 2;
        });
        owner.set(cache);
        try {
            for (final String key : List.of("one", "two")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
                cache.remove(key);
            }
            assertSame(diagnostic, assertThrows(AssertionError.class, () -> cache.put("outer", new byte[] { 2 })));
            assertTrue(cache.containsKey("outer"));
            assertEquals(0, fatal.getSuppressed().length);
        } finally {
            cache.close();
        }
    }

    // Logging failures

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void diskCleanupWarningErrorLeavesTheReplacementOrPromotionReadable(final boolean promotion) throws Exception {
        final Logger logger = mock(Logger.class);
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final IllegalStateException failure = new IllegalStateException("try again");
        final AssertionError diagnostic = new AssertionError("appender unavailable");
        final OffHeapStore<String> store = newRemoveFailingStore(backing, new AtomicInteger(1), failure);
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(store, null, logger);
        try {
            final AtomicBoolean visibleToAppender = new AtomicBoolean();
            final ReentrantReadWriteLock lifecycle = lifecycleLockOf(cache);
            Mockito.doAnswer(_ -> {
                assertEquals(0, lifecycle.getReadHoldCount());
                visibleToAppender.set(cache.containsKey("k"));
                throw diagnostic;
            }).when(logger).warn(anyString(), eq(failure));

            final byte[] original = { 1, 2, 3 };
            final byte[] replacement = { 4, 5 };
            assertTrue(cache.put("filler", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            assertTrue(cache.put("k", original));
            cache.remove("filler");
            assertEquals(1, cache.stats().sizeOnDisk());

            final Executable operation = promotion ? () -> cache.getOrNull("k") : () -> cache.put("k", replacement);
            assertSame(diagnostic, assertThrows(AssertionError.class, operation));

            assertTrue(visibleToAppender.get(), "the new mapping must be published before the warning");
            assertTrue(cache.containsKey("k"));
            assertArrayEquals(promotion ? original : replacement, cache.getOrNull("k"));
            assertEquals(1, cache.size());
            assertEquals(0, cache.stats().sizeOnDisk());
            assertEquals(promotion ? 1 : 0, cache.stats().hitCountFromDisk());
            assertEquals(promotion ? 2 : 3, cache.stats().putCount());
            assertTrue(backing.containsKey("k"));
            cache.clear();
            assertTrue(backing.isEmpty());
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    @Test
    void diskCleanupWarningErrorCannotMaskAFailedDiskOverwrite() throws Exception {
        final Logger logger = mock(Logger.class);
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final IllegalStateException removalFailure = new IllegalStateException("try again");
        final OffHeapStore<String> store = newRemoveFailingStore(backing, new AtomicInteger(1), removalFailure);
        final AtomicReference<Runnable> insidePut = new AtomicReference<>(() -> {
        });
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(store, (key, value, size) -> {
            insidePut.get().run();
            return 2;
        }, logger);
        try {
            final AssertionError diagnostic = new AssertionError("appender unavailable");
            final AtomicBoolean unlinked = new AtomicBoolean();
            Mockito.doAnswer(_ -> {
                unlinked.set(cache.keySet().isEmpty());
                throw diagnostic;
            }).when(logger).warn(anyString(), eq(removalFailure));

            assertTrue(cache.put("k", new byte[] { 1 }));
            // An invalid lifetime fails entry construction after the store has overwritten the prior bytes.
            final Method putToDisk = putToDiskMethod();
            // Run it inside a put, whose lifecycle read hold and warning delivery it relies on.
            insidePut.set(() -> {
                try {
                    putToDisk.invoke(cache, "k", Type.of(byte[].class), new byte[] { 2 }, 0L, 60_000L, true);
                } catch (final InvocationTargetException e) {
                    throw (IllegalArgumentException) e.getCause();
                } catch (final IllegalAccessException e) {
                    throw new AssertionError(e);
                }
            });
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> cache.put("outer", new byte[] { 3 }));

            assertArrayEquals(new Throwable[] { diagnostic }, failure.getSuppressed());
            assertTrue(unlinked.get(), "the overwritten entry must be unlinked before the warning");
            assertNull(cache.getOrNull("k"));
            cache.clear();
            assertTrue(backing.isEmpty());
        } finally {
            cache.close();
        }
    }

    @Test
    void clearAttachesCoalescedWarningFailureToTheActualReclamationFailure() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenThrow(new IllegalStateException()).thenThrow(new IllegalStateException()).thenReturn(true);
        final IllegalStateException diagnostic = new IllegalStateException("appender failed");
        doThrow(diagnostic).when(logger).warn(contains("2 occurrences"), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store, (key, value, size) -> "memory".equals(key) ? 1 : 2);
        try {
            for (final String key : List.of("one", "two", "memory")) {
                assertTrue(cache.put(key, new byte[] { 1 }));
            }
            installFailingReclamation(cache).armed = true;
            final OutOfMemoryError primary = assertThrows(OutOfMemoryError.class, cache::clear);
            assertArrayEquals(new Throwable[] { diagnostic }, primary.getSuppressed());
            verify(logger).warn(contains("2 occurrences"), any(Throwable.class));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void orphanThresholdWarningErrorPropagatesAfterBothWarningsAndRetirement(final boolean bothFail) throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        final IllegalStateException failure = new IllegalStateException("store unavailable");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("k")).thenThrow(failure).thenReturn(true);
        final AssertionError diagnostic = new AssertionError("threshold warning failed");
        doThrow(diagnostic).when(logger).warn(contains("orphaned OffHeapStore bytes"));
        final AssertionError second = new AssertionError("removal warning failed");
        if (bothFail) {
            doThrow(second).when(logger).warn(anyString(), eq(failure));
        }
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            final Field threshold = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            threshold.setAccessible(true);
            threshold.setInt(cache, 1);
            assertTrue(cache.put("k", new byte[] { 1 }));
            assertSame(diagnostic, assertThrows(AssertionError.class, () -> cache.remove("k")));
            assertEquals(bothFail ? List.of(second) : List.of(), List.of(diagnostic.getSuppressed()));
            verify(logger).warn(anyString(), eq(failure));
            assertFalse(cache.containsKey("k"));
            cache.clear();
            verify(store, times(2)).remove("k");
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void clearAttachesLoggerErrorToThrowableEscapingOutsideCollect() {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove(any())).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final AssertionError diagnostic = new AssertionError("appender failed");
        doThrow(diagnostic).when(logger).warn(anyString(), any(Throwable.class));

        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store);
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            final OutOfMemoryError escapedOom = new OutOfMemoryError("allocation failed between cleanup steps");
            final AtomicInteger collectCalls = new AtomicInteger();
            try (MockedStatic<CacheCleanup> cleanup = Mockito.mockStatic(CacheCleanup.class, Mockito.CALLS_REAL_METHODS)) {
                cleanup.when(() -> CacheCleanup.collect(any(), any())).thenAnswer(invocation -> {
                    if (collectCalls.incrementAndGet() == 2) {
                        throw escapedOom;
                    }
                    return invocation.callRealMethod();
                });

                assertSame(escapedOom, assertThrows(OutOfMemoryError.class, cache::clear));
                assertArrayEquals(new Throwable[] { diagnostic }, escapedOom.getSuppressed());
            }
        } finally {
            cache.close();
        }
    }

    /** Interruptible I/O fails while the thread's interrupt status is set, so restore the status only after the last removal. */
    @ParameterizedTest
    @ValueSource(strings = { "clear", "maintenance" })
    @SuppressWarnings("unchecked")
    void interruptedRemovalDoesNotFailTheRemainingRemovals(final String operation) throws Exception {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        final List<Object> interruptedKeys = new ArrayList<>();
        final List<Object> removedKeys = new ArrayList<>();
        when(store.remove(any())).thenAnswer(call -> {
            assertFalse(Thread.currentThread().isInterrupted(), "a later removal ran with the interrupt status set");
            if (interruptedKeys.isEmpty()) {
                interruptedKeys.add(call.getArgument(0));
                throw new InterruptedException("interrupted removal");
            }
            removedKeys.add(call.getArgument(0));
            return true;
        });
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store);
        try {
            for (int i = 0; i < 5; i++) {
                assertTrue(cache.put("k" + i, new byte[] { 1 }, 60_000L, 0L));
            }
            Thread.interrupted();
            if ("clear".equals(operation)) {
                cache.clear();
            } else {
                entriesOf(cache).values().forEach(entry -> setActivityTime(entry.activityPrint, "createdTime", 0L));
                runMaintenance(cache);
            }
            assertTrue(Thread.interrupted(), "the store's interruption must reach the caller");
            assertEquals(0, cache.size());
            assertEquals(4, removedKeys.size());

            // Only the interrupted removal is left for the next clear().
            cache.clear();
            assertEquals(5, removedKeys.size());
            assertEquals(interruptedKeys.getFirst(), removedKeys.getLast());
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "remove", "clear", "replace" })
    void interruptedRemovalSurvivesFailureToQueueWarning(final String operation) throws Exception {
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("k")).thenAnswer(_ -> {
            throw new InterruptedException("interrupted removal");
        }).thenReturn(true);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store, (_, _, size) -> size == 1 ? 2 : 1);
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            final OutOfMemoryError warningOom = new OutOfMemoryError("cannot allocate warning");
            Thread.interrupted();
            failNextWarningQueue(cache, warningOom);
            assertSame(warningOom, assertThrows(OutOfMemoryError.class, () -> {
                switch (operation) {
                    case "remove" -> cache.remove("k");
                    case "clear" -> cache.clear();
                    case "replace" -> cache.put("k", new byte[] { 2, 3 });
                    default -> throw new AssertionError(operation);
                }
            }));
            assertTrue(Thread.interrupted(), "the warning allocation failure must not swallow the store interruption");
            cache.clear();
            verify(store, times(2)).remove("k");
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    @Test
    void failedDiskOverwritePreservesDeferredFailureWhenQueueingWarningThrowsOutOfMemoryError() throws Exception {
        final Logger logger = mock(Logger.class);
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final IllegalStateException removalFailure = new IllegalStateException("try again");
        final AtomicInteger failingRemoves = new AtomicInteger(1);
        final OffHeapStore<String> store = newRemoveFailingStore(backing, failingRemoves, removalFailure);
        final OutOfMemoryError warningOom = new OutOfMemoryError("cannot allocate cleanupWarnings map");
        final AtomicReference<Runnable> insidePut = new AtomicReference<>(() -> {
        });
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(store, (key, value, size) -> {
            insidePut.get().run();
            return 2;
        }, logger);
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            final Method putToDisk = putToDiskMethod();
            insidePut.set(() -> {
                try (MockedStatic<CacheCleanup> cleanup = Mockito.mockStatic(CacheCleanup.class, Mockito.CALLS_REAL_METHODS)) {
                    // After free(), even allocating a capturing lambda for collect() could fail
                    // before the collector starts. The warning must be guarded directly.
                    cleanup.when(() -> CacheCleanup.collect(any(), any())).thenAnswer(invocation -> {
                        if (failingRemoves.get() == 0) {
                            throw new OutOfMemoryError("cannot create another cleanup step");
                        }
                        return invocation.callRealMethod();
                    });
                    try {
                        failNextWarningQueue(cache, warningOom);
                        putToDisk.invoke(cache, "k", Type.of(byte[].class), new byte[] { 2 }, 0L, 60_000L, true);
                    } catch (final InvocationTargetException e) {
                        throw (IllegalArgumentException) e.getCause();
                    } catch (final ReflectiveOperationException e) {
                        throw new AssertionError(e);
                    }
                }
            });

            final IllegalArgumentException primary = assertThrows(IllegalArgumentException.class, () -> cache.put("outer", new byte[] { 3 }));
            assertArrayEquals(new Throwable[] { warningOom }, primary.getSuppressed());
            assertNull(cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedDiskOverwriteRestoresInterruptWhenQueueingWarningThrowsInterruptedException() throws Exception {
        final Logger logger = mock(Logger.class);
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final IllegalStateException removalFailure = new IllegalStateException("try again");
        final OffHeapStore<String> store = newRemoveFailingStore(backing, new AtomicInteger(1), removalFailure);
        final InterruptedException warningInterrupted = new InterruptedException("warning queue interrupted");
        final AtomicReference<Runnable> insidePut = new AtomicReference<>(() -> {
        });
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(store, (key, value, size) -> {
            insidePut.get().run();
            return 2;
        }, logger);
        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            final Method putToDisk = putToDiskMethod();
            final Field warningsField = AbstractOffHeapCache.class.getDeclaredField("cleanupWarnings");
            final Field batchesField = AbstractOffHeapCache.class.getDeclaredField("pendingWarningBatches");
            warningsField.setAccessible(true);
            batchesField.setAccessible(true);

            insidePut.set(() -> {
                try {
                    ((ThreadLocal<Map<String, Object>>) warningsField.get(cache)).set(new LinkedHashMap<>() {
                        @Override
                        public Object computeIfAbsent(final String message, final Function<? super String, ?> factory) {
                            throw sneakyThrow(warningInterrupted);
                        }
                    });
                    ((AtomicInteger) batchesField.get(cache)).incrementAndGet();
                    putToDisk.invoke(cache, "k", Type.of(byte[].class), new byte[] { 2 }, 0L, 60_000L, true);
                } catch (final InvocationTargetException e) {
                    throw (IllegalArgumentException) e.getCause();
                } catch (final ReflectiveOperationException e) {
                    throw new AssertionError(e);
                }
            });

            Thread.interrupted();
            final IllegalArgumentException primary = assertThrows(IllegalArgumentException.class, () -> cache.put("outer", new byte[] { 3 }));
            assertTrue(Thread.interrupted(), "finishCleanupAfterFailure must restore interrupt status for InterruptedException");
            assertArrayEquals(new Throwable[] { warningInterrupted }, primary.getSuppressed());
            assertNull(cache.getOrNull("k"));
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }
}
