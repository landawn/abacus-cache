/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestSupport.assertReleasedConfiguration;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.installFailingReclamation;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.totalOccupiedSlots;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.cache.OffHeapTestCaches.GuardedOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestSupport.FailingReclamationBitSet;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/** Constructor validation, shutdown registration, clearing and native copy rollback. */
class AbstractOffHeapCacheTest {

    // Maintenance executor

    /**
     * Loading this class during JVM shutdown must not fail its static initialization: the maintenance
     * scheduler falls back to daemon threads without the exit hook, as AbstractCache's executor does.
     */
    @Test
    void maintenanceExecutorFallsBackToDaemonThreadsDuringJvmShutdown() throws Exception {
        Class.forName(AbstractOffHeapCache.class.getName());
        final Runtime runtime = mock(Runtime.class);
        doThrow(new IllegalStateException("Shutdown in progress")).when(runtime).addShutdownHook(any(Thread.class));
        final ScheduledExecutorService executor;

        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            executor = AbstractOffHeapCache.createMaintenanceExecutor();
        }

        final InheritableThreadLocal<String> request = new InheritableThreadLocal<>();
        try {
            request.set("request");
            assertTrue(executor.schedule(() -> Thread.currentThread().isDaemon(), 1, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS));
            assertNull(executor.submit(request::get).get(5, TimeUnit.SECONDS));
        } finally {
            request.remove();
            executor.shutdownNow();
        }
    }

    // Constructor arguments

    /**
     * A {@code null} logger is rejected eagerly with {@link IllegalArgumentException} before any
     * native memory is allocated, while {@code null} serializer, deserializer, store, promotion
     * tester, and store selector remain accepted as "use the default / feature disabled".
     */
    @Test
    void constructorRejectsNullLoggerBeforeAllocationButAcceptsNullOptionalCallbacks() {
        final AtomicBoolean allocated = new AtomicBoolean();

        assertThrows(IllegalArgumentException.class, () -> new AbstractOffHeapCache<String, byte[]>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L,
                60_000L, AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, null, false, null, null, null) {
            @Override
            protected long allocate(final long capacityInBytes) {
                allocated.set(true);
                return 0L;
            }

            @Override
            protected void deallocate() {
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            }
        });

        assertFalse(allocated.get(), "validation must fail before native memory is allocated");

        final GuardedOffHeapCache cache = new GuardedOffHeapCache();
        try {
            assertNotNull(cache.serializer);
            assertNotNull(cache.deserializer);
            assertNull(cache.offHeapStore);
            assertNull(cache.testerForLoadingItemFromDiskToMemory);
            assertNull(cache.storeSelector);
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1023, 1048577 })
    void rejectsBlockSizesOutsideTheAllocatorRange(final int maxBlockSize) {
        assertThrows(IllegalArgumentException.class, () -> OffHeapCache.builder().capacityInMB(1).maxBlockSizeInBytes(maxBlockSize).build());
    }

    @ParameterizedTest
    @ValueSource(floats = { -0.1f, 1.1f, Float.NaN })
    void rejectsVacatingFactorsOutsideTheValidFraction(final float factor) {
        assertThrows(IllegalArgumentException.class, () -> OffHeapCache.builder().capacityInMB(1).vacatingFactor(factor).build());
    }

    /**
     * A capacity of {@code Integer.MAX_VALUE} MB (~2 PB) is impossible to satisfy, so construction
     * must fail with {@link OutOfMemoryError} while sizing the base-class segment table rather than
     * returning a half-built cache.
     */
    @Test
    void impossibleCapacityFailsConstructionWithOutOfMemoryError() {
        assertThrows(OutOfMemoryError.class, () -> new ForeignMemoryOffHeapCache<String, byte[]>(Integer.MAX_VALUE));
    }

    // Shutdown hook registration

    @Test
    void shutdownHookDoesNotRetainTheCreatingThreadsContext() {
        final OffHeapCache.Builder<String, byte[]> builder = OffHeapCache.<String, byte[]> builder().capacityInMB(1);
        final AtomicBoolean inherited = new AtomicBoolean();
        final InheritableThreadLocal<Object> request = new InheritableThreadLocal<>() {
            @Override
            protected Object childValue(final Object value) {
                inherited.set(true);
                return value;
            }
        };

        request.set(new Object());
        try {
            builder.build().close();
            assertFalse(inherited.get());
        } finally {
            request.remove();
        }
    }

    @ParameterizedTest
    @CsvSource({ "0,false,false,false", "10000,true,true,false", "10000,true,false,false", "10000,true,true,true" })
    void failedShutdownHookRegistrationReleasesAllAcquiredResources(final long evictDelay, final boolean withStore, final boolean storeCloseFails,
            final boolean checkedFailure) throws Exception {
        Class.forName(AbstractOffHeapCache.class.getName());
        final Logger logger = mock(Logger.class);
        final Runtime runtime = mock(Runtime.class);
        final Exception registrationFailure = checkedFailure ? new IOException("undeclared registration failure")
                : new IllegalStateException("JVM shutting down");
        final IllegalStateException storeFailure = new IllegalStateException("store close failed");
        // Simulate a checked exception escaping a method whose signature declares none.
        Mockito.doAnswer(_ -> {
            throw registrationFailure;
        }).when(runtime).addShutdownHook(any(Thread.class));
        final OffHeapStore<String> store = withStore ? mock(OffHeapStore.class) : null;
        if (storeCloseFails) {
            doThrow(storeFailure).when(store).close();
        }
        final AtomicInteger allocations = new AtomicInteger();
        final AtomicInteger releases = new AtomicInteger();
        final AtomicReference<AbstractOffHeapCache<?, ?>> released = new AtomicReference<>();
        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            final Exception failure = assertThrows(registrationFailure.getClass(),
                    () -> new AbstractOffHeapCache<String, byte[]>(1, 1024, evictDelay, 60_000, 0, 0f, null, null, store, false, null, null, logger) {
                        @Override
                        protected long allocate(final long bytes) {
                            allocations.incrementAndGet();
                            return 0;
                        }

                        @Override
                        protected void deallocate() {
                            releases.incrementAndGet();
                            released.set(this);
                        }

                        @Override
                        protected void copyToMemory(final long pointer, final byte[] bytes, final int offset, final int length) {
                            // No entry is installed before shutdown-hook registration.
                        }

                        @Override
                        protected void copyFromMemory(final long pointer, final byte[] bytes, final int offset, final int length) {
                            // Construction failure cannot read an entry.
                        }
                    });
            assertSame(registrationFailure, failure);
            assertEquals(1, allocations.get());
            assertEquals(1, releases.get());
            assertReleasedConfiguration(released.get());
            assertEquals(storeCloseFails ? 1 : 0, failure.getSuppressed().length);
            if (withStore) {
                if (storeCloseFails) {
                    assertSame(storeFailure, failure.getSuppressed()[0]);
                }
                verify(store).close();
            }
        }
    }

    @Test
    void shutdownBeforeMaintenanceStartsClosesTheStoreExactlyOnce() throws Exception {
        Class.forName(OffHeapCache.class.getName());
        final Runtime runtime = mock(Runtime.class);
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        // Model shutdown immediately after registration, before the constructor
        // can publish the scheduled task. The JVM cannot retain the test hook.
        Mockito.doAnswer(call -> {
            call.<Thread> getArgument(0).run();
            return null;
        }).when(runtime).addShutdownHook(any(Thread.class));

        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(60_000).offHeapStore(store).build();
            assertTrue(cache.isClosed());
            assertReleasedConfiguration(cache);
            assertThrows(IllegalStateException.class, () -> cache.put("key", new byte[1]));
            cache.close();
            verify(store).close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void shutdownBeforeMaintenanceStartsCancelsScheduledFutureWithoutInterrupting() throws Exception {
        final Runtime runtime = mock(Runtime.class);
        final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        final ScheduledFuture<?> future = mock(ScheduledFuture.class);
        doReturn(future).when(scheduler).scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class));

        try (IsolatedOffHeapClasses isolated = new IsolatedOffHeapClasses()) {
            try (MockedStatic<Executors> executors = Mockito.mockStatic(Executors.class, Mockito.CALLS_REAL_METHODS)) {
                executors.when(() -> Executors.unconfigurableScheduledExecutorService(any())).thenReturn(scheduler);
                // Initialize the isolated AbstractOffHeapCache while Executors returns our mock scheduler.
                isolated.base();
            }

            // Trigger shutdown immediately on the cache's own hook registration before maintenanceFuture is published.
            Mockito.doAnswer(call -> {
                call.<Thread> getArgument(0).run();
                return null;
            }).when(runtime).addShutdownHook(any(Thread.class));

            try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
                runtimes.when(Runtime::getRuntime).thenReturn(runtime);
                final Object builder = isolated.type("OffHeapCache").getMethod("builder").invoke(null);
                builder.getClass().getMethod("capacityInMB", int.class).invoke(builder, 1);
                builder.getClass().getMethod("evictDelay", long.class).invoke(builder, 60_000L);
                builder.getClass().getMethod("build").invoke(builder);
            }

            verify(future).cancel(false);
            verify(future, never()).cancel(true);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void initFailureAfterRacingShutdownHookDoesNotDoubleDeallocateOrCloseStore() throws Exception {
        Class.forName(AbstractOffHeapCache.class.getName());
        final Logger logger = mock(Logger.class);
        final Runtime runtime = mock(Runtime.class);
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        final IllegalStateException initFailure = new IllegalStateException("shutdown hook registration failed after firing");
        Mockito.doAnswer(call -> {
            call.<Thread> getArgument(0).run();
            throw initFailure;
        }).when(runtime).addShutdownHook(any(Thread.class));

        final AtomicInteger allocations = new AtomicInteger();
        final AtomicInteger releases = new AtomicInteger();
        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            final IllegalStateException thrown = assertThrows(IllegalStateException.class,
                    () -> new AbstractOffHeapCache<String, byte[]>(1, 1024, 0, 60_000, 0, 0f, null, null, store, false, null, null, logger) {
                        @Override
                        protected long allocate(final long bytes) {
                            allocations.incrementAndGet();
                            return 0;
                        }

                        @Override
                        protected void deallocate() {
                            releases.incrementAndGet();
                        }

                        @Override
                        protected void copyToMemory(final long pointer, final byte[] bytes, final int offset, final int length) {
                        }

                        @Override
                        protected void copyFromMemory(final long pointer, final byte[] bytes, final int offset, final int length) {
                        }
                    });
            assertSame(initFailure, thrown);
            assertEquals(1, allocations.get());
            assertEquals(1, releases.get());
            verify(store, Mockito.times(1)).close();
        }
    }

    @Test
    void backgroundVacatePassStillReclaimsEmptySegmentsWhenEvictionThrows() throws Exception {
        final Logger logger = mock(Logger.class);
        final OutOfMemoryError evictionOom = new OutOfMemoryError("cannot allocate eviction candidates");
        final AtomicBoolean failEviction = new AtomicBoolean();
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(2, AbstractOffHeapCache.SEGMENT_SIZE, 0, 60_000L, 0L, 0.5f, null, null, null, false, null,
                null) {
            @Override
            long memoryEntryCount() {
                if (failEviction.get()) {
                    throw evictionOom;
                }
                return super.memoryEntryCount();
            }
        };
        try {
            final Field loggerField = AbstractOffHeapCache.class.getDeclaredField("logger");
            loggerField.setAccessible(true);
            loggerField.set(cache, logger);

            assertTrue(cache.put("expired", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            assertTrue(cache.put("live", new byte[64]));
            setActivityTime(entriesOf(cache).get("expired").activityPrint, "createdTime", 0L);

            failEviction.set(true);
            final Method runBackgroundPass = AbstractOffHeapCache.class.getDeclaredMethod("runBackgroundPass", boolean.class);
            runBackgroundPass.setAccessible(true);
            runBackgroundPass.invoke(cache, true);

            // The expired 1 MB entry's segment must have been reclaimed despite eviction throwing OOM.
            assertEquals(Map.of(64, Map.of(1, 1)), cache.stats().occupiedSlots());
            assertEquals(1, cache.size());
            verify(logger).warn(contains("vacate pass failed"), eq(evictionOom));
        } finally {
            failEviction.set(false);
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void backgroundPassCatchesLockAcquisitionErrorAndSwallowsWarningReportFailure() throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        final AtomicBoolean failReadLock = new AtomicBoolean(true);
        final Error lockError = new Error("Maximum lock count exceeded");
        final ReentrantReadWriteLock failingLock = new ReentrantReadWriteLock() {
            private final ReadLock readLock = new ReadLock(this) {
                @Override
                public void lock() {
                    if (failReadLock.compareAndSet(true, false)) {
                        throw lockError;
                    }
                    super.lock();
                }
            };

            @Override
            public ReadLock readLock() {
                return readLock;
            }
        };
        try {
            final Field lockField = AbstractOffHeapCache.class.getDeclaredField("lifecycleLock");
            lockField.setAccessible(true);
            lockField.set(cache, failingLock);

            final Field warningsField = AbstractOffHeapCache.class.getDeclaredField("cleanupWarnings");
            final Field batchesField = AbstractOffHeapCache.class.getDeclaredField("pendingWarningBatches");
            warningsField.setAccessible(true);
            batchesField.setAccessible(true);
            ((ThreadLocal<Map<String, Object>>) warningsField.get(cache)).set(new LinkedHashMap<>() {
                @Override
                public Set<Map.Entry<String, Object>> entrySet() {
                    throw new OutOfMemoryError("cannot iterate warnings");
                }
            });
            ((AtomicInteger) batchesField.get(cache)).incrementAndGet();

            final Method runBackgroundPass = AbstractOffHeapCache.class.getDeclaredMethod("runBackgroundPass", boolean.class);
            runBackgroundPass.setAccessible(true);
            runBackgroundPass.invoke(cache, false);

            verify(logger).warn(contains("maintenance pass failed"), eq(lockError));
        } finally {
            failReadLock.set(false);
            cache.close();
        }
    }

    // clear

    /**
     * {@code clear()} removes every entry and then reclaims the now-empty segments; afterwards no
     * occupied slots may remain in the stats snapshot.
     */
    @Test
    void clearReleasesAllSegments() {
        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(16)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .build();
        try {
            for (int i = 0; i < 50; i++) {
                assertTrue(cache.put("k" + i, "v" + i));
            }
            assertTrue(totalOccupiedSlots(cache.stats()) > 0);

            cache.clear();

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(0, stats.size(), "cache should be empty after clear()");
            assertEquals(0, totalOccupiedSlots(stats), "all segments should be released after clear()");
        } finally {
            cache.close();
        }
    }

    @Test
    void clearReclaimsEmptySegmentsForDifferentSlotSizes() {
        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder().capacityInMB(1).maxBlockSizeInBytes(1024 * 1024).evictDelay(0).build();

        try {
            assertTrue(c.put("small", new byte[64]));
            c.clear();

            assertTrue(c.put("large", new byte[256 * 1024]));
        } finally {
            c.close();
        }
    }

    @Test
    void clearReclaimsEmptySegmentsEvenWhenRemoveAllEntriesThrowsMidWay() {
        final AtomicBoolean failKey = new AtomicBoolean(false);
        final Map<Object, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final Object key) {
                return backing.get(key);
            }

            @Override
            public boolean put(final Object key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final Object key) {
                if (failKey.get() && "boom".equals(key)) {
                    throw new AssertionError("boom on disk remove");
                }
                return backing.remove(key) != null;
            }
        };

        final OffHeapCache<Object, byte[]> cache = OffHeapCache.<Object, byte[]> builder()
                .capacityInMB(1)
                .maxBlockSizeInBytes(AbstractOffHeapCache.SEGMENT_SIZE)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, sz) -> "boom".equals(k) ? 2 : 1)
                .build();

        try {
            assertTrue(cache.put("mem", new byte[64]));
            assertTrue(cache.put("boom", new byte[64]));
            failKey.set(true);

            assertThrows(AssertionError.class, cache::clear);
            // Even though clear() aborted on the disk key, the emptied memory segment must have been reclaimed.
            assertTrue(cache.stats().occupiedSlots().isEmpty(), () -> "expected emptied segment to be reclaimed: " + cache.stats().occupiedSlots());
        } finally {
            failKey.set(false);
            cache.close();
        }
    }

    /** When {@code reclaimEmptySegments()} fails inside {@code clear()}, it must not be invoked a second time. */
    @Test
    void clearRunsReclaimEmptySegmentsOnlyOnceWhenReclamationFails() throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        final AtomicBoolean armed = new AtomicBoolean(true);
        try {
            assertTrue(cache.put("k", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            final AtomicInteger clearCalls = new AtomicInteger();
            final BitSet countingFailing = new BitSet(16) {
                @Override
                public void clear() {
                    if (armed.get()) {
                        clearCalls.incrementAndGet();
                        throw new OutOfMemoryError("simulated reclamation failure");
                    }
                    super.clear();
                }
            };
            final Field classesField = AbstractOffHeapCache.class.getDeclaredField("classesWithEmptySegments");
            classesField.setAccessible(true);
            classesField.set(cache, countingFailing);

            assertThrows(OutOfMemoryError.class, cache::clear);
            assertEquals(1, clearCalls.get(), "clear() must not invoke reclaimEmptySegments() a second time after it fails");
        } finally {
            armed.set(false);
            cache.close();
        }
    }

    // Failed native copies

    /**
     * Failed entry construction/copy — whether via a runtime exception or an undeclared checked
     * exception (including {@link InterruptedException}) — must release and reclaim all unpublished
     * slots without stranding the segment on the failed put's size class.
     */
    @ParameterizedTest(name = "blocks={0}, failure={1}")
    @CsvSource({ "1,runtime", "1,io", "2,io", "1,interrupted", "2,interrupted" })
    void initialCopyFailureDoesNotStrandSegment(final int blocks, final String failureKind) {
        final int valueSize = blocks * AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE;
        final boolean interrupted = "interrupted".equals(failureKind);
        final Exception failure = switch (failureKind) {
            case "runtime" -> new IllegalStateException("forced copy failure");
            case "io" -> new IOException("forced copy failure");
            case "interrupted" -> new InterruptedException("copy interrupted");
            default -> throw new IllegalArgumentException("Unknown failure kind: " + failureKind);
        };
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
        try {
            cache.beforeNextCopy.set(() -> {
                throw OffHeapTestSupport.<RuntimeException> sneakyThrow(failure);
            });

            assertSame(failure, assertThrows(failure.getClass(), () -> cache.put("large", new byte[valueSize])));
            assertEquals(interrupted, Thread.interrupted());
            assertEquals(0, cache.size());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "the failed put must release and reclaim its slots");

            assertTrue(cache.put("small", new byte[] { 1 }), "a different size class must reuse the segment immediately after the failed copy");
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("small"));
        } finally {
            Thread.interrupted();
            cache.close();
        }
    }

    /**
     * Returning a failed put's slots can fail in turn (here the reclamation that follows the
     * release). That failure must be attached to the copy failure as suppressed instead of
     * replacing it, as the promotion path already does.
     */
    @Test
    void cleanupFailureAfterAFailedCopyIsSuppressedOnTheCopyFailure() throws Exception {
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
        try {
            final FailingReclamationBitSet classes = installFailingReclamation(cache);
            final IllegalStateException copyFailure = new IllegalStateException("forced copy failure");
            cache.beforeNextCopy.set(() -> {
                classes.armed = true; // the next reclamation, after the slot's release, fails
                throw copyFailure;
            });

            final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> cache.put("k", new byte[] { 1 }));
            assertSame(copyFailure, thrown, "the cleanup failure must not replace the copy failure");
            assertEquals(1, thrown.getSuppressed().length);
            assertEquals("forced reclamation failure", thrown.getSuppressed()[0].getMessage());

            assertEquals(0, cache.size());
            assertEquals(0, totalOccupiedSlots(cache.stats()), "the slot must have been released before reclamation failed");
            cache.clear();
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }
}
