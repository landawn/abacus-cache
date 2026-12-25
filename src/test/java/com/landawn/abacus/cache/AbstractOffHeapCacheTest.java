/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestCaches.GuardedOffHeapCache;
import static com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.FailingReclamationBitSet;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertDoesNotScheduleVacation;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertReleasedConfiguration;
import static com.landawn.abacus.cache.OffHeapTestSupport.installFailingReclamation;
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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/** Constructor validation, shutdown registration, segment reclamation and native copy rollback. */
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
            final java.util.BitSet countingFailing = new java.util.BitSet(16) {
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

    // Allocation and reclamation

    /**
     * Exercises allocation across multiple slot-size classes, each with its own vacancy list
     * ({@code vacancyHeads}/{@code vacancyTails}, updated under the allocator lock), so writes
     * spanning several size classes must all succeed and round-trip.
     */
    @Test
    void allocationAcrossMultipleSizeClasses() {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(32)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .build();
        try {
            // A handful of distinct slot-size classes (each maps to its own vacancy list). The count
            // is kept well under the number of available 1MB segments so capacity is not exhausted.
            final int[] sizes = { 50, 200, 800, 2000, 5000, 8000 };

            for (int s = 0; s < sizes.length; s++) {
                for (int j = 0; j < 3; j++) {
                    assertTrue(cache.put("k" + s + "_" + j, new byte[sizes[s]]), "put should succeed for size " + sizes[s]);
                }
            }

            for (int s = 0; s < sizes.length; s++) {
                for (int j = 0; j < 3; j++) {
                    final byte[] value = cache.getOrNull("k" + s + "_" + j);
                    assertEquals(sizes[s], value.length, "value should round-trip with its original length");
                }
            }
        } finally {
            cache.close();
        }
    }

    /**
     * A segment emptied by an explicit {@code remove()} stays dedicated to its slot class until it
     * is reclaimed. When a differently sized put finds no free segment, the allocator must reclaim
     * that empty segment on demand rather than fail the put - which, without a disk store, would
     * also schedule a vacate pass that evicts unrelated live entries.
     */
    @Test
    void allocationReclaimsEmptySegmentOfAnotherClassOnDemand() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).evictDelay(0).build();
        try {
            assertTrue(cache.put("live", new byte[100])); // segment 0: 128-byte class
            assertTrue(cache.put("removed", new byte[100 * 8192])); // segment 1: 8192-byte class
            cache.remove("removed"); // segment 1 is now empty but still dedicated to the 8192-byte class

            assertDoesNotScheduleVacation(cache,
                    () -> assertTrue(cache.put("other-class", new byte[1000]), "the empty segment must be re-dedicated on demand"));
            assertArrayEquals(new byte[1000], cache.getOrNull("other-class"));
            assertArrayEquals(new byte[100], cache.getOrNull("live"), "no live entry may be evicted when an empty segment was available");
            assertEquals(0L, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    /**
     * The on-demand reclaim is driven by a count of empty-but-dedicated segments, which must stay
     * exact across allocation, release, reuse of an empty segment by its own class, and reclamation.
     */
    @Test
    void emptyDedicatedSegmentCountStaysExact() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).evictDelay(0).build();
        final Field countField = AbstractOffHeapCache.class.getDeclaredField("emptyDedicatedSegmentCount");
        countField.setAccessible(true);
        try {
            assertTrue(cache.put("a", new byte[100]));
            assertTrue(cache.put("b", new byte[1000]));
            assertEquals(0, countField.getInt(cache));

            cache.remove("a");
            assertEquals(1, countField.getInt(cache));

            assertTrue(cache.put("a2", new byte[100])); // same class reuses its own empty segment
            assertEquals(0, countField.getInt(cache));

            cache.remove("a2");
            cache.remove("b");
            assertEquals(2, countField.getInt(cache));

            cache.clear();
            assertEquals(0, countField.getInt(cache));
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    /**
     * A failed multi-class allocation followed by a successful disk fallback must not leave its
     * now-empty segment dedicated to the attempted class; the very next differently sized memory
     * put must be able to reuse it without waiting for an asynchronous vacate pass.
     */
    @Test
    void partialAllocationRollbackImmediatelyReclaimsEmptySegments() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(2)
                .maxBlockSizeInBytes(512 * 1024)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> "spill".equals(key) ? 0 : 1)
                .build();
        try {
            // Segment 0 is dedicated to the 128-byte class, so only segment 1 is free.
            assertTrue(cache.put("filler", new byte[100]));

            // One 512 KiB chunk dedicates the remaining free segment; the final one-byte chunk
            // needs the 64-byte class, which has no segment and no free segment left, so memory
            // placement rolls back and the value spills to disk. (The value could fit an empty
            // two-segment cache, so the memory attempt is genuinely made.)
            assertTrue(cache.put("spill", new byte[512 * 1024 + 1]));
            assertEquals(1L, cache.stats().sizeOnDisk());
            // Allocation also reclaims empty segments on demand, so pin the rollback's own
            // reclamation directly: the attempted class must not keep the emptied segment.
            assertFalse(cache.stats().occupiedSlots().containsKey(512 * 1024), "the rollback must return the emptied segment to the free pool");

            assertTrue(cache.put("small", new byte[] { 7 }), "the rollback must make the emptied segment immediately reusable");
            assertArrayEquals(new byte[] { 7 }, cache.getOrNull("small"));
            assertArrayEquals(new byte[100], cache.getOrNull("filler"));
        } finally {
            cache.close();
        }
    }

    /**
     * The chunk-count arithmetic must not overflow int for serialized sizes near
     * {@code Integer.MAX_VALUE} (legal in a sufficiently large cache): computing
     * {@code size + maxBlockSize - 1} in int arithmetic wraps negative, which made {@code put}
     * fail with {@code NegativeArraySizeException} instead of storing the value.
     */
    @Test
    void chunkCountDoesNotOverflowForHugeSizes() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        try {
            final Method chunkCountOf = AbstractOffHeapCache.class.getDeclaredMethod("chunkCountOf", int.class);
            chunkCountOf.setAccessible(true);
            assertEquals(1, chunkCountOf.invoke(cache, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE));
            assertEquals(2, chunkCountOf.invoke(cache, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE + 1));

            final int hugeSize = Integer.MAX_VALUE - 2;
            final int expectedChunks = (int) (((long) hugeSize + AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE - 1)
                    / AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE);

            assertEquals(expectedChunks, chunkCountOf.invoke(cache, hugeSize));

            // Slot rounding can cross the int boundary even though the payload size fits in an int.
            final Method occupiedMemoryOf = AbstractOffHeapCache.class.getDeclaredMethod("occupiedMemoryOf", int.class);
            occupiedMemoryOf.setAccessible(true);
            assertEquals(1L << 31, occupiedMemoryOf.invoke(null, hugeSize));
        } finally {
            cache.close();
        }
    }

    // Failed native copies

    /** Failed entry construction/copy must release and reclaim all unpublished slots. */
    @Test
    void initialCopyFailureDoesNotStrandSegment() {
        final FailingCopyOffHeapCache cache = new FailingCopyOffHeapCache();
        try {
            assertThrows(IllegalStateException.class, () -> cache.put("large", new byte[AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE]));
            assertEquals(0, cache.size());

            assertTrue(cache.put("small", new byte[] { 1 }), "a different size class must reuse the segment immediately after the failed copy");
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("small"));
        } finally {
            cache.close();
        }
    }

    /**
     * The native-copy hook can throw an undeclared checked exception. A catch limited to {@link RuntimeException} and
     * {@link Error} let it escape with the freshly allocated slots still taken, so the only segment
     * stayed dedicated to the failed put's class for the cache's lifetime.
     */
    @ParameterizedTest
    @CsvSource({ "1,false", "2,false", "1,true", "2,true" })
    void initialCopyFailureWithUndeclaredCheckedExceptionDoesNotStrandSegment(final int blocks, final boolean interrupted) {
        final int valueSize = blocks * AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE;
        final Exception failure = interrupted ? new InterruptedException("copy interrupted") : new IOException("forced copy failure");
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

    // Fixtures

    /** Heap-array fixture that can fail the first native-memory copy deterministically. */
    private static final class FailingCopyOffHeapCache extends AbstractOffHeapCache<String, byte[]> {
        private final byte[] memory = new byte[SEGMENT_SIZE];
        private final AtomicBoolean failCopies = new AtomicBoolean(true);

        FailingCopyOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, null, false, null, null,
                    LoggerFactory.getLogger(FailingCopyOffHeapCache.class));
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            // Heap-array fixture: nothing to release.
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            if (failCopies.getAndSet(false)) {
                throw new IllegalStateException("forced copy failure");
            }

            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }

    // Keep the fixture entry point used by OffHeapCacheRocksDbIT.
    static <K> void markSpilled(final AbstractOffHeapCache<K, ?> cache, final K key) {
        OffHeapTestSupport.markSpilled(cache, key);
    }
}
