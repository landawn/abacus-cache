/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.type.ByteBufferType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Objectory;
import com.landawn.abacus.util.function.TriFunction;

class AbstractOffHeapCacheTest {

    @Nested
    class ConstructionAndNativeAccess {

        /**
         * A {@code null} logger is rejected eagerly with {@link IllegalArgumentException} before any
         * native memory is allocated, while {@code null} serializer, deserializer, store, promotion
         * tester, and store selector remain accepted as "use the default / feature disabled".
         */
        @Test
        void constructorRejectsNullLoggerBeforeAllocationButAcceptsNullOptionalCallbacks() {
            final AtomicBoolean allocated = new AtomicBoolean();

            assertThrows(IllegalArgumentException.class, () -> new AbstractOffHeapCache<String, byte[]>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0,
                    60_000L, 60_000L, AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, null, false, null, null, null) {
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
                final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                        .capacityInMB(1)
                        .evictDelay(60_000)
                        .offHeapStore(store)
                        .build();
                assertTrue(cache.isClosed());
                assertReleasedConfiguration(cache);
                assertThrows(IllegalStateException.class, () -> cache.put("key", new byte[1]));
                cache.close();
                verify(store).close();
            }
        }

        @Test
        void nativeCopyHooksRejectNullArraysBeforeCopying() {
            for (final boolean useForeignMemory : new boolean[] { false, true }) {
                final AbstractOffHeapCache<String, byte[]> cache = useForeignMemory
                        ? ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(1).build()
                        : OffHeapCache.<String, byte[]> builder().capacityInMB(1).build();
                try {
                    final byte[] expected = { 21 };
                    cache.copyToMemory(cache.baseAddress, expected, 0, expected.length);

                    // Zero-length copies never access a native address even if either null guard regresses.
                    final IllegalArgumentException missingSource = assertThrows(IllegalArgumentException.class,
                            () -> cache.copyToMemory(cache.baseAddress, null, 0, 0));
                    assertTrue(missingSource.getMessage().contains("srcBytes"));
                    final IllegalArgumentException missingDestination = assertThrows(IllegalArgumentException.class,
                            () -> cache.copyFromMemory(cache.baseAddress, null, 0, 0));
                    assertTrue(missingDestination.getMessage().contains("bytes"));

                    cache.copyToMemory(cache.baseAddress, new byte[0], 0, 0);
                    cache.copyFromMemory(cache.baseAddress, new byte[0], 0, 0);
                    final byte[] actual = new byte[expected.length];
                    cache.copyFromMemory(cache.baseAddress, actual, 0, actual.length);
                    assertArrayEquals(expected, actual);
                } finally {
                    cache.close();
                }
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

    }

    @Nested
    class Allocation {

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
         * As above, for a checked exception that a native-copy hook throws undeclared (a subclass
         * written in Kotlin, or using sneaky throws). A catch limited to {@link RuntimeException} and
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
                    throw AbstractOffHeapCacheTest.<RuntimeException> sneakyThrow(failure);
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

        /** As above, when the put's slots are returned because its key's {@code hashCode} aborted the mapping. */
        @Test
        void cleanupFailureAfterAFailedMappingIsSuppressedOnTheKeyFailure() throws Exception {
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
            try {
                final FailingReclamationBitSet classes = installFailingReclamation(cache);
                cache.beforeNextCopy.set(() -> classes.armed = true);
                final ThrowingHashKey key = new ThrowingHashKey();
                final IllegalStateException hashFailure = new IllegalStateException("forced hashCode failure");
                // The put's entries.compute is the first operation to hash the key.
                key.throwOnNextHashCalls(1, hashFailure);

                final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 1 }));
                assertSame(hashFailure, thrown, "the cleanup failure must not replace the key failure");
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
         * An undeclared checked exception from a key's {@code hashCode} (as code written in Kotlin, or
         * using sneaky throws, can produce) aborts the put's {@code compute} before the new entry is
         * installed. The freshly allocated slots must still be released, exactly as they are for a
         * {@link RuntimeException} or {@link Error}.
         */
        @Test
        void putReleasesFreshSlotsWhenKeyHashCodeThrowsUndeclaredCheckedException() {
            final OffHeapCache<ThrowingHashKey, byte[]> cache = OffHeapCache.<ThrowingHashKey, byte[]> builder().capacityInMB(1).evictDelay(0).build();
            try {
                final ThrowingHashKey key = new ThrowingHashKey();
                // The put's entries.compute is the first operation to hash the key.
                key.throwOnNextHashCalls(1, new IOException("forced hashCode failure"));

                assertThrows(IOException.class, () -> cache.put(key, new byte[] { 1 }));
                assertEquals(0, key.remainingFailures());
                assertTrue(cache.stats().occupiedSlots().isEmpty(), "an aborted put must release its freshly allocated slots");
                assertEquals(0, cache.size());
                assertEquals(0L, cache.stats().putCount());
            } finally {
                cache.close();
            }
        }

        /**
         * {@code ConcurrentHashMap.compute} can fail after the put's remapping function installed the
         * new entry: treeifying an overlong bin (which calls the colliding keys' {@code compareTo}), or
         * resizing the table, runs after the node is linked. The put must propagate the failure without
         * releasing the slots of the now-mapped entry; otherwise the next allocation reuses them and
         * the mapping reads another value's bytes.
         */
        @Test
        void putKeepsSlotsOfAnEntryTheMapLinkedBeforeFailing() {
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
            try {
                CollidingComparableKey linked = null;
                int mapped = 0;

                // All keys share one bin and fail every comparison. List-bin operations never compare,
                // so puts succeed until the bin (and table) is large enough to be treeified.
                for (int id = 0; id < 64 && linked == null; id++) {
                    final CollidingComparableKey key = new CollidingComparableKey(id, 0);

                    try {
                        assertTrue(cache.put(key, new byte[] { (byte) id, 1, 2 }));
                        mapped++;
                    } catch (final IllegalStateException e) {
                        assertEquals("forced compareTo failure", e.getMessage());
                        linked = key;
                    }
                }

                assertNotNull(linked, "an overlong colliding bin must eventually be treeified");
                final byte[] expected = { (byte) linked.id, 1, 2 };
                assertArrayEquals(expected, cache.getOrNull(linked), "the map linked the entry before treeification failed");
                assertEquals(mapped + 1, cache.stats().putCount(), "a put whose value was stored is counted even though it threw");

                // The map skipped its own count update for the linked entry; the cache's count must not.
                assertEquals(mapped + 1, cache.size(), "the linked entry must be counted");
                assertEquals(mapped + 1, cache.stats().size());

                // Integer 7 hashes to a different bin, so this put does not touch the colliding bin.
                assertTrue(cache.put(7, new byte[] { 9, 9, 9 }));
                assertArrayEquals(expected, cache.getOrNull(linked), "a later same-class put must not reuse the linked entry's slot");
                assertEquals(mapped + 2, totalOccupiedSlots(cache.stats()));
                assertEquals(mapped + 2, cache.size());

                // Clearing removes every linked entry; the map's own count would now be one below zero.
                cache.clear();
                assertEquals(0, cache.size());
                assertTrue(cache.put("after-clear", new byte[] { 5 }));
                assertEquals(1, cache.size());
                assertEquals(1, cache.stats().size());
                assertEquals(1, totalOccupiedSlots(cache.stats()));
            } finally {
                cache.close();
            }
        }

        /**
         * The opposite failure: the map can run the put's remapping function and then fail to link the
         * new node (inserting into a tree bin calls the key's {@code compareTo}; allocating the node can
         * run out of memory). That entry is not mapped, so both its slots and the size counters its
         * installation added must be released.
         */
        @Test
        void putReleasesSlotsAndCountersOfAnEntryTheMapFailedToLink() {
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
            try {
                // Comparable colliding keys are treeified once the bin and the table are large enough.
                final int mapped = 16;

                for (int id = 0; id < mapped; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

                final CollidingComparableKey key = new CollidingComparableKey(mapped, Integer.MAX_VALUE);
                // A tree-bin lookup makes the same comparisons as the put's search before its remapping
                // function, so failing the next comparison fails the tree insertion that follows it.
                assertFalse(cache.containsKey(key));
                final int lookupComparisons = key.comparisons();
                assertTrue(lookupComparisons > 0, "the colliding keys must have been treeified");
                key.allowComparisons(lookupComparisons);

                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
                assertEquals("forced compareTo failure", failure.getMessage());
                key.allowComparisons(Integer.MAX_VALUE);

                assertFalse(cache.containsKey(key));
                final OffHeapCacheStats stats = cache.stats();
                assertEquals(mapped, totalOccupiedSlots(stats), "the unlinked entry's slot must be released");
                assertEquals(mapped * (long) AbstractOffHeapCache.MIN_BLOCK_SIZE, stats.occupiedMemory());
                assertEquals(mapped * 3L, stats.dataSize());
                assertEquals(mapped, stats.size());
                assertEquals(mapped, cache.size());
            } finally {
                cache.close();
            }
        }

        /**
         * Disk-path twin of {@link #putKeepsSlotsOfAnEntryTheMapLinkedBeforeFailing}: the entry is
         * linked before treeification fails, so its store bytes must stay and the put must be counted
         * (putCount, putCountToDisk) although it throws.
         */
        @Test
        void diskPutCountsAndKeepsAnEntryTheMapLinkedBeforeFailing() {
            final Map<Object, byte[]> backing = new IdentityHashMap<>();
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
            try {
                CollidingComparableKey linked = null;
                int mapped = 0;

                for (int id = 0; id < 64 && linked == null; id++) {
                    final CollidingComparableKey key = new CollidingComparableKey(id, 0);

                    try {
                        assertTrue(cache.put(key, new byte[] { (byte) id, 1, 2 }));
                        mapped++;
                    } catch (final IllegalStateException e) {
                        assertEquals("forced compareTo failure", e.getMessage());
                        linked = key;
                    }
                }

                assertNotNull(linked, "an overlong colliding bin must eventually be treeified");
                assertArrayEquals(new byte[] { (byte) linked.id, 1, 2 }, cache.getOrNull(linked));
                assertTrue(backing.containsKey(linked), "a linked entry's store bytes must not be removed");
                assertEquals(mapped + 1, backing.size());

                final OffHeapCacheStats stats = cache.stats();
                assertEquals(mapped + 1, stats.size());
                assertEquals(mapped + 1, stats.sizeOnDisk());
                assertEquals(mapped + 1, stats.putCount());
                assertEquals(mapped + 1, stats.putCountToDisk());
            } finally {
                cache.close();
            }
        }

        /**
         * The disk-path twin: the store write succeeded inside the compute, then the map failed to
         * link the entry. Its disk counters and its store bytes must both be released; otherwise the
         * bytes are unreachable through the cache (clear() and close() iterate mappings only).
         */
        @Test
        void diskPutReleasesStoreBytesAndCountersOfAnEntryTheMapFailedToLink() {
            final Map<Object, byte[]> backing = new IdentityHashMap<>();
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
            try {
                final int mapped = 16;

                for (int id = 0; id < mapped; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

                final CollidingComparableKey key = new CollidingComparableKey(mapped, Integer.MAX_VALUE);
                assertFalse(cache.containsKey(key));
                final int lookupComparisons = key.comparisons();
                assertTrue(lookupComparisons > 0, "the colliding keys must have been treeified");
                // Fail only the tree insertion's first comparison, so the cleanup's own lookup succeeds.
                key.failOnlyComparison(lookupComparisons + 1);

                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
                assertEquals("forced compareTo failure", failure.getMessage());
                assertEquals(0, failure.getSuppressed().length);

                assertFalse(cache.containsKey(key));
                assertFalse(backing.containsKey(key), "the unlinked entry's store bytes must be removed");
                assertEquals(mapped, backing.size());
                final OffHeapCacheStats stats = cache.stats();
                assertEquals(mapped, stats.sizeOnDisk());
                assertEquals(mapped * 3L, stats.dataSizeOnDisk());
                assertEquals(mapped * 3L, stats.dataSize());
                assertEquals(mapped, stats.size());
                assertEquals(mapped, cache.size());

                key.allowComparisons(Integer.MAX_VALUE);
                assertTrue(cache.put(key, new byte[] { 7 }));
                assertArrayEquals(new byte[] { 7 }, cache.getOrNull(key));
                cache.clear();
                assertTrue(backing.isEmpty());
                assertEquals(0, cache.size());
                assertEquals(0, cache.stats().sizeOnDisk());
            } finally {
                cache.close();
            }
        }

        /**
         * If the cleanup's own per-key lookup fails as well, the original failure is propagated with the
         * cleanup failure suppressed. The disk counters are still released (that needs no key access);
         * the orphaned bytes stay in the store, unreachable through the cache, until clear() retries them.
         */
        @Test
        void diskPutKeepsTheOriginalFailureWhenTheStoreCleanupCannotRun() {
            final Map<Object, byte[]> backing = new IdentityHashMap<>();
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
            try {
                final int mapped = 16;

                for (int id = 0; id < mapped; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

                final CollidingComparableKey key = new CollidingComparableKey(mapped, Integer.MAX_VALUE);
                assertFalse(cache.containsKey(key));
                key.allowComparisons(key.comparisons()); // every comparison after the put's lookup fails

                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
                assertEquals("forced compareTo failure", failure.getMessage());
                assertEquals(1, failure.getSuppressed().length);
                assertEquals("forced compareTo failure", failure.getSuppressed()[0].getMessage());
                key.allowComparisons(Integer.MAX_VALUE);

                assertFalse(cache.containsKey(key));
                assertTrue(backing.containsKey(key), "the cleanup could not run under the key's lookup");
                final OffHeapCacheStats stats = cache.stats();
                assertEquals(mapped, stats.sizeOnDisk());
                assertEquals(mapped * 3L, stats.dataSizeOnDisk());
                assertEquals(mapped, cache.size());

                // The key was recorded; clear() retries the guarded removal, which now succeeds.
                cache.clear();
                assertTrue(backing.isEmpty(), "clear() must also remove the orphaned bytes");
            } finally {
                cache.close();
            }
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
                for (int id = 0; id < 16; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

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
                failOrphanRemovals.set(false);
                cache.close();
            }

            assertTrue(backing.isEmpty());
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

        /**
         * A key method written in Kotlin (or using sneaky throws) can throw a checked exception
         * undeclared. If it does so during the cleanup's own lookup, the put must still propagate its
         * original failure with the checked one suppressed, and the key must still be recorded.
         */
        @Test
        void diskPutKeepsTheOriginalFailureWhenTheCleanupThrowsAnUndeclaredCheckedException() {
            final Map<Object, byte[]> backing = new IdentityHashMap<>();
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
            try {
                for (int id = 0; id < 16; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

                final CollidingComparableKey key = new CollidingComparableKey(16, Integer.MAX_VALUE);
                assertFalse(cache.containsKey(key));
                final int lookupComparisons = key.comparisons();
                key.allowComparisons(lookupComparisons); // the tree insertion fails with an unchecked exception...
                key.throwCheckedFrom(lookupComparisons + 2); // ...and the cleanup's lookup with a checked one

                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
                assertEquals("forced compareTo failure", failure.getMessage());
                assertEquals(1, failure.getSuppressed().length);
                assertTrue(failure.getSuppressed()[0] instanceof IOException, String.valueOf(failure.getSuppressed()[0]));
                assertTrue(backing.containsKey(key));

                key.allowComparisons(Integer.MAX_VALUE);
                cache.clear();
                assertTrue(backing.isEmpty(), "the key must have been recorded for clear() to retry");
            } finally {
                cache.close();
            }
        }

        /**
         * A store whose remove throws during the cleanup: the failure is suppressed on the put's own
         * failure and the key is recorded, so the next clear() retries the removal instead of the bytes
         * leaking for good.
         */
        @Test
        void storeRemovalFailureDuringCleanupIsRetriedByTheNextClear() {
            final Map<Object, byte[]> backing = new IdentityHashMap<>();
            final AtomicInteger failingRemoves = new AtomicInteger();
            final OffHeapStore<Object> identityStore = newIdentityStore(backing);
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
                    if (failingRemoves.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                        throw new IllegalStateException("store remove failed");
                    }

                    return identityStore.remove(key);
                }
            };
            final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), store);
            try {
                for (int id = 0; id < 16; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

                final CollidingComparableKey key = new CollidingComparableKey(16, Integer.MAX_VALUE);
                assertFalse(cache.containsKey(key));
                key.failOnlyComparison(key.comparisons() + 1); // only the tree insertion fails; the cleanup's lookup succeeds
                failingRemoves.set(1);

                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
                assertEquals("forced compareTo failure", failure.getMessage());
                assertEquals(1, failure.getSuppressed().length);
                assertEquals("store remove failed", failure.getSuppressed()[0].getMessage());
                assertTrue(backing.containsKey(key));

                cache.clear();
                assertTrue(backing.isEmpty(), "clear() must retry the failed removal");
            } finally {
                cache.close();
            }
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
                for (int id = 0; id < 16; id++) {
                    assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
                }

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
        void statisticsSaturateTheCombinedReadCountWithoutOverflow() throws Exception {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).build();
            try {
                for (final String counterName : new String[] { "hitCount", "missCount" }) {
                    final Field counter = AbstractOffHeapCache.class.getDeclaredField(counterName);
                    counter.setAccessible(true);
                    ((LongAdder) counter.get(cache)).add(Long.MAX_VALUE);
                }
                final OffHeapCacheStats stats = cache.stats();
                assertEquals(Long.MAX_VALUE, stats.getCount());
                assertEquals(Long.MAX_VALUE, stats.hitCount());
                assertEquals(Long.MAX_VALUE, stats.missCount());
                assertEquals(0.5, stats.hitRate());
                assertEquals(0.5, stats.missRate());
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(strings = { "hitCount", "missCount" })
        void statisticsRejectAnOverflowedIndividualReadCounter(final String name) throws Exception {
            final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
            try {
                final Field field = AbstractOffHeapCache.class.getDeclaredField(name);
                field.setAccessible(true);
                ((LongAdder) field.get(cache)).add(Long.MIN_VALUE);
                assertThrows(IllegalArgumentException.class, cache::stats);
            } finally {
                cache.close();
            }
        }

        @Test
        void combinedDataSizeSaturatesWhenTheDiskAndMemorySamplesWouldOverflow() throws Exception {
            final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
            try {
                assertTrue(cache.put("memory", new byte[8]));
                final Field field = AbstractOffHeapCache.class.getDeclaredField("dataSizeOnDisk");
                field.setAccessible(true);
                ((AtomicLong) field.get(cache)).set(Long.MAX_VALUE - 1);
                assertEquals(Long.MAX_VALUE, cache.stats().dataSize());
                assertEquals(Long.MAX_VALUE - 1, cache.stats().dataSizeOnDisk());
            } finally {
                cache.close();
            }
        }

        /**
         * The {@code stats()} occupied-slot reporting reads each segment's occupied-slot count under
         * the allocator lock. This verifies the reported per-segment occupied-slot total matches the
         * number of in-memory entries.
         */
        @Test
        void statsOccupiedSlotsReflectInMemoryEntries() {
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

                final OffHeapCacheStats stats = cache.stats();
                assertEquals(50, stats.size(), "in-memory entry count");
                assertEquals(50, totalOccupiedSlots(stats), "sum of per-segment occupied slots should equal the entry count");
            } finally {
                cache.close();
            }
        }

    }

    public static final class ExtendedTimestamp extends Timestamp {
        private static final long serialVersionUID = 1L;

        public ExtendedTimestamp() {
            super(0);
        }
    }

    @Nested
    class Serialization {

        @ParameterizedTest
        @EnumSource(OffHeapBackend.class)
        void impossibleFixedWidthArraySkipsTheSerializationBuffer(final OffHeapBackend backend) {
            final int capacity = 2 * AbstractOffHeapCache.SEGMENT_SIZE;
            final AbstractOffHeapCache<String, Object> cache = backend.create(2, 0);
            try {
                final double[] first = { 1.25 };
                assertTrue(cache.put("key", first));
                try (MockedStatic<Objectory> buffers = Mockito.mockStatic(Objectory.class, Mockito.CALLS_REAL_METHODS)) {
                    // The elements alone fill the region. Kryo also needs to store the length.
                    assertFalse(cache.put("key", new double[capacity / Double.BYTES]));
                    // The two spare bytes are insufficient for the three-byte length prefix.
                    assertFalse(cache.put("key", new short[capacity / Short.BYTES - 1]));
                    buffers.verify(Objectory::createByteArrayOutputStream, Mockito.never());
                }
                assertArrayEquals(first, (double[]) cache.getOrNull("key"));
                cache.clear();

                // A typed boolean array of this length fills the region exactly.
                final boolean[] exact = new boolean[capacity - 3];
                assertTrue(cache.put("exact", exact));
                assertArrayEquals(exact, (boolean[]) cache.getOrNull("exact"));
                cache.clear();

                // Kryo writes variable-length integers. This array fits despite its raw size.
                final int[] compressible = new int[capacity / Integer.BYTES];
                assertTrue(cache.put("ints", compressible));
                assertArrayEquals(compressible, (int[]) cache.getOrNull("ints"));
            } finally {
                cache.close();
            }
        }

        @Test
        void oversizedKryoArrayStillReachesTheSelectorAndDiskStore() {
            final double[] values = new double[AbstractOffHeapCache.SEGMENT_SIZE / Double.BYTES];
            final AtomicInteger reportedSize = new AtomicInteger();
            final OffHeapCache<String, double[]> selected = OffHeapCache.<String, double[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .storeSelector((key, value, size) -> {
                        reportedSize.set(size);
                        return 1;
                    })
                    .build();
            try {
                assertFalse(selected.put("key", values));
                assertTrue(reportedSize.get() > AbstractOffHeapCache.SEGMENT_SIZE);
            } finally {
                selected.close();
            }

            final Map<String, byte[]> disk = new ConcurrentHashMap<>();
            final OffHeapCache<String, double[]> spilling = OffHeapCache.<String, double[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(disk))
                    .build();
            try {
                assertTrue(spilling.put("key", values));
                assertEquals(reportedSize.get(), disk.get("key").length);
                assertArrayEquals(values, spilling.getOrNull("key"));
            } finally {
                spilling.close();
            }
        }

        @Test
        void customKryoArraySerializerCanFitAnOtherwiseOversizedValue() {
            final var parser = ParserFactory.createKryoParser();
            parser.register(double[].class, new Serializer<double[]>() {
                @Override
                public void write(final Kryo kryo, final Output output, final double[] value) {
                    output.writeInt(value.length);
                }

                @Override
                public double[] read(final Kryo kryo, final Input input, final Class<? extends double[]> type) {
                    return new double[input.readInt()];
                }
            });
            try (MockedStatic<CacheKryo> codecs = Mockito.mockStatic(CacheKryo.class, Mockito.CALLS_REAL_METHODS)) {
                codecs.when(CacheKryo::sharedParser).thenReturn(parser);
                final AbstractOffHeapCache<String, double[]> cache = OffHeapBackend.UNSAFE.create(1, 0);
                try {
                    final double[] zeros = new double[AbstractOffHeapCache.SEGMENT_SIZE / Double.BYTES];
                    assertTrue(cache.put("zeros", zeros));
                    assertArrayEquals(zeros, cache.getOrNull("zeros"));
                } finally {
                    cache.close();
                }
            }
        }

        @ParameterizedTest
        @EnumSource(OffHeapBackend.class)
        void kryoDateSubclassesUseTheRecordedTypeAndDefaultDatePrecision(final OffHeapBackend backend) {
            final java.util.Date date = new java.util.Date(12345L) {
            };
            final ExtendedTimestamp timestamp = new ExtendedTimestamp();
            timestamp.setNanos(123_456_789);
            final Timestamp millis = new Timestamp(timestamp.getTime());
            final AbstractOffHeapCache<String, Object> cache = backend.create(2, 0);
            try {
                assertTrue(cache.put("date", date));
                assertTrue(cache.put("timestamp", timestamp));
                assertTrue(cache.put("array", new ExtendedTimestamp[] { timestamp, null }));
                final Object restoredDate = cache.getOrNull("date");
                final Object restoredTimestamp = cache.getOrNull("timestamp");
                assertEquals(java.util.Date.class, restoredDate.getClass());
                assertEquals(date, restoredDate);
                assertEquals(Timestamp.class, restoredTimestamp.getClass());
                assertEquals(millis, restoredTimestamp);
                // Kryo can reconstruct the subclass array, but the exact Timestamp
                // registration does not apply to elements of the subclass.
                assertArrayEquals(new Timestamp[] { millis, null }, (ExtendedTimestamp[]) cache.getOrNull("array"));
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @EnumSource(OffHeapBackend.class)
        void defaultCodecPreservesTimestampPrecisionAndUuidAcrossTiers(final OffHeapBackend backend) {
            for (final boolean disk : new boolean[] { false, true }) {
                final AbstractOffHeapCache<String, Object> cache = disk
                        ? backend.createDiskCache(newInMemoryStore(new ConcurrentHashMap<>()), new AtomicBoolean())
                        : backend.create(2, 0);
                try {
                    final Timestamp beforeEpoch = Timestamp.from(Instant.ofEpochSecond(-12, 123_456_789));
                    final Timestamp[] timestamps = { beforeEpoch, null, new Timestamp(Long.MIN_VALUE), Timestamp.from(Instant.ofEpochSecond(0, 1)) };
                    final UUID id = new UUID(Long.MIN_VALUE, Long.MAX_VALUE);

                    assertTrue(cache.put("timestamp", beforeEpoch));
                    assertTrue(cache.put("timestamps", timestamps));
                    assertTrue(cache.put("id", id));
                    assertEquals(disk ? 3 : 0, cache.stats().sizeOnDisk());
                    assertEquals(beforeEpoch, cache.getOrNull("timestamp"));
                    assertArrayEquals(timestamps, (Timestamp[]) cache.getOrNull("timestamps"));
                    assertEquals(id, cache.getOrNull("id"));
                    assertEquals(disk ? 3 : 0, cache.stats().hitCountFromDisk());
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        void byteBufferEncodingPreservesWrittenBytes() {
            final ByteBufferType bbType = (ByteBufferType) ((Type<?>) com.landawn.abacus.type.TypeFactory.getType(ByteBufferType.BYTE_BUFFER));
            ByteBuffer bb = ByteBuffer.allocate(1024);
            bb.put("abc".getBytes(StandardCharsets.UTF_8));
            bb.put("123".getBytes(StandardCharsets.UTF_8));
            byte[] bytes = ByteBufferType.byteArrayOf(bb);

            assertEquals("abc123", new String(bytes, StandardCharsets.UTF_8));

            bb = ByteBuffer.wrap("abc123".getBytes(StandardCharsets.UTF_8), 6, 0);
            bytes = ByteBufferType.byteArrayOf(bb);

            assertEquals("abc123", new String(bytes, StandardCharsets.UTF_8));

            bb = ByteBuffer.wrap(N.EMPTY_BYTE_ARRAY);
            assertEquals("", bbType.stringOf(bb));

            bb = ByteBuffer.wrap(N.EMPTY_BYTE_ARRAY, 0, 0);
            assertEquals("", bbType.stringOf(bb));
        }

        /**
         * {@code ByteBufferType.byteArrayOf} temporarily moves its argument's position to zero, which
         * invalidates the argument's mark. A cache put is a read-only operation from the caller's point
         * of view, so the cache now extracts bytes from a duplicate and preserves position, limit, and
         * mark on the supplied buffer.
         */
        @Test
        void byteBufferPutPreservesCallerStateAndMark() {
            final byte[] data = "marked-byte-buffer".getBytes();
            final ByteBuffer input = ByteBuffer.allocate(data.length);
            input.put(data);
            input.position(3);
            input.mark();
            input.position(data.length);

            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder().capacityInMB(1).evictDelay(0).build();
            try {
                assertTrue(cache.put("k", input));
                assertEquals(data.length, input.position(), "put must preserve the caller's position");
                assertEquals(data.length, input.limit(), "put must preserve the caller's limit");

                input.reset(); // Before the fix this threw InvalidMarkException.
                assertEquals(3, input.position(), "put must preserve the caller's mark");
                assertArrayEquals(data, ByteBufferType.byteArrayOf(cache.getOrNull("k")));
            } finally {
                cache.close();
            }
        }

        /** Large ByteBuffer value (> maxBlockSize): split across slots and reassembled on read. */
        @Test
        void byteBufferValueMultiSlotRoundtrip() {
            final byte[] data = new byte[20_000];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i * 31 + 7);
            }
            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder()
                    .capacityInMB(16)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .build();
            try {
                assertTrue(cache.put("big", bufferOf(data)));

                final ByteBuffer out = cache.getOrNull("big");
                assertNotNull(out);
                assertArrayEquals(data, ByteBufferType.byteArrayOf(out));
            } finally {
                cache.close();
            }
        }

        /** Small ByteBuffer value: stored in a single slot and read back from memory. */
        @Test
        void byteBufferValueSingleSlotRoundtrip() {
            final byte[] data = "hello-single-slot-byte-buffer".getBytes();
            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder()
                    .capacityInMB(8)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .build();
            try {
                assertTrue(cache.put("k", bufferOf(data)));

                final ByteBuffer out = cache.getOrNull("k");
                assertNotNull(out);
                assertArrayEquals(data, ByteBufferType.byteArrayOf(out));
            } finally {
                cache.close();
            }
        }

        /** Every buffer type reconstructs as a writable heap buffer, including direct implementation classes. */
        @Test
        void deserializerByteBuffer() {
            final byte[] raw = "byte-buffer-payload".getBytes();
            for (final Class<?> bufferType : new Class<?>[] { ByteBuffer.class, MappedByteBuffer.class, ByteBuffer.allocateDirect(1).getClass(),
                    ByteBuffer.allocateDirect(1).asReadOnlyBuffer().getClass() }) {
                final Object result = AbstractOffHeapCache.DESERIALIZER.apply(raw, N.typeOf(bufferType));
                assertTrue(result instanceof ByteBuffer, "ByteBuffer type must deserialize to a ByteBuffer");
                assertHeapBufferContent(raw, (ByteBuffer) result);
            }
        }

        /** {@code DESERIALIZER} returns the supplied array unchanged for a primitive {@code byte[]} type. */
        @Test
        void deserializerPrimitiveByteArray() {
            final byte[] raw = { 1, 2, 3, 4, 5 };
            final Type<?> type = N.typeOf(byte[].class);

            final Object result = AbstractOffHeapCache.DESERIALIZER.apply(raw, type);

            assertSame(raw, result, "primitive byte[] must be returned as-is without copying");
        }

        @Test
        void directByteBufferMemoryReadsReturnHeapBuffers() {
            assertDirectByteBufferRoundTrip(false, false);
        }

        @Test
        void heapByteBufferStillReconstructsOnHeapForBothBackends() {
            for (final boolean useForeignMemory : new boolean[] { false, true }) {
                final AbstractOffHeapCache<String, ByteBuffer> cache = useForeignMemory
                        ? ForeignMemoryOffHeapCache.<String, ByteBuffer> builder().capacityInMB(1).build()
                        : OffHeapCache.<String, ByteBuffer> builder().capacityInMB(1).build();
                try {
                    final byte[] expected = { 4, 5, 6 };
                    assertTrue(cache.put("heap", bufferOf(expected)));
                    final ByteBuffer result = cache.getOrNull("heap");
                    assertHeapBufferContent(expected, result);
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        void mappedByteBufferMemoryReadsReturnHeapBuffers(@TempDir final Path directory) throws Exception {
            assertMappedByteBufferRoundTrip(directory, false);
        }

        /**
         * A zero-length {@code byte[]} value is a legal cache value that exercises the size-0 path of
         * the slot math ({@code slotSizeOfSingle} maps a 0-byte chunk to one {@code MIN_BLOCK_SIZE}
         * slot): the entry must occupy a slot, read back as a non-null empty array (a hit, never
         * mistaken for a miss), and release its slot on removal.
         */
        @Test
        void zeroLengthByteArrayRoundTripInMemory() {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
            try {
                assertTrue(cache.put("empty", new byte[0]));

                assertTrue(cache.containsKey("empty"));
                final byte[] out = cache.getOrNull("empty");
                assertNotNull(out, "a zero-length value must read back as a hit, not a miss");
                assertEquals(0, out.length);

                final OffHeapCacheStats stats = cache.stats();
                assertEquals(1, stats.size());
                assertEquals(1, totalOccupiedSlots(stats), "a zero-length value still occupies one minimum-size slot");
                assertEquals(0L, stats.dataSize(), "a zero-length value contributes no payload bytes");
                assertEquals(1L, stats.hitCount());

                cache.remove("empty");
                assertEquals(0, totalOccupiedSlots(cache.stats()), "removing the zero-length entry must release its slot");
            } finally {
                cache.close();
            }
        }

        @Test
        void rejectedDirectBufferIsRoutedWithoutReadingItsPayload() {
            final int size = AbstractOffHeapCache.SEGMENT_SIZE + 1;
            final ByteBuffer buffer;
            try (Arena arena = Arena.ofConfined()) {
                buffer = arena.allocate(size).asByteBuffer().position(size);
            }

            // The position remains readable after close, but a premature bulk copy would throw.
            final AtomicInteger routedSize = new AtomicInteger();
            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder().capacityInMB(1).storeSelector((key, value, length) -> {
                routedSize.set(length);
                return 1;
            }).build();
            try {
                assertFalse(cache.put("oversized", buffer));
                assertEquals(size, routedSize.get());
                assertEquals(0, cache.size());
            } finally {
                cache.close();
            }
        }

        /**
         * A {@link ByteBuffer} at position 0 stores zero payload bytes (the cache stores {@code [0,
         * position)}): it must round-trip as a non-null, zero-capacity buffer rather than a miss.
         */
        @Test
        void zeroPositionByteBufferRoundTrip() {
            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder().capacityInMB(1).evictDelay(0).build();
            try {
                // Direct and read-only buffers have no accessible array and use the staging path.
                for (final ByteBuffer input : List.of(ByteBuffer.allocate(16), ByteBuffer.allocateDirect(16), ByteBuffer.allocate(16).asReadOnlyBuffer())) {
                    assertTrue(cache.put("empty", input));
                    assertEquals(0, input.position());

                    final ByteBuffer out = cache.getOrNull("empty");
                    assertNotNull(out, "a zero-byte ByteBuffer value must read back as a hit, not a miss");
                    assertEquals(0, out.capacity());
                    assertEquals(0, ByteBufferType.byteArrayOf(out).length);
                }
            } finally {
                cache.close();
            }
        }

    }

    @Nested
    class DiskStorage {

        /** Disk-routed ByteBuffer value: read back from the store and deserialized. */
        @Test
        void byteBufferValueDiskStoreRoundtrip() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final byte[] data = "disk-resident-byte-buffer-payload".getBytes();
            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder()
                    .capacityInMB(8)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2) // disk only
                    .build();
            try {
                assertTrue(cache.put("k", bufferOf(data)));
                assertEquals(1L, cache.stats().sizeOnDisk());

                final ByteBuffer out = cache.getOrNull("k");
                assertNotNull(out);
                assertArrayEquals(data, ByteBufferType.byteArrayOf(out));

                assertTrue(cache.put("empty", ByteBuffer.allocateDirect(16)));
                assertEquals(0, backing.get("empty").length);
                assertEquals(0, cache.getOrNull("empty").capacity());
            } finally {
                cache.close();
            }
        }

        /**
         * A disk-routed ByteBuffer hands the store its extracted bytes without a second copy; that
         * array must still be private: exactly sized, and independent of the caller's buffer.
         */
        @Test
        void byteBufferDiskPutStoresPrivateExactlySizedBytes() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final byte[] data = { 1, 2, 3, 4, 5 };
            final OffHeapCache<String, ByteBuffer> cache = OffHeapCache.<String, ByteBuffer> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2) // disk only
                    .build();
            try {
                final ByteBuffer input = ByteBuffer.allocate(16);
                input.put(data);
                assertTrue(cache.put("k", input));
                assertEquals(data.length, input.position(), "put must leave the caller's buffer untouched");

                final byte[] stored = backing.get("k");
                assertArrayEquals(data, stored, "the store must receive exactly the bytes up to the buffer's position");
                assertFalse(stored == input.array(), "the store must never receive the caller's backing array");

                Arrays.fill(input.array(), (byte) 0);
                assertArrayEquals(data, backing.get("k"), "changing the caller's buffer after put must not alter the stored bytes");
                assertArrayEquals(data, ByteBufferType.byteArrayOf(cache.getOrNull("k")));
            } finally {
                cache.close();
            }
        }

        /**
         * A same-key disk replacement spans both the store and the entry map. The whole transition
         * runs inside the map's per-key atomic compute, so a second put cannot overwrite the bytes
         * while the first put is paused retiring its prior entry - the final mapping and the store
         * bytes always belong to the same put.
         */
        @Test
        void concurrentSameKeyDiskPutsAreAtomicAcrossStoreAndPool() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final AtomicBoolean routeToDisk = new AtomicBoolean(false);
            final AtomicInteger diskWriteCount = new AtomicInteger();
            final CountDownLatch firstDiskWrite = new CountDownLatch(1);
            final CountDownLatch secondDiskWrite = new CountDownLatch(1);
            final CountDownLatch priorWrapperLocked = new CountDownLatch(1);
            final CountDownLatch releasePriorWrapper = new CountDownLatch(1);
            final CountDownLatch secondPutStarted = new CountDownLatch(1);
            final ExecutorService executor = Executors.newFixedThreadPool(2);

            final OffHeapStore<String> store = new OffHeapStore<>() {
                @Override
                public boolean put(final String key, final byte[] value) {
                    backing.put(key, value);
                    if (diskWriteCount.incrementAndGet() == 1) {
                        firstDiskWrite.countDown();
                    } else {
                        secondDiskWrite.countDown();
                    }
                    return true;
                }

                @Override
                public byte[] get(final String key) {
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
                        .storeSelector((k, v, size) -> routeToDisk.get() ? 2 : 1)
                        .build();

                try {
                    assertTrue(cache.put("k", new byte[] { 0 }));
                    final AbstractOffHeapCache.Entry<byte[]> priorWrapper = entriesOf(cache).get("k");

                    final Thread monitorHolder = new Thread(() -> {
                        synchronized (priorWrapper) {
                            priorWrapperLocked.countDown();
                            try {
                                assertTrue(releasePriorWrapper.await(10, TimeUnit.SECONDS));
                            } catch (final InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }, "offheap-test-prior-wrapper-holder");
                    monitorHolder.start();
                    assertTrue(priorWrapperLocked.await(5, TimeUnit.SECONDS));
                    routeToDisk.set(true);

                    final byte[] first = { 1, 1, 1 };
                    final byte[] second = { 2, 2, 2, 2 };
                    final Future<Boolean> firstResult = executor.submit(() -> cache.put("k", first));
                    assertTrue(firstDiskWrite.await(5, TimeUnit.SECONDS));
                    final Future<Boolean> secondResult = executor.submit(() -> {
                        secondPutStarted.countDown();
                        return cache.put("k", second);
                    });
                    assertTrue(secondPutStarted.await(5, TimeUnit.SECONDS));

                    final boolean secondWriteOverlappedFirst;
                    try {
                        secondWriteOverlappedFirst = secondDiskWrite.await(750, TimeUnit.MILLISECONDS);
                    } finally {
                        releasePriorWrapper.countDown();
                    }

                    assertTrue(firstResult.get(5, TimeUnit.SECONDS));
                    assertTrue(secondResult.get(5, TimeUnit.SECONDS));
                    monitorHolder.join(5_000L);
                    assertFalse(secondWriteOverlappedFirst, "same-key disk puts must not interleave their store/pool transitions");
                    assertArrayEquals(second, cache.getOrNull("k"));
                } finally {
                    cache.close();
                }
            } finally {
                releasePriorWrapper.countDown();
                executor.shutdownNow();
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

        /**
         * A failure raised before the per-key atomic replacement begins (here: an exceptional
         * {@code hashCode} thrown by the map lookup itself) must fail the put BEFORE the key-only
         * backing store is mutated; the prior memory entry must survive and the store must remain
         * untouched.
         */
        @Test
        void diskOwnershipFailurePrecedesBackingStoreMutation() {
            final ExceptionalHashKey key = new ExceptionalHashKey();
            final AtomicBoolean storePutCalled = new AtomicBoolean();
            final OffHeapStore<ExceptionalHashKey> store = new OffHeapStore<>() {
                @Override
                public byte[] get(final ExceptionalHashKey ignored) {
                    return null;
                }

                @Override
                public boolean put(final ExceptionalHashKey ignored, final byte[] value) {
                    storePutCalled.set(true);
                    return true;
                }

                @Override
                public boolean remove(final ExceptionalHashKey ignored) {
                    return false;
                }
            };

            final OffHeapCache<ExceptionalHashKey, byte[]> cache = OffHeapCache.<ExceptionalHashKey, byte[]> builder()
                    .capacityInMB(1)
                    .offHeapStore(store)
                    .storeSelector((ignored, value, size) -> value.length == 1 ? 1 : 2)
                    .build();
            try {
                final byte[] prior = { 1 };
                assertTrue(cache.put(key, prior));

                // The disk-routed replacement's first (and only) hashCode call is the entry map's
                // atomic compute; a throwing hashCode fails the put before its lambda - and therefore
                // before any store mutation - runs.
                key.throwOnHashCall(1);
                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 2, 3 }));

                assertTrue(failure.getMessage().contains("forced hash failure"));
                assertFalse(storePutCalled.get(), "the backing bytes must not be mutated when ownership registration fails");
                assertArrayEquals(prior, cache.getOrNull(key), "the previous memory entry must be restored");
                assertEquals(0L, cache.stats().sizeOnDisk());
            } finally {
                cache.close();
            }
        }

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
                assertNull(cache.getOrNull("missing"));
                verify(store).get("missing");
                verify(store, Mockito.never()).remove("missing");
                assertEquals(0, cache.stats().sizeOnDisk());
                assertEquals(0, cache.stats().dataSize());
                assertEquals(0, cache.stats().evictionCount());
                assertEquals(2, cache.stats().missCount());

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

        @Test
        void diskTimingIgnoresMemoryReadsAndRejectedStoreWrites() {
            final OffHeapStore<String> store = mock(OffHeapStore.class);
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .offHeapStore(store)
                    .statsTimeOnDisk(true)
                    .storeSelector((key, value, size) -> "memory".equals(key) ? 1 : 2)
                    .build();
            try {
                assertTrue(cache.put("memory", new byte[] { 1 }));
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("memory"));
                assertFalse(cache.put("disk", new byte[] { 2 }));
                cache.remove("absent");
                assertEquals(1, cache.size());
                assertEquals(1L, cache.stats().putCount());
                assertEquals(0L, cache.stats().putCountToDisk());
                assertEquals(new OffHeapCacheStats.MinMaxAvg(0, 0, 0), cache.stats().readFromDiskTimeStats());
                assertEquals(new OffHeapCacheStats.MinMaxAvg(0, 0, 0), cache.stats().writeToDiskTimeStats());
                verify(store).put("disk", new byte[] { 2 });
            } finally {
                cache.close();
            }
        }

        /**
         * With {@code statsTimeOnDisk} enabled, the disk timing statistics cover the
         * {@link OffHeapStore} call. A store whose operations take a known minimum time must produce
         * observations at least that large (only a lower bound is asserted, so the test is robust to
         * scheduling delays), with {@code min <= avg <= max} holding.
         */
        @Test
        void diskTimingStatsReflectStoreIo() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final OffHeapStore<String> slowStore = new OffHeapStore<>() {
                private void sleep() {
                    try {
                        Thread.sleep(15L);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }

                @Override
                public byte[] get(final String key) {
                    sleep();
                    return backing.get(key);
                }

                @Override
                public boolean put(final String key, final byte[] value) {
                    sleep();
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
                    .offHeapStore(slowStore)
                    .storeSelector((k, v, size) -> 2)
                    .statsTimeOnDisk(true)
                    .build();
            try {
                assertTrue(cache.put("key", new byte[] { 1, 2, 3 }));
                assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("key"));

                final OffHeapCacheStats stats = cache.stats();
                assertTrue(stats.writeToDiskTimeStats().min() >= 10.0D, "write timing must cover the store write: " + stats.writeToDiskTimeStats());
                assertTrue(stats.readFromDiskTimeStats().min() >= 10.0D, "read timing must cover the store read: " + stats.readFromDiskTimeStats());
                assertTrue(stats.writeToDiskTimeStats().min() <= stats.writeToDiskTimeStats().avg()
                        && stats.writeToDiskTimeStats().avg() <= stats.writeToDiskTimeStats().max());
            } finally {
                cache.close();
            }
        }

        /**
         * With a disk store, a put that finds only an empty segment dedicated to another slot class
         * must reuse that segment instead of spilling a value that fits the (empty) memory region.
         */
        @Test
        void emptySegmentOfAnotherClassIsReusedInsteadOfSpillingToDisk() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .build();
            try {
                assertTrue(cache.put("first", new byte[100])); // the only segment: 128-byte class
                cache.remove("first");

                assertTrue(cache.put("other-class", new byte[1000]));

                assertEquals(0L, cache.stats().sizeOnDisk(), "a value that fits the empty memory region must not spill to disk");
                assertTrue(backing.isEmpty());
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

        /**
         * Replacing a memory-backed entry with a disk-routed value: {@code putToDisk} removes and
         * destroys the prior in-memory wrapper before installing the new {@code StoreWrapper}.
         */
        @Test
        void putToDiskReplacesMemoryWrapper() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            // Small values (< 1000 bytes) go to memory; larger values go to disk.
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(8)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> size < 1000 ? 1 : 2)
                    .build();
            try {
                assertTrue(cache.put("k", new byte[100])); // memory-backed SlotWrapper
                assertEquals(0L, cache.stats().sizeOnDisk());

                final byte[] large = new byte[5000];
                for (int i = 0; i < large.length; i++) {
                    large[i] = (byte) (i % 251);
                }
                // Replace the same key with a disk-routed value: the prior memory entry is retired.
                assertTrue(cache.put("k", large));
                assertEquals(1L, cache.stats().sizeOnDisk());
                assertArrayEquals(large, cache.getOrNull("k"));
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

                try {
                    assertTrue(cache.put("k", new byte[] { 1 }));

                    final AbstractOffHeapCache.Entry<byte[]> priorEntry = entriesOf(cache).get("k");
                    final Thread monitorHolder = new Thread(() -> {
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
                    com.landawn.abacus.TestSupport.awaitCondition("remove to block on the entry monitor",
                            () -> removingThread.get() != null && removingThread.get().getState() == Thread.State.BLOCKED);
                    final byte[] newValue = { 2, 2 };
                    final AtomicReference<Thread> puttingThread = new AtomicReference<>();
                    final Future<Boolean> putResult = executor.submit(() -> {
                        puttingThread.set(Thread.currentThread());
                        return cache.put("k", newValue);
                    });
                    com.landawn.abacus.TestSupport.awaitCondition("put to block behind remove",
                            () -> puttingThread.get() != null && puttingThread.get().getState() == Thread.State.BLOCKED);

                    releaseEntry.countDown();
                    removeResult.get(5, TimeUnit.SECONDS);
                    assertTrue(putResult.get(5, TimeUnit.SECONDS));
                    monitorHolder.join(5_000L);

                    assertArrayEquals(newValue, cache.getOrNull("k"), "the put's value must survive the racing remove's disk cleanup");
                    assertArrayEquals(newValue, backing.get("k"), "the put's store bytes must survive the racing remove's disk cleanup");
                } finally {
                    releaseEntry.countDown();
                    cache.close();
                }
            } finally {
                releaseEntry.countDown();
                executor.shutdownNow();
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
         * Replacing a disk entry with a memory-routed value retires the prior entry, removing its store
         * bytes. An {@link Error} from that removal must fail the put without losing the prior entry.
         */
        @Test
        void replacementWhosePriorByteRemovalThrowsErrorKeepsPriorEntry() {
            final Map<String, byte[]> stored = new ConcurrentHashMap<>();
            final AtomicInteger failingRemoves = new AtomicInteger();
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new AssertionError("forced store remove failure")))
                    .storeSelector((key, value, size) -> value[0] == 1 ? 2 : 1) // value 1 -> disk only, otherwise memory only
                    .build();
            try {
                assertTrue(cache.put("k", new byte[] { 1 }));
                failingRemoves.set(1);

                assertThrows(AssertionError.class, () -> cache.put("k", new byte[] { 2 }));
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("k"), "the failed replacement must keep the prior entry");
                assertEquals(1L, cache.stats().sizeOnDisk());
                assertEquals(0L, cache.stats().occupiedMemory(), "the rejected replacement's slots must have been released");

                assertTrue(cache.put("k", new byte[] { 2 }));
                assertArrayEquals(new byte[] { 2 }, cache.getOrNull("k"));
                assertEquals(0L, cache.stats().sizeOnDisk());
                assertFalse(stored.containsKey("k"));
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
                    com.landawn.abacus.TestSupport.awaitCondition("replacement to wait behind the stale read", () -> {
                        final Thread t = replacementThread.get();
                        return t != null && (t.getState() == Thread.State.WAITING || t.getState() == Thread.State.BLOCKED);
                    });
                    releaseFirstRead.countDown();

                    assertEquals(null, staleRead.get(5, TimeUnit.SECONDS));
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
            }
        }

        /** Invalid custom routing results are programming errors, not undocumented aliases. */
        @ParameterizedTest
        @NullSource
        @ValueSource(ints = { -1, 3 })
        void storeSelectorRejectsUnknownAndNullResults(final Integer selected) {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .storeSelector((key, value, size) -> selected)
                    .build();
            try {
                assertThrows(IllegalArgumentException.class, () -> cache.put("key", new byte[] { 1 }));
                assertEquals(0, cache.size());
            } finally {
                cache.close();
            }
        }

        /** A failed custom deserialization is not a successful disk hit. */
        @Test
        void throwingDeserializerDoesNotIncrementDiskHitCount() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();

            final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2)
                    .statsTimeOnDisk(true)
                    .serializer((value, output) -> {
                        final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                        output.write(bytes, 0, bytes.length);
                    })
                    .deserializer((bytes, type) -> {
                        throw new IllegalStateException("cannot deserialize");
                    })
                    .build();
            try {
                assertTrue(cache.put("k", "value"));
                assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
                assertEquals(0L, cache.stats().hitCountFromDisk());
            } finally {
                cache.close();
            }
        }

        /**
         * A zero-length value routed to the disk tier: the store receives an empty array, the read
         * passes the size consistency check ({@code storeBytes.length == entry.size == 0}), and the
         * value reads back as a non-null empty array counted as a disk hit.
         */
        @Test
        void zeroLengthValueOnDiskTier() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();

            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2)
                    .build();
            try {
                assertTrue(cache.put("empty", new byte[0]));
                assertEquals(0, backing.get("empty").length, "the store must receive the zero-length payload");
                assertEquals(1L, cache.stats().sizeOnDisk());

                final byte[] out = cache.getOrNull("empty");
                assertNotNull(out, "a zero-length disk-tier value must read back as a hit, not a miss");
                assertEquals(0, out.length);
                assertEquals(1L, cache.stats().hitCountFromDisk());
            } finally {
                cache.close();
            }
        }

    }

    @Nested
    class Promotion {

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void clearFollowsAnInFlightPromotionButPreservesANewerPut(final boolean replaceAfterPromotion) throws Exception {
            final HashedKey key = new HashedKey(1);
            final Map<Object, byte[]> backing = new ConcurrentHashMap<>();
            final OffHeapCache<Object, byte[]> cache = OffHeapCache.<Object, byte[]> builder()
                    .capacityInMB(1)
                    .offHeapStore(newIdentityStore(backing))
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                    .build();
            final ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                assertTrue(cache.put("filler", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                assertTrue(cache.put(key, new byte[] { 1 }));
                assertEquals(1L, cache.stats().sizeOnDisk());
                cache.remove("filler");

                // Stop clear after it has observed the disk entry but before it takes the bin lock.
                key.parkNextHashByAThreadOtherThan(Thread.currentThread());
                final Future<?> clearing = executor.submit(cache::clear);
                assertTrue(key.parked.await(5, TimeUnit.SECONDS));
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull(key));
                assertEquals(0L, cache.stats().sizeOnDisk());
                if (replaceAfterPromotion) {
                    assertTrue(cache.put(key, new byte[] { 2 }));
                }
                key.release.countDown();
                clearing.get(5, TimeUnit.SECONDS);

                assertTrue(backing.isEmpty());
                if (replaceAfterPromotion) {
                    assertArrayEquals(new byte[] { 2 }, cache.getOrNull(key));
                } else {
                    assertEquals(0, cache.size());
                    assertTrue(cache.stats().occupiedSlots().isEmpty());
                }
            } finally {
                key.release.countDown();
                executor.shutdownNow();
                cache.close();
            }
        }

        @Test
        void directByteBufferDiskReadsAndPromotionReturnHeapBuffers() {
            assertDirectByteBufferRoundTrip(true, false);
            assertDirectByteBufferRoundTrip(true, true);
        }

        /** Promotion of a large disk-stored value back into multiple memory slots. */
        @Test
        void diskToMemoryPromotionMultiSlot() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final byte[] data = new byte[20_000];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i * 17 + 3);
            }
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(16)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2) // disk only on put
                    .testerForLoadingItemFromDiskToMemory((activityPrint, size, elapsed) -> true)
                    .build();
            try {
                assertTrue(cache.put("big", data));
                markSpilled(cache, "big"); // promotable like a default-routed spill
                assertEquals(1L, cache.stats().sizeOnDisk());

                // First get reads from disk and promotes the value into multiple memory slots.
                assertArrayEquals(data, cache.getOrNull("big"));
                assertEquals(0L, cache.stats().sizeOnDisk());
                assertArrayEquals(data, cache.getOrNull("big"));
            } finally {
                cache.close();
            }
        }

        /** Promotion must carry forward the original entry's remaining TTL, not reset or collapse it. */
        @Test
        void diskToMemoryPromotionPreservesRemainingLiveTime() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final long configuredLiveTime = 5_000L;

            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2)
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                    .build();
            try {
                assertTrue(cache.put("k", new byte[] { 1, 2, 3 }, configuredLiveTime, 10_000L));
                markSpilled(cache, "k"); // promotable like a default-routed spill
                final ActivityPrint original = entriesOf(cache).get("k").activityPrint;
                setActivityTime(original, "createdTime", System.currentTimeMillis() - 75L);
                assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"));
                assertEquals(0L, cache.stats().sizeOnDisk(), "the entry should have been promoted");

                final AbstractOffHeapCache.Entry<byte[]> promoted = entriesOf(cache).get("k");
                assertEquals(original.getExpirationTime(), promoted.activityPrint.getExpirationTime(), "promotion must preserve the original TTL deadline");
                assertEquals(original.getLastAccessTime(), promoted.activityPrint.getLastAccessTime(), "promotion must preserve the latest idle deadline");
                assertEquals(original.getAccessCount(), promoted.activityPrint.getAccessCount(), "promotion must preserve prior accesses");
            } finally {
                cache.close();
            }
        }

        /** Promotion of a small disk-stored value back into a single memory slot. */
        @Test
        void diskToMemoryPromotionSingleSlot() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final byte[] data = new byte[256];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i + 1);
            }
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(8)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2) // disk only on put
                    .testerForLoadingItemFromDiskToMemory((activityPrint, size, elapsed) -> true)
                    .build();
            try {
                assertTrue(cache.put("k", data));
                markSpilled(cache, "k"); // promotable like a default-routed spill
                assertEquals(1L, cache.stats().sizeOnDisk());

                // First get reads from disk and promotes the value into a memory slot.
                assertArrayEquals(data, cache.getOrNull("k"));
                // After promotion the on-disk copy is retired.
                assertEquals(0L, cache.stats().sizeOnDisk());
                // Value is still readable from memory.
                assertArrayEquals(data, cache.getOrNull("k"));
            } finally {
                cache.close();
            }
        }

        @Test
        void mappedByteBufferDiskReadsAndPromotionReturnHeapBuffers(@TempDir final Path directory) throws Exception {
            assertMappedByteBufferRoundTrip(directory, true);
        }

        /**
         * Raw byte[] and ByteBuffer disk reads share one private array between the returned value
         * and the promotion copy; the promotion completes before the value is returned, so mutating
         * the returned value must never reach the promoted memory copy or the store.
         */
        @Test
        void mutatingAPromotedRawValueCannotCorruptTheMemoryCopy() {
            final byte[] data = { 9, 8, 7, 6, 5, 4 };

            final Map<String, byte[]> arrayBacking = new ConcurrentHashMap<>();
            final OffHeapCache<String, byte[]> arrayCache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(arrayBacking))
                    .deserializer((bytes, type) -> {
                        throw new AssertionError("raw arrays bypass the custom deserializer");
                    })
                    .storeSelector((key, value, size) -> 2)
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                    .build();
            try {
                assertTrue(arrayCache.put("key", data.clone()));
                markSpilled(arrayCache, "key"); // promotable like a default-routed spill
                final byte[] retainedByStore = arrayBacking.get("key");

                final byte[] first = arrayCache.getOrNull("key"); // disk read + promotion
                assertArrayEquals(data, first);
                assertEquals(0L, arrayCache.stats().sizeOnDisk(), "the entry should have been promoted");
                assertFalse(first == retainedByStore, "the store's retained array must never be returned");

                Arrays.fill(first, (byte) 0);
                assertArrayEquals(data, retainedByStore, "the store's retained array must be untouched");
                assertArrayEquals(data, arrayCache.getOrNull("key"), "the promoted memory copy must keep the original bytes");
            } finally {
                arrayCache.close();
            }

            final Map<String, byte[]> bufferBacking = new ConcurrentHashMap<>();
            final OffHeapCache<String, ByteBuffer> bufferCache = OffHeapCache.<String, ByteBuffer> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(bufferBacking))
                    .deserializer((bytes, type) -> {
                        throw new AssertionError("raw buffers bypass the custom deserializer");
                    })
                    .storeSelector((key, value, size) -> 2)
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                    .build();
            try {
                assertTrue(bufferCache.put("key", bufferOf(data)));
                markSpilled(bufferCache, "key"); // promotable like a default-routed spill

                final ByteBuffer first = bufferCache.getOrNull("key"); // disk read + promotion
                assertArrayEquals(data, ByteBufferType.byteArrayOf(first));
                assertEquals(0L, bufferCache.stats().sizeOnDisk(), "the entry should have been promoted");

                Arrays.fill(first.array(), (byte) 0);
                assertArrayEquals(data, ByteBufferType.byteArrayOf(bufferCache.getOrNull("key")), "the promoted memory copy must keep the original bytes");
            } finally {
                bufferCache.close();
            }
        }

        /** A custom in-place decoder must not alter bytes that a successful disk read promotes. */
        @Test
        void mutatingDeserializerCannotCorruptPromotedBytes() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();

            final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((key, value, size) -> 2)
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                    .serializer((value, output) -> {
                        final byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
                        output.write(encoded, 0, encoded.length);
                    })
                    .deserializer((bytes, type) -> {
                        final String decoded = new String(bytes, StandardCharsets.UTF_8);
                        Arrays.fill(bytes, (byte) 0); // a legitimate in-place decode/scrub strategy
                        return decoded;
                    })
                    .build();
            try {
                assertTrue(cache.put("key", "value"));
                assertEquals("value", cache.getOrNull("key"));
                assertEquals(1L, cache.stats().sizeOnDisk(), "disk-only values remain in the store after decoding");
                assertArrayEquals("value".getBytes(StandardCharsets.UTF_8), backing.get("key"));
                markSpilled(cache, "key"); // promotable like a default-routed spill
                assertEquals("value", cache.getOrNull("key")); // disk read + promotion
                assertEquals(0L, cache.stats().sizeOnDisk());
                assertEquals("value", cache.getOrNull("key"), "the promoted memory copy must retain the original encoded bytes");
            } finally {
                cache.close();
            }
        }

        @Test
        void promotionCopyFailureLeavesDiskEntryAndReleasesSlots() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(backing);
            try {
                assertTrue(cache.put("key", new byte[] { 7 }));
                markSpilled(cache, "key"); // promotable like a default-routed spill
                cache.duringCopy = () -> {
                    throw new IllegalStateException("forced promotion copy failure");
                };

                assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
                assertEquals(1L, cache.stats().sizeOnDisk());
                assertTrue(cache.stats().occupiedSlots().isEmpty());
                assertArrayEquals(new byte[] { 7 }, backing.get("key"));

                cache.duringCopy = () -> {
                };
                assertArrayEquals(new byte[] { 7 }, cache.getOrNull("key"));
                assertEquals(0L, cache.stats().sizeOnDisk());
                assertEquals(1, totalOccupiedSlots(cache.stats()));
            } finally {
                cache.close();
            }
        }

        @Test
        void promotionDoesNotReviveEntryWhoseIdleTimeExpiresDuringCopy() throws Exception {
            assertPromotionDoesNotReviveEntry("lastAccessTime");
        }

        @Test
        void promotionDoesNotReviveEntryWhoseTtlExpiresDuringCopy() throws Exception {
            assertPromotionDoesNotReviveEntry("createdTime");
        }

        /**
         * The same failure during a disk-to-memory promotion: the promotion's {@code compute} re-hashes
         * the key after its bytes have been copied into freshly allocated slots. An undeclared checked
         * exception must propagate without stranding those slots, and the disk entry must stay in place.
         */
        @Test
        void promotionReleasesFreshSlotsWhenKeyHashCodeThrowsUndeclaredCheckedException() {
            final Map<ThrowingHashKey, byte[]> backing = new IdentityHashMap<>();
            final ThrowingHashKey key = new ThrowingHashKey();
            final OffHeapStore<ThrowingHashKey> store = new OffHeapStore<>() {
                @Override
                public byte[] get(final ThrowingHashKey key) {
                    final byte[] value = backing.get(key);

                    if (value != null) {
                        // Armed here, after the read: the next hashCode call comes from the promotion's
                        // entries.compute, the first operation to hash the key after this point.
                        key.throwOnNextHashCalls(1, new IOException("forced hashCode failure"));
                    }

                    return value;
                }

                @Override
                public boolean put(final ThrowingHashKey key, final byte[] value) {
                    backing.put(key, value);
                    return true;
                }

                @Override
                public boolean remove(final ThrowingHashKey key) {
                    return backing.remove(key) != null;
                }
            };
            final OffHeapCache<ThrowingHashKey, byte[]> cache = OffHeapCache.<ThrowingHashKey, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .defaultLiveTime(600_000)
                    .defaultMaxIdleTime(600_000)
                    .offHeapStore(store)
                    .storeSelector((k, v, size) -> 2) // disk only on put
                    .testerForLoadingItemFromDiskToMemory((activityPrint, size, elapsed) -> true)
                    .build();
            try {
                assertTrue(cache.put(key, new byte[] { 1, 2, 3 }));
                markSpilled(cache, key); // promotable like a default-routed spill
                assertEquals(1L, cache.stats().sizeOnDisk());

                assertThrows(IOException.class, () -> cache.getOrNull(key));
                assertEquals(0, key.remainingFailures(), "the promotion's compute must have hit the armed failure");
                assertTrue(cache.stats().occupiedSlots().isEmpty(), "an aborted promotion must release its freshly allocated slots");
                assertEquals(1L, cache.stats().sizeOnDisk(), "the disk entry must survive the aborted promotion");
            } finally {
                cache.close();
            }
        }

        /** Reclamation may fail after releasing slots; its exception must not trigger another release. */
        @SuppressWarnings("unchecked")
        @Test
        void rejectedPromotionReclamationFailureDoesNotReleaseSlotsTwice() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(backing);
            try {
                assertTrue(cache.put("key", new byte[] { 7 }));
                markSpilled(cache, "key"); // promotable like a default-routed spill
                final FailingReclamationBitSet classes = installFailingReclamation(cache);
                cache.duringCopy = () -> {
                    cache.remove("key"); // Make this promotion stale after it reserved its memory slot.
                    classes.armed = true;
                };

                final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, () -> cache.getOrNull("key"));
                assertEquals("forced reclamation failure", failure.getMessage());
                assertEquals(0, cache.size());
                assertEquals(0, totalOccupiedSlots(cache.stats()), "each unpublished slot must be released exactly once");
                cache.clear();
                assertTrue(cache.stats().occupiedSlots().isEmpty());
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(strings = { "full", "oversized", "expired" })
        void rejectedPromotionStillReturnsTheValueReadFromDisk(final String reason) {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .defaultLiveTime(60_000)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((key, value, size) -> key.equals("disk") ? 2 : 1)
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                        if ("expired".equals(reason)) {
                            try {
                                setActivityTime(activity, "createdTime", 0);
                            } catch (final Exception failure) {
                                throw new AssertionError(failure);
                            }
                        }
                        return true;
                    })
                    .build();
            try {
                if ("full".equals(reason)) {
                    assertTrue(cache.put("memory", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                }
                final byte[] value = new byte["oversized".equals(reason) ? AbstractOffHeapCache.SEGMENT_SIZE + 1 : 16];
                value[0] = 42;
                assertTrue(cache.put("disk", value));
                markSpilled(cache, "disk"); // promotable like a default-routed spill
                assertArrayEquals(value, cache.getOrNull("disk"));
                assertEquals(1, cache.stats().sizeOnDisk());
                if ("expired".equals(reason)) {
                    assertFalse(cache.containsKey("disk"));
                    assertNull(cache.getOrNull("disk"));
                    assertFalse(backing.containsKey("disk"));
                } else {
                    assertArrayEquals(value, backing.get("disk"));
                }
            } finally {
                cache.close();
            }
        }

        /** A stale promotion attempt must likewise leave a concurrent replacement continuously installed. */
        @Test
        void stalePromotionDoesNotReinsertConcurrentReplacement() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final AtomicBoolean blockFirstPromotion = new AtomicBoolean(true);
            final CountDownLatch firstPromotionEntered = new CountDownLatch(1);
            final CountDownLatch releaseFirstPromotion = new CountDownLatch(1);
            final ExecutorService executor = Executors.newSingleThreadExecutor();

            try {
                final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                        .capacityInMB(1)
                        .evictDelay(0)
                        .offHeapStore(newInMemoryStore(backing))
                        .storeSelector((k, v, size) -> 2)
                        .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                            if (blockFirstPromotion.compareAndSet(true, false)) {
                                firstPromotionEntered.countDown();
                                try {
                                    assertTrue(releaseFirstPromotion.await(10, TimeUnit.SECONDS));
                                } catch (final InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                                return true;
                            }

                            return false;
                        })
                        .build();

                try {
                    final byte[] oldValue = { 1 };
                    final byte[] replacement = { 2, 2 };
                    assertTrue(cache.put("k", oldValue));
                    markSpilled(cache, "k"); // promotable like a default-routed spill

                    final Future<byte[]> staleRead = executor.submit(() -> cache.getOrNull("k"));
                    assertTrue(firstPromotionEntered.await(5, TimeUnit.SECONDS));
                    assertTrue(cache.put("k", replacement));
                    releaseFirstPromotion.countDown();

                    assertArrayEquals(oldValue, staleRead.get(5, TimeUnit.SECONDS));
                    assertEquals(2L, cache.stats().putCount(), "stale promotion must not count a remove/reinsert of the replacement as another put");
                    assertArrayEquals(replacement, cache.getOrNull("k"));
                } finally {
                    cache.close();
                }
            } finally {
                releaseFirstPromotion.countDown();
                executor.shutdownNow();
            }
        }

    }

    @Nested
    class ExpirationAndMaintenance {

        @Test
        void rejectedExpiringPutDoesNotStartSweepsOfPermanentEntries() throws Exception {
            final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
            try {
                assertTrue(cache.put("permanent", new byte[1], 0, 0));
                final AbstractOffHeapCache.Entry<byte[]> permanent = entriesOf(cache).get("permanent");
                final ActivityPrint activity = Mockito.spy(permanent.activityPrint);
                setEntryActivityPrint(permanent, activity);

                assertFalse(cache.put("oversized", new byte[AbstractOffHeapCache.SEGMENT_SIZE + 1], 1_000L, 0));
                runMaintenance(cache);
                Mockito.verifyNoInteractions(activity);

                assertTrue(cache.put("temporary", new byte[1], 1_000L, 0));
                setActivityTime(entriesOf(cache).get("temporary").activityPrint, "createdTime", 0L);
                runMaintenance(cache);
                assertEquals(1, cache.size());
                assertTrue(cache.containsKey("permanent"));
                assertEquals(1, cache.stats().evictionCount());
            } finally {
                cache.close();
            }
        }

        @Test
        void failedMaintenanceDiagnosticsDoNotCancelSubsequentPasses() throws Exception {
            final Logger logger = mock(Logger.class);
            doThrow(new IllegalStateException("logging unavailable")).when(logger).warn(anyString(), any(Throwable.class));
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            try {
                assertTrue(cache.put("occupant", new byte[1]));
                cache.remove("occupant");
                installFailingReclamation(cache).armed = true;
                // Any exception escaping this task cancels scheduleWithFixedDelay permanently.
                runMaintenance(cache);
                verify(logger).warn(startsWith("Off-heap cache maintenance pass failed"), isA(OutOfMemoryError.class));
                assertFalse(cache.stats().occupiedSlots().isEmpty());
                runMaintenance(cache);
                assertTrue(cache.stats().occupiedSlots().isEmpty());
            } finally {
                cache.close();
            }
        }

        /**
         * Idle-time expiry (as opposed to TTL expiry, which every other expiry test uses): an entry
         * whose {@code maxIdleTime} elapses without an access reads as absent, is removed lazily, and
         * is counted as an eviction.
         */
        @Test
        void idleTimeExpiryLazyOnAccess() throws Exception {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
            try {
                assertTrue(cache.put("k", new byte[] { 1, 2, 3 }, 0, 150));
                setActivityTime(entriesOf(cache).get("k").activityPrint, "lastAccessTime", System.currentTimeMillis() - 1_000);

                assertNull(cache.getOrNull("k"), "an entry idle past maxIdleTime must read as absent");
                assertEquals(0, cache.size(), "the lazily expired entry must be removed");
                assertEquals(1L, cache.stats().evictionCount(), "lazy expiry must be counted as an eviction");
            } finally {
                cache.close();
            }
        }

        /**
         * A maintenance pass whose sweep hits an {@link Error} (here a key's {@code hashCode} throwing
         * inside the removal's {@code compute}) must be logged and retried on the next cycle:
         * {@code scheduleWithFixedDelay} permanently suppresses every future run when a throwable
         * escapes the task. The expired entry must still be swept by a later pass.
         */
        @Test
        void maintenancePassSurvivesErrorAndKeepsSweeping() throws Exception {
            assertMaintenancePassSurvivesAndKeepsSweeping(new AssertionError("forced hashCode failure"));
        }

        /**
         * As above, for a checked exception thrown without being declared (as code written in Kotlin, or
         * using sneaky throws, can do). It is neither a {@link RuntimeException} nor an {@link Error}, so a
         * catch limited to those two would still let it escape and cancel every future maintenance run.
         */
        @Test
        void maintenancePassSurvivesUndeclaredCheckedExceptionAndKeepsSweeping() throws Exception {
            assertMaintenancePassSurvivesAndKeepsSweeping(new IOException("forced hashCode failure"));
        }

        /**
         * Failed removals must leave the affected entries retryable. A pass still sweeps the
         * remaining expired entries and reports the first failure with the total failure count.
         */
        @ParameterizedTest
        @ValueSource(ints = { 1, 2 })
        void maintenancePassSweepsPastEntriesItCannotRemove(final int failures) throws Exception {
            final Logger logger = mock(Logger.class);
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            final List<ThrowingHashKey> poisoned = new ArrayList<>();
            try {
                for (int i = 0; i < failures; i++) {
                    final ThrowingHashKey key = new ThrowingHashKey();
                    poisoned.add(key);
                    assertTrue(cache.put(key, new byte[] { 1 }));
                }

                for (int i = 0; i < 32; i++) {
                    assertTrue(cache.put("k" + i, new byte[] { 2 }));
                }

                final ConcurrentHashMap<Object, AbstractOffHeapCache.Entry<byte[]>> entries = entriesOf(cache);
                final List<Object> order = new ArrayList<>(entries.keySet());
                assertFalse(poisoned.contains(order.getLast()), "a removable entry must follow the failing keys");
                final Object firstFailingKey = order.stream().filter(poisoned::contains).findFirst().orElseThrow();

                for (final AbstractOffHeapCache.Entry<byte[]> entry : entries.values()) {
                    setActivityTime(entry.activityPrint, "createdTime", 0L);
                }

                final IllegalStateException first = new IllegalStateException("first hashCode failure");
                for (final ThrowingHashKey key : poisoned) {
                    key.throwOnNextHashCalls(Integer.MAX_VALUE, key == firstFailingKey ? first : new IllegalStateException("later hashCode failure"));
                }
                runMaintenance(cache);

                assertEquals(failures, cache.size(), "every other expired entry must be swept");
                assertEquals(32L, cache.stats().evictionCount());
                verify(logger).warn(
                        eq(failures
                                + " expired off-heap cache entries could not be removed; a later maintenance or vacate pass, or a read of the key, will retry"),
                        eq(first));

                poisoned.forEach(key -> key.throwOnNextHashCalls(0, null));
                runMaintenance(cache);

                assertEquals(0, cache.size(), "the next pass must retry the entry it could not remove");
                assertEquals(32L + failures, cache.stats().evictionCount());
                assertTrue(cache.stats().occupiedSlots().isEmpty(), "the pass must reclaim the emptied segment");
            } finally {
                poisoned.forEach(key -> key.throwOnNextHashCalls(0, null));
                cache.close();
            }
        }

        /** A sweep must recheck idle expiry after an in-flight read releases the entry monitor. */
        @Test
        void maintenancePreservesEntryRefreshedWhileWaitingForItsMonitor() throws Exception {
            final ExecutorService executor = Executors.newSingleThreadExecutor();
            final AtomicReference<Thread> maintenanceThread = new AtomicReference<>();
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).build();

            try {
                assertTrue(cache.put("key", new byte[] { 9 }, 0L, 60_000L));
                final AbstractOffHeapCache.Entry<byte[]> entry = entriesOf(cache).get("key");
                final Method maintenance = AbstractOffHeapCache.class.getDeclaredMethod("runMaintenance");
                maintenance.setAccessible(true);
                final Future<?> sweep;

                synchronized (entry) {
                    setActivityTime(entry.activityPrint, "lastAccessTime", 0L);
                    sweep = executor.submit(() -> {
                        maintenanceThread.set(Thread.currentThread());
                        maintenance.invoke(cache);
                        return null;
                    });

                    awaitCondition("maintenance waiting to retire the expired entry",
                            () -> maintenanceThread.get() != null && maintenanceThread.get().getState() == Thread.State.BLOCKED);

                    assertNotNull(maintenanceThread.get());
                    assertEquals(Thread.State.BLOCKED, maintenanceThread.get().getState(), "maintenance must be waiting to retire the expired candidate");
                    // Complete an access already holding the monitor while maintenance waited.
                    entry.touch();
                }

                sweep.get(5, TimeUnit.SECONDS);
                assertArrayEquals(new byte[] { 9 }, cache.getOrNull("key"));
                assertEquals(1, cache.size());
                assertEquals(0L, cache.stats().evictionCount(), "a refreshed entry must not count as an eviction");
                assertEquals(1, totalOccupiedSlots(cache.stats()));
            } finally {
                executor.shutdownNow();
                cache.close();
            }
        }

        /**
         * An {@link Error} from the store's {@code remove} must leave an expired disk entry live and mapped,
         * so a later maintenance pass retries the removal. The entry used to be marked freed before the
         * store call: the Error then aborted the removal's {@code compute}, stranding a freed entry that
         * size() still counted, every later sweep skipped, and whose store bytes were never removed.
         */
        @Test
        void maintenanceRetriesExpiredDiskEntryAfterStoreRemoveError() throws Exception {
            final Map<String, byte[]> stored = new ConcurrentHashMap<>();
            final AtomicInteger failingRemoves = new AtomicInteger(1);
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(50)
                    .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new AssertionError("forced store remove failure")))
                    .storeSelector((key, value, size) -> 2)
                    .build();
            try {
                assertTrue(cache.put("k", new byte[] { 1 }, 200, 0));

                // size() is decremented before the two eviction counters. Wait for the last
                // update so the assertions cannot sample a removal still in progress.
                awaitCondition("maintenance to finish accounting for the disk eviction", () -> cache.stats().evictionCountFromDisk() >= 1);

                assertEquals(0, failingRemoves.get(), "the first removal attempt must have failed");
                assertEquals(0, cache.size(), "a later pass must retry and complete the removal");
                assertFalse(stored.containsKey("k"), "the retried removal must delete the store bytes");

                final OffHeapCacheStats stats = cache.stats();
                assertEquals(0L, stats.sizeOnDisk());
                assertEquals(0L, stats.dataSizeOnDisk());
                assertEquals(1L, stats.evictionCount());
                assertEquals(1L, stats.evictionCountFromDisk());
            } finally {
                cache.close();
            }
        }

        /**
         * The periodic maintenance sweep (evictDelay &gt; 0) must remove an expired entry, count it as
         * an eviction, and reclaim its segment — without any intervening {@code get}.
         */
        @Test
        void maintenanceSweepRemovesExpiredEntries() throws Exception {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(100).build();
            try {
                assertTrue(cache.put("k", new byte[] { 1, 2, 3 }, 150, 0));

                awaitCondition("maintenance to reclaim the expired entry's segment", () -> cache.stats().occupiedSlots().isEmpty());

                assertEquals(0, cache.size(), "the maintenance sweep must remove the expired entry without a get");
                assertEquals(1L, cache.stats().evictionCount());
                assertEquals(0, totalOccupiedSlots(cache.stats()), "the sweep must reclaim the expired entry's slots");
            } finally {
                cache.close();
            }
        }

        /**
         * A value whose serialized form exceeds the ENTIRE capacity skips the in-memory attempt but
         * still spills to a configured disk store — without scheduling a vacate (nothing could ever
         * make it fit in memory).
         */
        @Test
        void oversizedValueSpillsToDiskWithoutVacate() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();

            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .build();
            try {
                assertTrue(cache.put("small", new byte[] { 1 }));

                final byte[] oversized = new byte[2 * 1024 * 1024];
                oversized[0] = 42;
                assertTrue(cache.put("huge", oversized), "an oversized value must spill to the configured store");

                assertEquals(1L, cache.stats().sizeOnDisk());
                assertArrayEquals(oversized, cache.getOrNull("huge"));
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("small"), "the doomed put must not vacate the in-memory entry");
                assertEquals(0L, cache.stats().evictionCount(), "a doomed oversized put must not schedule a vacate");
            } finally {
                cache.close();
            }
        }

        /**
         * The vacate task's future is never read, so a failed eviction is visible only through its log
         * line. An undeclared checked exception (here from a key's {@code hashCode} while the pass evicts
         * it) must be logged like an {@link Error} or {@link RuntimeException} (by the pass's summary
         * warning), and the single-flight gate released.
         */
        @Test
        void vacatePassLogsUndeclaredCheckedExceptionAndReleasesGate() throws Exception {
            final Logger logger = mock(Logger.class);
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            try {
                final ThrowingHashKey occupant = new ThrowingHashKey();
                // Exact 8192 multiples keep every chunk in the segment's single slot class (see
                // vacateScheduledWhenMemoryFullForNewKey).
                assertTrue(cache.put(occupant, new byte[100 * 8192]));
                occupant.throwOnNextHashCalls(1, new IOException("forced hashCode failure"));
                assertFalse(cache.put("crowded-out", new byte[100 * 8192]), "the segment is full; this put fails and schedules a vacate");

                verify(logger, timeout(5_000)).warn(
                        eq("1 of 1 off-heap cache entries selected by the vacate pass could not be evicted; a later put under memory pressure will retry"),
                        isA(IOException.class));
                assertEquals(0, occupant.remainingFailures());

                final Field vacatingField = AbstractOffHeapCache.class.getDeclaredField("vacating");
                vacatingField.setAccessible(true);
                final AtomicBoolean vacating = (AtomicBoolean) vacatingField.get(cache);

                awaitCondition("vacation gate released", () -> !vacating.get());

                assertFalse(vacating.get(), "a failed vacate pass must release the single-flight gate");
                assertEquals(1, cache.size(), "the failed pass evicted nothing");
            } finally {
                cache.close();
            }
        }

        /**
         * A vacate pass evicts the least-recently-accessed entries first. A victim that cannot be
         * removed (here a key whose {@code hashCode} keeps throwing; its own lookups fail too, so it is
         * never accessed again and stays first) used to abort every pass before anything was evicted,
         * so a full memory-only cache could never make room again. The pass must skip that victim,
         * evict the others, and report the failure.
         */
        @ParameterizedTest
        @ValueSource(ints = { 1, 2 })
        void vacatePassEvictsTheOtherVictimsWhenSomeCannotBeRemoved(final int failures) throws Exception {
            final Logger logger = mock(Logger.class);
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            final List<ThrowingHashKey> poisoned = new ArrayList<>();
            try {
                // 128 exact 8192-byte values fill the single segment's 8192-byte class.
                for (int i = 0; i < failures; i++) {
                    final ThrowingHashKey key = new ThrowingHashKey();
                    poisoned.add(key);
                    assertTrue(cache.put(key, new byte[8192]));
                    setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", System.currentTimeMillis() - 10_000);
                }

                for (int i = failures; i < 128; i++) {
                    assertTrue(cache.put("k" + i, new byte[8192]));
                }

                poisoned.forEach(key -> key.throwOnNextHashCalls(Integer.MAX_VALUE, new IllegalStateException("forced hashCode failure")));
                assertFalse(cache.put("crowded-out", new byte[8192]), "the segment is full; this put fails and schedules a vacate");

                // The default factor (0.2) selects 25 entries, including the oldest keys.
                verify(logger, timeout(5_000)).warn(eq(failures
                        + " of 25 off-heap cache entries selected by the vacate pass could not be evicted; a later put under memory pressure will retry"),
                        isA(IllegalStateException.class));
                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacation gate released", () -> !vacating.get());

                assertEquals(25L - failures, cache.stats().evictionCount(), "the other victims must still be evicted");
                assertEquals(103 + failures, cache.size());
                assertTrue(cache.put("crowded-out", new byte[8192]), "the evicted victims' slots must be reusable");
            } finally {
                poisoned.forEach(key -> key.throwOnNextHashCalls(0, null));
                cache.close();
            }
        }

        /**
         * A failed in-memory put of a value that COULD fit an empty cache (genuine memory pressure,
         * not an impossible size) schedules the asynchronous vacating task. Exercises the
         * {@code vacate()} scheduling path end-to-end: the task evicts entries and reclaims their
         * now-empty segments, keeping the cache usable. (A value larger than the entire capacity no
         * longer triggers a vacate - the in-memory attempt is skipped for it entirely.)
         */
        @Test
        void vacateScheduledWhenMemoryFullForNewKey() throws InterruptedException {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
            try {
                // Fill most of the single 1 MB segment, then ask for more than remains. Sizes are
                // exact multiples of the 8192-byte max block size (byte[] values are stored raw, at
                // exactly array length) so every chunk uses the segment's single 8192 slot class: 100
                // of its 128 slots are taken, and the second put needs 100 more. The second value
                // would fit an empty cache, so the failure is genuine memory pressure and schedules
                // the vacating task.
                assertTrue(cache.put("occupant", new byte[100 * 8192]));
                assertFalse(cache.put("crowded-out", new byte[100 * 8192]));

                awaitCondition("memory-pressure eviction completed", () -> cache.stats().occupiedSlots().isEmpty());

                // The vacate evicted the occupant and reclaimed its now-empty segment, so the cache
                // is usable again - even for a different slot-size class.
                final byte[] ok = new byte[128];
                for (int i = 0; i < ok.length; i++) {
                    ok[i] = (byte) i;
                }
                assertTrue(cache.put("ok", ok));
                assertArrayEquals(ok, cache.getOrNull("ok"));
            } finally {
                cache.close();
            }
        }

        /**
         * Regression: a full candidate array grew to {@code length + (length >> 1) + 1}, with the sum
         * computed in {@code int} before widening, so from 1,431,655,766 candidates the new length
         * wrapped negative and {@code Arrays.copyOf} aborted the eviction pass.
         */
        @Test
        void candidateArrayGrowthIsComputedWithoutIntOverflow() {
            assertEquals(25, AbstractOffHeapCache.newCandidateArrayLength(16));
            assertEquals(Integer.MAX_VALUE - 8, AbstractOffHeapCache.newCandidateArrayLength(1_431_655_765));
            assertEquals(Integer.MAX_VALUE - 8, AbstractOffHeapCache.newCandidateArrayLength(1_431_655_766));
            assertEquals(Integer.MAX_VALUE - 8, AbstractOffHeapCache.newCandidateArrayLength(Integer.MAX_VALUE - 9));
        }

        @Test
        @SuppressWarnings("unchecked")
        void candidateSnapshotSkipsRetiredEntriesAndStopsAtTheArrayLimit() throws Exception {
            final Class<?> type = Class.forName(AbstractOffHeapCache.class.getName() + "$EvictionCandidates");
            final var constructor = type.getDeclaredConstructor(int.class);
            constructor.setAccessible(true);
            final var snapshot = (java.util.function.BiConsumer<String, AbstractOffHeapCache.Entry<byte[]>>) constructor.newInstance(1);
            final Field count = type.getDeclaredField("count");
            count.setAccessible(true);

            // A retiring entry can still be visible until its replacement is published.
            final var retired = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 1000L, 1000L, 0L, null);
            retired.freed = true;
            snapshot.accept("old", retired);
            assertEquals(0, count.getInt(snapshot));

            // Model the last legal count without allocating arrays for two billion candidates.
            final int limit = AbstractOffHeapCache.newCandidateArrayLength(Integer.MAX_VALUE - 9);
            count.setInt(snapshot, limit);
            snapshot.accept("new", new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 1000L, 1000L, 1L, null));
            assertEquals(limit, count.getInt(snapshot));
        }

        /**
         * The vacate target must never exceed the candidate count. Computed in {@code float}
         * arithmetic, {@code (int) (16_777_219 * 1.0f)} is 16_777_220, so a vacate over that many
         * memory-resident entries with {@code vacatingFactor(1.0f)} indexed past its candidate list
         * (an {@code IndexOutOfBoundsException} that aborted the pass before segment reclamation).
         * Populating 2^24 entries is impractical in a unit test, so the target computation is checked
         * directly.
         */
        @Test
        void vacateTargetNeverExceedsCandidateCountForLargeCounts() throws Exception {
            final int candidateCount = 16_777_219;
            assertTrue((int) (candidateCount * 1.0f) > candidateCount, "precondition: float arithmetic rounds this count up");

            final Method evictTargetCountOf = AbstractOffHeapCache.class.getDeclaredMethod("evictTargetCountOf", int.class);
            evictTargetCountOf.setAccessible(true);

            final OffHeapCache<String, byte[]> all = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(1.0f).build();
            try {
                assertEquals(candidateCount, evictTargetCountOf.invoke(all, candidateCount));
                assertEquals(1, evictTargetCountOf.invoke(all, 1));
            } finally {
                all.close();
            }

            final OffHeapCache<String, byte[]> fraction = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
            try {
                assertEquals(1, evictTargetCountOf.invoke(fraction, 1), "at least one candidate is always evicted");
                assertEquals(20, evictTargetCountOf.invoke(fraction, 100));
            } finally {
                fraction.close();
            }
        }

        /** {@code vacatingFactor(1.0f)}: a vacate pass evicts every memory-resident entry. */
        @Test
        void vacatingFactorOneEvictsEverything() throws Exception {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(1.0f).build();
            try {
                assertTrue(cache.put("a", new byte[60 * 8192]));
                assertTrue(cache.put("b", new byte[40 * 8192]));
                assertFalse(cache.put("crowded-out", new byte[100 * 8192]), "the segment is full; this put fails and schedules a vacate");

                awaitCondition("both evictions recorded", () -> cache.stats().evictionCount() >= 2);

                assertEquals(0, cache.size(), "vacatingFactor 1.0 must evict every entry");
                assertEquals(2L, cache.stats().evictionCount());
                assertTrue(cache.put("after", new byte[100 * 8192]), "the reclaimed segment must be reusable");
            } finally {
                cache.close();
            }
        }

        @Test
        void vacationPreservesDiskEntriesWhileRelievingMemoryPressure() {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((key, value, size) -> "disk".equals(key) ? 2 : 1)
                    .build();
            try {
                assertTrue(cache.put("disk", new byte[] { 1 }));
                assertTrue(cache.put("memory", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                assertFalse(cache.put("crowded-out", new byte[8192]));
                awaitCondition("memory entry evicted", () -> cache.stats().evictionCount() >= 1);

                assertEquals(1, cache.stats().sizeOnDisk());
                assertEquals(1, cache.stats().evictionCount());
                assertEquals(0, cache.stats().occupiedMemory());
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("disk"));
                assertArrayEquals(new byte[] { 1 }, backing.get("disk"));
            } finally {
                cache.close();
            }
        }

        /** Evicting every entry could not make room for a value larger than the whole region. */
        @Test
        void throwingStoreWriteOfAnOversizedValueDoesNotEvictOtherEntries() throws Exception {
            final IllegalStateException unavailable = new IllegalStateException("store unavailable");
            final OffHeapStore<String> store = mock();
            when(store.put(anyString(), any())).thenThrow(unavailable);
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(store).build();
            try {
                assertTrue(cache.put("occupant", new byte[] { 1 }));
                assertDoesNotScheduleVacation(cache, () -> assertSame(unavailable,
                        assertThrows(IllegalStateException.class, () -> cache.put("oversized", new byte[AbstractOffHeapCache.SEGMENT_SIZE + 1]))));
                assertTrue(cache.containsKey("occupant"));
            } finally {
                cache.close();
            }
        }

        /** A store written in another JVM language can throw an undeclared InterruptedException. */
        @Test
        void interruptedStoreWriteRestoresTheInterruptAndRelievesMemoryPressure() throws Exception {
            final InterruptedException interrupted = new InterruptedException("store write interrupted");
            final OffHeapStore<String> store = mock();
            when(store.put(anyString(), any())).thenAnswer(_ -> {
                throw interrupted;
            });
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(store).build();
            try {
                assertTrue(cache.put("occupant", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                assertSame(interrupted, assertThrows(InterruptedException.class, () -> cache.put("crowded-out", new byte[1])));
                assertTrue(Thread.interrupted(), "the caller must still see the interrupt");
                awaitCondition("memory entry evicted", () -> cache.stats().evictionCount() == 1);
            } finally {
                Thread.interrupted();
                cache.close();
            }
        }

        @Test
        void throwingStoreWriteStillRelievesMemoryPressure() throws Exception {
            final IllegalStateException unavailable = new IllegalStateException("store unavailable");
            final OffHeapStore<String> store = mock();
            when(store.put(anyString(), any())).thenThrow(unavailable);
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(store)
                    .storeSelector((key, value, size) -> "disk".equals(key) ? 2 : 0)
                    .build();
            try {
                assertTrue(cache.put("occupant", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));

                // Eviction cannot help a value that is only allowed on disk.
                assertDoesNotScheduleVacation(cache,
                        () -> assertSame(unavailable, assertThrows(IllegalStateException.class, () -> cache.put("disk", new byte[1]))));

                assertSame(unavailable, assertThrows(IllegalStateException.class, () -> cache.put("crowded-out", new byte[1])));
                assertEquals(0, unavailable.getSuppressed().length);
                awaitCondition("memory entry evicted", () -> cache.stats().evictionCount() == 1 && cache.stats().occupiedSlots().isEmpty());

                assertTrue(cache.put("crowded-out", new byte[] { 1 }), "the store must not be needed once memory is free again");
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("crowded-out"));
                assertEquals(0, cache.stats().putCountToDisk());
            } finally {
                cache.close();
            }
        }

        /**
         * A value no larger than the capacity in bytes can still be impossible to place: its
         * slot-rounded chunks need whole segments per size class. In a 2 MB cache with the default
         * 8192-byte max block, a value of {@code 2 MB - 100} bytes needs 255 full chunks (two whole
         * 8192-class segments) plus a final 8092-byte chunk in the 8128-byte class, i.e. a third
         * segment. Such a put is as doomed as an oversized one, so it must neither schedule a vacate
         * (which would evict unrelated entries without ever making room) nor be promoted from disk.
         */
        @Test
        void valueNeedingMoreSegmentsThanCapacityDoesNotVacate() throws Exception {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).evictDelay(0).build();
            try {
                assertTrue(cache.put("small", new byte[] { 1 }));

                final byte[] doomed = new byte[2 * 1024 * 1024 - 100];
                assertDoesNotScheduleVacation(cache,
                        () -> assertFalse(cache.put("doomed", doomed), "the value can never be placed in memory and there is no disk store"));

                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("small"), "a doomed put must not vacate unrelated in-memory entries");
                assertEquals(0L, cache.stats().evictionCount(), "a doomed put must not schedule a vacate");
            } finally {
                cache.close();
            }
        }

    }

    @Nested
    class Lifecycle {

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

        @Test
        void closeLogsDiskRemovalRuntimeFailuresAndStillClosesBothBackends() throws Exception {
            for (final boolean useForeignMemory : new boolean[] { false, true }) {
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
                final AbstractOffHeapCache<String, byte[]> cache = useForeignMemory
                        ? ForeignMemoryOffHeapCache.<String, byte[]> builder()
                                .capacityInMB(1)
                                .evictDelay(0)
                                .offHeapStore(store)
                                .storeSelector((key, value, size) -> 2)
                                .build()
                        : OffHeapCache.<String, byte[]> builder()
                                .capacityInMB(1)
                                .evictDelay(0)
                                .offHeapStore(store)
                                .storeSelector((key, value, size) -> 2)
                                .build();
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

        @Test
        void closeRemovesEveryDiskEntryWithoutRehashingKeys() throws Exception {
            final Map<ExceptionalHashKey, byte[]> backing = new IdentityHashMap<>();
            final AtomicBoolean removedBeforeStoreClosed = new AtomicBoolean();
            final OffHeapStore<ExceptionalHashKey> store = new OffHeapStore<>() {
                @Override
                public byte[] get(final ExceptionalHashKey key) {
                    return backing.get(key);
                }

                @Override
                public boolean put(final ExceptionalHashKey key, final byte[] value) {
                    backing.put(key, value);
                    return true;
                }

                @Override
                public boolean remove(final ExceptionalHashKey key) {
                    return backing.remove(key) != null;
                }

                @Override
                public void close() {
                    removedBeforeStoreClosed.set(backing.isEmpty());
                }
            };
            final OffHeapCache<ExceptionalHashKey, byte[]> cache = OffHeapCache.<ExceptionalHashKey, byte[]> builder()
                    .capacityInMB(1)
                    .offHeapStore(store)
                    .storeSelector((key, value, size) -> 2)
                    .build();
            try {
                final ExceptionalHashKey first = new ExceptionalHashKey();
                final ExceptionalHashKey second = new ExceptionalHashKey();
                assertTrue(cache.put(first, new byte[] { 1 }));
                assertTrue(cache.put(second, new byte[] { 2 }));
                first.throwOnHashCall(1);
                second.throwOnHashCall(1);

                assertDoesNotThrow(cache::close);

                assertTrue(removedBeforeStoreClosed.get(), "all tracked store bytes must be removed before closing the store");
                assertTrue(entriesOf(cache).isEmpty(), "closing must discard the entry index without invoking key hashCode");
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void closeToleratesAnAlreadyShuttingDownJvm(final boolean debug) throws Exception {
            final Logger logger = mock(Logger.class);
            when(logger.isDebugEnabled()).thenReturn(debug);
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
            hookField.setAccessible(true);
            final Thread hook = (Thread) hookField.get(cache);
            final Runtime actualRuntime = Runtime.getRuntime();
            final Runtime shuttingDown = mock(Runtime.class);
            doThrow(new IllegalStateException("JVM shutting down")).when(shuttingDown).removeShutdownHook(hook);
            try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
                runtimes.when(Runtime::getRuntime).thenReturn(shuttingDown);
                assertDoesNotThrow(cache::close);
                assertTrue(cache.isClosed());
                assertNull(hookField.get(cache));
                verify(logger, times(debug ? 1 : 0)).debug(anyString(), any(Throwable.class));
            } finally {
                actualRuntime.removeShutdownHook(hook);
                cache.close();
            }
        }

        /**
         * An asynchronous vacate can finish evicting entries and still be reclaiming segment metadata.
         * Close must wait for that entire pass; otherwise it can deallocate the cache while the task
         * is still traversing cache-owned structures. The allocator lock provides a deterministic
         * pause after the eviction while the lifecycle read lock remains held.
         */
        @Test
        void closeWaitsForInFlightVacationTask() throws Exception {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
            final ExecutorService executor = Executors.newSingleThreadExecutor();
            final AtomicReference<Thread> closingThread = new AtomicReference<>();

            final Field allocatorLockField = AbstractOffHeapCache.class.getDeclaredField("allocatorLock");
            allocatorLockField.setAccessible(true);
            final Object allocatorLock = allocatorLockField.get(cache);

            final Field lifecycleLockField = AbstractOffHeapCache.class.getDeclaredField("lifecycleLock");
            lifecycleLockField.setAccessible(true);
            final ReentrantReadWriteLock lifecycleLock = (ReentrantReadWriteLock) lifecycleLockField.get(cache);

            final Method vacateMethod = AbstractOffHeapCache.class.getDeclaredMethod("vacate");
            vacateMethod.setAccessible(true);

            Future<?> closeResult = null;
            try {
                synchronized (allocatorLock) {
                    vacateMethod.invoke(cache);

                    awaitCondition("vacation holding the lifecycle read lock", () -> lifecycleLock.getReadLockCount() > 0);
                    assertTrue(lifecycleLock.getReadLockCount() > 0, "vacation task should reach segment reclamation while holding the lifecycle lock");

                    closeResult = executor.submit(() -> {
                        closingThread.set(Thread.currentThread());
                        cache.close();
                    });
                    awaitCondition("close waiting for vacation", () -> closingThread.get() != null && lifecycleLock.hasQueuedThread(closingThread.get()));
                    assertFalse(closeResult.isDone(), "close must wait for the in-flight vacation task");
                }

                closeResult.get(5, TimeUnit.SECONDS);
            } finally {
                cache.close();
                executor.shutdownNow();
            }
        }

        /**
         * Memory-tier reads must participate in the lifecycle exclusion: a reader holds the lifecycle
         * read lock across its native copy, so {@code close()} (which deallocates under the write
         * lock) can never free the region underneath it - even when the entry has been detached from
         * the map by a concurrent removal and close's own entry sweep therefore never sees it. This
         * test simulates the detach (a bare map remove), parks a reader inside {@code copyFromMemory},
         * and verifies {@code close()} cannot complete - and native memory cannot be poisoned - until
         * the read finishes.
         */
        @Test
        void memoryReadBlocksCloseUntilReadCompletes() throws Exception {
            final LatchedReadOffHeapCache cache = new LatchedReadOffHeapCache();
            final ExecutorService executor = Executors.newFixedThreadPool(2);

            try {
                assertTrue(cache.put("key", "value"));

                cache.latchReads.set(true);
                final Future<String> reader = executor.submit(() -> cache.getOrNull("key"));
                assertTrue(cache.readEntered.await(5, TimeUnit.SECONDS), "reader must reach copyFromMemory");

                // Simulate a concurrent detach: the entry leaves the map unfreed, so close()'s own
                // entry sweep below cannot see it and will not block on its monitor.
                entriesOf(cache).remove("key");

                final Future<?> closer = executor.submit(cache::close);
                assertThrows(TimeoutException.class, () -> closer.get(300, TimeUnit.MILLISECONDS),
                        "close() must wait for the in-flight memory read instead of deallocating under it");

                cache.releaseReads.countDown();
                assertEquals("value", reader.get(5, TimeUnit.SECONDS), "the read must complete against live memory");
                closer.get(5, TimeUnit.SECONDS);
                assertTrue(cache.isClosed());
            } finally {
                cache.releaseReads.countDown();
                executor.shutdownNow();
                cache.close();
            }
        }

        /**
         * Regression coverage for the post-close {@code put()} ordering bug. The off-heap cache frees
         * its native allocation in {@code close()}; a later {@code put()} must fail before any slot
         * allocation or native-copy hook is reached. Previously the closed state was only consulted
         * after {@code copyToMemory(...)}, which made {@code OffHeapCache} write to freed native memory.
         */
        @Test
        void putAfterCloseFailsBeforeNativeCopy() {
            final GuardedOffHeapCache cache = new GuardedOffHeapCache();
            cache.close();

            assertThrows(IllegalStateException.class, () -> cache.put("k", new byte[] { 1 }));
            assertFalse(cache.copiedAfterDeallocate.get(), "put after close must not copy into deallocated memory");
        }

        /** A user callback cannot upgrade the operation's lifecycle read lock into close's write lock. */
        @Test
        void reentrantCloseFromSerializerFailsFastAndCacheRemainsOpen() {
            final AtomicReference<OffHeapCache<String, String>> cacheRef = new AtomicReference<>();
            final AtomicReference<IllegalStateException> closeFailure = new AtomicReference<>();
            final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder().capacityInMB(1).evictDelay(0).serializer((value, output) -> {
                try {
                    cacheRef.get().close();
                    throw new AssertionError("reentrant close must fail instead of attempting a read-to-write lock upgrade");
                } catch (final IllegalStateException e) {
                    closeFailure.set(e);
                }

                final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                output.write(bytes, 0, bytes.length);
            }).deserializer((bytes, type) -> new String(bytes, StandardCharsets.UTF_8)).build();
            cacheRef.set(cache);

            try {
                assertTrue(cache.put("key", "value"));
                assertNotNull(closeFailure.get());
                assertTrue(closeFailure.get().getMessage().contains("Cannot close this off-heap cache reentrantly"));
                assertFalse(cache.isClosed(), "the rejected reentrant close must leave the cache open");
                assertEquals("value", cache.getOrNull("key"));
            } finally {
                cache.close();
            }
        }

        /**
         * Close must wait for an in-flight {@code remove(key)} of a disk entry (blocked on the
         * entry's monitor while a reader-style holder pins it) to finish its {@code OffHeapStore}
         * cleanup; otherwise close could close the store underneath the in-flight
         * {@code OffHeapStore.remove} call.
         */
        @Test
        void removeFinishesDiskCleanupBeforeStoreClose() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final AtomicBoolean storeClosed = new AtomicBoolean();
            final AtomicBoolean removeCalledAfterClose = new AtomicBoolean();
            final AtomicReference<Thread> removingThread = new AtomicReference<>();
            final AtomicReference<Thread> closingThread = new AtomicReference<>();
            final ExecutorService executor = Executors.newFixedThreadPool(2);
            final OffHeapStore<String> store = new OffHeapStore<>() {
                @Override
                public boolean put(final String key, final byte[] value) {
                    backing.put(key, value);
                    return true;
                }

                @Override
                public byte[] get(final String key) {
                    return backing.get(key);
                }

                @Override
                public boolean remove(final String key) {
                    removeCalledAfterClose.compareAndSet(false, storeClosed.get());
                    return backing.remove(key) != null;
                }

                @Override
                public void close() {
                    storeClosed.set(true);
                }
            };
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(store)
                    .storeSelector((key, value, size) -> 2)
                    .build();
            try {
                assertTrue(cache.put("key", new byte[] { 1 }));
                final AbstractOffHeapCache.Entry<byte[]> entry = entriesOf(cache).get("key");
                final ReentrantReadWriteLock lifecycleLock = lifecycleLockOf(cache);
                final Future<?> removal;
                final Future<?> closing;
                synchronized (entry) {
                    removal = executor.submit(() -> {
                        removingThread.set(Thread.currentThread());
                        cache.remove("key");
                    });
                    awaitCondition("remove waiting on the entry monitor",
                            () -> removingThread.get() != null && removingThread.get().getState() == Thread.State.BLOCKED);
                    assertFalse(removal.isDone());

                    closing = executor.submit(() -> {
                        closingThread.set(Thread.currentThread());
                        cache.close();
                    });
                    awaitCondition("close waiting for the active removal",
                            () -> closingThread.get() != null && lifecycleLock.hasQueuedThread(closingThread.get()));
                    assertFalse(closing.isDone());
                    assertFalse(storeClosed.get());
                }
                removal.get(5, TimeUnit.SECONDS);
                closing.get(5, TimeUnit.SECONDS);
                assertTrue(storeClosed.get());
                assertFalse(removeCalledAfterClose.get(), "store cleanup must finish before the store is closed");
            } finally {
                executor.shutdownNow();
                cache.close();
            }
        }

        /**
         * Regression coverage for the cancelled-eviction-task GC leak in
         * {@link AbstractOffHeapCache}.
         *
         * <p>Without {@code setRemoveOnCancelPolicy(true)} on the shared scheduled executor, a
         * cancelled {@code scheduleFuture} sits in the executor's task queue until its scheduled fire
         * time, holding a strong reference to the closed cache and preventing GC of its off-heap
         * allocation. The fix enables the policy on the executor so {@code cancel()} purges the task
         * from the queue immediately.
         *
         * <p>This smoke test creates and immediately closes many short-lived off-heap caches in a
         * tight loop. With the fix, cancelled scheduled tasks are purged on close, so memory stays
         * bounded. Without the fix, the executor's queue grows unbounded — each cache's eviction task
         * remains scheduled at its full {@code evictDelay} into the future even after close. The test
         * fails (OOM or excessive time) regress when the fix is reverted.
         */
        @Test
        void repeatedCreateAndCloseDoesNotLeakScheduledTasks() {
            // 200 caches with a 5-minute evictDelay each. Without the cancel-on-purge policy, all 200
            // scheduled tasks would remain in the executor's queue holding cache references after close.
            for (int i = 0; i < 200; i++) {
                final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                        .capacityInMB(16)
                        .evictDelay(5L * 60_000L)
                        .defaultLiveTime(60_000)
                        .defaultMaxIdleTime(60_000)
                        .build();
                try {
                    assertTrue(cache.put("k", "v"));
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        void shutdownHookStillReleasesNativeMemoryIfLoggingFails() throws Exception {
            final Logger logger = mock(Logger.class);
            final IllegalStateException failure = new IllegalStateException("logging already stopped");
            doThrow(failure).when(logger).info("Closing off-heap cache on JVM shutdown");
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            try {
                final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
                hookField.setAccessible(true);
                final Thread hook = (Thread) hookField.get(cache);
                assertSame(failure, assertThrows(IllegalStateException.class, hook::run));
                assertTrue(cache.isClosed());
            } finally {
                cache.close();
            }
        }

        @Test
        void shutdownHookClosesTheCacheAndLateMaintenanceDoesNothing() throws Exception {
            final Logger logger = mock(Logger.class);
            final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
            final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
            hookField.setAccessible(true);
            final Thread hook = (Thread) hookField.get(cache);
            try {
                assertTrue(cache.put("key", new byte[] { 1 }));
                hook.run();
                assertTrue(cache.isClosed());
                verify(logger).info("Closing off-heap cache on JVM shutdown");
                final Method maintenance = AbstractOffHeapCache.class.getDeclaredMethod("runMaintenance");
                maintenance.setAccessible(true);
                assertDoesNotThrow(() -> maintenance.invoke(cache));
                assertTrue(entriesOf(cache).isEmpty());
            } finally {
                cache.close();
            }
        }

    }

    private static ReentrantReadWriteLock lifecycleLockOf(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Field field = AbstractOffHeapCache.class.getDeclaredField("lifecycleLock");
        field.setAccessible(true);
        return (ReentrantReadWriteLock) field.get(cache);
    }

    private static void assertDoesNotScheduleVacation(final AbstractOffHeapCache<?, ?> cache, final Executable operation) throws ReflectiveOperationException {
        final Field finishedField = AbstractOffHeapCache.class.getDeclaredField("lastVacateFinishedNanos");
        finishedField.setAccessible(true);
        final long previousFinish = finishedField.getLong(cache);
        final Field gateField = AbstractOffHeapCache.class.getDeclaredField("vacating");
        gateField.setAccessible(true);
        final AtomicBoolean gate = (AtomicBoolean) gateField.get(cache);

        assertDoesNotThrow(operation);

        // Submission raises the gate before enqueueing; completion publishes its timestamp before
        // clearing the gate. Read in this order to detect both queued and already-finished work.
        assertFalse(gate.get(), "the operation must not enqueue a vacation");
        assertEquals(previousFinish, finishedField.getLong(cache), "the operation must not complete a vacation");
    }

    private static int totalOccupiedSlots(final OffHeapCacheStats stats) {
        int total = 0;
        for (final Map<Integer, Integer> perSegment : stats.occupiedSlots().values()) {
            for (final int cardinality : perSegment.values()) {
                total += cardinality;
            }
        }
        return total;
    }

    // ByteBufferType.byteArrayOf() reads bytes [0, position); build a buffer whose written content
    // (position advanced to the end) is exactly the supplied data so it round-trips through the cache.
    private static ByteBuffer bufferOf(final byte[] data) {
        final ByteBuffer bb = ByteBuffer.allocate(data.length);
        bb.put(data);
        return bb;
    }

    private static OffHeapStore<String> newInMemoryStore(final Map<String, byte[]> backing) {
        return new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };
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

    /** {@link #newIdentityStore} whose {@code remove} throws a {@link StoreError} for keys matching {@code failRemoval}. */
    private static OffHeapStore<Object> newIdentityStoreFailingRemovalOf(final Map<Object, byte[]> backing,
            final java.util.function.Predicate<Object> failRemoval) {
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

    /** An Error a store throws; {@code free} lets it propagate, unlike a store Exception. */
    private static final class StoreError extends Error {
        private static final long serialVersionUID = 1L;

        StoreError(final String message) {
            super(message);
        }
    }

    /** A store keyed by identity, so colliding test keys do not exercise the backing map's own hashing. */
    private static OffHeapStore<Object> newIdentityStore(final Map<Object, byte[]> backing) {
        return new OffHeapStore<>() {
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
                return backing.remove(key) != null;
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static <K, V> ConcurrentHashMap<K, AbstractOffHeapCache.Entry<V>> entriesOf(final AbstractOffHeapCache<K, V> cache)
            throws ReflectiveOperationException {
        final Field entriesField = AbstractOffHeapCache.class.getDeclaredField("entries");
        entriesField.setAccessible(true);
        return (ConcurrentHashMap<K, AbstractOffHeapCache.Entry<V>>) entriesField.get(cache);
    }

    /**
     * Rebuilds a disk-backed entry that a disk-only {@code storeSelector} produced as if default
     * routing had spilled it (same type, size, and ActivityPrint; {@code diskOnly == false}). A
     * selector-routed disk-only value is never promoted, so promotion tests put through a disk-only
     * selector (the simplest way to get a disk entry) and then call this. Call right after the put,
     * before arming any key/store failure, and before holding references to the old Entry.
     */
    static <K> void markSpilled(final AbstractOffHeapCache<K, ?> cache, final K key) {
        try {
            markSpilledEntry(entriesOf(cache), key);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private static <K, V> void markSpilledEntry(final ConcurrentHashMap<K, AbstractOffHeapCache.Entry<V>> entries, final K key) {
        entries.computeIfPresent(key, (k, entry) -> {
            assertFalse(entry.isMemory(), "markSpilled expects a disk-backed entry");
            assertTrue(entry.diskOnly, "markSpilled expects an entry routed disk-only by the storeSelector");
            return new AbstractOffHeapCache.Entry<>(entry.type, entry.size, entry.activityPrint, AbstractOffHeapCache.Entry.NO_SLOT, null);
        });
        assertFalse(entries.get(key).diskOnly);
    }

    private static final class GuardedOffHeapCache extends AbstractOffHeapCache<String, byte[]> {
        private final AtomicBoolean deallocated = new AtomicBoolean();
        private final AtomicBoolean copiedAfterDeallocate = new AtomicBoolean();

        GuardedOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, null, false, null, null,
                    LoggerFactory.getLogger(GuardedOffHeapCache.class));
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            deallocated.set(true);
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            if (deallocated.get()) {
                copiedAfterDeallocate.set(true);
                throw new AssertionError("copyToMemory called after deallocate");
            }
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            throw new UnsupportedOperationException();
        }
    }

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

    private static final class ExceptionalHashKey {
        private final AtomicInteger hashCalls = new AtomicInteger();
        private volatile int exceptionalCall = Integer.MAX_VALUE;

        void throwOnHashCall(final int call) {
            hashCalls.set(0);
            exceptionalCall = call;
        }

        @Override
        public int hashCode() {
            if (hashCalls.incrementAndGet() == exceptionalCall) {
                exceptionalCall = Integer.MAX_VALUE;
                throw new IllegalStateException("forced hash failure");
            }

            return 17;
        }
    }

    /** Heap-array fixture with a hook for expiring an entry while promotion copies its bytes. */
    private static final class PromotionCopyOffHeapCache extends AbstractOffHeapCache<String, byte[]> {
        private final byte[] memory = new byte[SEGMENT_SIZE];
        private Runnable duringCopy = () -> {
        };

        PromotionCopyOffHeapCache(final Map<String, byte[]> backing) {
            this(newInMemoryStore(backing), (key, value, size) -> 2, LoggerFactory.getLogger(PromotionCopyOffHeapCache.class));
        }

        PromotionCopyOffHeapCache(final OffHeapStore<String> store, final TriFunction<String, byte[], Integer, Integer> selector, final Logger logger) {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, store, false, (activity, size, elapsed) -> true,
                    selector, logger);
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
            duringCopy.run();
            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }

    private static void setActivityTime(final ActivityPrint activity, final String fieldName, final long value) {
        try {
            final Field field = ActivityPrint.class.getDeclaredField(fieldName);
            field.setAccessible(true);
            field.setLong(activity, value);
        } catch (final ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Stands in for the cache's {@code classesWithEmptySegments}: once armed, the next reclamation's
     * walk over the classes fails (once) with a simulated OutOfMemoryError. The allocator's own steps
     * allocate nothing, so this is the remaining way to make a reclamation fail.
     */
    private static final class FailingReclamationBitSet extends java.util.BitSet {
        volatile boolean armed;

        FailingReclamationBitSet(final java.util.BitSet source) {
            super(Math.max(1, source.size()));
            or(source);
        }

        @Override
        public int nextSetBit(final int fromIndex) {
            if (armed) {
                armed = false;
                throw new OutOfMemoryError("forced reclamation failure");
            }

            return super.nextSetBit(fromIndex);
        }
    }

    /** Replaces the cache's final {@code classesWithEmptySegments} with a disarmed {@link FailingReclamationBitSet} copy. */
    private static FailingReclamationBitSet installFailingReclamation(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Field field = AbstractOffHeapCache.class.getDeclaredField("classesWithEmptySegments");
        field.setAccessible(true);
        final FailingReclamationBitSet failing = new FailingReclamationBitSet((java.util.BitSet) field.get(cache));
        field.set(cache, failing);
        return failing;
    }

    /**
     * Memory-only fixture whose "native" memory is a heap array. {@code deallocate()} poisons the
     * array so any read that races past {@code close()} deserializes garbage instead of the stored
     * value, and {@code copyFromMemory} can park on a latch to hold a read in flight.
     */
    private static final class LatchedReadOffHeapCache extends AbstractOffHeapCache<String, String> {
        final byte[] memory = new byte[SEGMENT_SIZE];
        final AtomicBoolean latchReads = new AtomicBoolean();
        final CountDownLatch readEntered = new CountDownLatch(1);
        final CountDownLatch releaseReads = new CountDownLatch(1);

        LatchedReadOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, (value, output) -> {
                final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                output.write(bytes, 0, bytes.length);
            }, (bytes, type) -> new String(bytes, StandardCharsets.UTF_8), null, false, null, null, LoggerFactory.getLogger(LatchedReadOffHeapCache.class));
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            Arrays.fill(memory, (byte) 0x55);
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            if (latchReads.get()) {
                readEntered.countDown();

                try {
                    releaseReads.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }

    private static void assertMappedByteBufferRoundTrip(final Path directory, final boolean diskOnly) throws Exception {
        for (final boolean useForeignMemory : new boolean[] { false, true }) {
            for (final int size : new int[] { 3, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE + 1 }) {
                final byte[] expected = new byte[size];
                for (int i = 0; i < size; i++) {
                    expected[i] = (byte) (i * 31 + 7);
                }
                final Path file = directory.resolve("mapped-" + useForeignMemory + "-" + size);
                Files.write(file, expected);
                final Map<String, byte[]> backing = new ConcurrentHashMap<>();
                final AbstractOffHeapCache<String, ByteBuffer> cache = useForeignMemory
                        ? ForeignMemoryOffHeapCache.<String, ByteBuffer> builder()
                                .capacityInMB(2)
                                .offHeapStore(newInMemoryStore(backing))
                                .storeSelector((key, value, bytes) -> diskOnly ? 2 : 1)
                                .testerForLoadingItemFromDiskToMemory((activity, bytes, elapsed) -> true)
                                .build()
                        : OffHeapCache.<String, ByteBuffer> builder()
                                .capacityInMB(2)
                                .offHeapStore(newInMemoryStore(backing))
                                .storeSelector((key, value, bytes) -> diskOnly ? 2 : 1)
                                .testerForLoadingItemFromDiskToMemory((activity, bytes, elapsed) -> true)
                                .build();
                try {
                    // A real, read-only file mapping exercises the public subtype without depending
                    // on its hidden implementation class. Closing the arena also proves put copied it.
                    try (Arena arena = Arena.ofConfined();
                         FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
                        final MappedByteBuffer input = (MappedByteBuffer) channel.map(FileChannel.MapMode.READ_ONLY, 0, size, arena).asByteBuffer();
                        input.position(1).mark().position(size);
                        assertTrue(cache.put("mapped", input));
                        if (diskOnly) {
                            markSpilled(cache, "mapped"); // promotable like a default-routed spill
                        }
                        assertEquals(size, input.position());
                        input.reset();
                        assertEquals(1, input.position());
                    }

                    assertEquals(diskOnly ? 1L : 0L, cache.stats().sizeOnDisk());
                    // Buffer values preserve content, not the mapped subtype or original mapping.
                    final ByteBuffer first = cache.getOrNull("mapped");
                    assertHeapBufferContent(expected, first);
                    assertEquals(0L, cache.stats().sizeOnDisk(), "a disk read must promote the copied bytes");
                    first.array()[0] = 99;
                    assertHeapBufferContent(expected, cache.getOrNull("mapped"));
                } finally {
                    cache.close();
                }
            }
        }
    }

    private static void assertDirectByteBufferRoundTrip(final boolean diskOnly, final boolean promote) {
        for (final boolean useForeignMemory : new boolean[] { false, true }) {
            for (final boolean readOnly : new boolean[] { false, true }) {
                for (final int size : new int[] { 3, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE + 1 }) {
                    final byte[] expected = new byte[size];
                    for (int i = 0; i < size; i++) {
                        expected[i] = (byte) (i * 31 + 7);
                    }
                    final Map<String, byte[]> backing = new ConcurrentHashMap<>();
                    final AbstractOffHeapCache<String, ByteBuffer> cache = useForeignMemory
                            ? ForeignMemoryOffHeapCache.<String, ByteBuffer> builder()
                                    .capacityInMB(2)
                                    .offHeapStore(newInMemoryStore(backing))
                                    .storeSelector((key, value, bytes) -> diskOnly ? 2 : 1)
                                    .testerForLoadingItemFromDiskToMemory((activity, bytes, elapsed) -> promote)
                                    .build()
                            : OffHeapCache.<String, ByteBuffer> builder()
                                    .capacityInMB(2)
                                    .offHeapStore(newInMemoryStore(backing))
                                    .storeSelector((key, value, bytes) -> diskOnly ? 2 : 1)
                                    .testerForLoadingItemFromDiskToMemory((activity, bytes, elapsed) -> promote)
                                    .build();
                    try {
                        // Ordinary direct buffers share the mapped-buffer superclass on this JDK.
                        // They must still read back on the heap without a native allocation per get.
                        final ByteBuffer writable = ByteBuffer.allocateDirect(size).put(expected);
                        final ByteBuffer input = readOnly ? writable.asReadOnlyBuffer() : writable;
                        input.position(1).mark().position(size);
                        assertTrue(cache.put("direct", input));
                        if (diskOnly) {
                            markSpilled(cache, "direct"); // promotable like a default-routed spill
                        }
                        assertEquals(size, input.position());
                        assertEquals(size, input.limit());
                        input.reset();
                        assertEquals(1, input.position());
                        writable.put(0, (byte) 99);

                        assertEquals(diskOnly ? 1L : 0L, cache.stats().sizeOnDisk());
                        final ByteBuffer first = cache.getOrNull("direct");
                        assertHeapBufferContent(expected, first);
                        assertEquals(diskOnly && !promote ? 1L : 0L, cache.stats().sizeOnDisk());
                        first.array()[0] = 99;
                        assertHeapBufferContent(expected, cache.getOrNull("direct"));
                    } finally {
                        cache.close();
                    }
                }
            }
        }
    }

    private static void assertHeapBufferContent(final byte[] expected, final ByteBuffer result) {
        assertNotNull(result);
        assertFalse(result.isDirect(), "buffer reads must not allocate direct memory");
        assertFalse(result.isReadOnly());
        assertTrue(result.hasArray());
        assertEquals(expected.length, result.position());
        assertEquals(expected.length, result.limit());
        assertArrayEquals(expected, result.array());
        assertArrayEquals(expected, ByteBufferType.byteArrayOf(result));
    }

    private static void assertPromotionDoesNotReviveEntry(final String expiryField) throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(backing);
        try {
            assertTrue(cache.put("key", new byte[] { 1, 2, 3 }));
            markSpilled(cache, "key"); // promotable like a default-routed spill
            final ActivityPrint original = entriesOf(cache).get("key").activityPrint;
            // Advance the entry's elapsed time at the native-copy boundary without wall-clock sleeps.
            cache.duringCopy = () -> setActivityTime(original, expiryField, 0L);

            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("key"), "the read began while the entry was live");
            assertFalse(cache.containsKey("key"), "promotion must not give the expired entry a fresh clock");
            assertEquals(1L, cache.stats().sizeOnDisk(), "an expired promotion must retain the original disk mapping until cleanup");
            assertEquals(0L, cache.stats().occupiedMemory());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "abandoned promotion slots must be released and reclaimed");
            assertNull(cache.getOrNull("key"));
            assertEquals(0, cache.size());
            assertEquals(1L, cache.stats().evictionCountFromDisk());
            assertTrue(backing.isEmpty());
        } finally {
            cache.close();
        }
    }

    private static void assertMaintenancePassSurvivesAndKeepsSweeping(final Throwable failure) throws InterruptedException {
        final OffHeapCache<ThrowingHashKey, byte[]> cache = OffHeapCache.<ThrowingHashKey, byte[]> builder().capacityInMB(1).evictDelay(50).build();
        try {
            final ThrowingHashKey key = new ThrowingHashKey();
            // Long enough that no pass can sweep the entry before the failure is armed.
            assertTrue(cache.put(key, new byte[] { 1 }, 200, 0));

            // A pass hashes only an expired entry: the next hashCode call comes from the sweep's
            // removeIfCurrent -> entries.computeIfPresent.
            key.throwOnNextHashCalls(1, failure);

            awaitCondition("maintenance to record the eviction", () -> cache.stats().evictionCount() >= 1);

            assertEquals(0, key.remainingFailures(), "a maintenance pass must have hit the armed failure");
            assertEquals(0, cache.size(), "the maintenance task must survive the failure and sweep the expired entry on a later pass");
            assertEquals(1L, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    /** Map-backed store whose {@code remove} throws {@code failure} (undeclared if checked) while {@code failingRemoves} is positive. */
    private static OffHeapStore<String> newRemoveFailingStore(final Map<String, byte[]> backing, final AtomicInteger failingRemoves, final Throwable failure) {
        return new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                if (failingRemoves.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
                    throw AbstractOffHeapCacheTest.<RuntimeException> sneakyThrow(failure);
                }

                return backing.remove(key) != null;
            }
        };
    }

    /** Throws {@code failure} unchanged; a checked one escapes without being declared. */
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T sneakyThrow(final Throwable failure) throws T {
        throw (T) failure;
    }

    /** Key whose {@code hashCode} can be armed to throw a given throwable (undeclared if checked) a set number of times. */
    private static final class ThrowingHashKey {
        private final AtomicInteger remainingFailures = new AtomicInteger();
        private volatile Throwable failure;

        void throwOnNextHashCalls(final int count, final Throwable failure) {
            this.failure = failure;
            remainingFailures.set(count);
        }

        int remainingFailures() {
            return remainingFailures.get();
        }

        @Override
        public int hashCode() {
            if (remainingFailures.getAndUpdate(n -> n > 0 ? n - 1 : 0) > 0) {
                throw AbstractOffHeapCacheTest.<RuntimeException> sneakyThrow(failure);
            }

            return 31;
        }
    }

    /**
     * Key whose instances all share one hash (and thus one map bin) and are {@code Comparable}, so the
     * map compares them when it treeifies or searches that bin. After the allowed number of
     * comparisons, {@code compareTo} throws; alternatively, only one numbered comparison throws.
     *
     * <p>The tests using it depend on JDK 25 {@code ConcurrentHashMap} internals: a bin is treeified
     * at 8 nodes once the table has 64 bins, and a tree-bin lookup makes the same comparisons as the
     * search that precedes a compute's remapping function, while the tree insertion after it compares
     * again. If a later JDK changes that, their precondition assertions ("must eventually be
     * treeified", "must have been treeified") fail with an explicit message rather than passing vacuously.
     */
    private static final class CollidingComparableKey implements Comparable<CollidingComparableKey> {
        private final int id;
        private final AtomicInteger comparisons = new AtomicInteger();
        private volatile int allowedComparisons;
        private volatile int failingComparison;
        private volatile boolean failHashCode;
        private volatile int checkedFromComparison;

        CollidingComparableKey(final int id, final int allowedComparisons) {
            this.id = id;
            this.allowedComparisons = allowedComparisons;
        }

        int comparisons() {
            return comparisons.get();
        }

        /** Resets the comparison count and allows {@code count} further comparisons. */
        void allowComparisons(final int count) {
            comparisons.set(0);
            allowedComparisons = count;
            failingComparison = 0;
            checkedFromComparison = 0;
        }

        /** From the {@code number}-th comparison on (counted since the last reset), a failure is an undeclared checked exception. */
        void throwCheckedFrom(final int number) {
            checkedFromComparison = number;
        }

        /** Resets the comparison count and fails only the {@code number}-th comparison from now. */
        void failOnlyComparison(final int number) {
            allowComparisons(Integer.MAX_VALUE);
            failingComparison = number;
        }

        /** Makes {@code hashCode} throw, so any map lookup of this key fails before it compares. */
        void failHashCode(final boolean fail) {
            failHashCode = fail;
        }

        @Override
        public int compareTo(final CollidingComparableKey other) {
            final int number = comparisons.incrementAndGet();

            if (number > allowedComparisons || number == failingComparison) {
                if (checkedFromComparison > 0 && number >= checkedFromComparison) {
                    throw AbstractOffHeapCacheTest.<RuntimeException> sneakyThrow(new IOException("forced checked compareTo failure"));
                }

                throw new IllegalStateException("forced compareTo failure");
            }

            return Integer.compare(id, other.id);
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final CollidingComparableKey other && other.id == id;
        }

        @Override
        public int hashCode() {
            if (failHashCode) {
                throw new IllegalStateException("forced hashCode failure");
            }

            return 42;
        }
    }

    /**
     * Heap-array fixture over {@code Object} keys whose logger can be observed, and whose next
     * native-memory write can first run a one-shot hook.
     */
    private static class HeapOffHeapCache extends AbstractOffHeapCache<Object, byte[]> {
        private final byte[] memory = new byte[SEGMENT_SIZE];
        private final AtomicReference<Runnable> beforeNextCopy = new AtomicReference<>();

        HeapOffHeapCache(final Logger logger) {
            this(logger, null);
        }

        HeapOffHeapCache(final Logger logger, final OffHeapStore<Object> store) {
            this(logger, store, store == null ? null : (key, value, size) -> 2);
        }

        HeapOffHeapCache(final Logger logger, final OffHeapStore<Object> store, final TriFunction<Object, byte[], Integer, Integer> selector) {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, store, false, null, selector, logger);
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
            final Runnable hook = beforeNextCopy.getAndSet(null);

            if (hook != null) {
                hook.run();
            }

            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }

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
                } catch (final java.lang.reflect.InvocationTargetException e) {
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

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void closeDetachesCallbacksAndStoreEvenIfStoreShutdownFails(final boolean failClose) {
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        final IllegalStateException failure = new IllegalStateException("store close failed");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        if (failClose) {
            doThrow(failure).when(store).close();
        }
        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .serializer((value, out) -> out.write(value.length()))
                .deserializer((bytes, type) -> "value")
                .storeSelector((key, value, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, time) -> true)
                .offHeapStore(store)
                .build();
        try {
            when(store.remove(any())).thenAnswer(_ -> {
                cache.close(); // A nested close during removal must leave the store attached.
                assertSame(store, cache.offHeapStore);
                return true;
            });
            assertTrue(cache.put("key", "value"));
            if (failClose) {
                assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
            } else {
                cache.close();
            }
            assertReleasedConfiguration(cache);
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
            verify(store).remove("key");
            verify(store).close();
        } finally {
            cache.close();
        }
    }

    private static void assertReleasedConfiguration(final AbstractOffHeapCache<?, ?> cache) {
        assertNull(cache.serializer);
        assertNull(cache.deserializer);
        assertNull(cache.offHeapStore);
        assertNull(cache.storeSelector);
        assertNull(cache.testerForLoadingItemFromDiskToMemory);
    }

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
    void closeRunsDeallocateAndStoreCloseWhenEarlierCleanupThrowsSneakyCheckedException() {
        final AtomicBoolean deallocated = new AtomicBoolean();
        final AtomicBoolean storeClosed = new AtomicBoolean();
        final java.io.IOException sneaky = new java.io.IOException("sneaky checked failure");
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
                sneakyThrow(sneaky);
                return false;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };

        final AbstractOffHeapCache<Object, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, (k, v, s) -> 2,
                com.landawn.abacus.logging.LoggerFactory.getLogger(AbstractOffHeapCacheTest.class)) {
            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
                deallocated.set(true);
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            }
        };

        assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
        // free() logs checked Exception from store.remove; trigger a sneaky-thrown checked exception from deallocate instead
        // and verify store.close() still runs and the checked exception propagates intact.
        cache.close();
        assertTrue(deallocated.get());
        assertTrue(storeClosed.get());

        final AtomicBoolean storeClosedOnSneakyDeallocate = new AtomicBoolean();
        final OffHeapStore<Object> store2 = new OffHeapStore<>() {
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
                return false;
            }

            @Override
            public void close() {
                storeClosedOnSneakyDeallocate.set(true);
            }
        };
        final AbstractOffHeapCache<Object, byte[]> cache2 = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store2, false, null, null,
                com.landawn.abacus.logging.LoggerFactory.getLogger(AbstractOffHeapCacheTest.class)) {
            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
                sneakyThrow(sneaky);
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            }
        };

        final Throwable thrown = assertThrows(java.io.IOException.class, cache2::close);
        assertSame(sneaky, thrown);
        assertTrue(storeClosedOnSneakyDeallocate.get(), "offHeapStore.close() must still run after a sneaky checked exception from deallocate()");
    }

    @Test
    void statsDoesNotSilentlyClampOverflowedEvictionCountFromDisk() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        try {
            final Field counter = AbstractOffHeapCache.class.getDeclaredField("evictionCountFromDisk");
            counter.setAccessible(true);
            ((AtomicLong) counter.get(cache)).set(-1L);

            assertThrows(IllegalArgumentException.class, cache::stats);
        } finally {
            cache.close();
        }
    }

    @Test
    void heapBackedByteBufferRoundTripsWithoutAliasingCallerMutation() {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return disk.remove(key) != null;
            }
        };

        final OffHeapCache<String, java.nio.ByteBuffer> cache = OffHeapCache.<String, java.nio.ByteBuffer> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, s) -> "disk".equals(k) ? 2 : 1)
                .build();

        try {
            final byte[] backing = { 0, 10, 20, 30, 40, 0 };
            final java.nio.ByteBuffer slice = java.nio.ByteBuffer.wrap(backing, 1, 4).slice();
            slice.position(4);

            assertTrue(cache.put("mem", slice));
            assertTrue(cache.put("disk", slice));

            // Mutate caller's backing array after put; neither memory nor disk tier may be affected.
            java.util.Arrays.fill(backing, (byte) 99);

            final java.nio.ByteBuffer fromMem = cache.getOrNull("mem");
            final java.nio.ByteBuffer fromDisk = cache.getOrNull("disk");
            assertEquals(4, fromMem.position());
            assertEquals(4, fromDisk.position());
            fromMem.flip();
            fromDisk.flip();
            final byte[] memBytes = new byte[4];
            final byte[] diskBytes = new byte[4];
            fromMem.get(memBytes);
            fromDisk.get(diskBytes);
            assertArrayEquals(new byte[] { 10, 20, 30, 40 }, memBytes);
            assertArrayEquals(new byte[] { 10, 20, 30, 40 }, diskBytes);
        } finally {
            cache.close();
        }
    }

    private static Method putToDiskMethod() throws ReflectiveOperationException {
        final Method method = AbstractOffHeapCache.class.getDeclaredMethod("putToDisk", Object.class, Type.class, byte[].class, long.class, long.class,
                boolean.class);
        method.setAccessible(true);
        return method;
    }

    @Test
    void putToDiskFailureDuringEntryCreationCleansUpStoreBytesAndPreservesPriorMemoryEntry() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return disk.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).offHeapStore(store).build();

        try {
            final Method putToDisk = putToDiskMethod();
            final com.landawn.abacus.type.Type<byte[]> byteArrayType = com.landawn.abacus.type.Type.of(byte[].class);

            // Case 1: old == null, timedStorePut writes bytes, then Entry creation fails (liveTime=0 -> ActivityPrint throws IAE).
            final java.lang.reflect.InvocationTargetException freshFailure = assertThrows(java.lang.reflect.InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "fresh", byteArrayType, new byte[] { 1, 2, 3 }, 0L, 60_000L, false));
            org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, freshFailure.getCause());
            assertFalse(disk.containsKey("fresh"), "orphaned store bytes must be removed when Entry creation fails");
            assertEquals(0, cache.size());

            // Case 2: old is memory-backed; Entry creation failure must keep old intact and remove newly written store bytes.
            final byte[] priorValue = { 9, 8, 7 };
            assertTrue(cache.put("existing", priorValue));
            final java.lang.reflect.InvocationTargetException replaceFailure = assertThrows(java.lang.reflect.InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "existing", byteArrayType, new byte[] { 4, 5, 6 }, 0L, 60_000L, false));
            org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, replaceFailure.getCause());
            assertFalse(disk.containsKey("existing"), "orphaned replacement store bytes must be removed");
            assertArrayEquals(priorValue, cache.getOrNull("existing"), "prior memory entry must remain intact");
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: when the prior entry is disk-backed, the store write overwrites its bytes before
     * the replacement Entry is built. A failure there used to leave the prior mapped to the NEW
     * bytes: an equal-size read returned the failed put's value, a different-size read threw
     * IllegalStateException on every get. The prior must now be retired together with those bytes.
     */
    @Test
    void putToDiskFailureDuringEntryCreationRetiresOverwrittenDiskBackedPrior() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return disk.remove(key) != null;
            }
        };

        // storeSelector 2 = disk only, so both priors are disk-backed entries.
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, s) -> 2)
                .build();

        try {
            assertTrue(cache.put("sameSize", new byte[] { 1, 2, 3 }));
            assertTrue(cache.put("otherSize", new byte[] { 1, 2, 3, 4 }));
            assertEquals(2, cache.size());
            assertEquals(2L, cache.stats().sizeOnDisk());

            final Method putToDisk = putToDiskMethod();
            final com.landawn.abacus.type.Type<byte[]> byteArrayType = com.landawn.abacus.type.Type.of(byte[].class);

            for (final String key : List.of("sameSize", "otherSize")) {
                // liveTime=0 makes Entry creation throw AFTER the store write has overwritten the prior's bytes.
                final java.lang.reflect.InvocationTargetException failure = assertThrows(java.lang.reflect.InvocationTargetException.class,
                        () -> putToDisk.invoke(cache, key, byteArrayType, new byte[] { 7, 7, 7 }, 0L, 60_000L, false));
                org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, failure.getCause(),
                        "the original failure must propagate unchanged: " + key);

                assertFalse(disk.containsKey(key), "the overwritten store bytes must be removed: " + key);
                assertNull(cache.getOrNull(key), "the key must read as a miss, never as the failed value or a size mismatch: " + key);
            }

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(0, cache.size(), "both retired priors must leave the entry count");
            assertEquals(0L, stats.sizeOnDisk());
            assertEquals(0L, stats.dataSizeOnDisk());
            assertEquals(0L, stats.evictionCount(), "retirement after a failed put is a removal, not an eviction");

            // The key is fully reusable afterwards.
            assertTrue(cache.put("otherSize", new byte[] { 5, 6 }));
            assertArrayEquals(new byte[] { 5, 6 }, cache.getOrNull("otherSize"));
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: when retiring a disk-backed prior whose bytes a failed replacement already
     * overwrote, a store remove that throws an Error used to leave the prior mapped to the NEW
     * bytes. The prior must still be retired (a miss), the bytes left to the orphaned-key retry,
     * and both failures reported (the original as primary, the store Error suppressed).
     */
    @Test
    void putToDiskRetirementStillRetiresPriorWhenStoreRemoveThrowsError() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicBoolean failRemove = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                if (failRemove.get()) {
                    throw new AssertionError("simulated store Error");
                }
                return disk.remove(key) != null;
            }
        };

        final Logger logger = mock(Logger.class);
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(store, (key, value, size) -> 2, logger);

        try {
            final Field threshold = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            threshold.setAccessible(true);
            threshold.setInt(cache, 1);
            assertTrue(cache.put("sameSize", new byte[] { 1, 2, 3 }));
            assertTrue(cache.put("otherSize", new byte[] { 1, 2, 3, 4 }));

            final Method putToDisk = putToDiskMethod();
            final com.landawn.abacus.type.Type<byte[]> byteArrayType = com.landawn.abacus.type.Type.of(byte[].class);

            failRemove.set(true);

            for (final String key : List.of("sameSize", "otherSize")) {
                // liveTime=0 makes Entry creation throw AFTER the store write has overwritten the prior's bytes.
                final java.lang.reflect.InvocationTargetException failure = assertThrows(java.lang.reflect.InvocationTargetException.class,
                        () -> putToDisk.invoke(cache, key, byteArrayType, new byte[] { 7, 7, 7 }, 0L, 60_000L, true));
                org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, failure.getCause(), key);
                assertTrue(java.util.Arrays.stream(failure.getCause().getSuppressed()).anyMatch(s -> "simulated store Error".equals(s.getMessage())),
                        "the store Error must be attached to the original failure: " + key);

                assertNull(cache.getOrNull(key), "the prior must be retired even though the store could not remove its bytes: " + key);
                assertTrue(disk.containsKey(key), "the unremovable bytes stay in the store for now: " + key);
            }

            verify(logger).warn(startsWith("1 off-heap cache keys have orphaned"));
            verify(logger).warn(startsWith("2 off-heap cache keys have orphaned"));
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());

            // The recorded keys are retried by the next clear() once the store works again.
            failRemove.set(false);
            cache.clear();
            assertTrue(disk.isEmpty(), "clear() must remove the orphaned bytes: " + disk.keySet());
        } finally {
            failRemove.set(false);
            cache.close();
        }
    }

    /**
     * Regression: the store-free fallback used to record the orphaned key BEFORE retiring the prior,
     * in one step, so a failure while recording (an OOM growing the set) skipped the retirement and
     * left the prior mapped to the failed put's bytes. Retirement must succeed on its own; the worst
     * case is store bytes the cache no longer tracks.
     */
    @Test
    void putToDiskRetirementSucceedsEvenWhenRecordingTheOrphanedKeyFails() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicBoolean failRemove = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                if (failRemove.get()) {
                    throw new AssertionError("simulated store Error");
                }
                return disk.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, s) -> 2)
                .build();

        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));

            // Recording an orphaned key now fails as well.
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new java.util.HashSet<String>() {
                @Override
                public boolean add(final String key) {
                    throw new OutOfMemoryError("simulated orphan-set growth OOM");
                }
            });

            final Method putToDisk = putToDiskMethod();
            failRemove.set(true);

            final java.lang.reflect.InvocationTargetException failure = assertThrows(java.lang.reflect.InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "k", com.landawn.abacus.type.Type.of(byte[].class), new byte[] { 7, 7, 7 }, 0L, 60_000L, true));
            org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            final List<String> suppressed = java.util.Arrays.stream(failure.getCause().getSuppressed()).map(Throwable::getMessage).toList();
            assertTrue(suppressed.contains("simulated store Error") && suppressed.contains("simulated orphan-set growth OOM"), suppressed.toString());

            assertNull(cache.getOrNull("k"), "the prior must be retired even though neither the store nor the orphan record worked");
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());
        } finally {
            failRemove.set(false);
            cache.close();
        }
    }

    /**
     * Regression: with no prior mapping, a failed disk put whose cleanup could neither remove the
     * written store bytes nor record their key lost the store's own error: the bookkeeping failure
     * replaced it before it could be attached to the put's failure. The store error must now reach
     * the put's failure, carrying the bookkeeping failure as suppressed.
     */
    @Test
    void failedFreshDiskPutKeepsTheStoreErrorWhenRecordingTheOrphanedKeyAlsoFails() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicBoolean failRemove = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                if (failRemove.get()) {
                    throw new AssertionError("simulated store Error");
                }
                return disk.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, s) -> 2)
                .build();

        try {
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new java.util.HashSet<String>() {
                @Override
                public boolean add(final String key) {
                    throw new OutOfMemoryError("simulated orphan-set growth OOM");
                }
            });

            final Method putToDisk = putToDiskMethod();
            failRemove.set(true);

            // A zero live time makes the entry creation throw after the store write succeeded.
            final java.lang.reflect.InvocationTargetException failure = assertThrows(java.lang.reflect.InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "fresh", com.landawn.abacus.type.Type.of(byte[].class), new byte[] { 7, 7, 7 }, 0L, 60_000L, true));
            org.junit.jupiter.api.Assertions.assertInstanceOf(IllegalArgumentException.class, failure.getCause());

            final Throwable[] suppressed = failure.getCause().getSuppressed();
            assertEquals(1, suppressed.length, java.util.Arrays.toString(suppressed));
            assertEquals("simulated store Error", suppressed[0].getMessage(), "the store's own error must not be replaced");
            assertEquals(List.of("simulated orphan-set growth OOM"),
                    java.util.Arrays.stream(suppressed[0].getSuppressed()).map(Throwable::getMessage).toList());
            assertEquals(0, cache.size());
        } finally {
            failRemove.set(false);
            cache.close();
        }
    }

    /**
     * Regression: the vacate pass swept expired DISK entries as well, so under memory pressure it
     * first waited on {@code OffHeapStore.remove} (disk I/O) for entries whose removal frees no
     * native memory. It now sweeps only memory entries; expired disk entries are left to the
     * maintenance pass or to their next read.
     */
    @Test
    void vacateSweepLeavesExpiredDiskEntriesToMaintenanceAndReads() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final java.util.concurrent.atomic.AtomicInteger storeRemovals = new java.util.concurrent.atomic.AtomicInteger();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                storeRemovals.incrementAndGet();
                return disk.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((key, value, size) -> key.startsWith("disk") ? 2 : 1) // memory puts never spill
                .build();
        try {
            assertTrue(cache.put("disk", new byte[] { 1 }, 10_000L, 10_000L));
            setActivityTime(entriesOf(cache).get("disk").activityPrint, "createdTime", 0L);

            // 128 expired 8192-byte values fill the single segment.
            for (int i = 0; i < 128; i++) {
                assertTrue(cache.put("exp-" + i, new byte[8192], 10_000L, 10_000L));
                setActivityTime(entriesOf(cache).get("exp-" + i).activityPrint, "createdTime", 0L);
            }

            assertFalse(cache.put("trigger", new byte[8192]), "memory is full and this key is memory-only: the put fails and schedules a vacate");
            awaitCondition("expired memory entries swept by vacate", () -> cache.size() == 1);
            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacation gate released", () -> !vacating.get());

            assertEquals(0, storeRemovals.get(), "the vacate pass must not touch the store");
            assertEquals(1L, cache.stats().sizeOnDisk(), "the expired disk entry stays mapped until maintenance or a read");

            assertNull(cache.getOrNull("disk"), "an expired entry reads as a miss");
            assertEquals(0, cache.size());
            assertEquals(1, storeRemovals.get());
            assertTrue(cache.put("trigger", new byte[8192]));
        } finally {
            cache.close();
        }
    }

    /**
     * vacate() checks the debounce, then wins the single-flight gate, then re-checks the debounce:
     * another pass may finish (stamping lastVacateFinishedNanos and releasing the gate) in between.
     * The re-check must release the gate on the calling thread and schedule nothing. The clock seam
     * simulates that pass finishing exactly between the two reads.
     */
    /**
     * Regression: promotion used to ignore the storeSelector, so a value routed disk-only (2) was
     * pulled into memory by the first read the promotion predicate accepted. The put-time routing
     * decision must now be honored (the predicate is not even consulted), while a value that
     * reached disk through default routing (0, memory full) is still promoted. Uses only the
     * public API, so it exercises the real routing path rather than the markSpilled test helper.
     */
    @Test
    void promotionHonorsDiskOnlyRoutingButStillPromotesDefaultRoutedSpills() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final Map<String, java.util.concurrent.atomic.AtomicInteger> testerCalls = new ConcurrentHashMap<>();
        final Map<Integer, String> keyBySize = new ConcurrentHashMap<>();

        // 1 MB = one segment: the memory-only filler dedicates it to the 64-byte class, so the
        // default-routed 1000-byte value (1024-byte class) finds no segment and spills to disk.
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> {
                    keyBySize.put(size, key);
                    return "filler".equals(key) ? 1 : "pinned".equals(key) ? 2 : 0;
                })
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                    testerCalls.computeIfAbsent(keyBySize.get(size), k -> new java.util.concurrent.atomic.AtomicInteger()).incrementAndGet();
                    return true;
                })
                .build();

        try {
            final byte[] pinned = new byte[2000];
            pinned[0] = 2;
            final byte[] spilled = new byte[1000];
            spilled[0] = 1;

            assertTrue(cache.put("filler", new byte[64]));
            assertTrue(cache.put("pinned", pinned));
            assertTrue(cache.put("spill", spilled));
            assertEquals(2L, cache.stats().sizeOnDisk(), "both values must start on disk");

            // Free the memory so promotion can succeed: the emptied segment is reclaimed on demand.
            cache.remove("filler");

            for (int i = 0; i < 3; i++) {
                assertArrayEquals(pinned, cache.getOrNull("pinned"));
            }

            assertTrue(backing.containsKey("pinned"), "a disk-only value must stay on disk");
            assertEquals(2L, cache.stats().sizeOnDisk(), "no read may promote the disk-only value");
            assertNull(testerCalls.get("pinned"), "the promotion predicate must not be consulted for a disk-only value");

            assertArrayEquals(spilled, cache.getOrNull("spill"));
            assertEquals(1L, cache.stats().sizeOnDisk(), "the default-routed spill must be promoted");
            assertFalse(backing.containsKey("spill"), "promotion retires the spill's disk bytes");
            assertEquals(1, testerCalls.get("spill").get());
            assertArrayEquals(spilled, cache.getOrNull("spill"), "the promoted value reads back from memory");
            assertArrayEquals(pinned, cache.getOrNull("pinned"));
            assertEquals(1L, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
        }
    }

    @Test
    void vacateReCheckReleasesGateWithoutSchedulingWhenAPassFinishesAfterTheDebounceCheck() throws Exception {
        final Field lastFinishedField = AbstractOffHeapCache.class.getDeclaredField("lastVacateFinishedNanos");
        lastFinishedField.setAccessible(true);
        final java.util.concurrent.atomic.AtomicInteger clockReads = new java.util.concurrent.atomic.AtomicInteger();

        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class)) {
            @Override
            long vacateClockNanos() {
                if (clockReads.incrementAndGet() == 2) {
                    // A concurrent pass finishes after the first debounce check passed.
                    try {
                        lastFinishedField.setLong(this, System.nanoTime());
                    } catch (final IllegalAccessException e) {
                        throw new AssertionError(e);
                    }
                }

                return System.nanoTime();
            }
        };

        try {
            for (int i = 0; i < 3; i++) {
                assertTrue(cache.put("key" + i, new byte[100]));
            }

            final Field vacatingField = AbstractOffHeapCache.class.getDeclaredField("vacating");
            vacatingField.setAccessible(true);
            final AtomicBoolean vacating = (AtomicBoolean) vacatingField.get(cache);
            final Method vacate = AbstractOffHeapCache.class.getDeclaredMethod("vacate");
            vacate.setAccessible(true);

            vacate.invoke(cache);

            // Order matters: a scheduled task evicts and stamps the clock BEFORE releasing the gate.
            // So once the gate reads released, either no task ran (all entries intact, exactly the two
            // debounce reads) or one already finished (an eviction and an extra clock read) - never a
            // pass still in flight. Without the re-check this deterministically fails one assertion.
            assertFalse(vacating.get(), "the re-check must release the gate before vacate() returns");
            assertEquals(3, cache.size(), "no vacate task may run after the re-check fails, so nothing may be evicted");
            assertEquals(2, clockReads.get(), "exactly the debounce check and the re-check may read the clock");
            assertEquals(0L, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    @Test
    void concurrentReadsOfHotDiskEntryRunSingleFlightPromotion() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return disk.remove(key) != null;
            }
        };

        final CountDownLatch copyEntered = new CountDownLatch(1);
        final CountDownLatch releaseCopy = new CountDownLatch(1);
        final AtomicInteger promotionCopies = new AtomicInteger();

        final AbstractOffHeapCache<String, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, (ap, size, readMs) -> true, (k, v, s) -> 2,
                com.landawn.abacus.logging.LoggerFactory.getLogger(AbstractOffHeapCacheTest.class)) {
            private final byte[] mem = new byte[SEGMENT_SIZE];

            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
                promotionCopies.incrementAndGet();
                copyEntered.countDown();
                try {
                    assertTrue(releaseCopy.await(5, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                System.arraycopy(srcBytes, srcOffset, mem, (int) startPtr, len);
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
                System.arraycopy(mem, (int) startPtr, bytes, destOffset, len);
            }
        };

        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            assertTrue(cache.put("hot", new byte[] { 1, 2, 3, 4 }));
            markSpilled(cache, "hot"); // promotable like a default-routed spill

            final Future<byte[]> first = pool.submit(() -> cache.getOrNull("hot"));
            assertTrue(copyEntered.await(5, TimeUnit.SECONDS));

            // Second concurrent read while promotion copy is in flight must NOT start a second promotion copy.
            final byte[] second = cache.getOrNull("hot");
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, second);
            assertEquals(1, promotionCopies.get(), "concurrent read must skip duplicate promotion while one is in flight");

            releaseCopy.countDown();
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, first.get(5, TimeUnit.SECONDS));
            assertEquals(0L, cache.stats().sizeOnDisk(), "promoted entry should now reside in memory");
            assertEquals(1, promotionCopies.get());
        } finally {
            releaseCopy.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Regression: a reader paused in the promotion predicate while another reader completed the
     * promotion could still win the (by then released) single-flight flag, then allocate and copy
     * the payload a second time before discovering the mapping had changed. It must now see the
     * disk entry as freed and skip the copy.
     */
    @Test
    void delayedReaderDoesNotCopyAnAlreadyPromotedDiskEntryAgain() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return disk.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                disk.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return disk.remove(key) != null;
            }
        };

        final AtomicInteger testerCalls = new AtomicInteger();
        final CountDownLatch firstReaderInPredicate = new CountDownLatch(1);
        final CountDownLatch releaseFirstReader = new CountDownLatch(1);
        final AtomicInteger promotionCopies = new AtomicInteger();

        final AbstractOffHeapCache<String, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, (ap, size, readMs) -> {
                    if (testerCalls.incrementAndGet() == 1) {
                        // The first reader pauses here, after reading the disk bytes.
                        firstReaderInPredicate.countDown();
                        try {
                            assertTrue(releaseFirstReader.await(5, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return true;
                }, (k, v, s) -> 2, com.landawn.abacus.logging.LoggerFactory.getLogger(AbstractOffHeapCacheTest.class)) {
            private final byte[] mem = new byte[SEGMENT_SIZE];

            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
                promotionCopies.incrementAndGet();
                System.arraycopy(srcBytes, srcOffset, mem, (int) startPtr, len);
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
                System.arraycopy(mem, (int) startPtr, bytes, destOffset, len);
            }
        };

        final ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            assertTrue(cache.put("hot", new byte[] { 1, 2, 3, 4 }));
            markSpilled(cache, "hot"); // promotable like a default-routed spill
            assertEquals(0, promotionCopies.get(), "a disk put copies nothing into native memory");

            final Future<byte[]> delayed = pool.submit(() -> cache.getOrNull("hot"));
            assertTrue(firstReaderInPredicate.await(5, TimeUnit.SECONDS));

            // A second reader promotes the entry completely while the first one is paused.
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, cache.getOrNull("hot"));
            assertEquals(1, promotionCopies.get());
            assertEquals(0L, cache.stats().sizeOnDisk());

            releaseFirstReader.countDown();
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, delayed.get(5, TimeUnit.SECONDS));
            assertEquals(1, promotionCopies.get(), "the delayed reader must not copy an already-promoted entry again");
            assertEquals(Map.of(64, Map.of(0, 1)), cache.stats().occupiedSlots(), "exactly one promoted slot may be occupied");
        } finally {
            releaseFirstReader.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * An OffHeapCache subclass whose next {@link #install(Entry)} call, once armed, throws a simulated
     * {@link OutOfMemoryError} so rollback behavior can be verified without mutating final fields.
     */
    private static final class InstallFailingOffHeapCache<K, V> extends OffHeapCache<K, V> {
        private volatile boolean armed;

        InstallFailingOffHeapCache(final OffHeapStore<K> offHeapStore,
                final com.landawn.abacus.util.function.TriPredicate<ActivityPrint, Integer, Long> promotionTester,
                final com.landawn.abacus.util.function.TriFunction<? super K, ? super V, Integer, Integer> storeSelector) {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, DEFAULT_VACATING_FACTOR, null, null, offHeapStore, false, promotionTester, storeSelector);
        }

        void armNextInstallFailure() {
            armed = true;
        }

        @Override
        void install(final Entry<V> entry) {
            if (armed) {
                armed = false;
                throw new OutOfMemoryError("simulated install OOM");
            }
            super.install(entry);
        }
    }

    /**
     * An OffHeapCache subclass whose next {@link #recordFreeAccounting(Entry, FreeCause)} call, once
     * armed, parks the calling thread right after the old entry is retired (with no entry lock held).
     */
    private static final class ParkingFreeOffHeapCache<K, V> extends OffHeapCache<K, V> {
        final CountDownLatch parked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private volatile boolean armed;

        ParkingFreeOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, DEFAULT_VACATING_FACTOR, null, null, null, false, null, null);
        }

        void parkNextFree() {
            armed = true;
        }

        @Override
        void recordFreeAccounting(final Entry<V> entry, final FreeCause cause) {
            if (armed) {
                armed = false;
                parked.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            super.recordFreeAccounting(entry, cause);
        }
    }

    private static AtomicBoolean vacatingGateOf(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Field vacatingField = AbstractOffHeapCache.class.getDeclaredField("vacating");
        vacatingField.setAccessible(true);
        return (AtomicBoolean) vacatingField.get(cache);
    }

    private static void runMaintenance(final AbstractOffHeapCache<?, ?> cache) throws ReflectiveOperationException {
        final Method maintenance = AbstractOffHeapCache.class.getDeclaredMethod("runMaintenance");
        maintenance.setAccessible(true);
        maintenance.invoke(cache);
    }

    @Test
    void replacementPreservesNewEntryWhenOldSlotReleaseThrows() throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2 }));
            // Clear the old entry's slot bit beforehand so releaseSlotLocked fails (AssertionError under -ea)
            // after free() has already marked old.freed = true and reversed its counters.
            final Field segmentsField = AbstractOffHeapCache.class.getDeclaredField("segments");
            segmentsField.setAccessible(true);
            final AbstractOffHeapCache.Segment[] segments = (AbstractOffHeapCache.Segment[]) segmentsField.get(cache);
            segments[0].slotBits.clear(0);
            segments[0].used = 0;

            assertThrows(AssertionError.class, () -> cache.put("k", new byte[] { 9, 9, 9 }));
            // Replacement entry must still be installed and readable!
            assertArrayEquals(new byte[] { 9, 9, 9 }, cache.getOrNull("k"));
            assertEquals(1, cache.size());
            assertEquals(2L, cache.stats().putCount());
        } finally {
            cache.close();
        }
    }

    /**
     * When re-recording a key aborts the orphan retry, the thrown failure carries that key's removal
     * failure and the first earlier one as suppressed. Like the summary warning, it deliberately keeps
     * no later failures (here the second key's), so thousands of failing keys cannot pile up on what is
     * most likely an OutOfMemoryError.
     */
    @Test
    void abortedOrphanRetryKeepsTheCurrentAndFirstEarlierRemovalFailure() throws Exception {
        final List<String> removalOrder = new java.util.concurrent.CopyOnWriteArrayList<>();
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
            final java.util.Set<String> backing = new java.util.LinkedHashSet<>(List.of("k1", "k2", "k3"));
            final java.util.concurrent.atomic.AtomicInteger adds = new java.util.concurrent.atomic.AtomicInteger();

            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new java.util.AbstractSet<String>() {
                @Override
                public boolean add(final String e) {
                    if (adds.incrementAndGet() == 3) {
                        throw new OutOfMemoryError("simulated OOM re-recording the third failed orphan");
                    }
                    return backing.add(e);
                }

                @Override
                public java.util.Iterator<String> iterator() {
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
            assertEquals(List.of("k1", "k2", "k3"), removalOrder);
            assertEquals(List.of("store remove down: k3", "store remove down: k1"),
                    java.util.Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList());
            assertEquals(java.util.Set.of("k1", "k2", "k3"), backing, "every key stays recorded for the next retry");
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
            final java.util.Set<String> backing = new java.util.LinkedHashSet<>(List.of("k1", "k2", "k3", "k4"));
            final java.util.concurrent.atomic.AtomicInteger adds = new java.util.concurrent.atomic.AtomicInteger();

            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new java.util.AbstractSet<String>() {
                @Override
                public boolean add(final String e) {
                    if (adds.incrementAndGet() == 4) {
                        throw new OutOfMemoryError("simulated OOM re-recording the fourth failed orphan");
                    }
                    return backing.add(e);
                }

                @Override
                public java.util.Iterator<String> iterator() {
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
            assertEquals(List.of("store remove down: k4", "store Error, rethrown for every key", "store remove down: k3"),
                    java.util.Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList());
        } finally {
            failRemovals.set(false); // close() rethrows a store Error for the still-recorded keys
            cache.close();
        }
    }

    @Test
    void retryOrphanedStoreKeysPreservesUnprocessedKeysWhenReRecordingThrows() throws Exception {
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
            final AtomicBoolean failAddOnce = new AtomicBoolean(true);
            final java.util.Set<String> backing = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            backing.add("k1");
            backing.add("k2");

            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new java.util.AbstractSet<String>() {
                @Override
                public boolean add(final String e) {
                    if (failAddOnce.compareAndSet(true, false)) {
                        throw new OutOfMemoryError("simulated OOM re-recording first failed orphan");
                    }
                    return backing.add(e);
                }

                @Override
                public java.util.Iterator<String> iterator() {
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
            assertEquals(2, backing.size(), "both the failing key and remaining unprocessed keys must be preserved in orphanedStoreKeys");
            // Regression: the bookkeeping failure used to reach the caller alone, hiding the store's removal error.
            assertEquals(List.of("store remove down"), java.util.Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(),
                    "the removal failure must be attached to the bookkeeping failure");
        } finally {
            cache.close();
        }
    }

    /**
     * The vacate pass evicts exactly the vacatingFactor share of least-recently-accessed memory
     * entries: with 128 entries accessed at distinct times, the 25 oldest go and no other.
     */
    @Test
    void vacateEvictsExactlyTheLeastRecentlyAccessedShare() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        try {
            // 128 8192-byte entries fill the 1 MB segment; 20% of 128 is 25. Entry i was last read
            // (128 - i) seconds ago, and the order of the puts is the reverse of the access order.
            final long now = System.currentTimeMillis();
            for (int i = 127; i >= 0; i--) {
                assertTrue(cache.put("k" + i, new byte[8192]));
                setActivityTime(entriesOf(cache).get("k" + i).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L);
            }

            assertFalse(cache.put("trigger", new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());

            assertEquals(25L, cache.stats().evictionCount());
            for (int i = 0; i < 128; i++) {
                assertEquals(i >= 25, cache.containsKey("k" + i), "k" + i);
            }
        } finally {
            cache.close();
        }
    }

    /**
     * Ties at the selection threshold: with every entry last accessed in the same millisecond, the
     * pass still evicts exactly the share, not every entry at the threshold.
     */
    @Test
    void vacateEvictsExactlyTheShareWhenAccessTimesTie() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        try {
            final long sameMillisecond = System.currentTimeMillis() - 5_000L;
            for (int i = 0; i < 128; i++) {
                assertTrue(cache.put("k" + i, new byte[8192]));
                setActivityTime(entriesOf(cache).get("k" + i).activityPrint, "lastAccessTime", sameMillisecond);
            }
            // Two entries older than the rest are always among the victims.
            setActivityTime(entriesOf(cache).get("k7").activityPrint, "lastAccessTime", sameMillisecond - 2_000L);
            setActivityTime(entriesOf(cache).get("k70").activityPrint, "lastAccessTime", sameMillisecond - 1_000L);

            assertFalse(cache.put("trigger", new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());

            assertEquals(25L, cache.stats().evictionCount());
            assertEquals(103, cache.size());
            assertFalse(cache.containsKey("k7"));
            assertFalse(cache.containsKey("k70"));
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: when the vacate pass's expiry sweep freed part of the vacatingFactor share but not
     * all of it, the pass still evicted a full share of the entries left, ignoring what the sweep
     * freed: with 25 expired entries of 128, it swept those 25 and then evicted 20 live ones. The
     * expired entries now count toward the share.
     */
    @ParameterizedTest
    @ValueSource(ints = { 24, 25 })
    void vacateCountsSweptExpiredEntriesTowardItsShare(final int expired) throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        try {
            // A full segment has 128 slots. The 20% target is 25 entries, so a sweep can fall one short.
            for (int i = 0; i < expired; i++) {
                assertTrue(cache.put("exp-" + i, new byte[8192], 10_000L, 10_000L));
                setActivityTime(entriesOf(cache).get("exp-" + i).activityPrint, "createdTime", 0L);
            }
            for (int i = 0; i < 128 - expired; i++) {
                assertTrue(cache.put("live-" + i, new byte[8192], 600_000L, 600_000L));
            }

            final AbstractOffHeapCache.Entry<byte[]> survivor = entriesOf(cache).get("live-0");
            if (expired < 25) {
                setActivityTime(entriesOf(cache).get("live-103").activityPrint, "lastAccessTime", System.currentTimeMillis() - 20_000);
            }
            final ActivityPrint activity = Mockito.spy(survivor.activityPrint);
            setEntryActivityPrint(survivor, activity);
            assertFalse(cache.put("trigger", new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());

            if (expired == 25) {
                verify(activity, Mockito.never()).getAccessCount(); // No candidate snapshot once expiry meets the target.
            } else {
                assertFalse(cache.containsKey("live-103"), "only the oldest live entry should fill the shortfall");
            }
            assertEquals(25L, cache.stats().evictionCount());
            assertEquals(103, cache.size());
            for (int i = 0; i < 103; i++) {
                assertNotNull(cache.getOrNull("live-" + i), "live entry must be preserved: live-" + i);
            }
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: the vacate pass's median-of-three quickselect took O(N^2) on adversarial access
     * orders, e.g. two ascending runs (two loaders filling two key ranges at once): 16 s for 100,000
     * candidates, while holding the lifecycle read lock. Past a depth limit it now sorts the remaining
     * range. The selection must stay correct for every order.
     */
    @Test
    void evictionCandidateSelectionStaysFastAndCorrectOnAdversarialAccessOrders() {
        final int n = 200_000;
        final int k = n / 5;
        final java.util.Random random = new java.util.Random(42);
        final Map<String, java.util.function.IntToLongFunction> orders = new java.util.LinkedHashMap<>();
        orders.put("two ascending halves", i -> i < n / 2 ? i : i - n / 2);
        orders.put("two ascending halves with millisecond plateaus", i -> (i < n / 2 ? i : i - n / 2) / 20);
        orders.put("organ pipe", i -> i < n / 2 ? i : n - i);
        orders.put("ascending", i -> i);
        orders.put("descending", i -> n - i);
        orders.put("all equal", i -> 7L);
        orders.put("random", i -> random.nextInt(1_000_000));

        for (final Map.Entry<String, java.util.function.IntToLongFunction> order : orders.entrySet()) {
            final long[] accessTimes = new long[n];
            for (int i = 0; i < n; i++) {
                accessTimes[i] = order.getValue().applyAsLong(i);
            }
            final long[] sorted = accessTimes.clone();
            java.util.Arrays.sort(sorted);

            org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(5),
                    () -> AbstractOffHeapCache.selectSmallest(accessTimes, n, k), order.getKey());

            assertEquals(sorted[k - 1], accessTimes[k - 1], () -> order.getKey() + ": the k-th smallest must end up at index k - 1");
            for (int i = 0; i < k; i++) {
                assertTrue(accessTimes[i] <= accessTimes[k - 1], order.getKey());
            }
            for (int i = k; i < n; i++) {
                assertTrue(accessTimes[i] >= accessTimes[k - 1], order.getKey());
            }
            java.util.Arrays.sort(accessTimes);
            assertArrayEquals(sorted, accessTimes, () -> order.getKey() + ": the selection must only permute the values");
        }
    }

    /**
     * Regression: replacing puts and the promotion retired the prior entry before accounting for its
     * replacement, so an OutOfMemoryError growing a counter in install() (the only way it fails)
     * aborted the put with the prior already freed: the key read as a miss, and a promoted disk
     * entry's store bytes were gone. The replacement is now accounted for first.
     */
    @Test
    void installFailureDuringReplacementKeepsThePriorEntry() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(newInMemoryStore(backing), null,
                (key, value, size) -> size > 4 ? 2 : 0); // larger values go to disk
        try {
            // A memory put replacing a memory entry.
            assertTrue(cache.put("memory", new byte[] { 1 }));
            cache.armNextInstallFailure();
            assertThrows(OutOfMemoryError.class, () -> cache.put("memory", new byte[] { 2 }));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("memory"), "the prior entry must survive");

            // A disk put replacing a memory entry.
            assertTrue(cache.put("disk", new byte[] { 3 }));
            cache.armNextInstallFailure();
            assertThrows(OutOfMemoryError.class, () -> cache.put("disk", new byte[] { 4, 4, 4, 4, 4, 4 }));
            assertArrayEquals(new byte[] { 3 }, cache.getOrNull("disk"), "the prior entry must survive");
            assertFalse(backing.containsKey("disk"), "the failed put's store bytes must be removed");

            assertEquals(2, cache.size());
            assertEquals(2L, cache.stats().dataSize(), "the counters must not drift");
        } finally {
            cache.close();
        }
    }

    /** As above, for the promotion of a disk entry into memory. */
    @Test
    void installFailureDuringPromotionKeepsTheDiskEntry() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(newInMemoryStore(backing), (activity, size, elapsed) -> true,
                (key, value, size) -> 2);
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
            markSpilled(cache, "k"); // promotable like a default-routed spill

            cache.armNextInstallFailure();
            assertThrows(OutOfMemoryError.class, () -> cache.getOrNull("k"));
            assertTrue(backing.containsKey("k"), "the disk entry's store bytes must survive the failed promotion");
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertTrue(cache.stats().occupiedSlots().values().stream().allMatch(segment -> segment.values().stream().allMatch(used -> used == 0)),
                    "the failed promotion must release its slots");

            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"));
            assertEquals(1, cache.size());
            assertEquals(3L, cache.stats().dataSize());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void failedDiskRetirementRollsBackAReplacementOrPromotion(final boolean promotion) throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final StoreError failure = new StoreError("cannot remove disk bytes");
        final byte[] original = { 1 };
        final byte[] replacement = { 2, 3 };
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newRemoveFailingStore(backing, failingRemoves, failure))
                .storeSelector((key, value, size) -> size == original.length ? 2 : 0)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        try {
            assertTrue(cache.put("key", original));
            if (promotion) {
                markSpilled(cache, "key");
            }

            failingRemoves.set(1);
            final Executable operation = promotion ? () -> cache.getOrNull("key") : () -> cache.put("key", replacement);
            assertSame(failure, assertThrows(StoreError.class, operation));
            assertArrayEquals(original, backing.get("key"));
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertEquals(original.length, cache.stats().dataSize());
            assertEquals(0L, cache.stats().occupiedMemory());

            if (promotion) {
                assertArrayEquals(original, cache.getOrNull("key"));
            } else {
                assertTrue(cache.put("key", replacement));
                assertArrayEquals(replacement, cache.getOrNull("key"));
            }
            assertFalse(backing.containsKey("key"));
            assertEquals(1, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void diskReplacementRollsBackAccountingAndRetriesFailedOrphanCleanup(final boolean removalFails) {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final StoreError removalFailure = new StoreError("cannot remove overwritten store bytes");
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(
                newRemoveFailingStore(backing, failingRemoves, removalFailure), null, (key, value, size) -> 2);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            cache.armNextInstallFailure();
            if (removalFails) {
                failingRemoves.set(1);
            }

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, () -> cache.put("key", new byte[] { 2, 3 }));
            assertEquals(removalFails ? List.of(removalFailure) : List.of(), List.of(failure.getSuppressed()));
            assertNull(cache.getOrNull("key"));
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().dataSize());
            assertEquals(0L, cache.stats().dataSizeOnDisk());
            assertEquals(removalFails, backing.containsKey("key"));

            cache.clear();
            assertTrue(backing.isEmpty());
            assertTrue(cache.put("key", new byte[] { 4 }));
            assertArrayEquals(new byte[] { 4 }, cache.getOrNull("key"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "true,false", "true,true" })
    void maintenanceLoggerErrorCannotCreateOrReplaceAPassFailure(final boolean failPass, final boolean failSuppression) throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("expiring")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final AssertionError diagnostic = new AssertionError("appender failed");
        doThrow(diagnostic).when(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store, (key, value, size) -> "memory".equals(key) ? 1 : 2);
        try {
            assertTrue(cache.put("memory", new byte[] { 1 }));
            cache.remove("memory");
            assertTrue(cache.put("expiring", new byte[] { 2 }));
            setActivityTime(entriesOf(cache).get("expiring").activityPrint, "createdTime", 0L);
            if (failPass) {
                installFailingReclamation(cache).armed = true;
            }

            if (failSuppression) {
                // Simulate the allocation failure in addSuppressed without exhausting the test JVM.
                try (MockedStatic<CacheCleanup> cleanup = Mockito.mockStatic(CacheCleanup.class, Mockito.CALLS_REAL_METHODS)) {
                    cleanup.when(() -> CacheCleanup.suppressOnce(isA(OutOfMemoryError.class), eq(diagnostic)))
                            .thenThrow(new OutOfMemoryError("cannot attach diagnostic"));
                    runMaintenance(cache);
                    cleanup.verify(() -> CacheCleanup.suppressOnce(isA(OutOfMemoryError.class), eq(diagnostic)));
                }
            } else {
                runMaintenance(cache);
            }
            verify(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
            verify(logger, times(0)).warn(startsWith("Off-heap cache maintenance pass failed"), eq(diagnostic));
            if (failPass) {
                final var failure = org.mockito.ArgumentCaptor.forClass(Throwable.class);
                verify(logger).warn(startsWith("Off-heap cache maintenance pass failed"), failure.capture());
                org.junit.jupiter.api.Assertions.assertInstanceOf(OutOfMemoryError.class, failure.getValue());
                assertEquals("forced reclamation failure", failure.getValue().getMessage());
                assertEquals(failSuppression ? List.of() : List.of(diagnostic), List.of(failure.getValue().getSuppressed()));
            }
            runMaintenance(cache);
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    @Test
    void vacateContainsLoggerErrorsFromReentrantDiskCleanup() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("disk")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        doThrow(new AssertionError("appender failed")).when(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store) {
            @Override
            long memoryEntryCount() {
                remove("disk");
                return super.memoryEntryCount();
            }
        };
        try {
            assertTrue(cache.put("disk", new byte[] { 1 }));
            // Invoke the pass synchronously so an exception cannot hide in an unread future.
            final Method pass = AbstractOffHeapCache.class.getDeclaredMethod("runBackgroundPass", boolean.class);
            pass.setAccessible(true);
            pass.invoke(cache, true);
            verify(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
            verify(logger, times(0)).warn(startsWith("Off-heap cache vacate pass failed"), any(Throwable.class));
            assertFalse(cache.containsKey("disk"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void failedReclamationInABackgroundPassIsLoggedAndTheNextPassCanRecover(final boolean vacatePass) throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        try {
            assertTrue(cache.put("occupant", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            final FailingReclamationBitSet failing = installFailingReclamation(cache);

            if (vacatePass) {
                failing.armed = true;
                assertFalse(cache.put("no-room", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                verify(logger, timeout(5_000)).warn(startsWith("Off-heap cache vacate pass failed"), isA(OutOfMemoryError.class));
                final AtomicBoolean gate = vacatingGateOf(cache);
                awaitCondition("vacate gate released after failed reclamation", () -> !gate.get());
            } else {
                cache.remove("occupant");
                failing.armed = true;
                runMaintenance(cache);
                verify(logger).warn(startsWith("Off-heap cache maintenance pass failed"), isA(OutOfMemoryError.class));
            }

            assertFalse(cache.stats().occupiedSlots().isEmpty(), "the empty segment is still dedicated after the failed pass");
            runMaintenance(cache);
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertTrue(cache.put("different-class", new byte[64]));
        } finally {
            cache.close();
        }
    }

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

    /**
     * Close takes the exclusive lifecycle lock before cancelling maintenance, so the only pass it can
     * still reach is one that has released the lock to deliver its warnings. Interrupting that pass
     * would make a blocking appender drop the warning.
     */
    @Test
    void closeDoesNotInterruptAMaintenancePassDeliveringItsWarning() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("k")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final CountDownLatch warning = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);
        final FutureTask<Boolean> delivery = new FutureTask<>(() -> closed.await(5, TimeUnit.SECONDS));
        Mockito.doAnswer(_ -> {
            warning.countDown();
            delivery.run();
            return null;
        }).when(logger).warn(startsWith("Failed to remove"), any(Throwable.class));

        final AbstractOffHeapCache<Object, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 1, 0, 0,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, (key, value, size) -> 2, logger) {
            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
                // Every value is routed to disk, so there is no native memory to release or copy.
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
                throw new UnsupportedOperationException();
            }
        };
        try {
            assertTrue(cache.put("k", new byte[] { 1 }, 1, 0));
            assertTrue(warning.await(5, TimeUnit.SECONDS), "a maintenance pass must report the failed removal");
            cache.close();
            closed.countDown();
            assertTrue(delivery.get(5, TimeUnit.SECONDS));
            verify(store, times(2)).remove("k");
        } finally {
            closed.countDown();
            cache.close();
        }
    }

    @Test
    void timingStatsRejectOverflowAndContinueToExposeCacheState() throws Exception {
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
        try {
            final Field field = AbstractOffHeapCache.class.getDeclaredField("writeToDiskTimes");
            field.setAccessible(true);
            final Object timing = field.get(cache);
            final Method record = timing.getClass().getDeclaredMethod("record", long.class);
            record.setAccessible(true);
            record.invoke(timing, Long.MAX_VALUE);
            assertEquals(OffHeapCacheStats.ZERO, cache.stats().writeToDiskTimeStats(), "an uninitialized minimum must not be published");
            record.invoke(timing, 1L);

            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, cache::stats);
            assertTrue(failure.getMessage().contains("Disk timing accumulator overflowed"));
            assertTrue(cache.put("key", new byte[] { 1 }));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("key"));
        } finally {
            cache.close();
        }
    }

    /** A store that accepted the bytes has already absorbed the spill when installation fails. */
    @Test
    void failedInstallAfterSuccessfulSpillDoesNotEvictOtherEntries() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(newInMemoryStore(backing), null, null);
        try {
            assertTrue(cache.put("occupant", new byte[64]));
            cache.armNextInstallFailure();
            // The only segment is dedicated to 64-byte slots, so this goes through the default disk fallback.
            assertDoesNotScheduleVacation(cache, () -> assertThrows(OutOfMemoryError.class, () -> cache.put("new", new byte[128])));
            assertTrue(backing.isEmpty());
            assertTrue(cache.containsKey("occupant"));
        } finally {
            cache.close();
        }
    }

    /**
     * A disk put replacing a memory entry whose slot release fails completes the replacement and
     * rethrows the release failure afterwards, like the memory path
     * ({@link #replacementPreservesNewEntryWhenOldSlotReleaseThrows()}).
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void diskReplacementPreservesNewEntryWhenOldSlotReleaseThrows(final boolean diskOnly) throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> diskOnly && size > 64 ? 2 : 0)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2 })); // memory, segment 0 slot 0
            assertTrue(cache.put("other", new byte[64])); // Keeps the segment dedicated so the replacement spills.
            // Clear the old entry's slot bit so its release fails (AssertionError under -ea) after
            // free() has marked it freed and reversed its counters.
            final Field segmentsField = AbstractOffHeapCache.class.getDeclaredField("segments");
            segmentsField.setAccessible(true);
            final AbstractOffHeapCache.Segment[] segments = (AbstractOffHeapCache.Segment[]) segmentsField.get(cache);
            segments[0].slotBits.clear(0);
            segments[0].used--;

            final byte[] replacement = new byte[128];
            assertDoesNotScheduleVacation(cache, () -> assertThrows(AssertionError.class, () -> cache.put("k", replacement)));
            assertArrayEquals(replacement, cache.getOrNull("k"), "the replacement must be installed");
            assertArrayEquals(replacement, backing.get("k"));
            assertTrue(cache.containsKey("other"));
            assertEquals(2, cache.size());
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertEquals(3L, cache.stats().putCount());
        } finally {
            cache.close();
        }
    }

    @Test
    void vacateSweepsExpiredEntriesWithoutEvictingLiveWorkingSetWhenEvictDelayIsZero() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        try {
            // Fill 80 slots with soon-expired entries and 48 slots with long-lived live entries (128 * 8192 = 1 MB).
            for (int i = 0; i < 80; i++) {
                assertTrue(cache.put("exp-" + i, new byte[8192], 10_000L, 10_000L));
                setActivityTime(entriesOf(cache).get("exp-" + i).activityPrint, "createdTime", 0L);
            }
            for (int i = 0; i < 48; i++) {
                assertTrue(cache.put("live-" + i, new byte[8192], 600_000L, 600_000L));
            }

            // Segment is full -> triggers vacate(), which sweeps the 80 expired entries (>= 20% of memory)
            // and therefore spares all 48 live entries!
            assertFalse(cache.put("trigger", new byte[8192]));
            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());
            assertEquals(48, cache.size());
            assertEquals(80L, cache.stats().evictionCount(), "only the expired entries may be removed");

            for (int i = 0; i < 48; i++) {
                org.junit.jupiter.api.Assertions.assertNotNull(cache.getOrNull("live-" + i), "live entry must be preserved: live-" + i);
            }
        } finally {
            cache.close();
        }
    }

    @Test
    void concurrentTimingStatsMaintainValidOrderingUnderContention() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapStore<String> store = newInMemoryStore(disk);
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, s) -> 2)
                .statsTimeOnDisk(true)
                .build();
        final ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            final List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                final int threadId = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 100; i++) {
                        final String k = "t" + threadId + "-" + i;
                        cache.put(k, new byte[] { (byte) i });
                        cache.getOrNull(k);
                        final OffHeapCacheStats s = cache.stats();
                        assertTrue(s.writeToDiskTimeStats().min() <= s.writeToDiskTimeStats().avg()
                                && s.writeToDiskTimeStats().avg() <= s.writeToDiskTimeStats().max());
                        assertTrue(s.readFromDiskTimeStats().min() <= s.readFromDiskTimeStats().avg()
                                && s.readFromDiskTimeStats().avg() <= s.readFromDiskTimeStats().max());
                    }
                }));
            }
            for (final Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            cache.close();
        }
    }

    /**
     * A read that finds an entry a concurrent same-key mutation is retiring must follow the mapping
     * to the replacement instead of reporting a miss for a key that stays mapped throughout. Each
     * test parks the retiring thread inside its key's compute while it holds the old entry's monitor
     * (and the old entry is already, or about to be, marked freed), so the reader deterministically
     * observes the retired entry first.
     */
    @Nested
    class ReadsDuringReplacement {

        @Test
        void waitingWriterAndReaderRestoreTheirInterruptStatusAfterHandoff() throws Exception {
            final AbstractOffHeapCache.Entry<byte[]> entry = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 60_000, 60_000, true);
            final FutureTask<Boolean> writer = new FutureTask<>(() -> {
                synchronized (entry) {
                    Thread.currentThread().interrupt();
                    entry.lockWrite();
                    try {
                        return Thread.currentThread().isInterrupted();
                    } finally {
                        entry.unlockWrite();
                    }
                }
            });
            final FutureTask<Boolean> reader = new FutureTask<>(() -> {
                Thread.currentThread().interrupt();
                assertTrue(entry.tryBeginRead());
                try {
                    return Thread.currentThread().isInterrupted();
                } finally {
                    entry.endRead();
                }
            });

            // Hold the first read until both waiters have consumed the interrupt and gone back to sleep.
            assertTrue(entry.tryBeginRead());
            try {
                final Thread first = Thread.startVirtualThread(writer);
                awaitCondition("writer waiting for initial reader", () -> first.getState() == Thread.State.WAITING);
                final Thread second = Thread.startVirtualThread(reader);
                awaitCondition("reader waiting for exclusive writer", () -> second.getState() == Thread.State.WAITING);
            } finally {
                entry.endRead();
            }
            assertTrue(writer.get(5, TimeUnit.SECONDS));
            assertTrue(reader.get(5, TimeUnit.SECONDS));
        }

        @Test
        void delayedExpiryCleanupReadsTheSuccessorWhenTheRetiredEntryExpiresAgain() throws Exception {
            final HashedKey key = new HashedKey(1);
            final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
            final ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                assertTrue(cache.put(key, new byte[] { 1 }, 0, 60_000L));
                final AbstractOffHeapCache.Entry<byte[]> old = entriesOf(cache).get(key);
                final ActivityPrint activity = Mockito.spy(old.activityPrint);
                setEntryActivityPrint(old, activity);
                setActivityTime(activity, "lastAccessTime", 0L);
                final Thread writer = Thread.currentThread();
                Mockito.doAnswer(call -> {
                    key.parkNextHashByAThreadOtherThan(writer);
                    return call.callRealMethod();
                }).when(activity).isExpired();

                // Park after observing an idle timeout but before taking the map bin lock.
                final Future<byte[]> read = executor.submit(() -> cache.getOrNull(key));
                assertTrue(key.parked.await(5, TimeUnit.SECONDS));
                old.touch(); // an earlier in-flight reader refreshed it before replacement
                assertTrue(cache.put(key, new byte[] { 2 }));
                setActivityTime(activity, "lastAccessTime", 0L); // time elapsed after replacement
                key.release.countDown();

                assertArrayEquals(new byte[] { 2 }, read.get(5, TimeUnit.SECONDS));
                assertEquals(0, cache.stats().missCount());
                assertEquals(0, cache.stats().evictionCount());
            } finally {
                key.release.countDown();
                executor.shutdownNow();
                cache.close();
            }
        }

        /**
         * Memory-to-memory replacement: the writer is parked inside its compute right after it has
         * freed the old entry (in the counter update that follows the slot release), so the key
         * still maps to the freed entry and no monitor is held. A read and a {@code containsKey}
         * probe arriving in that window must wait for the compute and resolve to the replacement.
         */
        @Test
        void readAndContainsKeyDuringMemoryReplacementSeeTheReplacement() throws Exception {
            final ParkingFreeOffHeapCache<String, byte[]> cache = new ParkingFreeOffHeapCache<>();
            final ExecutorService pool = Executors.newFixedThreadPool(3);

            try {
                final byte[] oldValue = { 1 };
                final byte[] newValue = { 2, 2 };
                assertTrue(cache.put("k", oldValue));
                final AbstractOffHeapCache.Entry<byte[]> oldEntry = entriesOf(cache).get("k");
                cache.parkNextFree();

                final Future<Boolean> writer = pool.submit(() -> cache.put("k", newValue));
                assertTrue(cache.parked.await(5, TimeUnit.SECONDS), "the writer must park while retiring the old entry");
                assertTrue(oldEntry.freed);
                assertSame(oldEntry, entriesOf(cache).get("k"), "the replacement is not published before the writer's compute returns");

                final AtomicReference<Thread> readerThread = new AtomicReference<>();
                final AtomicReference<Thread> probeThread = new AtomicReference<>();
                final Future<byte[]> reader = pool.submit(() -> {
                    readerThread.set(Thread.currentThread());
                    return cache.getOrNull("k");
                });
                final Future<Boolean> probe = pool.submit(() -> {
                    probeThread.set(Thread.currentThread());
                    return cache.containsKey("k");
                });
                // Each either answers at once (from the retired entry) or waits for the key's compute.
                awaitCondition("reader to answer or wait for the writer",
                        () -> reader.isDone() || readerThread.get() != null && readerThread.get().getState() == Thread.State.BLOCKED);
                awaitCondition("probe to answer or wait for the writer",
                        () -> probe.isDone() || probeThread.get() != null && probeThread.get().getState() == Thread.State.BLOCKED);
                cache.release.countDown();

                assertTrue(writer.get(5, TimeUnit.SECONDS));
                final byte[] read = reader.get(5, TimeUnit.SECONDS);
                final boolean contained = probe.get(5, TimeUnit.SECONDS);
                assertAll(() -> assertArrayEquals(newValue, read, "a key mapped throughout must not read as a miss"),
                        () -> assertTrue(contained, "a key mapped throughout must not probe as absent"));
                assertEquals(1L, cache.stats().hitCount());
                assertEquals(0L, cache.stats().missCount());
            } finally {
                cache.release.countDown();
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
                cache.close();
            }
        }

        /**
         * Disk-to-disk replacement: the writer holds the old disk entry's monitor across its store
         * write and the entry's retirement, so a reader blocked on that monitor acquires it only once
         * the old entry is freed.
         */
        @Test
        void readBlockedOnAReplacedDiskEntryReturnsTheReplacement() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final AtomicBoolean parkNextPut = new AtomicBoolean();
            final CountDownLatch putEntered = new CountDownLatch(1);
            final CountDownLatch releasePut = new CountDownLatch(1);
            final OffHeapStore<String> store = new OffHeapStore<>() {
                @Override
                public boolean put(final String key, final byte[] value) {
                    if (parkNextPut.compareAndSet(true, false)) {
                        putEntered.countDown();
                        try {
                            assertTrue(releasePut.await(5, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    backing.put(key, value);
                    return true;
                }

                @Override
                public byte[] get(final String key) {
                    return backing.get(key);
                }

                @Override
                public boolean remove(final String key) {
                    return backing.remove(key) != null;
                }
            };
            final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(store)
                    .storeSelector((k, v, size) -> 2)
                    .build();
            final ExecutorService pool = Executors.newFixedThreadPool(2);

            try {
                final byte[] newValue = { 2, 2 };
                assertTrue(cache.put("k", new byte[] { 1 }));
                parkNextPut.set(true);

                final Future<Boolean> writer = pool.submit(() -> cache.put("k", newValue));
                assertTrue(putEntered.await(5, TimeUnit.SECONDS));

                final AtomicReference<Thread> readerThread = new AtomicReference<>();
                final Future<byte[]> reader = pool.submit(() -> {
                    readerThread.set(Thread.currentThread());
                    return cache.getOrNull("k");
                });
                awaitCondition("reader to block on the old disk entry's monitor",
                        () -> readerThread.get() != null && readerThread.get().getState() == Thread.State.BLOCKED);
                releasePut.countDown();

                assertTrue(writer.get(5, TimeUnit.SECONDS));
                assertArrayEquals(newValue, reader.get(5, TimeUnit.SECONDS), "a key mapped throughout must not read as a miss");
                assertEquals(0L, cache.stats().missCount());
                assertEquals(1L, cache.stats().hitCountFromDisk());
            } finally {
                releasePut.countDown();
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
                cache.close();
            }
        }

        /**
         * Promotion is an internal optimization: a reader that finds the disk entry another reader is
         * promoting must read the promoted copy, not report a miss. The promoting reader holds the disk
         * entry's monitor while it removes the entry's store bytes, so the second reader acquires it
         * only after the disk entry is freed, before the map publishes the memory entry.
         */
        @Test
        void readBlockedOnAnEntryBeingPromotedReturnsThePromotedValue() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final AtomicBoolean parkNextRemove = new AtomicBoolean();
            final CountDownLatch removeEntered = new CountDownLatch(1);
            final CountDownLatch releaseRemove = new CountDownLatch(1);
            final OffHeapStore<String> store = new OffHeapStore<>() {
                @Override
                public boolean put(final String key, final byte[] value) {
                    backing.put(key, value);
                    return true;
                }

                @Override
                public byte[] get(final String key) {
                    return backing.get(key);
                }

                @Override
                public boolean remove(final String key) {
                    if (parkNextRemove.compareAndSet(true, false)) {
                        removeEntered.countDown();
                        try {
                            assertTrue(releaseRemove.await(5, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return backing.remove(key) != null;
                }
            };
            final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(store)
                    .storeSelector((k, v, size) -> 2)
                    .testerForLoadingItemFromDiskToMemory((activity, size, readMillis) -> true)
                    .build();
            final ExecutorService pool = Executors.newFixedThreadPool(2);

            try {
                final byte[] value = { 1, 2, 3 };
                assertTrue(cache.put("hot", value));
                markSpilled(cache, "hot"); // promotable like a default-routed spill
                parkNextRemove.set(true);

                final Future<byte[]> promoter = pool.submit(() -> cache.getOrNull("hot"));
                assertTrue(removeEntered.await(5, TimeUnit.SECONDS), "the promotion must retire the disk entry's store bytes");

                final AtomicReference<Thread> readerThread = new AtomicReference<>();
                final Future<byte[]> reader = pool.submit(() -> {
                    readerThread.set(Thread.currentThread());
                    return cache.getOrNull("hot");
                });
                awaitCondition("reader to block on the disk entry's monitor",
                        () -> readerThread.get() != null && readerThread.get().getState() == Thread.State.BLOCKED);
                releaseRemove.countDown();

                assertArrayEquals(value, promoter.get(5, TimeUnit.SECONDS));
                assertArrayEquals(value, reader.get(5, TimeUnit.SECONDS), "a read concurrent with a promotion must not miss");
                assertEquals(0L, cache.stats().sizeOnDisk(), "the value must now be memory-resident");
                assertEquals(0L, cache.stats().missCount());
                assertEquals(2L, cache.stats().hitCount());
            } finally {
                releaseRemove.countDown();
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
                cache.close();
            }
        }

        /**
         * A freed entry that stays mapped (its slot release failed during a removal) is a miss, not a
         * retry loop: the read must return {@code null} once the mapping still holds the same entry.
         */
        @Test
        void freedEntryThatStaysMappedReadsAsAMissWithoutLooping() throws Exception {
            final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();

            try {
                assertTrue(cache.put("k", new byte[] { 1 }));
                entriesOf(cache).get("k").freed = true; // as left behind by a failed slot release

                assertNull(cache.getOrNull("k"));
                assertFalse(cache.containsKey("k"));
                assertEquals(1L, cache.stats().missCount());
            } finally {
                cache.close();
            }
        }

        /**
         * containsKey reads the freed flag and the expiry without the entry's monitor. A probe paused
         * between them while a same-key put retires the still-live entry, and resumed once the retired
         * entry's TTL has elapsed, must not report the key absent: it had a live value throughout.
         */
        @Test
        void containsKeyPausedWhileALiveEntryIsReplacedAndThenExpiresSeesTheReplacement() throws Exception {
            final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
            final ExecutorService pool = Executors.newSingleThreadExecutor();
            final CountDownLatch parked = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);

            try {
                assertTrue(cache.put("k", new byte[] { 1 }, 60_000, 0));
                final AbstractOffHeapCache.Entry<byte[]> oldEntry = entriesOf(cache).get("k");
                final AtomicReference<Thread> probeThread = new AtomicReference<>();
                // The probe's expiry check parks, then answers as if the old entry's TTL elapsed meanwhile.
                final ActivityPrint pausing = Mockito.spy(oldEntry.activityPrint);
                Mockito.doAnswer(invocation -> {
                    if (Thread.currentThread() != probeThread.get()) {
                        return invocation.callRealMethod();
                    }
                    parked.countDown();
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                    return true;
                }).when(pausing).isExpired();
                setEntryActivityPrint(oldEntry, pausing);

                final Future<Boolean> probe = pool.submit(() -> {
                    probeThread.set(Thread.currentThread());
                    return cache.containsKey("k");
                });
                assertTrue(parked.await(5, TimeUnit.SECONDS), "the probe must pass the freed check of the still-live entry");
                assertTrue(cache.put("k", new byte[] { 2 }));
                assertTrue(oldEntry.freed);
                release.countDown();

                assertTrue(probe.get(5, TimeUnit.SECONDS), "a key with a live value throughout must not probe as absent");
            } finally {
                release.countDown();
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
                cache.close();
            }
        }
    }

    /**
     * Races between the vacate pass's second (eviction) pass and concurrent reads and writes. The pass
     * iterates the index in bin order, so {@link HashedKey}s with small fixed hash codes fix the order in
     * which it reaches them, and a key can park the pass inside its removal, between the pass's access-time
     * check and the key's lock.
     */
    @Nested
    class EvictionRaces {

        @Test
        void smallerCandidateSnapshotDoesNotEvictLiveValuesAfterEnoughEntriesExpired() throws Exception {
            // The sample includes entries removed before the snapshot. With one
            // expired and one live entry the actual 20% target is already satisfied.
            final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, 0.2f, null, null, null,
                    false, null, null) {
                @Override
                long memoryEntryCount() {
                    return 20;
                }
            };
            try {
                assertTrue(cache.put("live", new byte[64]));
                assertTrue(cache.put("expired", new byte[64], 60_000, 0));
                setActivityTime(entriesOf(cache).get("expired").activityPrint, "createdTime", 0);
                assertFalse(cache.put("no-room", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                final AtomicBoolean gate = vacatingGateOf(cache);
                awaitCondition("eviction with a smaller candidate snapshot", () -> !gate.get());
                assertEquals(1L, cache.stats().evictionCount());
                assertEquals(1, cache.size());
                assertArrayEquals(new byte[64], cache.getOrNull("live"));
            } finally {
                cache.close();
            }
        }

        @Test
        void candidateSnapshotGrowsWhenMemoryEntriesArriveAfterTheSizeSample() throws Exception {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final CountDownLatch sampled = new CountDownLatch(1);
            final CountDownLatch inserted = new CountDownLatch(1);
            final AtomicBoolean pause = new AtomicBoolean();
            final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, 0.01f, null, null,
                    newInMemoryStore(backing), false, null, (key, value, size) -> "disk".equals(key) ? 2 : 1) {
                @Override
                long memoryEntryCount() {
                    final long estimate = super.memoryEntryCount();
                    if (pause.compareAndSet(true, false)) {
                        sampled.countDown();
                        try {
                            assertTrue(inserted.await(5, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                    return estimate;
                }
            };

            try {
                assertTrue(cache.put("oldest", new byte[64]));
                setActivityTime(entriesOf(cache).get("oldest").activityPrint, "lastAccessTime", System.currentTimeMillis() - 20_000);
                assertTrue(cache.put("disk", new byte[] { 1 }));
                pause.set(true);
                assertFalse(cache.put("no-room", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                assertTrue(sampled.await(5, TimeUnit.SECONDS));

                for (int i = 0; i < 20; i++) {
                    assertTrue(cache.put("new-" + i, new byte[64]));
                }
                inserted.countDown();
                final AtomicBoolean gate = vacatingGateOf(cache);
                awaitCondition("eviction with the larger candidate snapshot", () -> !gate.get());

                assertFalse(cache.containsKey("oldest"));
                assertArrayEquals(new byte[] { 1 }, cache.getOrNull("disk"));
                for (int i = 0; i < 20; i++) {
                    assertTrue(cache.containsKey("new-" + i));
                }
                assertEquals(1L, cache.stats().evictionCount());
            } finally {
                inserted.countDown();
                cache.close();
            }
        }

        @Test
        void anEntryReadJustBeforeThePassEvictsItIsSpared() throws Exception {
            final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
            final HashedKey first = new HashedKey(0);

            try {
                // 128 8192-byte entries fill the 1 MB segment; 20% of 128 is 25. Key i was last read (128 - i)
                // seconds ago, so the least recently accessed key is also the first one the pass reaches.
                final long now = System.currentTimeMillis();
                for (int i = 0; i < 128; i++) {
                    final HashedKey key = i == 0 ? first : new HashedKey(i);
                    assertTrue(cache.put(key, new byte[8192]));
                    setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L);
                }

                first.parkNextHashByAThreadOtherThan(Thread.currentThread());
                assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
                assertTrue(first.parked.await(5, TimeUnit.SECONDS), "the pass must reach its first victim");
                assertNotNull(cache.getOrNull(first), "the victim is still readable before the pass takes its lock");
                first.release.countDown();

                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacate pass finished", () -> !vacating.get());
                assertTrue(cache.containsKey(first), "an entry read before its eviction took effect must be spared");
                assertEquals(24L, cache.stats().evictionCount(), "the spared victim is not replaced by a more recently accessed entry");
            } finally {
                first.release.countDown();
                cache.close();
            }
        }

        /**
         * With vacatingFactor 1 every candidate is a victim. A same-key replacement installed after the
         * first pass is not a candidate and must survive the second.
         */
        @Test
        void aReplacementWrittenAfterTheFirstPassIsNotEvicted() throws Exception {
            final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(1f).build();
            final HashedKey first = new HashedKey(0);

            try {
                final HashedKey[] keys = new HashedKey[128];
                final long longAgo = System.currentTimeMillis() - 10_000L;
                for (int i = 0; i < 128; i++) {
                    keys[i] = i == 0 ? first : new HashedKey(i);
                    assertTrue(cache.put(keys[i], new byte[8192]));
                    setActivityTime(entriesOf(cache).get(keys[i]).activityPrint, "lastAccessTime", longAgo);
                }

                first.parkNextHashByAThreadOtherThan(Thread.currentThread());
                assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
                assertTrue(first.parked.await(5, TimeUnit.SECONDS), "the pass must finish its first pass and reach its first victim");

                cache.remove(keys[50]); // makes room for the replacement
                final byte[] replacement = new byte[8192];
                replacement[0] = 42;
                assertTrue(cache.put(keys[100], replacement));
                first.release.countDown();

                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacate pass finished", () -> !vacating.get());
                assertArrayEquals(replacement, cache.getOrNull(keys[100]), "a value written after the pass selected its victims must survive it");
                assertFalse(cache.containsKey(keys[99]), "the candidates themselves are all evicted");
            } finally {
                first.release.countDown();
                cache.close();
            }
        }

        /**
         * A read that lands in the same millisecond as the victim's previous access leaves its access
         * time unchanged; it must still spare the victim (the clock's resolution must not decide).
         */
        @Test
        void aReadInTheSameMillisecondAsTheVictimsLastAccessStillSparesIt() throws Exception {
            final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
            final HashedKey victim = new HashedKey(0);

            try {
                final long now = System.currentTimeMillis();
                final long victimAccessTime = now - 129_000L;
                for (int i = 0; i < 128; i++) {
                    final HashedKey key = i == 0 ? victim : new HashedKey(i);
                    assertTrue(cache.put(key, new byte[8192]));
                    setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L - (i == 0 ? 1_000L : 0L));
                }

                victim.parkNextHashByAThreadOtherThan(Thread.currentThread());
                assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
                assertTrue(victim.parked.await(5, TimeUnit.SECONDS), "the pass must reach the victim's removal");
                assertNotNull(cache.getOrNull(victim));
                // As if the read had landed in the millisecond of the victim's previous access.
                setActivityTime(entriesOf(cache).get(victim).activityPrint, "lastAccessTime", victimAccessTime);
                victim.release.countDown();

                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacate pass finished", () -> !vacating.get());
                assertTrue(cache.containsKey(victim), "a victim read before its eviction took effect must be spared, whatever its timestamp");
            } finally {
                victim.release.countDown();
                cache.close();
            }
        }

        /** Least-recently-accessed order holds for entries idle for weeks too: the older of two old entries goes. */
        @Test
        void victimsAreChosenByAgeEvenAmongEntriesIdleForWeeks() throws Exception {
            // vacatingFactor 0.005 of 128 entries rounds to a single victim.
            final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .vacatingFactor(0.005f)
                    .build();
            final HashedKey idle26Days = new HashedKey(5);
            final HashedKey idle60Days = new HashedKey(100);

            try {
                final long now = System.currentTimeMillis();
                for (int i = 0; i < 128; i++) {
                    final HashedKey key = i == 5 ? idle26Days : i == 100 ? idle60Days : new HashedKey(i);
                    assertTrue(cache.put(key, new byte[8192]));
                    final long idleDays = key == idle26Days ? 26 : key == idle60Days ? 60 : 1;
                    setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - TimeUnit.DAYS.toMillis(idleDays));
                }

                assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacate pass finished", () -> !vacating.get());

                assertEquals(1L, cache.stats().evictionCount());
                assertFalse(cache.containsKey(idle60Days), "the entry idle for 60 days is the least recently accessed");
                assertTrue(cache.containsKey(idle26Days));
            } finally {
                cache.close();
            }
        }

        /** A read of a victim whose access count has saturated still spares it: its access time changed. */
        @Test
        void aReadOfAVictimWithASaturatedAccessCountStillSparesIt() throws Exception {
            final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
            final HashedKey victim = new HashedKey(0);

            try {
                final long now = System.currentTimeMillis();
                for (int i = 0; i < 128; i++) {
                    final HashedKey key = i == 0 ? victim : new HashedKey(i);
                    assertTrue(cache.put(key, new byte[8192]));
                    setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L);
                }
                final Field accessCount = ActivityPrint.class.getDeclaredField("accessCount");
                accessCount.setAccessible(true);
                accessCount.setInt(entriesOf(cache).get(victim).activityPrint, Integer.MAX_VALUE); // reads no longer change it

                victim.parkNextHashByAThreadOtherThan(Thread.currentThread());
                assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
                assertTrue(victim.parked.await(5, TimeUnit.SECONDS), "the pass must reach the victim's removal");
                assertNotNull(cache.getOrNull(victim));
                assertEquals(Integer.MAX_VALUE, entriesOf(cache).get(victim).activityPrint.getAccessCount());
                victim.release.countDown();

                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacate pass finished", () -> !vacating.get());
                assertTrue(cache.containsKey(victim), "a victim read before its eviction took effect must be spared");
            } finally {
                victim.release.countDown();
                cache.close();
            }
        }

        /**
         * A put whose entry was created before the pass's snapshot but published after it carries an access
         * time older than the cutoff. It is not one of the pass's candidates and must not be evicted.
         */
        @Test
        void aReplacementPublishedAfterTheSnapshotWithAnOldTimestampIsNotEvicted() throws Exception {
            final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
            final HashedKey[] keys = new HashedKey[128];

            try {
                // Key i was last read (i + 1) seconds ago: the 25 oldest, keys 103..127, are the victims,
                // and an index-order pass reaches key 103 first.
                final long now = System.currentTimeMillis();
                for (int i = 0; i < 128; i++) {
                    keys[i] = new HashedKey(i);
                    assertTrue(cache.put(keys[i], new byte[8192]));
                    setActivityTime(entriesOf(cache).get(keys[i]).activityPrint, "lastAccessTime", now - (i + 1) * 1_000L);
                }

                keys[103].parkNextHashByAThreadOtherThan(Thread.currentThread());
                assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
                assertTrue(keys[103].parked.await(5, TimeUnit.SECONDS), "the pass must reach a victim's removal");

                cache.remove(keys[0]); // makes room for the replacement
                final byte[] replacement = new byte[8192];
                replacement[0] = 42;
                assertTrue(cache.put(keys[110], replacement));
                // As if the replacement's entry had been created (and timestamped) before the snapshot.
                setActivityTime(entriesOf(cache).get(keys[110]).activityPrint, "lastAccessTime", now - 500_000L);
                keys[103].release.countDown();

                final AtomicBoolean vacating = vacatingGateOf(cache);
                awaitCondition("vacate pass finished", () -> !vacating.get());
                assertArrayEquals(replacement, cache.getOrNull(keys[110]), "a value published after the snapshot is not a candidate");
            } finally {
                keys[103].release.countDown();
                cache.close();
            }
        }
    }

    /**
     * A key with a fixed hash code, so the index iterates such keys in hash order, that can park the next
     * hash computed on any thread other than a given one (a removal hashes its key before locking it).
     */
    private static final class HashedKey {
        final int hash;
        final CountDownLatch parked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private volatile Thread exempt;

        HashedKey(final int hash) {
            this.hash = hash;
        }

        void parkNextHashByAThreadOtherThan(final Thread thread) {
            exempt = thread;
        }

        @Override
        public int hashCode() {
            final Thread thread = exempt;

            if (thread != null && Thread.currentThread() != thread) {
                exempt = null;
                parked.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            return hash;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final HashedKey other && other.hash == hash;
        }

        @Override
        public String toString() {
            return "HashedKey(" + hash + ")";
        }
    }

    /** Replaces an entry's final {@code activityPrint}, e.g. with a spy that pauses inside {@code isExpired()}. */
    private static void setEntryActivityPrint(final AbstractOffHeapCache.Entry<?> entry, final ActivityPrint activityPrint)
            throws ReflectiveOperationException {
        final Field field = AbstractOffHeapCache.Entry.class.getDeclaredField("activityPrint");
        field.setAccessible(true);
        field.set(entry, activityPrint);
    }

    /**
     * Concurrent readers of the same hot key acquire a shared read hold on the entry and therefore
     * execute {@link OffHeapStore#get} in parallel rather than serializing on the entry monitor.
     */
    @Test
    void concurrentHotKeyDiskReadsProceedInParallel() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CyclicBarrier bothInsideStoreGet = new CyclicBarrier(2);
        final OffHeapStore<String> barrierStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                try {
                    bothInsideStoreGet.await(5, TimeUnit.SECONDS);
                } catch (final Exception e) {
                    throw new AssertionError("concurrent reads on the same key must not serialize", e);
                }
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(barrierStore)
                .storeSelector((k, v, size) -> 2)
                .build();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final byte[] payload = { 7, 8, 9 };
            assertTrue(cache.put("hot", payload));

            final Future<byte[]> first = pool.submit(() -> cache.getOrNull("hot"));
            final Future<byte[]> second = pool.submit(() -> cache.getOrNull("hot"));

            assertArrayEquals(payload, first.get(5, TimeUnit.SECONDS));
            assertArrayEquals(payload, second.get(5, TimeUnit.SECONDS));
            assertEquals(2L, cache.stats().hitCount());
            assertEquals(2L, cache.stats().hitCountFromDisk());
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /** A deserializer that throws does not count as a hit in either memory or disk tier. */
    @Test
    void throwingDeserializerDoesNotIncrementHitCount() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> "disk".equals(k) ? 2 : 1)
                .serializer((value, output) -> {
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    output.write(bytes, 0, bytes.length);
                })
                .deserializer((bytes, type) -> {
                    throw new IllegalStateException("corrupt payload");
                })
                .build();
        try {
            assertTrue(cache.put("mem", "v1"));
            assertTrue(cache.put("disk", "v2"));

            assertThrows(IllegalStateException.class, () -> cache.getOrNull("mem"));
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("disk"));

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(0L, stats.hitCount());
            assertEquals(0L, stats.hitCountFromDisk());
            assertEquals(0L, stats.getCount());
        } finally {
            cache.close();
        }
    }

    /** A disk entry too large to ever fit in off-heap memory skips the promotion predicate entirely. */
    @Test
    void oversizedDiskEntryNeverConsultsPromotionPredicate() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger predicateCalls = new AtomicInteger();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                    predicateCalls.incrementAndGet();
                    return true;
                })
                .build();
        try {
            final byte[] oversized = new byte[AbstractOffHeapCache.SEGMENT_SIZE + 128];
            oversized[0] = 42;
            assertTrue(cache.put("huge", oversized));
            assertArrayEquals(oversized, cache.getOrNull("huge"));
            assertEquals(0, predicateCalls.get(), "doomed promotion of an oversized entry must not invoke the promotion predicate");
        } finally {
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

    /**
     * Regression: under concurrent shared read holds, Reader 2 can observe an entry as idle-expired
     * while Reader 1 is still executing a slow disk read before calling {@code entry.touch()}. When
     * {@code removeIfCurrent} waits for Reader 1 and preserves the now-refreshed entry, Reader 2 must
     * re-read it rather than returning a false {@code null} miss.
     */
    @Test
    void concurrentIdleTimeRefreshDuringDelayedDiskReadDoesNotReturnFalseMiss() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CountDownLatch reader1InStore = new CountDownLatch(1);
        final CountDownLatch releaseReader1 = new CountDownLatch(1);
        final AtomicBoolean firstRead = new AtomicBoolean(true);
        final OffHeapStore<String> slowStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] bytes) {
                backing.put(key, bytes.clone());
                return true;
            }

            @Override
            public byte[] get(final String key) {
                if (firstRead.compareAndSet(true, false)) {
                    reader1InStore.countDown();
                    try {
                        releaseReader1.await(5, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                final byte[] v = backing.get(key);
                return v == null ? null : v.clone();
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }

            @Override
            public void close() {
                backing.clear();
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(slowStore)
                .storeSelector((k, v, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 12 }, 60_000L, 400L));
            final var entry = entriesOf(cache).get("k");
            // Reader 1 starts while entry is still valid (not idle-expired) and blocks inside offHeapStore.get.
            final java.util.concurrent.FutureTask<byte[]> r1 = new java.util.concurrent.FutureTask<>(() -> cache.getOrNull("k"));
            final Thread t1 = new Thread(r1);
            t1.start();
            assertTrue(reader1InStore.await(5, TimeUnit.SECONDS));

            // Age lastAccessTime past maxIdleTime (400 ms) so Reader 2 initially observes isExpired() == true.
            setActivityTime(entry.activityPrint, "lastAccessTime", System.currentTimeMillis() - 1_000L);

            // Reader 2 enters, sees expired, releases read hold, and blocks in removeIfCurrent -> lockWrite() waiting for Reader 1.
            final java.util.concurrent.FutureTask<byte[]> r2 = new java.util.concurrent.FutureTask<>(() -> cache.getOrNull("k"));
            final Thread t2 = new Thread(r2);
            t2.start();
            awaitCondition("reader 2 waiting in removeIfCurrent for reader 1",
                    () -> t2.getState() == Thread.State.WAITING || t2.getState() == Thread.State.BLOCKED);

            // Release Reader 1: it finishes offHeapStore.get and calls entry.touch(), refreshing lastAccessTime!
            releaseReader1.countDown();

            assertArrayEquals(new byte[] { 12 }, r1.get(5, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] { 12 }, r2.get(5, TimeUnit.SECONDS), "reader 2 must retry the refreshed entry instead of returning null");
            assertArrayEquals(new byte[] { 12 }, cache.getOrNull("k"));
            assertEquals(0L, cache.stats().missCount());
            assertEquals(3L, cache.stats().hitCount());
        } finally {
            releaseReader1.countDown();
            cache.close();
        }
    }

    /** Concurrent shared readers must never move {@code ActivityPrint.lastAccessTime} backwards. */
    @Test
    void concurrentReadsKeepLastAccessTimeMonotonic() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        try {
            assertTrue(cache.put("hot", new byte[] { 1, 2, 3 }));
            final var activity = entriesOf(cache).get("hot").activityPrint;
            final AtomicBoolean stop = new AtomicBoolean();
            final AtomicBoolean regressed = new AtomicBoolean();
            final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
            final AtomicLong totalReads = new AtomicLong();
            final CountDownLatch allStarted = new CountDownLatch(4);
            final List<Thread> readers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                final Thread t = new Thread(() -> {
                    allStarted.countDown();
                    try {
                        while (!stop.get()) {
                            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("hot"));
                            totalReads.incrementAndGet();
                        }
                    } catch (final Throwable failure) {
                        workerFailure.compareAndSet(null, failure);
                    }
                });
                readers.add(t);
                t.start();
            }

            assertTrue(allStarted.await(5, TimeUnit.SECONDS));
            long prev = activity.getLastAccessTime();
            final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150);
            while (System.nanoTime() < end) {
                final long current = activity.getLastAccessTime();
                if (current < prev) {
                    regressed.set(true);
                    break;
                }
                prev = current;
                Thread.onSpinWait();
            }

            stop.set(true);
            for (final Thread t : readers) {
                t.join(5_000);
                assertFalse(t.isAlive(), "reader thread must terminate promptly");
            }
            assertNull(workerFailure.get(), () -> "worker failed: " + workerFailure.get());
            assertTrue(totalReads.get() > 100L, "expected meaningful concurrent read activity, got " + totalReads.get());
            assertFalse(regressed.get(), "lastAccessTime must never move backwards under concurrent reads");
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: {@code Entry.touch()} must NOT synchronize on the exposed {@code ActivityPrint}
     * passed to {@code testerForLoadingItemFromDiskToMemory}. Holding {@code activityPrint}'s
     * monitor while calling {@code remove(key)} must never deadlock with a concurrent reader's
     * {@code touch()} running under the shared read hold.
     */
    @Test
    void holdingActivityPrintMonitorDuringRemoveDoesNotDeadlockWithConcurrentTouch() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CountDownLatch readerInStore = new CountDownLatch(1);
        final CountDownLatch releaseReader = new CountDownLatch(1);
        final AtomicBoolean firstRead = new AtomicBoolean(true);
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] bytes) {
                backing.put(key, bytes.clone());
                return true;
            }

            @Override
            public byte[] get(final String key) {
                if (firstRead.compareAndSet(true, false)) {
                    readerInStore.countDown();
                    try {
                        releaseReader.await(5, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                final byte[] v = backing.get(key);
                return v == null ? null : v.clone();
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }

            @Override
            public void close() {
                backing.clear();
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, size) -> 2)
                .build();
        Thread readerThread = null;
        Thread removerThread = null;
        try {
            assertTrue(cache.put("k", new byte[] { 7 }));
            final var entry = entriesOf(cache).get("k");
            // Age lastAccessTime so touch() definitely enters its millisecond-advance slow path.
            setActivityTime(entry.activityPrint, "lastAccessTime", System.currentTimeMillis() - 10_000L);

            final java.util.concurrent.FutureTask<byte[]> reader = new java.util.concurrent.FutureTask<>(() -> cache.getOrNull("k"));
            readerThread = new Thread(reader);
            readerThread.setDaemon(true);
            readerThread.start();
            assertTrue(readerInStore.await(5, TimeUnit.SECONDS));

            // Hold the exposed ActivityPrint monitor while removing the same key (waits on entry.lockWrite()).
            final CountDownLatch removerHoldingActivityMonitor = new CountDownLatch(1);
            removerThread = new Thread(() -> {
                synchronized (entry.activityPrint) {
                    removerHoldingActivityMonitor.countDown();
                    cache.remove("k");
                }
            });
            removerThread.setDaemon(true);
            removerThread.start();
            assertTrue(removerHoldingActivityMonitor.await(5, TimeUnit.SECONDS));
            final Thread observedRemover = removerThread;
            awaitCondition("remover waiting for reader to release shared hold",
                    () -> observedRemover.getState() == Thread.State.WAITING || observedRemover.getState() == Thread.State.BLOCKED);

            // Release the reader: it now runs entry.touch() while remover holds synchronized(entry.activityPrint).
            releaseReader.countDown();

            assertArrayEquals(new byte[] { 7 }, reader.get(5, TimeUnit.SECONDS));
            readerThread.join(5_000);
            removerThread.join(5_000);
            assertFalse(readerThread.isAlive(), "reader must complete without deadlocking against Entry.touch()");
            assertFalse(removerThread.isAlive(), "remover must complete without deadlocking against Entry.touch()");
            assertFalse(cache.containsKey("k"));
        } finally {
            releaseReader.countDown();
            if (readerThread != null && readerThread.isAlive()) {
                readerThread.interrupt();
                readerThread.join(250);
            }
            if (removerThread != null && removerThread.isAlive()) {
                removerThread.interrupt();
                removerThread.join(250);
            }
            // Only close when no worker still holds lifecycleLock.readLock(); otherwise a regressed
            // deadlock would block indefinitely in cache.close() and hang the suite instead of failing.
            // Also detach the JVM shutdown hook on the deadlocked path so JVM exit does not hang in close().
            if ((readerThread == null || !readerThread.isAlive()) && (removerThread == null || !removerThread.isAlive())) {
                cache.close();
            } else {
                try {
                    final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
                    hookField.setAccessible(true);
                    final Thread hook = (Thread) hookField.get(cache);
                    if (hook != null) {
                        Runtime.getRuntime().removeShutdownHook(hook);
                        hookField.set(cache, null);
                    }
                } catch (final IllegalStateException ignored) {
                    // JVM is already shutting down; preserve the primary test failure.
                }
            }
        }
    }
}
