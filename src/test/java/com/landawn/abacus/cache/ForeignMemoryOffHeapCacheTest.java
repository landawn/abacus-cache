/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.foreign.Arena;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

class ForeignMemoryOffHeapCacheTest {

    // Construction

    @Test
    void builderFunctionalArgumentsNullRejected() {
        final ForeignMemoryOffHeapCache.Builder<String, Account> builder = ForeignMemoryOffHeapCache.builder();

        assertThrows(IllegalArgumentException.class, () -> builder.serializer(null));
        assertThrows(IllegalArgumentException.class, () -> builder.deserializer(null));
        assertThrows(IllegalArgumentException.class, () -> builder.testerForLoadingItemFromDiskToMemory(null));
        assertThrows(IllegalArgumentException.class, () -> builder.storeSelector(null));
    }

    @Test
    void builderUsesTheConfiguredSerializationCallbacks() {
        final AtomicInteger writes = new AtomicInteger();
        final AtomicInteger reads = new AtomicInteger();
        final ForeignMemoryOffHeapCache<String, String> cache = ForeignMemoryOffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .serializer((value, output) -> {
                    writes.incrementAndGet();
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    output.write(bytes, 0, bytes.length);
                })
                .deserializer((bytes, type) -> {
                    reads.incrementAndGet();
                    return new String(bytes, StandardCharsets.UTF_8);
                })
                .build();
        try {
            assertTrue(cache.put("key", "custom payload"));
            assertEquals("custom payload", cache.getOrNull("key"));
            assertEquals(1, writes.get());
            assertEquals(1, reads.get());
        } finally {
            cache.close();
        }
    }

    /** {@code ForeignMemoryOffHeapCache(capacityInMB, evictDelay)} delegates to the default-TTL constructor. */
    @Test
    void constructorCapacityAndEvictDelay() {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = new ForeignMemoryOffHeapCache<>(1, 0L);

        try {
            final byte[] value = { 5, 6, 7 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
            assertNotNull(cache.stats());
        } finally {
            cache.close();
        }
    }

    /** {@code ForeignMemoryOffHeapCache(capacityInMB, evictDelay, defaultLiveTime, defaultMaxIdleTime)} full basic form. */
    @Test
    void constructorCapacityEvictDelayLiveTimeIdleTime() {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = new ForeignMemoryOffHeapCache<>(1, 0L, 60_000L, 60_000L);

        try {
            final byte[] value = { 8, 9 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /** {@code ForeignMemoryOffHeapCache(capacityInMB)} delegates to the (capacity, evictDelay=3000) constructor. */
    @Test
    void constructorCapacityOnly() {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = new ForeignMemoryOffHeapCache<>(1);

        try {
            assertFalse(cache.isClosed());
            final byte[] value = { 1, 2, 3, 4 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /**
     * Documented full-constructor contract: unlike {@code Builder.build()}, the constructor performs no
     * {@code 0}-to-default substitution for {@code maxBlockSize}, so {@code 0} is rejected. The
     * invalid argument is detected before the arena is created, so the supplied store stays open
     * and owned by the caller.
     */
    @Test
    void fullConstructorZeroMaxBlockSizeRejectedWithoutClosingStore() {
        final AtomicBoolean storeClosed = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return false;
            }

            @Override
            public boolean remove(final String key) {
                return false;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };

        assertThrows(IllegalArgumentException.class,
                () -> new ForeignMemoryOffHeapCache<String, byte[]>(1, 0, 0, 0, 0, 0f, null, null, store, false, null, null));
        assertFalse(storeClosed.get());
    }

    // Allocation and cleanup

    /**
     * Exercises the failure branch of {@code allocate()} directly: {@code Arena.allocate} rejects
     * an overflowing size with {@link OutOfMemoryError} and a negative size with
     * {@link IllegalArgumentException}. The failure must propagate unchanged (the fresh arena is
    /**
     * Direct {@link ForeignMemoryOffHeapCache#allocate(long)} failures on an uninitialized instance
     * must close the temporary arena without self-suppression and propagate the allocation error.
     */
    @Test
    void allocateDirectFailureRethrowsWithoutLeakingArena() {
        final ForeignMemoryOffHeapCache<?, ?> uninitialized = Mockito.mock(ForeignMemoryOffHeapCache.class, Mockito.CALLS_REAL_METHODS);

        final OutOfMemoryError oom = assertThrows(OutOfMemoryError.class, () -> uninitialized.allocate(Long.MAX_VALUE));
        assertEquals(0, oom.getSuppressed().length);
        assertThrows(IllegalArgumentException.class, () -> uninitialized.allocate(-1L));
    }

    /**
     * Re-invoking {@link ForeignMemoryOffHeapCache#allocate(long)} on an already-allocated cache
     * must fail fast with {@link IllegalStateException} rather than leaking the live {@link Arena}.
     */
    @Test
    void allocateOnAlreadyAllocatedCacheThrowsIllegalStateExceptionAndPreservesLiveSegment() {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(1).build();

        try {
            final byte[] value = { 1, 2, 3 };
            assertTrue(cache.put("k", value));

            assertThrows(IllegalStateException.class, () -> cache.allocate(64L));
            assertThrows(IllegalStateException.class, () -> cache.allocate(Long.MAX_VALUE));

            assertArrayEquals(value, cache.getOrNull("k"));
            assertTrue(cache.put("k2", new byte[] { 4, 5 }));
            assertArrayEquals(new byte[] { 4, 5 }, cache.getOrNull("k2"));
        } finally {
            cache.close();
        }
    }

    /**
     * A capacity of {@code Integer.MAX_VALUE} MB (~2 PB) is impossible to satisfy, so construction
     * must fail with {@link OutOfMemoryError} rather than return a half-built cache. (It fails while
     * sizing the base-class segment table, before {@code allocate()} is reached; the arena-cleanup
     * branch of {@code allocate()} itself is covered by
     * {@link #allocateDirectFailureRethrowsWithoutLeakingArena()} and
     * {@link #allocationFailureRetainsItsIdentityWhenArenaCleanupAlsoFails(boolean)}.)
     */
    @Test
    void impossibleCapacityFailsConstructionWithOutOfMemoryError() {
        assertThrows(OutOfMemoryError.class, () -> new ForeignMemoryOffHeapCache<String, byte[]>(Integer.MAX_VALUE));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void allocationFailureRetainsItsIdentityWhenArenaCleanupAlsoFails(final boolean reusedFailure) {
        final ForeignMemoryOffHeapCache<?, ?> uninitialized = Mockito.mock(ForeignMemoryOffHeapCache.class, Mockito.CALLS_REAL_METHODS);
        final IllegalStateException allocationFailure = new IllegalStateException("allocation failed");
        final IllegalStateException cleanupFailure = reusedFailure ? allocationFailure : new IllegalStateException("arena close failed");
        try (Arena actual = Arena.ofShared()) {
            final Arena failing = Mockito.spy(actual);
            Mockito.doThrow(allocationFailure).when(failing).allocate(64L, AbstractOffHeapCache.MIN_BLOCK_SIZE);
            Mockito.doThrow(cleanupFailure).when(failing).close();
            try (MockedStatic<Arena> arenas = Mockito.mockStatic(Arena.class)) {
                arenas.when(Arena::ofShared).thenReturn(failing);
                assertSame(allocationFailure, assertThrows(IllegalStateException.class, () -> uninitialized.allocate(64)));
            }
            assertEquals(reusedFailure ? 0 : 1, allocationFailure.getSuppressed().length);
            if (!reusedFailure) {
                assertSame(cleanupFailure, allocationFailure.getSuppressed()[0]);
            }
        }
    }

    @Test
    void deallocationBeforeArenaInitializationIsHarmless() {
        final ForeignMemoryOffHeapCache<?, ?> uninitialized = Mockito.mock(ForeignMemoryOffHeapCache.class, Mockito.CALLS_REAL_METHODS);
        assertDoesNotThrow(uninitialized::deallocate);
    }

    /** {@code close()} releases the arena, and a repeated {@code close()} must not try to close it again. */
    @Test
    void closeReleasesTheArenaExactlyOnce() throws Exception {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(1).build();
        final Field arenaField = ForeignMemoryOffHeapCache.class.getDeclaredField("arena");
        arenaField.setAccessible(true);
        final Arena arena = (Arena) arenaField.get(cache);

        try {
            assertTrue(arena.scope().isAlive());
        } finally {
            cache.close();
        }

        assertFalse(arena.scope().isAlive());
        assertDoesNotThrow(cache::close);
        // The documented hook contract, shared with OffHeapCache: a second deallocation is rejected.
        assertThrows(IllegalStateException.class, cache::deallocate);
    }

    /**
     * Documented copy-hook contract, shared with the {@code Unsafe} variant: every copy is bounds-checked
     * against the arena's segment and the heap array, failing with {@link IndexOutOfBoundsException}
     * without touching memory, and any access after {@code close()} fails with
     * {@link IllegalStateException} instead of reading released memory.
     */
    @Test
    void copyHooksRejectOutOfRangeAccessAndUseAfterClose() {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(1).build();
        final long base = cache.baseAddress;
        final long end = base + cache.capacityInBytes;

        try {
            cache.copyToMemory(end - 1, new byte[] { 7 }, 0, 1);

            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end - 1, new byte[2], 0, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end - 1, new byte[2], 0, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base - 1, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base - 1, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[1], 0, -1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[1], 0, -1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[1], 1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[1], -1, 1));

            final byte[] last = new byte[1];
            cache.copyFromMemory(end - 1, last, 0, 1);
            assertArrayEquals(new byte[] { 7 }, last, "rejected copies must not have written anything");
        } finally {
            cache.close();
        }

        assertThrows(IllegalStateException.class, () -> cache.copyFromMemory(base, new byte[1], 0, 1));
        assertThrows(IllegalStateException.class, () -> cache.copyToMemory(base, new byte[1], 0, 1));
        // Bounds are checked before the arena's liveness, the precedence OffHeapCache shares.
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end, new byte[1], 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end, new byte[1], 0, 1));
    }

    /**
     * A construction step after the native allocation fails (here: registering the shutdown hook
     * while the JVM is shutting down). The constructor's cleanup must close the freshly created
     * arena (no native leak), close the store it took ownership of, and rethrow the original failure
     * unchanged, mirroring OffHeapCache.
     */
    @Test
    void constructorFailureAfterAllocateClosesTheArenaAndTheStore() {
        // Initialize the shared scheduler before Runtime is mocked: its static initializer registers
        // a shutdown hook through Runtime too.
        assertNotNull(AbstractOffHeapCache.SCHEDULED_EXECUTOR);

        final Runtime runtime = Mockito.mock(Runtime.class);
        final IllegalStateException shutdownFailure = new IllegalStateException("JVM shutting down");
        Mockito.doThrow(shutdownFailure).when(runtime).addShutdownHook(Mockito.any(Thread.class));

        final AtomicBoolean storeClosed = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return false;
            }

            @Override
            public boolean remove(final String key) {
                return false;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };

        final Arena arena = Arena.ofShared();

        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class);
             MockedStatic<Arena> arenas = Mockito.mockStatic(Arena.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            arenas.when(Arena::ofShared).thenReturn(arena);

            final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> new ForeignMemoryOffHeapCache<String, byte[]>(1,
                    AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0L, 60_000L, 60_000L, 0f, null, null, store, false, null, null));

            assertSame(shutdownFailure, thrown);
            assertEquals(0, thrown.getSuppressed().length);
            assertFalse(arena.scope().isAlive(), "the arena allocated before the failure must be closed");
            assertTrue(storeClosed.get());
        } finally {
            if (arena.scope().isAlive()) {
                arena.close();
            }
        }
    }

    @Test
    void builderExplicitSettersAndGettersConfigureCacheCleanly() {
        final ForeignMemoryOffHeapCache.Builder<String, byte[]> builder = ForeignMemoryOffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .maxBlockSizeInBytes(4096)
                .evictDelay(0)
                .defaultLiveTime(120_000L)
                .defaultMaxIdleTime(60_000L)
                .vacatingFactor(0.25f)
                .offHeapStore(null)
                .statsTimeOnDisk(false);

        assertEquals(1, builder.capacityInMB());
        assertEquals(4096, builder.maxBlockSizeInBytes());
        assertEquals(0L, builder.evictDelay());
        assertEquals(120_000L, builder.defaultLiveTime());
        assertEquals(60_000L, builder.defaultMaxIdleTime());
        assertEquals(0.25f, builder.vacatingFactor());
        assertEquals(null, builder.offHeapStore());
        assertEquals(false, builder.statsTimeOnDisk());

        final ForeignMemoryOffHeapCache<String, byte[]> cache = builder.build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /**
     * Fills a two-segment region up to its last 64-byte slot: 16384 slots per segment is the largest
     * slot index the 14-bit slot handle encodes, and the final copy ends exactly at the end of the
     * segment. The bounds-checked copy rejects any offset past the region, and distinct per-entry
     * payloads expose any overlapping or misplaced slot.
     */
    @Test
    void regionFilledToItsLastSlotRoundTripsEveryEntry() {
        final ForeignMemoryOffHeapCache<String, byte[]> cache = ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(2).build();
        final int slotCount = 2 * AbstractOffHeapCache.SEGMENT_SIZE / AbstractOffHeapCache.MIN_BLOCK_SIZE;

        try {
            for (int i = 0; i < slotCount; i++) {
                assertTrue(cache.put("k" + i, distinctSlotPayload(i)), "slot " + i);
            }

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(stats.allocatedMemory(), stats.occupiedMemory());
            assertEquals(Map.of(64, Map.of(0, slotCount / 2, 1, slotCount / 2)), stats.occupiedSlots());

            for (int i = 0; i < slotCount; i++) {
                assertArrayEquals(distinctSlotPayload(i), cache.getOrNull("k" + i), "slot " + i);
            }
        } finally {
            cache.close();
        }
    }

    /** A 64-byte payload whose first four bytes encode {@code i}, so every entry's bytes differ. */
    private static byte[] distinctSlotPayload(final int i) {
        final byte[] bytes = new byte[AbstractOffHeapCache.MIN_BLOCK_SIZE];

        for (int j = 0; j < bytes.length; j++) {
            bytes[j] = (byte) ((i >>> (j % 4) * 8) ^ j);
        }

        return bytes;
    }

    @Test
    void directBuffersRespectTheSubclassCopyHook() {
        final AtomicInteger copied = new AtomicInteger();
        final ForeignMemoryOffHeapCache<String, ByteBuffer> cache = new ForeignMemoryOffHeapCache<>(1, 0L) {
            @Override
            protected void copyToMemory(final long address, final byte[] bytes, final int offset, final int length) {
                copied.addAndGet(length);
                super.copyToMemory(address, bytes, offset, length);
            }
        };
        try {
            final ByteBuffer input = ByteBuffer.allocateDirect(8).putInt(42);
            assertTrue(cache.put("key", input));
            assertEquals(Integer.BYTES, copied.get());
            assertEquals(42, cache.getOrNull("key").getInt(0));
            assertEquals(Integer.BYTES, input.position());
        } finally {
            cache.close();
        }
    }

    /** Direct, read-only, single-slot, multi-slot, and empty ByteBuffers copy directly into FFM memory. */
    @Test
    void directAndReadOnlyByteBuffersRoundTripWithoutMutatingBufferState() {
        final ForeignMemoryOffHeapCache<String, ByteBuffer> cache = ForeignMemoryOffHeapCache.<String, ByteBuffer> builder()
                .capacityInMB(4)
                .maxBlockSizeInBytes(1024)
                .evictDelay(0)
                .build();
        try {
            final byte[] smallBytes = new byte[120];
            for (int i = 0; i < smallBytes.length; i++) {
                smallBytes[i] = (byte) (i * 7 + 3);
            }
            final ByteBuffer directSmall = ByteBuffer.allocateDirect(200);
            directSmall.put(smallBytes);
            directSmall.limit(180);

            final byte[] multiBytes = new byte[2500];
            for (int i = 0; i < multiBytes.length; i++) {
                multiBytes[i] = (byte) (i * 13 + 1);
            }
            final ByteBuffer readOnlyDirectMulti = ByteBuffer.allocateDirect(multiBytes.length).put(multiBytes).asReadOnlyBuffer();
            final ByteBuffer readOnlyHeap = ByteBuffer.wrap(smallBytes).position(smallBytes.length).asReadOnlyBuffer();
            final ByteBuffer emptyDirect = ByteBuffer.allocateDirect(16);

            assertTrue(cache.put("direct-small", directSmall));
            assertTrue(cache.put("ro-direct-multi", readOnlyDirectMulti));
            assertTrue(cache.put("ro-heap", readOnlyHeap));
            assertTrue(cache.put("empty-direct", emptyDirect));

            // Source buffer position/limit must be completely untouched.
            assertEquals(smallBytes.length, directSmall.position());
            assertEquals(180, directSmall.limit());
            assertEquals(multiBytes.length, readOnlyDirectMulti.position());

            final ByteBuffer gotSmall = cache.getOrNull("direct-small");
            gotSmall.flip();
            final byte[] actualSmall = new byte[gotSmall.remaining()];
            gotSmall.get(actualSmall);
            assertArrayEquals(smallBytes, actualSmall);

            final ByteBuffer gotMulti = cache.getOrNull("ro-direct-multi");
            gotMulti.flip();
            final byte[] actualMulti = new byte[gotMulti.remaining()];
            gotMulti.get(actualMulti);
            assertArrayEquals(multiBytes, actualMulti);

            final ByteBuffer gotRoHeap = cache.getOrNull("ro-heap");
            gotRoHeap.flip();
            final byte[] actualRoHeap = new byte[gotRoHeap.remaining()];
            gotRoHeap.get(actualRoHeap);
            assertArrayEquals(smallBytes, actualRoHeap);

            final ByteBuffer gotEmpty = cache.getOrNull("empty-direct");
            assertEquals(0, gotEmpty.position());
            assertEquals(0, gotEmpty.limit());
        } finally {
            cache.close();
        }
    }

}
