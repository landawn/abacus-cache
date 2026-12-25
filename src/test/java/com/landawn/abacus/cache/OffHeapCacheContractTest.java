/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.lang.foreign.Arena;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** Behavior shared by the Unsafe and foreign memory implementations. */
class OffHeapCacheContractTest {

    // Constructors

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void constructorCapacityOnly(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.UNSAFE ? new OffHeapCache<>(1) : new ForeignMemoryOffHeapCache<>(1);

        try {
            assertFalse(cache.isClosed());
            final byte[] value = { 1, 2, 3, 4 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void constructorCapacityAndEvictDelay(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.UNSAFE ? new OffHeapCache<>(1, 0L)
                : new ForeignMemoryOffHeapCache<>(1, 0L);

        try {
            final byte[] value = { 5, 6, 7 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
            assertNotNull(cache.stats());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void constructorCapacityEvictDelayLiveTimeIdleTime(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.UNSAFE ? new OffHeapCache<>(1, 0L, 60_000L, 60_000L)
                : new ForeignMemoryOffHeapCache<>(1, 0L, 60_000L, 60_000L);

        try {
            final byte[] value = { 8, 9 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /**
     * Documented full-constructor contract: unlike {@code Builder.build()}, the constructor performs no
     * {@code 0}-to-default substitution for {@code maxBlockSize}, so {@code 0} is rejected. The
     * invalid argument is detected before the native allocation, so the supplied store stays open
     * and owned by the caller.
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void fullConstructorZeroMaxBlockSizeRejectedWithoutClosingStore(final OffHeapBackend backend) {
        final OffHeapStore<String> store = mock(OffHeapStore.class);

        assertThrows(IllegalArgumentException.class, () -> {
            if (backend == OffHeapBackend.UNSAFE) {
                new OffHeapCache<String, byte[]>(1, 0, 0, 0, 0, 0f, null, null, store, false, null, null);
            } else {
                new ForeignMemoryOffHeapCache<String, byte[]>(1, 0, 0, 0, 0, 0f, null, null, store, false, null, null);
            }
        });
        verify(store, never()).close();
    }

    // Allocation and native copy hooks

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void repeatedAllocationCannotCreateAnUntrackedNativeRegion(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, 0);
        try {
            assertTrue(cache.put("key", new byte[] { 23 }));
            assertThrows(IllegalArgumentException.class, () -> cache.allocate(-1));
            assertThrows(IllegalStateException.class, () -> cache.allocate(0));
            assertThrows(IllegalStateException.class, () -> cache.allocate(64));
            assertThrows(IllegalStateException.class, () -> cache.allocate(Long.MAX_VALUE));
            assertArrayEquals(new byte[] { 23 }, cache.getOrNull("key"));
            assertTrue(cache.put("k2", new byte[] { 4, 5 }));
            assertArrayEquals(new byte[] { 4, 5 }, cache.getOrNull("k2"));
        } finally {
            cache.close();
        }
        assertThrows(IllegalArgumentException.class, () -> cache.allocate(-1));
        assertThrows(IllegalStateException.class, () -> cache.allocate(64));
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void nativeCopyHooksRejectNullArraysBeforeCopying(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.FOREIGN_MEMORY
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

    /**
     * The copy hooks take zero-based array indices on both sides (each backend adds any object
     * header offset itself) and absolute native addresses; the region's last byte is addressable.
     * Distinct source and destination indices expose an offset applied on the wrong side.
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void copyHooksApplyArrayIndicesAndNativeAddressesUpToTheRegionEnd(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, 0);
        try {
            final long lastThreeBytes = cache.baseAddress + cache.capacityInBytes - 3;
            cache.copyToMemory(lastThreeBytes, new byte[] { 1, 2, 3, 4, 5 }, 2, 3);

            final byte[] read = new byte[6];
            cache.copyFromMemory(lastThreeBytes, read, 1, 3);
            assertArrayEquals(new byte[] { 0, 3, 4, 5, 0, 0 }, read);

            cache.copyFromMemory(lastThreeBytes + 1, read, 4, 2);
            assertArrayEquals(new byte[] { 0, 3, 4, 5, 4, 5 }, read);
        } finally {
            cache.close();
        }
    }

    /**
     * Both backends validate heap-array and native-region bounds before touching memory, reject
     * post-close access and repeated deallocation with {@link IllegalStateException}, and check
     * bounds before liveness so an out-of-range copy after {@code close()} throws
     * {@link IndexOutOfBoundsException}.
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void copyHooksRejectOutOfRangeAccessAndPostCloseCalls(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, 0);
        final long base = cache.baseAddress;
        final long end = base + cache.capacityInBytes;

        try {
            cache.copyToMemory(end - 1, new byte[] { 7 }, 0, 1);

            // Negative array offsets (e.g. -1..-16) must throw IndexOutOfBoundsException rather than
            // accessing the byte[] JVM object header via Unsafe.
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[8], -1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[8], -16, 4));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[8], -1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[8], -16, 4));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[1], -1, 1));

            // Negative lengths and out-of-range array lengths / native pointer bounds.
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[1], 0, -1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[1], 0, -1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[1], 1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[4], 2, 3));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base, new byte[4], 2, 3));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base - 1, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(base - 1, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end - 1, new byte[2], 0, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end - 1, new byte[2], 0, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end, new byte[1], 0, 1));

            final byte[] last = new byte[1];
            cache.copyFromMemory(end - 1, last, 0, 1);
            assertArrayEquals(new byte[] { 7 }, last, "rejected copies must not have written anything");

            // Valid boundary write/read at last byte.
            cache.copyToMemory(end - 1, new byte[] { 42 }, 0, 1);
            final byte[] out = new byte[1];
            cache.copyFromMemory(end - 1, out, 0, 1);
            assertEquals(42, out[0]);
        } finally {
            cache.close();
        }

        // Post-close access and repeated deallocate fail deterministically.
        assertThrows(IllegalStateException.class, () -> cache.copyToMemory(base, new byte[1], 0, 1));
        assertThrows(IllegalStateException.class, () -> cache.copyFromMemory(base, new byte[1], 0, 1));
        assertThrows(IllegalStateException.class, cache::deallocate);

        // Bounds are checked before deallocation/arena liveness on both backends.
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end, new byte[1], 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end, new byte[1], 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(base, new byte[1], -1, 1));
    }

    // Key validation and value storage

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void keyedOperationsWithNullArgumentsRejectBeforeAccess(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, Account> cache = backend.create(1, 0);
        try {
            assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(null));
            assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
            assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
            assertThrows(IllegalArgumentException.class, () -> cache.put(null, new Account(), 0, 0));
            assertThrows(IllegalArgumentException.class, () -> cache.put("key", null, 0, 0));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void putWithAccountRoundTripsObject(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, Account> cache = backend.create(1, 0);
        try {
            final Account value = new Account();
            value.setFirstName("123");
            assertTrue(cache.put("account", value));
            assertEquals(value, cache.getOrNull("account"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest(name = "{0}: {1} bytes")
    @MethodSource("boundarySizes")
    void putAtAllocationBoundariesPreservesEveryByte(final OffHeapBackend backend, final int size) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(8, 0);
        try {
            final byte[] value = new byte[size];
            for (int i = 0; i < size; i++) {
                value[i] = (byte) (size * 31 + i);
            }
            assertTrue(cache.put("key", value));
            assertArrayEquals(value, cache.get("key").orElse(null));
        } finally {
            cache.close();
        }
    }

    /**
     * Fills a two-segment region up to its last 64-byte slot: 16,384 slots per segment exhaust
     * the 14-bit slot index, and the final copy ends exactly at the end of the
     * native region. Distinct per-entry payloads expose any overlapping or misplaced slot.
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void regionFilledToItsLastSlotRoundTripsEveryEntry(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.UNSAFE ? OffHeapCache.<String, byte[]> builder().capacityInMB(2).build()
                : ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(2).build();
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

    // Byte buffer copies

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void emptyBufferRequiresNoAccessToItsBackingMemory(final OffHeapBackend backend) {
        final ByteBuffer empty;
        try (Arena arena = Arena.ofConfined()) {
            empty = arena.allocate(8).asByteBuffer();
        }

        final AbstractOffHeapCache<String, ByteBuffer> cache = backend.create(1, 0);
        try {
            assertTrue(cache.put("empty", empty));
            assertEquals(0, cache.getOrNull("empty").capacity());
            assertEquals(0, cache.stats().dataSize());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void slicedDirectBuffersCopyTheWrittenPrefixAcrossFragments(final OffHeapBackend backend) {
        final int block = AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE;
        final int size = 4 * block + 19;
        final byte[] expected = new byte[size];
        for (int i = 0; i < size; i++) {
            expected[i] = (byte) (i + 31 * (i / block));
        }
        final ByteBuffer source = ByteBuffer.allocateDirect(size + 32).slice(11, size + 9).put(expected).asReadOnlyBuffer();
        source.order(ByteOrder.LITTLE_ENDIAN).position(7).mark().position(size);

        final AbstractOffHeapCache<String, ByteBuffer> cache = backend.create(2, 0);
        try {
            assertTrue(cache.put("first", ByteBuffer.allocate(block).position(block)));
            assertTrue(cache.put("second", ByteBuffer.allocate(block).position(block)));
            cache.remove("first"); // the first and second full chunks will occupy non-adjacent slots
            assertTrue(cache.put("key", source));
            assertEquals(size, source.position());
            assertEquals(size + 9, source.limit());
            assertEquals(7, source.reset().position());
            assertEquals(ByteOrder.LITTLE_ENDIAN, source.order());
            final ByteBuffer restored = cache.getOrNull("key");
            assertEquals(ByteOrder.BIG_ENDIAN, restored.order());
            assertArrayEquals(expected, restored.array());
            assertArrayEquals(new byte[block], cache.getOrNull("second").array());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void directBufferFillsAlternatingHolesWithoutOverwritingLiveNeighbors(final OffHeapBackend backend) {
        final int block = AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE;
        final int slots = AbstractOffHeapCache.SEGMENT_SIZE / block;
        final byte[] expected = new byte[slots / 2 * block];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) (1 + i / block);
        }
        final ByteBuffer filler = ByteBuffer.allocate(block).position(block);
        final AbstractOffHeapCache<String, ByteBuffer> cache = backend.create(1, 0);
        try {
            for (int i = 0; i < slots; i++) {
                assertTrue(cache.put("slot" + i, filler));
            }
            for (int i = 0; i < slots; i += 2) {
                cache.remove("slot" + i);
            }
            assertTrue(cache.put("target", ByteBuffer.allocateDirect(expected.length).put(expected)));
            assertArrayEquals(expected, cache.getOrNull("target").array());
            for (int i = 1; i < slots; i += 2) {
                assertArrayEquals(filler.array(), cache.getOrNull("slot" + i).array());
            }
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void contiguousCopiesRespectTheSliceOffsetAndShortLastBlockAcrossSegments(final OffHeapBackend backend) {
        final int block = AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE;
        // The short last block rounds up to a full slot in the second segment.
        final int size = AbstractOffHeapCache.SEGMENT_SIZE + 3 * block - 17;
        final byte[] input = new byte[size + 50];
        for (int i = 0; i < input.length; i++) {
            input[i] = (byte) (i + 31 * (i / block));
        }
        final ByteBuffer slice = ByteBuffer.wrap(input).slice(23, size + 9).position(size);
        final AbstractOffHeapCache<String, ByteBuffer> cache = backend.create(2, 0);
        try {
            assertTrue(cache.put("before", ByteBuffer.allocate(block).position(block)));
            assertTrue(cache.put("target", slice));
            assertTrue(cache.put("after", ByteBuffer.allocate(block).position(block)));
            assertEquals(size, slice.position());
            assertArrayEquals(Arrays.copyOfRange(input, 23, 23 + size), cache.getOrNull("target").array());
            assertArrayEquals(new byte[block], cache.getOrNull("before").array());
            assertArrayEquals(new byte[block], cache.getOrNull("after").array());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void fullCacheRejectsAnArraylessBufferWithoutReadingItsPayload(final OffHeapBackend backend) {
        final int size = AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE;
        final ByteBuffer buffer;
        try (Arena arena = Arena.ofConfined()) {
            buffer = arena.allocate(size).asByteBuffer().position(size);
        }

        final AbstractOffHeapCache<String, Object> cache = backend.create(1, 0);
        try {
            assertTrue(cache.put("filler", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            // The payload fits an empty cache. A premature read from the closed arena would throw.
            assertFalse(cache.put("rejected", buffer));
            assertFalse(cache.containsKey("rejected"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void bufferReadFailureReturnsEveryReservedSlot(final OffHeapBackend backend) {
        final int size = 3 * AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE + 17;
        final ByteBuffer buffer;
        try (Arena arena = Arena.ofConfined()) {
            buffer = arena.allocate(size).asByteBuffer().position(size);
        }

        final AbstractOffHeapCache<String, ByteBuffer> cache = backend.create(2, 0);
        try {
            assertThrows(IllegalStateException.class, () -> cache.put("key", buffer));
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertEquals(0, cache.size());

            final byte[] expected = new byte[size];
            for (int i = 0; i < size; i++) {
                expected[i] = (byte) (i * 31 + i / AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE);
            }
            final ByteBuffer source = ByteBuffer.wrap(expected).asReadOnlyBuffer().position(3).mark().position(size);
            assertTrue(cache.put("key", source));
            assertEquals(size, source.position());
            assertEquals(3, source.reset().position());
            assertArrayEquals(expected, cache.getOrNull("key").array());
        } finally {
            cache.close();
        }
    }

    // Removal and shutdown

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void removeAndClearUpdateKeysAndLifecycle(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, 0);
        try {
            assertTrue(cache.put("a", new byte[256]));
            assertTrue(cache.put("b", new byte[256]));
            assertTrue(cache.containsKey("a"));
            assertEquals(2, cache.size());
            assertEquals(Set.of("a", "b"), cache.keySet());
            cache.remove("a");
            assertNull(cache.getOrNull("a"));
            assertEquals(Set.of("b"), cache.keySet());
            cache.clear();
            assertEquals(0, cache.size());
            assertTrue(cache.keySet().isEmpty());
            assertFalse(cache.isClosed());
        } finally {
            cache.close();
        }
        cache.close();
        assertTrue(cache.isClosed());
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void putAfterCloseRejectsBeforeNativeCopy(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, 0);
        cache.close();
        assertThrows(IllegalStateException.class, () -> cache.put("key", new byte[] { 1, 2, 3 }));
    }

    // Statistics

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void statsAfterKnownTrafficReturnsAnImmutableSnapshot(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, 0);
        try {
            assertTrue(cache.put("key", new byte[256]));
            assertArrayEquals(new byte[256], cache.getOrNull("key"));
            assertNull(cache.getOrNull("missing"));
            final OffHeapCacheStats snapshot = cache.stats();
            assertEquals(1, snapshot.size());
            assertEquals(1, snapshot.putCount());
            assertEquals(2, snapshot.getCount());
            assertEquals(1, snapshot.hitCount());
            assertEquals(1, snapshot.missCount());
            assertEquals(256, snapshot.dataSize());
            cache.clear();
            assertEquals(0, cache.stats().size());
            assertEquals(0, cache.stats().dataSize());
            assertEquals(1, snapshot.size());
            assertEquals(256, snapshot.dataSize());
        } finally {
            cache.close();
        }
    }

    // Builder defaults

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void builderWithDefaultsStoresAndRetrievesBytes(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.createWithDefaults();
        try {
            final byte[] value = { 1, 2, 3 };
            assertTrue(cache.put("key", value));
            assertArrayEquals(value, cache.getOrNull("key"));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void builderWithNegativeEvictDelayDisablesEviction(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = backend.create(1, -1);
        try {
            assertTrue(cache.put("key", new byte[] { 1, 2, 3 }));
            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("key"));
        } finally {
            cache.close();
        }
    }

    // Fixtures

    /** A 64-byte payload whose first four bytes encode {@code i}, so every entry's bytes differ. */
    private static byte[] distinctSlotPayload(final int i) {
        final byte[] bytes = new byte[AbstractOffHeapCache.MIN_BLOCK_SIZE];

        for (int j = 0; j < bytes.length; j++) {
            bytes[j] = (byte) ((i >>> (j % 4) * 8) ^ j);
        }

        return bytes;
    }

    private static Stream<Arguments> boundarySizes() {
        final int[] sizes = { 0, 1, 63, 64, 65, 127, 128, 129, 8191, 8192, 8193, 16383, 16384, 16385, 24583, 1048575, 1048576, 1048577, 2097152, 3158073 };
        return Arrays.stream(OffHeapBackend.values()).flatMap(backend -> Arrays.stream(sizes).mapToObj(size -> Arguments.of(backend, size)));
    }
}
