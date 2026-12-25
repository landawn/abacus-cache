/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.bufferOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.markSpilled;
import static com.landawn.abacus.cache.OffHeapTestSupport.totalOccupiedSlots;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.foreign.Arena;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.landawn.abacus.type.ByteBufferType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.N;

/** Raw arrays and buffers across memory, disk and promotion paths. */
class OffHeapCacheBufferTest {

    // Raw deserialization

    /** {@code DESERIALIZER} returns the supplied array unchanged for a primitive {@code byte[]} type. */
    @Test
    void deserializerPrimitiveByteArray() {
        final byte[] raw = { 1, 2, 3, 4, 5 };
        final Type<?> type = N.typeOf(byte[].class);

        final Object result = AbstractOffHeapCache.DESERIALIZER.apply(raw, type);

        assertSame(raw, result, "primitive byte[] must be returned as-is without copying");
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

    // Reads from native memory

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

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void heapByteBufferStillReconstructsOnHeapForBothBackends(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, ByteBuffer> cache = backend == OffHeapBackend.FOREIGN_MEMORY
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

    @Test
    void directByteBufferMemoryReadsReturnHeapBuffers() {
        assertDirectByteBufferRoundTrip(false, false);
    }

    @Test
    void mappedByteBufferMemoryReadsReturnHeapBuffers(@TempDir final Path directory) throws Exception {
        assertMappedByteBufferRoundTrip(directory, false);
    }

    // Disk reads and promotion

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

    @Test
    void directByteBufferDiskReadsAndPromotionReturnHeapBuffers() {
        assertDirectByteBufferRoundTrip(true, false);
        assertDirectByteBufferRoundTrip(true, true);
    }

    @Test
    void mappedByteBufferDiskReadsAndPromotionReturnHeapBuffers(@TempDir final Path directory) throws Exception {
        assertMappedByteBufferRoundTrip(directory, true);
    }

    // Empty values and rejected writes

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

    // Fixtures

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
}
