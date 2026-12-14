/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Randomized put/get/remove/clear traffic over both backends, mixing single-slot and multi-chunk
 * values, memory/disk/default routing, promotion, rejected and throwing store writes, memory
 * pressure (and so vacate passes), and expiry. After each burst the cache's accounting is compared
 * with its own entry index: entry counts, memory and data gauges, per-segment slot occupancy, and
 * the absence of store bytes that no disk entry owns.
 */
class OffHeapCacheRandomizedTest {

    private static final String STORE_FAILURE = "simulated store write failure";

    /** Low bits of a slot handle that hold the slot's index within its segment (see AbstractOffHeapCache). */
    private static final int SLOT_INDEX_BITS = 14;

    /**
     * Single thread against a model: a value read back is always the last one stored for its key. After
     * every operation, once any vacate pass has finished, the model is reconciled with the entry index:
     * the mappings that disappeared must be memory entries (nothing expires here, and a vacate pass
     * evicts only memory entries), as many as the evictions counted meanwhile, and the index holds no
     * key the model lacks. A stored key therefore never reads as absent.
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void randomTrafficKeepsValuesAndAccountingConsistent(final OffHeapBackend backend) throws Exception {
        for (int seed = 0; seed < 8; seed++) {
            final int currentSeed = seed;
            final Random random = new Random(seed);
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            // Even seeds use the default block size and odd seeds a custom one, so both layouts run.
            final int maxBlockSize = seed % 2 == 0 ? 0 : 1024 * (1 + random.nextInt(64));
            final OffHeapStore<String> store = store(backing, new Random(seed * 31L));
            final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.UNSAFE
                    ? OffHeapCache.<String, byte[]> builder()
                            .capacityInMB(4)
                            .maxBlockSizeInBytes(maxBlockSize)
                            .evictDelay(0)
                            .offHeapStore(store)
                            .storeSelector(OffHeapCacheRandomizedTest::route)
                            .testerForLoadingItemFromDiskToMemory((activity, size, readMillis) -> true)
                            .build()
                    : ForeignMemoryOffHeapCache.<String, byte[]> builder()
                            .capacityInMB(4)
                            .maxBlockSizeInBytes(maxBlockSize)
                            .evictDelay(0)
                            .offHeapStore(store)
                            .storeSelector(OffHeapCacheRandomizedTest::route)
                            .testerForLoadingItemFromDiskToMemory((activity, size, readMillis) -> true)
                            .build();
            final Map<String, Stored> model = new HashMap<>();
            long evictionsSeen = 0;

            try {
                for (int op = 0; op < 1500; op++) {
                    final int currentOp = op;
                    final String key = "k" + random.nextInt(60);
                    final int action = random.nextInt(10);

                    if (action < 5) {
                        final byte[] value = new byte[random.nextInt(4) == 0 ? random.nextInt(600_000) : random.nextInt(9000)];
                        random.nextBytes(value);

                        if (put(cache, key, value)) {
                            model.put(key, new Stored(value, isOnDisk(cache, key)));
                        }
                    } else if (action < 8) {
                        final Stored stored = model.get(key);
                        final byte[] read = cache.getOrNull(key);

                        if (stored == null) {
                            assertNull(read, () -> "seed " + currentSeed + ": absent key " + key + " read as present");
                        } else {
                            // Reconciled after the previous operation, and no vacate pass runs during a read.
                            assertNotNull(read, () -> "seed " + currentSeed + ": " + key + " read as a miss");
                            assertArrayEquals(stored.value(), read, () -> "seed " + currentSeed + ", key " + key);
                            // A disk read may have promoted the entry to memory.
                            model.put(key, new Stored(stored.value(), isOnDisk(cache, key)));
                        }
                    } else if (action < 9) {
                        cache.remove(key);
                        model.remove(key);
                    } else if (random.nextInt(20) == 0) {
                        cache.clear();
                        model.clear();
                    }

                    evictionsSeen = reconcile(cache, model, evictionsSeen, () -> "seed " + currentSeed + ", op " + currentOp);

                    if (op % 100 == 0) {
                        assertConsistent(cache, backing);
                    }
                }

                assertConsistent(cache, backing);
                cache.clear();
                assertConsistent(cache, backing);
                assertTrue(cache.stats().occupiedSlots().isEmpty(), () -> "segments left after clear(): " + cache.stats().occupiedSlots());
            } finally {
                cache.close();
            }
        }
    }

    /** Concurrent writers, readers, removers, and clears over a few keys, with expiry and maintenance. */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void concurrentRandomTrafficNeverReturnsATornValueAndKeepsAccountingConsistent(final OffHeapBackend backend) throws Exception {
        // The payload check below can only catch another key's value if no two keys share a payload,
        // at any length (byte 0 holds the key's index).
        for (final int size : new int[] { 1, 2, 16, 8192 }) {
            for (int a = 0; a < 30; a++) {
                for (int b = a + 1; b < 30; b++) {
                    final int keyA = a;
                    final int keyB = b;
                    assertFalse(java.util.stream.IntStream.range(0, size).allMatch(i -> payloadByte(keyA, size, i) == payloadByte(keyB, size, i)),
                            () -> "keys " + keyA + " and " + keyB + " share a payload pattern at size " + size);
                }
            }
        }

        for (int round = 0; round < 3; round++) {
            final Map<String, byte[]> backing = new ConcurrentHashMap<>();
            final OffHeapStore<String> store = store(backing, null);
            final long evictDelay = round == 1 ? 1 : 0;
            final long liveTime = round == 2 ? 5 : 0;
            final AbstractOffHeapCache<String, byte[]> cache = backend == OffHeapBackend.UNSAFE
                    ? OffHeapCache.<String, byte[]> builder()
                            .capacityInMB(3)
                            .evictDelay(evictDelay)
                            .defaultLiveTime(liveTime)
                            .offHeapStore(store)
                            .storeSelector((key, value, size) -> Math.floorMod(key.hashCode() + size, 4) == 0 ? 2 : 0)
                            .testerForLoadingItemFromDiskToMemory((activity, size, readMillis) -> true)
                            .build()
                    : ForeignMemoryOffHeapCache.<String, byte[]> builder()
                            .capacityInMB(3)
                            .evictDelay(evictDelay)
                            .defaultLiveTime(liveTime)
                            .offHeapStore(store)
                            .storeSelector((key, value, size) -> Math.floorMod(key.hashCode() + size, 4) == 0 ? 2 : 0)
                            .testerForLoadingItemFromDiskToMemory((activity, size, readMillis) -> true)
                            .build();
            final ExecutorService pool = Executors.newFixedThreadPool(6);

            try {
                final List<Future<?>> workers = new ArrayList<>();

                for (int t = 0; t < 6; t++) {
                    final Random random = new Random(round * 100L + t);

                    workers.add(pool.submit(() -> {
                        for (int op = 0; op < 1500; op++) {
                            final int keyIndex = random.nextInt(30);
                            final String key = "k" + keyIndex;
                            final int action = random.nextInt(10);

                            if (action < 5) {
                                // Every byte depends on the key, the value's length, and its position,
                                // so a torn, reordered, or other key's value shows up without a shared model.
                                final int size = 1 + (random.nextInt(4) == 0 ? random.nextInt(300_000) : random.nextInt(9000));
                                final byte[] value = new byte[size];
                                for (int i = 0; i < size; i++) {
                                    value[i] = payloadByte(keyIndex, size, i);
                                }
                                cache.put(key, value);
                            } else if (action < 8) {
                                final byte[] read = cache.getOrNull(key);

                                if (read != null) {
                                    for (int i = 0; i < read.length; i++) {
                                        if (read[i] != payloadByte(keyIndex, read.length, i)) {
                                            throw new AssertionError("torn or foreign value for " + key + " (" + read.length + " bytes, byte " + i + ")");
                                        }
                                    }
                                }
                            } else if (action < 9) {
                                cache.remove(key);
                            } else if (random.nextInt(50) == 0) {
                                cache.clear();
                            }
                        }

                        return null;
                    }));
                }

                for (final Future<?> worker : workers) {
                    worker.get(60, TimeUnit.SECONDS);
                }

                assertConsistent(cache, backing);
                cache.clear();
                assertConsistent(cache, backing);
                assertTrue(cache.stats().occupiedSlots().isEmpty(), () -> "segments left after clear(): " + cache.stats().occupiedSlots());
            } finally {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
                cache.close();
            }
        }
    }

    private static int route(final String key, final byte[] value, final int size) {
        if (Math.floorMod(key.hashCode() + size, 5) == 0) {
            return 2;
        }

        return Math.floorMod(key.hashCode(), 7) == 0 ? 1 : 0;
    }

    private static boolean put(final AbstractOffHeapCache<String, byte[]> cache, final String key, final byte[] value) {
        try {
            return cache.put(key, value);
        } catch (final IllegalStateException e) {
            if (!STORE_FAILURE.equals(e.getMessage())) {
                throw e;
            }

            return false; // a throwing store write leaves the prior mapping unchanged, like a rejection
        }
    }

    /** A map-backed store; with a {@code random}, about 10% of its writes are rejected and 10% throw. */
    private static OffHeapStore<String> store(final Map<String, byte[]> backing, final Random random) {
        return new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                if (random != null) {
                    final int roll = random.nextInt(10);

                    if (roll == 0) {
                        return false;
                    } else if (roll == 1) {
                        throw new IllegalStateException(STORE_FAILURE);
                    }
                }

                backing.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };
    }

    /**
     * Waits for a pending vacate pass, then, holding the lifecycle write lock so that no maintenance
     * pass runs meanwhile, compares the statistics with the entry index and the store contents.
     */
    private static void assertConsistent(final AbstractOffHeapCache<String, byte[]> cache, final Map<String, byte[]> backing) throws Exception {
        final AtomicBoolean vacating = (AtomicBoolean) field("vacating").get(cache);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);

        while (vacating.get() && System.nanoTime() - deadline < 0) {
            Thread.sleep(1);
        }

        final ReentrantReadWriteLock lifecycleLock = (ReentrantReadWriteLock) field("lifecycleLock").get(cache);
        lifecycleLock.writeLock().lock();

        try {
            @SuppressWarnings("unchecked")
            final Map<String, AbstractOffHeapCache.Entry<byte[]>> entries = (Map<String, AbstractOffHeapCache.Entry<byte[]>>) field("entries").get(cache);
            final OffHeapCacheStats stats = cache.stats();
            // Each dedicated segment's slot size, from the allocator's own per-segment counts.
            final Map<Integer, Integer> slotSizeOfSegment = new HashMap<>();
            final Map<Integer, Integer> reportedUsedPerSegment = new HashMap<>();
            stats.occupiedSlots().forEach((slotSize, perSegment) -> perSegment.forEach((segment, used) -> {
                slotSizeOfSegment.put(segment, slotSize);

                if (used > 0) { // an emptied segment stays dedicated until the allocator reclaims it
                    reportedUsedPerSegment.put(segment, used);
                }
            }));

            long liveEntries = 0;
            long diskEntries = 0;
            long occupiedMemory = 0;
            long dataSize = 0;
            long dataSizeOnDisk = 0;
            final Map<Integer, Integer> ownedPerSegment = new HashMap<>();
            final Set<Long> ownedSlots = new HashSet<>();

            for (final Map.Entry<String, AbstractOffHeapCache.Entry<byte[]>> mapping : entries.entrySet()) {
                final AbstractOffHeapCache.Entry<byte[]> entry = mapping.getValue();

                if (entry.freed) {
                    continue;
                }

                liveEntries++;
                dataSize += entry.size;

                if (entry.isMemory()) {
                    final long[] entrySlots = entry.extraSlots == null ? new long[] { entry.firstSlot } : entry.extraSlots;
                    final List<Integer> actualSlotSizes = new ArrayList<>();

                    for (final long slot : entrySlots) {
                        final int segment = (int) (slot >>> SLOT_INDEX_BITS);
                        assertTrue(ownedSlots.add(slot), () -> "slot " + slot + " is owned twice; second owner " + mapping.getKey());
                        assertTrue(slotSizeOfSegment.containsKey(segment), () -> mapping.getKey() + " owns a slot in undedicated segment " + segment);
                        ownedPerSegment.merge(segment, 1, Integer::sum);
                        actualSlotSizes.add(slotSizeOfSegment.get(segment));
                    }

                    // In chunk order: reads copy full blocks first and the short tail last.
                    assertEquals(expectedSlotSizes(entry.size, cache.maxBlockSize), actualSlotSizes,
                            () -> "slot sizes of " + mapping.getKey() + " (" + entry.size + " bytes), in chunk order");
                    occupiedMemory += occupiedMemoryOf(entry.size, cache.maxBlockSize);
                } else {
                    diskEntries++;
                    dataSizeOnDisk += entry.size;
                    assertEquals(entry.size, backing.get(mapping.getKey()).length, () -> "store bytes of " + mapping.getKey());
                }
            }

            assertEquals(liveEntries, stats.size(), "size");
            assertEquals(diskEntries, stats.sizeOnDisk(), "sizeOnDisk");
            assertEquals(occupiedMemory, stats.occupiedMemory(), "occupiedMemory");
            assertEquals(dataSize, stats.dataSize(), "dataSize");
            assertEquals(dataSizeOnDisk, stats.dataSizeOnDisk(), "dataSizeOnDisk");
            // Per segment, not just in total: a surplus in one segment cannot hide a deficit in another.
            assertEquals(reportedUsedPerSegment, ownedPerSegment, "occupied slots per segment");

            // Every owned slot is allocated in its segment, and each segment allocates exactly its owned slots.
            final AbstractOffHeapCache.Segment[] segments = (AbstractOffHeapCache.Segment[]) field("segments").get(cache);
            for (final long slot : ownedSlots) {
                final AbstractOffHeapCache.Segment segment = segments[(int) (slot >>> SLOT_INDEX_BITS)];
                final int slotIndex = (int) (slot & ((1 << SLOT_INDEX_BITS) - 1));
                assertTrue(slotIndex < segment.slotCount, () -> "slot " + slot + " is beyond its segment's " + segment.slotCount + " slots");
                assertTrue(segment.slotBits.get(slotIndex), () -> "slot " + slot + " is owned but not allocated");
            }
            for (final AbstractOffHeapCache.Segment segment : segments) {
                if (segment == null) {
                    continue; // segments are created on first use
                }

                assertEquals(segment.used, segment.slotBits.cardinality(), () -> "allocation bits of segment " + segment.index);
                assertEquals(ownedPerSegment.getOrDefault(segment.index, 0), segment.used, () -> "owned slots of segment " + segment.index);
            }

            for (final String key : backing.keySet()) {
                final AbstractOffHeapCache.Entry<byte[]> entry = entries.get(key);
                assertTrue(entry != null && !entry.isMemory() && !entry.freed, () -> "store bytes no disk entry owns: " + key);
            }
        } finally {
            lifecycleLock.writeLock().unlock();
        }
    }

    /** The slot sizes a memory entry of {@code size} bytes occupies: full blocks, then a rounded-up last chunk. */
    private static List<Integer> expectedSlotSizes(final int size, final int maxBlockSize) {
        final List<Integer> sizes = new ArrayList<>();

        if (size <= maxBlockSize) {
            sizes.add((int) slotSize(size));
            return sizes;
        }

        final int chunks = (int) (((long) size + maxBlockSize - 1) / maxBlockSize);
        for (int i = 0; i < chunks - 1; i++) {
            sizes.add(maxBlockSize);
        }
        sizes.add((int) slotSize(size - (chunks - 1) * maxBlockSize));
        return sizes;
    }

    /** Byte {@code position} of a concurrent-test value: the key's index first, then {@link #patternByte}. */
    private static byte payloadByte(final int keyIndex, final int size, final int position) {
        return position == 0 ? (byte) keyIndex : patternByte(keyIndex, size, position);
    }

    /** A byte that depends on the key, the value's length, and the position within the value. */
    private static byte patternByte(final int keyIndex, final int size, final int position) {
        // A 64-bit finalizer (MurmurHash3's fmix64) over all three inputs: a weak mix let distinct keys
        // produce identical patterns.
        long z = keyIndex * 0x9E3779B97F4A7C15L + size * 0xC2B2AE3D27D4EB4FL + position * 0x165667B19E3779F9L;
        z = (z ^ z >>> 33) * 0xFF51AFD7ED558CCDL;
        z = (z ^ z >>> 33) * 0xC4CEB9FE1A85EC53L;
        return (byte) (z ^ z >>> 33);
    }

    /** Whether {@code key} is mapped to any entry not yet freed. */
    private static boolean isMapped(final AbstractOffHeapCache<String, byte[]> cache, final String key) throws ReflectiveOperationException {
        @SuppressWarnings("unchecked")
        final Map<String, AbstractOffHeapCache.Entry<byte[]>> entries = (Map<String, AbstractOffHeapCache.Entry<byte[]>>) field("entries").get(cache);
        final AbstractOffHeapCache.Entry<byte[]> entry = entries.get(key);
        return entry != null && !entry.freed;
    }

    /** Whether {@code key} currently maps to a live disk-backed entry. */
    private static boolean isOnDisk(final AbstractOffHeapCache<String, byte[]> cache, final String key) throws ReflectiveOperationException {
        @SuppressWarnings("unchecked")
        final Map<String, AbstractOffHeapCache.Entry<byte[]>> entries = (Map<String, AbstractOffHeapCache.Entry<byte[]>>) field("entries").get(cache);
        final AbstractOffHeapCache.Entry<byte[]> entry = entries.get(key);
        return entry != null && !entry.freed && !entry.isMemory();
    }

    /** The model's view of a stored value: its bytes and its residence after the last operation on it. */
    private record Stored(byte[] value, boolean onDisk) {
    }

    /**
     * Waits for any vacate pass to finish, then checks that every model key the index no longer maps
     * was a memory entry and that there are exactly as many of them as evictions counted since
     * {@code evictionsSeen}, drops them from the model, and checks that the index maps no other key.
     *
     * @return the eviction count now
     */
    private static long reconcile(final AbstractOffHeapCache<String, byte[]> cache, final Map<String, Stored> model, final long evictionsSeen,
            final java.util.function.Supplier<String> where) throws Exception {
        awaitNoVacatePass(cache);

        final long evictions = cache.stats().evictionCount();
        final List<String> lost = new ArrayList<>();

        for (final Map.Entry<String, Stored> stored : model.entrySet()) {
            if (!isMapped(cache, stored.getKey())) {
                assertFalse(stored.getValue().onDisk(), () -> where.get() + ": disk entry " + stored.getKey() + " lost its mapping");
                lost.add(stored.getKey());
            }
        }

        assertEquals(evictions - evictionsSeen, lost.size(), () -> where.get() + ": mappings lost " + lost + " do not match the evictions counted");
        lost.forEach(model::remove);

        @SuppressWarnings("unchecked")
        final Map<String, AbstractOffHeapCache.Entry<byte[]>> entries = (Map<String, AbstractOffHeapCache.Entry<byte[]>>) field("entries").get(cache);
        for (final String key : entries.keySet()) {
            assertTrue(!isMapped(cache, key) || model.containsKey(key), () -> where.get() + ": " + key + " is mapped but was never stored");
        }

        return evictions;
    }

    private static void awaitNoVacatePass(final AbstractOffHeapCache<String, byte[]> cache) throws Exception {
        final AtomicBoolean vacating = (AtomicBoolean) field("vacating").get(cache);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);

        while (vacating.get() && System.nanoTime() - deadline < 0) {
            Thread.sleep(1);
        }
    }

    private static long occupiedMemoryOf(final int size, final int maxBlockSize) {
        if (size <= maxBlockSize) {
            return slotSize(size);
        }

        final int chunks = (int) (((long) size + maxBlockSize - 1) / maxBlockSize);
        return (long) (chunks - 1) * maxBlockSize + slotSize(size - (chunks - 1) * maxBlockSize);
    }

    private static long slotSize(final int chunkSize) {
        return chunkSize <= 0 ? AbstractOffHeapCache.MIN_BLOCK_SIZE
                : (chunkSize + AbstractOffHeapCache.MIN_BLOCK_SIZE - 1) & -AbstractOffHeapCache.MIN_BLOCK_SIZE;
    }

    private static Field field(final String name) throws NoSuchFieldException {
        final Field field = AbstractOffHeapCache.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }
}
