/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertDoesNotScheduleVacation;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

/** Slot reservation, segment reuse, rollback and allocator invariants. */
class OffHeapAllocatorTest {

    private static final int SEGMENT_SIZE = AbstractOffHeapCache.SEGMENT_SIZE;

    // Allocator metadata

    /**
     * The allocator's BitSets are updated mid-mutation (after counters changed), so they must be
     * pre-sized: growing on set() could throw OutOfMemoryError and strand an empty segment.
     */
    @Test
    void allocatorBitSetsArePreSizedSoSetNeverGrows() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 1, SEGMENT_SIZE, null);
        try {
            final Field classesField = AbstractOffHeapCache.class.getDeclaredField("classesWithEmptySegments");
            classesField.setAccessible(true);
            final Field dedicatedField = AbstractOffHeapCache.class.getDeclaredField("dedicatedSegments");
            dedicatedField.setAccessible(true);
            final Field segmentsField = AbstractOffHeapCache.class.getDeclaredField("segments");
            segmentsField.setAccessible(true);

            assertTrue(((BitSet) classesField.get(cache)).size() >= vacancyHeads(cache).length);
            assertTrue(((BitSet) dedicatedField.get(cache)).size() >= ((Object[]) segmentsField.get(cache)).length);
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

    @Test
    void contiguousSlotEndStopsAtSegmentBoundaryEvenWhenPackedHandlesAreAdjacent() {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).evictDelay(0).build();
        try {
            final long lastSlotOfSegment0 = 16_383L;
            final long firstSlotOfSegment1 = 1L << 14;
            assertEquals(lastSlotOfSegment0 + 1L, firstSlotOfSegment1);
            assertEquals(1, cache.contiguousSlotEnd(new long[] { lastSlotOfSegment0, firstSlotOfSegment1 }, 0));
            assertEquals(2, cache.contiguousSlotEnd(new long[] { 0L, 1L, firstSlotOfSegment1 }, 0));
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void closedCacheReleasesFullPartialAndEmptySegmentMetadata(final OffHeapBackend backend) throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 3, SEGMENT_SIZE, null);
        final Object originalIndex = field(cache, "entries");
        try {
            assertTrue(cache.put("full", new byte[SEGMENT_SIZE]));
            assertTrue(cache.put("partial", new byte[64]));
            assertTrue(cache.put("empty", new byte[128]));
            cache.remove("empty");
            assertTrue(Arrays.stream(segmentsOf(cache)).allMatch(Objects::nonNull));
        } finally {
            cache.close();
        }
        assertNotSame(originalIndex, field(cache, "entries"), "clear alone would retain the original bucket table");
        assertEquals(0, segmentsOf(cache).length);
        assertEquals(0, vacancyHeads(cache).length);
        assertEquals(0, vacancyTails(cache).length);
        assertTrue(((BitSet) field(cache, "dedicatedSegments")).isEmpty());
    }

    // Multi-slot reservation and rollback

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void multiSlotPreflightDoesNotScanTheDedicatedSegmentBitmap(final OffHeapBackend backend) throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 2, 1024, newInMemoryStore(disk));
        try {
            final FailingBitSet dedicated = installFailingBitSet(cache, "dedicatedSegments");
            assertTrue(cache.put("first", new byte[2048]));
            assertTrue(cache.put("tail", new byte[1024 + 64]));
            assertTrue(cache.put("spill", new byte[1024 + 128]));
            assertTrue(disk.containsKey("spill"));
            cache.remove("tail");
            assertTrue(cache.put("spill", new byte[1024 + 128]));
            assertTrue(disk.isEmpty());
            cache.clear();
            assertTrue(cache.put("full", new byte[2 * SEGMENT_SIZE]));
            assertTrue(disk.isEmpty());
            assertEquals(0, dedicated.cardinalityCalls, "allocation must not count every word in the bitmap");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void insufficientPartialSegmentsSkipDoomedReservationsButExactFitsStillSucceed(final OffHeapBackend backend) throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 2, 1024, newInMemoryStore(disk));
        try {
            assertTrue(cache.put("first", new byte[512 * 1024]));
            assertTrue(cache.put("second", new byte[512 * 1024]));
            assertTrue(cache.put("third", new byte[512 * 1024]));
            cache.remove("first");
            final FailingBitSet first = installFailingSlotBits(segmentsOf(cache)[0]);
            final FailingBitSet second = installFailingSlotBits(segmentsOf(cache)[1]);

            // There are two partially occupied segments and no available whole segments.
            // Asking for one slot too many should leave both bitmaps completely untouched.
            final byte[] tooLarge = new byte[SEGMENT_SIZE + 1024];
            assertTrue(cache.put("spill", tooLarge));
            assertArrayEquals(tooLarge, disk.get("spill"));
            assertEquals(0, first.nextClearBitCalls + second.nextClearBitCalls);
            assertEquals(0, first.clearCalls + second.clearCalls);

            final byte[] exactFit = new byte[SEGMENT_SIZE];
            exactFit[exactFit.length - 1] = 91;
            assertTrue(cache.put("fit", exactFit));
            assertFalse(disk.containsKey("fit"));
            assertArrayEquals(exactFit, cache.getOrNull("fit"));
            assertEquals(2L * SEGMENT_SIZE, cache.stats().occupiedMemory());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void unavailableFinalSizeClassSkipsReservationAndRollbackOfEarlierChunks(final OffHeapBackend backend) throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 2, 1024, newInMemoryStore(disk));
        try {
            assertTrue(cache.put("small", new byte[64]));
            assertTrue(cache.put("large", new byte[1024]));
            final FailingBitSet largeSlots = installFailingSlotBits(segmentsOf(cache)[1]);

            // The full chunks have space, but both segments are dedicated and neither
            // can house the 128-byte tail. No slot should be reserved even temporarily.
            final byte[] value = new byte[500 * 1024 + 128];
            value[value.length - 1] = 37;
            assertTrue(cache.put("candidate", value));
            assertEquals(0, largeSlots.nextClearBitCalls);
            assertEquals(0, largeSlots.clearCalls);
            assertArrayEquals(value, disk.get("candidate"));

            cache.remove("small");
            assertTrue(cache.put("candidate", value), "a newly empty segment can now hold the tail");
            assertTrue(disk.isEmpty());
            assertEquals(500, largeSlots.nextClearBitCalls);
            assertArrayEquals(value, cache.getOrNull("candidate"));
        } finally {
            cache.close();
        }
    }

    /**
     * A free or empty segment does not make a value fit: the request must be refused before any slot
     * is reserved, also when the free-segment search hint is stale (it is only a lower bound, so after
     * a low segment is reclaimed and dedicated again it points below segments that are all in use).
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void valueNeedingMoreThanTheFreeSegmentsIsRefusedWithoutReservingASlot(final OffHeapBackend backend) throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 3, 1024, newInMemoryStore(disk));
        try {
            assertTrue(cache.put("low", new byte[64]));
            assertTrue(cache.put("half", new byte[512 * 1024]));
            final FailingBitSet dedicated = installFailingBitSet(cache, "dedicatedSegments");
            final FailingBitSet half = installFailingSlotBits(segmentsOf(cache)[1]);

            // 512 free slots in segment 1 and 1,024 in the free segment 2: one slot short.
            final byte[] tooLarge = new byte[1537 * 1024];
            assertTrue(cache.put("spill", tooLarge));
            assertTrue(disk.containsKey("spill"));
            // They hold all the full chunks, but then no segment is left for the 128-byte tail.
            assertTrue(cache.put("spill", new byte[1536 * 1024 + 128]));
            assertTrue(disk.containsKey("spill"));
            assertEquals(0, dedicated.nextClearBitCalls);
            assertEquals(0, half.nextClearBitCalls);

            // Dedicate every segment, then reclaim and reuse the lowest one.
            assertTrue(cache.put("high", new byte[128]));
            cache.remove("low");
            assertTrue(cache.put("low", new byte[192]));
            assertEquals(1, field(cache, "nextFreeSegmentHint"));
            dedicated.nextClearBitCalls = 0;
            assertTrue(cache.put("spill", new byte[513 * 1024]));
            assertTrue(disk.containsKey("spill"));
            assertEquals(0, dedicated.nextClearBitCalls);
            assertEquals(0, half.nextClearBitCalls);

            assertTrue(cache.put("spill", new byte[512 * 1024]));
            assertTrue(disk.isEmpty(), "an exact fit must still be placed in memory");
        } finally {
            cache.close();
        }
    }

    /** Compares every placement decision with a chunk-by-chunk simulation over the reported occupancy. */
    @ParameterizedTest(name = "seed={0}, maxBlockSize={1}")
    @CsvSource({ "0, 65536", "1, 102400", "2, 524288", "3, 1048576", "4, 5120", "5, 307200" })
    void multiSlotValuesGoToMemoryExactlyWhenTheirChunksFit(final int seed, final int maxBlockSize) {
        final Random random = new Random(seed);
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 6, maxBlockSize, newInMemoryStore(disk));
        try {
            int inMemory = 0;
            int onDisk = 0;
            for (int op = 0; op < 2000; op++) {
                final String key = "k" + random.nextInt(24);
                cache.remove(key);
                if (random.nextInt(3) == 0) {
                    continue;
                }

                final boolean multiSlot = random.nextBoolean();
                final int size = multiSlot ? maxBlockSize + 1 + random.nextInt(3 * SEGMENT_SIZE) : 1 + random.nextInt(4) * 64;
                final boolean fits = fits(cache.stats().occupiedSlots(), 6, maxBlockSize, size);
                assertTrue(cache.put(key, new byte[size]));
                final int currentOp = op;
                assertEquals(fits, !disk.containsKey(key), () -> "seed " + seed + ", op " + currentOp + ", size " + size);
                if (multiSlot) {
                    inMemory += fits ? 1 : 0;
                    onDisk += fits ? 0 : 1;
                }
            }
            assertTrue(inMemory > 50 && onDisk > 50, "both outcomes must be exercised: " + inMemory + " in memory, " + onDisk + " on disk");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void spilledMultiSlotValueLeavesNoSegmentDedicatedToItsSizeClass(final OffHeapBackend backend) {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 2, SEGMENT_SIZE / 2, newInMemoryStore(disk));
        try {
            assertTrue(cache.put("anchor", new byte[] { 23 }));
            final byte[] spilled = new byte[3 * SEGMENT_SIZE / 2];
            spilled[spilled.length - 1] = 31;
            assertTrue(cache.put("spill", spilled));
            assertEquals(1, cache.stats().sizeOnDisk());
            assertFalse(cache.stats().occupiedSlots().containsKey(SEGMENT_SIZE / 2));
            assertTrue(cache.put("different-class", new byte[128]));
            assertEquals(1, cache.stats().sizeOnDisk());
            assertArrayEquals(spilled, cache.getOrNull("spill"));
            assertArrayEquals(new byte[] { 23 }, cache.getOrNull("anchor"));
            assertEquals(192, cache.stats().occupiedMemory());
            assertEquals(0, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    /**
     * A multi-class value refused for memory placement and spilled to disk must not leave any empty
     * segment dedicated to its attempted classes; the very next differently sized memory put must be
     * able to reuse the free segment immediately without waiting for an asynchronous vacate pass.
     */
    @Test
    void spilledMultiClassValueDoesNotDedicateSegmentToAttemptedClass() {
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

            // One 512 KiB chunk plus a 1-byte tail needs two distinct classes, but only one segment
            // is free, so preflight refuses memory placement and the value spills to disk.
            assertTrue(cache.put("spill", new byte[512 * 1024 + 1]));
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertFalse(cache.stats().occupiedSlots().containsKey(512 * 1024), "refused memory placement must not dedicate a segment to the attempted class");

            assertTrue(cache.put("small", new byte[] { 7 }), "the free segment must remain immediately reusable for another class");
            assertArrayEquals(new byte[] { 7 }, cache.getOrNull("small"));
            assertArrayEquals(new byte[100], cache.getOrNull("filler"));
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: allocateSlots rolled back earlier chunks only when a later chunk returned -1. An
     * exception from a later chunk's allocation (here a simulated OutOfMemoryError while dedicating
     * its segment) skipped the rollback and left the first chunk's slot occupied by no entry,
     * permanently losing that capacity.
     */
    @Test
    void multiChunkAllocationExceptionRollsBackEarlierChunks() throws Exception {
        // 2 MB: the 8192-class first chunk and the 128-class final chunk each need their own segment.
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 2, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, null);
        try {
            // The first chunk dedicates segment 0; the final chunk's dedication search then fails.
            final FailingBitSet dedicated = installFailingBitSet(cache, "dedicatedSegments");
            dedicated.failOnNextClearBitCall = 2;

            final byte[] value = new byte[AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE + 100];
            assertThrows(OutOfMemoryError.class, () -> cache.put("k", value));
            assertEquals(0, cache.size());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "the first chunk's slot must be released: " + cache.stats().occupiedSlots());

            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void multiChunkAllocationRejectsUnexpectedNegativeSlotAndRollsBack() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 2, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, null);
        try {
            final Field dedicatedField = AbstractOffHeapCache.class.getDeclaredField("dedicatedSegments");
            dedicatedField.setAccessible(true);
            dedicatedField.set(cache, new BitSet(2) {
                private int calls;

                @Override
                public int nextClearBit(final int fromIndex) {
                    if (++calls == 2) {
                        return 2; // Exceeds segments.length, forcing allocateSlotLocked to return -1.
                    }
                    return super.nextClearBit(fromIndex);
                }
            });

            final IllegalStateException failure = assertThrows(IllegalStateException.class,
                    () -> cache.put("k", new byte[AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE + 100]));
            assertTrue(failure.getMessage().contains("ran out of slots"));
            assertEquals(0, cache.size());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "earlier reserved chunks must be rolled back");
        } finally {
            cache.close();
        }
    }

    /**
     * A failed allocation rolls back once, best-effort: a release failure during the rollback must
     * not start it again from slot zero, which would re-release a slot that is already free. The
     * rollback continues past the failing slot (which alone stays allocated), still reclaims emptied
     * segments, and attaches its failure to the allocation failure.
     */
    @Test
    void rollbackFailureDoesNotReReleaseEarlierSlotsAndStillReclaims() throws Exception {
        // 4 MB, 1 MB slots: a filler takes segment 0, the value's two 1 MB chunks take segments 1-2,
        // and dedicating segment 3 to its 128-byte final chunk fails, so allocateSlots rolls back.
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 4, SEGMENT_SIZE, null);
        try {
            assertTrue(cache.put("filler", new byte[64]));

            // Warm up segments 1 and 2 for the 1 MB class so their slot BitSets can be replaced; once
            // emptied, the vacancy list hands out segment 1 first, then segment 2.
            assertTrue(cache.put("w1", new byte[SEGMENT_SIZE]));
            assertTrue(cache.put("w2", new byte[SEGMENT_SIZE]));
            cache.remove("w1");
            cache.remove("w2");
            final FailingBitSet first = installFailingSlotBits(segmentsOf(cache)[1]);
            final FailingBitSet second = installFailingSlotBits(segmentsOf(cache)[2]);
            second.failOnClearCall = 1; // releasing the second chunk fails
            installFailingBitSet(cache, "dedicatedSegments").failOnNextClearBitCall = 1;

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, () -> cache.put("big", new byte[2 * SEGMENT_SIZE + 100]));
            assertEquals("simulated allocator OOM", failure.getMessage());
            assertEquals(1, failure.getSuppressed().length, "only the one failed release: " + Arrays.toString(failure.getSuppressed()));
            assertEquals("simulated release OOM", failure.getSuppressed()[0].getMessage());
            assertEquals(1, first.clearCalls, "each reserved chunk is released exactly once");
            assertEquals(1, second.clearCalls, "each reserved chunk is released exactly once");

            // The first chunk's segment was released and reclaimed; only the slot whose release failed is lost.
            assertEquals(Map.of(64, Map.of(0, 1), SEGMENT_SIZE, Map.of(2, 1)), cache.stats().occupiedSlots());
            assertEquals(1, cache.size(), "only the filler is stored");
            assertArrayEquals(new byte[64], cache.getOrNull("filler"));
        } finally {
            cache.close();
        }
    }

    // Segment dedication and vacancies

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

    @Test
    void dedicationFailureLeavesAllocatorStateUntouchedWithoutStrandingSegmentOrBreakingStats() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 1, SEGMENT_SIZE, null);
        try {
            final FailingBitSet dedicated = installFailingBitSet(cache, "dedicatedSegments");
            dedicated.failOnNextClearBitCall = 1; // the put's search for a free segment to dedicate

            assertThrows(OutOfMemoryError.class, () -> cache.put("k", new byte[64]));
            // stats() must remain usable (no NPE from dedicatedSegments pointing at a null Segment)
            // and the single 1 MB segment must remain un-dedicated for subsequent allocations.
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertNull(vacancyHeads(cache)[0]);

            assertTrue(cache.put("k", new byte[64]));
            assertEquals(Map.of(64, Map.of(0, 1)), cache.stats().occupiedSlots());
        } finally {
            cache.close();
        }
    }

    /**
     * Allocation takes its class's vacancy-list head, so it is constant-time only if full segments
     * leave the list: otherwise a later allocation would have to step over them.
     */
    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void fullSegmentsLeaveTheVacancyListSoAllocationNeverStepsOverThem(final OffHeapBackend backend) throws Exception {
        final int slotSize = SEGMENT_SIZE / 2; // two slots per segment
        final int classIndex = slotSize / AbstractOffHeapCache.MIN_BLOCK_SIZE - 1;

        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 8, slotSize, null);
        try {
            final byte[] value = new byte[slotSize];

            for (int i = 0; i < 16; i++) {
                assertTrue(cache.put("key-" + i, value));
                final AbstractOffHeapCache.Segment head = vacancyHeads(cache)[classIndex];

                if (i % 2 == 0) {
                    // A freshly dedicated segment with one free slot is the only linked segment.
                    assertNotNull(head);
                    assertNull(head.prev);
                    assertNull(head.next);
                    assertSame(head, vacancyTails(cache)[classIndex]);
                } else {
                    assertNull(head, "a full segment must leave its vacancy list");
                    assertNull(vacancyTails(cache)[classIndex]);
                }
            }

            assertEquals(8, cache.stats().occupiedSlots().get(slotSize).size());
            assertEquals(16L * slotSize, cache.stats().occupiedMemory());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void freedSlotsInFullSegmentsAreReusedAndReported(final OffHeapBackend backend) {
        final int slotSize = SEGMENT_SIZE / 2;
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 2, slotSize, null);
        try {
            final byte[] value = new byte[slotSize];
            value[0] = 19;
            assertTrue(cache.put("a", value));
            assertTrue(cache.put("b", value));
            assertTrue(cache.put("c", value));
            assertTrue(cache.put("d", value));
            assertEquals(Map.of(0, 2, 1, 2), cache.stats().occupiedSlots().get(slotSize));

            cache.remove("a");
            assertTrue(cache.put("replacement", value), "a slot released from a full segment must be immediately reusable");
            assertEquals(Map.of(0, 2, 1, 2), cache.stats().occupiedSlots().get(slotSize));
            assertArrayEquals(value, cache.getOrNull("b"));
            assertArrayEquals(value, cache.getOrNull("replacement"));

            cache.remove("b");
            cache.remove("replacement");
            assertEquals(Map.of(0, 0, 1, 2), cache.stats().occupiedSlots().get(slotSize));
            assertTrue(cache.put("small", new byte[] { 37 }));
            assertEquals(Map.of(64, Map.of(0, 1), slotSize, Map.of(1, 2)), cache.stats().occupiedSlots());
            assertArrayEquals(value, cache.getOrNull("c"));
            assertArrayEquals(value, cache.getOrNull("d"));
            assertArrayEquals(new byte[] { 37 }, cache.getOrNull("small"));

            cache.clear();
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertEquals(0, cache.stats().occupiedMemory());
            assertTrue(cache.put("after-clear", value));
            assertArrayEquals(value, cache.getOrNull("after-clear"));
            assertEquals(0, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void emptyMiddleSegmentRemainsAvailableForADifferentSlotSize(final OffHeapBackend backend) {
        final int slotSize = SEGMENT_SIZE / 2;
        final byte[] value = new byte[slotSize];
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 3, slotSize, null);
        try {
            for (int i = 0; i < 6; i++) {
                assertTrue(cache.put("key-" + i, value));
            }

            // Each removal adds a new head, yielding the list 2, 1, 0. Then empty its middle segment.
            cache.remove("key-0");
            cache.remove("key-2");
            cache.remove("key-4");
            cache.remove("key-3");
            assertTrue(cache.put("first", value));
            assertTrue(cache.put("second", value));
            assertEquals(Map.of(0, 2, 1, 0, 2, 2), cache.stats().occupiedSlots().get(slotSize));

            assertTrue(cache.put("small", new byte[] { 11 }));
            assertEquals(Map.of(1, 1), cache.stats().occupiedSlots().get(64));
            assertEquals(0, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    void singleSlotSegmentsCanBeReassignedAfterRemoval(final OffHeapBackend backend) {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 1, SEGMENT_SIZE, null);
        try {
            final byte[] large = new byte[SEGMENT_SIZE];
            large[large.length - 1] = 43;
            assertTrue(cache.put("large", large));
            cache.remove("large");
            assertTrue(cache.put("small", new byte[] { 11 }));
            assertEquals(Map.of(64, Map.of(0, 1)), cache.stats().occupiedSlots());
            cache.remove("small");
            assertTrue(cache.put("large-again", large));
            assertArrayEquals(large, cache.getOrNull("large-again"));
            assertEquals(Map.of(SEGMENT_SIZE, Map.of(0, 1)), cache.stats().occupiedSlots());
            assertEquals(0, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    @Test
    void vacancyListsLinkOnlyDedicatedSegmentsWithFreeSlots() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 2, SEGMENT_SIZE, null);
        try {
            final AbstractOffHeapCache.Segment[] heads = vacancyHeads(cache);
            final AbstractOffHeapCache.Segment[] tails = vacancyTails(cache);
            assertEquals(SEGMENT_SIZE / AbstractOffHeapCache.MIN_BLOCK_SIZE, heads.length);
            assertEquals(heads.length, tails.length);
            assertEquals(0, Arrays.stream(heads).filter(Objects::nonNull).count());

            assertTrue(cache.put("small", new byte[1]));
            assertTrue(cache.put("large", new byte[SEGMENT_SIZE]));
            // The single-slot class is full right away, so only the 64-byte class has a linked segment.
            assertEquals(1, Arrays.stream(heads).filter(Objects::nonNull).count());
            assertNotNull(heads[0]);

            cache.remove("large"); // freeing the full single-slot segment links it
            assertNotNull(heads[heads.length - 1]);
            assertEquals(0, heads[heads.length - 1].used);
            cache.remove("small");
            cache.clear(); // reclamation unlinks every empty segment
            assertEquals(0, Arrays.stream(heads).filter(Objects::nonNull).count());
            assertEquals(0, Arrays.stream(tails).filter(Objects::nonNull).count());
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertTrue(cache.put("large", new byte[SEGMENT_SIZE]));
            assertTrue(cache.put("large-2", new byte[SEGMENT_SIZE]));
        } finally {
            cache.close();
        }
    }

    @Test
    void newlyEmptiedHeadSegmentMovesBehindPartiallyOccupiedSegmentSoAllocationsPackFirst() {
        final int slotSize = AbstractOffHeapCache.SEGMENT_SIZE / 2; // 512 KB -> 2 slots per segment
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).maxBlockSizeInBytes(slotSize).evictDelay(0).build();
        try {
            assertTrue(cache.put("s0a", new byte[slotSize]));
            assertTrue(cache.put("s0b", new byte[slotSize])); // segment 0 full
            assertTrue(cache.put("s1a", new byte[slotSize]));
            assertTrue(cache.put("s1b", new byte[slotSize])); // segment 1 full

            cache.remove("s1a"); // queue: [seg1 (used=1)]
            cache.remove("s0a"); // queue: [seg0 (used=1), seg1 (used=1)]
            cache.remove("s0b"); // seg0 becomes empty (used=0) and moves behind seg1 -> queue: [seg1 (used=1), seg0 (used=0)]

            // Next allocation of the same class must pack partially-occupied segment 1 first,
            // leaving segment 0 completely empty and available to be reclaimed for another slot size!
            assertTrue(cache.put("packed", new byte[slotSize]));
            assertEquals(Map.of(slotSize, Map.of(0, 0, 1, 2)), cache.stats().occupiedSlots());
            assertTrue(cache.put("different-class", new byte[128]), "empty segment 0 must remain reclaimable for another slot class");
        } finally {
            cache.close();
        }
    }

    // Slot release and reclamation

    /**
     * A stale or duplicate slot handle must not corrupt the allocator, including after its segment
     * was reclaimed (slot size 0). With assertions enabled (the test suite) the release fails
     * loudly before touching any state; otherwise it is ignored and the rest of the handles are
     * still released.
     */
    @Test
    void staleSlotReleaseLeavesAllocatorConsistent() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 2, SEGMENT_SIZE / 2, null);
        try {
            assertTrue(cache.put("stale", new byte[100]));
            assertTrue(cache.put("live", new byte[100]));
            final long staleSlot = slotsOf(cache, "stale")[0];
            final long liveSlot = slotsOf(cache, "live")[0];
            cache.remove("stale");
            assertEquals(Map.of(128, Map.of(0, 1)), cache.stats().occupiedSlots());

            final boolean assertionsEnabled = AbstractOffHeapCache.class.desiredAssertionStatus();
            final long[] handles = { staleSlot, liveSlot };

            if (assertionsEnabled) {
                assertInstanceOf(AssertionError.class, assertThrows(InvocationTargetException.class, () -> releaseSlots(cache, handles)).getCause());
                assertEquals(Map.of(128, Map.of(0, 1)), cache.stats().occupiedSlots(), "a rejected stale release must not change any state");
                assertArrayEquals(new byte[100], cache.getOrNull("live"));
                cache.remove("live");
            } else {
                releaseSlots(cache, handles); // the stale handle is skipped; the live one is released
                assertEquals(Map.of(128, Map.of(0, 0)), cache.stats().occupiedSlots());
            }

            cache.clear(); // reclaims the now empty segment: slot size 0
            assertTrue(cache.stats().occupiedSlots().isEmpty());

            if (assertionsEnabled) {
                assertInstanceOf(AssertionError.class,
                        assertThrows(InvocationTargetException.class, () -> releaseSlots(cache, new long[] { staleSlot })).getCause());
            } else {
                releaseSlots(cache, new long[] { staleSlot });
            }

            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertTrue(cache.put("large", new byte[SEGMENT_SIZE / 2]));
            assertTrue(cache.put("large-2", new byte[SEGMENT_SIZE / 2]));
            assertTrue(cache.put("small", new byte[100]));
            assertEquals(Map.of(SEGMENT_SIZE / 2, Map.of(0, 2), 128, Map.of(1, 1)), cache.stats().occupiedSlots());
        } finally {
            cache.close();
        }
    }

    @Test
    void releasingSlotInUnallocatedSegmentTriggersGuardWithoutCorruptingAllocator() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 2, SEGMENT_SIZE / 2, null);
        try {
            final long unallocatedSegmentSlot = 1L << 14; // segment 1 has never been instantiated (segments[1] == null)
            if (AbstractOffHeapCache.class.desiredAssertionStatus()) {
                assertInstanceOf(AssertionError.class,
                        assertThrows(InvocationTargetException.class, () -> releaseSlots(cache, new long[] { unallocatedSegmentSlot })).getCause());
            } else {
                releaseSlots(cache, new long[] { unallocatedSegmentSlot });
            }
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertTrue(cache.put("ok", new byte[64]));
            assertArrayEquals(new byte[64], cache.getOrNull("ok"));
        } finally {
            cache.close();
        }
    }

    /**
     * Releasing the first slot of a full segment links it back into its vacancy list. Every release
     * step is allocation-free now, but the slot bit is still cleared first, so a release that throws
     * (simulated here) changes nothing: in particular the still-full segment must not be linked, or
     * the next allocation would take it as the head and hand out a slot past its end (the failure
     * an OutOfMemoryError growing the old ArrayDeque queue produced). A retried release succeeds.
     */
    @Test
    void releaseFailureLeavesSlotAllocatedUnlinkedAndRetryableWithoutCountDrift() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 1, SEGMENT_SIZE, null);
        try {
            // One full-segment value: a single-slot segment, absent from its vacancy list while full.
            assertTrue(cache.put("k", new byte[SEGMENT_SIZE]));
            final long[] slots = slotsOf(cache, "k");
            final int classIndex = SEGMENT_SIZE / AbstractOffHeapCache.MIN_BLOCK_SIZE - 1;
            final AbstractOffHeapCache.Segment segment = segmentsOf(cache)[0];
            final FailingBitSet slotBits = installFailingSlotBits(segment);
            slotBits.failOnClearCall = 1;

            final InvocationTargetException failure = assertThrows(InvocationTargetException.class, () -> releaseSlots(cache, slots));
            assertInstanceOf(OutOfMemoryError.class, failure.getCause());

            assertTrue(segment.slotBits.get(0), "a failed release must leave the slot allocated");
            assertEquals(1, segment.used, "a failed release must leave the occupied count in step with the slot bits");
            assertNull(vacancyHeads(cache)[classIndex], "a still-full segment must stay out of its vacancy list");
            assertEquals(Map.of(SEGMENT_SIZE, Map.of(0, 1)), cache.stats().occupiedSlots());

            // The retry succeeds and leaves a consistent, linked, reclaimable empty segment.
            releaseSlots(cache, slots);
            assertSame(segment, vacancyHeads(cache)[classIndex]);
            assertFalse(segment.slotBits.get(0));
            assertEquals(0, segment.used);
            assertEquals(Map.of(SEGMENT_SIZE, Map.of(0, 0)), cache.stats().occupiedSlots());

            final Field classesField = AbstractOffHeapCache.class.getDeclaredField("classesWithEmptySegments");
            classesField.setAccessible(true);
            assertTrue(((BitSet) classesField.get(cache)).get(classIndex));

            final Method reclaim = AbstractOffHeapCache.class.getDeclaredMethod("reclaimEmptySegments");
            reclaim.setAccessible(true);
            reclaim.invoke(cache);
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "the emptied segment must be reclaimable");
            // "k" stays mapped to the released slot; close() skips memory slot releases, so no double release.
        } finally {
            cache.close();
        }
    }

    @Test
    void staleSlotAssertionRetainsAnEarlierReleaseFailure() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 1, 1024, null);
        try {
            assertTrue(cache.put("live", new byte[64]));
            assertTrue(cache.put("stale", new byte[64]));
            final long[] slots = { slotsOf(cache, "live")[0], slotsOf(cache, "stale")[0] };
            cache.remove("stale");
            installFailingSlotBits(segmentsOf(cache)[0]).failOnClearCall = 1;
            final Throwable failure = assertThrows(InvocationTargetException.class, () -> releaseSlots(cache, slots)).getCause();
            if (AbstractOffHeapCache.class.desiredAssertionStatus()) {
                assertInstanceOf(AssertionError.class, failure);
                assertEquals(1, failure.getSuppressed().length);
                assertInstanceOf(OutOfMemoryError.class, failure.getSuppressed()[0]);
            } else {
                assertInstanceOf(OutOfMemoryError.class, failure);
            }
            assertArrayEquals(new byte[64], cache.getOrNull("live"));
            assertEquals(Map.of(64, Map.of(0, 1)), cache.stats().occupiedSlots());
        } finally {
            cache.close();
        }
    }

    @Test
    void multipleSlotReleaseFailuresAreSuppressedWithoutSkippingTheRemainingSlot() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 3, SEGMENT_SIZE, null);
        try {
            assertTrue(cache.put("key", new byte[3 * SEGMENT_SIZE]));
            final long[] slots = slotsOf(cache, "key");
            final AbstractOffHeapCache.Segment[] segments = segmentsOf(cache);
            installFailingSlotBits(segments[0]).failOnClearCall = 1;
            installFailingSlotBits(segments[1]).failOnClearCall = 1;

            final InvocationTargetException thrown = assertThrows(InvocationTargetException.class, () -> releaseSlots(cache, slots));
            final OutOfMemoryError failure = assertInstanceOf(OutOfMemoryError.class, thrown.getCause());
            assertEquals(1, failure.getSuppressed().length);
            assertInstanceOf(OutOfMemoryError.class, failure.getSuppressed()[0]);
            assertEquals(Map.of(SEGMENT_SIZE, Map.of(0, 1, 1, 1, 2, 0)), cache.stats().occupiedSlots());

            releaseSlots(cache, Arrays.copyOf(slots, 2));
            assertEquals(Map.of(SEGMENT_SIZE, Map.of(0, 0, 1, 0, 2, 0)), cache.stats().occupiedSlots());
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: free() marks a memory entry freed before releasing its slots, so a release failure
     * (an OOM re-queueing the segment) left a freed entry that every later free() skipped: size() and
     * the memory gauges stayed inflated forever, even after a retried remove() and clear(). The
     * accounting must now complete despite the failure, and a retry must drop the stale mapping.
     */
    @Test
    void removeWhoseSlotReleaseFailsKeepsAccountingCorrectAndIsRetryable() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 1, SEGMENT_SIZE, null);
        try {
            assertTrue(cache.put("k", new byte[SEGMENT_SIZE])); // one full single-slot segment
            installFailingSlotBits(segmentsOf(cache)[0]).failOnClearCall = 1;

            assertThrows(OutOfMemoryError.class, () -> cache.remove("k"));
            assertEquals(0, cache.size(), "the removed entry must leave the entry count despite the release failure");
            assertEquals(0L, cache.stats().dataSize());
            assertNull(cache.getOrNull("k"));
            assertTrue(cache.keySet().contains("k"), "the aborted compute leaves the freed mapping until the next removal");

            cache.remove("k"); // a retry drops the stale mapping without double accounting
            assertTrue(cache.keySet().isEmpty());
            assertEquals(0, cache.size());

            cache.clear();
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().dataSize());
        } finally {
            cache.close();
        }
    }

    @Test
    void reclaimEmptySegmentsClearsStaleEmptyClassBitsWhenEmptiedSegmentWasReused() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(OffHeapBackend.UNSAFE, 1, SEGMENT_SIZE, null);
        try {
            final Field classesField = AbstractOffHeapCache.class.getDeclaredField("classesWithEmptySegments");
            classesField.setAccessible(true);
            final BitSet classesWithEmpty = (BitSet) classesField.get(cache);
            final Method reclaim = AbstractOffHeapCache.class.getDeclaredMethod("reclaimEmptySegments");
            reclaim.setAccessible(true);

            assertTrue(cache.put("a", new byte[64]));
            cache.remove("a");
            assertTrue(classesWithEmpty.get(0));

            // Reusing the emptied segment returns emptyDedicatedSegmentCount to 0 without reclaiming.
            assertTrue(cache.put("b", new byte[64]));
            reclaim.invoke(cache);
            assertTrue(classesWithEmpty.isEmpty(), "reclaimEmptySegments must clear stale class bits even when emptyDedicatedSegmentCount == 0");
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

    @ParameterizedTest
    @EnumSource(OffHeapBackend.class)
    @Timeout(30)
    void concurrentReleaseAndClassReassignmentPreserveLiveEntries(final OffHeapBackend backend) throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = newCache(backend, 2, SEGMENT_SIZE, null);
        try {
            final ExecutorService executor = Executors.newFixedThreadPool(2);
            final CountDownLatch start = new CountDownLatch(1);
            try {
                final Future<?> first = executor.submit(() -> exerciseClasses(cache, "first", start));
                final Future<?> second = executor.submit(() -> exerciseClasses(cache, "second", start));
                start.countDown();
                first.get(10, TimeUnit.SECONDS);
                second.get(10, TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }

            cache.clear();
            assertEquals(0, cache.size());
            assertEquals(0, cache.stats().occupiedMemory());
            assertEquals(0, cache.stats().evictionCount());
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    // Fixtures

    /** Whether a value fits, given each segment's slot size and used count; segments with none used can take any size. */
    private static boolean fits(final Map<Integer, Map<Integer, Integer>> occupied, final int segmentCount, final int maxBlockSize, final int size) {
        final Map<Integer, Integer> partialSlots = new HashMap<>();
        int wholeSegments = segmentCount;
        for (final Map.Entry<Integer, Map<Integer, Integer>> sizeClass : occupied.entrySet()) {
            for (final int used : sizeClass.getValue().values()) {
                if (used > 0) {
                    wholeSegments--;
                    partialSlots.merge(sizeClass.getKey(), SEGMENT_SIZE / sizeClass.getKey() - used, Integer::sum);
                }
            }
        }

        for (int left = size; left > 0; left -= maxBlockSize) {
            final int slotSize = (Math.min(left, maxBlockSize) + 63) / 64 * 64;
            if (partialSlots.getOrDefault(slotSize, 0) == 0) {
                if (wholeSegments-- == 0) {
                    return false;
                }
                partialSlots.put(slotSize, SEGMENT_SIZE / slotSize);
            }
            partialSlots.merge(slotSize, -1, Integer::sum);
        }
        return true;
    }

    private static void exerciseClasses(final AbstractOffHeapCache<String, byte[]> cache, final String key, final CountDownLatch start) {
        try {
            assertTrue(start.await(5, TimeUnit.SECONDS));
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }

        final byte[][] values = { new byte[1], new byte[SEGMENT_SIZE / 2 + 64], new byte[128], new byte[SEGMENT_SIZE / 2 + 128] };
        for (int i = 0; i < values.length; i++) {
            values[i][0] = (byte) (key.hashCode() + i);
        }
        for (int i = 0; i < 100; i++) {
            final byte[] value = values[i % values.length];
            assertTrue(cache.put(key, value), "at most two concurrent values must fit in two segments");
            assertArrayEquals(value, cache.getOrNull(key));
            cache.remove(key);
        }
    }

    private static AbstractOffHeapCache<String, byte[]> newCache(final OffHeapBackend backend, final int capacityInMb, final int maxBlockSize,
            final OffHeapStore<String> store) {
        return backend == OffHeapBackend.FOREIGN_MEMORY
                ? ForeignMemoryOffHeapCache.<String, byte[]> builder().capacityInMB(capacityInMb).maxBlockSizeInBytes(maxBlockSize).offHeapStore(store).build()
                : OffHeapCache.<String, byte[]> builder().capacityInMB(capacityInMb).maxBlockSizeInBytes(maxBlockSize).offHeapStore(store).build();
    }

    private static long[] slotsOf(final AbstractOffHeapCache<String, ?> cache, final String key) throws Exception {
        final AbstractOffHeapCache.Entry<?> entry = entriesOf(cache).get(key);
        assertTrue(entry.isMemory());
        return entry.extraSlots == null ? new long[] { entry.firstSlot } : entry.extraSlots.clone();
    }

    private static void releaseSlots(final AbstractOffHeapCache<?, ?> cache, final long[] slots) throws Exception {
        final Method method = AbstractOffHeapCache.class.getDeclaredMethod("releaseSlots", long[].class);
        method.setAccessible(true);
        method.invoke(cache, slots);
    }

    private static AbstractOffHeapCache.Segment[] vacancyHeads(final AbstractOffHeapCache<?, ?> cache) throws Exception {
        return (AbstractOffHeapCache.Segment[]) field(cache, "vacancyHeads");
    }

    private static AbstractOffHeapCache.Segment[] vacancyTails(final AbstractOffHeapCache<?, ?> cache) throws Exception {
        return (AbstractOffHeapCache.Segment[]) field(cache, "vacancyTails");
    }

    private static AbstractOffHeapCache.Segment[] segmentsOf(final AbstractOffHeapCache<?, ?> cache) throws Exception {
        return (AbstractOffHeapCache.Segment[]) field(cache, "segments");
    }

    private static Object field(final AbstractOffHeapCache<?, ?> cache, final String name) throws Exception {
        final Field field = AbstractOffHeapCache.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(cache);
    }

    /** Replaces one of the cache's final allocator BitSets with an equally sized, failure-injecting copy. */
    private static FailingBitSet installFailingBitSet(final AbstractOffHeapCache<?, ?> cache, final String name) throws Exception {
        final Field field = AbstractOffHeapCache.class.getDeclaredField(name);
        field.setAccessible(true);
        final BitSet original = (BitSet) field.get(cache);
        final FailingBitSet failing = new FailingBitSet(original);
        field.set(cache, failing);
        return failing;
    }

    /** Replaces a segment's final slot BitSet with a failure-injecting copy. */
    private static FailingBitSet installFailingSlotBits(final AbstractOffHeapCache.Segment segment) throws Exception {
        final Field field = AbstractOffHeapCache.Segment.class.getDeclaredField("slotBits");
        field.setAccessible(true);
        final FailingBitSet failing = new FailingBitSet(segment.slotBits);
        field.set(segment, failing);
        return failing;
    }

    /**
     * A BitSet copy (same pre-sized capacity, same bits) whose numbered {@code nextClearBit} or
     * {@code clear(int)} call throws a simulated OutOfMemoryError before changing anything. The
     * allocator's own steps no longer allocate, so these are the remaining ways to exercise its
     * failure handling. Single-threaded tests only.
     */
    private static final class FailingBitSet extends BitSet {
        /** 1-based call number that fails; 0 never fails. */
        int failOnNextClearBitCall;
        int failOnClearCall;
        int nextClearBitCalls;
        int clearCalls;
        int cardinalityCalls;

        @Override
        public int cardinality() {
            cardinalityCalls++;
            return super.cardinality();
        }

        FailingBitSet(final BitSet source) {
            super(Math.max(1, source.size()));
            or(source);
        }

        @Override
        public int nextClearBit(final int fromIndex) {
            if (++nextClearBitCalls == failOnNextClearBitCall) {
                throw new OutOfMemoryError("simulated allocator OOM");
            }
            return super.nextClearBit(fromIndex);
        }

        @Override
        public void clear(final int bitIndex) {
            if (++clearCalls == failOnClearCall) {
                throw new OutOfMemoryError("simulated release OOM");
            }
            super.clear(bitIndex);
        }
    }
}
