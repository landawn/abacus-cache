/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import com.landawn.abacus.cache.OffHeapCacheStats.MinMaxAvg;

/** Validation and derived metrics of the immutable off-heap statistics record. */
class OffHeapCacheStatsTest {

    // Record construction and validation

    @Test
    void constructorAcceptsAllZeroComponents() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final OffHeapCacheStats stats = new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of());
        assertEquals(0, stats.capacity());
        assertEquals(0, stats.segmentSize());
        assertEquals(0.0D, stats.hitRate());
        assertEquals(0.0D, stats.missRate());
        assertTrue(stats.occupiedSlots().isEmpty());
    }

    @ParameterizedTest(name = "negative {0}")
    @CsvSource({ "capacity, 0", "size, 1", "sizeOnDisk, 2", "putCount, 3", "putCountToDisk, 4", "getCount, 5", "hitCount, 6", "hitCountFromDisk, 7",
            "missCount, 8", "evictionCount, 9", "evictionCountFromDisk, 10", "allocatedMemory, 11", "occupiedMemory, 12", "dataSize, 13",
            "dataSizeOnDisk, 14" })
    void negativeCounterNamesTheRejectedComponent(final String component, final int index) {
        final int[] fields = new int[15];
        fields[index] = -1;
        final MinMaxAvg zero = new MinMaxAvg(0, 0, 0);
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> new OffHeapCacheStats(fields[0], fields[1], fields[2], fields[3], fields[4], fields[5], fields[6], fields[7], fields[8], fields[9],
                        fields[10], fields[11], fields[12], fields[13], fields[14], zero, zero, 0, Map.of()));
        assertTrue(failure.getMessage().contains(component + "=-1"), failure::getMessage);
    }

    @Test
    void segmentSizeIsValidatedSeparatelyFromTheCounters() {
        final MinMaxAvg zero = new MinMaxAvg(0, 0, 0);
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, zero, zero, -1, Map.of()));
        assertEquals("OffHeapCacheStats segmentSize must be non-negative, but was: -1", failure.getMessage());
    }

    /**
     * A rejected record names the offending values, as CacheStats does, so an overflowed counter
     * reported by a cache's {@code stats()} can be identified from the exception alone.
     */
    @Test
    void negativeComponentMessageNamesTheValues() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);

        final IllegalArgumentException overflowedPutCount = assertThrows(IllegalArgumentException.class,
                () -> new OffHeapCacheStats(0, 0, 0, Long.MIN_VALUE, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        assertTrue(overflowedPutCount.getMessage().contains("putCount=" + Long.MIN_VALUE), overflowedPutCount.getMessage());
        assertTrue(overflowedPutCount.getMessage().contains("putCountToDisk=0"), overflowedPutCount.getMessage());
    }

    /**
     * The documented (deliberate) NPE-for-null-components convention: reference components are
     * rejected with NullPointerException via Objects.requireNonNull, unlike the IAE used for
     * out-of-range numerics.
     */
    @Test
    void recordNullComponentsThrowNullPointerException() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);

        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null, z, 1, Map.of()));
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, null, 1, Map.of()));
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, null));

        final Map<Integer, Map<Integer, Integer>> nullNested = new HashMap<>();
        nullNested.put(64, null);
        final NullPointerException missingMap = assertThrows(NullPointerException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, nullNested));
        assertEquals("occupiedSlots contains a null nested map for slot size: 64", missingMap.getMessage());
    }

    @Test
    void constructorRejectsNullOccupiedSlotsEntriesWithNullPointerException() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final Map<Integer, Map<Integer, Integer>> slots = new LinkedHashMap<>();
        slots.put(null, Map.of());
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, slots));

        final Map<Integer, Integer> perSegment = new LinkedHashMap<>();
        slots.clear();
        slots.put(64, perSegment);
        perSegment.put(null, 0);
        final NullPointerException missingIndex = assertThrows(NullPointerException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, slots));
        assertEquals("occupiedSlots contains a null segment index for slot size: 64", missingIndex.getMessage());

        perSegment.clear();
        perSegment.put(0, null);
        final NullPointerException missingCount = assertThrows(NullPointerException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, slots));
        assertEquals("occupiedSlots contains a null occupied count for slot size: 64, segment: 0", missingCount.getMessage());
    }

    @Test
    void recordValidatesComponentsInSignatureOrder() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);

        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(-1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null, null, -1, null));
        final NullPointerException missingWriteStats = assertThrows(NullPointerException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, null, null, -1, null));
        assertEquals("writeToDiskTimeStats cannot be null", missingWriteStats.getMessage());
        final NullPointerException missingReadStats = assertThrows(NullPointerException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, null, -1, null));
        assertEquals("readFromDiskTimeStats cannot be null", missingReadStats.getMessage());
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, -1, null));
    }

    // Hit rate, miss rate and memory utilization

    @Test
    void ratesCounterSumDoesNotOverflow() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final OffHeapCacheStats stats = new OffHeapCacheStats(0, 0, 0, 0, 0, Long.MAX_VALUE, Long.MAX_VALUE, 0, Long.MAX_VALUE, 0, 0, 0, 0, 0, 0, z, z, 0,
                Map.of());

        assertEquals(0.5D, stats.hitRate());
        assertEquals(0.5D, stats.missRate());
    }

    @Test
    void memoryUtilizationIsZeroSafeAndAccurate() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final OffHeapCacheStats zeroAllocated = new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of());
        assertEquals(0.0D, zeroAllocated.memoryUtilization());

        final OffHeapCacheStats halfUsed = new OffHeapCacheStats(16, 8, 0, 8, 0, 0, 0, 0, 0, 0, 0, 1024, 512, 400, 0, z, z, 1024, Map.of());
        assertEquals(0.5D, halfUsed.memoryUtilization());
    }

    // Occupied slots

    /**
     * Statistics produced by a cache take the canonical constructor's copy-free path for the
     * occupied-slots map the cache already built. That map must be just as deeply unmodifiable, must
     * not expose the internal wrapper, and must behave like a copy for equality.
     */
    @Test
    void statsProducedByACacheExposeADeeplyUnmodifiableOccupiedSlotsMap() {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).evictDelay(0).build();
        try {
            assertTrue(cache.put("small", new byte[10]));
            assertTrue(cache.put("larger", new byte[1000]));

            final OffHeapCacheStats stats = cache.stats();
            final Map<Integer, Map<Integer, Integer>> slots = stats.occupiedSlots();
            assertEquals(Map.of(64, Map.of(0, 1), 1024, Map.of(1, 1)), slots);
            assertFalse(slots.getClass().getName().contains("TrustedOccupiedSlots"), slots.getClass().getName());
            assertThrows(UnsupportedOperationException.class, () -> slots.put(128, Map.of()));
            assertThrows(UnsupportedOperationException.class, () -> slots.get(64).put(4, 5));
            assertThrows(UnsupportedOperationException.class, () -> slots.entrySet().iterator().next().setValue(Map.of()));

            final OffHeapCacheStats rebuilt = new OffHeapCacheStats(stats.capacity(), stats.size(), stats.sizeOnDisk(), stats.putCount(),
                    stats.putCountToDisk(), stats.getCount(), stats.hitCount(), stats.hitCountFromDisk(), stats.missCount(), stats.evictionCount(),
                    stats.evictionCountFromDisk(), stats.allocatedMemory(), stats.occupiedMemory(), stats.dataSize(), stats.dataSizeOnDisk(),
                    stats.writeToDiskTimeStats(), stats.readFromDiskTimeStats(), stats.segmentSize(), new HashMap<>(slots));
            assertEquals(rebuilt, stats);
            assertEquals(rebuilt.hashCode(), stats.hashCode());
        } finally {
            cache.close();
        }
    }

    @Test
    void recordValidatesAndDefensivelyCopiesOccupiedSlots() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final Map<Integer, Integer> perSegment = new LinkedHashMap<>();
        perSegment.put(2, 3);
        final Map<Integer, Map<Integer, Integer>> slots = new LinkedHashMap<>();
        slots.put(64, perSegment);

        final OffHeapCacheStats stats = new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1_048_576, slots);
        perSegment.put(4, 5);
        slots.put(128, Map.of(1, 1));

        assertEquals(Map.of(64, Map.of(2, 3)), stats.occupiedSlots());
        assertThrows(UnsupportedOperationException.class, () -> stats.occupiedSlots().put(128, Map.of()));
        assertThrows(UnsupportedOperationException.class, () -> stats.occupiedSlots().get(64).put(4, 5));

        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, Map.of(0, Map.of())));
        assertThrows(IllegalArgumentException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, Map.of(64, Map.of(-1, 0))));
        assertThrows(IllegalArgumentException.class,
                () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, Map.of(64, Map.of(0, -1))));
    }

    @Test
    void trustedSlotsMarkerExposesTheOriginalReadOnlyEntries() {
        final Map<Integer, Map<Integer, Integer>> slots = Map.of(64, Map.of(0, 2));
        final Map<Integer, Map<Integer, Integer>> marked = OffHeapCacheStats.wrapTrustedOccupiedSlots(slots);

        assertEquals(slots.entrySet(), marked.entrySet());
        final Map.Entry<Integer, Map<Integer, Integer>> entry = marked.entrySet().iterator().next();
        assertThrows(UnsupportedOperationException.class, () -> entry.setValue(Map.of()));
    }

    @Test
    void emptyNestedOccupiedSlotsMapIsUnmodifiableAndTrustedWrapperDelegatesDirectLookups() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final OffHeapCacheStats stats = new OffHeapCacheStats(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, z, z, 64, Map.of(64, new HashMap<>()));
        assertTrue(stats.occupiedSlots().get(64).isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> stats.occupiedSlots().get(64).put(0, 1));

        assertThrows(NullPointerException.class, () -> OffHeapCacheStats.wrapTrustedOccupiedSlots(null));
        final Map<Integer, Map<Integer, Integer>> empty = OffHeapCacheStats.wrapTrustedOccupiedSlots(Map.of());
        assertTrue(empty.isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> empty.put(64, Map.of()));
        final Map<Integer, Map<Integer, Integer>> marked = OffHeapCacheStats.wrapTrustedOccupiedSlots(Map.of(64, Map.of(0, 2)));
        assertEquals(1, marked.size());
        assertFalse(marked.isEmpty());
        assertTrue(marked.containsKey(64));
        assertEquals(Map.of(0, 2), marked.get(64));
    }

    // MinMaxAvg

    @ParameterizedTest
    @CsvSource({ "2, 1, 1.5", "1, 3, 0.5", "1, 3, 3.5" })
    void minMaxAvgRejectsInconsistentOrdering(final double min, final double max, final double avg) {
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(min, max, avg));
    }

    /**
     * {@link MinMaxAvg} tracks disk-I/O timings (milliseconds), which can never be negative, so the
     * record rejects a negative {@code min}, {@code max}, or {@code avg} with
     * {@link IllegalArgumentException}.
     */
    @ParameterizedTest
    @CsvSource({ "-1, 0, 0", "0, -1, 0", "0, 0, -1" })
    void minMaxAvgRejectsNegativeValues(final double min, final double max, final double avg) {
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(min, max, avg));
    }

    @Test
    void minMaxAvgNormalizesNegativeZeroToPositiveZero() {
        final MinMaxAvg negZero = new MinMaxAvg(-0.0, -0.0, -0.0);
        final MinMaxAvg posZero = new MinMaxAvg(0.0, 0.0, 0.0);

        assertEquals(posZero, negZero);
        assertEquals(posZero.hashCode(), negZero.hashCode());
        assertEquals("{min: 0.0, max: 0.0, avg: 0.0}", negZero.toString());
    }

    /**
     * {@link MinMaxAvg} values are non-negative, finite milliseconds: {@code NaN} and
     * {@code +Infinity} are rejected with {@link IllegalArgumentException} too, although a plain
     * {@code value < 0} test lets both through (every comparison with {@code NaN} is {@code false}).
     */
    @ParameterizedTest
    @CsvSource({ "NaN, 0, 0", "0, NaN, 0", "0, 0, NaN", "Infinity, 0, 0", "0, Infinity, 0", "0, 0, Infinity" })
    void minMaxAvgRejectsNonFiniteValues(final double min, final double max, final double avg) {
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(min, max, avg));
    }

    /** Pins the documented {@code MinMaxAvg.toString()} format, including the no-observation case. */
    @Test
    void minMaxAvgToStringUsesTheDocumentedFormat() {
        assertEquals("{min: 5.2, max: 150.8, avg: 45.3}", new MinMaxAvg(5.2, 150.8, 45.3).toString());
        assertEquals("{min: 0.0, max: 0.0, avg: 0.0}", new MinMaxAvg(0, 0, 0).toString());
    }

    @Test
    void sizeAndStatsSaturateInsteadOfOverflowingWhenEntryGaugesExceedLongMax() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        try {
            final Field memField = AbstractOffHeapCache.class.getDeclaredField("sizeInMemory");
            final Field diskField = AbstractOffHeapCache.class.getDeclaredField("sizeOnDisk");
            memField.setAccessible(true);
            diskField.setAccessible(true);
            final AtomicLong mem = (AtomicLong) memField.get(cache);
            final AtomicLong disk = (AtomicLong) diskField.get(cache);

            // mem + disk overflows signed long (wrapping negative / to 0 when cast to int) unless guarded.
            mem.set(1L << 31);
            disk.set(Long.MAX_VALUE);
            assertEquals(Integer.MAX_VALUE, cache.size());
            assertEquals(Integer.MAX_VALUE, cache.stats().size());

            mem.set(1L);
            disk.set(Long.MAX_VALUE);
            assertEquals(Integer.MAX_VALUE, cache.size());
            assertEquals(Integer.MAX_VALUE, cache.stats().size());
        } finally {
            cache.close();
        }
    }
}
