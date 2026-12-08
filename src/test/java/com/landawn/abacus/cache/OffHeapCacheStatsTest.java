/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.cache.OffHeapCacheStats.MinMaxAvg;

class OffHeapCacheStatsTest {

    // Construction and validation

    @Test
    void minMaxAvgRejectsInconsistentOrdering() {
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(2, 1, 1.5));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(1, 3, 0.5));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(1, 3, 3.5));
    }

    /**
     * {@link MinMaxAvg} tracks disk-I/O timings (milliseconds), which can never be negative, so the
     * record now rejects a negative {@code min}, {@code max}, or {@code avg} with
     * {@link IllegalArgumentException}.
     */
    @Test
    void minMaxAvgRejectsNegativeValues() {
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(-1, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(0, -1, 0));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(0, 0, -1));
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
     * Regression: {@link MinMaxAvg} documents its values as non-negative, finite milliseconds, but the
     * previous {@code N.checkArgNotNegative} guard let {@code NaN} and {@code +Infinity} through —
     * every comparison with {@code NaN} is {@code false}, so {@code NaN < 0} never fired. The compact
     * constructor now rejects non-finite values with {@link IllegalArgumentException} so an invalid
     * computed statistic fails fast instead of silently violating the invariant.
     */
    @Test
    void minMaxAvgRejectsNonFiniteValues() {
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(Double.NaN, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(0, Double.NaN, 0));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(0, 0, Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(Double.POSITIVE_INFINITY, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(0, Double.POSITIVE_INFINITY, 0));
        assertThrows(IllegalArgumentException.class, () -> new MinMaxAvg(0, 0, Double.POSITIVE_INFINITY));
    }

    @Test
    void recordAllZerosOk() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final OffHeapCacheStats stats = new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of());
        assertEquals(0, stats.capacity());
        assertEquals(0, stats.segmentSize());
        assertEquals(0.0D, stats.hitRate());
        assertEquals(0.0D, stats.missRate());
        assertTrue(stats.occupiedSlots().isEmpty());
    }

    /**
     * Regression coverage for the missing non-negative validation on
     * {@link OffHeapCacheStats}'s numeric components. The Javadoc has long stated that every
     * counter, size, and memory metric must be non-negative, but the canonical constructor
     * previously enforced this only for {@code writeToDiskTimeStats}, {@code readFromDiskTimeStats},
     * and {@code occupiedSlots}. The compact constructor now rejects any negative numeric input.
     */
    @Test
    void recordNegativeComponentRejected() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        // capacity negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(-1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // size negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, -1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // sizeOnDisk negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // putCount negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // putCountToDisk negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // getCount negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // hitCount negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, -1, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // hitCountFromDisk negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, -1, 0, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // missCount negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, -1, 0, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // evictionCount negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, -1, 0, 0, 0, 0, 0, z, z, 0, Map.of()));
        // evictionCountFromDisk negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, 0, 0, 0, 0, z, z, 0, Map.of()));
        // allocatedMemory negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, 0, 0, 0, z, z, 0, Map.of()));
        // occupiedMemory negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, 0, 0, z, z, 0, Map.of()));
        // dataSize negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, 0, z, z, 0, Map.of()));
        // segmentSize negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, -1, Map.of()));
        // dataSizeOnDisk negative
        assertThrows(IllegalArgumentException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, -1, z, z, 0, Map.of()));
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
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, nullNested));
    }

    @Test
    void recordPreservesNullPointerExceptionForNullSlotComponents() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final Map<Integer, Map<Integer, Integer>> slots = new LinkedHashMap<>();
        slots.put(null, Map.of());
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, slots));

        final Map<Integer, Integer> perSegment = new LinkedHashMap<>();
        slots.clear();
        slots.put(64, perSegment);
        perSegment.put(null, 0);
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, slots));

        perSegment.clear();
        perSegment.put(0, null);
        assertThrows(NullPointerException.class, () -> new OffHeapCacheStats(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, z, z, 1, slots));
    }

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
            assertTrue(!slots.getClass().getName().contains("TrustedOccupiedSlots"), slots.getClass().getName());
            assertThrows(UnsupportedOperationException.class, () -> slots.put(128, Map.of()));
            assertThrows(UnsupportedOperationException.class, () -> slots.get(64).put(4, 5));
            assertThrows(UnsupportedOperationException.class, () -> slots.entrySet().iterator().next().setValue(Map.of()));

            final OffHeapCacheStats rebuilt = new OffHeapCacheStats(stats.capacity(), stats.size(), stats.sizeOnDisk(), stats.putCount(),
                    stats.putCountToDisk(), stats.getCount(), stats.hitCount(), stats.hitCountFromDisk(), stats.missCount(), stats.evictionCount(),
                    stats.evictionCountFromDisk(), stats.allocatedMemory(), stats.occupiedMemory(), stats.dataSize(), stats.dataSizeOnDisk(),
                    stats.writeToDiskTimeStats(), stats.readFromDiskTimeStats(), stats.segmentSize(), new java.util.HashMap<>(slots));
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

    // Statistics

    /** Pins the documented {@code MinMaxAvg.toString()} format, including the no-observation case. */
    @Test
    void minMaxAvgToStringUsesTheDocumentedFormat() {
        assertEquals("{min: 5.2, max: 150.8, avg: 45.3}", new MinMaxAvg(5.2, 150.8, 45.3).toString());
        assertEquals("{min: 0.0, max: 0.0, avg: 0.0}", new MinMaxAvg(0, 0, 0).toString());
    }

    @Test
    void ratesCounterSumDoesNotOverflow() {
        final MinMaxAvg z = new MinMaxAvg(0, 0, 0);
        final OffHeapCacheStats stats = new OffHeapCacheStats(0, 0, 0, 0, 0, Long.MAX_VALUE, Long.MAX_VALUE, 0, Long.MAX_VALUE, 0, 0, 0, 0, 0, 0, z, z, 0,
                Map.of());

        assertEquals(0.5D, stats.hitRate());
        assertEquals(0.5D, stats.missRate());
    }

}
