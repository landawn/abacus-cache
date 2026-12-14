/*
 * Copyright (c) 2025, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.cache;

import java.util.AbstractMap;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.landawn.abacus.util.N;

/**
 * An immutable snapshot of off-heap cache statistics at a specific point in time.
 * This record provides comprehensive metrics about off-heap cache performance, including
 * memory usage, disk operations, and segment allocation details. In addition to the basic
 * cache counters (size, put/get/hit/miss/eviction counts) it exposes off-heap-specific
 * metrics such as disk I/O timings and memory segment utilization.
 *
 * <p><b>&#9888;&#65039; Independently sampled fields:</b> The cache gathers these components from
 * several concurrent counters and data structures. Relationships described below are
 * conceptual and may be transiently inconsistent while operations are in flight. For example,
 * a maintenance pass can decrement {@link #size()} before incrementing {@link #evictionCount()}.
 * Use the counters for monitoring and avoid treating changes in one field as a completion signal.
 *
 * <p>Understanding the metrics:
 * <ul>
 * <li>Memory metrics: {@code allocatedMemory} is the total reserved off-heap memory;
 *     {@code occupiedMemory} is the slot space currently in use by memory-resident entries.</li>
 * <li>Data metrics: {@code dataSize} is the total serialized payload bytes tracked by the cache and
 *     covers BOTH the off-heap memory pool and the disk store. {@code dataSizeOnDisk} is the disk
 *     subset; the in-memory portion is {@code dataSize - dataSizeOnDisk}. The in-memory portion is
 *     typically smaller than {@code occupiedMemory} because the slot allocator rounds each entry up
 *     to the next multiple of the minimum block size (64 bytes).</li>
 * <li>Hit metrics: conceptually, {@code hitCount + missCount = getCount}. {@code hitCountFromDisk}
 *     is the subset of {@code hitCount} whose value was reconstructed from bytes read from the
 *     disk store. A lookup that finds a disk-backed entry whose backing bytes are missing counts
 *     as a miss. A lookup that throws while reading or deserializing (or whose custom deserializer
 *     returns {@code null}) is counted in neither {@code hitCount} nor {@code hitCountFromDisk}.</li>
 * <li>Put metrics: {@code putCount} counts successful {@code put} operations — those that stored
 *     the value in off-heap memory or in the disk store, including a put that threw after its value
 *     was already mapped (a throwing key method; see the cache's {@code put}). Failed attempts (no memory available and
 *     no disk fallback, or a rejected/failed store write) are not counted, and internal
 *     disk-to-memory promotions are not counted either. As an approximate identity,
 *     {@code putCount} &asymp; {@code size + evictionCount + removed/replaced entries}
 *     (note that {@code evictionCountFromDisk} is already included in {@code evictionCount};
 *     it is the disk-resident subset, not an additional count).</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // OffHeapStore is an interface; supply your own implementation (e.g., a file-backed store).
 * OffHeapStore<String> diskStore = myFileBackedOffHeapStore(Paths.get("/tmp/cache"));
 * OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]>builder()
 *     .capacityInMB(100)
 *     .evictDelay(60000)
 *     .offHeapStore(diskStore) // the disk metrics below stay 0 without a disk store
 *     .statsTimeOnDisk(true)   // also required for the disk-timing stats below; defaults to false
 *     .build();
 * // ... use cache ...
 * OffHeapCacheStats stats = cache.stats();
 *
 * // Memory efficiency (memoryUtilization() is zero-safe)
 * double memUtilization = stats.memoryUtilization();
 * System.out.println("Memory utilization: " + (memUtilization * 100) + "%");
 *
 * // Hit rate (hitRate() is zero-safe: it returns 0.0 when there have been no requests)
 * double hitRate = stats.hitRate();
 * System.out.println("Hit rate: " + (hitRate * 100) + "%");
 *
 * // Disk performance
 * System.out.println("Disk write avg time: " + stats.writeToDiskTimeStats().avg() + "ms");
 * System.out.println("Disk read avg time: " + stats.readFromDiskTimeStats().avg() + "ms");
 *
 * // Fragmentation analysis (compare in-memory occupancy against the in-memory data size).
 * // With a quiescent cache the ratio is normally >= 1.0 because slots are rounded up;
 * // under concurrent updates treat the independently sampled result as approximate.
 * long inMemoryDataSize = Math.max(0L, stats.dataSize() - stats.dataSizeOnDisk());
 * double occupancyRatio = inMemoryDataSize == 0 ? 1.0
 *         : (double) stats.occupiedMemory() / inMemoryDataSize;
 * System.out.println("Memory overhead: " + ((occupancyRatio - 1) * 100) + "%");
 * }</pre>
 *
 * @param capacity a theoretical upper bound on the number of memory-resident entries, derived from the
 *                 off-heap memory budget as {@code allocatedMemory / MIN_BLOCK_SIZE} (currently
 *                 {@code allocatedMemory / 64}), capped at {@link Integer#MAX_VALUE}: every such entry
 *                 occupies at least one 64-byte slot. Entries above 64 bytes need larger or additional
 *                 slots, so off-heap memory typically fills long before the memory-resident count
 *                 ({@code size - sizeOnDisk}) approaches this value. It does not bound {@code size},
 *                 which also counts disk-spilled entries.
 * @param size the current number of mapped entries in the cache, counting both memory-resident and disk-spilled
 *             entries (including expired entries not yet removed by an access or maintenance sweep), capped at
 *             {@link Integer#MAX_VALUE} (unlike the {@code long} {@code sizeOnDisk}). To compute
 *             the memory-only entry count safely under concurrent updates when the total entry count is below
 *             {@link Integer#MAX_VALUE}, use {@code Math.max(0L, stats.size() - stats.sizeOnDisk())}; if
 *             {@code size} has saturated at {@link Integer#MAX_VALUE}, that difference is only a lower bound.
 * @param sizeOnDisk the number of disk-backed mappings, including expired entries awaiting
 *                   removal and entries whose missing bytes the cache has yet to discover.
 *                   These mappings count toward {@code size}. Unmapped keys awaiting a store
 *                   cleanup retry count toward neither gauge.
 * @param putCount the total number of successful put operations since cache creation, counting values
 *                 stored in off-heap memory and values written to the disk store. A put that throws
 *                 after its value was already mapped is counted. A put that fails (e.g., memory-only
 *                 routing rejected under memory pressure, or neither memory nor disk could accept the
 *                 value) is not counted; internal
 *                 disk-to-memory promotions are not counted either.
 * @param putCountToDisk the number of put operations that resulted in writing data to disk. This occurs
 *                       when off-heap memory is full, or the value can never fit in off-heap memory, and the
 *                       value is stored to disk via the configured {@link OffHeapStore}, or when the
 *                       {@code storeSelector} explicitly routes the value to disk. It is a subset of
 *                       {@code putCount}.
 * @param getCount the total number of lookups classified as a hit or miss since cache creation.
 *                 Failures before that classification (such as a throwing store read or a corrupt
 *                 payload length) are not counted. Conceptually, {@code getCount = hitCount + missCount};
 *                 the sum saturates at {@link Long#MAX_VALUE} if the two counters would overflow.
 * @param hitCount the number of get operations that found a live entry and successfully reconstructed
 *                 its value. A get that finds a disk-backed entry whose backing bytes are confirmed missing
 *                 counts as a miss, not a hit. A get that throws while reading or deserializing (or whose
 *                 deserializer returns {@code null}) is not counted here. To approximate hits served purely
 *                 from off-heap memory, subtract {@code hitCountFromDisk} from {@code hitCount}.
 * @param hitCountFromDisk the number of get operations whose value was successfully reconstructed from
 *                       bytes read from the configured {@link OffHeapStore}. A later promotion failure
 *                       does not reverse the hit. This normally forms a subset of {@code hitCount},
 *                       but independently sampled counters can be transiently inconsistent.
 * @param missCount the number of failed get operations where the entry was not found in either memory or
 *                  disk. This can occur when the key never existed, was explicitly removed, has expired, or
 *                  still had a cache mapping whose backing-store bytes were missing. A lookup that copied
 *                  live bytes before a concurrent removal counts as a hit. If the removal won the race,
 *                  the lookup checks for a successor and records a miss only if it finds no live value.
 * @param evictionCount the total number of entries removed because they expired (lazily on access or by
 *                      the periodic maintenance sweep) or were reclaimed by the memory-pressure vacate
 *                      pass. Explicit {@code remove()} / {@code clear()} calls and {@code put()}
 *                      replacements are NOT counted here.
 * @param evictionCountFromDisk the number of disk-stored entries removed because they expired (lazily on
 *                              access or by the maintenance sweep). The vacate pass evicts only
 *                              memory-resident entries, so it never contributes here. Explicit
 *                              {@code remove()} / {@code clear()} and {@code put()} replacements of a
 *                              disk-stored key are NOT counted here.
 * @param allocatedMemory the total allocated off-heap memory in bytes. This is the fixed amount of
 *                        native memory reserved for the cache at creation, organized into fixed-size
 *                        segments.
 * @param occupiedMemory the currently occupied off-heap slot space in bytes. This includes serialized
 *                       data plus slot-rounding/alignment padding, but not the heap-resident entry metadata.
 * @param dataSize the total size of actual serialized data tracked by the cache in bytes, across both
 *                 the off-heap memory pool and the disk store, excluding any slot-allocation padding or
 *                 internal overhead. To isolate the in-memory portion, subtract {@code dataSizeOnDisk}
 *                 from {@code dataSize}.
 * @param dataSizeOnDisk serialized bytes attributed to the current disk-backed mappings. A store
 *                       may compress the bytes or add metadata. Orphaned bytes awaiting cleanup
 *                       are excluded, and missing bytes still count until a read retires the mapping.
 * @param writeToDiskTimeStats statistics for successful disk-spilled put operations, tracking the minimum, maximum, and
 *                             average time in milliseconds. The measured window is the store write
 *                             ({@code OffHeapStore.put()}) itself, excluding serialization, the preceding
 *                             failed in-memory slot search, and the entry installation - the write
 *                             counterpart of {@code readFromDiskTimeStats}. Each observation is truncated to
 *                             whole milliseconds, so a store write faster than 1 ms records {@code 0}; only
 *                             the average can be fractional. Timing observations are recorded
 *                             only when the cache is built with {@code statsTimeOnDisk(true)} (it defaults to
 *                             {@code false}); when disabled, no observations are ever recorded and all three
 *                             values stay {@code 0.0}.
 * @param readFromDiskTimeStats statistics for disk read operations, tracking the minimum, maximum, and
 *                              average time in milliseconds for reading entry bytes from the store. The
 *                              measured window is the store read ({@code OffHeapStore.get()}) itself;
 *                              lookups that never reach the store (entry already removed or replaced
 *                              concurrently), throwing store reads, and corrupt-length results are not
 *                              recorded. Confirmed store misses are recorded. Observations are truncated to
 *                              whole milliseconds, as for {@code writeToDiskTimeStats}. Timing observations
 *                              are recorded only when the cache is built with {@code statsTimeOnDisk(true)} (it defaults to
 *                              {@code false}); when disabled, no observations are ever recorded and all
 *                              three values stay {@code 0.0}. This helps monitor disk read performance
 *                              and cache hit efficiency.
 * @param segmentSize the size of each memory segment in bytes. The off-heap memory is organized into
 *                    fixed-size segments (the built-in caches always use 1MB = 1048576 bytes) to manage
 *                    memory allocation and reduce fragmentation.
 * @param occupiedSlots a detailed map showing memory slot occupation across segments. The outer map's key
 *                      is the slot size in bytes - any multiple of the 64-byte minimum block size up to
 *                      {@code maxBlockSize} (e.g., 64, 128, 192, 256, 320, ...), not only powers of two - and
 *                      the inner map contains segment index as key and the number of occupied slots in
 *                      that segment as value. Dedicated segments can remain visible with a count of
 *                      zero until reclamation. In-flight writes and promotions can occupy slots
 *                      before their entries contribute to {@code occupiedMemory}.
 * @see OffHeapCache#stats()
 * @see ForeignMemoryOffHeapCache#stats()
 * @see MinMaxAvg
 */
public record OffHeapCacheStats(int capacity, int size, long sizeOnDisk, long putCount, long putCountToDisk, long getCount, long hitCount,
        long hitCountFromDisk, long missCount, long evictionCount, long evictionCountFromDisk, long allocatedMemory, long occupiedMemory, long dataSize,
        long dataSizeOnDisk, MinMaxAvg writeToDiskTimeStats, MinMaxAvg readFromDiskTimeStats, int segmentSize,
        Map<Integer, Map<Integer, Integer>> occupiedSlots) {

    static final MinMaxAvg ZERO = new MinMaxAvg(0.0D, 0.0D, 0.0D);

    /**
     * Marks an occupied-slots map that the cache itself built as already validated and deeply
     * unmodifiable, so the canonical constructor stores it as is instead of validating and copying it
     * a second time (stats() is called by monitoring code, often per scrape). The record never exposes
     * this wrapper: {@link #immutableCopyOf} unwraps it.
     */
    private static final class TrustedOccupiedSlots extends AbstractMap<Integer, Map<Integer, Integer>> {
        final Map<Integer, Map<Integer, Integer>> unmodifiableDelegate;

        TrustedOccupiedSlots(final Map<Integer, Map<Integer, Integer>> unmodifiableDelegate) {
            this.unmodifiableDelegate = unmodifiableDelegate;
        }

        @Override
        public int size() {
            return unmodifiableDelegate.size();
        }

        @Override
        public boolean isEmpty() {
            return unmodifiableDelegate.isEmpty();
        }

        @Override
        public boolean containsKey(final Object key) {
            return unmodifiableDelegate.containsKey(key);
        }

        @Override
        public Map<Integer, Integer> get(final Object key) {
            return unmodifiableDelegate.get(key);
        }

        @Override
        public Set<Entry<Integer, Map<Integer, Integer>>> entrySet() {
            return unmodifiableDelegate.entrySet();
        }
    }

    /**
     * Wraps an occupied-slots map for the copy-free path of the canonical constructor. The caller
     * guarantees what the copying path would otherwise establish: valid entries (positive slot
     * sizes, non-negative segment indices and counts, no {@code null}s) and a map that is deeply
     * unmodifiable (the outer map and every nested map) and referenced by nothing else. Nothing checks
     * this; only {@link AbstractOffHeapCache#stats()} calls it.
     */
    static Map<Integer, Map<Integer, Integer>> wrapTrustedOccupiedSlots(final Map<Integer, Map<Integer, Integer>> unmodifiableSlots) {
        Objects.requireNonNull(unmodifiableSlots, "unmodifiableSlots cannot be null");
        return unmodifiableSlots.isEmpty() ? Map.of() : new TrustedOccupiedSlots(unmodifiableSlots);
    }

    /**
     * Canonical constructor that validates every component (numeric ranges, non-{@code null}
     * references, and the {@code occupiedSlots} entries) and stores a deeply unmodifiable
     * defensive copy of {@code occupiedSlots}. (Statistics built by the cache itself skip the
     * second validation and copy of a map the cache already built that way.)
     *
     * <p>All numeric components must be non-negative per the field documentation. The
     * cross-component invariants between counters (e.g. {@code getCount == hitCount + missCount})
     * are <em>not</em> enforced because the underlying counters are sampled non-atomically and
     * may be transiently inconsistent under concurrent activity.
     *
     * <p>Unlike {@link CacheStats}, which uses {@code -1} as a "not tracked" sentinel for its
     * {@code maxMemory}/{@code dataSize} components, the off-heap cache always tracks its memory and
     * data sizes, so every numeric component here is strictly non-negative (there is no {@code -1}
     * sentinel).
     *
     * <p><b>Exception convention:</b> by deliberate design, {@code null} reference components are
     * rejected with {@link NullPointerException} (via {@link Objects#requireNonNull}), while an
     * out-of-range numeric component is rejected with {@link IllegalArgumentException}. This mirrors
     * the {@link java.util.Objects} convention for record/invariant null-checks and is intentionally
     * distinct from the argument-validation helpers used elsewhere in the cache API.
     *
     * @throws IllegalArgumentException if any numeric component is negative, or if {@code occupiedSlots}
     *                                  contains a non-positive slot size, or a negative segment index
     *                                  or occupied-slot count
     * @throws NullPointerException if {@code writeToDiskTimeStats}, {@code readFromDiskTimeStats},
     *         or {@code occupiedSlots} is {@code null}, or if {@code occupiedSlots} contains a
     *         {@code null} key, nested map, segment index, or occupied-slot count
     */
    public OffHeapCacheStats {
        // The message lists every value, as CacheStats does, so a counter that overflowed (the
        // documented cause of this failure in AbstractOffHeapCache#stats()) can be identified.
        if (capacity < 0 || size < 0 || sizeOnDisk < 0 || putCount < 0 || putCountToDisk < 0 || getCount < 0 || hitCount < 0 || hitCountFromDisk < 0
                || missCount < 0 || evictionCount < 0 || evictionCountFromDisk < 0 || allocatedMemory < 0 || occupiedMemory < 0 || dataSize < 0
                || dataSizeOnDisk < 0) {
            throw new IllegalArgumentException("OffHeapCacheStats numeric components must all be non-negative; got capacity=" + capacity + ", size=" + size
                    + ", sizeOnDisk=" + sizeOnDisk + ", putCount=" + putCount + ", putCountToDisk=" + putCountToDisk + ", getCount=" + getCount + ", hitCount="
                    + hitCount + ", hitCountFromDisk=" + hitCountFromDisk + ", missCount=" + missCount + ", evictionCount=" + evictionCount
                    + ", evictionCountFromDisk=" + evictionCountFromDisk + ", allocatedMemory=" + allocatedMemory + ", occupiedMemory=" + occupiedMemory
                    + ", dataSize=" + dataSize + ", dataSizeOnDisk=" + dataSizeOnDisk);
        }

        Objects.requireNonNull(writeToDiskTimeStats, "writeToDiskTimeStats cannot be null");
        Objects.requireNonNull(readFromDiskTimeStats, "readFromDiskTimeStats cannot be null");
        N.checkArgument(segmentSize >= 0, "OffHeapCacheStats segmentSize must be non-negative, but was: {}", segmentSize);
        occupiedSlots = immutableCopyOf(Objects.requireNonNull(occupiedSlots, "occupiedSlots cannot be null"));
    }

    /**
     * Returns the cache hit rate as a fraction in {@code [0.0, 1.0]}.
     * The rate is computed as {@code hitCount / (hitCount + missCount)} and includes hits served
     * from disk (see {@link #hitCountFromDisk()} for successful disk reads, including those that
     * promote the entry to memory). See {@link #hitCount()}
     * for the treatment of exceptional reconstruction failures.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // After three memory hits, one disk hit and one miss
     * double fraction = cache.stats().hitRate();   // returns 0.8
     * }</pre>
     *
     * @return the ratio of hits to total get requests, or {@code 0.0} when no get requests have been
     *         recorded (i.e. {@code hitCount + missCount == 0})
     * @see #missRate()
     */
    public double hitRate() {
        // Convert before adding so two valid, non-negative long counters cannot overflow their
        // denominator and produce a negative or out-of-range rate.
        final double requestCount = (double) hitCount + missCount;
        return requestCount == 0.0D ? 0.0D : hitCount / requestCount;
    }

    /**
     * Returns the cache miss rate as a fraction in {@code [0.0, 1.0]}.
     * The rate is computed as {@code missCount / (hitCount + missCount)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use missRate() directly. Both rates are zero before the first lookup.
     * double fraction = cache.stats().missRate();   // returns 0.0 for a new cache
     * }</pre>
     *
     * @return the ratio of misses to total get requests, or {@code 0.0} when no get requests have been
     *         recorded (i.e. {@code hitCount + missCount == 0})
     * @see #hitRate()
     */
    public double missRate() {
        final double requestCount = (double) hitCount + missCount;
        return requestCount == 0.0D ? 0.0D : missCount / requestCount;
    }

    /**
     * Returns the fraction of allocated off-heap memory currently occupied by memory-resident entries,
     * computed as {@code (double) occupiedMemory / allocatedMemory}. Each occupied slot
     * counts at its full size, including padding. Free slots in a partially used segment
     * can serve only that segment's slot size, so even low utilization does not guarantee
     * that a particular value will fit.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // A single 100-byte payload occupies a 128-byte slot in a 1 MiB cache.
     * double used = cache.stats().memoryUtilization();   // returns 128.0 / 1_048_576
     * }</pre>
     *
     * @return the memory utilization ratio, or {@code 0.0} when {@code allocatedMemory == 0}
     * @see #occupiedMemory()
     * @see #allocatedMemory()
     */
    public double memoryUtilization() {
        return allocatedMemory == 0L ? 0.0D : (double) occupiedMemory / allocatedMemory;
    }

    /**
     * Returns a map of occupied memory slots organized by slot size.
     * The outer map's key is the slot size in bytes, and the inner map contains the segment
     * index as key and the number of occupied slots in that segment as value. This provides
     * detailed information about memory fragmentation and utilization.
     * A segment that has become empty may still appear with a zero count until its dedicated
     * slot-size assignment is reclaimed by an allocation that needs a free segment, maintenance, a
     * vacate pass, or {@code clear()}.
     *
     * <p>The map returned by this accessor is deeply unmodifiable: both the outer map and the
     * nested maps are defensive copies, captured during record construction or, for statistics
     * the cache produced, when the cache took the snapshot.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * Map<Integer, Map<Integer, Integer>> slots = stats.occupiedSlots();
     * // For this snapshot, slots == {1024={0=5, 1=3}, 2048={2=2}}:
     * //   5 slots of 1KB in segment 0, 3 slots of 1KB in segment 1, 2 slots of 2KB in segment 2.
     * slots.get(1024).get(0);                                          // returns 5 (Integer)
     * slots.get(1024).get(1);                                          // returns 3 (Integer)
     * slots.get(2048).get(2);                                          // returns 2 (Integer)
     *
     * // Sum the occupied 1KB slots across every segment.
     * int total1k = slots.get(1024).values().stream()
     *         .mapToInt(Integer::intValue).sum();                     // total1k == 8
     *
     * // The returned map is deeply unmodifiable (outer map and nested maps are defensive copies).
     * slots.put(4096, Map.of());                                      // throws UnsupportedOperationException
     * slots.get(1024).put(9, 9);                                      // throws UnsupportedOperationException
     *
     * // A fresh cache, or a cache just cleared without concurrent writes, has no dedicated segments.
     * Map<Integer, Map<Integer, Integer>> empty = emptyStats.occupiedSlots();
     * empty.isEmpty();                                                // returns true
     * }</pre>
     *
     * @return an unmodifiable map of slot sizes (in bytes) to per-segment occupation details;
     *         never {@code null}
     */
    @Override
    public Map<Integer, Map<Integer, Integer>> occupiedSlots() {
        return occupiedSlots;
    }

    /**
     * Validates the occupied-slot entries while taking a deeply unmodifiable snapshot.
     *
     * @throws NullPointerException if a slot size, nested map, segment index, or occupied-slot count is {@code null}
     * @throws IllegalArgumentException if a slot size is not positive, or a segment index or occupied-slot count is negative
     */
    private static Map<Integer, Map<Integer, Integer>> immutableCopyOf(final Map<Integer, Map<Integer, Integer>> occupiedSlots)
            throws NullPointerException, IllegalArgumentException {
        if (occupiedSlots instanceof final TrustedOccupiedSlots trusted) {
            return trusted.unmodifiableDelegate;
        }

        if (occupiedSlots.isEmpty()) {
            return Map.of();
        }

        final Map<Integer, Map<Integer, Integer>> copy = LinkedHashMap.newLinkedHashMap(occupiedSlots.size());

        for (final Map.Entry<Integer, Map<Integer, Integer>> entry : occupiedSlots.entrySet()) {
            final Integer sizeOfSlot = Objects.requireNonNull(entry.getKey(), "occupiedSlots contains a null key");
            final Map<Integer, Integer> segmentSlots = Objects.requireNonNull(entry.getValue(),
                    () -> "occupiedSlots contains a null nested map for slot size: " + sizeOfSlot);
            N.checkArgument(sizeOfSlot > 0, () -> "occupiedSlots contains a non-positive slot size: " + sizeOfSlot);

            if (segmentSlots.isEmpty()) {
                copy.put(sizeOfSlot, Map.of());
                continue;
            }

            final Map<Integer, Integer> segmentCopy = LinkedHashMap.newLinkedHashMap(segmentSlots.size());
            for (final Map.Entry<Integer, Integer> segmentEntry : segmentSlots.entrySet()) {
                final Integer segmentIndex = Objects.requireNonNull(segmentEntry.getKey(),
                        () -> "occupiedSlots contains a null segment index for slot size: " + sizeOfSlot);
                final Integer occupiedCount = Objects.requireNonNull(segmentEntry.getValue(),
                        () -> "occupiedSlots contains a null occupied count for slot size: " + sizeOfSlot + ", segment: " + segmentIndex);

                N.checkArgument(segmentIndex >= 0 && occupiedCount >= 0,
                        () -> "occupiedSlots contains a negative segment index/count for slot size " + sizeOfSlot + ": " + segmentIndex + "=" + occupiedCount);

                segmentCopy.put(segmentIndex, occupiedCount);
            }

            copy.put(sizeOfSlot, Collections.unmodifiableMap(segmentCopy));
        }

        return Collections.unmodifiableMap(copy);
    }

    /**
     * Statistics for the minimum, maximum, and average values of a metric.
     * Within {@link OffHeapCacheStats} this is used to track disk I/O timings (values are in
     * milliseconds). When no observations have been recorded - including when timing collection is
     * disabled on the cache - all three values are reported as {@code 0.0}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * MinMaxAvg writeStats = stats.writeToDiskTimeStats();
     * System.out.println("Write time - Min: " + writeStats.min() + "ms, " +
     *                    "Max: " + writeStats.max() + "ms, " +
     *                    "Avg: " + writeStats.avg() + "ms");
     * }</pre>
     *
     * @param min the minimum observed value ({@code 0.0} if no observations have been recorded)
     * @param max the maximum observed value ({@code 0.0} if no observations have been recorded)
     * @param avg the average of all observed values, rounded to two decimal places by cache timing
     *            snapshots ({@code 0.0} if no observations have been recorded)
     */
    public record MinMaxAvg(double min, double max, double avg) {
        /**
         * Canonical constructor that validates the values are non-negative and finite. The tracked
         * metric (disk I/O timing in milliseconds) can never be negative, NaN, or infinite, so any
         * such value indicates a programming error.
         *
         * @throws IllegalArgumentException if {@code min}, {@code max}, or {@code avg} is negative,
         *                                  NaN, or infinite, or if {@code min <= avg <= max} does not hold
         */
        public MinMaxAvg {
            // N.checkArgNotNegative(double) only rejects values strictly less than 0; because every
            // comparison with NaN is false, NaN (and +Infinity) would slip through and silently
            // violate the documented "can never be negative" / finite-millisecond invariant. Reject
            // non-finite values explicitly so an invalid computed statistic fails fast.
            checkNonNegativeFinite(min, "min");
            checkNonNegativeFinite(max, "max");
            checkNonNegativeFinite(avg, "avg");

            // Normalize IEEE 754 -0.0 to +0.0 so equality, hashCode, and toString stay consistent.
            min = min == 0.0D ? 0.0D : min;
            max = max == 0.0D ? 0.0D : max;
            avg = avg == 0.0D ? 0.0D : avg;

            if (avg < min || avg > max) {
                throw new IllegalArgumentException("Expected min <= avg <= max but was: min=" + min + ", avg=" + avg + ", max=" + max);
            }
        }

        /**
         * Checks one timing component without changing the diagnostic name supplied by its caller.
         *
         * @throws IllegalArgumentException if {@code value} is negative, NaN, or infinite
         */
        private static void checkNonNegativeFinite(final double value, final String name) throws IllegalArgumentException {
            N.checkArgument(Double.isFinite(value) && value >= 0, () -> "'" + name + "' must be a non-negative finite number but was: " + value);
        }

        /**
         * Returns a string representation of the statistics in a JSON-like format.
         * The format is {@code {min: <value>, max: <value>, avg: <value>}}, where each value is
         * a {@code double} (typically representing milliseconds in the context of
         * {@link OffHeapCacheStats}).
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * MinMaxAvg stats = new MinMaxAvg(5.2, 150.8, 45.3);
         * stats.toString();                                  // returns "{min: 5.2, max: 150.8, avg: 45.3}"
         *
         * // When no observations have been recorded every value is 0.0 (a double, so it prints as "0.0").
         * new MinMaxAvg(0, 0, 0).toString();                 // returns "{min: 0.0, max: 0.0, avg: 0.0}"
         * }</pre>
         *
         * @return a formatted string showing the min, max, and avg values in a JSON-like format
         */
        @Override
        public String toString() {
            return "{min: " + min + ", max: " + max + ", avg: " + avg + "}";
        }
    }
}
