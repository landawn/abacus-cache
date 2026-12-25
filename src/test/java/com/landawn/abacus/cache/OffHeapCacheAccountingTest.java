/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.totalOccupiedSlots;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.util.Strings;

/** Live gauges, cumulative counters and disk timing samples from AbstractOffHeapCache.stats(). */
class OffHeapCacheAccountingTest {

    // Size and occupancy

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

    /**
     * A disk-stored entry is counted exactly once in {@code dataSize} (which covers both tiers):
     * after a single disk-only put {@code dataSize() == dataSizeOnDisk()}, and both return to 0 once
     * the entry is removed.
     */
    @Test
    void diskEntriesAreCountedOnceInDataSize() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(newInMemoryStore(memStore))
                .storeSelector((k, v, size) -> 2) // disk only
                .build();

        try {
            final Account account = new Account();
            account.setEmailAddress("account@example.test");
            account.setFirstName(Strings.repeat("x", 5000));
            final String key = account.getEmailAddress();

            assertTrue(diskCache.put(key, account));

            final var statsAfterPut = diskCache.stats();
            // The single on-disk entry must be counted exactly once in dataSize.
            assertEquals(statsAfterPut.dataSizeOnDisk(), statsAfterPut.dataSize());
            assertEquals(account, diskCache.get(key).orElse(null));

            diskCache.remove(key);

            final var statsAfterRemove = diskCache.stats();
            assertEquals(0L, statsAfterRemove.dataSizeOnDisk());
            assertEquals(0L, statsAfterRemove.dataSize());
        } finally {
            diskCache.close();
        }
    }

    // Counter overflow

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

    @Test
    void statsRejectsNegativeEvictionCountFromDisk() throws Exception {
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

    // Disk timing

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

    @Test
    void timingStatsRejectCountOverflowAndZeroOutInvertedMinMaxSample() throws Exception {
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
        try {
            final Field timingField = AbstractOffHeapCache.class.getDeclaredField("writeToDiskTimes");
            timingField.setAccessible(true);
            final Object timing = timingField.get(cache);
            final Class<?> timingClass = timing.getClass();
            final Field countField = timingClass.getDeclaredField("count");
            final Field sumField = timingClass.getDeclaredField("sum");
            final Field minField = timingClass.getDeclaredField("min");
            final Field maxField = timingClass.getDeclaredField("max");
            countField.setAccessible(true);
            sumField.setAccessible(true);
            minField.setAccessible(true);
            maxField.setAccessible(true);

            // Simulate a torn sample where min > max.
            ((AtomicLong) minField.get(timing)).set(10L);
            ((AtomicLong) maxField.get(timing)).set(5L);
            ((LongAdder) sumField.get(timing)).add(10L);
            ((LongAdder) countField.get(timing)).increment();
            assertEquals(OffHeapCacheStats.ZERO, cache.stats().writeToDiskTimeStats(), "a torn sample with min > max must return ZERO");

            // Overflow count into the negative range.
            ((LongAdder) countField.get(timing)).add(Long.MIN_VALUE);
            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, cache::stats);
            assertTrue(failure.getMessage().contains("Disk timing accumulator overflowed"));
        } finally {
            cache.close();
        }
    }

    @Test
    void timingStatsRecordConvergesMinAndMaxUnderHeavyContention() throws Exception {
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
        final ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            final Field timingField = AbstractOffHeapCache.class.getDeclaredField("writeToDiskTimes");
            timingField.setAccessible(true);
            final Object timing = timingField.get(cache);
            final Method record = timing.getClass().getDeclaredMethod("record", long.class);
            record.setAccessible(true);

            final CyclicBarrier barrier = new CyclicBarrier(4);
            final List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                futures.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    for (long v = 5_000L; v >= 1L; v--) {
                        record.invoke(timing, v);
                    }
                    barrier.await(5, TimeUnit.SECONDS);
                    for (long v = 5_001L; v <= 10_000L; v++) {
                        record.invoke(timing, v);
                    }
                    return null;
                }));
            }
            for (final Future<?> f : futures) {
                f.get(15, TimeUnit.SECONDS);
            }

            final OffHeapCacheStats.MinMaxAvg snapshot = cache.stats().writeToDiskTimeStats();
            assertEquals(1.0, snapshot.min());
            assertEquals(10_000.0, snapshot.max());
            assertEquals(5_000.5, snapshot.avg());
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            cache.close();
        }
    }

    /**
     * Disk-timing statistics sampled by {@link AbstractOffHeapCache#stats}
     * while puts record new observations concurrently are always valid: once a write was counted,
     * {@code min}, {@code max}, and {@code avg} are finite and ordered (a torn sample, such as a
     * positive count with an unset minimum, must never surface).
     */
    @Test
    void statisticsRemainValidDuringConcurrentDiskWrites() throws Exception {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(newInMemoryStore(memStore))
                .storeSelector((k, v, size) -> 2) // disk only: every put records a store-write time
                .statsTimeOnDisk(true)
                .build();

        final ExecutorService executor = Executors.newFixedThreadPool(2);
        final CountDownLatch firstWrite = new CountDownLatch(1);
        final CountDownLatch firstSample = new CountDownLatch(1);
        try {
            final Future<?> writer = executor.submit(() -> {
                for (int i = 0; i < 1_000; i++) {
                    final Account account = new Account();
                    account.setId(i);
                    account.setFirstName("x".repeat(2_048));
                    assertTrue(diskCache.put("k" + i % 64, account));
                    if (i == 0) {
                        firstWrite.countDown();
                        assertTrue(firstSample.await(5, TimeUnit.SECONDS));
                    }
                }
                return null;
            });
            final Future<?> reader = executor.submit(() -> {
                assertTrue(firstWrite.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < 1_000; i++) {
                    final var snapshot = diskCache.stats();
                    final var timing = snapshot.writeToDiskTimeStats();
                    assertTrue(snapshot.putCountToDisk() > 0);
                    assertTrue(Double.isFinite(timing.min()) && Double.isFinite(timing.max()) && Double.isFinite(timing.avg()));
                    assertTrue(timing.min() >= 0 && timing.min() <= timing.avg() && timing.avg() <= timing.max());
                    firstSample.countDown();
                }
                return null;
            });
            writer.get(15, TimeUnit.SECONDS);
            reader.get(15, TimeUnit.SECONDS);
            assertEquals(1_000, diskCache.stats().putCountToDisk());
        } finally {
            firstSample.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            diskCache.close();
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
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            cache.close();
        }
    }
}
