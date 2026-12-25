/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertDoesNotScheduleVacation;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.setEntryActivityPrint;
import static com.landawn.abacus.cache.OffHeapTestSupport.vacatingGateOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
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
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.IntToLongFunction;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestKeys.HashedKey;
import com.landawn.abacus.cache.OffHeapTestKeys.ThrowingHashKey;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.util.N;

/** Memory pressure, asynchronous eviction and least recently accessed candidate selection. */
class OffHeapCacheEvictionTest {

    // Pressure and spillover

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

    // Scheduling and diagnostics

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
     * vacate() checks the debounce, then wins the single-flight gate, then re-checks the debounce:
     * another pass may finish (stamping lastVacateFinishedNanos and releasing the gate) in between.
     * The re-check must release the gate on the calling thread and schedule nothing. The clock seam
     * simulates that pass finishing exactly between the two reads.
     */
    @Test
    void vacateReCheckReleasesGateWithoutSchedulingWhenAPassFinishesAfterTheDebounceCheck() throws Exception {
        final Field lastFinishedField = AbstractOffHeapCache.class.getDeclaredField("lastVacateFinishedNanos");
        lastFinishedField.setAccessible(true);
        final AtomicInteger clockReads = new AtomicInteger();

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

            final AtomicBoolean vacating = vacatingGateOf(cache);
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

            final AtomicBoolean vacating = vacatingGateOf(cache);

            awaitCondition("vacation gate released", () -> !vacating.get());

            assertFalse(vacating.get(), "a failed vacate pass must release the single-flight gate");
            assertEquals(1, cache.size(), "the failed pass evicted nothing");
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

    // Expired entries and disk mappings

    /**
     * Regression: the vacate pass swept expired DISK entries as well, so under memory pressure it
     * first waited on {@code OffHeapStore.remove} (disk I/O) for entries whose removal frees no
     * native memory. It now sweeps only memory entries; expired disk entries are left to the
     * maintenance pass or to their next read.
     */
    @Test
    void vacateSweepLeavesExpiredDiskEntriesToMaintenanceAndReads() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicInteger storeRemovals = new AtomicInteger();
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

    @Test
    void vacatePreservesDiskEntriesWhileRelievingMemoryPressure() {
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

    /**
     * Regression: when the vacate pass's expiry sweep freed part of the vacatingFactor share but not
     * all of it, the pass still evicted a full share of the entries left, ignoring what the sweep
     * freed: with 25 expired entries of 128, it swept those 25 and then evicted 20 live ones. The
     * expired entries now count toward the share (and sweeping >= 25 spares the entire live working
     * set even with {@code evictDelay == 0}).
     */
    @ParameterizedTest
    @ValueSource(ints = { 24, 25, 80 })
    void vacateCountsSweptExpiredEntriesTowardItsShare(final int expired) throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        try {
            // A full segment has 128 slots. The 20% target is 25 entries, so a sweep can fall short,
            // match exactly, or exceed the target without evicting any live entries.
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

            final int expectedEvictions = Math.max(25, expired);
            final int expectedSurvivors = 128 - expectedEvictions;
            if (expired >= 25) {
                verify(activity, Mockito.never()).getAccessCount(); // No candidate snapshot once expiry meets the target.
            } else {
                assertFalse(cache.containsKey("live-103"), "only the oldest live entry should fill the shortfall");
            }
            assertEquals(expectedEvictions, cache.stats().evictionCount());
            assertEquals(expectedSurvivors, cache.size());
            for (int i = 0; i < expectedSurvivors; i++) {
                assertNotNull(cache.getOrNull("live-" + i), "live entry must be preserved: live-" + i);
            }
        } finally {
            cache.close();
        }
    }

    // Least recently accessed entries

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

    /** Least-recently-accessed order holds for entries idle for weeks too: the older of two old entries goes. */
    @Test
    void victimsAreChosenByAgeEvenAmongEntriesIdleForWeeks() throws Exception {
        // vacatingFactor 0.005 of 128 entries rounds to a single victim.
        final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.005f).build();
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
            verify(logger, timeout(5_000)).warn(
                    eq(failures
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

    // Candidate selection and limits

    @Test
    @SuppressWarnings("unchecked")
    void candidateSnapshotSkipsRetiredEntriesAndStopsAtTheArrayLimit() throws Exception {
        final Class<?> type = Class.forName(AbstractOffHeapCache.class.getName() + "$EvictionCandidates");
        final var constructor = type.getDeclaredConstructor(int.class);
        constructor.setAccessible(true);
        final var snapshot = (BiConsumer<String, AbstractOffHeapCache.Entry<byte[]>>) constructor.newInstance(1);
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
     * Regression: the vacate pass's median-of-three quickselect took O(N^2) on adversarial access
     * orders, e.g. two ascending runs (two loaders filling two key ranges at once): 16 s for 100,000
     * candidates, while holding the lifecycle read lock. Past a depth limit it now sorts the remaining
     * range. The selection must stay correct for every order.
     */
    @Test
    void evictionCandidateSelectionStaysFastAndCorrectOnAdversarialAccessOrders() {
        final int n = 200_000;
        final int k = n / 5;
        final Random random = new Random(42);
        final Map<String, IntToLongFunction> orders = new LinkedHashMap<>();
        orders.put("two ascending halves", i -> i < n / 2 ? i : i - n / 2);
        orders.put("two ascending halves with millisecond plateaus", i -> (i < n / 2 ? i : i - n / 2) / 20);
        orders.put("organ pipe", i -> i < n / 2 ? i : n - i);
        orders.put("ascending", i -> i);
        orders.put("descending", i -> n - i);
        orders.put("all equal", i -> 7L);
        orders.put("random", i -> random.nextInt(1_000_000));

        for (final Map.Entry<String, IntToLongFunction> order : orders.entrySet()) {
            final long[] accessTimes = new long[n];
            for (int i = 0; i < n; i++) {
                accessTimes[i] = order.getValue().applyAsLong(i);
            }
            final long[] sorted = accessTimes.clone();
            Arrays.sort(sorted);

            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> AbstractOffHeapCache.selectSmallest(accessTimes, n, k), order.getKey());

            assertEquals(sorted[k - 1], accessTimes[k - 1], () -> order.getKey() + ": the k-th smallest must end up at index k - 1");
            for (int i = 0; i < k; i++) {
                assertTrue(accessTimes[i] <= accessTimes[k - 1], order.getKey());
            }
            for (int i = k; i < n; i++) {
                assertTrue(accessTimes[i] >= accessTimes[k - 1], order.getKey());
            }
            Arrays.sort(accessTimes);
            assertArrayEquals(sorted, accessTimes, () -> order.getKey() + ": the selection must only permute the values");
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
}
