/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestStores.newRemoveFailingStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertDoesNotScheduleVacation;
import static com.landawn.abacus.cache.OffHeapTestSupport.putToDiskMethod;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.cache.OffHeapTestCaches.InstallFailingOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestCaches.PromotionCopyOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestStores.StoreError;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.type.Type;

/** Recovery when writing bytes succeeds but publishing their disk mapping fails. */
class OffHeapCacheDiskWriteFailureTest {

    // Installation after the store accepted a write

    /** A store that accepted the bytes has already absorbed the spill when installation fails. */
    @Test
    void failedInstallAfterSuccessfulSpillDoesNotEvictOtherEntries() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(newInMemoryStore(backing), null, null);
        try {
            assertTrue(cache.put("occupant", new byte[64]));
            cache.armNextInstallFailure();
            // The only segment is dedicated to 64-byte slots, so this goes through the default disk fallback.
            assertDoesNotScheduleVacation(cache, () -> assertThrows(OutOfMemoryError.class, () -> cache.put("new", new byte[128])));
            assertTrue(backing.isEmpty());
            assertTrue(cache.containsKey("occupant"));
        } finally {
            cache.close();
        }
    }

    @Test
    void putToDiskFailureDuringEntryCreationCleansUpStoreBytesAndPreservesPriorMemoryEntry() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(disk))
                .build();

        try {
            final Method putToDisk = putToDiskMethod();
            final Type<byte[]> byteArrayType = Type.of(byte[].class);

            // Case 1: old == null, timedStorePut writes bytes, then Entry creation fails (liveTime=0 -> ActivityPrint throws IAE).
            final InvocationTargetException freshFailure = assertThrows(InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "fresh", byteArrayType, new byte[] { 1, 2, 3 }, 0L, 60_000L, false));
            assertInstanceOf(IllegalArgumentException.class, freshFailure.getCause());
            assertFalse(disk.containsKey("fresh"), "orphaned store bytes must be removed when Entry creation fails");
            assertEquals(0, cache.size());

            // Case 2: old is memory-backed; Entry creation failure must keep old intact and remove newly written store bytes.
            final byte[] priorValue = { 9, 8, 7 };
            assertTrue(cache.put("existing", priorValue));
            final InvocationTargetException replaceFailure = assertThrows(InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "existing", byteArrayType, new byte[] { 4, 5, 6 }, 0L, 60_000L, false));
            assertInstanceOf(IllegalArgumentException.class, replaceFailure.getCause());
            assertFalse(disk.containsKey("existing"), "orphaned replacement store bytes must be removed");
            assertArrayEquals(priorValue, cache.getOrNull("existing"), "prior memory entry must remain intact");
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: when the prior entry is disk-backed, the store write overwrites its bytes before
     * the replacement Entry is built. A failure there used to leave the prior mapped to the NEW
     * bytes: an equal-size read returned the failed put's value, a different-size read threw
     * IllegalStateException on every get. The prior must now be retired together with those bytes.
     */
    @Test
    void putToDiskFailureDuringEntryCreationRetiresOverwrittenDiskBackedPrior() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();

        // storeSelector 2 = disk only, so both priors are disk-backed entries.
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(disk))
                .storeSelector((k, v, s) -> 2)
                .build();

        try {
            assertTrue(cache.put("sameSize", new byte[] { 1, 2, 3 }));
            assertTrue(cache.put("otherSize", new byte[] { 1, 2, 3, 4 }));
            assertEquals(2, cache.size());
            assertEquals(2L, cache.stats().sizeOnDisk());

            final Method putToDisk = putToDiskMethod();
            final Type<byte[]> byteArrayType = Type.of(byte[].class);

            for (final String key : List.of("sameSize", "otherSize")) {
                // liveTime=0 makes Entry creation throw AFTER the store write has overwritten the prior's bytes.
                final InvocationTargetException failure = assertThrows(InvocationTargetException.class,
                        () -> putToDisk.invoke(cache, key, byteArrayType, new byte[] { 7, 7, 7 }, 0L, 60_000L, false));
                assertInstanceOf(IllegalArgumentException.class, failure.getCause(), "the original failure must propagate unchanged: " + key);

                assertFalse(disk.containsKey(key), "the overwritten store bytes must be removed: " + key);
                assertNull(cache.getOrNull(key), "the key must read as a miss, never as the failed value or a size mismatch: " + key);
            }

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(0, cache.size(), "both retired priors must leave the entry count");
            assertEquals(0L, stats.sizeOnDisk());
            assertEquals(0L, stats.dataSizeOnDisk());
            assertEquals(0L, stats.evictionCount(), "retirement after a failed put is a removal, not an eviction");

            // The key is fully reusable afterwards.
            assertTrue(cache.put("otherSize", new byte[] { 5, 6 }));
            assertArrayEquals(new byte[] { 5, 6 }, cache.getOrNull("otherSize"));
        } finally {
            cache.close();
        }
    }

    // Retirement and orphan tracking

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void diskReplacementRollsBackAccountingAndRetriesFailedOrphanCleanup(final boolean removalFails) {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final StoreError removalFailure = new StoreError("cannot remove overwritten store bytes");
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(
                newRemoveFailingStore(backing, failingRemoves, removalFailure), null, (key, value, size) -> 2);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            cache.armNextInstallFailure();
            if (removalFails) {
                failingRemoves.set(1);
            }

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, () -> cache.put("key", new byte[] { 2, 3 }));
            assertEquals(removalFails ? List.of(removalFailure) : List.of(), List.of(failure.getSuppressed()));
            assertNull(cache.getOrNull("key"));
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().dataSize());
            assertEquals(0L, cache.stats().dataSizeOnDisk());
            assertEquals(removalFails, backing.containsKey("key"));

            cache.clear();
            assertTrue(backing.isEmpty());
            assertTrue(cache.put("key", new byte[] { 4 }));
            assertArrayEquals(new byte[] { 4 }, cache.getOrNull("key"));
        } finally {
            cache.close();
        }
    }

    /**
     * Regression: when retiring a disk-backed prior whose bytes a failed replacement already
     * overwrote, a store remove that throws an Error used to leave the prior mapped to the NEW
     * bytes. The prior must still be retired (a miss), the bytes left to the orphaned-key retry,
     * and both failures reported (the original as primary, the store Error suppressed).
     */
    @Test
    void putToDiskRetirementStillRetiresPriorWhenStoreRemoveThrowsError() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicBoolean failRemove = new AtomicBoolean();
        final Logger logger = mock(Logger.class);
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(newRemoveErrorStore(disk, failRemove), (key, value, size) -> 2, logger);

        try {
            final Field threshold = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeysWarnAt");
            threshold.setAccessible(true);
            threshold.setInt(cache, 1);
            assertTrue(cache.put("sameSize", new byte[] { 1, 2, 3 }));
            assertTrue(cache.put("otherSize", new byte[] { 1, 2, 3, 4 }));

            final Method putToDisk = putToDiskMethod();
            final Type<byte[]> byteArrayType = Type.of(byte[].class);

            failRemove.set(true);

            for (final String key : List.of("sameSize", "otherSize")) {
                // liveTime=0 makes Entry creation throw AFTER the store write has overwritten the prior's bytes.
                final InvocationTargetException failure = assertThrows(InvocationTargetException.class,
                        () -> putToDisk.invoke(cache, key, byteArrayType, new byte[] { 7, 7, 7 }, 0L, 60_000L, true));
                assertInstanceOf(IllegalArgumentException.class, failure.getCause(), key);
                assertTrue(Arrays.stream(failure.getCause().getSuppressed()).anyMatch(s -> "simulated store Error".equals(s.getMessage())),
                        "the store Error must be attached to the original failure: " + key);

                assertNull(cache.getOrNull(key), "the prior must be retired even though the store could not remove its bytes: " + key);
                assertTrue(disk.containsKey(key), "the unremovable bytes stay in the store for now: " + key);
            }

            verify(logger).warn(startsWith("1 off-heap cache keys have orphaned"));
            verify(logger).warn(startsWith("2 off-heap cache keys have orphaned"));
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());

            // The recorded keys are retried by the next clear() once the store works again.
            failRemove.set(false);
            cache.clear();
            assertTrue(disk.isEmpty(), "clear() must remove the orphaned bytes: " + disk.keySet());
        } finally {
            failRemove.set(false);
            cache.close();
        }
    }

    /**
     * Regression: the store-free fallback used to record the orphaned key BEFORE retiring the prior,
     * in one step, so a failure while recording (an OOM growing the set) skipped the retirement and
     * left the prior mapped to the failed put's bytes. Retirement must succeed on its own; the worst
     * case is store bytes the cache no longer tracks.
     */
    @Test
    void putToDiskRetirementSucceedsEvenWhenRecordingTheOrphanedKeyFails() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicBoolean failRemove = new AtomicBoolean();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newRemoveErrorStore(disk, failRemove))
                .storeSelector((k, v, s) -> 2)
                .build();

        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));

            // Recording an orphaned key now fails as well.
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new HashSet<String>() {
                @Override
                public boolean add(final String key) {
                    throw new OutOfMemoryError("simulated orphan-set growth OOM");
                }
            });

            final Method putToDisk = putToDiskMethod();
            failRemove.set(true);

            final InvocationTargetException failure = assertThrows(InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "k", Type.of(byte[].class), new byte[] { 7, 7, 7 }, 0L, 60_000L, true));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            final List<String> suppressed = Arrays.stream(failure.getCause().getSuppressed()).map(Throwable::getMessage).toList();
            assertTrue(suppressed.contains("simulated store Error") && suppressed.contains("simulated orphan-set growth OOM"), suppressed.toString());

            assertNull(cache.getOrNull("k"), "the prior must be retired even though neither the store nor the orphan record worked");
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());
        } finally {
            failRemove.set(false);
            cache.close();
        }
    }

    /**
     * Regression: with no prior mapping, a failed disk put whose cleanup could neither remove the
     * written store bytes nor record their key lost the store's own error: the bookkeeping failure
     * replaced it before it could be attached to the put's failure. The store error must now reach
     * the put's failure, carrying the bookkeeping failure as suppressed.
     */
    @Test
    void failedFreshDiskPutKeepsTheStoreErrorWhenRecordingTheOrphanedKeyAlsoFails() throws Exception {
        final Map<String, byte[]> disk = new ConcurrentHashMap<>();
        final AtomicBoolean failRemove = new AtomicBoolean();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newRemoveErrorStore(disk, failRemove))
                .storeSelector((k, v, s) -> 2)
                .build();

        try {
            final Field orphansField = AbstractOffHeapCache.class.getDeclaredField("orphanedStoreKeys");
            orphansField.setAccessible(true);
            orphansField.set(cache, new HashSet<String>() {
                @Override
                public boolean add(final String key) {
                    throw new OutOfMemoryError("simulated orphan-set growth OOM");
                }
            });

            final Method putToDisk = putToDiskMethod();
            failRemove.set(true);

            // A zero live time makes the entry creation throw after the store write succeeded.
            final InvocationTargetException failure = assertThrows(InvocationTargetException.class,
                    () -> putToDisk.invoke(cache, "fresh", Type.of(byte[].class), new byte[] { 7, 7, 7 }, 0L, 60_000L, true));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());

            final Throwable[] suppressed = failure.getCause().getSuppressed();
            assertEquals(1, suppressed.length, Arrays.toString(suppressed));
            assertEquals("simulated store Error", suppressed[0].getMessage(), "the store's own error must not be replaced");
            assertEquals(List.of("simulated orphan-set growth OOM"), Arrays.stream(suppressed[0].getSuppressed()).map(Throwable::getMessage).toList());
            assertEquals(0, cache.size());
        } finally {
            failRemove.set(false);
            cache.close();
        }
    }

    // Fixtures

    private static OffHeapStore<String> newRemoveErrorStore(final Map<String, byte[]> disk, final AtomicBoolean failRemove) {
        return new OffHeapStore<>() {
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
                if (failRemove.get()) {
                    throw new AssertionError("simulated store Error");
                }
                return disk.remove(key) != null;
            }
        };
    }
}
