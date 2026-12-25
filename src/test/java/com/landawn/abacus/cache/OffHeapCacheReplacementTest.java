/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newIdentityStore;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestStores.newRemoveFailingStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertDoesNotScheduleVacation;
import static com.landawn.abacus.cache.OffHeapTestSupport.installFailingReclamation;
import static com.landawn.abacus.cache.OffHeapTestSupport.markSpilled;
import static com.landawn.abacus.cache.OffHeapTestSupport.totalOccupiedSlots;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestCaches.InstallFailingOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestKeys.CollidingComparableKey;
import com.landawn.abacus.cache.OffHeapTestKeys.ThrowingHashKey;
import com.landawn.abacus.cache.OffHeapTestStores.StoreError;
import com.landawn.abacus.cache.OffHeapTestSupport.FailingReclamationBitSet;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/** Preserving values, slots and counters across failed replacements and map insertions. */
class OffHeapCacheReplacementTest {

    // Memory and disk replacement rollback

    /**
     * A replacement put whose value is larger than the ENTIRE off-heap region is doomed: no amount
     * of vacating can make it fit. Such a put must fail side-effect-free — in particular it must
     * NOT schedule the memory-pressure vacate, which runs asynchronously and destroys ~20% of the
     * pool (here: the key's own prior mapping, turning a failed replacement into data loss that
     * won the race against this test's get() only by timing). A failed put of a value that COULD
     * fit still legitimately schedules a vacate, and the prior mapping may then be evicted.
     *
     * <p>Checking only the entry and the eviction count would race the asynchronous pass, so the
     * test also inspects the vacate bookkeeping: a scheduled pass holds the single-flight gate
     * until it finishes, and stamps its finish time before releasing the gate.
     */
    @Test
    void oversizedMemoryReplacementPreservesExistingEntryWithoutVacating() throws Exception {
        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();

        try {
            final byte[] oldValue = new byte[] { 1, 2, 3, 4 };

            assertTrue(c.put("k", oldValue));
            assertDoesNotScheduleVacation(c, () -> assertFalse(c.put("k", new byte[2 * 1024 * 1024])));
            assertArrayEquals(oldValue, c.get("k").orElse(null));
            assertEquals(0, c.stats().evictionCount());
        } finally {
            c.close();
        }
    }

    /**
     * Regression: replacing puts and the promotion retired the prior entry before accounting for its
     * replacement, so an OutOfMemoryError growing a counter in install() (the only way it fails)
     * aborted the put with the prior already freed: the key read as a miss, and a promoted disk
     * entry's store bytes were gone. The replacement is now accounted for first.
     */
    @Test
    void installFailureDuringReplacementKeepsThePriorEntry() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(newInMemoryStore(backing), null,
                (key, value, size) -> size > 4 ? 2 : 0); // larger values go to disk
        try {
            // A memory put replacing a memory entry.
            assertTrue(cache.put("memory", new byte[] { 1 }));
            cache.armNextInstallFailure();
            assertThrows(OutOfMemoryError.class, () -> cache.put("memory", new byte[] { 2 }));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("memory"), "the prior entry must survive");

            // A disk put replacing a memory entry.
            assertTrue(cache.put("disk", new byte[] { 3 }));
            cache.armNextInstallFailure();
            assertThrows(OutOfMemoryError.class, () -> cache.put("disk", new byte[] { 4, 4, 4, 4, 4, 4 }));
            assertArrayEquals(new byte[] { 3 }, cache.getOrNull("disk"), "the prior entry must survive");
            assertFalse(backing.containsKey("disk"), "the failed put's store bytes must be removed");

            assertEquals(2, cache.size());
            assertEquals(2L, cache.stats().dataSize(), "the counters must not drift");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void failedDiskRetirementRollsBackAReplacementOrPromotion(final boolean promotion) throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final StoreError failure = new StoreError("cannot remove disk bytes");
        final byte[] original = { 1 };
        final byte[] replacement = { 2, 3 };
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newRemoveFailingStore(backing, failingRemoves, failure))
                .storeSelector((key, value, size) -> size == original.length ? 2 : 0)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        try {
            assertTrue(cache.put("key", original));
            if (promotion) {
                markSpilled(cache, "key");
            }

            failingRemoves.set(1);
            final Executable operation = promotion ? () -> cache.getOrNull("key") : () -> cache.put("key", replacement);
            assertSame(failure, assertThrows(StoreError.class, operation));
            assertArrayEquals(original, backing.get("key"));
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertEquals(original.length, cache.stats().dataSize());
            assertEquals(0L, cache.stats().occupiedMemory());

            if (promotion) {
                assertArrayEquals(original, cache.getOrNull("key"));
            } else {
                assertArrayEquals(original, cache.getOrNull("key"), "the failed replacement must keep the prior entry");
                assertTrue(cache.put("key", replacement));
                assertArrayEquals(replacement, cache.getOrNull("key"));
            }
            assertFalse(backing.containsKey("key"));
            assertEquals(1, cache.size());
            assertEquals(0L, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
        }
    }

    // Failure releasing the old slots

    @Test
    void replacementPreservesNewEntryWhenOldSlotReleaseThrows() throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2 }));
            // Clear the old entry's slot bit beforehand so releaseSlotLocked fails (AssertionError under -ea)
            // after free() has already marked old.freed = true and reversed its counters.
            final Field segmentsField = AbstractOffHeapCache.class.getDeclaredField("segments");
            segmentsField.setAccessible(true);
            final AbstractOffHeapCache.Segment[] segments = (AbstractOffHeapCache.Segment[]) segmentsField.get(cache);
            segments[0].slotBits.clear(0);
            segments[0].used = 0;

            assertThrows(AssertionError.class, () -> cache.put("k", new byte[] { 9, 9, 9 }));
            // Replacement entry must still be installed and readable!
            assertArrayEquals(new byte[] { 9, 9, 9 }, cache.getOrNull("k"));
            assertEquals(1, cache.size());
            assertEquals(2L, cache.stats().putCount());
        } finally {
            cache.close();
        }
    }

    /**
     * A disk put replacing a memory entry whose slot release fails completes the replacement and
     * rethrows the release failure afterwards, like the memory path
     * ({@link #replacementPreservesNewEntryWhenOldSlotReleaseThrows()}).
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void diskReplacementPreservesNewEntryWhenOldSlotReleaseThrows(final boolean diskOnly) throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> diskOnly && size > 64 ? 2 : 0)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2 })); // memory, segment 0 slot 0
            assertTrue(cache.put("other", new byte[64])); // Keeps the segment dedicated so the replacement spills.
            // Clear the old entry's slot bit so its release fails (AssertionError under -ea) after
            // free() has marked it freed and reversed its counters.
            final Field segmentsField = AbstractOffHeapCache.class.getDeclaredField("segments");
            segmentsField.setAccessible(true);
            final AbstractOffHeapCache.Segment[] segments = (AbstractOffHeapCache.Segment[]) segmentsField.get(cache);
            segments[0].slotBits.clear(0);
            segments[0].used--;

            final byte[] replacement = new byte[128];
            assertDoesNotScheduleVacation(cache, () -> assertThrows(AssertionError.class, () -> cache.put("k", replacement)));
            assertArrayEquals(replacement, cache.getOrNull("k"), "the replacement must be installed");
            assertArrayEquals(replacement, backing.get("k"));
            assertTrue(cache.containsKey("other"));
            assertEquals(2, cache.size());
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertEquals(3L, cache.stats().putCount());
        } finally {
            cache.close();
        }
    }

    // Map insertion and collision failures

    /** A failed slot reclamation must leave the original {@code hashCode} failure primary. */
    @Test
    void cleanupFailureAfterAFailedMappingIsSuppressedOnTheKeyFailure() throws Exception {
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
        try {
            final FailingReclamationBitSet classes = installFailingReclamation(cache);
            cache.beforeNextCopy.set(() -> classes.armed = true);
            final ThrowingHashKey key = new ThrowingHashKey();
            final IllegalStateException hashFailure = new IllegalStateException("forced hashCode failure");
            // The put's entries.compute is the first operation to hash the key.
            key.throwOnNextHashCalls(1, hashFailure);

            final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 1 }));
            assertSame(hashFailure, thrown, "the cleanup failure must not replace the key failure");
            assertEquals(1, thrown.getSuppressed().length);
            assertEquals("forced reclamation failure", thrown.getSuppressed()[0].getMessage());

            assertEquals(0, cache.size());
            assertEquals(0, totalOccupiedSlots(cache.stats()), "the slot must have been released before reclamation failed");
            cache.clear();
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    /**
     * An undeclared checked exception from a key's {@code hashCode} (as code written in Kotlin, or
     * using sneaky throws, can produce) aborts the put's {@code compute} before the new entry is
     * installed. The freshly allocated slots must still be released, exactly as they are for a
     * {@link RuntimeException} or {@link Error}.
     */
    @Test
    void putReleasesFreshSlotsWhenKeyHashCodeThrowsUndeclaredCheckedException() {
        final OffHeapCache<ThrowingHashKey, byte[]> cache = OffHeapCache.<ThrowingHashKey, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        try {
            final ThrowingHashKey key = new ThrowingHashKey();
            // The put's entries.compute is the first operation to hash the key.
            key.throwOnNextHashCalls(1, new IOException("forced hashCode failure"));

            assertThrows(IOException.class, () -> cache.put(key, new byte[] { 1 }));
            assertEquals(0, key.remainingFailures());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "an aborted put must release its freshly allocated slots");
            assertEquals(0, cache.size());
            assertEquals(0L, cache.stats().putCount());
        } finally {
            cache.close();
        }
    }

    /**
     * {@code ConcurrentHashMap.compute} can fail after the put's remapping function installed the
     * new entry: treeifying an overlong bin (which calls the colliding keys' {@code compareTo}), or
     * resizing the table, runs after the node is linked. The put must propagate the failure without
     * releasing the slots of the now-mapped entry; otherwise the next allocation reuses them and
     * the mapping reads another value's bytes.
     */
    @Test
    void putKeepsSlotsOfAnEntryTheMapLinkedBeforeFailing() {
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
        try {
            CollidingComparableKey linked = null;
            int mapped = 0;

            // All keys share one bin and fail every comparison. List-bin operations never compare,
            // so puts succeed until the bin (and table) is large enough to be treeified.
            for (int id = 0; id < 64 && linked == null; id++) {
                final CollidingComparableKey key = new CollidingComparableKey(id, 0);

                try {
                    assertTrue(cache.put(key, new byte[] { (byte) id, 1, 2 }));
                    mapped++;
                } catch (final IllegalStateException e) {
                    assertEquals("forced compareTo failure", e.getMessage());
                    linked = key;
                }
            }

            assertNotNull(linked, "an overlong colliding bin must eventually be treeified");
            final byte[] expected = { (byte) linked.id, 1, 2 };
            assertArrayEquals(expected, cache.getOrNull(linked), "the map linked the entry before treeification failed");
            assertEquals(mapped + 1, cache.stats().putCount(), "a put whose value was stored is counted even though it threw");

            // The map skipped its own count update for the linked entry; the cache's count must not.
            assertEquals(mapped + 1, cache.size(), "the linked entry must be counted");
            assertEquals(mapped + 1, cache.stats().size());

            // Integer 7 hashes to a different bin, so this put does not touch the colliding bin.
            assertTrue(cache.put(7, new byte[] { 9, 9, 9 }));
            assertArrayEquals(expected, cache.getOrNull(linked), "a later same-class put must not reuse the linked entry's slot");
            assertEquals(mapped + 2, totalOccupiedSlots(cache.stats()));
            assertEquals(mapped + 2, cache.size());

            // Clearing removes every linked entry; the map's own count would now be one below zero.
            cache.clear();
            assertEquals(0, cache.size());
            assertTrue(cache.put("after-clear", new byte[] { 5 }));
            assertEquals(1, cache.size());
            assertEquals(1, cache.stats().size());
            assertEquals(1, totalOccupiedSlots(cache.stats()));
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void putCountsAndDoesNotDoubleFreeAnEntryLinkedThenRetiredBeforeDiscardCheck() throws Exception {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final OffHeapStore<Object> identityStore = newIdentityStore(backing);
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public boolean put(final Object key, final byte[] value) {
                return identityStore.put(key, value);
            }

            @Override
            public byte[] get(final Object key) {
                return identityStore.get(key);
            }

            @Override
            public boolean remove(final Object key) {
                if (failingRemoves.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    throw new IllegalStateException("offline");
                }
                return identityStore.remove(key);
            }
        };

        final AtomicInteger tier = new AtomicInteger(2);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class), store, (key, value, size) -> tier.get());
        try {
            for (int i = 10; i < 40; i++) {
                assertTrue(cache.put(i, new byte[] { 0 }));
            }
            for (int i = 1; i < 8; i++) {
                assertTrue(cache.put(new CollidingComparableKey(i, 0), new byte[] { 1 }));
            }
            final CollidingComparableKey last = new CollidingComparableKey(8, 0);
            assertTrue(cache.put(last, new byte[] { 1 }));

            final Field warningsField = AbstractOffHeapCache.class.getDeclaredField("cleanupWarnings");
            final Field batchesField = AbstractOffHeapCache.class.getDeclaredField("pendingWarningBatches");
            warningsField.setAccessible(true);
            batchesField.setAccessible(true);
            final AtomicBoolean removedDuringCleanup = new AtomicBoolean();
            ((ThreadLocal<Map<String, Object>>) warningsField.get(cache)).set(new LinkedHashMap<>() {
                @Override
                public Object computeIfAbsent(final String message, final Function<? super String, ?> factory) {
                    if (removedDuringCleanup.compareAndSet(false, true)) {
                        cache.remove(last);
                    }
                    return super.computeIfAbsent(message, factory);
                }
            });
            ((AtomicInteger) batchesField.get(cache)).incrementAndGet();

            final long putsBefore = cache.stats().putCount();
            tier.set(1);
            failingRemoves.set(1);

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(last, new byte[] { 2 }));
            assertEquals("forced compareTo failure", failure.getMessage());
            assertTrue(removedDuringCleanup.get());
            assertFalse(cache.containsKey(last));
            assertEquals(putsBefore + 1, cache.stats().putCount(), "a linked entry retired before discardIfUnlinked was still stored");
            assertEquals(0, totalOccupiedSlots(cache.stats()), "the retired entry must not be double-freed or leave occupied slots");
        } finally {
            cache.close();
        }
    }

    /**
     * The opposite failure: the map can run the put's remapping function and then fail to link the
     * new node (inserting into a tree bin calls the key's {@code compareTo}; allocating the node can
     * run out of memory). That entry is not mapped, so both its slots and the size counters its
     * installation added must be released.
     */
    @Test
    void putReleasesSlotsAndCountersOfAnEntryTheMapFailedToLink() {
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class));
        try {
            // Comparable colliding keys are treeified once the bin and the table are large enough.
            final int mapped = 16;
            putCollidingEntries(cache, mapped);

            final CollidingComparableKey key = new CollidingComparableKey(mapped, Integer.MAX_VALUE);
            // A tree-bin lookup makes the same comparisons as the put's search before its remapping
            // function, so failing the next comparison fails the tree insertion that follows it.
            assertFalse(cache.containsKey(key));
            final int lookupComparisons = key.comparisons();
            assertTrue(lookupComparisons > 0, "the colliding keys must have been treeified");
            key.allowComparisons(lookupComparisons);

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            assertEquals("forced compareTo failure", failure.getMessage());
            key.allowComparisons(Integer.MAX_VALUE);

            assertFalse(cache.containsKey(key));
            final OffHeapCacheStats stats = cache.stats();
            assertEquals(mapped, totalOccupiedSlots(stats), "the unlinked entry's slot must be released");
            assertEquals(mapped * (long) AbstractOffHeapCache.MIN_BLOCK_SIZE, stats.occupiedMemory());
            assertEquals(mapped * 3L, stats.dataSize());
            assertEquals(mapped, stats.size());
            assertEquals(mapped, cache.size());
        } finally {
            cache.close();
        }
    }

    /**
     * Disk-path twin of {@link #putKeepsSlotsOfAnEntryTheMapLinkedBeforeFailing}: the entry is
     * linked before treeification fails, so its store bytes must stay and the put must be counted
     * (putCount, putCountToDisk) although it throws.
     */
    @Test
    void diskPutCountsAndKeepsAnEntryTheMapLinkedBeforeFailing() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
        try {
            CollidingComparableKey linked = null;
            int mapped = 0;

            for (int id = 0; id < 64 && linked == null; id++) {
                final CollidingComparableKey key = new CollidingComparableKey(id, 0);

                try {
                    assertTrue(cache.put(key, new byte[] { (byte) id, 1, 2 }));
                    mapped++;
                } catch (final IllegalStateException e) {
                    assertEquals("forced compareTo failure", e.getMessage());
                    linked = key;
                }
            }

            assertNotNull(linked, "an overlong colliding bin must eventually be treeified");
            assertArrayEquals(new byte[] { (byte) linked.id, 1, 2 }, cache.getOrNull(linked));
            assertTrue(backing.containsKey(linked), "a linked entry's store bytes must not be removed");
            assertEquals(mapped + 1, backing.size());

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(mapped + 1, stats.size());
            assertEquals(mapped + 1, stats.sizeOnDisk());
            assertEquals(mapped + 1, stats.putCount());
            assertEquals(mapped + 1, stats.putCountToDisk());
        } finally {
            cache.close();
        }
    }

    /**
     * The disk-path twin: the store write succeeded inside the compute, then the map failed to
     * link the entry. Its disk counters and its store bytes must both be released; otherwise the
     * bytes are unreachable through the cache (clear() and close() iterate mappings only).
     */
    @Test
    void diskPutReleasesStoreBytesAndCountersOfAnEntryTheMapFailedToLink() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
        try {
            final int mapped = 16;
            putCollidingEntries(cache, mapped);

            final CollidingComparableKey key = new CollidingComparableKey(mapped, Integer.MAX_VALUE);
            assertFalse(cache.containsKey(key));
            final int lookupComparisons = key.comparisons();
            assertTrue(lookupComparisons > 0, "the colliding keys must have been treeified");
            // Fail only the tree insertion's first comparison, so the cleanup's own lookup succeeds.
            key.failOnlyComparison(lookupComparisons + 1);

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            assertEquals("forced compareTo failure", failure.getMessage());
            assertEquals(0, failure.getSuppressed().length);

            assertFalse(cache.containsKey(key));
            assertFalse(backing.containsKey(key), "the unlinked entry's store bytes must be removed");
            assertEquals(mapped, backing.size());
            final OffHeapCacheStats stats = cache.stats();
            assertEquals(mapped, stats.sizeOnDisk());
            assertEquals(mapped * 3L, stats.dataSizeOnDisk());
            assertEquals(mapped * 3L, stats.dataSize());
            assertEquals(mapped, stats.size());
            assertEquals(mapped, cache.size());

            key.allowComparisons(Integer.MAX_VALUE);
            assertTrue(cache.put(key, new byte[] { 7 }));
            assertArrayEquals(new byte[] { 7 }, cache.getOrNull(key));
            cache.clear();
            assertTrue(backing.isEmpty());
            assertEquals(0, cache.size());
            assertEquals(0, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
        }
    }

    /**
     * If the cleanup's own per-key lookup fails as well, the original failure is propagated with the
     * cleanup failure suppressed. The disk counters are still released (that needs no key access);
     * the orphaned bytes stay in the store, unreachable through the cache, until clear() retries them.
     */
    @Test
    void diskPutKeepsTheOriginalFailureWhenTheStoreCleanupCannotRun() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
        try {
            final int mapped = 16;
            putCollidingEntries(cache, mapped);

            final CollidingComparableKey key = new CollidingComparableKey(mapped, Integer.MAX_VALUE);
            assertFalse(cache.containsKey(key));
            key.allowComparisons(key.comparisons()); // every comparison after the put's lookup fails

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            assertEquals("forced compareTo failure", failure.getMessage());
            assertEquals(1, failure.getSuppressed().length);
            assertEquals("forced compareTo failure", failure.getSuppressed()[0].getMessage());
            key.allowComparisons(Integer.MAX_VALUE);

            assertFalse(cache.containsKey(key));
            assertTrue(backing.containsKey(key), "the cleanup could not run under the key's lookup");
            final OffHeapCacheStats stats = cache.stats();
            assertEquals(mapped, stats.sizeOnDisk());
            assertEquals(mapped * 3L, stats.dataSizeOnDisk());
            assertEquals(mapped, cache.size());

            // The key was recorded; clear() retries the guarded removal, which now succeeds.
            cache.clear();
            assertTrue(backing.isEmpty(), "clear() must also remove the orphaned bytes");
        } finally {
            cache.close();
        }
    }

    /**
     * A key method written in Kotlin (or using sneaky throws) can throw a checked exception
     * undeclared. If it does so during the cleanup's own lookup, the put must still propagate its
     * original failure with the checked one suppressed, and the key must still be recorded.
     */
    @Test
    void diskPutKeepsTheOriginalFailureWhenTheCleanupThrowsAnUndeclaredCheckedException() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), newIdentityStore(backing));
        try {
            putCollidingEntries(cache, 16);

            final CollidingComparableKey key = new CollidingComparableKey(16, Integer.MAX_VALUE);
            assertFalse(cache.containsKey(key));
            final int lookupComparisons = key.comparisons();
            key.allowComparisons(lookupComparisons); // the tree insertion fails with an unchecked exception...
            key.throwCheckedFrom(lookupComparisons + 2); // ...and the cleanup's lookup with a checked one

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            assertEquals("forced compareTo failure", failure.getMessage());
            assertEquals(1, failure.getSuppressed().length);
            assertTrue(failure.getSuppressed()[0] instanceof IOException, String.valueOf(failure.getSuppressed()[0]));
            assertTrue(backing.containsKey(key));

            key.allowComparisons(Integer.MAX_VALUE);
            cache.clear();
            assertTrue(backing.isEmpty(), "the key must have been recorded for clear() to retry");
        } finally {
            cache.close();
        }
    }

    /**
     * A store whose remove throws during the cleanup: the failure is suppressed on the put's own
     * failure and the key is recorded, so the next clear() retries the removal instead of the bytes
     * leaking for good.
     */
    @Test
    void failedStoreCleanupAfterUnlinkedPutIsRetriedByClear() {
        final Map<Object, byte[]> backing = new IdentityHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger();
        final OffHeapStore<Object> identityStore = newIdentityStore(backing);
        final OffHeapStore<Object> store = new OffHeapStore<>() {
            @Override
            public boolean put(final Object key, final byte[] value) {
                return identityStore.put(key, value);
            }

            @Override
            public byte[] get(final Object key) {
                return identityStore.get(key);
            }

            @Override
            public boolean remove(final Object key) {
                if (failingRemoves.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    throw new IllegalStateException("store remove failed");
                }

                return identityStore.remove(key);
            }
        };
        final HeapOffHeapCache cache = new HeapOffHeapCache(LoggerFactory.getLogger(HeapOffHeapCache.class), store);
        try {
            putCollidingEntries(cache, 16);

            final CollidingComparableKey key = new CollidingComparableKey(16, Integer.MAX_VALUE);
            assertFalse(cache.containsKey(key));
            key.failOnlyComparison(key.comparisons() + 1); // only the tree insertion fails; the cleanup's lookup succeeds
            failingRemoves.set(1);

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 4, 5, 6 }));
            assertEquals("forced compareTo failure", failure.getMessage());
            assertEquals(1, failure.getSuppressed().length);
            assertEquals("store remove failed", failure.getSuppressed()[0].getMessage());
            assertTrue(backing.containsKey(key));

            cache.clear();
            assertTrue(backing.isEmpty(), "clear() must retry the failed removal");
        } finally {
            cache.close();
        }
    }

    // Fixtures

    /** Maps {@code count} colliding keys (ids from 0), enough for their shared bin to be a tree. */
    private static void putCollidingEntries(final AbstractOffHeapCache<Object, byte[]> cache, final int count) {
        for (int id = 0; id < count; id++) {
            assertTrue(cache.put(new CollidingComparableKey(id, Integer.MAX_VALUE), new byte[] { 1, 2, 3 }));
        }
    }
}
