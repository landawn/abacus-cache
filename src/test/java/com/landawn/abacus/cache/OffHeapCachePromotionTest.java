/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestCaches.InstallFailingOffHeapCache;
import static com.landawn.abacus.cache.OffHeapTestCaches.PromotionCopyOffHeapCache;
import static com.landawn.abacus.cache.OffHeapTestKeys.HashedKey;
import static com.landawn.abacus.cache.OffHeapTestKeys.ThrowingHashKey;
import static com.landawn.abacus.cache.OffHeapTestStores.newIdentityStore;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.FailingReclamationBitSet;
import static com.landawn.abacus.cache.OffHeapTestSupport.bufferOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.installFailingReclamation;
import static com.landawn.abacus.cache.OffHeapTestSupport.markSpilled;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.totalOccupiedSlots;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.type.ByteBufferType;

/** Eligibility, transfer and rollback when a disk read promotes a mapping to native memory. */
class OffHeapCachePromotionTest {

    // Eligibility

    /**
     * Regression: promotion used to ignore the storeSelector, so a value routed disk-only (2) was
     * pulled into memory by the first read the promotion predicate accepted. The put-time routing
     * decision must now be honored (the predicate is not even consulted), while a value that
     * reached disk through default routing (0, memory full) is still promoted. Uses only the
     * public API, so it exercises the real routing path rather than the markSpilled test helper.
     */
    @Test
    void promotionHonorsDiskOnlyRoutingButStillPromotesDefaultRoutedSpills() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final Map<String, java.util.concurrent.atomic.AtomicInteger> testerCalls = new ConcurrentHashMap<>();
        final Map<Integer, String> keyBySize = new ConcurrentHashMap<>();

        // 1 MB = one segment: the memory-only filler dedicates it to the 64-byte class, so the
        // default-routed 1000-byte value (1024-byte class) finds no segment and spills to disk.
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> {
                    keyBySize.put(size, key);
                    return "filler".equals(key) ? 1 : "pinned".equals(key) ? 2 : 0;
                })
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                    testerCalls.computeIfAbsent(keyBySize.get(size), k -> new java.util.concurrent.atomic.AtomicInteger()).incrementAndGet();
                    return true;
                })
                .build();

        try {
            final byte[] pinned = new byte[2000];
            pinned[0] = 2;
            final byte[] spilled = new byte[1000];
            spilled[0] = 1;

            assertTrue(cache.put("filler", new byte[64]));
            assertTrue(cache.put("pinned", pinned));
            assertTrue(cache.put("spill", spilled));
            assertEquals(2L, cache.stats().sizeOnDisk(), "both values must start on disk");

            // Free the memory so promotion can succeed: the emptied segment is reclaimed on demand.
            cache.remove("filler");

            for (int i = 0; i < 3; i++) {
                assertArrayEquals(pinned, cache.getOrNull("pinned"));
            }

            assertTrue(backing.containsKey("pinned"), "a disk-only value must stay on disk");
            assertEquals(2L, cache.stats().sizeOnDisk(), "no read may promote the disk-only value");
            assertNull(testerCalls.get("pinned"), "the promotion predicate must not be consulted for a disk-only value");

            assertArrayEquals(spilled, cache.getOrNull("spill"));
            assertEquals(1L, cache.stats().sizeOnDisk(), "the default-routed spill must be promoted");
            assertFalse(backing.containsKey("spill"), "promotion retires the spill's disk bytes");
            assertEquals(1, testerCalls.get("spill").get());
            assertArrayEquals(spilled, cache.getOrNull("spill"), "the promoted value reads back from memory");
            assertArrayEquals(pinned, cache.getOrNull("pinned"));
            assertEquals(1L, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
        }
    }

    /** A disk entry too large to ever fit in off-heap memory skips the promotion predicate entirely. */
    @Test
    void oversizedDiskEntryNeverConsultsPromotionPredicate() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicInteger predicateCalls = new AtomicInteger();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                    predicateCalls.incrementAndGet();
                    return true;
                })
                .build();
        try {
            final byte[] oversized = new byte[AbstractOffHeapCache.SEGMENT_SIZE + 128];
            oversized[0] = 42;
            assertTrue(cache.put("huge", oversized));
            assertArrayEquals(oversized, cache.getOrNull("huge"));
            assertEquals(0, predicateCalls.get(), "doomed promotion of an oversized entry must not invoke the promotion predicate");
        } finally {
            cache.close();
        }
    }

    // Copying and lifetime

    /** Promotion of a small disk-stored value back into a single memory slot. */
    @Test
    void diskToMemoryPromotionSingleSlot() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final byte[] data = new byte[256];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i + 1);
        }
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> 2) // disk only on put
                .testerForLoadingItemFromDiskToMemory((activityPrint, size, elapsed) -> true)
                .build();
        try {
            assertTrue(cache.put("k", data));
            markSpilled(cache, "k"); // promotable like a default-routed spill
            assertEquals(1L, cache.stats().sizeOnDisk());

            // First get reads from disk and promotes the value into a memory slot.
            assertArrayEquals(data, cache.getOrNull("k"));
            // After promotion the on-disk copy is retired.
            assertEquals(0L, cache.stats().sizeOnDisk());
            // Value is still readable from memory.
            assertArrayEquals(data, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /** Promotion of a large disk-stored value back into multiple memory slots. */
    @Test
    void diskToMemoryPromotionMultiSlot() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final byte[] data = new byte[20_000];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i * 17 + 3);
        }
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(16)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> 2) // disk only on put
                .testerForLoadingItemFromDiskToMemory((activityPrint, size, elapsed) -> true)
                .build();
        try {
            assertTrue(cache.put("big", data));
            markSpilled(cache, "big"); // promotable like a default-routed spill
            assertEquals(1L, cache.stats().sizeOnDisk());

            // First get reads from disk and promotes the value into multiple memory slots.
            assertArrayEquals(data, cache.getOrNull("big"));
            assertEquals(0L, cache.stats().sizeOnDisk());
            assertArrayEquals(data, cache.getOrNull("big"));
        } finally {
            cache.close();
        }
    }

    /** Promotion must carry forward the original entry's remaining TTL, not reset or collapse it. */
    @Test
    void diskToMemoryPromotionPreservesRemainingLiveTime() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final long configuredLiveTime = 5_000L;

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }, configuredLiveTime, 10_000L));
            markSpilled(cache, "k"); // promotable like a default-routed spill
            final ActivityPrint original = entriesOf(cache).get("k").activityPrint;
            setActivityTime(original, "createdTime", System.currentTimeMillis() - 75L);
            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"));
            assertEquals(0L, cache.stats().sizeOnDisk(), "the entry should have been promoted");

            final AbstractOffHeapCache.Entry<byte[]> promoted = entriesOf(cache).get("k");
            assertEquals(original.getExpirationTime(), promoted.activityPrint.getExpirationTime(), "promotion must preserve the original TTL deadline");
            assertEquals(original.getLastAccessTime(), promoted.activityPrint.getLastAccessTime(), "promotion must preserve the latest idle deadline");
            assertEquals(original.getAccessCount(), promoted.activityPrint.getAccessCount(), "promotion must preserve prior accesses");
        } finally {
            cache.close();
        }
    }

    @Test
    void promotionDoesNotReviveEntryWhoseIdleTimeExpiresDuringCopy() throws Exception {
        assertPromotionDoesNotReviveEntry("lastAccessTime");
    }

    @Test
    void promotionDoesNotReviveEntryWhoseTtlExpiresDuringCopy() throws Exception {
        assertPromotionDoesNotReviveEntry("createdTime");
    }

    /**
     * Raw byte[] and ByteBuffer disk reads share one private array between the returned value
     * and the promotion copy; the promotion completes before the value is returned, so mutating
     * the returned value must never reach the promoted memory copy or the store.
     */
    @Test
    void mutatingAPromotedRawValueCannotCorruptTheMemoryCopy() {
        final byte[] data = { 9, 8, 7, 6, 5, 4 };

        final Map<String, byte[]> arrayBacking = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> arrayCache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(arrayBacking))
                .deserializer((bytes, type) -> {
                    throw new AssertionError("raw arrays bypass the custom deserializer");
                })
                .storeSelector((key, value, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        try {
            assertTrue(arrayCache.put("key", data.clone()));
            markSpilled(arrayCache, "key"); // promotable like a default-routed spill
            final byte[] retainedByStore = arrayBacking.get("key");

            final byte[] first = arrayCache.getOrNull("key"); // disk read + promotion
            assertArrayEquals(data, first);
            assertEquals(0L, arrayCache.stats().sizeOnDisk(), "the entry should have been promoted");
            assertFalse(first == retainedByStore, "the store's retained array must never be returned");

            Arrays.fill(first, (byte) 0);
            assertArrayEquals(data, retainedByStore, "the store's retained array must be untouched");
            assertArrayEquals(data, arrayCache.getOrNull("key"), "the promoted memory copy must keep the original bytes");
        } finally {
            arrayCache.close();
        }

        final Map<String, byte[]> bufferBacking = new ConcurrentHashMap<>();
        final OffHeapCache<String, ByteBuffer> bufferCache = OffHeapCache.<String, ByteBuffer> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(bufferBacking))
                .deserializer((bytes, type) -> {
                    throw new AssertionError("raw buffers bypass the custom deserializer");
                })
                .storeSelector((key, value, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        try {
            assertTrue(bufferCache.put("key", bufferOf(data)));
            markSpilled(bufferCache, "key"); // promotable like a default-routed spill

            final ByteBuffer first = bufferCache.getOrNull("key"); // disk read + promotion
            assertArrayEquals(data, ByteBufferType.byteArrayOf(first));
            assertEquals(0L, bufferCache.stats().sizeOnDisk(), "the entry should have been promoted");

            Arrays.fill(first.array(), (byte) 0);
            assertArrayEquals(data, ByteBufferType.byteArrayOf(bufferCache.getOrNull("key")), "the promoted memory copy must keep the original bytes");
        } finally {
            bufferCache.close();
        }
    }

    /** A custom in-place decoder must not alter bytes that a successful disk read promotes. */
    @Test
    void mutatingDeserializerCannotCorruptPromotedBytes() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();

        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .serializer((value, output) -> {
                    final byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
                    output.write(encoded, 0, encoded.length);
                })
                .deserializer((bytes, type) -> {
                    final String decoded = new String(bytes, StandardCharsets.UTF_8);
                    Arrays.fill(bytes, (byte) 0); // a legitimate in-place decode/scrub strategy
                    return decoded;
                })
                .build();
        try {
            assertTrue(cache.put("key", "value"));
            assertEquals("value", cache.getOrNull("key"));
            assertEquals(1L, cache.stats().sizeOnDisk(), "disk-only values remain in the store after decoding");
            assertArrayEquals("value".getBytes(StandardCharsets.UTF_8), backing.get("key"));
            markSpilled(cache, "key"); // promotable like a default-routed spill
            assertEquals("value", cache.getOrNull("key")); // disk read + promotion
            assertEquals(0L, cache.stats().sizeOnDisk());
            assertEquals("value", cache.getOrNull("key"), "the promoted memory copy must retain the original encoded bytes");
        } finally {
            cache.close();
        }
    }

    // Failure and rollback

    @ParameterizedTest
    @ValueSource(strings = { "full", "oversized", "expired" })
    void rejectedPromotionStillReturnsTheValueReadFromDisk(final String reason) {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .defaultLiveTime(60_000)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((key, value, size) -> key.equals("disk") ? 2 : 1)
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                    if ("expired".equals(reason)) {
                        try {
                            setActivityTime(activity, "createdTime", 0);
                        } catch (final Exception failure) {
                            throw new AssertionError(failure);
                        }
                    }
                    return true;
                })
                .build();
        try {
            if ("full".equals(reason)) {
                assertTrue(cache.put("memory", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            }
            final byte[] value = new byte["oversized".equals(reason) ? AbstractOffHeapCache.SEGMENT_SIZE + 1 : 16];
            value[0] = 42;
            assertTrue(cache.put("disk", value));
            markSpilled(cache, "disk"); // promotable like a default-routed spill
            assertArrayEquals(value, cache.getOrNull("disk"));
            assertEquals(1, cache.stats().sizeOnDisk());
            if ("expired".equals(reason)) {
                assertFalse(cache.containsKey("disk"));
                assertNull(cache.getOrNull("disk"));
                assertFalse(backing.containsKey("disk"));
            } else {
                assertArrayEquals(value, backing.get("disk"));
            }
        } finally {
            cache.close();
        }
    }

    @Test
    void promotionCopyFailureLeavesDiskEntryAndReleasesSlots() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(backing);
        try {
            assertTrue(cache.put("key", new byte[] { 7 }));
            markSpilled(cache, "key"); // promotable like a default-routed spill
            cache.duringCopy = () -> {
                throw new IllegalStateException("forced promotion copy failure");
            };

            assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertArrayEquals(new byte[] { 7 }, backing.get("key"));

            cache.duringCopy = () -> {
            };
            assertArrayEquals(new byte[] { 7 }, cache.getOrNull("key"));
            assertEquals(0L, cache.stats().sizeOnDisk());
            assertEquals(1, totalOccupiedSlots(cache.stats()));
        } finally {
            cache.close();
        }
    }

    /**
     * The same failure during a disk-to-memory promotion: the promotion's {@code compute} re-hashes
     * the key after its bytes have been copied into freshly allocated slots. An undeclared checked
     * exception must propagate without stranding those slots, and the disk entry must stay in place.
     */
    @Test
    void promotionReleasesFreshSlotsWhenKeyHashCodeThrowsUndeclaredCheckedException() {
        final Map<ThrowingHashKey, byte[]> backing = new IdentityHashMap<>();
        final ThrowingHashKey key = new ThrowingHashKey();
        final OffHeapStore<ThrowingHashKey> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final ThrowingHashKey key) {
                final byte[] value = backing.get(key);

                if (value != null) {
                    // Armed here, after the read: the next hashCode call comes from the promotion's
                    // entries.compute, the first operation to hash the key after this point.
                    key.throwOnNextHashCalls(1, new IOException("forced hashCode failure"));
                }

                return value;
            }

            @Override
            public boolean put(final ThrowingHashKey key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final ThrowingHashKey key) {
                return backing.remove(key) != null;
            }
        };
        final OffHeapCache<ThrowingHashKey, byte[]> cache = OffHeapCache.<ThrowingHashKey, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .offHeapStore(store)
                .storeSelector((k, v, size) -> 2) // disk only on put
                .testerForLoadingItemFromDiskToMemory((activityPrint, size, elapsed) -> true)
                .build();
        try {
            assertTrue(cache.put(key, new byte[] { 1, 2, 3 }));
            markSpilled(cache, key); // promotable like a default-routed spill
            assertEquals(1L, cache.stats().sizeOnDisk());

            assertThrows(IOException.class, () -> cache.getOrNull(key));
            assertEquals(0, key.remainingFailures(), "the promotion's compute must have hit the armed failure");
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "an aborted promotion must release its freshly allocated slots");
            assertEquals(1L, cache.stats().sizeOnDisk(), "the disk entry must survive the aborted promotion");
        } finally {
            cache.close();
        }
    }

    /** Reclamation may fail after releasing slots; its exception must not trigger another release. */
    @SuppressWarnings("unchecked")
    @Test
    void rejectedPromotionReclamationFailureDoesNotReleaseSlotsTwice() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(backing);
        try {
            assertTrue(cache.put("key", new byte[] { 7 }));
            markSpilled(cache, "key"); // promotable like a default-routed spill
            final FailingReclamationBitSet classes = installFailingReclamation(cache);
            cache.duringCopy = () -> {
                cache.remove("key"); // Make this promotion stale after it reserved its memory slot.
                classes.armed = true;
            };

            final OutOfMemoryError failure = assertThrows(OutOfMemoryError.class, () -> cache.getOrNull("key"));
            assertEquals("forced reclamation failure", failure.getMessage());
            assertEquals(0, cache.size());
            assertEquals(0, totalOccupiedSlots(cache.stats()), "each unpublished slot must be released exactly once");
            cache.clear();
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    /** An installation failure during promotion must leave the original disk mapping readable. */
    @Test
    void installFailureDuringPromotionKeepsTheDiskEntry() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final InstallFailingOffHeapCache<String, byte[]> cache = new InstallFailingOffHeapCache<>(newInMemoryStore(backing), (activity, size, elapsed) -> true,
                (key, value, size) -> 2);
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
            markSpilled(cache, "k"); // promotable like a default-routed spill

            cache.armNextInstallFailure();
            assertThrows(OutOfMemoryError.class, () -> cache.getOrNull("k"));
            assertTrue(backing.containsKey("k"), "the disk entry's store bytes must survive the failed promotion");
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertTrue(cache.stats().occupiedSlots().values().stream().allMatch(segment -> segment.values().stream().allMatch(used -> used == 0)),
                    "the failed promotion must release its slots");

            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"));
            assertEquals(1, cache.size());
            assertEquals(3L, cache.stats().dataSize());
        } finally {
            cache.close();
        }
    }

    // Concurrent reads, replacement and clear

    @Test
    void concurrentReadsOfHotDiskEntryRunSingleFlightPromotion() throws Exception {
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

        final CountDownLatch copyEntered = new CountDownLatch(1);
        final CountDownLatch releaseCopy = new CountDownLatch(1);
        final AtomicInteger promotionCopies = new AtomicInteger();

        final AbstractOffHeapCache<String, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, (ap, size, readMs) -> true, (k, v, s) -> 2,
                com.landawn.abacus.logging.LoggerFactory.getLogger(AbstractOffHeapCacheTest.class)) {
            private final byte[] mem = new byte[SEGMENT_SIZE];

            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
                promotionCopies.incrementAndGet();
                copyEntered.countDown();
                try {
                    assertTrue(releaseCopy.await(5, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                System.arraycopy(srcBytes, srcOffset, mem, (int) startPtr, len);
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
                System.arraycopy(mem, (int) startPtr, bytes, destOffset, len);
            }
        };

        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            assertTrue(cache.put("hot", new byte[] { 1, 2, 3, 4 }));
            markSpilled(cache, "hot"); // promotable like a default-routed spill

            final Future<byte[]> first = pool.submit(() -> cache.getOrNull("hot"));
            assertTrue(copyEntered.await(5, TimeUnit.SECONDS));

            // Second concurrent read while promotion copy is in flight must NOT start a second promotion copy.
            final byte[] second = cache.getOrNull("hot");
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, second);
            assertEquals(1, promotionCopies.get(), "concurrent read must skip duplicate promotion while one is in flight");

            releaseCopy.countDown();
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, first.get(5, TimeUnit.SECONDS));
            assertEquals(0L, cache.stats().sizeOnDisk(), "promoted entry should now reside in memory");
            assertEquals(1, promotionCopies.get());
        } finally {
            releaseCopy.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Regression: a reader paused in the promotion predicate while another reader completed the
     * promotion could still win the (by then released) single-flight flag, then allocate and copy
     * the payload a second time before discovering the mapping had changed. It must now see the
     * disk entry as freed and skip the copy.
     */
    @Test
    void delayedReaderDoesNotCopyAnAlreadyPromotedDiskEntryAgain() throws Exception {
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

        final AtomicInteger testerCalls = new AtomicInteger();
        final CountDownLatch firstReaderInPredicate = new CountDownLatch(1);
        final CountDownLatch releaseFirstReader = new CountDownLatch(1);
        final AtomicInteger promotionCopies = new AtomicInteger();

        final AbstractOffHeapCache<String, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, (ap, size, readMs) -> {
                    if (testerCalls.incrementAndGet() == 1) {
                        // The first reader pauses here, after reading the disk bytes.
                        firstReaderInPredicate.countDown();
                        try {
                            assertTrue(releaseFirstReader.await(5, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    return true;
                }, (k, v, s) -> 2, com.landawn.abacus.logging.LoggerFactory.getLogger(AbstractOffHeapCacheTest.class)) {
            private final byte[] mem = new byte[SEGMENT_SIZE];

            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len) {
                promotionCopies.incrementAndGet();
                System.arraycopy(srcBytes, srcOffset, mem, (int) startPtr, len);
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
                System.arraycopy(mem, (int) startPtr, bytes, destOffset, len);
            }
        };

        final ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            assertTrue(cache.put("hot", new byte[] { 1, 2, 3, 4 }));
            markSpilled(cache, "hot"); // promotable like a default-routed spill
            assertEquals(0, promotionCopies.get(), "a disk put copies nothing into native memory");

            final Future<byte[]> delayed = pool.submit(() -> cache.getOrNull("hot"));
            assertTrue(firstReaderInPredicate.await(5, TimeUnit.SECONDS));

            // A second reader promotes the entry completely while the first one is paused.
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, cache.getOrNull("hot"));
            assertEquals(1, promotionCopies.get());
            assertEquals(0L, cache.stats().sizeOnDisk());

            releaseFirstReader.countDown();
            assertArrayEquals(new byte[] { 1, 2, 3, 4 }, delayed.get(5, TimeUnit.SECONDS));
            assertEquals(1, promotionCopies.get(), "the delayed reader must not copy an already-promoted entry again");
            assertEquals(Map.of(64, Map.of(0, 1)), cache.stats().occupiedSlots(), "exactly one promoted slot may be occupied");
        } finally {
            releaseFirstReader.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /** A stale promotion attempt must likewise leave a concurrent replacement continuously installed. */
    @Test
    void stalePromotionDoesNotReinsertConcurrentReplacement() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean blockFirstPromotion = new AtomicBoolean(true);
        final CountDownLatch firstPromotionEntered = new CountDownLatch(1);
        final CountDownLatch releaseFirstPromotion = new CountDownLatch(1);
        final ExecutorService executor = Executors.newSingleThreadExecutor();

        try {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(newInMemoryStore(backing))
                    .storeSelector((k, v, size) -> 2)
                    .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> {
                        if (blockFirstPromotion.compareAndSet(true, false)) {
                            firstPromotionEntered.countDown();
                            try {
                                assertTrue(releaseFirstPromotion.await(10, TimeUnit.SECONDS));
                            } catch (final InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                            return true;
                        }

                        return false;
                    })
                    .build();

            try {
                final byte[] oldValue = { 1 };
                final byte[] replacement = { 2, 2 };
                assertTrue(cache.put("k", oldValue));
                markSpilled(cache, "k"); // promotable like a default-routed spill

                final Future<byte[]> staleRead = executor.submit(() -> cache.getOrNull("k"));
                assertTrue(firstPromotionEntered.await(5, TimeUnit.SECONDS));
                assertTrue(cache.put("k", replacement));
                releaseFirstPromotion.countDown();

                assertArrayEquals(oldValue, staleRead.get(5, TimeUnit.SECONDS));
                assertEquals(2L, cache.stats().putCount(), "stale promotion must not count a remove/reinsert of the replacement as another put");
                assertArrayEquals(replacement, cache.getOrNull("k"));
            } finally {
                cache.close();
            }
        } finally {
            releaseFirstPromotion.countDown();
            executor.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void clearFollowsAnInFlightPromotionButPreservesANewerPut(final boolean replaceAfterPromotion) throws Exception {
        final HashedKey key = new HashedKey(1);
        final Map<Object, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<Object, byte[]> cache = OffHeapCache.<Object, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(newIdentityStore(backing))
                .testerForLoadingItemFromDiskToMemory((activity, size, elapsed) -> true)
                .build();
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            assertTrue(cache.put("filler", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            assertTrue(cache.put(key, new byte[] { 1 }));
            assertEquals(1L, cache.stats().sizeOnDisk());
            cache.remove("filler");

            // Stop clear after it has observed the disk entry but before it takes the bin lock.
            key.parkNextHashByAThreadOtherThan(Thread.currentThread());
            final Future<?> clearing = executor.submit(cache::clear);
            assertTrue(key.parked.await(5, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull(key));
            assertEquals(0L, cache.stats().sizeOnDisk());
            if (replaceAfterPromotion) {
                assertTrue(cache.put(key, new byte[] { 2 }));
            }
            key.release.countDown();
            clearing.get(5, TimeUnit.SECONDS);

            assertTrue(backing.isEmpty());
            if (replaceAfterPromotion) {
                assertArrayEquals(new byte[] { 2 }, cache.getOrNull(key));
            } else {
                assertEquals(0, cache.size());
                assertTrue(cache.stats().occupiedSlots().isEmpty());
            }
        } finally {
            key.release.countDown();
            executor.shutdownNow();
            cache.close();
        }
    }

    // Fixtures

    private static void assertPromotionDoesNotReviveEntry(final String expiryField) throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final PromotionCopyOffHeapCache cache = new PromotionCopyOffHeapCache(backing);
        try {
            assertTrue(cache.put("key", new byte[] { 1, 2, 3 }));
            markSpilled(cache, "key"); // promotable like a default-routed spill
            final ActivityPrint original = entriesOf(cache).get("key").activityPrint;
            // Advance the entry's elapsed time at the native-copy boundary without wall-clock sleeps.
            cache.duringCopy = () -> setActivityTime(original, expiryField, 0L);

            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("key"), "the read began while the entry was live");
            assertFalse(cache.containsKey("key"), "promotion must not give the expired entry a fresh clock");
            assertEquals(1L, cache.stats().sizeOnDisk(), "an expired promotion must retain the original disk mapping until cleanup");
            assertEquals(0L, cache.stats().occupiedMemory());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "abandoned promotion slots must be released and reclaimed");
            assertNull(cache.getOrNull("key"));
            assertEquals(0, cache.size());
            assertEquals(1L, cache.stats().evictionCountFromDisk());
            assertTrue(backing.isEmpty());
        } finally {
            cache.close();
        }
    }
}
