/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.util.Strings;

class OffHeapCacheTest {

    // Construction

    /** The hand-written fluent setters and the Lombok fluent getters agree, as for ForeignMemoryOffHeapCache. */
    @Test
    void builderExplicitSettersAndGettersConfigureCacheCleanly() {
        final OffHeapCache.Builder<String, byte[]> builder = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .maxBlockSizeInBytes(4096)
                .evictDelay(0)
                .defaultLiveTime(120_000L)
                .defaultMaxIdleTime(60_000L)
                .vacatingFactor(0.25f)
                .offHeapStore(null)
                .statsTimeOnDisk(false);

        assertEquals(1, builder.capacityInMB());
        assertEquals(4096, builder.maxBlockSizeInBytes());
        assertEquals(0L, builder.evictDelay());
        assertEquals(120_000L, builder.defaultLiveTime());
        assertEquals(60_000L, builder.defaultMaxIdleTime());
        assertEquals(0.25f, builder.vacatingFactor());
        assertNull(builder.offHeapStore());
        assertFalse(builder.statsTimeOnDisk());

        final OffHeapCache<String, byte[]> cache = builder.build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }));
            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void builderFunctionalArgumentsNullRejected() {
        final OffHeapCache.Builder<String, Account> builder = OffHeapCache.builder();

        assertThrows(IllegalArgumentException.class, () -> builder.serializer(null));
        assertThrows(IllegalArgumentException.class, () -> builder.deserializer(null));
        assertThrows(IllegalArgumentException.class, () -> builder.testerForLoadingItemFromDiskToMemory(null));
        assertThrows(IllegalArgumentException.class, () -> builder.storeSelector(null));
    }

    /** {@code OffHeapCache(capacityInMB, evictDelay)} delegates to the default-TTL constructor. */
    @Test
    void constructorCapacityAndEvictDelay() {
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, 0L);

        try {
            final byte[] value = { 5, 6, 7 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
            assertNotNull(cache.stats());
        } finally {
            cache.close();
        }
    }

    /** {@code OffHeapCache(capacityInMB, evictDelay, defaultLiveTime, defaultMaxIdleTime)} full basic form. */
    @Test
    void constructorCapacityEvictDelayLiveTimeIdleTime() {
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, 0L, 60_000L, 60_000L);

        try {
            final byte[] value = { 8, 9 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /** {@code OffHeapCache(capacityInMB)} delegates to the (capacity, evictDelay=3000) constructor. */
    @Test
    void constructorCapacityOnly() {
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1);

        try {
            assertFalse(cache.isClosed());
            final byte[] value = { 1, 2, 3, 4 };
            assertTrue(cache.put("k", value));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    /**
     * Documented full-constructor contract: unlike {@code Builder.build()}, the constructor performs no
     * {@code 0}-to-default substitution for {@code maxBlockSize}, so {@code 0} is rejected. The
     * invalid argument is detected before the native allocation, so the supplied store stays open
     * and owned by the caller.
     */
    @Test
    void fullConstructorZeroMaxBlockSizeRejectedWithoutClosingStore() {
        final AtomicBoolean storeClosed = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return false;
            }

            @Override
            public boolean remove(final String key) {
                return false;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };

        assertThrows(IllegalArgumentException.class, () -> new OffHeapCache<String, byte[]>(1, 0, 0, 0, 0, 0f, null, null, store, false, null, null));
        assertFalse(storeClosed.get());
    }

    /**
     * The Builder's default {@code defaultLiveTime}/{@code defaultMaxIdleTime} of {@code 0}, and any
     * explicit non-positive live/idle time, mean "no expiration": the put stores a retrievable entry
     * even though the underlying {@code ActivityPrint} itself rejects values {@code <= 0}.
     */
    @Test
    void putWithDefaultZeroExpirationDoesNotThrow() {
        final OffHeapCache<String, Account> noExpiryCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                // defaultLiveTime / defaultMaxIdleTime intentionally left at the Builder default (0)
                .build();

        try {
            final Account account = new Account();
            account.setEmailAddress("account@example.test");
            account.setFirstName("Ada");
            final String key = account.getEmailAddress();

            // Documented "no expiration" usage - must NOT throw and must store the value.
            assertTrue(noExpiryCache.put(key, account));
            assertEquals(account, noExpiryCache.get(key).orElse(null));

            // Explicit non-positive values must behave the same way.
            assertTrue(noExpiryCache.put("k2", account, 0, 0));
            assertTrue(noExpiryCache.put("k3", account, -1, -1));
            assertEquals(account, noExpiryCache.get("k2").orElse(null));
            assertEquals(account, noExpiryCache.get("k3").orElse(null));
        } finally {
            noExpiryCache.close();
        }
    }

    // Allocation

    @Test
    void constructorFailureAfterAllocateDeallocatesNativeMemoryWithoutNpe() {
        // Initialize the shared scheduler before Runtime is mocked: its static initializer registers
        // a shutdown hook through Runtime too, and would fail inside the mocked scope.
        assertNotNull(AbstractOffHeapCache.SCHEDULED_EXECUTOR);

        final Runtime runtime = mock(Runtime.class);
        final IllegalStateException shutdownFailure = new IllegalStateException("JVM shutting down");
        doThrow(shutdownFailure).when(runtime).addShutdownHook(any(Thread.class));

        final AtomicBoolean storeClosed = new AtomicBoolean();
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return null;
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                return false;
            }

            @Override
            public boolean remove(final String key) {
                return false;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };

        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);

            final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> new OffHeapCache<String, byte[]>(1,
                    AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0L, 60_000L, 60_000L, 0f, null, null, store, false, null, null));
            assertSame(shutdownFailure, thrown);
            // deallocate() runs inside super(...) before OffHeapCache field initializers; must not throw NPE.
            assertEquals(0, thrown.getSuppressed().length);
            assertTrue(storeClosed.get());
        }
    }

    @Test
    void copyHooksRejectNegativeOffsetsOutOfBoundsAndPostDeallocateAccess() {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        final long end = cache.baseAddress + cache.capacityInBytes;

        try {
            // Negative array offsets (e.g. -1..-16) must throw IndexOutOfBoundsException rather than
            // accessing the byte[] JVM object header via Unsafe.
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(cache.baseAddress, new byte[8], -1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(cache.baseAddress, new byte[8], -16, 4));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(cache.baseAddress, new byte[8], -1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(cache.baseAddress, new byte[8], -16, 4));

            // Out-of-range array length / native pointer bounds.
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(cache.baseAddress, new byte[4], 2, 3));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(cache.baseAddress, new byte[4], 2, 3));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(cache.baseAddress - 1, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end, new byte[1], 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end, new byte[1], 0, 1));

            // Valid boundary write/read at last byte.
            cache.copyToMemory(end - 1, new byte[] { 42 }, 0, 1);
            final byte[] out = new byte[1];
            cache.copyFromMemory(end - 1, out, 0, 1);
            assertEquals(42, out[0]);
        } finally {
            cache.close();
        }

        // Post-deallocate access and double deallocate fail deterministically.
        assertThrows(IllegalStateException.class, () -> cache.copyToMemory(cache.baseAddress, new byte[1], 0, 1));
        assertThrows(IllegalStateException.class, () -> cache.copyFromMemory(cache.baseAddress, new byte[1], 0, 1));
        assertThrows(IllegalStateException.class, cache::deallocate);

        // Bounds are checked before deallocation, the precedence ForeignMemoryOffHeapCache's
        // MemorySegment.copy applies: an out-of-range copy reports IndexOutOfBoundsException on both.
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(end, new byte[1], 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyFromMemory(end, new byte[1], 0, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> cache.copyToMemory(cache.baseAddress, new byte[1], -1, 1));
    }

    /**
     * Documented {@code allocate} contract: {@code Unsafe.allocateMemory} rejects a negative size
     * with {@link IllegalArgumentException}, and the rejected call leaves the live cache untouched.
     */
    @Test
    void allocateNegativeSizeThrowsIllegalArgumentException() {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).build();

        try {
            final byte[] value = { 1, 2, 3 };
            assertTrue(cache.put("k", value));
            assertThrows(IllegalArgumentException.class, () -> cache.allocate(-1L));
            assertArrayEquals(value, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void clearReclaimsEmptySegmentsForDifferentSlotSizes() {
        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder().capacityInMB(1).maxBlockSizeInBytes(1024 * 1024).evictDelay(0).build();

        try {
            assertTrue(c.put("small", new byte[64]));
            c.clear();

            assertTrue(c.put("large", new byte[256 * 1024]));
        } finally {
            c.close();
        }
    }

    /**
     * Fills a two-segment region up to its last 64-byte slot: 16384 slots per segment is the largest
     * slot index the 14-bit slot handle encodes, and the final copy ends exactly at the end of the
     * Unsafe allocation. Distinct per-entry payloads expose any overlapping or misplaced slot.
     */
    @Test
    void regionFilledToItsLastSlotRoundTripsEveryEntry() {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(2).build();
        final int slotCount = 2 * AbstractOffHeapCache.SEGMENT_SIZE / AbstractOffHeapCache.MIN_BLOCK_SIZE;

        try {
            for (int i = 0; i < slotCount; i++) {
                assertTrue(cache.put("k" + i, distinctSlotPayload(i)), "slot " + i);
            }

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(stats.allocatedMemory(), stats.occupiedMemory());
            assertEquals(Map.of(64, Map.of(0, slotCount / 2, 1, slotCount / 2)), stats.occupiedSlots());

            for (int i = 0; i < slotCount; i++) {
                assertArrayEquals(distinctSlotPayload(i), cache.getOrNull("k" + i), "slot " + i);
            }
        } finally {
            cache.close();
        }
    }

    /** A 64-byte payload whose first four bytes encode {@code i}, so every entry's bytes differ. */
    private static byte[] distinctSlotPayload(final int i) {
        final byte[] bytes = new byte[AbstractOffHeapCache.MIN_BLOCK_SIZE];

        for (int j = 0; j < bytes.length; j++) {
            bytes[j] = (byte) ((i >>> (j % 4) * 8) ^ j);
        }

        return bytes;
    }

    // Serialization

    @Test
    void diskDeserializerReturningNullIsReportedAsConfigurationFailure() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, String> diskCache = OffHeapCache.<String, String> builder().capacityInMB(1).evictDelay(0).serializer((value, output) -> {
            final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            output.write(bytes, 0, bytes.length);
        }).deserializer((bytes, type) -> null).offHeapStore(inMemoryStore).storeSelector((key, value, size) -> 2).build();

        try {
            assertTrue(diskCache.put("key", "value"));

            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> diskCache.getOrNull("key"));
            assertTrue(failure.getMessage().contains("deserializer returned null"));
            assertTrue(diskCache.containsKey("key"), "valid stored bytes must not be discarded as though they were missing");
            assertEquals(0L, diskCache.stats().hitCountFromDisk(), "a value that was not reconstructed is not a successful disk hit");
        } finally {
            diskCache.close();
        }
    }

    @Test
    void memoryDeserializerReturningNullFailsForSingleAndMultiSlotValues() {
        final OffHeapCache<String, String> memoryCache = OffHeapCache.<String, String> builder()
                .capacityInMB(2)
                .maxBlockSizeInBytes(1024)
                .evictDelay(0)
                .serializer((value, output) -> {
                    final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                    output.write(bytes, 0, bytes.length);
                })
                .deserializer((bytes, type) -> null)
                .build();

        try {
            assertTrue(memoryCache.put("single", "small"));
            assertTrue(memoryCache.put("multi", Strings.repeat("x", 2048)));

            final IllegalStateException singleFailure = assertThrows(IllegalStateException.class, () -> memoryCache.getOrNull("single"));
            final IllegalStateException multiFailure = assertThrows(IllegalStateException.class, () -> memoryCache.getOrNull("multi"));
            assertTrue(singleFailure.getMessage().contains("deserializer returned null"));
            assertTrue(multiFailure.getMessage().contains("deserializer returned null"));
        } finally {
            memoryCache.close();
        }
    }

    /**
     * A throwing serializer propagates its exception out of {@code put()}, and the pooled
     * serialization buffer is recycled exactly once on that path: many serialization failures
     * interleaved with successful puts/gets must leave the shared buffer pool intact (a leaked or
     * doubly recycled buffer could hand a still-referenced array to a later put), so every
     * interleaved normal put/get round-trips.
     */
    @Test
    void putSerializerThrowsPropagatesAndCacheStaysUsable() {
        final OffHeapCache<String, String> c = OffHeapCache.<String, String> builder().capacityInMB(8).evictDelay(0).serializer((v, os) -> {
            if (v.startsWith("BOOM")) {
                throw new IllegalStateException("serialization failed for: " + v);
            }
            final byte[] b = v.getBytes(StandardCharsets.UTF_8);
            os.write(b, 0, b.length);
        }).deserializer((bytes, type) -> new String(bytes, StandardCharsets.UTF_8)).build();

        try {
            for (int i = 0; i < 300; i++) {
                final int n = i;
                // A throwing serializer must propagate its exception out of put()...
                assertThrows(IllegalStateException.class, () -> c.put("BOOM" + n, "BOOM" + n));
                // ...without corrupting the cache or the shared buffer pool: a normal put/get
                // must still round-trip on every iteration.
                assertTrue(c.put("ok" + n, "value" + n));
                assertEquals("value" + n, c.get("ok" + n).orElse(null));
            }
        } finally {
            c.close();
        }
    }

    /**
     * The disk-spill path always hands the store a private copy, never the caller's own
     * {@code byte[]}: the OffHeapStore contract lets a store retain the array it receives (as this
     * in-memory one does), so a later mutation of the caller's array must not change the cached bytes.
     */
    @Test
    void putToDiskHandsStoreAPrivateCopy() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final OffHeapStore<String> retainingStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value); // retains the array reference - allowed by the contract
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                memStore.remove(key);
                return true;
            }
        };

        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(retainingStore)
                .storeSelector((k, v, size) -> 2) // disk only
                .build();
        try {
            final byte[] value = { 10, 20, 30, 40 };
            assertTrue(c.put("k", value));

            // The caller mutates its own array after the put...
            value[0] = 99;

            // ...and the cached entry must be unaffected.
            assertArrayEquals(new byte[] { 10, 20, 30, 40 }, c.getOrNull("k"));
        } finally {
            c.close();
        }
    }

    // Disk storage and expiration

    /**
     * Replacing either a memory or disk entry starts the new expiration clock only after the
     * backing write completes. Inspect the installed clock, then expire that entry explicitly.
     */
    @Test
    @SuppressWarnings("unchecked")
    void diskReplacementTtlStartsAfterStoreWrite() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicLong writeFinishedAt = new AtomicLong();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newCompletionRecordingStore(backing, writeFinishedAt))
                .storeSelector((key, value, size) -> size < 1000 ? 1 : 2)
                .build();
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            final Field entriesField = AbstractOffHeapCache.class.getDeclaredField("entries");
            entriesField.setAccessible(true);
            final Map<String, AbstractOffHeapCache.Entry<byte[]>> entries = (Map<String, AbstractOffHeapCache.Entry<byte[]>>) entriesField.get(cache);

            for (final int size : new int[] { 2000, 3000 }) {
                final byte[] replacement = new byte[size];
                assertTrue(cache.put("key", replacement, 60_000, 0));
                assertTrue(entries.get("key").activityPrint.getCreatedTime() >= writeFinishedAt.get(),
                        "expiration must start after the successful backing write");
                assertArrayEquals(replacement, cache.getOrNull("key"));
                assertEquals(1, backing.size());
                assertEquals(1, cache.stats().sizeOnDisk());
            }

            final Field createdTime = ActivityPrint.class.getDeclaredField("createdTime");
            createdTime.setAccessible(true);
            createdTime.setLong(entries.get("key").activityPrint, 0);
            assertNull(cache.getOrNull("key"));
            assertFalse(cache.containsKey("key"));
            assertTrue(backing.isEmpty());
            assertEquals(0, cache.stats().sizeOnDisk());
            assertEquals(0, cache.stats().dataSizeOnDisk());
        } finally {
            cache.close();
        }
    }

    @Test
    void failedDiskReplacementPreservesExistingEntry() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final AtomicBoolean failWrites = new AtomicBoolean(false);

        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                if (failWrites.get()) {
                    return false;
                }

                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(inMemoryStore)
                .storeSelector((k, v, size) -> 2)
                .build();

        try {
            final String key = "shared-key";
            final Account first = new Account();
            first.setFirstName(Strings.repeat("a", 5000));
            assertTrue(diskCache.put(key, first));

            final Account second = new Account();
            second.setFirstName(Strings.repeat("b", 5000));
            failWrites.set(true);

            assertFalse(diskCache.put(key, second));
            assertEquals(first, diskCache.get(key).orElse(null));
            assertTrue(memStore.containsKey(key));
            assertEquals(1, memStore.size());

            final var stats = diskCache.stats();
            assertEquals(1L, stats.sizeOnDisk());
            assertEquals(stats.dataSizeOnDisk(), stats.dataSize());
        } finally {
            diskCache.close();
        }
    }

    @Test
    void missingDiskBytesNotCountedAsDiskHitAndStaleMappingRemoved() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                throw new AssertionError("A confirmed store miss must not trigger a redundant deletion");
            }
        };

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(inMemoryStore)
                .storeSelector((k, v, size) -> 2)
                .build();

        try {
            final Account account = new Account();
            account.setEmailAddress("account@example.test");
            account.setFirstName("Ada");
            account.setFirstName(Strings.repeat("x", 5000));
            final String key = account.getEmailAddress();

            assertTrue(diskCache.put(key, account));
            memStore.clear();

            assertNull(diskCache.get(key).orElse(null));

            final var stats = diskCache.stats();
            assertFalse(diskCache.containsKey(key), "the stale mapping must be removed after the store reports missing bytes");
            assertEquals(1L, stats.getCount());
            assertEquals(0L, stats.hitCount(), "a get that returned no value must not be classified as a hit");
            assertEquals(1L, stats.missCount(), "a confirmed backing-store miss must be reflected in cache miss statistics");
            assertEquals(0L, stats.hitCountFromDisk());
            assertEquals(0L, stats.sizeOnDisk());
            assertEquals(0L, stats.dataSizeOnDisk());
            assertEquals(0L, stats.dataSize());
        } finally {
            diskCache.close();
        }
    }

    /**
     * A throwing {@code OffHeapStore.put()} propagates out of {@code put()} instead of being reported
     * as a plain {@code false}, which would hide a broken store. The disk-only path is forced with a
     * store that throws for "BOOM" keys and succeeds for "ok" keys: every throw must propagate, and
     * the cache must stay fully usable (every interleaved normal put/get round-trips).
     */
    @Test
    void putOffHeapStoreThrowsPropagatesAndCacheStaysUsable() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapStore<String> throwingStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                if (key.startsWith("BOOM")) {
                    throw new IllegalStateException("disk store failed for: " + key);
                }
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(throwingStore)
                .storeSelector((k, v, size) -> 2) // disk only — route every put through offHeapStore.put
                .build();

        try {
            for (int i = 0; i < 200; i++) {
                final int n = i;
                final byte[] boom = new byte[128];
                // A throwing offHeapStore.put must propagate out of put(), not become `false`.
                assertThrows(IllegalStateException.class, () -> c.put("BOOM" + n, boom));
                // ...and the cache must stay usable: a normal disk-only put/get round-trips.
                final byte[] ok = ("value" + n).getBytes(StandardCharsets.UTF_8);
                assertTrue(c.put("ok" + n, ok));
                assertArrayEquals(ok, c.get("ok" + n).orElse(null));
            }
        } finally {
            c.close();
        }
    }

    @Test
    void putToDiskDiskToDiskReplacePreservesNewValue() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(inMemoryStore)
                .storeSelector((k, v, size) -> 2) // disk only
                .build();

        try {
            final String key = "shared-key";

            final Account first = new Account();
            first.setFirstName(Strings.repeat("a", 5000));
            assertTrue(diskCache.put(key, first));
            assertEquals(first, diskCache.get(key).orElse(null));

            // Replace under the same key with a different on-disk value.
            final Account second = new Account();
            second.setFirstName(Strings.repeat("b", 5000));
            assertTrue(diskCache.put(key, second));

            // Critical assertion: the value MUST be the new one and MUST NOT be null.
            final Account fetched = diskCache.get(key).orElse(null);
            assertEquals(second, fetched);
            // And the disk store must hold exactly one entry for this key.
            assertTrue(memStore.containsKey(key));
            assertEquals(1, memStore.size());

            // Sanity: stats reflect exactly one on-disk entry.
            final var stats = diskCache.stats();
            assertEquals(1L, stats.sizeOnDisk());
            assertEquals(stats.dataSizeOnDisk(), stats.dataSize());
        } finally {
            diskCache.close();
        }
    }

    /**
     * Disk-byte ownership across same-key replacements: the store is keyed by the cache key alone,
     * so retiring a replaced disk entry must not delete the bytes the replacing entry just wrote under
     * that key. Reads of the current entry succeed, and removing it deletes the store bytes.
     */
    @Test
    void putToDiskReplacementKeepsCurrentBytesAndRemoveDeletesThem() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                memStore.remove(key);
                return true;
            }
        };

        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(inMemoryStore)
                .storeSelector((k, v, size) -> 2) // disk only
                .build();
        try {
            assertTrue(c.put("k", new byte[] { 1, 1, 1 }));
            assertTrue(c.put("k", new byte[] { 2, 2, 2 })); // replaces the disk entry under the same key
            assertEquals(1, memStore.size());
            assertArrayEquals(new byte[] { 2, 2, 2 }, c.getOrNull("k"));

            c.remove("k");
            assertNull(c.getOrNull("k"));
            assertTrue(memStore.isEmpty());

            final OffHeapCacheStats stats = c.stats();
            assertEquals(0L, stats.sizeOnDisk());
            assertEquals(0L, stats.dataSizeOnDisk());
        } finally {
            c.close();
        }
    }

    @Test
    void throwingDiskReplacementPreservesExistingEntry() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final AtomicBoolean failWrites = new AtomicBoolean(false);

        final OffHeapStore<String> throwingStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                if (failWrites.get()) {
                    throw new IllegalStateException("disk store failed for: " + key);
                }

                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(throwingStore)
                .storeSelector((k, v, size) -> 2)
                .build();

        try {
            final String key = "shared-key-throwing";
            final Account first = new Account();
            first.setFirstName(Strings.repeat("a", 5000));
            assertTrue(diskCache.put(key, first));

            final Account second = new Account();
            second.setFirstName(Strings.repeat("b", 5000));
            failWrites.set(true);

            assertThrows(IllegalStateException.class, () -> diskCache.put(key, second));
            assertEquals(first, diskCache.get(key).orElse(null));
            assertTrue(memStore.containsKey(key));
            assertEquals(1, memStore.size());

            final var stats = diskCache.stats();
            assertEquals(1L, stats.sizeOnDisk());
            assertEquals(stats.dataSizeOnDisk(), stats.dataSize());
        } finally {
            diskCache.close();
        }
    }

    /**
     * Documented reentrancy rule: a store method that calls {@code cache.close()} gets an
     * {@link IllegalStateException} when an ordinary operation (here {@code remove}) invoked it, but
     * the store calls made by {@code close()} itself see such a call return at once.
     */
    @Test
    void storeCallingCloseFailsDuringOperationsButReturnsDuringClose() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();
        final AtomicReference<OffHeapCache<String, byte[]>> cacheRef = new AtomicReference<>();
        final List<Object> removeOutcomes = new CopyOnWriteArrayList<>();
        final List<Object> closeOutcomes = new CopyOnWriteArrayList<>();
        final OffHeapStore<String> reentrantStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                removeOutcomes.add(closeOutcome());
                return memStore.remove(key) != null;
            }

            @Override
            public void close() {
                closeOutcomes.add(closeOutcome());
            }

            private Object closeOutcome() {
                try {
                    cacheRef.get().close();
                    return "returned";
                } catch (final RuntimeException e) {
                    return e;
                }
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(reentrantStore)
                .storeSelector((k, v, size) -> 2)
                .build();
        cacheRef.set(cache);

        try {
            assertTrue(cache.put("removed", new byte[] { 1 }));
            cache.remove("removed");
            assertEquals(1, removeOutcomes.size());
            assertTrue(removeOutcomes.get(0) instanceof IllegalStateException, String.valueOf(removeOutcomes.get(0)));
            assertFalse(cache.isClosed());

            assertTrue(cache.put("closed", new byte[] { 2 }));
        } finally {
            cache.close();
        }

        assertEquals(List.of("returned", "returned"), List.of(removeOutcomes.get(1), closeOutcomes.get(0)));
        assertTrue(cache.isClosed());
        assertTrue(memStore.isEmpty());
    }

    // Memory replacement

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
    void failedMemoryReplacementPreservesExistingEntry() throws Exception {
        final OffHeapCache<String, byte[]> c = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        final Field vacatingField = AbstractOffHeapCache.class.getDeclaredField("vacating");
        vacatingField.setAccessible(true);
        final Field finishedField = AbstractOffHeapCache.class.getDeclaredField("lastVacateFinishedNanos");
        finishedField.setAccessible(true);

        try {
            final byte[] oldValue = new byte[] { 1, 2, 3, 4 };

            assertTrue(c.put("k", oldValue));
            final long lastVacateFinished = finishedField.getLong(c);
            assertFalse(c.put("k", new byte[2 * 1024 * 1024]));

            // Gate first: a finished pass updates the stamp before it releases the gate.
            assertFalse(((AtomicBoolean) vacatingField.get(c)).get(), "a doomed oversized put must not schedule a vacate");
            assertEquals(lastVacateFinished, finishedField.getLong(c), "a doomed oversized put must not schedule a vacate");
            assertArrayEquals(oldValue, c.get("k").orElse(null));
            assertEquals(0, c.stats().evictionCount());
        } finally {
            c.close();
        }
    }

    // Statistics and concurrency

    /**
     * A disk-stored entry is counted exactly once in {@code dataSize} (which covers both tiers):
     * after a single disk-only put {@code dataSize() == dataSizeOnDisk()}, and both return to 0 once
     * the entry is removed.
     */
    @Test
    void diskEntriesAreCountedOnceInDataSize() {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                memStore.remove(key);
                return true;
            }
        };

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(inMemoryStore)
                .storeSelector((k, v, size) -> 2) // disk only
                .build();

        try {
            final Account account = new Account();
            account.setEmailAddress("account@example.test");
            account.setFirstName("Ada");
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

    /**
     * Disk-timing statistics sampled by {@link com.landawn.abacus.cache.AbstractOffHeapCache#stats}
     * while puts record new observations concurrently are always valid: once a write was counted,
     * {@code min}, {@code max}, and {@code avg} are finite and ordered (a torn sample, such as a
     * positive count with an unset minimum, must never surface).
     */
    @Test
    void statisticsRemainValidDuringConcurrentDiskWrites() throws Exception {
        final Map<String, byte[]> memStore = new ConcurrentHashMap<>();

        final OffHeapStore<String> inMemoryStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                memStore.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return memStore.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return memStore.remove(key) != null;
            }
        };

        final OffHeapCache<String, Account> diskCache = OffHeapCache.<String, Account> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(1000_000)
                .defaultMaxIdleTime(1000_000)
                .offHeapStore(inMemoryStore)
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

    /** Make write completion distinguishable from entry construction before the store call. */
    private static OffHeapStore<String> newCompletionRecordingStore(final Map<String, byte[]> backing, final AtomicLong writeFinishedAt) {
        return new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                final long startedAt = System.currentTimeMillis();
                awaitCondition("backing-store clock tick", () -> System.currentTimeMillis() > startedAt);
                backing.put(key, value);
                writeFinishedAt.set(System.currentTimeMillis());
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };
    }

    @Test
    void allocateRejectsNegativeAndOverflowingSizesConsistently() {
        final OffHeapCache<?, ?> uninitialized = Mockito.mock(OffHeapCache.class, Mockito.CALLS_REAL_METHODS);

        assertThrows(IllegalArgumentException.class, () -> uninitialized.allocate(-1L));
        assertThrows(OutOfMemoryError.class, () -> uninitialized.allocate(Long.MAX_VALUE));
        assertThrows(OutOfMemoryError.class, () -> uninitialized.allocate(Long.MAX_VALUE - 6L));
    }

    @Test
    void deallocateBeforeAllocationIsHarmlessAndCopyRejectsUninitializedRegion() {
        final OffHeapCache<?, ?> uninitialized = Mockito.mock(OffHeapCache.class, Mockito.CALLS_REAL_METHODS);

        org.junit.jupiter.api.Assertions.assertDoesNotThrow(uninitialized::deallocate);
        assertThrows(IllegalStateException.class, () -> uninitialized.copyToMemory(0L, new byte[0], 0, 0));
        assertThrows(IllegalStateException.class, () -> uninitialized.copyFromMemory(0L, new byte[0], 0, 0));
    }
}
