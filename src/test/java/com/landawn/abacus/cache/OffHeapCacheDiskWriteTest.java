/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestKeys.ExceptionalHashKey;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.util.Strings;

/** Disk routing, ownership of stored bytes and replacement under the same key. */
class OffHeapCacheDiskWriteTest {

    // Routing and writes

    /** Invalid custom routing results are programming errors, not undocumented aliases. */
    @ParameterizedTest
    @NullSource
    @ValueSource(ints = { -1, 3 })
    void storeSelectorRejectsUnknownAndNullResults(final Integer selected) {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .storeSelector((key, value, size) -> selected)
                .build();
        try {
            assertThrows(IllegalArgumentException.class, () -> cache.put("key", new byte[] { 1 }));
            assertEquals(0, cache.size());
        } finally {
            cache.close();
        }
    }

    /**
     * With a disk store, a put that finds only an empty segment dedicated to another slot class
     * must reuse that segment instead of spilling a value that fits the (empty) memory region.
     */
    @Test
    void emptySegmentOfAnotherClassIsReusedInsteadOfSpillingToDisk() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(newInMemoryStore(backing))
                .build();
        try {
            assertTrue(cache.put("first", new byte[100])); // the only segment: 128-byte class
            cache.remove("first");

            assertTrue(cache.put("other-class", new byte[1000]));

            assertEquals(0L, cache.stats().sizeOnDisk(), "a value that fits the empty memory region must not spill to disk");
            assertTrue(backing.isEmpty());
        } finally {
            cache.close();
        }
    }

    /**
     * A failure raised before the per-key atomic replacement begins (here: an exceptional
     * {@code hashCode} thrown by the map lookup itself) must fail the put BEFORE the key-only
     * backing store is mutated; the prior memory entry must survive and the store must remain
     * untouched.
     */
    @Test
    void diskOwnershipFailurePrecedesBackingStoreMutation() {
        final ExceptionalHashKey key = new ExceptionalHashKey();
        final AtomicBoolean storePutCalled = new AtomicBoolean();
        final OffHeapStore<ExceptionalHashKey> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final ExceptionalHashKey ignored) {
                return null;
            }

            @Override
            public boolean put(final ExceptionalHashKey ignored, final byte[] value) {
                storePutCalled.set(true);
                return true;
            }

            @Override
            public boolean remove(final ExceptionalHashKey ignored) {
                return false;
            }
        };

        final OffHeapCache<ExceptionalHashKey, byte[]> cache = OffHeapCache.<ExceptionalHashKey, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(store)
                .storeSelector((ignored, value, size) -> value.length == 1 ? 1 : 2)
                .build();
        try {
            final byte[] prior = { 1 };
            assertTrue(cache.put(key, prior));

            // The disk-routed replacement's first (and only) hashCode call is the entry map's
            // atomic compute; a throwing hashCode fails the put before its lambda - and therefore
            // before any store mutation - runs.
            key.throwOnHashCall(1);
            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.put(key, new byte[] { 2, 3 }));

            assertTrue(failure.getMessage().contains("forced hash failure"));
            assertFalse(storePutCalled.get(), "the backing bytes must not be mutated when ownership registration fails");
            assertArrayEquals(prior, cache.getOrNull(key), "the previous memory entry must be restored");
            assertEquals(0L, cache.stats().sizeOnDisk());
        } finally {
            cache.close();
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

    // Replacing existing values

    /**
     * Replacing a memory-backed entry with a disk-routed value: {@code putToDisk} removes and
     * destroys the prior in-memory wrapper before installing the new {@code StoreWrapper}.
     */
    @Test
    void putToDiskReplacesMemoryWrapper() {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        // Small values (< 1000 bytes) go to memory; larger values go to disk.
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(8)
                .evictDelay(0)
                .defaultLiveTime(600_000)
                .defaultMaxIdleTime(600_000)
                .offHeapStore(newInMemoryStore(backing))
                .storeSelector((k, v, size) -> size < 1000 ? 1 : 2)
                .build();
        try {
            assertTrue(cache.put("k", new byte[100])); // memory-backed SlotWrapper
            assertEquals(0L, cache.stats().sizeOnDisk());

            final byte[] large = new byte[5000];
            for (int i = 0; i < large.length; i++) {
                large[i] = (byte) (i % 251);
            }
            // Replace the same key with a disk-routed value: the prior memory entry is retired.
            assertTrue(cache.put("k", large));
            assertEquals(1L, cache.stats().sizeOnDisk());
            assertArrayEquals(large, cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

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

    /**
     * A same-key disk replacement spans both the store and the entry map. The whole transition
     * runs inside the map's per-key atomic compute, so a second put cannot overwrite the bytes
     * while the first put is paused retiring its prior entry - the final mapping and the store
     * bytes always belong to the same put.
     */
    @Test
    void concurrentSameKeyDiskPutsAreAtomicAcrossStoreAndPool() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean routeToDisk = new AtomicBoolean(false);
        final AtomicInteger diskWriteCount = new AtomicInteger();
        final CountDownLatch firstDiskWrite = new CountDownLatch(1);
        final CountDownLatch secondDiskWrite = new CountDownLatch(1);
        final CountDownLatch priorWrapperLocked = new CountDownLatch(1);
        final CountDownLatch releasePriorWrapper = new CountDownLatch(1);
        final CountDownLatch secondPutStarted = new CountDownLatch(1);
        final ExecutorService executor = Executors.newFixedThreadPool(2);

        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                if (diskWriteCount.incrementAndGet() == 1) {
                    firstDiskWrite.countDown();
                } else {
                    secondDiskWrite.countDown();
                }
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

        try {
            final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                    .capacityInMB(1)
                    .evictDelay(0)
                    .offHeapStore(store)
                    .storeSelector((k, v, size) -> routeToDisk.get() ? 2 : 1)
                    .build();

            try {
                assertTrue(cache.put("k", new byte[] { 0 }));
                final AbstractOffHeapCache.Entry<byte[]> priorWrapper = entriesOf(cache).get("k");

                final Thread monitorHolder = new Thread(() -> {
                    synchronized (priorWrapper) {
                        priorWrapperLocked.countDown();
                        try {
                            assertTrue(releasePriorWrapper.await(10, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }, "offheap-test-prior-wrapper-holder");
                monitorHolder.start();
                assertTrue(priorWrapperLocked.await(5, TimeUnit.SECONDS));
                routeToDisk.set(true);

                final byte[] first = { 1, 1, 1 };
                final byte[] second = { 2, 2, 2, 2 };
                final Future<Boolean> firstResult = executor.submit(() -> cache.put("k", first));
                assertTrue(firstDiskWrite.await(5, TimeUnit.SECONDS));
                final Future<Boolean> secondResult = executor.submit(() -> {
                    secondPutStarted.countDown();
                    return cache.put("k", second);
                });
                assertTrue(secondPutStarted.await(5, TimeUnit.SECONDS));

                final boolean secondWriteOverlappedFirst;
                try {
                    secondWriteOverlappedFirst = secondDiskWrite.await(750, TimeUnit.MILLISECONDS);
                } finally {
                    releasePriorWrapper.countDown();
                }

                assertTrue(firstResult.get(5, TimeUnit.SECONDS));
                assertTrue(secondResult.get(5, TimeUnit.SECONDS));
                monitorHolder.join(5_000L);
                assertFalse(secondWriteOverlappedFirst, "same-key disk puts must not interleave their store/pool transitions");
                assertArrayEquals(second, cache.getOrNull("k"));
            } finally {
                cache.close();
            }
        } finally {
            releasePriorWrapper.countDown();
            executor.shutdownNow();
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

    // Fixtures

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
}
