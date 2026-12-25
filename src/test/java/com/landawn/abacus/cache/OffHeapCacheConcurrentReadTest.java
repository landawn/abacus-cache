/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.markSpilled;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.setEntryActivityPrint;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestKeys.HashedKey;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.util.N;

/**
 * A read that finds an entry a concurrent same-key mutation is retiring must follow the mapping
 * to the replacement instead of reporting a miss for a key that stays mapped throughout. The replacement
 * tests park the retiring thread inside its key's compute while it holds the old entry's monitor
 * (and the old entry is already, or about to be, marked freed), so the reader deterministically
 * observes the retired entry first.
 */
class OffHeapCacheConcurrentReadTest {

    // Shared reads and expiry

    /**
     * Concurrent readers of the same hot key acquire a shared read hold on the entry and therefore
     * execute {@link OffHeapStore#get} in parallel rather than serializing on the entry monitor.
     */
    @Test
    void concurrentHotKeyDiskReadsProceedInParallel() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CyclicBarrier bothInsideStoreGet = new CyclicBarrier(2);
        final OffHeapStore<String> barrierStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                try {
                    bothInsideStoreGet.await(5, TimeUnit.SECONDS);
                } catch (final Exception e) {
                    throw new AssertionError("concurrent reads on the same key must not serialize", e);
                }
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(barrierStore)
                .storeSelector((k, v, size) -> 2)
                .build();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final byte[] payload = { 7, 8, 9 };
            assertTrue(cache.put("hot", payload));

            final Future<byte[]> first = pool.submit(() -> cache.getOrNull("hot"));
            final Future<byte[]> second = pool.submit(() -> cache.getOrNull("hot"));

            assertArrayEquals(payload, first.get(5, TimeUnit.SECONDS));
            assertArrayEquals(payload, second.get(5, TimeUnit.SECONDS));
            assertEquals(2L, cache.stats().hitCount());
            assertEquals(2L, cache.stats().hitCountFromDisk());
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Regression: under concurrent shared read holds, Reader 2 can observe an entry as idle-expired
     * while Reader 1 is still executing a slow disk read before calling {@code entry.touch()}. When
     * {@code removeIfCurrent} waits for Reader 1 and preserves the now-refreshed entry, Reader 2 must
     * re-read it rather than returning a false {@code null} miss.
     */
    @Test
    void concurrentIdleTimeRefreshDuringDelayedDiskReadDoesNotReturnFalseMiss() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CountDownLatch reader1InStore = new CountDownLatch(1);
        final CountDownLatch releaseReader1 = new CountDownLatch(1);
        final AtomicBoolean firstRead = new AtomicBoolean(true);
        final OffHeapStore<String> slowStore = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] bytes) {
                backing.put(key, bytes.clone());
                return true;
            }

            @Override
            public byte[] get(final String key) {
                if (firstRead.compareAndSet(true, false)) {
                    reader1InStore.countDown();
                    try {
                        releaseReader1.await(5, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                final byte[] v = backing.get(key);
                return v == null ? null : v.clone();
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }

            @Override
            public void close() {
                backing.clear();
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(slowStore)
                .storeSelector((k, v, size) -> 2)
                .build();
        Thread t1 = null;
        Thread t2 = null;
        try {
            assertTrue(cache.put("k", new byte[] { 12 }, 60_000L, 400L));
            final var entry = entriesOf(cache).get("k");
            // Reader 1 starts while entry is still valid (not idle-expired) and blocks inside offHeapStore.get.
            final FutureTask<byte[]> r1 = new FutureTask<>(() -> cache.getOrNull("k"));
            t1 = new Thread(r1);
            t1.start();
            assertTrue(reader1InStore.await(5, TimeUnit.SECONDS));

            // Age lastAccessTime past maxIdleTime (400 ms) so Reader 2 initially observes isExpired() == true.
            setActivityTime(entry.activityPrint, "lastAccessTime", System.currentTimeMillis() - 1_000L);

            // Reader 2 enters, sees expired, releases read hold, and blocks in removeIfCurrent -> lockWrite() waiting for Reader 1.
            final FutureTask<byte[]> r2 = new FutureTask<>(() -> cache.getOrNull("k"));
            final Thread reader2 = new Thread(r2);
            t2 = reader2;
            reader2.start();
            awaitCondition("reader 2 waiting in removeIfCurrent for reader 1",
                    () -> reader2.getState() == Thread.State.WAITING || reader2.getState() == Thread.State.BLOCKED);

            // Release Reader 1: it finishes offHeapStore.get and calls entry.touch(), refreshing lastAccessTime!
            releaseReader1.countDown();

            assertArrayEquals(new byte[] { 12 }, r1.get(5, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] { 12 }, r2.get(5, TimeUnit.SECONDS), "reader 2 must retry the refreshed entry instead of returning null");
            assertArrayEquals(new byte[] { 12 }, cache.getOrNull("k"));
            assertEquals(0L, cache.stats().missCount());
            assertEquals(3L, cache.stats().hitCount());
        } finally {
            releaseReader1.countDown();
            if (t1 != null) {
                t1.join(5_000);
            }
            if (t2 != null) {
                t2.join(5_000);
            }
            cache.close();
        }
    }

    @Test
    void delayedExpiryCleanupReadsTheSuccessorWhenTheRetiredEntryExpiresAgain() throws Exception {
        final HashedKey key = new HashedKey(1);
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            assertTrue(cache.put(key, new byte[] { 1 }, 0, 60_000L));
            final AbstractOffHeapCache.Entry<byte[]> old = entriesOf(cache).get(key);
            final ActivityPrint activity = Mockito.spy(old.activityPrint);
            setEntryActivityPrint(old, activity);
            setActivityTime(activity, "lastAccessTime", 0L);
            final Thread writer = Thread.currentThread();
            Mockito.doAnswer(call -> {
                key.parkNextHashByAThreadOtherThan(writer);
                return call.callRealMethod();
            }).when(activity).isExpired();

            // Park after observing an idle timeout but before taking the map bin lock.
            final Future<byte[]> read = executor.submit(() -> cache.getOrNull(key));
            assertTrue(key.parked.await(5, TimeUnit.SECONDS));
            old.touch(); // an earlier in-flight reader refreshed it before replacement
            assertTrue(cache.put(key, new byte[] { 2 }));
            setActivityTime(activity, "lastAccessTime", 0L); // time elapsed after replacement
            key.release.countDown();

            assertArrayEquals(new byte[] { 2 }, read.get(5, TimeUnit.SECONDS));
            assertEquals(0, cache.stats().missCount());
            assertEquals(0, cache.stats().evictionCount());
        } finally {
            key.release.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    // Replacement and promotion

    /**
     * Memory-to-memory replacement: the writer is parked inside its compute right after it has
     * freed the old entry (in the counter update that follows the slot release), so the key
     * still maps to the freed entry and no monitor is held. A read and a {@code containsKey}
     * probe arriving in that window must wait for the compute and resolve to the replacement.
     */
    @Test
    void readAndContainsKeyDuringMemoryReplacementSeeTheReplacement() throws Exception {
        final ParkingFreeOffHeapCache<String, byte[]> cache = new ParkingFreeOffHeapCache<>();
        final ExecutorService pool = Executors.newFixedThreadPool(3);

        try {
            final byte[] oldValue = { 1 };
            final byte[] newValue = { 2, 2 };
            assertTrue(cache.put("k", oldValue));
            final AbstractOffHeapCache.Entry<byte[]> oldEntry = entriesOf(cache).get("k");
            cache.parkNextFree();

            final Future<Boolean> writer = pool.submit(() -> cache.put("k", newValue));
            assertTrue(cache.parked.await(5, TimeUnit.SECONDS), "the writer must park while retiring the old entry");
            assertTrue(oldEntry.freed);
            assertSame(oldEntry, entriesOf(cache).get("k"), "the replacement is not published before the writer's compute returns");

            final AtomicReference<Thread> readerThread = new AtomicReference<>();
            final AtomicReference<Thread> probeThread = new AtomicReference<>();
            final Future<byte[]> reader = pool.submit(() -> {
                readerThread.set(Thread.currentThread());
                return cache.getOrNull("k");
            });
            final Future<Boolean> probe = pool.submit(() -> {
                probeThread.set(Thread.currentThread());
                return cache.containsKey("k");
            });
            // Each either answers at once (from the retired entry) or waits for the key's compute.
            awaitCondition("reader to answer or wait for the writer",
                    () -> reader.isDone() || readerThread.get() != null && readerThread.get().getState() == Thread.State.BLOCKED);
            awaitCondition("probe to answer or wait for the writer",
                    () -> probe.isDone() || probeThread.get() != null && probeThread.get().getState() == Thread.State.BLOCKED);
            cache.release.countDown();

            assertTrue(writer.get(5, TimeUnit.SECONDS));
            final byte[] read = reader.get(5, TimeUnit.SECONDS);
            final boolean contained = probe.get(5, TimeUnit.SECONDS);
            assertAll(() -> assertArrayEquals(newValue, read, "a key mapped throughout must not read as a miss"),
                    () -> assertTrue(contained, "a key mapped throughout must not probe as absent"));
            assertEquals(1L, cache.stats().hitCount());
            assertEquals(0L, cache.stats().missCount());
        } finally {
            cache.release.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Disk-to-disk replacement: the writer holds the old disk entry's monitor across its store
     * write and the entry's retirement, so a reader blocked on that monitor acquires it only once
     * the old entry is freed.
     */
    @Test
    void readBlockedOnAReplacedDiskEntryReturnsTheReplacement() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean parkNextPut = new AtomicBoolean();
        final CountDownLatch putEntered = new CountDownLatch(1);
        final CountDownLatch releasePut = new CountDownLatch(1);
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                if (parkNextPut.compareAndSet(true, false)) {
                    putEntered.countDown();
                    try {
                        assertTrue(releasePut.await(5, TimeUnit.SECONDS));
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                backing.put(key, value);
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
        final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, size) -> 2)
                .build();
        final ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            final byte[] newValue = { 2, 2 };
            assertTrue(cache.put("k", new byte[] { 1 }));
            parkNextPut.set(true);

            final Future<Boolean> writer = pool.submit(() -> cache.put("k", newValue));
            assertTrue(putEntered.await(5, TimeUnit.SECONDS));

            final AtomicReference<Thread> readerThread = new AtomicReference<>();
            final Future<byte[]> reader = pool.submit(() -> {
                readerThread.set(Thread.currentThread());
                return cache.getOrNull("k");
            });
            awaitCondition("reader to block on the old disk entry's monitor",
                    () -> readerThread.get() != null && readerThread.get().getState() == Thread.State.BLOCKED);
            releasePut.countDown();

            assertTrue(writer.get(5, TimeUnit.SECONDS));
            assertArrayEquals(newValue, reader.get(5, TimeUnit.SECONDS), "a key mapped throughout must not read as a miss");
            assertEquals(0L, cache.stats().missCount());
            assertEquals(1L, cache.stats().hitCountFromDisk());
        } finally {
            releasePut.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Promotion is an internal optimization: a reader that finds the disk entry another reader is
     * promoting must read the promoted copy, not report a miss. The promoting reader holds the disk
     * entry's monitor while it removes the entry's store bytes, so the second reader acquires it
     * only after the disk entry is freed, before the map publishes the memory entry.
     */
    @Test
    void readBlockedOnAnEntryBeingPromotedReturnsThePromotedValue() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean parkNextRemove = new AtomicBoolean();
        final CountDownLatch removeEntered = new CountDownLatch(1);
        final CountDownLatch releaseRemove = new CountDownLatch(1);
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public byte[] get(final String key) {
                return backing.get(key);
            }

            @Override
            public boolean remove(final String key) {
                if (parkNextRemove.compareAndSet(true, false)) {
                    removeEntered.countDown();
                    try {
                        assertTrue(releaseRemove.await(5, TimeUnit.SECONDS));
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return backing.remove(key) != null;
            }
        };
        final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, readMillis) -> true)
                .build();
        final ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            final byte[] value = { 1, 2, 3 };
            assertTrue(cache.put("hot", value));
            markSpilled(cache, "hot"); // promotable like a default-routed spill
            parkNextRemove.set(true);

            final Future<byte[]> promoter = pool.submit(() -> cache.getOrNull("hot"));
            assertTrue(removeEntered.await(5, TimeUnit.SECONDS), "the promotion must retire the disk entry's store bytes");

            final AtomicReference<Thread> readerThread = new AtomicReference<>();
            final Future<byte[]> reader = pool.submit(() -> {
                readerThread.set(Thread.currentThread());
                return cache.getOrNull("hot");
            });
            awaitCondition("reader to block on the disk entry's monitor",
                    () -> readerThread.get() != null && readerThread.get().getState() == Thread.State.BLOCKED);
            releaseRemove.countDown();

            assertArrayEquals(value, promoter.get(5, TimeUnit.SECONDS));
            assertArrayEquals(value, reader.get(5, TimeUnit.SECONDS), "a read concurrent with a promotion must not miss");
            assertEquals(0L, cache.stats().sizeOnDisk(), "the value must now be memory-resident");
            assertEquals(0L, cache.stats().missCount());
            assertEquals(2L, cache.stats().hitCount());
        } finally {
            releaseRemove.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * A freed entry that stays mapped (its slot release failed during a removal) is a miss, not a
     * retry loop: the read must return {@code null} once the mapping still holds the same entry.
     */
    @Test
    void freedEntryThatStaysMappedReadsAsAMissWithoutLooping() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();

        try {
            assertTrue(cache.put("k", new byte[] { 1 }));
            entriesOf(cache).get("k").freed = true; // as left behind by a failed slot release

            assertNull(cache.getOrNull("k"));
            assertFalse(cache.containsKey("k"));
            assertEquals(1L, cache.stats().missCount());
        } finally {
            cache.close();
        }
    }

    /**
     * containsKey reads the freed flag and the expiry without the entry's monitor. A probe paused
     * between them while a same-key put retires the still-live entry, and resumed once the retired
     * entry's TTL has elapsed, must not report the key absent: it had a live value throughout.
     */
    @Test
    void containsKeyPausedWhileALiveEntryIsReplacedAndThenExpiresSeesTheReplacement() throws Exception {
        final AbstractOffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        final ExecutorService pool = Executors.newSingleThreadExecutor();
        final CountDownLatch parked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        try {
            assertTrue(cache.put("k", new byte[] { 1 }, 60_000, 0));
            final AbstractOffHeapCache.Entry<byte[]> oldEntry = entriesOf(cache).get("k");
            final AtomicReference<Thread> probeThread = new AtomicReference<>();
            // The probe's expiry check parks, then answers as if the old entry's TTL elapsed meanwhile.
            final ActivityPrint pausing = Mockito.spy(oldEntry.activityPrint);
            Mockito.doAnswer(invocation -> {
                if (Thread.currentThread() != probeThread.get()) {
                    return invocation.callRealMethod();
                }
                parked.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return true;
            }).when(pausing).isExpired();
            setEntryActivityPrint(oldEntry, pausing);

            final Future<Boolean> probe = pool.submit(() -> {
                probeThread.set(Thread.currentThread());
                return cache.containsKey("k");
            });
            assertTrue(parked.await(5, TimeUnit.SECONDS), "the probe must pass the freed check of the still-live entry");
            assertTrue(cache.put("k", new byte[] { 2 }));
            assertTrue(oldEntry.freed);
            release.countDown();

            assertTrue(probe.get(5, TimeUnit.SECONDS), "a key with a live value throughout must not probe as absent");
        } finally {
            release.countDown();
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    // Entry locking and activity

    @Test
    void waitingWriterAndReaderRestoreTheirInterruptStatusAfterHandoff() throws Exception {
        final AbstractOffHeapCache.Entry<byte[]> entry = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 60_000, 60_000, true);
        final FutureTask<Boolean> writer = new FutureTask<>(() -> {
            synchronized (entry) {
                Thread.currentThread().interrupt();
                entry.lockWrite();
                try {
                    return Thread.currentThread().isInterrupted();
                } finally {
                    entry.unlockWrite();
                }
            }
        });
        final FutureTask<Boolean> reader = new FutureTask<>(() -> {
            Thread.currentThread().interrupt();
            assertTrue(entry.tryBeginRead());
            try {
                return Thread.currentThread().isInterrupted();
            } finally {
                entry.endRead();
            }
        });

        // Hold the first read until both waiters have consumed the interrupt and gone back to sleep.
        assertTrue(entry.tryBeginRead());
        try {
            final Thread first = Thread.startVirtualThread(writer);
            awaitCondition("writer waiting for initial reader", () -> first.getState() == Thread.State.WAITING);
            final Thread second = Thread.startVirtualThread(reader);
            awaitCondition("reader waiting for exclusive writer", () -> second.getState() == Thread.State.WAITING);
        } finally {
            entry.endRead();
        }
        assertTrue(writer.get(5, TimeUnit.SECONDS));
        assertTrue(reader.get(5, TimeUnit.SECONDS));
    }

    @Test
    void writerWaitsUntilAllSharedReadersRelease() throws Exception {
        final AbstractOffHeapCache.Entry<byte[]> entry = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 60_000, 60_000, true);
        final FutureTask<Boolean> writerTask = new FutureTask<>(() -> {
            synchronized (entry) {
                entry.lockWrite();
                try {
                    return true;
                } finally {
                    entry.unlockWrite();
                }
            }
        });

        assertTrue(entry.tryBeginRead());
        assertTrue(entry.tryBeginRead());
        boolean firstReleased = false;
        boolean secondReleased = false;
        try {
            final Thread writer = Thread.startVirtualThread(writerTask);
            awaitCondition("writer waiting for two readers", () -> writer.getState() == Thread.State.WAITING);

            entry.endRead();
            firstReleased = true;
            assertFalse(writerTask.isDone(), "writer must remain blocked while one shared reader still holds the entry");

            entry.endRead();
            secondReleased = true;
            assertTrue(writerTask.get(5, TimeUnit.SECONDS));
        } finally {
            if (!firstReleased) {
                entry.endRead();
            }
            if (!secondReleased) {
                entry.endRead();
            }
        }
    }

    @Test
    void tryBeginReadSpinsAtMaxReaderCountUntilAReaderReleases() throws Exception {
        final AbstractOffHeapCache.Entry<byte[]> entry = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 60_000, 60_000, true);
        final Field rwStateField = AbstractOffHeapCache.Entry.class.getDeclaredField("rwState");
        rwStateField.setAccessible(true);
        final int readerMask = (1 << 30) - 1;
        rwStateField.setInt(entry, readerMask);

        final FutureTask<Boolean> readerTask = new FutureTask<>(() -> {
            if (entry.tryBeginRead()) {
                entry.endRead();
                return true;
            }
            return false;
        });
        final Thread reader = new Thread(readerTask, "entry-max-reader-spinner");
        reader.setDaemon(true);
        reader.start();
        try {
            awaitCondition("reader spinning in tryBeginRead at reader-count saturation", () -> Arrays.stream(reader.getStackTrace())
                    .anyMatch(f -> "tryBeginRead".equals(f.getMethodName()) || "onSpinWait".equals(f.getMethodName())));
            entry.endRead();
            assertTrue(readerTask.get(5, TimeUnit.SECONDS));
            assertEquals(readerMask - 1, rwStateField.getInt(entry));
        } finally {
            rwStateField.setInt(entry, 0);
            reader.join(5_000L);
        }
    }

    @Test
    void concurrentReaderAndWriterContentionAndFreedRacePreserveRwState() throws Exception {
        final Field rwStateField = AbstractOffHeapCache.Entry.class.getDeclaredField("rwState");
        rwStateField.setAccessible(true);

        // Exercise lockWrite() CAS retries against concurrent shared readers.
        final AbstractOffHeapCache.Entry<byte[]> contended = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 60_000, 60_000, true);
        final AtomicBoolean stop = new AtomicBoolean();
        final CountDownLatch readersStarted = new CountDownLatch(2);
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final List<Future<?>> readers = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                readers.add(pool.submit(() -> {
                    readersStarted.countDown();
                    while (!stop.get()) {
                        if (contended.tryBeginRead()) {
                            contended.endRead();
                        }
                    }
                }));
            }
            assertTrue(readersStarted.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < 2_000; i++) {
                synchronized (contended) {
                    contended.lockWrite();
                    contended.unlockWrite();
                }
            }
            stop.set(true);
            for (final Future<?> reader : readers) {
                reader.get(5, TimeUnit.SECONDS);
            }
            assertEquals(0, rwStateField.getInt(contended));

            // Exercise the post-CAS freed recheck in tryBeginRead() and verify no read hold leaks.
            final int rounds = 2_000;
            final AtomicReference<AbstractOffHeapCache.Entry<byte[]>> current = new AtomicReference<>();
            final AtomicInteger activeRound = new AtomicInteger(-1);
            final AtomicInteger finishedRound = new AtomicInteger(-1);
            final Future<?> racer = pool.submit(() -> {
                for (int r = 0; r < rounds; r++) {
                    AbstractOffHeapCache.Entry<byte[]> e;
                    while ((e = current.get()) == null && !Thread.currentThread().isInterrupted()) {
                        Thread.onSpinWait();
                    }
                    if (e == null) {
                        return;
                    }
                    activeRound.set(r);
                    while (e.tryBeginRead()) {
                        e.endRead();
                    }
                    current.set(null);
                    finishedRound.set(r);
                }
            });
            for (int r = 0; r < rounds; r++) {
                final AbstractOffHeapCache.Entry<byte[]> e = new AbstractOffHeapCache.Entry<>(N.typeOf(byte[].class), 1, 60_000, 60_000, true);
                current.set(e);
                while (activeRound.get() < r) {
                    Thread.onSpinWait();
                }
                e.freed = true;
                while (finishedRound.get() < r) {
                    Thread.onSpinWait();
                }
                assertEquals(0, rwStateField.getInt(e), "post-CAS freed rejection must release its read hold");
            }
            racer.get(5, TimeUnit.SECONDS);
        } finally {
            stop.set(true);
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** Concurrent shared readers must never move {@code ActivityPrint.lastAccessTime} backwards. */
    @Test
    void concurrentReadsKeepLastAccessTimeMonotonic() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        final AtomicBoolean stop = new AtomicBoolean();
        final List<Thread> readers = new ArrayList<>();
        try {
            assertTrue(cache.put("hot", new byte[] { 1, 2, 3 }));
            final var activity = entriesOf(cache).get("hot").activityPrint;
            final AtomicBoolean regressed = new AtomicBoolean();
            final AtomicReference<Throwable> workerFailure = new AtomicReference<>();
            final AtomicLong totalReads = new AtomicLong();
            final CountDownLatch allStarted = new CountDownLatch(4);
            for (int i = 0; i < 4; i++) {
                final Thread t = new Thread(() -> {
                    allStarted.countDown();
                    try {
                        while (!stop.get()) {
                            assertArrayEquals(new byte[] { 1, 2, 3 }, cache.getOrNull("hot"));
                            totalReads.incrementAndGet();
                        }
                    } catch (final Throwable failure) {
                        workerFailure.compareAndSet(null, failure);
                    }
                });
                readers.add(t);
                t.start();
            }

            assertTrue(allStarted.await(5, TimeUnit.SECONDS));
            long prev = activity.getLastAccessTime();
            final long start = System.nanoTime();
            final long minEnd = start + TimeUnit.MILLISECONDS.toNanos(50);
            final long maxEnd = start + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < maxEnd && (System.nanoTime() < minEnd || totalReads.get() <= 100L)) {
                final long current = activity.getLastAccessTime();
                if (current < prev) {
                    regressed.set(true);
                    break;
                }
                prev = current;
                Thread.onSpinWait();
            }

            stop.set(true);
            for (final Thread t : readers) {
                t.join(5_000);
                assertFalse(t.isAlive(), "reader thread must terminate promptly");
            }
            assertNull(workerFailure.get(), () -> "worker failed: " + workerFailure.get());
            assertTrue(totalReads.get() > 100L, "expected meaningful concurrent read activity, got " + totalReads.get());
            assertFalse(regressed.get(), "lastAccessTime must never move backwards under concurrent reads");
        } finally {
            stop.set(true);
            for (final Thread t : readers) {
                t.join(5_000);
            }
            cache.close();
        }
    }

    /**
     * Regression: {@code Entry.touch()} must NOT synchronize on the exposed {@code ActivityPrint}
     * passed to {@code testerForLoadingItemFromDiskToMemory}. Holding {@code activityPrint}'s
     * monitor while calling {@code remove(key)} must never deadlock with a concurrent reader's
     * {@code touch()} running under the shared read hold.
     */
    @Test
    void holdingActivityPrintMonitorDuringRemoveDoesNotDeadlockWithConcurrentTouch() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CountDownLatch readerInStore = new CountDownLatch(1);
        final CountDownLatch releaseReader = new CountDownLatch(1);
        final AtomicBoolean firstRead = new AtomicBoolean(true);
        final OffHeapStore<String> store = new OffHeapStore<>() {
            @Override
            public boolean put(final String key, final byte[] bytes) {
                backing.put(key, bytes.clone());
                return true;
            }

            @Override
            public byte[] get(final String key) {
                if (firstRead.compareAndSet(true, false)) {
                    readerInStore.countDown();
                    try {
                        releaseReader.await(5, TimeUnit.SECONDS);
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                final byte[] v = backing.get(key);
                return v == null ? null : v.clone();
            }

            @Override
            public boolean remove(final String key) {
                return backing.remove(key) != null;
            }

            @Override
            public void close() {
                backing.clear();
            }
        };

        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((k, v, size) -> 2)
                .build();
        Thread readerThread = null;
        Thread removerThread = null;
        try {
            assertTrue(cache.put("k", new byte[] { 7 }));
            final var entry = entriesOf(cache).get("k");
            // Age lastAccessTime so touch() definitely enters its millisecond-advance slow path.
            setActivityTime(entry.activityPrint, "lastAccessTime", System.currentTimeMillis() - 10_000L);

            final FutureTask<byte[]> reader = new FutureTask<>(() -> cache.getOrNull("k"));
            readerThread = new Thread(reader);
            readerThread.setDaemon(true);
            readerThread.start();
            assertTrue(readerInStore.await(5, TimeUnit.SECONDS));

            // Hold the exposed ActivityPrint monitor while removing the same key (waits on entry.lockWrite()).
            final CountDownLatch removerHoldingActivityMonitor = new CountDownLatch(1);
            removerThread = new Thread(() -> {
                synchronized (entry.activityPrint) {
                    removerHoldingActivityMonitor.countDown();
                    cache.remove("k");
                }
            });
            removerThread.setDaemon(true);
            removerThread.start();
            assertTrue(removerHoldingActivityMonitor.await(5, TimeUnit.SECONDS));
            final Thread observedRemover = removerThread;
            awaitCondition("remover waiting for reader to release shared hold",
                    () -> observedRemover.getState() == Thread.State.WAITING || observedRemover.getState() == Thread.State.BLOCKED);

            // Release the reader: it now runs entry.touch() while remover holds synchronized(entry.activityPrint).
            releaseReader.countDown();

            assertArrayEquals(new byte[] { 7 }, reader.get(5, TimeUnit.SECONDS));
            readerThread.join(5_000);
            removerThread.join(5_000);
            assertFalse(readerThread.isAlive(), "reader must complete without deadlocking against Entry.touch()");
            assertFalse(removerThread.isAlive(), "remover must complete without deadlocking against Entry.touch()");
            assertFalse(cache.containsKey("k"));
        } finally {
            releaseReader.countDown();
            if (readerThread != null && readerThread.isAlive()) {
                readerThread.interrupt();
                readerThread.join(250);
            }
            if (removerThread != null && removerThread.isAlive()) {
                removerThread.interrupt();
                removerThread.join(250);
            }
            // Only close when no worker still holds lifecycleLock.readLock(); otherwise a regressed
            // deadlock would block indefinitely in cache.close() and hang the suite instead of failing.
            // Also detach the JVM shutdown hook on the deadlocked path so JVM exit does not hang in close().
            if ((readerThread == null || !readerThread.isAlive()) && (removerThread == null || !removerThread.isAlive())) {
                cache.close();
            } else {
                try {
                    final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
                    hookField.setAccessible(true);
                    final Thread hook = (Thread) hookField.get(cache);
                    if (hook != null) {
                        Runtime.getRuntime().removeShutdownHook(hook);
                        hookField.set(cache, null);
                    }
                } catch (final IllegalStateException ignored) {
                    // JVM is already shutting down; preserve the primary test failure.
                }
            }
        }
    }

    // Fixtures

    /**
     * An OffHeapCache subclass whose next {@link #recordFreeAccounting(Entry, FreeCause)} call, once
     * armed, parks the calling thread right after the old entry is retired (with no entry lock held).
     */
    private static final class ParkingFreeOffHeapCache<K, V> extends OffHeapCache<K, V> {
        final CountDownLatch parked = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private volatile boolean armed;

        ParkingFreeOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, DEFAULT_VACATING_FACTOR, null, null, null, false, null, null);
        }

        void parkNextFree() {
            armed = true;
        }

        @Override
        void recordFreeAccounting(final Entry<V> entry, final FreeCause cause) {
            if (armed) {
                armed = false;
                parked.countDown();
                try {
                    assertTrue(release.await(5, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            super.recordFreeAccounting(entry, cause);
        }
    }
}
