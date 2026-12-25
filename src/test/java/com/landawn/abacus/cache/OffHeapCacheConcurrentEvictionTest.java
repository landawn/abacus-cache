/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestKeys.HashedKey;
import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.vacatingGateOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.pool.ActivityPrint;

/**
 * Races between the vacate pass's second (eviction) pass and concurrent reads and writes. The pass
 * iterates the index in bin order, so {@link HashedKey}s with small fixed hash codes fix the order in
 * which it reaches them, and a key can park the pass inside its removal, between the pass's access-time
 * check and the key's lock.
 */
class OffHeapCacheConcurrentEvictionTest {

    // Snapshot changes

    @Test
    void smallerCandidateSnapshotDoesNotEvictLiveValuesAfterEnoughEntriesExpired() throws Exception {
        // The sample includes entries removed before the snapshot. With one
        // expired and one live entry the actual 20% target is already satisfied.
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, 0.2f, null, null, null, false,
                null, null) {
            @Override
            long memoryEntryCount() {
                return 20;
            }
        };
        try {
            assertTrue(cache.put("live", new byte[64]));
            assertTrue(cache.put("expired", new byte[64], 60_000, 0));
            setActivityTime(entriesOf(cache).get("expired").activityPrint, "createdTime", 0);
            assertFalse(cache.put("no-room", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            final AtomicBoolean gate = vacatingGateOf(cache);
            awaitCondition("eviction with a smaller candidate snapshot", () -> !gate.get());
            assertEquals(1L, cache.stats().evictionCount());
            assertEquals(1, cache.size());
            assertArrayEquals(new byte[64], cache.getOrNull("live"));
        } finally {
            cache.close();
        }
    }

    @Test
    void candidateSnapshotGrowsWhenMemoryEntriesArriveAfterTheSizeSample() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final CountDownLatch sampled = new CountDownLatch(1);
        final CountDownLatch inserted = new CountDownLatch(1);
        final AtomicBoolean pause = new AtomicBoolean();
        final OffHeapCache<String, byte[]> cache = new OffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, 0.01f, null, null,
                newInMemoryStore(backing), false, null, (key, value, size) -> "disk".equals(key) ? 2 : 1) {
            @Override
            long memoryEntryCount() {
                final long estimate = super.memoryEntryCount();
                if (pause.compareAndSet(true, false)) {
                    sampled.countDown();
                    try {
                        assertTrue(inserted.await(5, TimeUnit.SECONDS));
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                }
                return estimate;
            }
        };

        try {
            assertTrue(cache.put("oldest", new byte[64]));
            setActivityTime(entriesOf(cache).get("oldest").activityPrint, "lastAccessTime", System.currentTimeMillis() - 20_000);
            assertTrue(cache.put("disk", new byte[] { 1 }));
            pause.set(true);
            assertFalse(cache.put("no-room", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            assertTrue(sampled.await(5, TimeUnit.SECONDS));

            for (int i = 0; i < 20; i++) {
                assertTrue(cache.put("new-" + i, new byte[64]));
            }
            inserted.countDown();
            final AtomicBoolean gate = vacatingGateOf(cache);
            awaitCondition("eviction with the larger candidate snapshot", () -> !gate.get());

            assertFalse(cache.containsKey("oldest"));
            assertArrayEquals(new byte[] { 1 }, cache.getOrNull("disk"));
            for (int i = 0; i < 20; i++) {
                assertTrue(cache.containsKey("new-" + i));
            }
            assertEquals(1L, cache.stats().evictionCount());
        } finally {
            inserted.countDown();
            cache.close();
        }
    }

    // Access times and replacement

    @Test
    void anEntryReadJustBeforeThePassEvictsItIsSpared() throws Exception {
        final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        final HashedKey first = new HashedKey(0);

        try {
            // 128 8192-byte entries fill the 1 MB segment; 20% of 128 is 25. Key i was last read (128 - i)
            // seconds ago, so the least recently accessed key is also the first one the pass reaches.
            final long now = System.currentTimeMillis();
            for (int i = 0; i < 128; i++) {
                final HashedKey key = i == 0 ? first : new HashedKey(i);
                assertTrue(cache.put(key, new byte[8192]));
                setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L);
            }

            first.parkNextHashByAThreadOtherThan(Thread.currentThread());
            assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            assertTrue(first.parked.await(5, TimeUnit.SECONDS), "the pass must reach its first victim");
            assertNotNull(cache.getOrNull(first), "the victim is still readable before the pass takes its lock");
            first.release.countDown();

            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());
            assertTrue(cache.containsKey(first), "an entry read before its eviction took effect must be spared");
            assertEquals(24L, cache.stats().evictionCount(), "the spared victim is not replaced by a more recently accessed entry");
        } finally {
            first.release.countDown();
            cache.close();
        }
    }

    /**
     * With vacatingFactor 1 every candidate is a victim. A same-key replacement installed after the
     * first pass is not a candidate and must survive the second.
     */
    @Test
    void aReplacementWrittenAfterTheFirstPassIsNotEvicted() throws Exception {
        final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(1f).build();
        final HashedKey first = new HashedKey(0);

        try {
            final HashedKey[] keys = new HashedKey[128];
            final long longAgo = System.currentTimeMillis() - 10_000L;
            for (int i = 0; i < 128; i++) {
                keys[i] = i == 0 ? first : new HashedKey(i);
                assertTrue(cache.put(keys[i], new byte[8192]));
                setActivityTime(entriesOf(cache).get(keys[i]).activityPrint, "lastAccessTime", longAgo);
            }

            first.parkNextHashByAThreadOtherThan(Thread.currentThread());
            assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            assertTrue(first.parked.await(5, TimeUnit.SECONDS), "the pass must finish its first pass and reach its first victim");

            cache.remove(keys[50]); // makes room for the replacement
            final byte[] replacement = new byte[8192];
            replacement[0] = 42;
            assertTrue(cache.put(keys[100], replacement));
            first.release.countDown();

            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());
            assertArrayEquals(replacement, cache.getOrNull(keys[100]), "a value written after the pass selected its victims must survive it");
            assertFalse(cache.containsKey(keys[99]), "the candidates themselves are all evicted");
        } finally {
            first.release.countDown();
            cache.close();
        }
    }

    /**
     * A read that lands in the same millisecond as the victim's previous access leaves its access
     * time unchanged; it must still spare the victim (the clock's resolution must not decide).
     */
    @Test
    void aReadInTheSameMillisecondAsTheVictimsLastAccessStillSparesIt() throws Exception {
        final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        final HashedKey victim = new HashedKey(0);

        try {
            final long now = System.currentTimeMillis();
            final long victimAccessTime = now - 129_000L;
            for (int i = 0; i < 128; i++) {
                final HashedKey key = i == 0 ? victim : new HashedKey(i);
                assertTrue(cache.put(key, new byte[8192]));
                setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L - (i == 0 ? 1_000L : 0L));
            }

            victim.parkNextHashByAThreadOtherThan(Thread.currentThread());
            assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            assertTrue(victim.parked.await(5, TimeUnit.SECONDS), "the pass must reach the victim's removal");
            assertNotNull(cache.getOrNull(victim));
            // As if the read had landed in the millisecond of the victim's previous access.
            setActivityTime(entriesOf(cache).get(victim).activityPrint, "lastAccessTime", victimAccessTime);
            victim.release.countDown();

            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());
            assertTrue(cache.containsKey(victim), "a victim read before its eviction took effect must be spared, whatever its timestamp");
        } finally {
            victim.release.countDown();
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

    /** A read of a victim whose access count has saturated still spares it: its access time changed. */
    @Test
    void aReadOfAVictimWithASaturatedAccessCountStillSparesIt() throws Exception {
        final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        final HashedKey victim = new HashedKey(0);

        try {
            final long now = System.currentTimeMillis();
            for (int i = 0; i < 128; i++) {
                final HashedKey key = i == 0 ? victim : new HashedKey(i);
                assertTrue(cache.put(key, new byte[8192]));
                setActivityTime(entriesOf(cache).get(key).activityPrint, "lastAccessTime", now - (128 - i) * 1_000L);
            }
            final Field accessCount = ActivityPrint.class.getDeclaredField("accessCount");
            accessCount.setAccessible(true);
            accessCount.setInt(entriesOf(cache).get(victim).activityPrint, Integer.MAX_VALUE); // reads no longer change it

            victim.parkNextHashByAThreadOtherThan(Thread.currentThread());
            assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            assertTrue(victim.parked.await(5, TimeUnit.SECONDS), "the pass must reach the victim's removal");
            assertNotNull(cache.getOrNull(victim));
            assertEquals(Integer.MAX_VALUE, entriesOf(cache).get(victim).activityPrint.getAccessCount());
            victim.release.countDown();

            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());
            assertTrue(cache.containsKey(victim), "a victim read before its eviction took effect must be spared");
        } finally {
            victim.release.countDown();
            cache.close();
        }
    }

    /**
     * A put whose entry was created before the pass's snapshot but published after it carries an access
     * time older than the cutoff. It is not one of the pass's candidates and must not be evicted.
     */
    @Test
    void aReplacementPublishedAfterTheSnapshotWithAnOldTimestampIsNotEvicted() throws Exception {
        final OffHeapCache<HashedKey, byte[]> cache = OffHeapCache.<HashedKey, byte[]> builder().capacityInMB(1).evictDelay(0).vacatingFactor(0.2f).build();
        final HashedKey[] keys = new HashedKey[128];

        try {
            // Key i was last read (i + 1) seconds ago: the 25 oldest, keys 103..127, are the victims,
            // and an index-order pass reaches key 103 first.
            final long now = System.currentTimeMillis();
            for (int i = 0; i < 128; i++) {
                keys[i] = new HashedKey(i);
                assertTrue(cache.put(keys[i], new byte[8192]));
                setActivityTime(entriesOf(cache).get(keys[i]).activityPrint, "lastAccessTime", now - (i + 1) * 1_000L);
            }

            keys[103].parkNextHashByAThreadOtherThan(Thread.currentThread());
            assertFalse(cache.put(new HashedKey(1_000), new byte[8192]), "the segment is full: this put fails and schedules a vacate");
            assertTrue(keys[103].parked.await(5, TimeUnit.SECONDS), "the pass must reach a victim's removal");

            cache.remove(keys[0]); // makes room for the replacement
            final byte[] replacement = new byte[8192];
            replacement[0] = 42;
            assertTrue(cache.put(keys[110], replacement));
            // As if the replacement's entry had been created (and timestamped) before the snapshot.
            setActivityTime(entriesOf(cache).get(keys[110]).activityPrint, "lastAccessTime", now - 500_000L);
            keys[103].release.countDown();

            final AtomicBoolean vacating = vacatingGateOf(cache);
            awaitCondition("vacate pass finished", () -> !vacating.get());
            assertArrayEquals(replacement, cache.getOrNull(keys[110]), "a value published after the snapshot is not a candidate");
        } finally {
            keys[103].release.countDown();
            cache.close();
        }
    }
}
