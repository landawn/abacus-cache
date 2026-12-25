/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import static com.landawn.abacus.cache.OffHeapTestKeys.ThrowingHashKey;
import static com.landawn.abacus.cache.OffHeapTestStores.newRemoveFailingStore;
import static com.landawn.abacus.cache.OffHeapTestSupport.FailingReclamationBitSet;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.installFailingReclamation;
import static com.landawn.abacus.cache.OffHeapTestSupport.runMaintenance;
import static com.landawn.abacus.cache.OffHeapTestSupport.setActivityTime;
import static com.landawn.abacus.cache.OffHeapTestSupport.setEntryActivityPrint;
import static com.landawn.abacus.cache.OffHeapTestSupport.totalOccupiedSlots;
import static com.landawn.abacus.cache.OffHeapTestSupport.vacatingGateOf;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.pool.ActivityPrint;

/** TTL and idle expiration on access and during maintenance. */
class OffHeapCacheExpirationTest {

    // Lazy expiry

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

    /**
     * Idle-time expiry (as opposed to TTL expiry, which every other expiry test uses): an entry
     * whose {@code maxIdleTime} elapses without an access reads as absent, is removed lazily, and
     * is counted as an eviction.
     */
    @Test
    void idleTimeExpiryLazyOnAccess() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }, 0, 150));
            setActivityTime(entriesOf(cache).get("k").activityPrint, "lastAccessTime", System.currentTimeMillis() - 1_000);

            assertNull(cache.getOrNull("k"), "an entry idle past maxIdleTime must read as absent");
            assertEquals(0, cache.size(), "the lazily expired entry must be removed");
            assertEquals(1L, cache.stats().evictionCount(), "lazy expiry must be counted as an eviction");
        } finally {
            cache.close();
        }
    }

    @Test
    void rejectedExpiringPutDoesNotStartSweepsOfPermanentEntries() throws Exception {
        final HeapOffHeapCache cache = new HeapOffHeapCache(mock(Logger.class));
        try {
            assertTrue(cache.put("permanent", new byte[1], 0, 0));
            final AbstractOffHeapCache.Entry<byte[]> permanent = entriesOf(cache).get("permanent");
            final ActivityPrint activity = Mockito.spy(permanent.activityPrint);
            setEntryActivityPrint(permanent, activity);

            assertFalse(cache.put("oversized", new byte[AbstractOffHeapCache.SEGMENT_SIZE + 1], 1_000L, 0));
            runMaintenance(cache);
            Mockito.verifyNoInteractions(activity);

            assertTrue(cache.put("temporary", new byte[1], 1_000L, 0));
            setActivityTime(entriesOf(cache).get("temporary").activityPrint, "createdTime", 0L);
            runMaintenance(cache);
            assertEquals(1, cache.size());
            assertTrue(cache.containsKey("permanent"));
            assertEquals(1, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }

    // Periodic maintenance

    /**
     * The periodic maintenance sweep (evictDelay &gt; 0) must remove an expired entry, count it as
     * an eviction, and reclaim its segment — without any intervening {@code get}.
     */
    @Test
    void maintenanceSweepRemovesExpiredEntries() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(100).build();
        try {
            assertTrue(cache.put("k", new byte[] { 1, 2, 3 }, 150, 0));

            awaitCondition("maintenance to reclaim the expired entry's segment", () -> cache.stats().occupiedSlots().isEmpty());

            assertEquals(0, cache.size(), "the maintenance sweep must remove the expired entry without a get");
            assertEquals(1L, cache.stats().evictionCount());
            assertEquals(0, totalOccupiedSlots(cache.stats()), "the sweep must reclaim the expired entry's slots");
        } finally {
            cache.close();
        }
    }

    /** A sweep must recheck idle expiry after an in-flight read releases the entry monitor. */
    @Test
    void maintenancePreservesEntryRefreshedWhileWaitingForItsMonitor() throws Exception {
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        final AtomicReference<Thread> maintenanceThread = new AtomicReference<>();
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).build();

        try {
            assertTrue(cache.put("key", new byte[] { 9 }, 0L, 60_000L));
            final AbstractOffHeapCache.Entry<byte[]> entry = entriesOf(cache).get("key");
            final Method maintenance = AbstractOffHeapCache.class.getDeclaredMethod("runMaintenance");
            maintenance.setAccessible(true);
            final Future<?> sweep;

            synchronized (entry) {
                setActivityTime(entry.activityPrint, "lastAccessTime", 0L);
                sweep = executor.submit(() -> {
                    maintenanceThread.set(Thread.currentThread());
                    maintenance.invoke(cache);
                    return null;
                });

                awaitCondition("maintenance waiting to retire the expired entry",
                        () -> maintenanceThread.get() != null && maintenanceThread.get().getState() == Thread.State.BLOCKED);

                assertNotNull(maintenanceThread.get());
                assertEquals(Thread.State.BLOCKED, maintenanceThread.get().getState(), "maintenance must be waiting to retire the expired candidate");
                // Complete an access already holding the monitor while maintenance waited.
                entry.touch();
            }

            sweep.get(5, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 9 }, cache.getOrNull("key"));
            assertEquals(1, cache.size());
            assertEquals(0L, cache.stats().evictionCount(), "a refreshed entry must not count as an eviction");
            assertEquals(1, totalOccupiedSlots(cache.stats()));
        } finally {
            executor.shutdownNow();
            cache.close();
        }
    }

    /**
     * An {@link Error} from the store's {@code remove} must leave an expired disk entry live and mapped,
     * so a later maintenance pass retries the removal. The entry used to be marked freed before the
     * store call: the Error then aborted the removal's {@code compute}, stranding a freed entry that
     * size() still counted, every later sweep skipped, and whose store bytes were never removed.
     */
    @Test
    void maintenanceRetriesExpiredDiskEntryAfterStoreRemoveError() throws Exception {
        final Map<String, byte[]> stored = new ConcurrentHashMap<>();
        final AtomicInteger failingRemoves = new AtomicInteger(1);
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(50)
                .offHeapStore(newRemoveFailingStore(stored, failingRemoves, new AssertionError("forced store remove failure")))
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("k", new byte[] { 1 }, 200, 0));

            // size() is decremented before the two eviction counters. Wait for the last
            // update so the assertions cannot sample a removal still in progress.
            awaitCondition("maintenance to finish accounting for the disk eviction", () -> cache.stats().evictionCountFromDisk() >= 1);

            assertEquals(0, failingRemoves.get(), "the first removal attempt must have failed");
            assertEquals(0, cache.size(), "a later pass must retry and complete the removal");
            assertFalse(stored.containsKey("k"), "the retried removal must delete the store bytes");

            final OffHeapCacheStats stats = cache.stats();
            assertEquals(0L, stats.sizeOnDisk());
            assertEquals(0L, stats.dataSizeOnDisk());
            assertEquals(1L, stats.evictionCount());
            assertEquals(1L, stats.evictionCountFromDisk());
        } finally {
            cache.close();
        }
    }

    /**
     * Failed removals must leave the affected entries retryable. A pass still sweeps the
     * remaining expired entries and reports the first failure with the total failure count.
     */
    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    void maintenancePassSweepsPastEntriesItCannotRemove(final int failures) throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        final List<ThrowingHashKey> poisoned = new ArrayList<>();
        try {
            for (int i = 0; i < failures; i++) {
                final ThrowingHashKey key = new ThrowingHashKey();
                poisoned.add(key);
                assertTrue(cache.put(key, new byte[] { 1 }));
            }

            for (int i = 0; i < 32; i++) {
                assertTrue(cache.put("k" + i, new byte[] { 2 }));
            }

            final ConcurrentHashMap<Object, AbstractOffHeapCache.Entry<byte[]>> entries = entriesOf(cache);
            final List<Object> order = new ArrayList<>(entries.keySet());
            assertFalse(poisoned.contains(order.getLast()), "a removable entry must follow the failing keys");
            final Object firstFailingKey = order.stream().filter(poisoned::contains).findFirst().orElseThrow();

            for (final AbstractOffHeapCache.Entry<byte[]> entry : entries.values()) {
                setActivityTime(entry.activityPrint, "createdTime", 0L);
            }

            final IllegalStateException first = new IllegalStateException("first hashCode failure");
            for (final ThrowingHashKey key : poisoned) {
                key.throwOnNextHashCalls(Integer.MAX_VALUE, key == firstFailingKey ? first : new IllegalStateException("later hashCode failure"));
            }
            runMaintenance(cache);

            assertEquals(failures, cache.size(), "every other expired entry must be swept");
            assertEquals(32L, cache.stats().evictionCount());
            verify(logger).warn(
                    eq(failures + " expired off-heap cache entries could not be removed; a later maintenance or vacate pass, or a read of the key, will retry"),
                    eq(first));

            poisoned.forEach(key -> key.throwOnNextHashCalls(0, null));
            runMaintenance(cache);

            assertEquals(0, cache.size(), "the next pass must retry the entry it could not remove");
            assertEquals(32L + failures, cache.stats().evictionCount());
            assertTrue(cache.stats().occupiedSlots().isEmpty(), "the pass must reclaim the emptied segment");
        } finally {
            poisoned.forEach(key -> key.throwOnNextHashCalls(0, null));
            cache.close();
        }
    }

    /**
     * A maintenance pass whose sweep hits an {@link Error} (here a key's {@code hashCode} throwing
     * inside the removal's {@code compute}) must be logged and retried on the next cycle:
     * {@code scheduleWithFixedDelay} permanently suppresses every future run when a throwable
     * escapes the task. The expired entry must still be swept by a later pass.
     */
    @Test
    void maintenancePassSurvivesErrorAndKeepsSweeping() throws Exception {
        assertMaintenancePassSurvivesAndKeepsSweeping(new AssertionError("forced hashCode failure"));
    }

    /**
     * Maintenance must survive a checked exception thrown without being declared. It is neither a {@link RuntimeException} nor an {@link Error}, so a
     * catch limited to those two would still let it escape and cancel every future maintenance run.
     */
    @Test
    void maintenancePassSurvivesUndeclaredCheckedExceptionAndKeepsSweeping() throws Exception {
        assertMaintenancePassSurvivesAndKeepsSweeping(new IOException("forced hashCode failure"));
    }

    // Background failure reporting

    @Test
    void failedMaintenanceDiagnosticsDoNotCancelSubsequentPasses() throws Exception {
        final Logger logger = mock(Logger.class);
        doThrow(new IllegalStateException("logging unavailable")).when(logger).warn(anyString(), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        try {
            assertTrue(cache.put("occupant", new byte[1]));
            cache.remove("occupant");
            installFailingReclamation(cache).armed = true;
            // Any exception escaping this task cancels scheduleWithFixedDelay permanently.
            runMaintenance(cache);
            verify(logger).warn(startsWith("Off-heap cache maintenance pass failed"), isA(OutOfMemoryError.class));
            assertFalse(cache.stats().occupiedSlots().isEmpty());
            runMaintenance(cache);
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "true,false", "true,true" })
    void maintenanceLoggerErrorCannotCreateOrReplaceAPassFailure(final boolean failPass, final boolean failSuppression) throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("expiring")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final AssertionError diagnostic = new AssertionError("appender failed");
        doThrow(diagnostic).when(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger, store, (key, value, size) -> "memory".equals(key) ? 1 : 2);
        try {
            assertTrue(cache.put("memory", new byte[] { 1 }));
            cache.remove("memory");
            assertTrue(cache.put("expiring", new byte[] { 2 }));
            setActivityTime(entriesOf(cache).get("expiring").activityPrint, "createdTime", 0L);
            if (failPass) {
                installFailingReclamation(cache).armed = true;
            }

            if (failSuppression) {
                // Simulate the allocation failure in addSuppressed without exhausting the test JVM.
                try (MockedStatic<CacheCleanup> cleanup = Mockito.mockStatic(CacheCleanup.class, Mockito.CALLS_REAL_METHODS)) {
                    cleanup.when(() -> CacheCleanup.suppressOnce(isA(OutOfMemoryError.class), eq(diagnostic)))
                            .thenThrow(new OutOfMemoryError("cannot attach diagnostic"));
                    runMaintenance(cache);
                    cleanup.verify(() -> CacheCleanup.suppressOnce(isA(OutOfMemoryError.class), eq(diagnostic)));
                }
            } else {
                runMaintenance(cache);
            }
            verify(logger).warn(startsWith("Failed to remove"), any(Throwable.class));
            verify(logger, times(0)).warn(startsWith("Off-heap cache maintenance pass failed"), eq(diagnostic));
            if (failPass) {
                final var failure = org.mockito.ArgumentCaptor.forClass(Throwable.class);
                verify(logger).warn(startsWith("Off-heap cache maintenance pass failed"), failure.capture());
                org.junit.jupiter.api.Assertions.assertInstanceOf(OutOfMemoryError.class, failure.getValue());
                assertEquals("forced reclamation failure", failure.getValue().getMessage());
                assertEquals(failSuppression ? List.of() : List.of(diagnostic), List.of(failure.getValue().getSuppressed()));
            }
            runMaintenance(cache);
            assertTrue(cache.stats().occupiedSlots().isEmpty());
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void failedReclamationInABackgroundPassIsLoggedAndTheNextPassCanRecover(final boolean vacatePass) throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        try {
            assertTrue(cache.put("occupant", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
            final FailingReclamationBitSet failing = installFailingReclamation(cache);

            if (vacatePass) {
                failing.armed = true;
                assertFalse(cache.put("no-room", new byte[AbstractOffHeapCache.SEGMENT_SIZE]));
                verify(logger, timeout(5_000)).warn(startsWith("Off-heap cache vacate pass failed"), isA(OutOfMemoryError.class));
                final AtomicBoolean gate = vacatingGateOf(cache);
                awaitCondition("vacate gate released after failed reclamation", () -> !gate.get());
            } else {
                cache.remove("occupant");
                failing.armed = true;
                runMaintenance(cache);
                verify(logger).warn(startsWith("Off-heap cache maintenance pass failed"), isA(OutOfMemoryError.class));
            }

            assertFalse(cache.stats().occupiedSlots().isEmpty(), "the empty segment is still dedicated after the failed pass");
            runMaintenance(cache);
            assertTrue(cache.stats().occupiedSlots().isEmpty());
            assertTrue(cache.put("different-class", new byte[64]));
        } finally {
            cache.close();
        }
    }

    // Fixtures

    private static void assertMaintenancePassSurvivesAndKeepsSweeping(final Throwable failure) throws InterruptedException {
        final OffHeapCache<ThrowingHashKey, byte[]> cache = OffHeapCache.<ThrowingHashKey, byte[]> builder().capacityInMB(1).evictDelay(50).build();
        try {
            final ThrowingHashKey key = new ThrowingHashKey();
            // Long enough that no pass can sweep the entry before the failure is armed.
            assertTrue(cache.put(key, new byte[] { 1 }, 200, 0));

            // A pass hashes only an expired entry: the next hashCode call comes from the sweep's
            // removeIfCurrent -> entries.computeIfPresent.
            key.throwOnNextHashCalls(1, failure);

            awaitCondition("maintenance to record the eviction", () -> cache.stats().evictionCount() >= 1);

            assertEquals(0, key.remainingFailures(), "a maintenance pass must have hit the armed failure");
            assertEquals(0, cache.size(), "the maintenance task must survive the failure and sweep the expired entry on a later pass");
            assertEquals(1L, cache.stats().evictionCount());
        } finally {
            cache.close();
        }
    }
}
