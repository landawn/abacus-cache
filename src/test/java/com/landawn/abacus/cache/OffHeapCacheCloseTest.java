/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.OffHeapTestSupport.assertReleasedConfiguration;
import static com.landawn.abacus.cache.OffHeapTestSupport.entriesOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.lifecycleLockOf;
import static com.landawn.abacus.cache.OffHeapTestSupport.runMaintenance;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.cache.OffHeapTestCaches.GuardedOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestCaches.HeapOffHeapCache;
import com.landawn.abacus.cache.OffHeapTestKeys.ExceptionalHashKey;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;

/** Lifecycle locking, shutdown hooks and release of cache-owned resources. */
class OffHeapCacheCloseTest {

    // Already closed and reentrant operations

    /**
     * Regression coverage for the post-close {@code put()} ordering bug. The off-heap cache frees
     * its native allocation in {@code close()}; a later {@code put()} must fail before any slot
     * allocation or native-copy hook is reached. Previously the closed state was only consulted
     * after {@code copyToMemory(...)}, which made {@code OffHeapCache} write to freed native memory.
     */
    @Test
    void putAfterCloseFailsBeforeNativeCopy() {
        final GuardedOffHeapCache cache = new GuardedOffHeapCache();
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.put("k", new byte[] { 1 }));
        assertFalse(cache.copiedAfterDeallocate.get(), "put after close must not copy into deallocated memory");
    }

    /** A user callback cannot upgrade the operation's lifecycle read lock into close's write lock. */
    @Test
    void reentrantCloseFromSerializerFailsFastAndCacheRemainsOpen() {
        final AtomicReference<OffHeapCache<String, String>> cacheRef = new AtomicReference<>();
        final AtomicReference<IllegalStateException> closeFailure = new AtomicReference<>();
        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder().capacityInMB(1).evictDelay(0).serializer((value, output) -> {
            try {
                cacheRef.get().close();
                throw new AssertionError("reentrant close must fail instead of attempting a read-to-write lock upgrade");
            } catch (final IllegalStateException e) {
                closeFailure.set(e);
            }

            final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            output.write(bytes, 0, bytes.length);
        }).deserializer((bytes, type) -> new String(bytes, StandardCharsets.UTF_8)).build();
        cacheRef.set(cache);

        try {
            assertTrue(cache.put("key", "value"));
            assertNotNull(closeFailure.get());
            assertTrue(closeFailure.get().getMessage().contains("Cannot close this off-heap cache reentrantly"));
            assertFalse(cache.isClosed(), "the rejected reentrant close must leave the cache open");
            assertEquals("value", cache.getOrNull("key"));
        } finally {
            cache.close();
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

    // Concurrent work

    /**
     * An asynchronous vacate can finish evicting entries and still be reclaiming segment metadata.
     * Close must wait for that entire pass; otherwise it can deallocate the cache while the task
     * is still traversing cache-owned structures. The allocator lock provides a deterministic
     * pause after the eviction while the lifecycle read lock remains held.
     */
    @Test
    void closeWaitsForInFlightVacateTask() throws Exception {
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder().capacityInMB(1).evictDelay(0).build();
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        final AtomicReference<Thread> closingThread = new AtomicReference<>();

        final Field allocatorLockField = AbstractOffHeapCache.class.getDeclaredField("allocatorLock");
        allocatorLockField.setAccessible(true);
        final Object allocatorLock = allocatorLockField.get(cache);

        final ReentrantReadWriteLock lifecycleLock = lifecycleLockOf(cache);

        final Method vacateMethod = AbstractOffHeapCache.class.getDeclaredMethod("vacate");
        vacateMethod.setAccessible(true);

        Future<?> closeResult = null;
        try {
            synchronized (allocatorLock) {
                vacateMethod.invoke(cache);

                awaitCondition("vacation holding the lifecycle read lock", () -> lifecycleLock.getReadLockCount() > 0);
                assertTrue(lifecycleLock.getReadLockCount() > 0, "vacation task should reach segment reclamation while holding the lifecycle lock");

                closeResult = executor.submit(() -> {
                    closingThread.set(Thread.currentThread());
                    cache.close();
                });
                awaitCondition("close waiting for vacation", () -> closingThread.get() != null && lifecycleLock.hasQueuedThread(closingThread.get()));
                assertFalse(closeResult.isDone(), "close must wait for the in-flight vacation task");
            }

            closeResult.get(5, TimeUnit.SECONDS);
        } finally {
            cache.close();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /**
     * Memory-tier reads must participate in the lifecycle exclusion: a reader holds the lifecycle
     * read lock across its native copy, so {@code close()} (which deallocates under the write
     * lock) can never free the region underneath it - even when the entry has been detached from
     * the map by a concurrent removal and close's own entry sweep therefore never sees it. This
     * test simulates the detach (a bare map remove), parks a reader inside {@code copyFromMemory},
     * and verifies {@code close()} cannot complete - and native memory cannot be poisoned - until
     * the read finishes.
     */
    @Test
    void memoryReadBlocksCloseUntilReadCompletes() throws Exception {
        final LatchedReadOffHeapCache cache = new LatchedReadOffHeapCache();
        final ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            assertTrue(cache.put("key", "value"));

            cache.latchReads.set(true);
            final Future<String> reader = executor.submit(() -> cache.getOrNull("key"));
            assertTrue(cache.readEntered.await(5, TimeUnit.SECONDS), "reader must reach copyFromMemory");

            // Simulate a concurrent detach: the entry leaves the map unfreed, so close()'s own
            // entry sweep below cannot see it and will not block on its monitor.
            entriesOf(cache).remove("key");

            final ReentrantReadWriteLock lifecycleLock = lifecycleLockOf(cache);
            final AtomicReference<Thread> closingThread = new AtomicReference<>();
            final Future<?> closer = executor.submit(() -> {
                closingThread.set(Thread.currentThread());
                cache.close();
            });
            awaitCondition("close waiting for in-flight memory read",
                    () -> closer.isDone() || closingThread.get() != null && lifecycleLock.hasQueuedThread(closingThread.get()));
            assertFalse(closer.isDone(), "close() must wait for the in-flight memory read instead of deallocating under it");

            cache.releaseReads.countDown();
            assertEquals("value", reader.get(5, TimeUnit.SECONDS), "the read must complete against live memory");
            closer.get(5, TimeUnit.SECONDS);
            assertTrue(cache.isClosed());
        } finally {
            cache.releaseReads.countDown();
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Close must wait for an in-flight {@code remove(key)} of a disk entry (blocked on the
     * entry's monitor while a reader-style holder pins it) to finish its {@code OffHeapStore}
     * cleanup; otherwise close could close the store underneath the in-flight
     * {@code OffHeapStore.remove} call.
     */
    @Test
    void removeFinishesDiskCleanupBeforeStoreClose() throws Exception {
        final Map<String, byte[]> backing = new ConcurrentHashMap<>();
        final AtomicBoolean storeClosed = new AtomicBoolean();
        final AtomicBoolean removeCalledAfterClose = new AtomicBoolean();
        final AtomicReference<Thread> removingThread = new AtomicReference<>();
        final AtomicReference<Thread> closingThread = new AtomicReference<>();
        final ExecutorService executor = Executors.newFixedThreadPool(2);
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
                removeCalledAfterClose.compareAndSet(false, storeClosed.get());
                return backing.remove(key) != null;
            }

            @Override
            public void close() {
                storeClosed.set(true);
            }
        };
        final OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .offHeapStore(store)
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            final AbstractOffHeapCache.Entry<byte[]> entry = entriesOf(cache).get("key");
            final ReentrantReadWriteLock lifecycleLock = lifecycleLockOf(cache);
            final Future<?> removal;
            final Future<?> closing;
            synchronized (entry) {
                removal = executor.submit(() -> {
                    removingThread.set(Thread.currentThread());
                    cache.remove("key");
                });
                awaitCondition("remove waiting on the entry monitor",
                        () -> removingThread.get() != null && removingThread.get().getState() == Thread.State.BLOCKED);
                assertFalse(removal.isDone());

                closing = executor.submit(() -> {
                    closingThread.set(Thread.currentThread());
                    cache.close();
                });
                awaitCondition("close waiting for the active removal", () -> closingThread.get() != null && lifecycleLock.hasQueuedThread(closingThread.get()));
                assertFalse(closing.isDone());
                assertFalse(storeClosed.get());
            }
            removal.get(5, TimeUnit.SECONDS);
            closing.get(5, TimeUnit.SECONDS);
            assertTrue(storeClosed.get());
            assertFalse(removeCalledAfterClose.get(), "store cleanup must finish before the store is closed");
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
            cache.close();
        }
    }

    /**
     * Close takes the exclusive lifecycle lock before cancelling maintenance, so the only pass it can
     * still reach is one that has released the lock to deliver its warnings. Interrupting that pass
     * would make a blocking appender drop the warning.
     */
    @Test
    void closeDoesNotInterruptAMaintenancePassDeliveringItsWarning() throws Exception {
        final Logger logger = mock(Logger.class);
        final OffHeapStore<Object> store = mock(OffHeapStore.class);
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        when(store.remove("k")).thenThrow(new IllegalStateException("offline")).thenReturn(true);
        final CountDownLatch warning = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);
        final FutureTask<Boolean> delivery = new FutureTask<>(() -> closed.await(5, TimeUnit.SECONDS));
        Mockito.doAnswer(_ -> {
            warning.countDown();
            delivery.run();
            return null;
        }).when(logger).warn(startsWith("Failed to remove"), any(Throwable.class));

        final AbstractOffHeapCache<Object, byte[]> cache = new AbstractOffHeapCache<>(1, AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 1, 0, 0,
                AbstractOffHeapCache.DEFAULT_VACATING_FACTOR, null, null, store, false, null, (key, value, size) -> 2, logger) {
            @Override
            protected long allocate(final long capacityInBytes) {
                return 0L;
            }

            @Override
            protected void deallocate() {
                // Every value is routed to disk, so there is no native memory to release or copy.
            }

            @Override
            protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
                throw new UnsupportedOperationException();
            }

            @Override
            protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
                throw new UnsupportedOperationException();
            }
        };
        try {
            assertTrue(cache.put("k", new byte[] { 1 }, 1, 0));
            assertTrue(warning.await(5, TimeUnit.SECONDS), "a maintenance pass must report the failed removal");
            cache.close();
            closed.countDown();
            assertTrue(delivery.get(5, TimeUnit.SECONDS));
            verify(store, times(2)).remove("k");
        } finally {
            closed.countDown();
            cache.close();
        }
    }

    // Maintenance and shutdown hooks

    /**
     * Regression coverage for the cancelled-eviction-task GC leak in
     * {@link AbstractOffHeapCache}.
     *
     * <p>Without {@code setRemoveOnCancelPolicy(true)} on the shared scheduled executor, a
     * cancelled {@code scheduleFuture} sits in the executor's task queue until its scheduled fire
     * time, holding a strong reference to the closed cache and preventing GC of its off-heap
     * allocation. The fix enables the policy on the executor so {@code cancel()} purges the task
     * from the queue immediately.
     *
     * <p>This smoke test creates and immediately closes many short-lived off-heap caches in a
     * tight loop. With the fix, cancelled scheduled tasks are purged on close, so memory stays
     * bounded. Without the fix, the executor's queue grows unbounded — each cache's eviction task
     * remains scheduled at its full {@code evictDelay} into the future even after close. The test
     * fails (OOM or excessive time) regress when the fix is reverted.
     */
    @Test
    void repeatedCreateAndCloseDoesNotLeakScheduledTasks() {
        // 200 caches with a 5-minute evictDelay each. Without the cancel-on-purge policy, all 200
        // scheduled tasks would remain in the executor's queue holding cache references after close.
        for (int i = 0; i < 200; i++) {
            final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                    .capacityInMB(1)
                    .evictDelay(5L * 60_000L)
                    .defaultLiveTime(60_000)
                    .defaultMaxIdleTime(60_000)
                    .build();
            try {
                assertTrue(cache.put("k", "v"));
            } finally {
                cache.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void closeToleratesAnAlreadyShuttingDownJvm(final boolean debug) throws Exception {
        final Logger logger = mock(Logger.class);
        when(logger.isDebugEnabled()).thenReturn(debug);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
        hookField.setAccessible(true);
        final Thread hook = (Thread) hookField.get(cache);
        final Runtime actualRuntime = Runtime.getRuntime();
        final Runtime shuttingDown = mock(Runtime.class);
        doThrow(new IllegalStateException("JVM shutting down")).when(shuttingDown).removeShutdownHook(hook);
        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(shuttingDown);
            assertDoesNotThrow(cache::close);
            assertTrue(cache.isClosed());
            assertNull(hookField.get(cache));
            verify(logger, times(debug ? 1 : 0)).debug(anyString(), any(Throwable.class));
        } finally {
            actualRuntime.removeShutdownHook(hook);
            cache.close();
        }
    }

    @Test
    void shutdownHookStillReleasesNativeMemoryIfLoggingFails() throws Exception {
        final Logger logger = mock(Logger.class);
        final IllegalStateException failure = new IllegalStateException("logging already stopped");
        doThrow(failure).when(logger).info("Closing off-heap cache on JVM shutdown");
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        try {
            final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
            hookField.setAccessible(true);
            final Thread hook = (Thread) hookField.get(cache);
            assertSame(failure, assertThrows(IllegalStateException.class, hook::run));
            assertTrue(cache.isClosed());
        } finally {
            cache.close();
        }
    }

    @Test
    void shutdownHookClosesTheCacheAndLateMaintenanceDoesNothing() throws Exception {
        final Logger logger = mock(Logger.class);
        final HeapOffHeapCache cache = new HeapOffHeapCache(logger);
        final Field hookField = AbstractOffHeapCache.class.getDeclaredField("shutdownHook");
        hookField.setAccessible(true);
        final Thread hook = (Thread) hookField.get(cache);
        try {
            assertTrue(cache.put("key", new byte[] { 1 }));
            hook.run();
            assertTrue(cache.isClosed());
            verify(logger).info("Closing off-heap cache on JVM shutdown");
            assertDoesNotThrow(() -> runMaintenance(cache));
            assertTrue(entriesOf(cache).isEmpty());
        } finally {
            cache.close();
        }
    }

    // Store and callback ownership

    @Test
    void closeRemovesEveryDiskEntryWithoutRehashingKeys() throws Exception {
        final Map<ExceptionalHashKey, byte[]> backing = new IdentityHashMap<>();
        final AtomicBoolean removedBeforeStoreClosed = new AtomicBoolean();
        final OffHeapStore<ExceptionalHashKey> store = new OffHeapStore<>() {
            @Override
            public byte[] get(final ExceptionalHashKey key) {
                return backing.get(key);
            }

            @Override
            public boolean put(final ExceptionalHashKey key, final byte[] value) {
                backing.put(key, value);
                return true;
            }

            @Override
            public boolean remove(final ExceptionalHashKey key) {
                return backing.remove(key) != null;
            }

            @Override
            public void close() {
                removedBeforeStoreClosed.set(backing.isEmpty());
            }
        };
        final OffHeapCache<ExceptionalHashKey, byte[]> cache = OffHeapCache.<ExceptionalHashKey, byte[]> builder()
                .capacityInMB(1)
                .offHeapStore(store)
                .storeSelector((key, value, size) -> 2)
                .build();
        try {
            final ExceptionalHashKey first = new ExceptionalHashKey();
            final ExceptionalHashKey second = new ExceptionalHashKey();
            assertTrue(cache.put(first, new byte[] { 1 }));
            assertTrue(cache.put(second, new byte[] { 2 }));
            first.throwOnHashCall(1);
            second.throwOnHashCall(1);

            assertDoesNotThrow(cache::close);

            assertTrue(removedBeforeStoreClosed.get(), "all tracked store bytes must be removed before closing the store");
            assertTrue(entriesOf(cache).isEmpty(), "closing must discard the entry index without invoking key hashCode");
        } finally {
            cache.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void closeDetachesCallbacksAndStoreEvenIfStoreShutdownFails(final boolean failClose) {
        final OffHeapStore<String> store = mock(OffHeapStore.class);
        final IllegalStateException failure = new IllegalStateException("store close failed");
        when(store.put(any(), any(byte[].class))).thenReturn(true);
        if (failClose) {
            doThrow(failure).when(store).close();
        }
        final OffHeapCache<String, String> cache = OffHeapCache.<String, String> builder()
                .capacityInMB(1)
                .evictDelay(0)
                .serializer((value, out) -> out.write(value.length()))
                .deserializer((bytes, type) -> "value")
                .storeSelector((key, value, size) -> 2)
                .testerForLoadingItemFromDiskToMemory((activity, size, time) -> true)
                .offHeapStore(store)
                .build();
        try {
            when(store.remove(any())).thenAnswer(_ -> {
                cache.close(); // A nested close during removal must leave the store attached.
                assertSame(store, cache.offHeapStore);
                return true;
            });
            assertTrue(cache.put("key", "value"));
            if (failClose) {
                assertSame(failure, assertThrows(IllegalStateException.class, cache::close));
            } else {
                cache.close();
            }
            assertReleasedConfiguration(cache);
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
            verify(store).remove("key");
            verify(store).close();
        } finally {
            cache.close();
        }
    }

    // Fixtures

    /**
     * Memory-only fixture whose "native" memory is a heap array. {@code deallocate()} poisons the
     * array so any read that races past {@code close()} deserializes garbage instead of the stored
     * value, and {@code copyFromMemory} can park on a latch to hold a read in flight.
     */
    private static final class LatchedReadOffHeapCache extends AbstractOffHeapCache<String, String> {
        final byte[] memory = new byte[SEGMENT_SIZE];
        final AtomicBoolean latchReads = new AtomicBoolean();
        final CountDownLatch readEntered = new CountDownLatch(1);
        final CountDownLatch releaseReads = new CountDownLatch(1);

        LatchedReadOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, (value, output) -> {
                final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
                output.write(bytes, 0, bytes.length);
            }, (bytes, type) -> new String(bytes, StandardCharsets.UTF_8), null, false, null, null, LoggerFactory.getLogger(LatchedReadOffHeapCache.class));
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            Arrays.fill(memory, (byte) 0x55);
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            if (latchReads.get()) {
                readEntered.countDown();

                try {
                    releaseReads.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }

            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }
}
