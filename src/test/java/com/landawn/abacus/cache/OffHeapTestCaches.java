/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.OffHeapTestStores.newInMemoryStore;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.util.function.TriFunction;

/** Cache fixtures with controllable copy, installation and cleanup behavior. */
final class OffHeapTestCaches {

    private OffHeapTestCaches() {
    }

    /**
     * Heap-array fixture over {@code Object} keys whose logger can be observed, and whose next
     * native-memory write can first run a one-shot hook.
     */
    static class HeapOffHeapCache extends AbstractOffHeapCache<Object, byte[]> {
        private final byte[] memory = new byte[SEGMENT_SIZE];
        final AtomicReference<Runnable> beforeNextCopy = new AtomicReference<>();

        HeapOffHeapCache(final Logger logger) {
            this(logger, null);
        }

        HeapOffHeapCache(final Logger logger, final OffHeapStore<Object> store) {
            this(logger, store, store == null ? null : (key, value, size) -> 2);
        }

        HeapOffHeapCache(final Logger logger, final OffHeapStore<Object> store, final TriFunction<Object, byte[], Integer, Integer> selector) {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, store, false, null, selector, logger);
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            // Heap-array fixture: nothing to release.
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            final Runnable hook = beforeNextCopy.getAndSet(null);

            if (hook != null) {
                hook.run();
            }

            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }

    static final class GuardedOffHeapCache extends AbstractOffHeapCache<String, byte[]> {
        private final AtomicBoolean deallocated = new AtomicBoolean();
        final AtomicBoolean copiedAfterDeallocate = new AtomicBoolean();

        GuardedOffHeapCache() {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, null, false, null, null,
                    LoggerFactory.getLogger(GuardedOffHeapCache.class));
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            deallocated.set(true);
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            if (deallocated.get()) {
                copiedAfterDeallocate.set(true);
                throw new AssertionError("copyToMemory called after deallocate");
            }
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            throw new UnsupportedOperationException();
        }
    }

    /** Heap-array fixture with a hook for expiring an entry while promotion copies its bytes. */
    static final class PromotionCopyOffHeapCache extends AbstractOffHeapCache<String, byte[]> {
        private final byte[] memory = new byte[SEGMENT_SIZE];
        Runnable duringCopy = () -> {
        };

        PromotionCopyOffHeapCache(final Map<String, byte[]> backing) {
            this(newInMemoryStore(backing), (key, value, size) -> 2, LoggerFactory.getLogger(PromotionCopyOffHeapCache.class));
        }

        PromotionCopyOffHeapCache(final OffHeapStore<String> store, final TriFunction<String, byte[], Integer, Integer> selector, final Logger logger) {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 60_000L, 60_000L, DEFAULT_VACATING_FACTOR, null, null, store, false, (activity, size, elapsed) -> true,
                    selector, logger);
        }

        @Override
        protected long allocate(final long capacityInBytes) {
            return 0L;
        }

        @Override
        protected void deallocate() {
            // Heap-array fixture: nothing to release.
        }

        @Override
        protected void copyToMemory(final long startPtr, final byte[] bytes, final int srcOffset, final int len) {
            duringCopy.run();
            System.arraycopy(bytes, srcOffset, memory, (int) startPtr, len);
        }

        @Override
        protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len) {
            System.arraycopy(memory, (int) startPtr, bytes, destOffset, len);
        }
    }

    /**
     * An OffHeapCache subclass whose next {@link #install(Entry)} call, once armed, throws a simulated
     * {@link OutOfMemoryError} so rollback behavior can be verified without mutating final fields.
     */
    static final class InstallFailingOffHeapCache<K, V> extends OffHeapCache<K, V> {
        private volatile boolean armed;

        InstallFailingOffHeapCache(final OffHeapStore<K> offHeapStore,
                final com.landawn.abacus.util.function.TriPredicate<ActivityPrint, Integer, Long> promotionTester,
                final com.landawn.abacus.util.function.TriFunction<? super K, ? super V, Integer, Integer> storeSelector) {
            super(1, DEFAULT_MAX_BLOCK_SIZE, 0, 0, 0, DEFAULT_VACATING_FACTOR, null, null, offHeapStore, false, promotionTester, storeSelector);
        }

        void armNextInstallFailure() {
            armed = true;
        }

        @Override
        void install(final Entry<V> entry) {
            if (armed) {
                armed = false;
                throw new OutOfMemoryError("simulated install OOM");
            }
            super.install(entry);
        }
    }
}
