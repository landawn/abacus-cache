/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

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

import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** Unsafe allocation, bounds checks, cleanup and fluent builder configuration. */
class OffHeapCacheTest {

    // Construction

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

    // Allocation and deallocation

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

    // Native copies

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

    // Builder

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
}
