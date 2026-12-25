/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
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
import static org.mockito.Mockito.verify;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/** Unsafe allocation, uninitialized-region checks, cleanup and fluent builder configuration. */
class OffHeapCacheTest {

    // Construction

    @Test
    void constructorFailureAfterAllocateReleasesNativeMemoryAndStore() {
        // Initialize the shared scheduler before Runtime is mocked: its static initializer registers
        // a shutdown hook through Runtime too, and would fail inside the mocked scope.
        assertNotNull(AbstractOffHeapCache.SCHEDULED_EXECUTOR);

        final Runtime runtime = mock(Runtime.class);
        final IllegalStateException shutdownFailure = new IllegalStateException("JVM shutting down");
        doThrow(shutdownFailure).when(runtime).addShutdownHook(any(Thread.class));

        final OffHeapStore<String> store = mock(OffHeapStore.class);

        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);

            final IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> new OffHeapCache<String, byte[]>(1,
                    AbstractOffHeapCache.DEFAULT_MAX_BLOCK_SIZE, 0L, 60_000L, 60_000L, 0f, null, null, store, false, null, null));
            assertSame(shutdownFailure, thrown);
            // deallocate() runs inside super(...) before OffHeapCache field initializers; must not throw NPE.
            assertEquals(0, thrown.getSuppressed().length);
            verify(store).close();
        }
    }

    // Allocation and deallocation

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

        assertDoesNotThrow(uninitialized::deallocate);
        assertThrows(IllegalStateException.class, () -> uninitialized.copyToMemory(0L, new byte[0], 0, 0));
        assertThrows(IllegalStateException.class, () -> uninitialized.copyFromMemory(0L, new byte[0], 0, 0));
    }

    // Builder

    /** The hand-written fluent setters and the Lombok fluent getters agree, as for ForeignMemoryOffHeapCache. */
    @Test
    void builderSettersAndGettersConfigureCache() {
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
