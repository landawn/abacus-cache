/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

class CacheLifecycleContractTest {

    @Test
    void cacheContractDeclaresCloseWithoutBeingAutoCloseable() throws NoSuchMethodException {
        assertFalse(AutoCloseable.class.isAssignableFrom(Cache.class));
        assertFalse(java.io.Closeable.class.isAssignableFrom(Cache.class));
        assertEquals(void.class, Cache.class.getDeclaredMethod("close").getReturnType());
    }

    @ParameterizedTest(name = "distributed = {0}")
    @ValueSource(booleans = { false, true })
    void closeDoesNotRequireThePublicCacheMonitor(final boolean distributed) throws Exception {
        final DistributedCacheClient<?> client = mock(DistributedCacheClient.class);
        final Cache<?, ?> cache = distributed ? new DistributedCache<>(client) : new LocalCache<>(100, 0);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            // Application code may use the cache as a monitor while waiting for a shutdown callback.
            synchronized (cache) {
                executor.submit(cache::close).get(5, TimeUnit.SECONDS);
                assertTrue(cache.isClosed());
            }
            if (distributed) {
                Mockito.verify(client).disconnect();
            }
        } finally {
            cache.close();
        }
    }
}
