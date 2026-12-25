/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.CacheAdapterFixtures.newCaffeineCache;
import static com.landawn.abacus.cache.CacheAdapterFixtures.newUnderlyingCache;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.Closeable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.ehcache.CacheManager;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

class CacheLifecycleContractTest {

    private enum Backend {
        LOCAL, CAFFEINE, EHCACHE, DISTRIBUTED
    }

    @Test
    void cacheContractDeclaresCloseWithoutBeingAutoCloseable() throws NoSuchMethodException {
        assertFalse(AutoCloseable.class.isAssignableFrom(Cache.class));
        assertFalse(Closeable.class.isAssignableFrom(Cache.class));
        assertEquals(void.class, Cache.class.getDeclaredMethod("close").getReturnType());
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void closeDoesNotRequireThePublicCacheMonitor(final Backend backend) throws Exception {
        final DistributedCacheClient<?> client = backend == Backend.DISTRIBUTED ? mock(DistributedCacheClient.class) : null;
        final CacheManager manager = backend == Backend.EHCACHE ? CacheManagerBuilder.newCacheManagerBuilder().build(true) : null;
        final Cache<?, ?> cache = switch (backend) {
            case LOCAL -> new LocalCache<>(100, 0);
            case CAFFEINE -> newCaffeineCache();
            case EHCACHE -> new Ehcache<>(newUnderlyingCache(manager));
            case DISTRIBUTED -> new DistributedCache<>(client);
        };
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            // Application code may use the cache as a monitor while waiting for a shutdown callback.
            synchronized (cache) {
                executor.submit(cache::close).get(5, TimeUnit.SECONDS);
                assertTrue(cache.isClosed());
            }
            if (client != null) {
                Mockito.verify(client).disconnect();
            }
        } finally {
            try {
                cache.close();
            } finally {
                if (manager != null) {
                    manager.close();
                }
            }
        }
    }
}
