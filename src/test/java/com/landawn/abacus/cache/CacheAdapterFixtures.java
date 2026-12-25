/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import java.util.concurrent.atomic.AtomicLong;

import org.ehcache.CacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;

import com.github.benmanes.caffeine.cache.Caffeine;

final class CacheAdapterFixtures {
    private static final AtomicLong EHCACHE_ALIAS_SEQUENCE = new AtomicLong();

    private CacheAdapterFixtures() {
    }

    static CaffeineCache<String, String> newCaffeineCache() {
        return new CaffeineCache<>(Caffeine.newBuilder().maximumSize(100).recordStats().build());
    }

    static org.ehcache.Cache<String, String> newUnderlyingCache(final CacheManager cacheManager) {
        return cacheManager.createCache("c" + EHCACHE_ALIAS_SEQUENCE.incrementAndGet(),
                CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(100)));
    }
}
