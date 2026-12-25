/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import java.util.function.Supplier;

import org.ehcache.CacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.landawn.abacus.util.Suppliers;

final class CacheAdapterFixtures {
    private CacheAdapterFixtures() {
    }

    static CaffeineCache<String, String> newCaffeineCache() {
        // Use a Supplier to create the underlying Caffeine instance, exercising the Suppliers helper.
        final Supplier<com.github.benmanes.caffeine.cache.Cache<String, String>> supplier = Suppliers
                .of(() -> Caffeine.newBuilder().maximumSize(100).recordStats().build());
        return new CaffeineCache<>(supplier.get());
    }

    static org.ehcache.Cache<String, String> newUnderlyingCache(final CacheManager cacheManager) {
        return cacheManager.createCache("c" + System.nanoTime(),
                CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, String.class, ResourcePoolsBuilder.heap(100)));
    }
}
