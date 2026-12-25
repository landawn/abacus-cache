/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.CacheAdapterFixtures.newCaffeineCache;
import static com.landawn.abacus.cache.CacheAdapterFixtures.newUnderlyingCache;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.ehcache.CacheManager;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class InMemoryCacheContractTest {

    private enum Backend {
        LOCAL, CAFFEINE, EHCACHE
    }

    private Cache<String, String> cache;
    private CacheManager manager;

    // All three wrappers must validate null keys and values consistently before delegating.
    @ParameterizedTest
    @EnumSource(Backend.class)
    void getOrNullRejectsNullKeys(final Backend backend) {
        open(backend);
        assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(null));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void putRejectsNullKeys(final Backend backend) {
        open(backend);
        assertThrows(IllegalArgumentException.class, () -> cache.put(null, "v"));
        assertThrows(IllegalArgumentException.class, () -> cache.put(null, "v", 0, 0));
        assertThrows(IllegalArgumentException.class, () -> cache.put(null, "v", 1000, 1000));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void putRejectsNullValues(final Backend backend) {
        open(backend);
        assertThrows(IllegalArgumentException.class, () -> cache.put("k", null));
        assertThrows(IllegalArgumentException.class, () -> cache.put("k", null, 0, 0));
        assertThrows(IllegalArgumentException.class, () -> cache.put("k", null, 1000, 1000));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void removeRejectsNullKeys(final Backend backend) {
        open(backend);
        assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void removeMakesTheStoredValueUnavailable(final Backend backend) {
        open(backend);
        cache.put("k", "v", 0, 0);
        cache.remove("k");
        assertNull(cache.getOrNull("k"));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void containsKeyRejectsNullKeys(final Backend backend) {
        open(backend);
        assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
    }

    @ParameterizedTest
    @EnumSource(Backend.class)
    void containsKeyDistinguishesPresentAndMissingEntries(final Backend backend) {
        open(backend);
        cache.put("k", "v", 0, 0);
        assertTrue(cache.containsKey("k"));
        assertFalse(cache.containsKey("missing"));
    }

    private void open(final Backend backend) {
        cache = switch (backend) {
            case LOCAL -> new LocalCache<>(100, 0);
            case CAFFEINE -> newCaffeineCache();
            case EHCACHE -> {
                manager = CacheManagerBuilder.newCacheManagerBuilder().build(true);
                yield new Ehcache<>(newUnderlyingCache(manager));
            }
        };
    }

    @AfterEach
    void close() {
        try {
            if (cache != null) {
                cache.close();
            }
        } finally {
            if (manager != null) {
                manager.close();
            }
        }
    }
}
