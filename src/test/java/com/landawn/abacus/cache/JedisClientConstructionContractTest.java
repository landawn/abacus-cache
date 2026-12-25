/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Configuration checks common to both Redis topologies, before any server connection is attempted. */
class JedisClientConstructionContractTest {

    @Test
    void constructorsRejectNullServerListsWithDefaultAndExplicitTimeouts() {
        assertThrows(IllegalArgumentException.class, () -> new JRedis<>((String) null));
        assertThrows(IllegalArgumentException.class, () -> new JRedis<>((String) null, 1000L));
        assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>((String) null));
        assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>((String) null, 1000L));
    }

    @ParameterizedTest
    @ValueSource(longs = { 0L, -1L, Integer.MAX_VALUE + 1L })
    void timeoutMustFitAPositiveInt(final long timeout) {
        assertThrows(IllegalArgumentException.class, () -> new JRedis<>("localhost:6379", timeout));
        assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>("10.0.0.1:7000", timeout));
    }

    @Test
    void timeoutIsCheckedBeforeAddressResolutionAndPortValidation() {
        assertThrows(IllegalArgumentException.class, () -> new JRedis<>("unresolvable-host.invalid:6379", 0));
        assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>("unresolvable-host.invalid:7000", 0));

        final IllegalArgumentException standalone = assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:0", 0));
        assertTrue(standalone.getMessage().contains("timeout"), standalone.getMessage());
        final IllegalArgumentException cluster = assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>("127.0.0.1:0", 0));
        assertTrue(cluster.getMessage().contains("timeout"), cluster.getMessage());
    }
}
