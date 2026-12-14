/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import redis.clients.jedis.exceptions.JedisDataException;

/** Opt-in checks against actual Redis servers. The tests only touch their own randomly named keys. */
class JRedisIT {
    private static final String STANDALONE = "cache.redis.serverUrl";
    private static final String CLUSTER = "cache.redis.cluster.serverUrl";

    @Test
    @EnabledIfSystemProperty(named = STANDALONE, matches = ".+")
    void standaloneShards() {
        exercise(new JRedis<>(System.getProperty(STANDALONE), 5000), false);
    }

    @Test
    @EnabledIfSystemProperty(named = CLUSTER, matches = ".+")
    void clusterSlots() {
        exercise(new JRedisCluster<>(System.getProperty(CLUSTER), 5000), true);
    }

    @Test
    @EnabledIfSystemProperty(named = CLUSTER, matches = ".+")
    void clusterSameSlotReadsSpanTwoFullBatchesAndANonStringTail() {
        final String prefix = "abacus-it:{" + UUID.randomUUID() + "}:";
        final String first = prefix + "first";
        final String second = prefix + "second";
        final String hash = prefix + "hash";
        final byte[] hashBytes = hash.getBytes(StandardCharsets.UTF_8);
        final JRedisCluster<String> client = new JRedisCluster<>(System.getProperty(CLUSTER), 5000);
        try {
            assertTrue(client.put(first, "a", 120_000));
            assertTrue(client.put(second, "b", 120_000));
            client.clientFor(hashBytes).hset(hashBytes, new byte[] { 1 }, new byte[] { 2 });
            client.clientFor(hashBytes).pexpire(hashBytes, 120_000);
            assertThrows(JedisDataException.class, () -> client.getBulk(hash));

            final List<String> keys = new ArrayList<>(JRedis.MGET_BATCH_SIZE * 2 + 2);
            for (int i = 0; i < JRedis.MGET_BATCH_SIZE * 2; i++) {
                keys.add(prefix + i);
            }
            keys.set(0, first);
            keys.set(JRedis.MGET_BATCH_SIZE, second);
            keys.add(first); // A duplicate must not shift the batch boundary.
            keys.add(hash);
            // The single-key tail of a multi-key slot stays on MGET. A GET would
            // report WRONGTYPE for the hash instead of omitting it as a miss.
            assertEquals(Map.of(first, "a", second, "b"), client.getBulk(keys));
        } finally {
            try {
                assertAll(() -> client.remove(first), () -> client.remove(second), () -> client.remove(hash));
            } finally {
                client.disconnect();
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = CLUSTER, matches = ".+")
    void disconnectDuringSerializationCannotRecreatePoolsOrWriteAKey() {
        final JRedisCluster<Object> client = new JRedisCluster<>(System.getProperty(CLUSTER), 5000) {
            @Override
            protected byte[] encode(final Object value) {
                disconnect();
                return super.encode(value);
            }
        };
        final String key = "abacus-it:closed:" + UUID.randomUUID();
        final var cluster = client.clientFor(key.getBytes(StandardCharsets.UTF_8));
        try {
            assertFalse(cluster.getClusterNodes().isEmpty());
            assertThrows(IllegalStateException.class, () -> client.put(key, "value", 30_000));
            // Jedis 8.0.2 can rebuild an empty slot table from the retained seed addresses.
            assertTrue(cluster.getClusterNodes().isEmpty(), "a write reopened the cluster pools");
        } finally {
            client.disconnect();
            // If a regression bypasses the wrapper's terminal flag, also close any new pools.
            if (!cluster.getClusterNodes().isEmpty()) {
                try {
                    cluster.del(key);
                } finally {
                    cluster.close();
                }
            }
        }
    }

    private static void exercise(final AbstractJedisCacheClient<Object> client, final boolean cluster) {
        final UUID id = UUID.randomUUID();
        final String prefix = "abacus-it:" + id + ":";
        final String first = prefix + "{one}:\uD83D\uDE03";
        final String second = prefix + "{two}:\u0000";
        final String hash = prefix + "{three}:hash";
        final byte[] firstBytes = first.getBytes(StandardCharsets.UTF_8);
        final byte[] hashBytes = hash.getBytes(StandardCharsets.UTF_8);
        final Object[] original = { id, Timestamp.from(Instant.ofEpochSecond(-1, 123_456_789)), "tail" };
        final long ttl = 120_001;

        try {
            assertFalse(client.replace(first, original, ttl));
            assertTrue(client.add(first, null, ttl));
            assertTrue(client.containsKey(first));
            assertNull(client.get(first));
            assertTrue(client.getBulk(first, second).isEmpty());
            assertFalse(client.add(first, original, ttl));
            assertTrue(client.replace(first, original, ttl));
            assertTrue(client.put(second, id, ttl));
            assertArrayEquals(original, (Object[]) client.get(first));
            final long remaining = client.clientFor(firstBytes).pttl(firstBytes);
            assertTrue(remaining > 0 && remaining <= ttl, "expected a positive millisecond expiry, got " + remaining);

            // Force more than one MGET batch on one- or two-shard configurations without
            // writing thousands of entries. Cluster reads group keys by hash slot.
            final List<String> keys = new ArrayList<>();
            keys.add(first);
            for (int i = 0, count = cluster ? 8 : JRedis.MGET_BATCH_SIZE * 3; i < count; i++) {
                keys.add(prefix + i);
            }
            keys.add(second); // Include a hit beyond the first standalone batch.
            keys.add(first);
            final Map<String, Object> found = client.getBulk(keys);
            assertEquals(Set.of(first, second), found.keySet());
            assertArrayEquals(original, (Object[]) found.get(first));
            assertEquals(id, found.get(second));

            // An unconditional SET without PX removes the old expiration.
            assertTrue(client.put(first, id, 0));
            assertEquals(-1L, client.clientFor(firstBytes).pttl(firstBytes));
            assertEquals(id, client.get(first));

            client.clientFor(hashBytes).hset(hashBytes, new byte[] { 1 }, new byte[] { 2 });
            client.clientFor(hashBytes).pexpire(hashBytes, ttl);
            assertThrows(JedisDataException.class, () -> client.get(hash));
            if (cluster) {
                assertThrows(JedisDataException.class, () -> client.getBulk(first, hash));
            } else {
                assertEquals(Map.of(first, id), client.getBulk(first, hash));
            }
        } finally {
            try {
                // Attempt all removals even if one shard goes offline during the test.
                assertAll(() -> client.remove(first), () -> client.remove(second), () -> client.remove(hash));
            } finally {
                client.disconnect();
            }
        }
    }
}
