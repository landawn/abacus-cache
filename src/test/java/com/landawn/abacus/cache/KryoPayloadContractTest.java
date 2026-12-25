/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.esotericsoftware.kryo.KryoException;

import net.spy.memcached.CachedData;
import redis.clients.jedis.UnifiedJedis;

/**
 * With the default registrations, some ASCII counters look like abstract stream types.
 * The text samples resemble collections with an invalid backing map. Both paths must
 * report a KryoException even if the generated accessor throws a linkage error.
 */
class KryoPayloadContractTest {

    @ParameterizedTest
    @ValueSource(strings = { "6", "9", "64", "99", "9223372036854775807", "1", "-5", "42" })
    void redisReadsRejectForeignCounters(final String counter) {
        assertRedisReadsReject("jredis-review:counter", counter);
    }

    @ParameterizedTest
    @MethodSource("foreignText")
    void redisReadsRejectForeignText(final String text) {
        assertRedisReadsReject("foreign", text);
    }

    @ParameterizedTest
    @ValueSource(strings = { "6", "9", "64", "99", "1", "42" })
    void memcachedRejectsForeignCounters(final String counter) {
        assertMemcachedRejects(counter);
    }

    @ParameterizedTest
    @MethodSource("foreignText")
    void memcachedRejectsForeignText(final String text) {
        assertMemcachedRejects(text);
    }

    private static Stream<String> foreignText() {
        return Stream.of("{F1ZFa[8zgaGr[^+u FC[IWd1,Nay+", "-z*D50XyWEb1{E\"ZDm HfYx Y-N$N,ntYozv", "-*x^c3|X(vF FT#fy}Cibd");
    }

    private static void assertRedisReadsReject(final String key, final String payload) {
        final UnifiedJedis backend = mock(UnifiedJedis.class);
        final TestJedisClient cache = new TestJedisClient(backend);
        try {
            when(backend.get(key.getBytes(StandardCharsets.UTF_8))).thenReturn(payload.getBytes(StandardCharsets.US_ASCII));
            assertThrows(KryoException.class, () -> cache.get(key), payload);
            assertThrows(KryoException.class, () -> cache.getBulk(key), payload);
        } finally {
            cache.disconnect();
        }
    }

    private static void assertMemcachedRejects(final String payload) {
        final KryoTranscoder<Object> codec = new KryoTranscoder<>();
        final CachedData data = new CachedData(0, payload.getBytes(StandardCharsets.US_ASCII), CachedData.MAX_SIZE);
        assertThrows(KryoException.class, () -> codec.decode(data), payload);
    }
}
