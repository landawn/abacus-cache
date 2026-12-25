/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.time.Duration;

import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import redis.clients.jedis.Connection;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.RedisClusterClient;

/** Configuration checks common to both Redis topologies, before any server connection is attempted. */
class JedisClientConstructionContractTest {

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "", "   ", "localhost" })
    void constructorsRejectInvalidServerUrlsAcrossOverloads(final String serverUrl) {
        final JedisClientConfig clientConfig = DefaultJedisClientConfig.builder().timeoutMillis(250).build();
        final GenericObjectPoolConfig<Connection> poolConfig = AbstractJedisCacheClient.buildPoolConfig(250L);

        try (MockedConstruction<RedisClient> standalone = Mockito.mockConstruction(RedisClient.class);
             MockedConstruction<RedisClusterClient> cluster = Mockito.mockConstruction(RedisClusterClient.class)) {
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>(serverUrl));
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>(serverUrl, 1000L));
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>(serverUrl, clientConfig, poolConfig));
            assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>(serverUrl));
            assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>(serverUrl, 1000L));
            assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>(serverUrl, clientConfig, poolConfig));
            assertTrue(standalone.constructed().isEmpty(), "no standalone client may be built for an invalid URL");
            assertTrue(cluster.constructed().isEmpty(), "no cluster client may be built for an invalid URL");
        }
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

    @Test
    @SuppressWarnings("unchecked")
    void timeoutConstructorsDisableJmxAndLimitExhaustedPoolWait() {
        final RedisClient standaloneClient = mock(RedisClient.class);
        final RedisClient.Builder standaloneBuilder = mock(RedisClient.Builder.class, Mockito.RETURNS_SELF);
        when(standaloneBuilder.build()).thenReturn(standaloneClient);

        try (MockedStatic<RedisClient> factory = Mockito.mockStatic(RedisClient.class)) {
            factory.when(RedisClient::builder).thenReturn(standaloneBuilder);
            final JRedis<Object> local = new JRedis<>("localhost:6379", 175L);
            try {
                final ArgumentCaptor<GenericObjectPoolConfig<Connection>> captor = ArgumentCaptor.forClass(GenericObjectPoolConfig.class);
                verify(standaloneBuilder).poolConfig(captor.capture());
                assertFalse(captor.getValue().getJmxEnabled());
                assertEquals(Duration.ofMillis(175), captor.getValue().getMaxWaitDuration());
            } finally {
                local.disconnect();
            }
        }

        final RedisClusterClient clusterClient = mock(RedisClusterClient.class);
        final RedisClusterClient.Builder clusterBuilder = mock(RedisClusterClient.Builder.class, Mockito.RETURNS_SELF);
        when(clusterBuilder.build()).thenReturn(clusterClient);

        try (MockedStatic<RedisClusterClient> factory = Mockito.mockStatic(RedisClusterClient.class)) {
            factory.when(RedisClusterClient::builder).thenReturn(clusterBuilder);
            final JRedisCluster<Object> local = new JRedisCluster<>("10.0.0.1:7000", 245L);
            try {
                final ArgumentCaptor<GenericObjectPoolConfig<Connection>> captor = ArgumentCaptor.forClass(GenericObjectPoolConfig.class);
                verify(clusterBuilder).poolConfig(captor.capture());
                assertFalse(captor.getValue().getJmxEnabled());
                assertEquals(Duration.ofMillis(245), captor.getValue().getMaxWaitDuration());
            } finally {
                local.disconnect();
            }
        }
    }

    @Test
    void customConfigConstructorsRejectNullConfigs() {
        final JedisClientConfig clientConfig = DefaultJedisClientConfig.builder().timeoutMillis(250).build();
        final GenericObjectPoolConfig<Connection> poolConfig = AbstractJedisCacheClient.buildPoolConfig(250L);

        assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", null, poolConfig));
        assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", clientConfig, null));
        assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>("127.0.0.1:7000", null, poolConfig));
        assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>("127.0.0.1:7000", clientConfig, null));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void customConfigConstructorsForwardClientAndPoolConfigs(final boolean blockWhenExhausted) {
        final JedisClientConfig clientConfig = DefaultJedisClientConfig.builder().timeoutMillis(250).build();
        final GenericObjectPoolConfig<Connection> poolConfig = AbstractJedisCacheClient.buildPoolConfig(250L);
        // A negative wait only means unlimited waiting when blocking is enabled.
        poolConfig.setMaxWait(Duration.ofMillis(-1));
        poolConfig.setBlockWhenExhausted(blockWhenExhausted);

        final RedisClient standaloneClient = mock(RedisClient.class);
        final RedisClient.Builder standaloneBuilder = mock(RedisClient.Builder.class, Mockito.RETURNS_SELF);
        when(standaloneBuilder.build()).thenReturn(standaloneClient);

        try (MockedStatic<RedisClient> factory = Mockito.mockStatic(RedisClient.class)) {
            factory.when(RedisClient::builder).thenReturn(standaloneBuilder);
            final JRedis<Object> local = new JRedis<>("127.0.0.1:6379", clientConfig, poolConfig);
            try {
                verify(standaloneBuilder).clientConfig(clientConfig);
                verify(standaloneBuilder).poolConfig(poolConfig);
                assertEquals(blockWhenExhausted, poolConfig.getBlockWhenExhausted());
                assertEquals(Duration.ofMillis(-1), poolConfig.getMaxWaitDuration());
            } finally {
                local.disconnect();
            }
            verify(standaloneClient).close();
        }

        final RedisClusterClient clusterClient = mock(RedisClusterClient.class);
        final RedisClusterClient.Builder clusterBuilder = mock(RedisClusterClient.Builder.class, Mockito.RETURNS_SELF);
        when(clusterBuilder.build()).thenReturn(clusterClient);

        try (MockedStatic<RedisClusterClient> factory = Mockito.mockStatic(RedisClusterClient.class)) {
            factory.when(RedisClusterClient::builder).thenReturn(clusterBuilder);
            final JRedisCluster<Object> local = new JRedisCluster<>("127.0.0.1:7000", clientConfig, poolConfig);
            try {
                verify(clusterBuilder).clientConfig(clientConfig);
                verify(clusterBuilder).poolConfig(poolConfig);
                assertEquals(blockWhenExhausted, poolConfig.getBlockWhenExhausted());
                assertEquals(Duration.ofMillis(-1), poolConfig.getMaxWaitDuration());
            } finally {
                local.disconnect();
            }
            verify(clusterClient).close();
        }
    }

    /**
     * Regression test: without Kryo on the classpath, every construction attempt must fail with the
     * documented, actionable {@link IllegalStateException}. The check used to run in a static field
     * initializer, so the first attempt surfaced as {@link ExceptionInInitializerError} and every
     * later attempt as a bare {@link NoClassDefFoundError} ("Could not initialize class ...").
     *
     * <p>The abacus classes (including abacus-common's {@code ParserFactory}, whose Kryo probe is
     * computed once per class loader) are reloaded in an isolated loader that hides Kryo.
     */
    @ParameterizedTest
    @ValueSource(classes = { JRedis.class, JRedisCluster.class })
    void missingKryoEveryConstructionFailsWithIllegalStateException(final Class<?> clientClass) throws Exception {
        final ClassLoader loader = new IsolatedCacheClassLoader(false);
        // Reflect only on the client class itself: reflecting on ParserFactory's public methods would fail on
        // the Kryo types in their signatures. Initialization is deferred to the constructor call.
        final Class<?> isolatedType = Class.forName(clientClass.getName(), false, loader);
        final Constructor<?> ctor = isolatedType.getConstructor(String.class);

        for (int attempt = 1; attempt <= 2; attempt++) {
            final Throwable thrown = assertThrows(Throwable.class, () -> ctor.newInstance("localhost:6379"));
            final Throwable cause = thrown instanceof InvocationTargetException ? thrown.getCause() : thrown;

            assertEquals(IllegalStateException.class, cause.getClass(), "attempt " + attempt + ": " + cause);
            assertTrue(cause.getMessage().contains("com.esotericsoftware:kryo"), cause.getMessage());
        }
    }
}
