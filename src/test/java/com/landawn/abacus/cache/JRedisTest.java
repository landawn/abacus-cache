/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.InvocationTargetException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LoggingException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.LogCapture;

import redis.clients.jedis.RedisClient;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.providers.PooledConnectionProvider;

/**
 * Standalone Redis construction, shard routing, broadcast, and lifecycle tests. Client construction
 * is intercepted so these cases do not open server connections. Inherited serialization, TTL,
 * counters, and key validation belong to {@link AbstractJedisCacheClientTest}.
 */
class JRedisTest {

    private MockedConstruction<PooledConnectionProvider> providerIntercept;
    private MockedConstruction<RedisClient> ctorIntercept;
    /** One mocked RedisClient per constructed shard, in construction order. */
    private List<RedisClient> shards;
    private JRedis<Object> cache;
    private List<JRedis<Object>> additionalCaches;
    /** The single shard's client for the default single-node {@link #cache}. */
    private RedisClient mockJedis;

    @BeforeEach
    void setUp() {
        shards = new ArrayList<>();
        additionalCaches = new ArrayList<>();
        // Jedis builds the provider before constructing RedisClient. Mocking only the client
        // would leave a real pool and its eviction task behind each time a shard is created.
        providerIntercept = Mockito.mockConstruction(PooledConnectionProvider.class);
        ctorIntercept = Mockito.mockConstruction(RedisClient.class, (poolMock, context) -> shards.add(poolMock));
        cache = new JRedis<>("localhost:6379");
        assertEquals(1, providerIntercept.constructed().size());
        assertEquals(1, shards.size(), "single-node URL should build exactly one shard");
        mockJedis = shards.get(0);
        assertNotNull(mockJedis, "mocked jedis client should have been injected");
    }

    @AfterEach
    void tearDown() {
        try (final var providers = providerIntercept;
             final var clients = ctorIntercept) {
            for (final JRedis<Object> additional : additionalCaches) {
                additional.disconnect();
            }
            if (cache != null) {
                cache.disconnect();
            }
        }
    }

    @Nested
    class Construction {

        @Test
        void constructorRejectsInvalidServerUrl() {
            // An empty URL is rejected by the base-class blank check; a token without host:port by AddrUtil.
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>(""));
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("localhost"));
            assertEquals(1, shards.size(), "only setUp's shard may exist; none is built for a malformed URL");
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
        @Test
        void missingKryoEveryConstructionFailsWithIllegalStateException() throws Exception {
            final ClassLoader loader = new IsolatedCacheClassLoader(false);
            // Reflect only on JRedis itself: reflecting on ParserFactory's public methods would fail on
            // the Kryo types in their signatures. Initialization is deferred to the constructor call.
            final Class<?> jredis = Class.forName(JRedis.class.getName(), false, loader);
            final java.lang.reflect.Constructor<?> ctor = jredis.getConstructor(String.class);

            for (int attempt = 1; attempt <= 2; attempt++) {
                final Throwable thrown = assertThrows(Throwable.class, () -> ctor.newInstance("localhost:6379"));
                final Throwable cause = thrown instanceof InvocationTargetException ? thrown.getCause() : thrown;

                assertEquals(IllegalStateException.class, cause.getClass(), "attempt " + attempt + ": " + cause);
                assertTrue(cause.getMessage().contains("com.esotericsoftware:kryo"), cause.getMessage());
            }

            assertEquals(1, shards.size(), "only setUp's shard may exist; none is built when Kryo is missing");
        }

        @Test
        void serverUrlReturnsConstructorValue() {
            assertEquals("localhost:6379", cache.serverUrl());
        }

        @Test
        void poolConfigDisablesJmxAndLimitsExhaustedPoolWait() {
            final org.apache.commons.pool2.impl.GenericObjectPoolConfig<redis.clients.jedis.Connection> poolConfig = AbstractJedisCacheClient
                    .buildPoolConfig(DistributedCacheClient.DEFAULT_TIMEOUT);
            assertTrue(!poolConfig.getJmxEnabled());
            assertEquals(Duration.ofMillis(DistributedCacheClient.DEFAULT_TIMEOUT), poolConfig.getMaxWaitDuration());

            final RedisClient mockClient = Mockito.mock(RedisClient.class);
            final RedisClient.Builder builder = Mockito.mock(RedisClient.Builder.class, Mockito.RETURNS_SELF);
            when(builder.build()).thenReturn(mockClient);

            try (MockedStatic<RedisClient> factory = Mockito.mockStatic(RedisClient.class)) {
                factory.when(RedisClient::builder).thenReturn(builder);
                final JRedis<Object> local = new JRedis<>("localhost:6379", 175L);
                try {
                    final org.mockito.ArgumentCaptor<org.apache.commons.pool2.impl.GenericObjectPoolConfig<redis.clients.jedis.Connection>> captor = org.mockito.ArgumentCaptor
                            .forClass(org.apache.commons.pool2.impl.GenericObjectPoolConfig.class);
                    verify(builder).poolConfig(captor.capture());
                    assertTrue(!captor.getValue().getJmxEnabled());
                    assertEquals(Duration.ofMillis(175), captor.getValue().getMaxWaitDuration());
                } finally {
                    local.disconnect();
                }
            }
        }

        /**
         * With no RESP version configured, Jedis 8 probes each shard once while building its client
         * (UnifiedJedis borrows a connection to learn the negotiated protocol). The class documentation
         * describes that; this pins it against a Jedis upgrade. The local servers accept and immediately
         * close each connection, so every probe fails at once, and a failed probe must not fail construction.
         */
        @Test
        void constructionProbesEveryShardOnceAndIgnoresAFailedProbe() throws Exception {
            ctorIntercept.close(); // Use real clients and pools for the loopback probe.
            ctorIntercept = null;
            providerIntercept.close();
            providerIntercept = null;
            final AtomicInteger accepted = new AtomicInteger();
            final InetAddress loopback = InetAddress.getByName("127.0.0.1");

            try (ServerSocket first = new ServerSocket(0, 50, loopback);
                 ServerSocket second = new ServerSocket(0, 50, loopback)) {
                for (final ServerSocket server : List.of(first, second)) {
                    final Thread acceptor = new Thread(() -> {
                        try {
                            while (true) {
                                try (Socket ignored = server.accept()) {
                                    accepted.incrementAndGet();
                                }
                            }
                        } catch (final IOException closed) {
                            // the server socket was closed at the end of the test
                        }
                    }, "jredis-probe-acceptor");
                    acceptor.setDaemon(true);
                    acceptor.start();
                }

                additionalCaches.add(new JRedis<>("127.0.0.1:" + first.getLocalPort() + " 127.0.0.1:" + second.getLocalPort(), 5_000));

                awaitCondition("each shard must be probed during construction", () -> accepted.get() == 2);
                assertEquals(2, accepted.get(), "exactly one probe per shard");
            }
        }

        /** A shard-construction failure must close the shard clients that were already built. */
        @ParameterizedTest
        @ValueSource(strings = { "none", "direct", "wrapped", "status" })
        void constructorPartialFailureClosesAlreadyBuiltShards(final String interruption) {
            ctorIntercept.close();
            final List<RedisClient> built = new ArrayList<>();
            final RuntimeException failure = new IllegalStateException("third shard fails");
            final Exception closeFailure = switch (interruption) {
                case "direct" -> new InterruptedException("first pool interrupted");
                case "wrapped" -> new JedisException(new InterruptedException("first pool interrupted"));
                default -> null;
            };

            ctorIntercept = Mockito.mockConstruction(RedisClient.class, (poolMock, context) -> {
                if (built.size() == 2) {
                    throw failure;
                }
                if (built.isEmpty()) {
                    doAnswer(_ -> {
                        if (closeFailure != null) {
                            throw closeFailure;
                        }
                        if ("status".equals(interruption)) {
                            Thread.currentThread().interrupt();
                        }
                        return null;
                    }).when(poolMock).close();
                } else {
                    // Closing the last pool can consume an interrupt raised while the first one closed.
                    doAnswer(JRedisTest::clearInterrupt).when(poolMock).close();
                }
                built.add(poolMock);
            });

            try {
                final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new JRedis<>("h1:6379,h2:6379,h3:6379"));
                assertTrue(thrown == failure || thrown.getCause() == failure, String.valueOf(thrown));
                assertEquals(!"none".equals(interruption), Thread.currentThread().isInterrupted());
                assertArrayEquals(closeFailure == null ? new Throwable[0] : new Throwable[] { closeFailure }, thrown.getSuppressed());
                assertEquals(2, built.size());
                verify(built.get(0)).close();
                verify(built.get(1)).close();
            } finally {
                Thread.interrupted();
            }
        }

        @ParameterizedTest
        @CsvSource({ "false, false", "true, false", "false, true", "true, true" })
        void constructorRetainsFailureWhileClosingEveryBuiltShard(final boolean reusedFailure, final boolean fatal) {
            final Throwable failure = fatal ? new AssertionError("third shard failed") : new IllegalStateException("third shard failed");
            final Throwable cleanupFailure = reusedFailure ? failure : new AssertionError("second shard close failed");
            final RedisClient first = Mockito.mock(RedisClient.class);
            final RedisClient second = Mockito.mock(RedisClient.class);
            final RedisClient.Builder builder = Mockito.mock(RedisClient.Builder.class, Mockito.RETURNS_SELF);
            when(builder.build()).thenReturn(first, second).thenThrow(failure);
            doThrow(cleanupFailure).when(second).close();

            try (MockedStatic<RedisClient> factory = Mockito.mockStatic(RedisClient.class)) {
                factory.when(RedisClient::builder).thenReturn(builder);
                final Throwable thrown = assertThrows(failure.getClass(), () -> new JRedis<>("h1:6379,h2:6379,h3:6379"));

                assertSame(failure, thrown);
                assertArrayEquals(reusedFailure ? new Throwable[0] : new Throwable[] { cleanupFailure }, thrown.getSuppressed());
                verify(first).close();
                verify(second).close();
            }
        }

        /**
         * The constructor's cleanup closes the shards already built, which can clear the interrupt
         * status the same way; a status the caller had set before the call must survive a construction
         * failure that carries no interrupt of its own.
         */
        @Test
        void constructorKeepsAnInterruptSetBeforeTheCallWhenTheCleanupClearsIt() {
            final RuntimeException failure = new IllegalStateException("second shard failed");
            ctorIntercept.close();
            try {
                ctorIntercept = Mockito.mockConstruction(RedisClient.class, (client, ctx) -> {
                    if (ctx.getCount() == 1) {
                        doAnswer(JRedisTest::clearInterrupt).when(client).close();
                        return;
                    }

                    throw failure;
                });
                Thread.interrupted();
                Thread.currentThread().interrupt();

                final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new JRedis<>("127.0.0.1:6379,127.0.0.1:6380", 1000));
                assertSame(failure, thrown.getCause());
                assertTrue(Thread.currentThread().isInterrupted(), "the caller's interrupt must survive closing the first shard");
                Mockito.verify(ctorIntercept.constructed().get(0)).close();
            } finally {
                Thread.interrupted();
                ctorIntercept.close();
                ctorIntercept = Mockito.mockConstruction(RedisClient.class, (poolMock, context) -> shards.add(poolMock));
            }
        }

        @Test
        void constructorRestoresInterruptConsumedByTheRedisClient() {
            final JedisException interruptedFailure = new JedisException("interrupted", new InterruptedException());
            ctorIntercept.close();
            try {
                ctorIntercept = Mockito.mockConstruction(RedisClient.class, (client, ctx) -> {
                    Thread.interrupted(); // simulate consumed interrupt
                    throw interruptedFailure;
                });
                Thread.interrupted();
                final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new JRedis<>("127.0.0.1:6379", 1000));
                assertSame(interruptedFailure, thrown.getCause());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
                ctorIntercept.close();
                ctorIntercept = Mockito.mockConstruction(RedisClient.class, (poolMock, context) -> shards.add(poolMock));
            }
        }

        /**
         * Regression: with several servers, a later shard's construction failure carrying a consumed
         * interrupt had its flag restored before the already-built shards were closed, and closing the
         * last commons-pool2 pool (EvictionTimer.cancel swallows an InterruptedException) could clear it
         * again. The flag is now restored after that cleanup.
         */
        @Test
        void constructorRestoresTheInterruptAfterClosingTheShardsAlreadyBuilt() {
            final JedisException interruptedFailure = new JedisException("interrupted", new InterruptedException());
            ctorIntercept.close();
            try {
                ctorIntercept = Mockito.mockConstruction(RedisClient.class, (client, ctx) -> {
                    if (ctx.getCount() == 1) {
                        // The first shard is built; closing it clears the interrupt, as the evictor's
                        // swallowed InterruptedException does.
                        Mockito.doAnswer(invocation -> {
                            Thread.interrupted();
                            return null;
                        }).when(client).close();
                        return;
                    }

                    Thread.interrupted(); // the second shard's pool wait consumed the interrupt
                    throw interruptedFailure;
                });
                Thread.interrupted();

                final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new JRedis<>("127.0.0.1:6379,127.0.0.1:6380", 1000));
                assertSame(interruptedFailure, thrown.getCause());
                assertTrue(Thread.currentThread().isInterrupted(), "the restored interrupt must survive closing the first shard");
                Mockito.verify(ctorIntercept.constructed().get(0)).close();
            } finally {
                Thread.interrupted();
                ctorIntercept.close();
                ctorIntercept = Mockito.mockConstruction(RedisClient.class, (poolMock, context) -> shards.add(poolMock));
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void customClientAndPoolConfigConstructorForwardsConfigsAndValidatesNulls(final boolean blockWhenExhausted) {
            final redis.clients.jedis.JedisClientConfig clientConfig = redis.clients.jedis.DefaultJedisClientConfig.builder().timeoutMillis(250).build();
            final org.apache.commons.pool2.impl.GenericObjectPoolConfig<redis.clients.jedis.Connection> poolConfig = AbstractJedisCacheClient
                    .buildPoolConfig(250L);
            // A negative wait only means unlimited waiting when blocking is enabled.
            poolConfig.setMaxWait(Duration.ofMillis(-1));
            poolConfig.setBlockWhenExhausted(blockWhenExhausted);

            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", null, poolConfig));
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", clientConfig, null));

            final RedisClient mockClient = Mockito.mock(RedisClient.class);
            final RedisClient.Builder builder = Mockito.mock(RedisClient.Builder.class, Mockito.RETURNS_SELF);
            when(builder.build()).thenReturn(mockClient);

            try (MockedStatic<RedisClient> factory = Mockito.mockStatic(RedisClient.class)) {
                factory.when(RedisClient::builder).thenReturn(builder);
                final JRedis<Object> local = new JRedis<>("127.0.0.1:6379", clientConfig, poolConfig);
                try {
                    verify(builder).clientConfig(clientConfig);
                    verify(builder).poolConfig(poolConfig);
                    assertEquals(blockWhenExhausted, poolConfig.getBlockWhenExhausted());
                    assertEquals(Duration.ofMillis(-1), poolConfig.getMaxWaitDuration());
                } finally {
                    local.disconnect();
                }
                verify(mockClient).close();
            }
        }

        @Test
        void preBuiltClientsConstructorValidatesRoutesAndClosesAllShards() {
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", (List<RedisClient>) null));
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", List.of()));
            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("127.0.0.1:6379", java.util.Arrays.asList(Mockito.mock(RedisClient.class), null)));

            final RedisClient shard0 = Mockito.mock(RedisClient.class);
            final RedisClient shard1 = Mockito.mock(RedisClient.class);
            final List<RedisClient> mutableInput = new ArrayList<>(List.of(shard0, shard1));
            final JRedis<Object> local = new JRedis<>("127.0.0.1:6379,127.0.0.1:6380", mutableInput);
            mutableInput.clear(); // defensive copy must isolate internal shard list
            local.disconnect();
            verify(shard0).close();
            verify(shard1).close();
        }

        @Test
        void preBuiltClientsConstructorChecksTheSnapshotBeforeTakingOwnership() {
            final RedisClient shard = Mockito.mock(RedisClient.class);
            final List<RedisClient> changing = new ArrayList<>(List.of(shard)) {
                @Override
                public java.util.Iterator<RedisClient> iterator() {
                    // Simulate removal between a separate size check and the snapshot.
                    clear();
                    return super.iterator();
                }
            };

            assertThrows(IllegalArgumentException.class, () -> new JRedis<>("test", changing));
            verify(shard, never()).close();
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void repeatedSingleEndpointReusesOneClient(final boolean prebuilt) {
            shards.clear();
            final RedisClient shard;
            final JRedis<Object> reader;
            if (prebuilt) {
                shard = Mockito.mock(RedisClient.class);
                reader = new JRedis<>("weighted", List.of(shard, shard, shard));
            } else {
                reader = new JRedis<>("host:6379 host:6379,host:6379");
                assertEquals(1, shards.size());
                shard = shards.getFirst();
            }
            additionalCaches.add(reader);
            when(shard.flushAll()).thenReturn("OK");
            when(shard.mget(any(byte[][].class))).thenAnswer(call -> Collections.nCopies(call.getArguments().length, null));
            assertSame(shard, reader.clientFor(utf8("key")));
            assertTrue(reader.getBulk(List.of("a", "b", "c")).isEmpty());
            reader.flushAll();
            reader.disconnect();
            verify(shard).mget(any(byte[][].class));
            verify(shard).flushAll();
            verify(shard).close();
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void repeatedShardsRetainTheirRoutingWeightButReceiveOneBatchFlushAndClose(final boolean prebuilt) {
            final JRedis<Object> reader;
            final RedisClient first;
            final RedisClient second;
            if (prebuilt) {
                first = Mockito.mock(RedisClient.class);
                second = Mockito.mock(RedisClient.class);
                reader = new JRedis<>("weighted", List.of(first, first, second, first));
            } else {
                shards.clear();
                // The interface zone is case-sensitive even though unresolved InetSocketAddress equality is not.
                reader = new JRedis<>("[fe80::1%Eth0]:6379 [fe80::1%Eth0]:6379 [fe80::1%eth0]:6379,[fe80::1%Eth0]:6379");
                first = shards.getFirst();
                second = shards.getLast();
            }
            additionalCaches.add(reader);
            if (!prebuilt) {
                assertEquals(2, shards.size());
                assertEquals(3, providerIntercept.constructed().size(), "two distinct shard pools plus setUp's pool");
            }
            final List<RedisClient> slots = List.of(first, first, second, first);
            for (final RedisClient shard : List.of(first, second)) {
                when(shard.flushAll()).thenReturn("OK");
                when(shard.mget(any(byte[][].class))).thenAnswer(invocation -> Collections.nCopies(invocation.getArguments().length, null));
            }

            final List<String> keys = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                final String key = "weighted-" + i;
                final java.util.zip.CRC32 crc = new java.util.zip.CRC32();
                crc.update(utf8(key));
                assertSame(slots.get((int) (crc.getValue() % slots.size())), reader.clientFor(utf8(key)));
                keys.add(key);
            }
            assertTrue(reader.getBulk(keys).isEmpty());
            reader.flushAll();
            reader.disconnect();

            for (final RedisClient shard : List.of(first, second)) {
                verify(shard).flushAll();
                verify(shard).close();
                verify(shard).mget(any(byte[][].class));
            }
        }
    }

    @Nested
    class ShardRouting {

        @Test
        void clientForRejectsNullBeforeSingleShardShortcutOrHashing() {
            final IllegalArgumentException singleShardFailure = assertThrows(IllegalArgumentException.class, () -> cache.clientFor(null));
            assertTrue(singleShardFailure.getMessage().contains("keyBytes"));
            Mockito.verifyNoInteractions(mockJedis);

            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            final IllegalArgumentException multipleShardFailure = assertThrows(IllegalArgumentException.class, () -> sharded.clientFor(null));
            assertEquals(singleShardFailure.getMessage(), multipleShardFailure.getMessage());
            shards.forEach(Mockito::verifyNoInteractions);
        }

        @Test
        void routingDistributesKeysAcrossShards() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            when(shards.get(0).get(any(byte[].class))).thenReturn(null);
            when(shards.get(1).get(any(byte[].class))).thenReturn(null);

            for (int i = 0; i < 100; i++) {
                sharded.get("key-" + i);
            }

            // CRC-32 over 100 distinct keys must exercise both shards.
            assertTrue(invocationCount(shards.get(0), "get") > 0);
            assertTrue(invocationCount(shards.get(1), "get") > 0);
        }

        @Test
        void routingSameKeyIsConsistentAcrossCalls() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            when(shards.get(0).get(any(byte[].class))).thenReturn(null);
            when(shards.get(1).get(any(byte[].class))).thenReturn(null);

            sharded.get("same-key");
            sharded.get("same-key");

            int hits0 = invocationCount(shards.get(0), "get");
            int hits1 = invocationCount(shards.get(1), "get");

            // Both reads of the same key must land on exactly one shard (deterministic routing).
            assertEquals(2, hits0 + hits1);
            assertTrue(hits0 == 0 || hits1 == 0, "the same key must always route to the same shard");
        }

        /**
         * Every path calls the {@code clientFor} hook inside {@code runCommand}, so a routing override that
         * fails with a Jedis exception carrying a consumed interrupt gets the caller's interrupt flag
         * restored (put used to call it outside, as an earlier draft of getBulk did).
         */
        @Test
        void routingFailureCarryingAConsumedInterruptRestoresTheFlagOnEveryPath() {
            final JedisException interrupted = new JedisException("interrupted while routing", new InterruptedException());
            final JRedis<Object> failingRoute = new JRedis<>("localhost:6379") {
                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    throw interrupted;
                }
            };
            additionalCaches.add(failingRoute);

            final List<org.junit.jupiter.api.function.Executable> operations = List.of(() -> failingRoute.get("k"), () -> failingRoute.getBulk("k"),
                    () -> failingRoute.getBulk("k", "other"), () -> failingRoute.put("k", "v", 0L), () -> failingRoute.put("k", "v", 60_000L));

            try {
                for (int i = 0; i < operations.size(); i++) {
                    Thread.interrupted();
                    assertSame(interrupted, assertThrows(JedisException.class, operations.get(i)));
                    assertTrue(Thread.currentThread().isInterrupted(), "operation " + i + " must restore the consumed interrupt");
                }
            } finally {
                Thread.interrupted();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { true, false })
        void disconnectDuringRoutingSkipsFurtherRoutesAndValueSerialization(final boolean bulkRead) {
            final List<String> calls = new ArrayList<>();
            final JRedis<Object> closing = new JRedis<>("localhost:6379") {
                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    calls.add(new String(keyBytes, StandardCharsets.UTF_8));
                    final RedisClient client = super.clientFor(keyBytes);
                    disconnect();
                    return client;
                }

                @Override
                protected byte[] encode(final Object value) {
                    calls.add("encode");
                    return super.encode(value);
                }
            };
            additionalCaches.add(closing);
            final RedisClient shard = shards.getLast();

            if (bulkRead) {
                assertThrows(IllegalStateException.class, () -> closing.getBulk("first", "second"));
            } else {
                assertThrows(IllegalStateException.class, () -> closing.put("first", "value", 0));
            }

            assertEquals(List.of("first"), calls);
            verify(shard).close();
            verify(shard, never()).mget(any(byte[][].class));
            verify(shard, never()).set(any(byte[].class), any(byte[].class));
        }
    }

    @Nested
    class BulkReads {

        @Test
        void emptyBulkRoutingSnapshotReturnsAnIndependentMapWithoutContactingTheShard() {
            final Map<String, Object> result = cache.fetchBulk(Map.of());
            assertTrue(result.isEmpty());
            result.put("local", "value");
            assertTrue(cache.fetchBulk(Map.of()).isEmpty());
            Mockito.verifyNoInteractions(mockJedis);
        }

        /**
         * Every bulk read uses MGET, even for a shard's only requested key. Redis answers a key holding a
         * non-string value with a WRONGTYPE error for GET but with nil for MGET, so mixing the two would
         * make such a key fail the whole bulk read or read as a miss depending on the other keys in the
         * request.
         */
        @Test
        void getBulkReadsASoleShardKeyWithMgetLikeSeveralKeys() {
            final com.landawn.abacus.parser.KryoParser kryo = com.landawn.abacus.parser.ParserFactory.createKryoParser();
            when(mockJedis.get(any(byte[].class))).thenThrow(new redis.clients.jedis.exceptions.JedisDataException("WRONGTYPE simulated"));
            when(mockJedis.mget(any(byte[][].class))).thenAnswer(invocation -> {
                final java.util.List<byte[]> replies = new ArrayList<>();
                for (final Object rawKey : invocation.getArguments()) {
                    replies.add(java.util.Arrays.equals((byte[]) rawKey, utf8("hash")) ? null : kryo.encode("value"));
                }
                return replies;
            });

            assertEquals(java.util.Map.of(), cache.getBulk("hash"));
            assertEquals(java.util.Map.of("string", "value"), cache.getBulk("hash", "string"));
            assertEquals(0, invocationCount(mockJedis, "get"));
            assertEquals(2, invocationCount(mockJedis, "mget"));
        }

        @Test
        void getBulkBatchesMultiKeyReadsPerShardViaMget() {
            final com.landawn.abacus.parser.KryoParser kryo = com.landawn.abacus.parser.ParserFactory.createKryoParser();
            final JRedis<Object> sharded = newShardedCache("127.0.0.1:6379,127.0.0.1:6380");
            final redis.clients.jedis.RedisClient shard0 = shards.get(0);
            final redis.clients.jedis.RedisClient shard1 = shards.get(1);

            // Pick three keys landing on shard 0 and one key landing on shard 1 using JRedis's actual shard router.
            final List<String> shard0Keys = new java.util.ArrayList<>();
            String shard1Key = null;
            for (int i = 0; i < 200 && (shard0Keys.size() < 3 || shard1Key == null); i++) {
                final String candidate = "key-" + i;
                if (sharded.clientFor(utf8(candidate)) == shard0) {
                    if (shard0Keys.size() < 3) {
                        shard0Keys.add(candidate);
                    }
                } else if (shard1Key == null) {
                    shard1Key = candidate;
                }
            }

            when(shard0.mget(any(byte[][].class))).thenReturn(java.util.Arrays.asList(kryo.encode("v0"), null, new byte[0]));
            when(shard1.mget(any(byte[][].class))).thenReturn(java.util.Arrays.asList(kryo.encode("v1")));

            final java.util.Map<String, Object> result = sharded.getBulk(shard0Keys.get(0), shard1Key, shard0Keys.get(1), shard0Keys.get(2), shard0Keys.get(0));

            assertEquals(2, result.size());
            assertEquals("v0", result.get(shard0Keys.get(0)));
            assertEquals("v1", result.get(shard1Key));
            org.junit.jupiter.api.Assertions.assertFalse(result.containsKey(shard0Keys.get(1)));
            org.junit.jupiter.api.Assertions.assertFalse(result.containsKey(shard0Keys.get(2)));
            assertEquals(1, invocationCount(shard0, "mget"));
            assertEquals(0, invocationCount(shard0, "get"));
            // A shard's sole key is read with MGET as well (see the next test).
            assertEquals(1, invocationCount(shard1, "mget"));
            assertEquals(0, invocationCount(shard1, "get"));
            Mockito.verify(shard1).mget(new byte[][] { utf8(shard1Key) });

            assertEquals(java.util.Map.of(shard0Keys.getFirst(), "v0"), sharded.getBulk(shard0Keys));
            assertEquals(2, invocationCount(shard0, "mget"));
            assertEquals(1, invocationCount(shard1, "mget"), "a shard with no keys must not receive an empty request");
        }

        @Test
        void interleavedShardsFlushFullBatchesAndMatchPartialRepliesToTheRightKey() {
            final JRedis<Object> reader = newShardedCache("127.0.0.1:6379,127.0.0.1:6380");
            final List<String> keys = new ArrayList<>();
            final List<String> first = new ArrayList<>();
            final List<String> second = new ArrayList<>();
            final List<List<String>> groups = List.of(first, second);
            for (int i = 0; i < 4 * JRedis.MGET_BATCH_SIZE + 3; i++) {
                final String key = i == 0 ? "" : "key-\uD83D\uDE03-" + i;
                keys.add(key);
                groups.get(shards.indexOf(reader.clientFor(utf8(key)))).add(key);
            }
            keys.addAll(List.copyOf(keys.subList(0, 200)));
            final List<List<String>> received = List.of(new ArrayList<>(), new ArrayList<>());
            for (int i = 0; i < shards.size(); i++) {
                final List<String> shardKeys = received.get(i);
                when(shards.get(i).mget(any(byte[][].class))).thenAnswer(invocation -> {
                    final Object[] requested = invocation.getArguments();
                    assertTrue(requested.length > 0 && requested.length <= JRedis.MGET_BATCH_SIZE);
                    final List<byte[]> replies = new ArrayList<>();
                    for (final Object raw : requested) {
                        final String key = new String((byte[]) raw, StandardCharsets.UTF_8);
                        shardKeys.add(key);
                        replies.add(reader.encode(key));
                    }
                    return replies;
                });
            }

            final Map<String, Object> found = reader.getBulk(keys);
            assertEquals(groups, received, "each distinct key must be fetched exactly once on its owning shard");
            assertEquals(first.size() + second.size(), found.size());
            for (final String key : keys) {
                assertEquals(key, found.get(key));
            }
            for (int i = 0; i < shards.size(); i++) {
                assertEquals(Math.ceilDiv(groups.get(i).size(), JRedis.MGET_BATCH_SIZE), invocationCount(shards.get(i), "mget"));
            }
        }

        @Test
        void multiShardBuiltInBulkReadBatchesDeterministicallyWithoutMutatingDispatchedArrays() {
            final com.landawn.abacus.parser.KryoParser kryo = com.landawn.abacus.parser.ParserFactory.createKryoParser();
            final JRedis<Object> sharded = newShardedCache("127.0.0.1:6379,127.0.0.1:6380");
            final List<byte[][]> capturedBatches = new ArrayList<>();
            for (final RedisClient shard : shards) {
                when(shard.mget(any(byte[][].class))).thenAnswer(invocation -> {
                    final Object[] raw = invocation.getArguments();
                    final byte[][] keysArr = new byte[raw.length][];
                    final List<byte[]> replies = new ArrayList<>(raw.length);
                    for (int i = 0; i < raw.length; i++) {
                        keysArr[i] = (byte[]) raw[i];
                        replies.add(kryo.encode(new String(keysArr[i], StandardCharsets.UTF_8)));
                    }
                    capturedBatches.add(keysArr);
                    return replies;
                });
            }

            final int totalKeys = 2_400;
            final List<String> keys = new ArrayList<>(totalKeys);
            for (int i = 0; i < totalKeys; i++) {
                keys.add("multi-" + i);
            }

            final java.util.Map<String, Object> result = sharded.getBulk(keys);
            assertEquals(totalKeys, result.size());
            for (final String key : keys) {
                assertEquals(key, result.get(key));
            }
            assertTrue(capturedBatches.size() >= 3, "expected at least 3 bounded MGET batches across 2 shards");
            for (final byte[][] batch : capturedBatches) {
                assertTrue(batch.length <= JRedis.MGET_BATCH_SIZE);
                for (final byte[] keyBytes : batch) {
                    assertTrue(keyBytes != null && keyBytes.length > 0);
                }
            }
        }

        /**
         * A bulk read splits each shard's keys into MGET commands of at most MGET_BATCH_SIZE keys, so a
         * very large read never blocks a shard with one unbounded command, and reassembles every result.
         */
        @Test
        void getBulkSplitsLargeReadsIntoBoundedMgetBatches() {
            final com.landawn.abacus.parser.KryoParser kryo = com.landawn.abacus.parser.ParserFactory.createKryoParser();
            final List<Integer> batchSizes = new ArrayList<>();
            when(mockJedis.mget(any(byte[][].class))).thenAnswer(invocation -> {
                final Object[] rawKeys = invocation.getArguments();
                batchSizes.add(rawKeys.length);
                final List<byte[]> replies = new ArrayList<>();
                for (final Object rawKey : rawKeys) {
                    replies.add(kryo.encode(new String((byte[]) rawKey, StandardCharsets.UTF_8)));
                }
                return replies;
            });

            final int keyCount = 2 * JRedis.MGET_BATCH_SIZE + 500;
            final List<String> keys = new ArrayList<>();
            for (int i = 0; i < keyCount; i++) {
                keys.add("key-" + i);
            }

            final java.util.Map<String, Object> result = cache.getBulk(keys);
            assertEquals(keyCount, result.size());
            for (final String key : keys) {
                assertEquals(key, result.get(key));
            }
            assertEquals(List.of(JRedis.MGET_BATCH_SIZE, JRedis.MGET_BATCH_SIZE, 500), batchSizes);
        }

        @Test
        void getBulkRejectsMalformedMgetRepliesBeforeDecodingAnyPayload() {
            final JRedis<Object> reader = Mockito.spy(cache);
            final byte[] value = cache.encode("unmatched");
            when(mockJedis.mget(any(byte[][].class))).thenReturn(null).thenReturn(List.of(value)).thenReturn(List.of(value, value, value));

            for (int i = 0; i < 3; i++) {
                assertThrows(JedisException.class, () -> reader.getBulk("a", "b"));
            }
            verify(reader, never()).decode(any());
        }

        @ParameterizedTest
        @ValueSource(strings = { "127.0.0.1:6379", "127.0.0.1:6379,127.0.0.1:6380" })
        void validatesLargeRequestsWithoutEncodingAllKeysUpFront(final String serverUrl) {
            final JRedis<Object> reader = newShardedCache(serverUrl);
            final com.sun.management.ThreadMXBean allocations = allocationCounter();

            final String prefix = "x".repeat(1024);
            final List<String> keys = new ArrayList<>();
            for (int i = 0; i < 2_000; i++) {
                keys.add(prefix + i);
            }
            keys.add("\uD800"); // Rejected before any batch is sent.
            assertThrows(IllegalArgumentException.class, () -> reader.getBulk(keys));

            // Eager encoding would copy more than 2 MB before detecting the invalid final key.
            final long threadId = Thread.currentThread().threadId();
            long allocated = Long.MAX_VALUE;
            for (int sample = 0; sample < 3; sample++) {
                final long before = allocations.getThreadAllocatedBytes(threadId);
                assertThrows(IllegalArgumentException.class, () -> reader.getBulk(keys));
                allocated = Math.min(allocated, allocations.getThreadAllocatedBytes(threadId) - before);
            }

            assertTrue(allocated < 1_000_000L, "bulk key validation allocated " + allocated + " bytes");
            Mockito.verifyNoInteractions(shards.toArray());
        }

        @Test
        void customRouterDoesNotReserveAFullBatchForEveryAlternateClient() {
            final com.sun.management.ThreadMXBean allocations = allocationCounter();
            final long threadId = Thread.currentThread().threadId();
            final RedisClient[] routes = new RedisClient[16];
            for (int i = 0; i < routes.length; i++) {
                routes[i] = Mockito.mock(RedisClient.class, Mockito.withSettings().stubOnly());
                when(routes[i].mget(any(byte[][].class))).thenAnswer(invocation -> Collections.nCopies(invocation.getArguments().length, null));
            }

            final class RoutedCache extends JRedis<Object> {
                int routed;
                long before;
                long allocated = Long.MAX_VALUE;

                RoutedCache() {
                    super("127.0.0.1:6379"); // The configured pool count does not predict the number of routes.
                }

                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    // Measure only the first batch allocation for each route, excluding the key
                    // snapshot and the mock driver's command and reply processing.
                    if (routed == 0) {
                        before = allocations.getThreadAllocatedBytes(threadId);
                    } else if (routed == routes.length) {
                        allocated = Math.min(allocated, allocations.getThreadAllocatedBytes(threadId) - before);
                    }
                    routed++;
                    return routes[keyBytes[0] - 'a'];
                }
            }

            final RoutedCache reader = new RoutedCache();
            additionalCaches.add(reader);
            final List<String> keys = new ArrayList<>();
            for (int i = 0; i < JRedis.MGET_BATCH_SIZE; i++) {
                keys.add(Character.toString('a' + i % routes.length) + i);
            }
            for (int sample = 0; sample < 3; sample++) {
                reader.routed = 0;
                assertTrue(reader.getBulk(keys).isEmpty());
                assertEquals(keys.size(), reader.routed);
            }

            // Two 1,000-reference arrays per route would cost at least 128 KB, even with compressed references.
            assertTrue(reader.allocated < 64_000L, "initial route allocation was " + reader.allocated + " bytes");
        }

        /**
         * getBulk routes keys through the protected {@code clientFor} hook, like get and put, so a subclass
         * that overrides routing reads in bulk from the backend it wrote to (grouping by the private shard
         * index would make {@code get("k")} find a value that {@code getBulk("k")} misses).
         */
        @Test
        void getBulkHonorsASubclassRoutingOverride() {
            final com.landawn.abacus.parser.KryoParser kryo = com.landawn.abacus.parser.ParserFactory.createKryoParser();
            final RedisClient alternate = Mockito.mock(RedisClient.class);
            final JRedis<Object> rerouted = new JRedis<>("localhost:6379") {
                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    return java.util.Arrays.equals(keyBytes, utf8("k")) ? alternate : super.clientFor(keyBytes);
                }
            };
            additionalCaches.add(rerouted);
            final RedisClient defaultShard = shards.get(shards.size() - 1);

            when(alternate.get(utf8("k"))).thenReturn(kryo.encode("alternate"));
            when(alternate.mget(any(byte[][].class))).thenReturn(java.util.Arrays.asList(kryo.encode("alternate")));
            when(defaultShard.mget(any(byte[][].class))).thenReturn(java.util.Arrays.asList(kryo.encode("default")));

            assertEquals("alternate", rerouted.get("k"));
            assertEquals(java.util.Map.of("k", "alternate"), rerouted.getBulk("k"));
            assertEquals(java.util.Map.of("k", "alternate", "other", "default"), rerouted.getBulk("k", "other"));
            Mockito.verify(alternate, Mockito.times(2)).mget(new byte[][] { utf8("k") });
            Mockito.verify(defaultShard).mget(new byte[][] { utf8("other") });
        }

        @Test
        void subclassEncodingCannotAliasInvalidKeysToValidOnes() {
            final RedisClient shard = Mockito.mock(RedisClient.class);
            final JRedis<Object> reader = new JRedis<>("test", List.of(shard)) {
                @Override
                protected byte[] getKeyBytes(final String key) {
                    return utf8("prefix:" + key);
                }
            };
            additionalCaches.add(reader);

            for (final String invalid : new String[] { null, "\uD800", "\uDC00" }) {
                assertThrows(IllegalArgumentException.class, () -> reader.get(invalid));
                assertThrows(IllegalArgumentException.class, () -> reader.put(invalid, 1, 0));
                assertThrows(IllegalArgumentException.class, () -> reader.incr(invalid, 1));
                assertThrows(IllegalArgumentException.class, () -> reader.getBulk("valid", invalid));
                assertThrows(IllegalArgumentException.class, () -> reader.getBulk(java.util.Arrays.asList("valid", invalid)));
            }
            Mockito.verifyNoInteractions(shard);
        }

        @ParameterizedTest
        @ValueSource(booleans = { true, false })
        void bulkReadStopsEncodingWhenTheIteratorOrEncoderDisconnects(final boolean closeInIterator) {
            final List<String> encoded = new ArrayList<>();
            final JRedis<Object> closing = new JRedis<>("localhost:6379") {
                @Override
                protected byte[] getKeyBytes(final String key) {
                    encoded.add(key);
                    if (!closeInIterator) {
                        disconnect();
                    }
                    return super.getKeyBytes(key);
                }

                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    throw new AssertionError("The pools were closed during key validation");
                }
            };
            additionalCaches.add(closing);
            final List<String> keys = new AbstractList<>() {
                @Override
                public String get(final int index) {
                    if (closeInIterator) {
                        closing.disconnect();
                    }
                    return index == 0 ? "first" : "second";
                }

                @Override
                public int size() {
                    return 2;
                }
            };

            assertThrows(IllegalStateException.class, () -> closing.getBulk(keys));
            assertEquals(closeInIterator ? List.of() : List.of("first"), encoded);
            verify(shards.getLast()).close();
        }

        @Test
        void disconnectWhileDecodingABatchStopsRoutingBeforeTheNextBatch() {
            final AtomicInteger routes = new AtomicInteger();
            final JRedis<Object> closing = new JRedis<>("localhost:6379") {
                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    routes.incrementAndGet();
                    return super.clientFor(keyBytes);
                }

                @Override
                protected Object decode(final byte[] bytes) {
                    disconnect();
                    return null;
                }
            };
            additionalCaches.add(closing);
            final RedisClient shard = shards.getLast();
            when(shard.mget(any(byte[][].class))).thenReturn(Collections.nCopies(JRedis.MGET_BATCH_SIZE, null));
            final List<String> keys = java.util.stream.IntStream.rangeClosed(0, JRedis.MGET_BATCH_SIZE).mapToObj(Integer::toString).toList();

            assertThrows(IllegalStateException.class, () -> closing.getBulk(keys));
            assertEquals(JRedis.MGET_BATCH_SIZE, routes.get());
            verify(shard).mget(any(byte[][].class));
            verify(shard).close();
        }
    }

    @Nested
    class WriteRoutingAndReentrancy {

        /**
         * The deprecated {@code set}/{@code delete} names are interface compatibility defaults. They must
         * bridge to the {@code put}/{@code remove} implementations, which are declared on the
         * package-private {@code AbstractJedisCacheClient} rather than on {@code JRedis} itself.
         */
        @SuppressWarnings("deprecation")
        @Test
        void legacySetAndDeleteBridgeToPutAndRemove() {
            when(mockJedis.set(any(byte[].class), any(byte[].class), any(SetParams.class))).thenReturn("OK");
            when(mockJedis.del(any(byte[].class))).thenReturn(1L);

            assertTrue(cache.set("legacy", "v", 60_000));
            assertTrue(cache.delete("legacy"));

            verify(mockJedis).set(eq(utf8("legacy")), any(byte[].class), eq(SetParams.setParams().px(60_000L)));
            verify(mockJedis).del(utf8("legacy"));
        }

        @Test
        void reentrantSerializationAndRoutingCannotOverwriteTheOuterKey() {
            final JRedis<Object> reentrant = new JRedis<>("localhost:6379") {
                private final byte[] scratch = new byte[1];

                @Override
                protected byte[] getKeyBytes(final String key) {
                    scratch[0] = (byte) key.charAt(0);
                    return scratch;
                }

                @Override
                protected byte[] encode(final Object value) {
                    get("b");
                    return utf8("value");
                }

                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    if (keyBytes[0] == 'c') {
                        get("d");
                    }
                    return super.clientFor(keyBytes);
                }
            };
            additionalCaches.add(reentrant);
            final RedisClient shard = shards.getLast();
            when(shard.set(utf8("a"), utf8("value"))).thenReturn("OK");

            assertTrue(reentrant.put("a", "value", 0));
            reentrant.remove("c");

            verify(shard).get(utf8("b"));
            verify(shard).get(utf8("d"));
            verify(shard).del(utf8("c"));
        }

        @Test
        void reentrantRoutingCannotOverwriteTheOuterValue() {
            final JRedis<Object> reentrant = new JRedis<>("localhost:6379") {
                private final byte[] scratch = new byte[1];

                @Override
                protected byte[] encode(final Object value) {
                    scratch[0] = (byte) value.toString().charAt(0);
                    return scratch;
                }

                @Override
                protected RedisClient clientFor(final byte[] keyBytes) {
                    if (keyBytes[0] == 'a') {
                        put("b", "y", 0);
                    }
                    return super.clientFor(keyBytes);
                }
            };
            additionalCaches.add(reentrant);
            final RedisClient shard = shards.getLast();
            // Match while the command is executing because the encoder reuses its buffer.
            when(shard.set(utf8("a"), utf8("x"))).thenReturn("OK");
            when(shard.set(utf8("a"), utf8("z"), SetParams.setParams().px(50))).thenReturn("OK");

            assertTrue(reentrant.put("a", "x", 0));
            assertTrue(reentrant.put("a", "z", 50));
            verify(shard, times(2)).set(eq(utf8("b")), any(byte[].class));
        }

        @ParameterizedTest
        @ValueSource(strings = { "put", "add", "replace" })
        void reentrantCommandCallbackCannotOverwriteTheOuterValue(final String operation) {
            final JRedis<Object> writer = new JRedis<>("localhost:6379") {
                private final byte[] scratch = new byte[1];

                @Override
                protected byte[] encode(final Object value) {
                    scratch[0] = (byte) value.toString().charAt(0);
                    return scratch;
                }
            };
            additionalCaches.add(writer);
            final RedisClient shard = shards.getLast();
            when(shard.set(utf8("inner"), utf8("y"))).thenReturn("OK");
            when(shard.set(eq(utf8("outer")), any(byte[].class), any(SetParams.class))).thenAnswer(call -> {
                // A Jedis key preprocessor may re-enter the wrapper before the payload goes on the wire.
                assertTrue(writer.put("inner", "y", 0));
                assertArrayEquals(utf8("x"), (byte[]) call.getArgument(1));
                return "OK";
            });

            assertTrue(switch (operation) {
                case "put" -> writer.put("outer", "x", 100);
                case "add" -> writer.add("outer", "x", 100);
                case "replace" -> writer.replace("outer", "x", 100);
                default -> throw new AssertionError(operation);
            });
        }
    }

    @Nested
    class FlushAll {

        @Test
        void flushAllSingleShardCallsFlushAll() {
            when(mockJedis.flushAll()).thenReturn("OK");

            cache.flushAll();

            verify(mockJedis).flushAll();
        }

        @Test
        void flushAllIteratesAllShards() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            assertEquals(2, shards.size());
            when(shards.get(0).flushAll()).thenReturn("OK");
            when(shards.get(1).flushAll()).thenReturn("OK");

            sharded.flushAll();

            verify(shards.get(0)).flushAll();
            verify(shards.get(1)).flushAll();
        }

        @Test
        void flushAllRejectsMissingAndUnexpectedAcknowledgementsButAttemptsEveryShard() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379");
            when(shards.get(0).flushAll()).thenReturn(null);
            when(shards.get(1).flushAll()).thenReturn("QUEUED");
            when(shards.get(2).flushAll()).thenReturn("OK");

            final JedisException failure = assertThrows(JedisException.class, sharded::flushAll);
            assertTrue(failure.getMessage().contains("FLUSHALL"));
            assertEquals(1, failure.getSuppressed().length);
            assertTrue(failure.getSuppressed()[0].getMessage().contains("QUEUED"));
            verify(shards.get(2)).flushAll();
        }

        @Test
        void flushAllContinuesWhenOneShardThrows() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            when(shards.get(0).flushAll()).thenThrow(new RuntimeException("shard 1 down"));
            when(shards.get(1).flushAll()).thenReturn("OK");

            RuntimeException thrown = assertThrows(RuntimeException.class, sharded::flushAll);
            assertEquals("shard 1 down", thrown.getMessage());
            // shard2 must still have been flushed even though shard1 threw
            verify(shards.get(1)).flushAll();
        }

        /**
         * A shard whose pool wait was interrupted (Jedis clears the status) must have the interrupt
         * restored, while the remaining shards are still attempted.
         */
        @Test
        void flushAllRestoresTheInterruptAShardPoolConsumedAndContinues() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            final JedisException interrupted = new JedisException("Could not get a resource from the pool", new InterruptedException());
            when(shards.get(0).flushAll()).thenThrow(interrupted);
            when(shards.get(1).flushAll()).thenReturn("OK");
            Thread.interrupted();

            try {
                assertSame(interrupted, assertThrows(JedisException.class, sharded::flushAll));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }

            verify(shards.get(1)).flushAll();
        }

        @Test
        void flushAllContinuesAfterADirectInterruptionFromASuppliedClient() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            final InterruptedException interrupted = new InterruptedException("pool wait");
            when(shards.getFirst().flushAll()).thenAnswer(_ -> {
                throw interrupted;
            });
            when(shards.getLast().flushAll()).thenReturn("OK");

            try {
                assertSame(interrupted, assertThrows(JedisException.class, sharded::flushAll).getCause());
                assertTrue(Thread.currentThread().isInterrupted());
                verify(shards.getLast()).flushAll();
            } finally {
                Thread.interrupted();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        @ResourceLock(LogCapture.RESOURCE)
        void flushAllStopsAfterConcurrentDisconnectWithoutReportingUnattemptedShards(final boolean shardFailed) {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379,h4:6379");
            final JedisException backendFailure = new JedisException("shard failed while disconnecting");
            when(shards.get(0).flushAll()).thenAnswer(call -> {
                final Thread closing = Thread.startVirtualThread(sharded::disconnect);
                assertTrue(closing.join(Duration.ofSeconds(5)));
                if (shardFailed) {
                    throw backendFailure;
                }
                return "OK";
            });
            try (LogCapture logs = new LogCapture(JRedis.class, Level.WARN)) {
                if (shardFailed) {
                    assertSame(backendFailure, assertThrows(JedisException.class, sharded::flushAll));
                    assertEquals(List.of("Redis flushAll() failure on shard index 0"), logs.messages());
                } else {
                    final IllegalStateException failure = assertThrows(IllegalStateException.class, sharded::flushAll);
                    assertEquals(0, failure.getSuppressed().length);
                    assertTrue(logs.messages().isEmpty());
                }
            }
            for (final RedisClient shard : shards.subList(1, shards.size())) {
                verify(shard, never()).flushAll();
                verify(shard).close();
            }
        }

        @Test
        void flushAllKeepsEarlierShardFailuresWhenDisconnectStopsDispatch() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379,h4:6379");
            final JedisException first = new JedisException("first shard failed");
            when(shards.get(0).flushAll()).thenThrow(first);
            when(shards.get(1).flushAll()).thenAnswer(call -> {
                sharded.disconnect();
                return "OK";
            });
            assertSame(first, assertThrows(JedisException.class, sharded::flushAll));
            assertEquals(1, first.getSuppressed().length);
            assertTrue(first.getSuppressed()[0] instanceof IllegalStateException);
            verify(shards.get(2), never()).flushAll();
            verify(shards.get(3), never()).flushAll();
        }

        @Test
        void flushAllRetainsAdditionalFailuresAsSuppressed() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379");
            final RuntimeException first = new RuntimeException("shard 1 down");
            final RuntimeException second = new RuntimeException("shard 2 down");
            when(shards.get(0).flushAll()).thenThrow(first);
            when(shards.get(1).flushAll()).thenThrow(second);
            when(shards.get(2).flushAll()).thenReturn("OK");

            final RuntimeException thrown = assertThrows(RuntimeException.class, sharded::flushAll);

            assertTrue(thrown == first);
            assertEquals(1, thrown.getSuppressed().length);
            assertTrue(thrown.getSuppressed()[0] == second);
            verify(shards.get(2)).flushAll();
        }

        @ParameterizedTest
        @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
        void fatalFlushOrDeferredCloseErrorKeepsEarlierShardFailures(final boolean earlierFailure, final boolean deferredClose) {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379");
            final JedisException first = new JedisException("first shard unavailable");
            final AssertionError fatal = new AssertionError("fatal shard failure");
            if (earlierFailure) {
                when(shards.get(0).flushAll()).thenThrow(first);
            } else {
                when(shards.get(0).flushAll()).thenReturn("OK");
            }
            if (deferredClose) {
                // The last active command closes all pools as it leaves the dispatch gate.
                when(shards.get(1).flushAll()).thenAnswer(_ -> {
                    sharded.disconnect();
                    return "OK";
                });
                doThrow(fatal).when(shards.get(1)).close();
            } else {
                when(shards.get(1).flushAll()).thenThrow(fatal);
            }
            try {
                assertSame(fatal, assertThrows(AssertionError.class, sharded::flushAll));
                assertArrayEquals(earlierFailure ? new Throwable[] { first } : new Throwable[0], fatal.getSuppressed());
                verify(shards.get(2), never()).flushAll();
            } finally {
                sharded.disconnect();
            }
            verify(shards.get(2)).close();
        }

        @Test
        void flushAllRecordsEachReusedFailureOnceAcrossShardsAndCalls() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379,h4:6379");
            final JedisException first = new JedisException("first shard unavailable");
            final JedisException original = new JedisException("earlier connection attempt");
            first.addSuppressed(original);
            final JedisException shared = new JedisException("offline");
            final JedisException distinct = new JedisException("offline");
            when(shards.get(0).flushAll()).thenThrow(first);
            when(shards.get(1).flushAll()).thenThrow(shared);
            when(shards.get(2).flushAll()).thenThrow(shared);
            when(shards.get(3).flushAll()).thenThrow(distinct);

            for (int attempt = 0; attempt < 2; attempt++) {
                assertSame(first, assertThrows(JedisException.class, sharded::flushAll));
                assertArrayEquals(new Throwable[] { original, shared, distinct }, first.getSuppressed());
            }
            for (final RedisClient shard : shards) {
                verify(shard, times(2)).flushAll();
            }
        }
    }

    @Nested
    class Disconnect {

        @Test
        void disconnectIsIdempotent() {
            cache.disconnect();
            cache.disconnect(); // safe to call again
            cache.closeClients(); // A subclass can invoke the protected hook again after detachment.

            // The underlying shard client should only be closed once.
            verify(mockJedis, times(1)).close();
        }

        @Test
        void disconnectPublishesShutdownBeforeClosingClient() {
            doAnswer(invocation -> {
                assertThrows(IllegalStateException.class, () -> cache.get("during-close"));
                assertThrows(IllegalStateException.class, () -> cache.clientFor(utf8("during-close")));
                return null;
            }).when(mockJedis).close();

            cache.disconnect();

            verify(mockJedis, never()).get(utf8("during-close"));
            assertThrows(IllegalStateException.class, () -> cache.getBulk());
            assertThrows(IllegalStateException.class, cache::flushAll);
            assertThrows(IllegalStateException.class, () -> cache.clientFor(utf8("after-close")));
            assertEquals("localhost:6379", cache.serverUrl());
        }

        @Test
        void disconnectAllowsACallbackToDisconnectAgainWhileThePoolCloses() {
            doAnswer(_ -> {
                final Thread callback = Thread.startVirtualThread(cache::disconnect);
                assertTrue(callback.join(Duration.ofSeconds(5)), "the pool close must not own the client lock");
                return null;
            }).when(mockJedis).close();

            cache.disconnect();
            verify(mockJedis, times(1)).close();
        }

        /**
         * {@link Throwable#addSuppressed(Throwable)} rejects self-suppression. If two shard clients
         * happen to throw the same reusable {@link Error} instance, cleanup must still attempt every
         * remaining shard and eventually rethrow that original error.
         */
        @Test
        void disconnectReusedErrorDoesNotAbortRemainingShardCleanup() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379,h4:6379,h5:6379");
            final AssertionError sharedFailure = new AssertionError("shared close failure");
            final AssertionError laterFailure = new AssertionError("later close failure");
            doThrow(sharedFailure).when(shards.get(0)).close();
            doThrow(sharedFailure).when(shards.get(1)).close();
            doThrow(laterFailure).when(shards.get(2)).close();
            doThrow(laterFailure).when(shards.get(3)).close();

            final Error thrown = assertThrows(Error.class, sharded::disconnect);

            assertSame(sharedFailure, thrown);
            assertArrayEquals(new Throwable[] { laterFailure }, thrown.getSuppressed());
            for (final RedisClient shard : shards) {
                verify(shard).close();
            }
        }

        /**
         * Regression: closing the JVM's last commons-pool2 pool cancels the shared evictor, and
         * {@code EvictionTimer.cancel} swallows the {@link InterruptedException} its termination wait
         * throws on an interrupted thread, so {@code disconnect()} returned with the caller's interrupt
         * status cleared. The close below clears the status the way that swallowed wait does.
         */
        @Test
        void disconnectKeepsTheCallersInterruptStatusWhenClosingAShardClearsIt() {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            doAnswer(JRedisTest::clearInterrupt).when(shards.get(1)).close();
            Thread.interrupted();

            try {
                Thread.currentThread().interrupt();
                sharded.disconnect();
                assertTrue(Thread.currentThread().isInterrupted(), "disconnect() must not clear the caller's interrupt status");
            } finally {
                Thread.interrupted();
            }

            verify(shards.get(0)).close();
            verify(shards.get(1)).close();

            // An uninterrupted caller stays uninterrupted.
            final JRedis<Object> other = newShardedCache("h3:6379");
            other.disconnect();
            org.junit.jupiter.api.Assertions.assertFalse(Thread.currentThread().isInterrupted());
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        @ResourceLock(LogCapture.RESOURCE)
        void loggingFailureCannotAbortLaterShards(final boolean disconnect) {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379");
            final RuntimeException first = new JedisException("shard unavailable");
            try (LogCapture logs = new LogCapture(JRedis.class, Level.WARN)) {
                final LoggingException diagnostic = logs.failOnWrite();
                if (disconnect) {
                    final AssertionError later = new AssertionError("second close failed");
                    doThrow(first).when(shards.get(0)).close();
                    doThrow(later).when(shards.get(1)).close();
                    assertSame(later, assertThrows(AssertionError.class, sharded::disconnect));
                    verify(shards.get(2)).close();
                } else {
                    when(shards.get(0).flushAll()).thenThrow(first);
                    when(shards.get(1).flushAll()).thenReturn("OK");
                    when(shards.get(2).flushAll()).thenReturn("OK");
                    assertSame(first, assertThrows(JedisException.class, sharded::flushAll));
                    verify(shards.get(1)).flushAll();
                    verify(shards.get(2)).flushAll();
                }
                assertArrayEquals(new Throwable[] { diagnostic }, first.getSuppressed());
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void interruptedCloseSurvivesClosingTheRemainingPools(final boolean wrapped) {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379");
            final InterruptedException interrupted = new InterruptedException("pool shutdown interrupted");
            doAnswer(_ -> {
                throw wrapped ? new JedisException(interrupted) : interrupted;
            }).when(shards.get(0)).close();
            doAnswer(JRedisTest::clearInterrupt).when(shards.get(1)).close();
            try {
                sharded.disconnect();
                assertTrue(Thread.currentThread().isInterrupted());
                verify(shards.get(1)).close();
            } finally {
                Thread.interrupted();
            }
        }

        @ParameterizedTest
        @ValueSource(strings = { "WARN", "OFF" })
        @ResourceLock(LogCapture.RESOURCE)
        void shardFailuresPreserveDiagnosticsAndContinueCleanup(final String level) {
            final JRedis<Object> sharded = newShardedCache("h1:6379,h2:6379,h3:6379,h4:6379");
            final RuntimeException sharedFlushFailure = new IllegalStateException("unavailable");
            when(shards.get(0).flushAll()).thenThrow(sharedFlushFailure);
            when(shards.get(1).flushAll()).thenThrow(sharedFlushFailure);
            when(shards.get(2).flushAll()).thenReturn("OK");
            when(shards.get(3).flushAll()).thenReturn("OK");
            final AssertionError firstCloseFailure = new AssertionError("second shard close");
            final AssertionError secondCloseFailure = new AssertionError("third shard close");
            doThrow(new IllegalStateException("first shard close")).when(shards.get(0)).close();
            doThrow(firstCloseFailure).when(shards.get(1)).close();
            doThrow(secondCloseFailure).when(shards.get(2)).close();

            try (LogCapture logs = new LogCapture(JRedis.class, Level.valueOf(level))) {
                assertSame(sharedFlushFailure, assertThrows(RuntimeException.class, sharded::flushAll));
                assertEquals(0, sharedFlushFailure.getSuppressed().length);
                for (final RedisClient shard : shards) {
                    verify(shard).flushAll();
                }

                assertSame(firstCloseFailure, assertThrows(AssertionError.class, sharded::disconnect));
                assertArrayEquals(new Throwable[] { secondCloseFailure }, firstCloseFailure.getSuppressed());
                sharded.disconnect();
                for (final RedisClient shard : shards) {
                    verify(shard, times(1)).close();
                }
                assertThrows(IllegalStateException.class, () -> sharded.get("after-close"));

                if ("WARN".equals(level)) {
                    assertEquals(3, logs.messages().size());
                    assertTrue(logs.messages().get(0).contains("shard index 0"));
                    assertTrue(logs.messages().get(1).contains("shard index 1"));
                    assertTrue(logs.messages().get(2).contains("Failed to close Redis client for shard index 0"));
                } else {
                    assertTrue(logs.messages().isEmpty());
                }
            }
        }
    }

    /**
     * Builds a multi-node {@link JRedis} and resets {@link #shards} first so that
     * {@code shards.get(0)} / {@code shards.get(1)} line up with the new cache's shard order.
     */
    private JRedis<Object> newShardedCache(final String serverUrl) {
        shards.clear();
        final JRedis<Object> sharded = new JRedis<>(serverUrl);
        additionalCaches.add(sharded);
        assertEquals(serverUrl.split(",").length, shards.size());
        return sharded;
    }

    /** A {@code close()} answer that clears the interrupt status, as commons-pool2's swallowed evictor wait does. */
    private static Object clearInterrupt(final org.mockito.invocation.InvocationOnMock invocation) {
        Thread.interrupted();
        return null;
    }

    private static int invocationCount(final Object mock, final String methodName) {
        return (int) Mockito.mockingDetails(mock).getInvocations().stream().filter(i -> i.getMethod().getName().equals(methodName)).count();
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static com.sun.management.ThreadMXBean allocationCounter() {
        final java.lang.management.ThreadMXBean platformBean = ManagementFactory.getThreadMXBean();
        assumeTrue(platformBean instanceof com.sun.management.ThreadMXBean);
        final com.sun.management.ThreadMXBean allocations = (com.sun.management.ThreadMXBean) platformBean;
        assumeTrue(allocations.isThreadAllocatedMemorySupported() && allocations.isThreadAllocatedMemoryEnabled());
        return allocations;
    }
}
