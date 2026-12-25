/*
 * Copyright (c) 2015, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.commons.pool2.PooledObjectFactory;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingConsumer;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.LogCapture;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.ParserFactory;

import redis.clients.jedis.CommandArguments;
import redis.clients.jedis.CommandFlagsRegistry;
import redis.clients.jedis.CommandObject;
import redis.clients.jedis.Connection;
import redis.clients.jedis.ConnectionPool;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.JedisClusterInfoCache;
import redis.clients.jedis.RedisClusterClient;
import redis.clients.jedis.exceptions.JedisAskDataException;
import redis.clients.jedis.exceptions.JedisBroadcastException;
import redis.clients.jedis.exceptions.JedisClusterOperationException;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.exceptions.JedisMovedDataException;
import redis.clients.jedis.executors.aggregators.MultiNodeResultAggregator;
import redis.clients.jedis.providers.ClusterConnectionProvider;
import redis.clients.jedis.util.JedisClusterCRC16;
import redis.clients.jedis.util.SafeEncoder;

/**
 * Cluster construction, routing, broadcast, and lifecycle tests. Most cases inject a mock client;
 * constructor cases also intercept topology discovery. Inherited operation contracts belong to
 * {@link AbstractJedisCacheClientTest}.
 */
class JRedisClusterTest {

    private RedisClusterClient mockCluster;
    private JRedisCluster<Object> cache;

    @BeforeEach
    void setUp() {
        mockCluster = mock(RedisClusterClient.class);
        // Injection constructor: no real cluster client is built, so no topology discovery happens.
        cache = new JRedisCluster<>("10.0.0.1:7000", mockCluster);
    }

    @AfterEach
    void closeClient() {
        cache.disconnect();
    }

    @Nested
    class Construction {

        @Test
        void defaultTimeoutConstructorCreatesAndClosesItsClusterClient() {
            try (MockedConstruction<ClusterConnectionProvider> providers = Mockito.mockConstruction(ClusterConnectionProvider.class);
                 MockedConstruction<RedisClusterClient> clients = Mockito.mockConstruction(RedisClusterClient.class)) {
                final JRedisCluster<Object> local = new JRedisCluster<>("127.0.0.1:7000");
                try {
                    assertEquals("127.0.0.1:7000", local.serverUrl());
                    assertEquals(1, clients.constructed().size());
                } finally {
                    local.disconnect();
                }
                verify(clients.constructed().get(0)).close();
            }
        }

        @Test
        void serverUrlReturnsConstructorValue() {
            assertEquals("10.0.0.1:7000", cache.serverUrl());
        }

        @Test
        void constructorRestoresInterruptConsumedByTheClusterProvider() {
            final JedisException interruptedFailure = new JedisException("cluster init interrupted", new InterruptedException());
            try (MockedConstruction<ClusterConnectionProvider> providerIntercept = Mockito.mockConstruction(ClusterConnectionProvider.class,
                    (provider, ctx) -> {
                        Thread.interrupted();
                        throw interruptedFailure;
                    })) {
                Thread.interrupted();
                final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new JRedisCluster<>("127.0.0.1:7000", 1_000));
                assertSame(interruptedFailure, thrown.getCause());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }

        @Test
        void successfulTopologyDiscoveryPreservesAnExistingInterrupt() {
            final RedisClusterClient.Builder builder = mock(RedisClusterClient.Builder.class, Mockito.RETURNS_SELF);
            final RedisClusterClient built = mock(RedisClusterClient.class);
            when(builder.build()).thenAnswer(invocation -> {
                Thread.interrupted(); // A failed pool wait can be hidden by a successful probe on another node.
                return built;
            });

            try (MockedStatic<RedisClusterClient> factory = Mockito.mockStatic(RedisClusterClient.class)) {
                factory.when(RedisClusterClient::builder).thenReturn(builder);
                Thread.currentThread().interrupt();
                final JRedisCluster<Object> local = new JRedisCluster<>("127.0.0.1:7000");
                try {
                    assertTrue(Thread.currentThread().isInterrupted());
                } finally {
                    local.disconnect();
                }
            } finally {
                Thread.interrupted();
            }
        }

        // Jedis derives the retry budget from the socket timeout, and zero means "wait forever".
        @Test
        @SuppressWarnings("unchecked")
        void unlimitedSocketTimeoutStillFollowsARedirect() {
            final HostAndPort newOwner = new HostAndPort("127.0.0.1", 7001);
            final Connection staleOwner = mock(Connection.class);
            when(staleOwner.executeCommand(any(CommandObject.class))).thenAnswer(invocation -> {
                // The retry deadline precedes this call. Let the wall clock tick, as a real round trip does.
                final Instant received = Instant.now();
                while (!Instant.now().isAfter(received)) {
                    Thread.onSpinWait();
                }
                throw new JedisMovedDataException("MOVED 7629 127.0.0.1:7001", newOwner, 7629);
            });
            final Connection owner = mock(Connection.class);
            when(owner.executeCommand(any(CommandObject.class))).thenReturn(5L);

            try (MockedConstruction<ClusterConnectionProvider> providers = Mockito.mockConstruction(ClusterConnectionProvider.class, (provider, ctx) -> {
                when(provider.getConnection(any(CommandArguments.class))).thenReturn(staleOwner);
                when(provider.getConnection(newOwner)).thenReturn(owner);
            })) {
                final JedisClientConfig unlimited = DefaultJedisClientConfig.builder().socketTimeoutMillis(0).build();
                final JRedisCluster<Object> local = new JRedisCluster<>("127.0.0.1:7000", unlimited, AbstractJedisCacheClient.buildPoolConfig(300L));
                try {
                    assertEquals(5L, local.incr("counter"));
                    verify(providers.constructed().get(0)).renewSlotCache(staleOwner);
                } finally {
                    local.disconnect();
                }
            }
        }

        @Test
        void injectionConstructorRejectsNullArguments() {
            assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>((String) null, mock(RedisClusterClient.class)));
            assertThrows(IllegalArgumentException.class, () -> new JRedisCluster<>("10.0.0.1:7000", (RedisClusterClient) null));
        }
    }

    @Nested
    class BulkReadsBySlot {

        @Test
        void duplicateSingleKeyAndEmptyBulkRequestsKeepTheSingleGetContract() {
            assertEquals(Map.of(), cache.getBulk(List.of()));
            Mockito.verifyNoInteractions(mockCluster);

            final String key = "tag:{\uD83D\uDE80}";
            when(mockCluster.get(utf8(key))).thenReturn(cache.encode("value"));
            assertEquals(Map.of(key, "value"), cache.getBulk(key, key));
            verify(mockCluster).get(utf8(key));
            Mockito.verifyNoMoreInteractions(mockCluster);
        }

        @Test
        void bulkReadsValidateAllKeysFirstAndEncodeEmptyAndUnicodeKeysOnDemand() {
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk("a", "\uD800"));
            Mockito.verifyNoInteractions(mockCluster);

            final String unicode = "key-\uD83D\uDE80";
            when(mockCluster.get(utf8(""))).thenReturn(cache.encode("empty"));
            when(mockCluster.get(utf8(unicode))).thenReturn(cache.encode("unicode"));
            assertEquals(Map.of("", "empty", unicode, "unicode"), cache.getBulk("", unicode, "", unicode));
            verify(mockCluster).get(utf8(""));
            verify(mockCluster).get(utf8(unicode));
        }

        @Test
        void getBulkBatchesSameSlotHashTaggedKeysWithMgetAndUsesGetForSingleKeySlots() {
            final KryoParser kryo = ParserFactory.createKryoParser();
            when(mockCluster.mget(any(byte[][].class))).thenAnswer(invocation -> {
                final Object[] raw = invocation.getArguments();
                final List<byte[]> replies = new ArrayList<>(raw.length);
                for (final Object o : raw) {
                    final String k = new String((byte[]) o, StandardCharsets.UTF_8);
                    replies.add("{tenant}:missing".equals(k) ? null : kryo.encode("val:" + k));
                }
                return replies;
            });
            when(mockCluster.get(utf8("{other}:solo"))).thenReturn(kryo.encode("val:solo"));

            final Map<String, Object> result = cache.getBulk("{tenant}:a", "{tenant}:b", "{tenant}:missing", "{other}:solo");
            assertEquals(Map.of("{tenant}:a", "val:{tenant}:a", "{tenant}:b", "val:{tenant}:b", "{other}:solo", "val:solo"), result);
            verify(mockCluster, times(1)).mget(any(byte[][].class));
            verify(mockCluster, times(1)).get(utf8("{other}:solo"));
        }

        @Test
        void interleavedSlotsKeepTheirOwnKeysAndFirstOccurrenceOrder() {
            // These distinct slots (15495, 15759, 16023) all share the same bucket in a six-key request.
            final List<String> tags = List.of("{a}", "{i}", "{p}");
            for (final String tag : tags) {
                when(mockCluster.mget(utf8(tag + ":1"), utf8(tag + ":2"))).thenReturn(List.of(cache.encode(tag + "1"), cache.encode(tag + "2")));
            }

            final Map<String, Object> result = cache.getBulk("{a}:1", "{i}:1", "{p}:1", "{p}:2", "{a}:2", "{i}:2");
            assertEquals(6, result.size());
            final var order = Mockito.inOrder(mockCluster);
            for (final String tag : tags) {
                assertEquals(tag + "1", result.get(tag + ":1"));
                assertEquals(tag + "2", result.get(tag + ":2"));
                order.verify(mockCluster).mget(utf8(tag + ":1"), utf8(tag + ":2"));
            }
            order.verifyNoMoreInteractions();
        }

        @Test
        void bulkReadsWithCustomEncodingUseTheEncodedKeysEvenWhenTheOriginalTagsMatch() {
            final JRedisCluster<Object> custom = new JRedisCluster<>("localhost:7000", mockCluster) {
                @Override
                protected byte[] getKeyBytes(final String key) {
                    return utf8(key.substring(key.lastIndexOf(':') + 1));
                }
            };
            try {
                when(mockCluster.get(utf8("a"))).thenReturn(cache.encode("value"));
                assertEquals(Map.of("{tag}:a", "value"), custom.getBulk("{tag}:a", "{tag}:b"));
                verify(mockCluster).get(utf8("a"));
                verify(mockCluster).get(utf8("b"));
                verify(mockCluster, never()).mget(any(byte[][].class));
            } finally {
                custom.disconnect();
            }
        }

        @Test
        void getBulkChecksClusterReplyCountBeforeDecodingAndConsumesSequentialRepliesInOrder() {
            final byte[] invalid = { 1 }; // Decoding this unmatched value would fail before checking the reply count.
            final List<byte[]> replies = new LinkedList<>(Arrays.asList(cache.encode("first"), null, cache.encode("last"))) {
                @Override
                public byte[] get(final int index) {
                    throw new AssertionError("indexed access makes linked replies quadratic");
                }
            };
            when(mockCluster.mget(any(byte[][].class))).thenReturn(null).thenReturn(List.of(invalid)).thenReturn(replies);

            for (int i = 0; i < 2; i++) {
                assertThrows(JedisException.class, () -> cache.getBulk("{tag}:a", "{tag}:b", "{tag}:c"));
            }
            assertEquals(Map.of("{tag}:a", "first", "{tag}:c", "last"), cache.getBulk("{tag}:a", "{tag}:b", "{tag}:c"));
        }

        @ParameterizedTest
        @ValueSource(ints = { 0, 1, 250 })
        void getBulkFlushesOnlyNonEmptySameSlotBatches(final int tailSize) {
            final KryoParser kryo = ParserFactory.createKryoParser();
            final List<Integer> batchSizes = new ArrayList<>();
            when(mockCluster.mget(any(byte[][].class))).thenAnswer(invocation -> {
                final Object[] raw = invocation.getArguments();
                batchSizes.add(raw.length);
                final List<byte[]> replies = new ArrayList<>(raw.length);
                for (final Object o : raw) {
                    replies.add(kryo.encode(new String((byte[]) o, StandardCharsets.UTF_8)));
                }
                return replies;
            });

            final int total = JRedis.MGET_BATCH_SIZE + tailSize;
            final List<String> keys = new ArrayList<>(total);
            for (int i = 0; i < total; i++) {
                keys.add("{same-slot}:" + i);
            }

            final Map<String, Object> result = cache.getBulk(keys);
            assertEquals(total, result.size());
            assertEquals(keys.getLast(), result.get(keys.getLast()));
            // Even a single leftover key must use MGET for consistent handling of non-string values.
            assertEquals(tailSize == 0 ? List.of(JRedis.MGET_BATCH_SIZE) : List.of(JRedis.MGET_BATCH_SIZE, tailSize), batchSizes);
            verify(mockCluster, never()).get(any(byte[].class));
        }

        @Test
        @ResourceLock("jedis-safe-encoder-default-charset")
        void utf8ClusterSlotMatchesUtf8BytesEvenWhenSafeEncoderDefaultCharsetIsAscii() {
            final Charset previous = SafeEncoder.DEFAULT_CHARSET;
            try {
                SafeEncoder.DEFAULT_CHARSET = StandardCharsets.US_ASCII;

                final List<String> samples = List.of("漢", "字", "{漢}:a", "{}:漢", "prefix:{tag}:suffix", "café", "emoji:\uD83D\uDE00", "{emoji:\uD83D\uDE00}:k",
                        "", "plain-ascii");
                for (final String sample : samples) {
                    final int expected = JedisClusterCRC16.getSlot(sample.getBytes(StandardCharsets.UTF_8));
                    assertEquals(expected, JRedisCluster.utf8ClusterSlot(sample), () -> "slot mismatch for: " + sample);
                }
                assertEquals(7257, JRedisCluster.utf8ClusterSlot("漢"));
                assertEquals(5053, JRedisCluster.utf8ClusterSlot("字"));

                // Because "漢" (7257) and "字" (5053) occupy different UTF-8 slots, bulk get must NOT group them into one MGET.
                final KryoParser kryo = ParserFactory.createKryoParser();
                when(mockCluster.get(utf8("漢"))).thenReturn(kryo.encode("v1"));
                when(mockCluster.get(utf8("字"))).thenReturn(kryo.encode("v2"));

                assertEquals(Map.of("漢", "v1", "字", "v2"), cache.getBulk("漢", "字"));
                verify(mockCluster, never()).mget(any(byte[][].class));
                verify(mockCluster, times(1)).get(utf8("漢"));
                verify(mockCluster, times(1)).get(utf8("字"));
            } finally {
                SafeEncoder.DEFAULT_CHARSET = previous;
            }
        }

        @Test
        void utf8ClusterSlotHandlesUnpairedHighSurrogatesWithoutReadingPastEnd() {
            final byte[] loneHighSurrogate = { (byte) 0xED, (byte) 0xA0, (byte) 0xBD };
            final int loneSlot = JedisClusterCRC16.getSlot(loneHighSurrogate);
            assertEquals(loneSlot, JRedisCluster.utf8ClusterSlot("\uD83D"));
            assertEquals(loneSlot, JRedisCluster.utf8ClusterSlot("{\uD83D}:suffix"));

            final byte[] followedByAscii = { (byte) 0xED, (byte) 0xA0, (byte) 0xBD, (byte) 'a' };
            assertEquals(JedisClusterCRC16.getSlot(followedByAscii), JRedisCluster.utf8ClusterSlot("\uD83Da"));

            final byte[] doubleHighSurrogate = { (byte) 0xED, (byte) 0xA0, (byte) 0xBD, (byte) 0xED, (byte) 0xA0, (byte) 0xBD };
            assertEquals(JedisClusterCRC16.getSlot(doubleHighSurrogate), JRedisCluster.utf8ClusterSlot("\uD83D\uD83D"));
        }
    }

    @Nested
    class SlotMigrationAndBatchFailures {

        @Test
        void nullMessageBatchFailurePropagatesWithoutRetrying() {
            final JedisDataException noMessage = new JedisDataException((String) null);
            when(mockCluster.mget(any(byte[][].class))).thenThrow(noMessage);

            assertSame(noMessage, assertThrows(JedisDataException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(1)).mget(any(byte[][].class));
        }

        @Test
        void exactTryAgainMessageRetriesBatchPerKey() {
            final byte[] first = cache.encode("first");
            final byte[] second = cache.encode("second");
            when(mockCluster.mget(any(byte[][].class))).thenThrow(new JedisDataException("TRYAGAIN")).thenReturn(List.of(first)).thenReturn(List.of(second));

            assertEquals(Map.of("{tag}:a", "first", "{tag}:b", "second"), cache.getBulk("{tag}:a", "{tag}:b"));
            verify(mockCluster, times(3)).mget(any(byte[][].class));
        }

        @Test
        void singleKeyTailMgetFailurePropagatesWithoutRetrying() {
            final int total = JRedis.MGET_BATCH_SIZE + 1;
            final List<String> keys = new ArrayList<>(total);
            for (int i = 0; i < total; i++) {
                keys.add("{tag}:" + i);
            }
            final JedisDataException tailFailure = new JedisDataException("TRYAGAIN slot migrating");
            when(mockCluster.mget(any(byte[][].class))).thenReturn(Collections.nCopies(JRedis.MGET_BATCH_SIZE, null)).thenThrow(tailFailure);

            assertSame(tailFailure, assertThrows(JedisDataException.class, () -> cache.getBulk(keys)));
            verify(mockCluster, times(2)).mget(any(byte[][].class));
        }

        @ParameterizedTest
        @ValueSource(strings = { "NOPERM this user has no permissions to run the 'mget' command", "TRYAGAIN_LATER" })
        void getBulkPropagatesOtherBatchRejectionsWithoutRetrying(final String message) {
            final JedisDataException rejected = new JedisDataException(message);
            rejected.addSuppressed(new JedisDataException("TRYAGAIN unrelated cleanup failure"));
            when(mockCluster.mget(any(byte[][].class))).thenThrow(rejected);

            assertSame(rejected, assertThrows(JedisDataException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(1)).mget(any(byte[][].class));
        }

        @Test
        void getBulkDoesNotRetryWhenABroadcastAlsoReportsANodeFailure() {
            // Jedis names the node only when a command runs out of cluster attempts.
            final JedisDataException migrating = new JedisDataException("TRYAGAIN slot migrating");
            final JedisBroadcastException failure = splitBatchFailure(migrating,
                    new JedisClusterOperationException("No more cluster attempts left.", new HostAndPort("127.0.0.1", 7001)));
            assertEquals(2, failure.getReplies().size());
            // The cause alone looks like a migration, so every reported error has to be checked.
            assertSame(migrating, failure.getCause());
            when(mockCluster.mget(any(byte[][].class))).thenThrow(failure).thenReturn(Collections.singletonList(null));

            assertSame(failure, assertThrows(JedisBroadcastException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(1)).mget(any(byte[][].class));
        }

        @Test
        void getBulkRetriesOnTryAgainBroadcastWithNullCause() {
            final byte[] encodedFirst = cache.encode("first");
            final byte[] encodedSecond = cache.encode("second");
            final JedisBroadcastException broadcast = new JedisBroadcastException();
            broadcast.addReply(new HostAndPort("10.0.0.1", 7000), List.of(encodedFirst));
            broadcast.addReply(new HostAndPort("10.0.0.2", 7000), new JedisDataException("TRYAGAIN Multiple keys request during rehashing of slot"));
            assertNull(broadcast.getCause());

            when(mockCluster.mget(any(byte[][].class))).thenThrow(broadcast).thenReturn(List.of(encodedFirst)).thenReturn(List.of(encodedSecond));

            assertEquals(Map.of("{tag}:a", "first", "{tag}:b", "second"), cache.getBulk("{tag}:a", "{tag}:b"));
            verify(mockCluster, times(3)).mget(any(byte[][].class));
        }

        @Test
        void getBulkDoesNotRetryOnNullCauseBroadcastWithoutTryAgainReplies() {
            final JedisBroadcastException empty = new JedisBroadcastException();
            assertNull(empty.getCause());
            when(mockCluster.mget(any(byte[][].class))).thenThrow(empty);
            assertSame(empty, assertThrows(JedisBroadcastException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(1)).mget(any(byte[][].class));

            Mockito.reset(mockCluster);
            final JedisBroadcastException successOnly = new JedisBroadcastException();
            successOnly.addReply(new HostAndPort("10.0.0.1", 7000), "OK");
            assertNull(successOnly.getCause());
            when(mockCluster.mget(any(byte[][].class))).thenThrow(successOnly);
            assertSame(successOnly, assertThrows(JedisBroadcastException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(1)).mget(any(byte[][].class));
        }

        /** Redis error replies carry no node, so Jedis keeps only the last one from a batch split across slots. */
        @Test
        void getBulkRetryReportsAPersistentFailureThatJedisDroppedFromTheBroadcast() {
            final JedisDataException migrating = new JedisDataException("TRYAGAIN slot migrating");
            final JedisDataException denied = new JedisDataException("NOPERM this user has no permissions to access one of the keys");

            final JedisBroadcastException visible = splitBatchFailure(migrating, denied);
            when(mockCluster.mget(any(byte[][].class))).thenThrow(visible);
            assertSame(visible, assertThrows(JedisBroadcastException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(1)).mget(any(byte[][].class));

            Mockito.reset(mockCluster);
            final JedisBroadcastException hidden = splitBatchFailure(denied, migrating);
            assertEquals(List.of(migrating), List.copyOf(hidden.getReplies().values()));
            when(mockCluster.mget(any(byte[][].class))).thenThrow(hidden).thenReturn(List.of(cache.encode("first"))).thenThrow(denied);
            assertSame(denied, assertThrows(JedisDataException.class, () -> cache.getBulk("{tag}:a", "{tag}:b")));
            verify(mockCluster, times(3)).mget(any(byte[][].class));
        }

        @Test
        void decoderFailureAfterAnEarlierHitCannotTriggerSlotMigrationRetries() {
            final JedisDataException failure = new JedisDataException("TRYAGAIN Multiple keys request during rehashing of slot");
            final byte[] first = cache.encode("before");
            final byte[] second = cache.encode("second");
            when(mockCluster.mget(any(byte[][].class))).thenReturn(List.of(first, second)).thenReturn(Collections.singletonList(null));

            // A decoder can consult a different Redis cache. Its failure belongs to that lookup.
            final JRedisCluster<Object> reader = Mockito.spy(cache);
            Mockito.doThrow(failure).when(reader).decode(second);
            assertSame(failure, assertThrows(JedisDataException.class, () -> reader.getBulk("{tag}:a", "{tag}:b")));
            verify(reader).decode(first);
            verify(mockCluster, times(1)).mget(any(byte[][].class));
        }

        @Test
        void singleKeyMigrationRetryFailureStopsTheBatch() {
            final JedisDataException failure = new JedisDataException("TRYAGAIN");
            when(mockCluster.mget(any(byte[][].class))).thenThrow(new JedisDataException("TRYAGAIN slot migrating")).thenThrow(failure);
            assertSame(failure, assertThrows(JedisDataException.class, () -> cache.getBulk(List.of("{tag}:a", "{tag}:b"))));
            verify(mockCluster, times(2)).mget(any(byte[][].class));
            verify(mockCluster).mget(utf8("{tag}:a"));
        }

        // While a slot migrates, Redis answers MGET with TRYAGAIN unless one node holds every key. Jedis
        // does not retry that reply, but does follow the ASK redirection that a one-key MGET receives.
        @Test
        @SuppressWarnings("unchecked")
        void getBulkReadsKeysIndividuallyWhileTheirSlotMigrates() {
            final HostAndPort importing = new HostAndPort("127.0.0.1", 7001);
            final Map<String, byte[]> sourceKeys = Map.of("{tag}:unmoved", cache.encode("old owner"));
            final Map<String, byte[]> targetKeys = Map.of("{tag}:moved", cache.encode("new owner"));
            final Connection source = mock(Connection.class);
            final Connection target = mock(Connection.class);
            when(source.executeCommand(any(CommandObject.class))).thenAnswer(invocation -> {
                final List<byte[]> values = replyFrom(sourceKeys, invocation.getArgument(0));
                if (!values.contains(null)) {
                    return values;
                }
                if (values.stream().allMatch(Objects::isNull)) {
                    throw new JedisAskDataException("ASK 8338 127.0.0.1:7001", importing, 8338);
                }
                throw new JedisDataException("TRYAGAIN Multiple keys request during rehashing of slot");
            });
            when(target.executeCommand(any(CommandObject.class))).thenAnswer(invocation -> {
                final List<byte[]> values = replyFrom(targetKeys, invocation.getArgument(0));
                if (values.size() > 1 && values.contains(null)) {
                    throw new JedisDataException("TRYAGAIN Multiple keys request during rehashing of slot");
                }
                return values;
            });
            final ClusterConnectionProvider provider = mock(ClusterConnectionProvider.class);
            when(provider.getConnection(any(CommandArguments.class))).thenReturn(source);
            when(provider.getConnection(importing)).thenReturn(target);
            final RedisClusterClient cluster = RedisClusterClient.builder()
                    .nodes(Set.of(new HostAndPort("127.0.0.1", 7000)))
                    .connectionProvider(provider)
                    .maxTotalRetriesDuration(Duration.ofSeconds(10))
                    .build();
            final JRedisCluster<Object> migrating = new JRedisCluster<>("127.0.0.1:7000", cluster);

            try {
                assertEquals(Map.of("{tag}:unmoved", "old owner", "{tag}:moved", "new owner"),
                        migrating.getBulk("{tag}:unmoved", "{tag}:moved", "{tag}:missing"));
                // The importing node rejects a batch on its own when all keys have left the old owner.
                assertEquals(Map.of("{tag}:moved", "new owner"), migrating.getBulk("{tag}:moved", "{tag}:missing"));
            } finally {
                migrating.disconnect();
            }
        }
    }

    @Nested
    class RoutingAndCommandRetries {

        @Test
        void allKeysRouteToTheSingleClusterClient() {
            // JRedisCluster does no client-side sharding: every key is dispatched to the one cluster
            // client, which routes by hash slot server-side.
            when(mockCluster.get(any(byte[].class))).thenReturn(null);

            cache.get("a");
            cache.get("b");
            cache.get("c");

            verify(mockCluster, times(3)).get(any(byte[].class));
        }

        @Test
        void clientForPreservesIgnoredNullKey() {
            assertSame(mockCluster, cache.clientFor(null));
        }

        @Test
        void builtInCounterValidatesTheOriginalKeyAndDeltaBeforeDispatch() {
            final String key = "counter:\uD83D\uDE80";
            assertThrows(IllegalArgumentException.class, () -> cache.incr(key, -1));
            assertThrows(IllegalArgumentException.class, () -> cache.decr("counter:\uD83D", 1));
            Mockito.verifyNoInteractions(mockCluster);

            when(mockCluster.incrBy(utf8(key), 0L)).thenReturn(8L);
            when(mockCluster.decrBy(utf8(key), 3L)).thenReturn(5L);
            assertEquals(8L, cache.incr(key, 0));
            assertEquals(5L, cache.decr(key, 3));
            verify(mockCluster).incrBy(utf8(key), 0L);
            verify(mockCluster).decrBy(utf8(key), 3L);
        }

        @Test
        void successfulFallbackPreservesAnExistingInterruptForObjectAndPrimitiveCommands() {
            when(mockCluster.get(utf8("k"))).thenAnswer(invocation -> {
                Thread.interrupted(); // Simulate a discarded interrupted attempt followed by a successful retry.
                return null;
            });
            when(mockCluster.incr(utf8("k"))).thenAnswer(invocation -> {
                Thread.interrupted();
                return 2L;
            });
            try {
                Thread.currentThread().interrupt();
                assertNull(cache.get("k"));
                assertTrue(Thread.currentThread().isInterrupted());
                assertEquals(2L, cache.incr("k"));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }

        /**
         * Regression test: when a key's slot has no pool, Jedis falls back to a random primary
         * ({@code ClusterConnectionProvider.getConnection()}), which reports a node's failed pool wait
         * only as a <em>suppressed</em> exception of "No reachable node in cluster.", not as a cause, so
         * the interrupt that wait consumed used to be lost. Real Jedis client, executor, connection
         * provider, and pool; only the topology cache and the seed connection are stubbed.
         */
        @Test
        void interruptConsumedByTheRandomPrimaryFallbackIsRestored() throws Throwable {
            withRandomPrimaryFallbackIntoAnExhaustedPool(real -> {
                Thread.interrupted();

                try {
                    Thread.currentThread().interrupt();
                    final JedisClusterOperationException failure = assertThrows(JedisClusterOperationException.class, () -> real.get("key"));

                    // Pin the Jedis shape this fix depends on: the interrupt is reachable only through a suppressed exception.
                    assertNull(failure.getCause());
                    assertInstanceOf(InterruptedException.class, failure.getSuppressed()[0].getCause());
                    assertTrue(Thread.currentThread().isInterrupted(), "the interrupt the pool wait consumed must be restored");
                } finally {
                    Thread.interrupted();
                }
            });
        }

        /**
         * Regression test, end to end through {@link DistributedCache}: the interrupt that the
         * random-primary fallback reports only as a suppressed exception must also keep the read out of the
         * circuit breaker. Recognizing it only in the cause chain counted the caller's interrupt as a
         * backend failure, which with a threshold of 1 opened the circuit for every thread.
         */
        @Test
        void interruptReportedOnlyAsSuppressedByTheRandomPrimaryFallbackIsNotCountedByTheBreaker() throws Throwable {
            withRandomPrimaryFallbackIntoAnExhaustedPool(real -> {
                final DistributedCache<String, Object> distributed = new DistributedCache<>(real, "", 1, 60_000L);

                try {
                    final Object closedState = DistributedCacheBreakerAccess.breakerState(distributed);
                    Thread.interrupted();

                    try {
                        Thread.currentThread().interrupt();
                        assertNull(distributed.getOrNull("key"));
                        assertTrue(Thread.currentThread().isInterrupted(), "the interrupt the pool wait consumed must be restored");
                    } finally {
                        Thread.interrupted();
                    }

                    assertSame(closedState, DistributedCacheBreakerAccess.breakerState(distributed));

                    // The circuit is still closed, so an uninterrupted read reaches the cluster again; its genuine
                    // pool timeout is then recorded, which an open circuit (no backend call) would not do.
                    assertNull(distributed.getOrNull("key"));
                    assertEquals(1, DistributedCacheBreakerAccess.failedCounter(distributed));
                } finally {
                    distributed.close();
                }
            });
        }

        /** End to end: a get whose pool wait was interrupted is a miss that leaves the breaker closed. */
        @Test
        void interruptedPoolWaitIsNotCountedByTheDistributedCacheBreaker() throws Exception {
            when(mockCluster.get(any(byte[].class))).thenThrow(new JedisException("Could not get a resource from the pool", new InterruptedException()));
            final DistributedCache<String, Object> distributed = new DistributedCache<>(cache, "", 0, 60_000L);
            final Object closedState = DistributedCacheBreakerAccess.breakerState(distributed);
            Thread.interrupted();

            try {
                assertEquals(null, distributed.getOrNull("key"));
                assertTrue(Thread.currentThread().isInterrupted(), "the interrupt Jedis consumed must be restored");
            } finally {
                Thread.interrupted();
            }

            assertSame(closedState, DistributedCacheBreakerAccess.breakerState(distributed));
        }

        @Test
        @SuppressWarnings("unchecked")
        void addReturnsFalseWhenClusterRetryCommitsFirstAttemptLosesReplyAndRetriesSetNx() {
            // Drive Jedis's real RedisClusterClient + ClusterCommandExecutor retry loop over a fake
            // server connection that honors actual SET arguments (NX, PX) and GET.
            final Map<String, byte[]> serverStore = new HashMap<>();
            final AtomicInteger setAttempts = new AtomicInteger();
            final AtomicBoolean observedNx = new AtomicBoolean();
            final AtomicLong observedPx = new AtomicLong(-1L);

            final Connection mockConnection = mock(Connection.class);
            when(mockConnection.executeCommand(any(CommandObject.class))).thenAnswer(invocation -> {
                final CommandObject<?> cmd = invocation.getArgument(0);
                final CommandArguments args = cmd.getArguments();
                final String commandName = new String(args.get(0).getRaw(), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
                final String key = new String(args.get(1).getRaw(), StandardCharsets.UTF_8);

                if ("SET".equals(commandName)) {
                    final byte[] value = args.get(2).getRaw();
                    boolean nx = false;
                    for (int i = 3; i < args.size(); i++) {
                        final String opt = new String(args.get(i).getRaw(), StandardCharsets.US_ASCII).toUpperCase(Locale.ROOT);
                        if ("NX".equals(opt)) {
                            nx = true;
                        } else if ("PX".equals(opt) && i + 1 < args.size()) {
                            observedPx.set(Long.parseLong(new String(args.get(++i).getRaw(), StandardCharsets.US_ASCII)));
                        }
                    }
                    observedNx.set(nx);

                    final int attempt = setAttempts.incrementAndGet();
                    final boolean inserted;
                    if (nx) {
                        inserted = serverStore.putIfAbsent(key, value.clone()) == null;
                    } else {
                        serverStore.put(key, value.clone());
                        inserted = true;
                    }
                    if (attempt == 1) {
                        // Server committed attempt 1, then the socket dropped before the reply reached Jedis;
                        // Jedis's ClusterCommandExecutor catches JedisConnectionException and retries SET NX.
                        throw new JedisConnectionException("simulated lost reply after commit");
                    }
                    return inserted ? "OK" : null;
                }

                if ("GET".equals(commandName)) {
                    final byte[] stored = serverStore.get(key);
                    return stored == null ? null : stored.clone();
                }

                throw new AssertionError("Unexpected Redis command: " + commandName);
            });

            final ClusterConnectionProvider mockProvider = mock(ClusterConnectionProvider.class);
            when(mockProvider.getConnection(any(CommandArguments.class))).thenReturn(mockConnection);
            when(mockProvider.getConnection()).thenReturn(mockConnection);
            when(mockProvider.getConnectionFromSlot(anyInt())).thenReturn(mockConnection);
            when(mockProvider.getConnection(any(HostAndPort.class))).thenReturn(mockConnection);

            final RedisClusterClient realCluster = RedisClusterClient.builder()
                    .nodes(Set.of(new HostAndPort("127.0.0.1", 7000)))
                    .connectionProvider(mockProvider)
                    .maxAttempts(3)
                    .maxTotalRetriesDuration(Duration.ofMillis(500))
                    .build();

            final JRedisCluster<String> realCache = new JRedisCluster<>("127.0.0.1:7000", realCluster);
            try {
                assertFalse(realCache.add("k", "token-1", 5_000L));
                assertEquals(2, setAttempts.get(), "Jedis ClusterCommandExecutor must have retried SET NX once");
                assertTrue(observedNx.get(), "add() must transmit NX to Redis");
                assertEquals(5_000L, observedPx.get(), "add() must transmit PX expiration to Redis");
                // As documented in add()'s Javadoc, verifying via get() detects that our token was committed.
                assertEquals("token-1", realCache.get("k"));
            } finally {
                realCache.disconnect();
            }
        }
    }

    @Nested
    class FlushAll {

        @Test
        void flushAllBroadcastsToCluster() {
            when(mockCluster.flushAll()).thenReturn("OK");

            cache.flushAll();

            verify(mockCluster).flushAll();
        }

        @Test
        void flushAllWithNoKnownPrimariesCannotReportSuccess() {
            // Keep the real Jedis broadcast aggregator. An empty topology returns null without
            // issuing any commands, even though no exception was thrown by the driver.
            try (MockedConstruction<ClusterConnectionProvider> providers = Mockito.mockConstruction(ClusterConnectionProvider.class)) {
                final JRedisCluster<Object> local = new JRedisCluster<>("127.0.0.1:7000");
                try {
                    final JedisException failure = assertThrows(JedisException.class, local::flushAll);
                    assertTrue(failure.getMessage().contains("FLUSHALL"));
                    verify(providers.constructed().getFirst()).getPrimaryNodesConnectionMap();
                } finally {
                    local.disconnect();
                }
            }
        }

        @Test
        void flushAllPropagatesBroadcastFailure() {
            when(mockCluster.flushAll()).thenThrow(new RuntimeException("cluster down"));

            RuntimeException thrown = assertThrows(RuntimeException.class, cache::flushAll);
            assertEquals("cluster down", thrown.getMessage());
        }

        /** A node's interrupted pool wait arrives as a broadcast reply; the interrupt must be restored. */
        @Test
        void flushAllRestoresTheInterruptReportedInABroadcastReply() {
            final JedisBroadcastException broadcast = new JedisBroadcastException();
            broadcast.addReply(new HostAndPort("10.0.0.1", 7000), "OK");
            broadcast.addReply(new HostAndPort("10.0.0.2", 7000), new JedisException("Could not get a resource from the pool", new InterruptedException()));
            when(mockCluster.flushAll()).thenThrow(broadcast);
            Thread.interrupted();

            try {
                assertSame(broadcast, assertThrows(JedisBroadcastException.class, cache::flushAll));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Nested
    class Disconnect {

        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void disconnectIsIdempotent() {
            try (LogCapture logs = new LogCapture(JRedisCluster.class, Level.WARN)) {
                cache.disconnect();
                cache.disconnect();
                cache.closeClients(); // Repeating the hook must not log a failure for an already detached client.
                assertTrue(logs.messages().isEmpty());
            }
            verify(mockCluster, times(1)).close();
        }

        @Test
        void disconnectPublishesShutdownBeforeClosingClusterClient() {
            doAnswer(invocation -> {
                assertThrows(IllegalStateException.class, cache::flushAll);
                assertThrows(IllegalStateException.class, () -> cache.get("during-close"));
                assertThrows(IllegalStateException.class, () -> cache.clientFor(null));
                return null;
            }).when(mockCluster).close();

            cache.disconnect();

            verify(mockCluster, never()).flushAll();
            verify(mockCluster, never()).get(utf8("during-close"));
            assertThrows(IllegalStateException.class, () -> cache.clientFor(null));
            assertEquals("10.0.0.1:7000", cache.serverUrl());
        }

        /**
         * Closing the cluster client closes every node's pool; closing the JVM's last commons-pool2 pool
         * clears an interrupted caller's status (its evictor shutdown swallows the InterruptedException).
         * The close below clears the status the same way; disconnect() must re-assert it.
         */
        @Test
        void disconnectKeepsTheCallersInterruptStatusWhenClosingTheClusterClearsIt() {
            doAnswer(invocation -> {
                Thread.interrupted();
                return null;
            }).when(mockCluster).close();
            Thread.interrupted();

            try {
                Thread.currentThread().interrupt();
                cache.disconnect();
                assertTrue(Thread.currentThread().isInterrupted(), "disconnect() must not clear the caller's interrupt status");
            } finally {
                Thread.interrupted();
            }

            verify(mockCluster).close();
        }

        @ParameterizedTest
        @ValueSource(strings = { "WARN", "OFF" })
        @ResourceLock(LogCapture.RESOURCE)
        void disconnectRemainsTerminalWhenTheClusterCloseFails(final String level) {
            final RedisClusterClient delegate = mock(RedisClusterClient.class);
            Mockito.doThrow(new IllegalStateException("close failed")).when(delegate).close();
            final JRedisCluster<String> local = new JRedisCluster<>("127.0.0.1:7000", delegate);
            try (LogCapture logs = new LogCapture(JRedisCluster.class, Level.valueOf(level))) {
                local.disconnect();
                local.disconnect();
                verify(delegate, times(1)).close();
                assertThrows(IllegalStateException.class, () -> local.get("key"));
                assertThrows(IllegalStateException.class, local::flushAll);
                assertEquals("WARN".equals(level) ? 1 : 0, logs.messages().size());
                if ("WARN".equals(level)) {
                    assertTrue(logs.messages().get(0).contains("Failed to close the Redis Cluster client"));
                }
            }
        }

        @Test
        void disconnectDuringEncodingCannotDispatchToAClosedCluster() {
            final JRedisCluster<Object> writer = new JRedisCluster<>("localhost:7000", mockCluster) {
                @Override
                protected byte[] encode(final Object value) {
                    disconnect();
                    return super.encode(value);
                }
            };

            assertThrows(IllegalStateException.class, () -> writer.put("a", "v", 0));
            verify(mockCluster).close();
            Mockito.verifyNoMoreInteractions(mockCluster);
        }

        @Test
        void disconnectDuringRoutingCannotDispatchACounter() {
            final JRedisCluster<Object> counter = new JRedisCluster<>("localhost:7000", mockCluster) {
                @Override
                protected RedisClusterClient clientFor(final byte[] keyBytes) {
                    disconnect();
                    return super.clientFor(keyBytes);
                }
            };

            assertThrows(IllegalStateException.class, () -> counter.incr("a", 2));
            verify(mockCluster).close();
            Mockito.verifyNoMoreInteractions(mockCluster);
        }

        @Test
        void disconnectDuringBulkReadPreventsTheNextGet() {
            when(mockCluster.get(utf8("a"))).thenAnswer(_ -> {
                cache.disconnect();
                verify(mockCluster, never()).close();
                return null;
            });

            assertThrows(IllegalStateException.class, () -> cache.getBulk("a", "b"));
            verify(mockCluster).close();
            verify(mockCluster, never()).get(utf8("b"));
        }

        @Test
        void disconnectDefersClosureUntilBothInFlightCommandsFinish() throws Exception {
            final CountDownLatch started = new CountDownLatch(2);
            final CountDownLatch finishGet = new CountDownLatch(1);
            final CountDownLatch finishCounter = new CountDownLatch(1);
            when(mockCluster.get(utf8("a"))).thenAnswer(_ -> {
                started.countDown();
                assertTrue(finishGet.await(10, TimeUnit.SECONDS));
                return null;
            });
            when(mockCluster.decr(utf8("b"))).thenAnswer(_ -> {
                started.countDown();
                assertTrue(finishCounter.await(10, TimeUnit.SECONDS));
                return -1L;
            });

            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                final var first = executor.submit(() -> cache.get("a"));
                final var last = executor.submit(() -> cache.decr("b"));
                try {
                    assertTrue(started.await(5, TimeUnit.SECONDS));
                    executor.submit(cache::disconnect).get(5, TimeUnit.SECONDS);
                    assertThrows(IllegalStateException.class, cache::flushAll);
                    verify(mockCluster, never()).close();
                    finishGet.countDown();
                    assertNull(first.get(5, TimeUnit.SECONDS));
                    verify(mockCluster, never()).close();
                    finishCounter.countDown();
                    assertEquals(-1L, last.get(5, TimeUnit.SECONDS));
                    cache.disconnect();
                    verify(mockCluster).close();
                } finally {
                    finishGet.countDown();
                    finishCounter.countDown();
                }
            }
        }

        @Test
        void deferredShutdownDoesNotSuppressTheSameDriverErrorOntoItself() {
            final Error failure = new AssertionError("shared failure");
            when(mockCluster.incr(utf8("a"))).thenAnswer(_ -> {
                cache.disconnect();
                throw failure;
            });
            doAnswer(_ -> {
                throw failure;
            }).when(mockCluster).close();

            assertSame(failure, assertThrows(Error.class, () -> cache.incr("a")));
            assertEquals(0, failure.getSuppressed().length);
            verify(mockCluster).close();
        }

        @Test
        void deferredShutdownErrorIsVisibleToTheLastSuccessfulCommand() {
            final Error failure = new AssertionError("close failed");
            when(mockCluster.incr(utf8("a"))).thenAnswer(_ -> {
                cache.disconnect();
                return 42L;
            });
            doAnswer(_ -> {
                throw failure;
            }).when(mockCluster).close();

            assertSame(failure, assertThrows(Error.class, () -> cache.incr("a")));
            verify(mockCluster).close();
        }

        @Test
        void failedCommandCompletesDeferredShutdownAndKeepsItsInterruptAndPrimaryFailure() {
            final JedisException failure = new JedisException("command failed", new InterruptedException());
            final Error cleanup = new AssertionError("cleanup failed");
            when(mockCluster.flushAll()).thenAnswer(_ -> {
                cache.disconnect();
                verify(mockCluster, never()).close();
                throw failure;
            });
            doAnswer(_ -> {
                Thread.interrupted();
                throw cleanup;
            }).when(mockCluster).close();
            try {
                assertSame(failure, assertThrows(JedisException.class, cache::flushAll));
                assertTrue(Thread.currentThread().isInterrupted());
                assertEquals(List.of(cleanup), List.of(failure.getSuppressed()));
            } finally {
                Thread.interrupted();
            }
            cache.disconnect();
            verify(mockCluster).close();
        }
    }

    private static byte[] utf8(final String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Aggregates errors as Jedis does for an MGET that a key preprocessor splits across slots. */
    private static JedisBroadcastException splitBatchFailure(final Exception... errors) {
        final MultiNodeResultAggregator<List<byte[]>> replies = new MultiNodeResultAggregator<>(CommandFlagsRegistry.ResponsePolicy.DEFAULT);
        for (final Exception error : errors) {
            replies.addError(error);
        }
        return assertThrows(JedisBroadcastException.class, replies::getResult);
    }

    private static List<byte[]> replyFrom(final Map<String, byte[]> stored, final CommandObject<?> command) {
        final List<byte[]> values = new ArrayList<>();
        for (int i = 1; i < command.getArguments().size(); i++) {
            values.add(stored.get(new String(command.getArguments().get(i).getRaw(), StandardCharsets.UTF_8)));
        }
        return values;
    }

    /**
     * Runs {@code test} against a real cluster client (real Jedis client, executor, connection provider,
     * and pool; only the topology cache and the seed connection are stubbed) whose only node pool is
     * exhausted. No slot is mapped, so every keyed command takes the random-primary fallback, and its pool
     * wait times out after 10 ms, or fails at once on an interrupted thread.
     */
    private static void withRandomPrimaryFallbackIntoAnExhaustedPool(final ThrowingConsumer<JRedisCluster<Object>> test) throws Throwable {
        final GenericObjectPoolConfig<Connection> poolConfig = new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(1);
        poolConfig.setMaxWait(Duration.ofMillis(10));
        poolConfig.setJmxEnabled(false);
        @SuppressWarnings("unchecked")
        final PooledObjectFactory<Connection> factory = mock(PooledObjectFactory.class);
        when(factory.makeObject()).thenAnswer(invocation -> new DefaultPooledObject<>(mock(Connection.class)));

        try (ConnectionPool exhausted = new ConnectionPool(factory, poolConfig);
             MockedConstruction<JedisClusterInfoCache> topology = Mockito.mockConstruction(JedisClusterInfoCache.class,
                     (slots, context) -> when(slots.getShuffledPrimaryNodesPool()).thenReturn(List.of(exhausted)));
             MockedConstruction<Connection> seed = Mockito.mockConstruction(Connection.class)) {
            exhausted.getResource(); // the pool's only connection stays borrowed, so the next borrow waits

            final JRedisCluster<Object> real = new JRedisCluster<>("10.0.0.1:7000", 1_000);

            try {
                test.accept(real);
            } finally {
                real.disconnect();
            }
        }
    }
}
