/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.KryoException;
import com.esotericsoftware.kryo.KryoSerializable;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AddrUtil;
import com.sun.management.ThreadMXBean;

import redis.clients.jedis.Connection;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.exceptions.JedisBroadcastException;
import redis.clients.jedis.exceptions.JedisClusterOperationException;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.SetParams;

/** Shared Redis wire-format, validation, and bulk contracts inherited by both client implementations. */
class AbstractJedisCacheClientTest {

    private static final KryoParser KRYO = ParserFactory.createKryoParser();

    private UnifiedJedis mockJedis;
    private AbstractJedisCacheClient<Object> cache;

    @BeforeEach
    void setUpClient() {
        mockJedis = Mockito.mock(UnifiedJedis.class);
        cache = new TestJedisClient(mockJedis);
    }

    @AfterEach
    void closeClient() {
        cache.disconnect();
    }

    @Nested
    class ConfigurationAndServerAddresses {

        @Test
        void missingKryoIsReportedBeforeAnyClientIsCreated() {
            try (MockedStatic<ParserFactory> parsers = Mockito.mockStatic(ParserFactory.class)) {
                parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
                final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> new TestJedisClient(mockJedis));
                assertTrue(failure.getMessage().contains("Kryo is required"));
                Mockito.verifyNoInteractions(mockJedis);
            }
        }

        @Test
        void buildPoolConfigDisablesJmxAndLimitsExhaustedPoolWait() {
            final GenericObjectPoolConfig<Connection> poolConfig = AbstractJedisCacheClient.buildPoolConfig(DistributedCacheClient.DEFAULT_TIMEOUT);
            assertFalse(poolConfig.getJmxEnabled());
            assertEquals(Duration.ofMillis(DistributedCacheClient.DEFAULT_TIMEOUT), poolConfig.getMaxWaitDuration());
        }

        @ParameterizedTest
        @ValueSource(longs = { 0, -5 })
        void buildPoolConfigRejectsNonPositiveTimeout(final long timeout) {
            assertThrows(IllegalArgumentException.class, () -> AbstractJedisCacheClient.buildPoolConfig(timeout));
        }

        @Test
        void emptyResolvedAddressListIsRejected() {
            try (MockedStatic<AddrUtil> addresses = Mockito.mockStatic(AddrUtil.class)) {
                addresses.when(() -> AddrUtil.getServerList("127.0.0.1:6379")).thenReturn(List.of());
                assertTrue(assertThrows(IllegalArgumentException.class, () -> AbstractJedisCacheClient.resolveServerAddresses("127.0.0.1:6379")).getMessage()
                        .contains("No valid server addresses"));
            }
        }

        @Test
        void resolveServerAddressesParsesIpv6AndUnresolvableHostsSyntactically() {
            final List<InetSocketAddress> addrs = AbstractJedisCacheClient
                    .resolveServerAddresses("[::1]:6379, [fe80::1%eth0]:6381, nonexistent.invalid:6380, 127.0.0.1:65535");
            assertEquals(4, addrs.size());
            assertEquals("::1", addrs.get(0).getHostString());
            assertEquals(6379, addrs.get(0).getPort());
            assertTrue(addrs.get(0).isUnresolved());
            assertEquals("fe80::1%eth0", addrs.get(1).getHostString());
            assertEquals(6381, addrs.get(1).getPort());
            assertEquals("nonexistent.invalid", addrs.get(2).getHostString());
            assertEquals(6380, addrs.get(2).getPort());
            assertTrue(addrs.get(2).isUnresolved());
            assertEquals(65535, addrs.get(3).getPort());
        }

        @Test
        void resolveServerAddressesAcceptsWhitespaceBetweenEntries() {
            final var addresses = AbstractJedisCacheClient.resolveServerAddresses("\thost_1:6379,\r\n[::1]:6380\f");
            assertEquals(List.of("host_1", "::1"), addresses.stream().map(InetSocketAddress::getHostString).toList());
        }

        @Test
        void resolveServerAddressesRejectsPortZero() {
            final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> AbstractJedisCacheClient.resolveServerAddresses("127.0.0.1:0"));
            assertTrue(ex.getMessage().contains("Invalid port"), ex.getMessage());
        }

        @ParameterizedTest(name = "invalid endpoint {index}")
        @ValueSource(strings = { "127.0.0.1:06379", "127.0.0.1:006379", "127.0.0.1:65536", "127.0.0.1:+6379", "127.0.0.1:-1", "127.0.0.1:", ":6379", "[::1]",
                "[::1]:", "::1", "2001:db8::6379", "redis://localhost:6379", "a:b:6379", "[localhost]:6379", "[127.0.0.1]:6379", "[fe80::1%]:6379",
                "[::1%a/b]:6379", "[]:6379", "[::1]6379", "host:63x9", "[::ffff:127.0.0.-1]:6379" })
        void resolveServerAddressesRejectsMalformedHostsAndPorts(final String address) {
            assertThrows(IllegalArgumentException.class, () -> AbstractJedisCacheClient.resolveServerAddresses(address), address);
        }

        @ParameterizedTest(name = "invalid character or URI component {index}")
        @ValueSource(strings = { "\u0000host:6379", "host:6379\u001b", "host\u0000name:6379", "host\u3000name:6379", "host:6379,\u00A0other:6380",
                "host\uD800:6379", "user@host:6379", "host/path:6379", "host\\path:6379", "host?query:6379", "host#fragment:6379", "host%20name:6379",
                "[fe80::1%eth0?query]:6379", "[fe80::1%eth0#tag]:6379", "[fe80::1%a@b]:6379", "[fe80::1%a\\b]:6379" })
        void resolveServerAddressesRejectsUnsafeCharactersBeforeTrimming(final String address) {
            assertThrows(IllegalArgumentException.class, () -> AbstractJedisCacheClient.resolveServerAddresses(address), address);
        }
    }

    @Nested
    class GetAndContainsKey {

        @ParameterizedTest
        @MethodSource("com.landawn.abacus.cache.AbstractJedisCacheClientTest#encodedValues")
        void getDecodesStringsAndObjects(final Object expected) {
            when(mockJedis.get(utf8("key"))).thenReturn(KRYO.encode(expected));

            assertEquals(expected, cache.get("key"));
            verify(mockJedis).get(utf8("key"));
        }

        @ParameterizedTest
        @NullAndEmptySource
        void getTreatsMissingAndEmptyPayloadsAsAbsent(final byte[] payload) {
            when(mockJedis.get(utf8("key"))).thenReturn(payload);

            assertNull(cache.get("key"));
            verify(mockJedis).get(utf8("key"));
        }

        @Test
        void decodeWrapsNoClassDefFoundErrorInKryoException() {
            when(mockJedis.get(utf8("missing-dep"))).thenReturn(KRYO.encode(new LinkageFailingValue(true)));

            final KryoException thrown = assertThrows(KryoException.class, () -> cache.get("missing-dep"));
            assertSame(LinkageFailingValue.MISSING_CLASS, thrown.getCause());
        }

        /**
         * A NoSuchMethodError (or another IncompatibleClassChangeError subclass) raised while decoding means
         * the application's own classes are binary-incompatible, not that the payload is foreign: it must
         * propagate unchanged rather than be reported as "not written by this client's Kryo encoding".
         */
        @Test
        void getPropagatesABinaryIncompatibilityOfTheApplicationsOwnClasses() {
            when(mockJedis.get(utf8("linkage"))).thenReturn(KRYO.encode(new LinkageFailingValue(false)));

            assertSame(LinkageFailingValue.MISSING_METHOD, assertThrows(NoSuchMethodError.class, () -> cache.get("linkage")));
        }

        @Test
        void containsKeyDistinguishesPresenceAndRejectsANullKey() {
            when(mockJedis.exists(utf8("k1"))).thenReturn(true);
            when(mockJedis.exists(utf8("k2"))).thenReturn(false);
            assertTrue(cache.containsKey("k1"));
            assertFalse(cache.containsKey("k2"));
            assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
        }
    }

    @Nested
    class BulkReads {

        /**
         * The caller retains ownership of a varargs array. Mutating it after the first GET must not change
         * the already-validated operation or inject an unvalidated null into the remaining requests.
         */
        @Test
        void getBulkVarargsUsesPrivateSnapshot() {
            final String[] keys = { "a", "b" };
            when(mockJedis.get(utf8("a"))).thenAnswer(invocation -> {
                keys[1] = null;
                return null;
            });
            when(mockJedis.get(utf8("b"))).thenReturn(KRYO.encode("value-b"));

            final Map<String, Object> result = cache.getBulk(keys);

            assertEquals("value-b", result.get("b"));
            verify(mockJedis).get(utf8("b"));
        }

        /**
         * A collection is copied and validated in one pass. The old validate-then-fetch implementation
         * iterated a live collection twice, so a changed second view could issue requests for keys that
         * had never been validated.
         */
        @Test
        void getBulkCollectionIsValidatedAndSnapshottedInOnePass() {
            final AtomicInteger iteratorCalls = new AtomicInteger();
            final Collection<String> changingView = new AbstractCollection<>() {
                @Override
                public Iterator<String> iterator() {
                    return (iteratorCalls.getAndIncrement() == 0 ? List.of("a") : Arrays.asList("a", null)).iterator();
                }

                @Override
                public int size() {
                    return 1;
                }
            };
            when(mockJedis.get(utf8("a"))).thenReturn(KRYO.encode("value-a"));

            assertEquals("value-a", cache.getBulk(changingView).get("a"));
            assertEquals(1, iteratorCalls.get(), "the caller's collection must be consumed exactly once");
        }

        @Test
        void getBulkDoesNotRequestAnExtraTraversalToEstimateTheKeyCount() {
            final AtomicInteger iteratorCalls = new AtomicInteger();
            final Collection<String> view = new AbstractCollection<>() {
                @Override
                public Iterator<String> iterator() {
                    iteratorCalls.incrementAndGet();
                    return List.of("a", "b", "a").iterator();
                }

                @Override
                public int size() {
                    int size = 0;
                    for (final String ignored : this) {
                        size++;
                    }
                    return size;
                }
            };

            assertTrue(cache.getBulk(view).isEmpty());
            assertEquals(1, iteratorCalls.get());
            verify(mockJedis).get(utf8("a"));
            verify(mockJedis).get(utf8("b"));
        }

        @Test
        void collectionMutationDuringFirstGetCannotChangeLaterKeys() {
            final RecordingClient recording = new RecordingClient();
            final List<String> keys = new ArrayList<>(List.of("a", "a", "b"));
            recording.values.put("a", "value-a");
            recording.values.put("b", "value-b");
            recording.onRead = keys::clear;
            try {
                assertEquals(Map.of("a", "value-a", "b", "value-b"), recording.getBulk(keys));
                assertEquals(List.of("a", "b"), recording.reads);
            } finally {
                recording.disconnect();
            }
        }

        @Test
        void getBulkRejectsDisconnectWhenAnEmptyIteratorIsCreated() {
            final Collection<String> disconnectingEmpty = new AbstractCollection<>() {
                @Override
                public Iterator<String> iterator() {
                    cache.disconnect();
                    return Collections.emptyIterator();
                }

                @Override
                public int size() {
                    return 0;
                }
            };
            assertThrows(IllegalStateException.class, () -> cache.getBulk(disconnectingEmpty));
        }

        @Test
        void getBulkRejectsDisconnectWhileReadingTheFirstElement() {
            final Collection<String> disconnectingMidIteration = new AbstractCollection<>() {
                @Override
                public Iterator<String> iterator() {
                    return new Iterator<>() {
                        private int index;

                        @Override
                        public boolean hasNext() {
                            return index < 2;
                        }

                        @Override
                        public String next() {
                            if (index++ == 0) {
                                cache.disconnect();
                                return "first";
                            }
                            return "second";
                        }
                    };
                }

                @Override
                public int size() {
                    return 2;
                }
            };
            assertThrows(IllegalStateException.class, () -> cache.getBulk(disconnectingMidIteration));
        }

        @Test
        void getBulkRejectsNullKeys() {
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk((String[]) null));
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk((List<String>) null));
        }

        @Test
        void getBulkRejectsNullElement() {
            // Validation happens up-front, before any GET is issued.
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk("a", null, "c"));
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk(Arrays.asList("a", null)));
            verify(mockJedis, never()).get(any(byte[].class));
        }

        @Test
        void invalidKeyAfterManyDuplicatesIsRejectedBeforeAnyBackendRead() {
            final RecordingClient recording = new RecordingClient();
            final List<String> keys = new ArrayList<>(Collections.nCopies(1_000, "valid"));
            keys.add("\uD800");
            try {
                assertThrows(IllegalArgumentException.class, () -> recording.getBulk(keys));
                assertThrows(IllegalArgumentException.class, () -> recording.getBulk(keys.toArray(String[]::new)));
                assertTrue(recording.reads.isEmpty(), "no GET may be issued before every key is validated: " + recording.reads);
            } finally {
                recording.disconnect();
            }
        }

        @Test
        void getBulkValidatesSubclassGetKeyBytesUpFrontAndEncodesDistinctKeysOnce() {
            final AtomicInteger encodeCalls = new AtomicInteger();
            final AbstractJedisCacheClient<String> customClient = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected byte[] getKeyBytes(final String key) {
                    encodeCalls.incrementAndGet();
                    if ("forbidden".equals(key)) {
                        throw new IllegalArgumentException("forbidden key");
                    }
                    return super.getKeyBytes(key);
                }

                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return mockJedis;
                }

                @Override
                protected void closeClients() {
                    mockJedis.close();
                }

                @Override
                public void flushAll() {
                    assertNotShutdown();
                    mockJedis.flushAll();
                }
            };

            try {
                assertThrows(IllegalArgumentException.class, () -> customClient.getBulk("first", "forbidden"));
                verify(mockJedis, never()).get(any(byte[].class));

                encodeCalls.set(0);
                when(mockJedis.get(utf8("a"))).thenReturn(KRYO.encode("va"));
                when(mockJedis.get(utf8("b"))).thenReturn(KRYO.encode("vb"));

                assertEquals(Map.of("a", "va", "b", "vb"), customClient.getBulk("a", "b", "a", "b"));
                assertEquals(2, encodeCalls.get(), "each distinct key must be encoded exactly once");
            } finally {
                customClient.disconnect();
            }
        }

        /**
         * Regression: the bulk snapshot retained getKeyBytes results, so an override that reuses one
         * buffer (safe while each result was consumed immediately) made every snapshot entry alias the
         * last key's bytes: single gets returned a and b, but getBulk("a", "b") returned {a=b, b=b}.
         */
        @Test
        void getBulkIsCorrectWithAGetKeyBytesOverrideThatReusesItsBuffer() {
            final byte[] sharedBuffer = new byte[1];
            final AbstractJedisCacheClient<String> reusingClient = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected byte[] getKeyBytes(final String key) {
                    final byte[] encoded = super.getKeyBytes(key);
                    assertEquals(1, encoded.length, "this fixture only encodes one-byte keys");
                    sharedBuffer[0] = encoded[0];
                    return sharedBuffer;
                }

                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return mockJedis;
                }

                @Override
                protected void closeClients() {
                    mockJedis.close();
                }

                @Override
                public void flushAll() {
                    assertNotShutdown();
                    mockJedis.flushAll();
                }
            };

            try {
                when(mockJedis.get(utf8("a"))).thenReturn(KRYO.encode("va"));
                when(mockJedis.get(utf8("b"))).thenReturn(KRYO.encode("vb"));

                assertEquals("va", reusingClient.get("a"));
                assertEquals("vb", reusingClient.get("b"));
                assertEquals(Map.of("a", "va", "b", "vb"), reusingClient.getBulk("a", "b"));
                assertEquals(Map.of("a", "va", "b", "vb"), reusingClient.getBulk(List.of("a", "b", "a")));
            } finally {
                reusingClient.disconnect();
            }
        }

        @ParameterizedTest(name = "collection overload: {0}")
        @ValueSource(booleans = { false, true })
        void validSupplementaryUnicodeKeysPreserveUtf8Bytes(final boolean collection) {
            final String key = "user:\uD83D\uDE00:\uD800\uDC00";
            when(mockJedis.get(utf8(key))).thenReturn(KRYO.encode("value"));

            assertEquals("value", cache.get(key));
            assertEquals(Map.of(key, "value"), collection ? cache.getBulk(List.of("missing", key)) : cache.getBulk("missing", key));
            verify(mockJedis, times(2)).get(utf8(key));
        }

        @ParameterizedTest(name = "collection overload: {0}")
        @ValueSource(booleans = { false, true })
        void getBulkEmptyRequestsDoNotContactTheBackend(final boolean collection) {
            assertTrue((collection ? cache.getBulk(List.of()) : cache.getBulk()).isEmpty());
            Mockito.verifyNoInteractions(mockJedis);
        }

        @ParameterizedTest(name = "collection overload: {0}")
        @ValueSource(booleans = { false, true })
        void getBulkReturnsOnlyFoundKeys(final boolean collection) {
            final String[] keys = { "present", "missing", "empty" };
            when(mockJedis.get(utf8("present"))).thenReturn(KRYO.encode("value"));
            when(mockJedis.get(utf8("empty"))).thenReturn(new byte[0]);

            assertEquals(Map.of("present", "value"), collection ? cache.getBulk(List.of(keys)) : cache.getBulk(keys));
            for (final String key : keys) {
                verify(mockJedis).get(utf8(key));
            }
        }

        @Test
        void duplicateKeysKeepFirstLookupOrderAndMissingEntriesStayAbsent() {
            final RecordingClient recording = new RecordingClient();
            recording.values.put("a", "value-a");
            recording.values.put("b", "value-b");
            try {
                assertEquals(Map.of("a", "value-a", "b", "value-b"), recording.getBulk("a", "missing", "a", "b", "missing", "b"));
                assertEquals(List.of("a", "missing", "b"), recording.reads);
            } finally {
                recording.disconnect();
            }
        }

        @Test
        void duplicateArrayDoesNotAllocateStorageForEveryOccurrence() {
            final RecordingClient recording = new RecordingClient();
            final String[] keys = new String[200_000];
            Arrays.fill(keys, "present");
            try {
                assertDuplicateAllocationBound(recording, keys);
            } finally {
                recording.disconnect();
            }
        }
    }

    @Nested
    class PutAddAndReplace {

        @ParameterizedTest
        @MethodSource("com.landawn.abacus.cache.AbstractJedisCacheClientTest#encodedValues")
        void putEncodesStringsAndObjects(final Object expected) {
            when(mockJedis.set(any(byte[].class), any(byte[].class), any(SetParams.class))).thenReturn("OK");

            assertTrue(cache.put("key", expected, 30_000));

            final ArgumentCaptor<byte[]> payload = ArgumentCaptor.forClass(byte[].class);
            verify(mockJedis).set(eq(utf8("key")), payload.capture(), eq(SetParams.setParams().px(30_000L)));
            assertEquals(expected, KRYO.decode(payload.getValue()));
        }

        @Test
        void putNullValueEncodesAsEmptyByteArray() {
            when(mockJedis.set(any(byte[].class), any(byte[].class), any(SetParams.class))).thenReturn("OK");

            cache.put("k", null, 60_000);

            verify(mockJedis).set(eq(utf8("k")), eq(new byte[0]), any(SetParams.class));
        }

        /** Preserve millisecond precision, including sub-second and long-valued TTLs. */
        @ParameterizedTest
        @ValueSource(longs = { 300, 30_000, 60_000, Long.MAX_VALUE })
        void putPassesTheExactTtlInMilliseconds(final long liveTime) {
            when(mockJedis.set(any(byte[].class), any(byte[].class), any(SetParams.class))).thenReturn("OK");

            assertTrue(cache.put("key", "value", liveTime));
            verify(mockJedis).set(eq(utf8("key")), any(byte[].class), eq(SetParams.setParams().px(liveTime)));
            verify(mockJedis, never()).set(any(byte[].class), any(byte[].class));
        }

        @ParameterizedTest
        @ValueSource(longs = { 0, -1, Long.MIN_VALUE })
        void putWithoutExpirationUsesPlainSet(final long liveTime) {
            when(mockJedis.set(any(byte[].class), any(byte[].class))).thenReturn("OK");

            assertTrue(cache.put("key", "value", liveTime));
            verify(mockJedis).set(eq(utf8("key")), any(byte[].class));
            verify(mockJedis, never()).set(any(byte[].class), any(byte[].class), any(SetParams.class));
        }

        @Test
        void putReturnsFalseWhenServerDoesNotSayOK() {
            when(mockJedis.set(any(byte[].class), any(byte[].class), any(SetParams.class))).thenReturn("NOT_OK");

            assertFalse(cache.put("k", "v", 60_000));
        }

        @Test
        void serializerCannotOverwriteAnEntryWithTheRedisNullMarker() {
            final KryoSerializable broken = new KryoSerializable() {
                @Override
                public void write(final Kryo kryo, final Output output) {
                    output.setPosition(0);
                }

                @Override
                public void read(final Kryo kryo, final Input input) {
                    throw new AssertionError("No entry should have been written");
                }
            };
            final KryoException error = assertThrows(KryoException.class, () -> cache.put("key", broken, 30_000));
            assertTrue(error.getMessage().contains("empty payload"));
            Mockito.verifyNoInteractions(mockJedis);
        }

        @Test
        void addUsesNxAndAppliesOnlyPositiveTtls() {
            when(mockJedis.set(eq(utf8("add-ttl")), any(byte[].class), eq(SetParams.setParams().nx().px(5_000L)))).thenReturn("OK");
            when(mockJedis.set(eq(utf8("add-exists")), any(byte[].class), eq(SetParams.setParams().nx()))).thenReturn(null);
            assertTrue(cache.add("add-ttl", "v1", 5_000L));
            assertFalse(cache.add("add-exists", "v1", 0L));
        }

        @Test
        void replaceUsesXxAndAppliesOnlyPositiveTtls() {
            when(mockJedis.set(eq(utf8("rep-ttl")), any(byte[].class), eq(SetParams.setParams().xx().px(3_000L)))).thenReturn("OK");
            when(mockJedis.set(eq(utf8("rep-miss")), any(byte[].class), eq(SetParams.setParams().xx()))).thenReturn(null);
            assertTrue(cache.replace("rep-ttl", "v2", 3_000L));
            assertFalse(cache.replace("rep-miss", "v2", -1L));
        }
    }

    @Nested
    class WriteRoutingAndReentrancy {

        /**
         * The deprecated {@code set}/{@code delete} names are interface compatibility defaults. They must
         * bridge to the {@code put}/{@code remove} implementations declared on {@code AbstractJedisCacheClient}.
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
            final UnifiedJedis backend = mock(UnifiedJedis.class);
            final AbstractJedisCacheClient<Object> reentrant = new AbstractJedisCacheClient<>("unit.test:6379") {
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
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    if (keyBytes[0] == 'c') {
                        get("d");
                    }
                    return backend;
                }

                @Override
                protected void closeClients() {
                    backend.close();
                }

                @Override
                public void flushAll() {
                }
            };
            when(backend.set(utf8("a"), utf8("value"))).thenReturn("OK");

            try {
                assertTrue(reentrant.put("a", "value", 0));
                reentrant.remove("c");

                verify(backend).get(utf8("b"));
                verify(backend).get(utf8("d"));
                verify(backend).del(utf8("c"));
            } finally {
                reentrant.disconnect();
            }
        }

        @Test
        void reentrantRoutingCannotOverwriteTheOuterValue() {
            final UnifiedJedis backend = mock(UnifiedJedis.class);
            final AbstractJedisCacheClient<Object> reentrant = new AbstractJedisCacheClient<>("unit.test:6379") {
                private final byte[] scratch = new byte[1];

                @Override
                protected byte[] encode(final Object value) {
                    scratch[0] = (byte) value.toString().charAt(0);
                    return scratch;
                }

                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    if (keyBytes[0] == 'a') {
                        put("b", "y", 0);
                    }
                    return backend;
                }

                @Override
                protected void closeClients() {
                    backend.close();
                }

                @Override
                public void flushAll() {
                }
            };
            // Match while the command is executing because the encoder reuses its buffer.
            when(backend.set(utf8("a"), utf8("x"))).thenReturn("OK");
            when(backend.set(utf8("a"), utf8("z"), SetParams.setParams().px(50))).thenReturn("OK");

            try {
                assertTrue(reentrant.put("a", "x", 0));
                assertTrue(reentrant.put("a", "z", 50));
                verify(backend, times(2)).set(eq(utf8("b")), any(byte[].class));
            } finally {
                reentrant.disconnect();
            }
        }

        @ParameterizedTest
        @ValueSource(strings = { "put", "add", "replace" })
        void reentrantCommandCallbackCannotOverwriteTheOuterValue(final String operation) {
            final UnifiedJedis backend = mock(UnifiedJedis.class);
            final AbstractJedisCacheClient<Object> writer = new AbstractJedisCacheClient<>("unit.test:6379") {
                private final byte[] scratch = new byte[1];

                @Override
                protected byte[] encode(final Object value) {
                    scratch[0] = (byte) value.toString().charAt(0);
                    return scratch;
                }

                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return backend;
                }

                @Override
                protected void closeClients() {
                    backend.close();
                }

                @Override
                public void flushAll() {
                }
            };
            when(backend.set(utf8("inner"), utf8("y"))).thenReturn("OK");
            when(backend.set(eq(utf8("outer")), any(byte[].class), any(SetParams.class))).thenAnswer(call -> {
                // A Jedis key preprocessor may re-enter the wrapper before the payload goes on the wire.
                assertTrue(writer.put("inner", "y", 0));
                assertArrayEquals(utf8("x"), (byte[]) call.getArgument(1));
                return "OK";
            });

            try {
                assertTrue(switch (operation) {
                    case "put" -> writer.put("outer", "x", 100);
                    case "add" -> writer.add("outer", "x", 100);
                    case "replace" -> writer.replace("outer", "x", 100);
                    default -> throw new AssertionError(operation);
                });
            } finally {
                writer.disconnect();
            }
        }
    }

    @Nested
    class RemovalAndCounters {

        @ParameterizedTest
        @CsvSource({ "0,false", "1,true", "2,true" })
        void removeReportsWhetherRedisDeletedAnyKeys(final long deleted, final boolean expected) {
            when(mockJedis.del(utf8("key"))).thenReturn(deleted);

            assertEquals(expected, cache.remove("key"));
            verify(mockJedis).del(utf8("key"));
        }

        @Test
        void incrReturnsTheServerValue() {
            when(mockJedis.incr(utf8("counter"))).thenReturn(12L);

            assertEquals(12L, cache.incr("counter"));
            verify(mockJedis).incr(utf8("counter"));
        }

        @Test
        void incrWithDeltaCallsIncrBy() {
            when(mockJedis.incrBy(utf8("counter"), 5L)).thenReturn(5L);

            assertEquals(5L, cache.incr("counter", 5));
            verify(mockJedis).incrBy(utf8("counter"), 5L);
        }

        @Test
        void decrReturnsNegativeWhenRedisDoes() {
            when(mockJedis.decr(utf8("counter"))).thenReturn(-1L);

            assertEquals(-1L, cache.decr("counter"));
        }

        @Test
        void decrWithDeltaCallsDecrBy() {
            when(mockJedis.decrBy(utf8("counter"), 3L)).thenReturn(-3L);

            assertEquals(-3L, cache.decr("counter", 3));
            verify(mockJedis).decrBy(utf8("counter"), 3L);
        }

        @Test
        void decrWithDeltaRejectsNegativeDelta() {
            assertThrows(IllegalArgumentException.class, () -> cache.decr("counter", -1));
            verify(mockJedis, never()).decrBy(any(byte[].class), eq(-1L));
        }

        /** The key is validated before the delta, so an invalid key is reported even with a negative delta. */
        @Test
        void counterKeyIsValidatedBeforeDelta() {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> cache.incr(null, -1)).getMessage().contains("key"));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> cache.decr(null, -1)).getMessage().contains("key"));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> cache.incr("\uD800", -1)).getMessage().contains("surrogate"));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> cache.decr("\uD800", -1)).getMessage().contains("surrogate"));
            assertTrue(assertThrows(IllegalArgumentException.class, () -> cache.incr("counter", -1)).getMessage().contains("delta"));
            Mockito.verifyNoInteractions(mockJedis);
        }
    }

    @Nested
    class Disconnect {

        @Test
        void disconnectRejectsExistenceChecksAndConditionalWrites() {
            cache.disconnect();
            assertThrows(IllegalStateException.class, () -> cache.containsKey("k1"));
            assertThrows(IllegalStateException.class, () -> cache.add("k1", "v", 1_000L));
            assertThrows(IllegalStateException.class, () -> cache.replace("k1", "v", 1_000L));
        }

        @Test
        void lastInFlightCommandClosesTheClientsExactlyOnceAfterRepeatedDisconnects() throws Exception {
            final CountDownLatch entered = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicInteger closeCount = new AtomicInteger();
            final UnifiedJedis blockingJedis = mock(UnifiedJedis.class);
            when(blockingJedis.get(utf8("slow"))).thenAnswer(inv -> {
                entered.countDown();
                release.await(5, TimeUnit.SECONDS);
                return null;
            });

            final AbstractJedisCacheClient<Object> client = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return blockingJedis;
                }

                @Override
                protected void closeClients() {
                    closeCount.incrementAndGet();
                }

                @Override
                public void flushAll() {
                }
            };

            final FutureTask<Object> read = new FutureTask<>(() -> client.get("slow"));
            final Thread worker = new Thread(read);
            worker.start();
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                client.disconnect();
                client.disconnect();
                assertEquals(0, closeCount.get(), "closeClients must wait for the in-flight command to finish");
                assertThrows(IllegalStateException.class, () -> client.get("after-disconnect"));

                release.countDown();
                worker.join(5_000);
                assertFalse(worker.isAlive());
                assertNull(read.get()); // Propagate any failure on the worker.
                assertEquals(1, closeCount.get(), "last exiting command must close clients exactly once");
            } finally {
                release.countDown();
                client.disconnect();
            }
        }

        @Test
        void commandAdmissionRetriesOnCasContention() throws Exception {
            final AtomicLong backing = new AtomicLong();
            final AtomicLong controlled = mock(AtomicLong.class);
            final AtomicBoolean failOnce = new AtomicBoolean(true);
            when(controlled.get()).thenAnswer(invocation -> backing.get());
            when(controlled.decrementAndGet()).thenAnswer(invocation -> backing.decrementAndGet());
            when(controlled.compareAndSet(anyLong(), anyLong())).thenAnswer(invocation -> {
                if (failOnce.compareAndSet(true, false)) {
                    // Simulate a concurrent command incrementing the active count before our CAS lands.
                    backing.incrementAndGet();
                    return false;
                }
                final long expected = invocation.getArgument(0);
                final long updated = invocation.getArgument(1);
                return backing.compareAndSet(expected, updated);
            });

            installActiveCommandState(cache, controlled);
            when(mockJedis.get(utf8("key"))).thenReturn(KRYO.encode("value"));

            try {
                assertEquals("value", cache.get("key"));
                verify(controlled, times(2)).compareAndSet(anyLong(), anyLong());
                assertEquals(1L, backing.get(), "concurrent peer's active count must remain intact");
            } finally {
                backing.set(0L);
            }
        }

        @Test
        void disconnectRetriesOnCasContentionAndDefersCloseWhileCommandIsActive() throws Exception {
            final AtomicInteger closeCount = new AtomicInteger();
            final AbstractJedisCacheClient<Object> client = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return mockJedis;
                }

                @Override
                protected void closeClients() {
                    closeCount.incrementAndGet();
                }

                @Override
                public void flushAll() {
                }
            };

            final AtomicLong backing = new AtomicLong();
            final AtomicLong controlled = mock(AtomicLong.class);
            final AtomicBoolean failOnce = new AtomicBoolean(true);
            when(controlled.get()).thenAnswer(invocation -> backing.get());
            when(controlled.decrementAndGet()).thenAnswer(invocation -> backing.decrementAndGet());
            when(controlled.compareAndSet(anyLong(), anyLong())).thenAnswer(invocation -> {
                if (failOnce.compareAndSet(true, false)) {
                    // Simulate a command entering right as disconnect() attempts its first CAS.
                    backing.incrementAndGet();
                    return false;
                }
                final long expected = invocation.getArgument(0);
                final long updated = invocation.getArgument(1);
                return backing.compareAndSet(expected, updated);
            });

            installActiveCommandState(client, controlled);
            client.disconnect();

            verify(controlled, times(2)).compareAndSet(anyLong(), anyLong());
            assertTrue(client.isDisconnected());
            assertEquals(1L | Long.MIN_VALUE, backing.get());
            assertEquals(0, closeCount.get(), "closeClients must be deferred while the concurrently admitted command is active");
        }

        private static void installActiveCommandState(final AbstractJedisCacheClient<?> client, final AtomicLong state) throws ReflectiveOperationException {
            final Field commandsField = AbstractJedisCacheClient.class.getDeclaredField("commands");
            commandsField.setAccessible(true);
            final Object activeCommands = commandsField.get(client);
            final Field stateField = activeCommands.getClass().getDeclaredField("state");
            stateField.setAccessible(true);
            stateField.set(activeCommands, state);
        }
    }

    @Nested
    class CommandFailuresAndInterrupts {

        @ParameterizedTest
        @ValueSource(strings = { "get", "incr" })
        void directInterruptionsAreReportedThroughTheJedisApi(final String operation) {
            final InterruptedException interrupted = new InterruptedException("pool wait");
            final Answer<?> answer = _ -> {
                throw interrupted;
            };
            when(mockJedis.get(any(byte[].class))).thenAnswer(answer);
            when(mockJedis.incr(any(byte[].class))).thenAnswer(answer);

            try {
                assertSame(interrupted, assertThrows(JedisException.class, () -> invokeCommand(operation)).getCause());
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }

        @ParameterizedTest
        @ValueSource(strings = { "get", "incr" })
        void commandFailurePreservesAnExistingInterrupt(final String operation) {
            final JedisException failure = new JedisConnectionException("connection refused");
            stubCommandFailure(operation, failure);

            try {
                Thread.currentThread().interrupt();
                assertSame(failure, assertThrows(JedisException.class, () -> invokeCommand(operation)));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }

        /**
         * Jedis wraps an interrupted connection-pool wait in a JedisException and leaves the interrupt
         * status cleared. Every command must re-assert it, and rethrow the same exception unchanged.
         */
        @ParameterizedTest
        @ValueSource(strings = { "get", "getBulk", "put", "putWithTtl", "remove", "incr", "incrBy", "decr", "decrBy" })
        void commandRestoresTheInterruptStatusThatThePoolWaitConsumed(final String operation) {
            final JedisException failure = new JedisException("Could not get a resource from the pool", new InterruptedException());
            stubCommandFailure(operation, failure);
            Thread.interrupted();

            try {
                assertSame(failure, assertThrows(JedisException.class, () -> invokeCommand(operation)));
                assertTrue(Thread.currentThread().isInterrupted(), "the consumed interrupt must be restored by " + operation);
            } finally {
                Thread.interrupted();
            }
        }

        /** A backend failure that carries no interrupt evidence must never set the interrupt status. */
        @ParameterizedTest
        @ValueSource(strings = { "get", "getBulk", "put", "putWithTtl", "remove", "incr", "incrBy", "decr", "decrBy" })
        void commandFailureWithoutInterruptLeavesTheStatusClear(final String operation) {
            final JedisException failure = new JedisConnectionException("connection refused", new ConnectException("refused"));
            stubCommandFailure(operation, failure);
            Thread.interrupted();

            try {
                assertSame(failure, assertThrows(JedisException.class, () -> invokeCommand(operation)));
                assertFalse(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }

        /** A cluster broadcast reports per-node failures as replies, not causes; those are inspected too. */
        @Test
        void interruptInABroadcastReplyIsRestored() {
            final JedisBroadcastException interrupted = new JedisBroadcastException();
            interrupted.addReply(new HostAndPort("10.0.0.1", 7000), "OK");
            interrupted.addReply(new HostAndPort("10.0.0.2", 7000),
                    new JedisClusterOperationException(new JedisException("Could not get a resource from the pool", new InterruptedException())));

            final JedisBroadcastException failed = new JedisBroadcastException();
            failed.addReply(new HostAndPort("10.0.0.1", 7000), new JedisConnectionException("connection refused"));

            Thread.interrupted();

            try {
                AbstractJedisCacheClient.restoreInterruptIfConsumed(failed);
                assertFalse(Thread.currentThread().isInterrupted());

                AbstractJedisCacheClient.restoreInterruptIfConsumed(interrupted);
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }

        /**
         * Jedis's cluster random-primary fallback reports a node's failed pool wait only as a suppressed
         * exception ("No reachable node in cluster."), also when that failure is a broadcast reply.
         */
        @Test
        void interruptReportedOnlyAsASuppressedExceptionIsRestored() {
            final JedisClusterOperationException noReachableNode = new JedisClusterOperationException("No reachable node in cluster.");
            noReachableNode.addSuppressed(new JedisException("Could not get a resource from the pool", new InterruptedException()));
            final JedisBroadcastException broadcast = new JedisBroadcastException();
            broadcast.addReply(new HostAndPort("10.0.0.1", 7000), noReachableNode);

            for (final RuntimeException failure : List.of(noReachableNode, broadcast)) {
                Thread.interrupted();

                try {
                    AbstractJedisCacheClient.restoreInterruptIfConsumed(failure);
                    assertTrue(Thread.currentThread().isInterrupted(), String.valueOf(failure));
                } finally {
                    Thread.interrupted();
                }
            }
        }

        /** A failure graph that refers back to itself must be inspected once, not recursed into forever. */
        @Test
        void cyclicFailureGraphWithoutInterruptTerminates() {
            final JedisBroadcastException broadcast = new JedisBroadcastException();
            final JedisException reply = new JedisException("node failed", broadcast);
            broadcast.addReply(new HostAndPort("10.0.0.1", 7000), reply);
            broadcast.addSuppressed(reply);
            reply.addSuppressed(broadcast);
            Thread.interrupted();

            try {
                AbstractJedisCacheClient.restoreInterruptIfConsumed(broadcast);
                AbstractJedisCacheClient.restoreInterruptIfConsumed(reply);
                assertFalse(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @Nested
    class KeyAndEncoderContracts {

        @Test
        void nullKeyIsRejectedWithIllegalArgumentExceptionBeforeAnyCommand() {
            assertThrows(IllegalArgumentException.class, () -> cache.getKeyBytes(null));
            assertThrows(IllegalArgumentException.class, () -> cache.get(null));
            assertThrows(IllegalArgumentException.class, () -> cache.put(null, "value", 0));
            assertThrows(IllegalArgumentException.class, () -> cache.put(null, "value", 60000));
            assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
            assertThrows(IllegalArgumentException.class, () -> cache.incr(null));
            assertThrows(IllegalArgumentException.class, () -> cache.incr(null, 1));
            assertThrows(IllegalArgumentException.class, () -> cache.decr(null));
            assertThrows(IllegalArgumentException.class, () -> cache.decr(null, 1));

            Mockito.verifyNoInteractions(mockJedis);
        }

        @ParameterizedTest
        @ValueSource(strings = { "\uD800", "\uDC00", "prefix:\uD800suffix", "prefix:\uDC00suffix", "\uD800\uD800", "\uDC00\uD800" })
        void malformedUnicodeKeysAreRejectedBeforeAnyCommand(final String key) {

            assertThrows(IllegalArgumentException.class, () -> cache.get(key));
            assertThrows(IllegalArgumentException.class, () -> cache.put(key, "value", 0));
            assertThrows(IllegalArgumentException.class, () -> cache.remove(key));
            assertThrows(IllegalArgumentException.class, () -> cache.incr(key));
            assertThrows(IllegalArgumentException.class, () -> cache.incr(key, 1));
            assertThrows(IllegalArgumentException.class, () -> cache.decr(key));
            assertThrows(IllegalArgumentException.class, () -> cache.decr(key, 1));
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk("valid", key));
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk(List.of("valid", key)));

            Mockito.verifyNoInteractions(mockJedis);
        }

        @Test
        void nullReturningSubclassHooksFailFastWithIllegalStateException() {
            final AbstractJedisCacheClient<String> nullClient = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return null;
                }

                @Override
                protected void closeClients() {
                }

                @Override
                public void flushAll() {
                }
            };
            final AbstractJedisCacheClient<String> nullKeyBytes = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return mockJedis;
                }

                @Override
                protected byte[] getKeyBytes(final String key) {
                    return null;
                }

                @Override
                protected void closeClients() {
                }

                @Override
                public void flushAll() {
                }
            };
            final AbstractJedisCacheClient<String> nullEncode = new AbstractJedisCacheClient<>("unit.test:6379") {
                @Override
                protected UnifiedJedis clientFor(final byte[] keyBytes) {
                    return mockJedis;
                }

                @Override
                protected byte[] encode(final Object value) {
                    return null;
                }

                @Override
                protected void closeClients() {
                }

                @Override
                public void flushAll() {
                }
            };

            try {
                assertThrows(IllegalStateException.class, () -> nullClient.get("k"));
                assertThrows(IllegalStateException.class, () -> nullKeyBytes.get("k"));
                assertThrows(IllegalStateException.class, () -> nullKeyBytes.getBulk("k"));
                assertThrows(IllegalStateException.class, () -> nullEncode.put("k", "v", 0L));
            } finally {
                nullClient.disconnect();
                nullKeyBytes.disconnect();
                nullEncode.disconnect();
            }
        }
    }

    private static Stream<Object> encodedValues() {
        return Stream.of("hello",
                Account.builder()
                        .id(7)
                        .gui("unit-test")
                        .firstName("Ada")
                        .lastName("Lovelace")
                        .emailAddress("ada@example.test")
                        .birthDate(Timestamp.valueOf("1815-12-10 00:00:00"))
                        .build());
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private void stubCommandFailure(final String operation, final RuntimeException failure) {
        switch (operation) {
            case "get", "getBulk" -> when(mockJedis.get(any(byte[].class))).thenThrow(failure);
            case "put" -> when(mockJedis.set(any(byte[].class), any(byte[].class))).thenThrow(failure);
            case "putWithTtl" -> when(mockJedis.set(any(byte[].class), any(byte[].class), any(SetParams.class))).thenThrow(failure);
            case "remove" -> when(mockJedis.del(any(byte[].class))).thenThrow(failure);
            case "incr" -> when(mockJedis.incr(any(byte[].class))).thenThrow(failure);
            case "incrBy" -> when(mockJedis.incrBy(any(byte[].class), anyLong())).thenThrow(failure);
            case "decr" -> when(mockJedis.decr(any(byte[].class))).thenThrow(failure);
            case "decrBy" -> when(mockJedis.decrBy(any(byte[].class), anyLong())).thenThrow(failure);
            default -> throw new IllegalArgumentException(operation);
        }
    }

    private Object invokeCommand(final String operation) {
        return switch (operation) {
            case "get" -> cache.get("key");
            case "getBulk" -> cache.getBulk("key", "other");
            case "put" -> cache.put("key", "value", 0);
            case "putWithTtl" -> cache.put("key", "value", 60_000L);
            case "remove" -> cache.remove("key");
            case "incr" -> cache.incr("key");
            case "incrBy" -> cache.incr("key", 2);
            case "decr" -> cache.decr("key");
            case "decrBy" -> cache.decr("key", 2);
            default -> throw new IllegalArgumentException(operation);
        };
    }

    private static void assertDuplicateAllocationBound(final RecordingClient recording, final String[] array) {
        final var platformBean = ManagementFactory.getThreadMXBean();
        assumeTrue(platformBean instanceof ThreadMXBean);
        final ThreadMXBean allocations = (ThreadMXBean) platformBean;
        assumeTrue(allocations.isThreadAllocatedMemorySupported() && allocations.isThreadAllocatedMemoryEnabled());

        recording.values.put("present", "value");
        // Warm up the command, decoder, and collection paths before measuring task-local allocation.
        for (int i = 0; i < 50; i++) {
            recording.getBulk(array);
        }

        // Unrelated allocation on this thread (JIT activity, class loading, logging) can only add to
        // a sample, so the smallest of several samples is the stable measure. Retaining every
        // occurrence would cost at least 4 bytes per key (800,000 bytes for 200,000 keys) in every sample.
        final long threadId = Thread.currentThread().threadId();
        long allocated = Long.MAX_VALUE;

        for (int sample = 0; sample < 5; sample++) {
            recording.reads.clear();
            final long before = allocations.getThreadAllocatedBytes(threadId);
            final Map<String, String> result = recording.getBulk(array);
            allocated = Math.min(allocated, allocations.getThreadAllocatedBytes(threadId) - before);

            assertEquals(Map.of("present", "value"), result);
            assertEquals(List.of("present"), recording.reads);
        }

        assertTrue(allocated < 256_000L, "A bulk request containing one distinct key allocated " + allocated + " bytes");
    }

    private static final class RecordingClient extends AbstractJedisCacheClient<String> {
        // stubOnly: Mockito does not record invocations, so the mock neither allocates per call
        // inside the measured window nor grows across the warm-up calls. reads records the GETs.
        private final UnifiedJedis backend = mock(UnifiedJedis.class, withSettings().stubOnly());
        private final Map<String, String> values = new HashMap<>();
        private final List<String> reads = new ArrayList<>();
        private Runnable onRead = () -> {
        };

        private RecordingClient() {
            super("localhost:6379");
            when(backend.get(any(byte[].class))).thenAnswer(invocation -> {
                final String key = new String((byte[]) invocation.getArgument(0), StandardCharsets.UTF_8);
                reads.add(key);
                onRead.run();
                final String value = values.get(key);
                return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
            });
        }

        @Override
        protected UnifiedJedis clientFor(final byte[] keyBytes) {
            return backend;
        }

        @Override
        protected String decode(final byte[] bytes) {
            return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
        }

        @Override
        public void flushAll() {
            throw new UnsupportedOperationException();
        }

        @Override
        protected void closeClients() {
            backend.close();
        }
    }

    // Exercise failures during a real decode without mutating a shared parser's registrations.
    private static final class LinkageFailingValue implements KryoSerializable {
        static final NoClassDefFoundError MISSING_CLASS = new NoClassDefFoundError("missing/CachedValue");
        static final NoSuchMethodError MISSING_METHOD = new NoSuchMethodError("'void LinkageFailingValue.migrate()'");
        private final boolean missingClass;

        private LinkageFailingValue() {
            this(false);
        }

        LinkageFailingValue(final boolean missingClass) {
            this.missingClass = missingClass;
        }

        @Override
        public void write(final Kryo kryo, final Output output) {
            output.writeBoolean(missingClass);
        }

        @Override
        public void read(final Kryo kryo, final Input input) {
            throw input.readBoolean() ? MISSING_CLASS : MISSING_METHOD;
        }
    }
}
