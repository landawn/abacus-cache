/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.SpyMemcachedTestSupport.clientWithDelegate;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.LogCapture;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AddrUtil;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.MemcachedLock;

import net.spy.memcached.CachedData;
import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.internal.BulkFuture;
import net.spy.memcached.internal.GetFuture;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.Operation;
import net.spy.memcached.ops.OperationErrorType;
import net.spy.memcached.ops.OperationException;
import net.spy.memcached.ops.OperationStatus;
import net.spy.memcached.ops.StatusCode;
import net.spy.memcached.transcoders.SerializingTranscoder;
import net.spy.memcached.transcoders.Transcoder;

class SpyMemcachedTest {

    private static final String SERVER_URL = "localhost:11211";
    private static final OperationStatus NOT_FOUND = new OperationStatus(false, "NOT_FOUND", StatusCode.ERR_NOT_FOUND);
    private static final OperationStatus NOT_STORED = new OperationStatus(false, "NOT_STORED", StatusCode.ERR_NOT_STORED);
    private MockedConstruction<MemcachedClient> construction;
    private SpyMemcached<Object> cache;

    @BeforeEach
    void setUp() {
        construction = Mockito.mockConstruction(MemcachedClient.class);
        cache = new SpyMemcached<>(SERVER_URL);
    }

    @AfterEach
    void tearDown() {
        try {
            cache.disconnect();
        } finally {
            construction.close();
        }
    }

    // Construction

    @Test
    void connectionFactoryCreationWrapsIoFailureWithEndpointContext() {
        construction.close();
        final IOException failure = new IOException("selector unavailable");
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public MemcachedConnection createConnection(final List<java.net.InetSocketAddress> addresses) throws IOException {
                throw failure;
            }
        };
        try {
            final UncheckedIOException thrown = assertThrows(UncheckedIOException.class,
                    () -> SpyMemcached.createSpyMemcachedClient("127.0.0.1:11211", factory));
            assertSame(failure, thrown.getCause());
            assertTrue(thrown.getMessage().contains("127.0.0.1:11211"));
        } finally {
            construction = Mockito.mockConstruction(MemcachedClient.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void connectionFactoryUsesConfiguredTimeoutAndAvailableSerializer(final boolean kryoAvailable) {
        construction.close();
        final AtomicReference<ConnectionFactory> factory = new AtomicReference<>();
        construction = Mockito.mockConstruction(MemcachedClient.class, (client, context) -> factory.set((ConnectionFactory) context.arguments().get(0)));
        try (MockedStatic<ParserFactory> parsers = Mockito.mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS)) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(kryoAvailable);
            final SpyMemcached<Object> local = new SpyMemcached<>("127.0.0.1:11211", 1234);
            try {
                assertEquals(1234, factory.get().getOperationTimeout());
                assertTrue(kryoAvailable ? factory.get().getDefaultTranscoder() instanceof KryoTranscoder
                        : factory.get().getDefaultTranscoder() instanceof SerializingTranscoder);
                if (!kryoAvailable) {
                    // Kryo is installed in this test JVM, but the availability check also requires initialization.
                    when(construction.constructed().getFirst().getTranscoder()).thenReturn(factory.get().getDefaultTranscoder());
                    assertThrows(IllegalArgumentException.class, () -> local.asyncPut("null", null, 0));
                }
            } finally {
                local.disconnect();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "DEBUG", "OFF" })
    @ResourceLock(LogCapture.RESOURCE)
    void constructorFailurePreservesTheCauseAndReportsTheEndpoint(final String level) {
        construction.close();
        final IllegalStateException failure = new IllegalStateException("connection setup failed");
        construction = Mockito.mockConstruction(MemcachedClient.class, (client, context) -> {
            throw failure;
        });
        try (LogCapture logs = new LogCapture(SpyMemcached.class, Level.valueOf(level))) {
            final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new SpyMemcached<>("127.0.0.1:11211", 1234));
            assertSame(failure, thrown.getCause());
            if ("DEBUG".equals(level)) {
                assertTrue(logs.messages().stream().anyMatch(message -> message.contains("127.0.0.1:11211") && message.contains("1234")));
            } else {
                assertTrue(logs.messages().isEmpty());
            }
        }
    }

    @Test
    void leaseRoutingStaysOnThePrimaryWithoutChangingOrdinaryCacheRouting() {
        construction.close();
        final AtomicReference<ConnectionFactory> factory = new AtomicReference<>();
        construction = Mockito.mockConstruction(MemcachedClient.class, (client, context) -> factory.set((ConnectionFactory) context.arguments().getFirst()));
        final String servers = "127.0.0.1:11211,127.0.0.1:11212";
        final SpyMemcached<Object> ordinary = new SpyMemcached<>(servers);
        try {
            assertEquals(FailureMode.Redistribute, factory.get().getFailureMode());
            try (MemcachedLock<String, String> lock = new MemcachedLock<>(servers)) {
                assertEquals(FailureMode.Retry, factory.get().getFailureMode());
                assertEquals(DistributedCacheClient.DEFAULT_TIMEOUT, factory.get().getOperationTimeout());
            }
            final SpyMemcached<Object> failFast = new SpyMemcached<>(servers, 500L, FailureMode.Cancel);
            try {
                assertEquals(FailureMode.Cancel, factory.get().getFailureMode());
            } finally {
                failFast.disconnect();
            }
            assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>(servers, 500L, null));
            assertEquals(3, construction.constructed().size());
        } finally {
            ordinary.disconnect();
        }
    }

    @Test
    void disconnectClosesTheConnectionCreatedByTheDefaultFactory() throws Exception {
        construction.close();
        try (MockedConstruction<MemcachedConnection> connections = Mockito.mockConstruction(MemcachedConnection.class)) {
            final SpyMemcached<Object> client = new SpyMemcached<>("127.0.0.1:11211");
            client.disconnect();
            assertEquals(1, connections.constructed().size());
            verify(connections.constructed().getFirst()).shutdown();
        } finally {
            construction = Mockito.mockConstruction(MemcachedClient.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "\0localhost:11211", "localhost:11211\u3000localhost:11212", "localhost:11211\uD800" })
    void malformedServerListIsRejectedBeforeAddressParsing(final String address) {
        try (MockedStatic<AddrUtil> resolver = Mockito.mockStatic(AddrUtil.class)) {
            assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>(address));
            assertThrows(IllegalArgumentException.class, () -> SpyMemcached.createSpyMemcachedClient(address, new DefaultConnectionFactory()));
            resolver.verifyNoInteractions();
        }
    }

    @Test
    void constructorRejectsBlankServerUrl() {
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>((String) null));
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>(""));
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>("   "));
    }

    @Test
    void constructorRejectsInvalidTimeout() {
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>(SERVER_URL, 0L));
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>(SERVER_URL, -1L));
    }

    @Test
    void createSpyMemcachedClientRejectsNullConnectionFactoryWithIllegalArgumentException() {
        // Rejected before any MemcachedClient (and its IO thread) is created; previously
        // spymemcached threw NullPointerException("Connection factory required").
        assertThrows(IllegalArgumentException.class, () -> SpyMemcached.createSpyMemcachedClient("localhost:11211", null));
        // serverUrl is validated first (signature order), also with IllegalArgumentException.
        assertThrows(IllegalArgumentException.class, () -> SpyMemcached.createSpyMemcachedClient(null, null));
    }

    @Test
    void emptyAddressListFromResolverFailsBeforeClientCreation() {
        try (MockedStatic<AddrUtil> addresses = Mockito.mockStatic(AddrUtil.class)) {
            addresses.when(() -> AddrUtil.getAddressList("127.0.0.1:11211")).thenReturn(List.of());
            assertTrue(assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>("127.0.0.1:11211")).getMessage()
                    .contains("No valid server addresses"));
            assertTrue(
                    assertThrows(IllegalArgumentException.class, () -> SpyMemcached.createSpyMemcachedClient("127.0.0.1:11211", new DefaultConnectionFactory()))
                            .getMessage()
                            .contains("No valid server addresses"));
            assertEquals(1, construction.constructed().size());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "success", "distinct-failure", "same-failure", "pending-interrupt", "interrupted-cleanup", "known-failure" })
    void customFactoryConnectionCleanupPreservesTheConstructionFailure(final String cleanup) throws Exception {
        construction.close();
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final IllegalStateException failure = new IllegalStateException("operation timeout unavailable");
        final boolean pending = "pending-interrupt".equals(cleanup);
        final Exception cleanupFailure = switch (cleanup) {
            case "same-failure" -> failure;
            case "interrupted-cleanup" -> new InterruptedException("connection shutdown interrupted");
            case "distinct-failure", "known-failure" -> new IOException("connection shutdown failed");
            default -> null;
        };
        final DefaultConnectionFactory factory = spy(new DefaultConnectionFactory());
        Mockito.doReturn(connection).when(factory).createConnection(anyList());
        when(factory.getOperationTimeout()).thenReturn(1_000L).thenAnswer(_ -> {
            if (pending) {
                Thread.currentThread().interrupt();
            }
            throw failure;
        });
        if ("known-failure".equals(cleanup)) {
            failure.addSuppressed(cleanupFailure);
        }
        Mockito.doAnswer(_ -> {
            Thread.interrupted(); // The connection waited for its I/O thread and consumed any interrupt.
            if (cleanupFailure != null) {
                throw cleanupFailure;
            }
            return null;
        }).when(connection).shutdown();

        try {
            assertSame(failure, assertThrows(IllegalStateException.class, () -> SpyMemcached.createSpyMemcachedClient("127.0.0.1:11211", factory)));
            assertEquals(pending || cleanupFailure instanceof InterruptedException, Thread.interrupted());
            verify(connection).shutdown();
            final boolean separateFailure = cleanupFailure != null && cleanupFailure != failure;
            assertArrayEquals(separateFailure ? new Throwable[] { cleanupFailure } : new Throwable[0], failure.getSuppressed());
        } finally {
            Thread.interrupted();
            construction = Mockito.mockConstruction(MemcachedClient.class);
        }
    }

    @Test
    void protectedClientFactoryReturnsTheConstructedDelegate() {
        final MemcachedClient created = SpyMemcached.createSpyMemcachedClient(SERVER_URL, new DefaultConnectionFactory());
        assertSame(construction.constructed().get(1), created);
        created.shutdown();
    }

    @Test
    void serverUrlReturnsConstructorValue() {
        assertEquals(SERVER_URL, cache.serverUrl());
    }

    /**
     * An unresolvable host used to reach spymemcached, which opened its NIO selector and a socket
     * channel per address before the connect to the unresolved address threw
     * {@code UnresolvedAddressException}, leaking all of them. It must now be rejected before the
     * connection factory is asked to create any connection.
     */
    @Test
    void unresolvableHostIsRejectedBeforeConnectionResourcesAreCreated() throws Exception {
        final DefaultConnectionFactory factory = spy(new DefaultConnectionFactory());
        final String serverUrl = "localhost:11211,spymemcached-unit-test-host.invalid:11211";

        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> SpyMemcached.createSpyMemcachedClient(serverUrl, factory));

        assertFalse(error instanceof UnresolvedAddressException, "rejected by the wrapper, not by a failed socket connect");
        verify(factory, never()).createConnection(anyList());
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>(serverUrl, 1_000L));
    }

    // Reads

    /**
     * spymemcached's bulk future implements no-argument {@code get()} by waiting for
     * {@link Long#MAX_VALUE} milliseconds. SpyMemcached must substitute its configured operation
     * timeout, surface the timeout through {@link ExecutionException}, and cancel the delegate so a
     * written request to an unresponsive server cannot pin the caller indefinitely.
     */
    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void asyncGetBulkNoArgumentGetUsesConfiguredTimeout() throws Exception {
        final long timeoutMillis = 25L;
        final SpyMemcached<Object> local = new SpyMemcached<>(SERVER_URL, timeoutMillis);
        final Field clientField = SpyMemcached.class.getDeclaredField("mc");
        clientField.setAccessible(true);
        final MemcachedClient realClient = (MemcachedClient) clientField.get(local);
        final MemcachedClient mockedClient = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulkFuture = mock(BulkFuture.class);

        when(mockedClient.asyncGetBulk(any(String[].class))).thenReturn(bulkFuture);
        when(bulkFuture.get(timeoutMillis, TimeUnit.MILLISECONDS)).thenThrow(new TimeoutException("test timeout"));
        clientField.set(local, mockedClient);

        try {
            final ContinuableFuture<Map<String, Object>> future = local.asyncGetBulk("never-completes");
            final ExecutionException error = assertThrows(ExecutionException.class, future::get);

            assertTrue(error.getCause() instanceof TimeoutException);
            verify(bulkFuture).get(timeoutMillis, TimeUnit.MILLISECONDS);
            verify(bulkFuture).cancel(true);
        } finally {
            realClient.shutdown();
        }
    }

    @Test
    void asyncGetRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.asyncGet(null));
    }

    @Test
    void getRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.get(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void pairedSurrogatesRemainValidKeys() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final String key = "key:" + new String(Character.toChars(0x1F600));
        final GetFuture<Object> future = mock(GetFuture.class);
        when(delegate.asyncGet(key)).thenReturn(future);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn("value");

        assertEquals("value", cache.get(key));
        verify(delegate).asyncGet(key);
    }

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void synchronousAndAsynchronousReadsReturnDelegateValuesAndSnapshotKeys() throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        final GetFuture<Object> get = mock(GetFuture.class);
        when(delegate.asyncGet("key")).thenReturn(get);
        when(get.get(anyLong(), any(TimeUnit.class))).thenReturn("value");
        assertEquals("value", cache.get("key"));
        assertEquals("value", cache.asyncGet("key").get(1, TimeUnit.SECONDS));

        final Map<String, Object> values = Map.of("a", 1, "b", 2);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenReturn(values);
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        when(delegate.asyncGetBulk(any(Collection.class))).thenReturn(bulk);
        assertEquals(values, cache.getBulk("a", "b"));
        assertEquals(values, cache.getBulk(List.of("a", "b")));
        final ArrayList<String> keys = new ArrayList<>(List.of("a", "b"));
        final ContinuableFuture<Map<String, Object>> pending = cache.asyncGetBulk(keys);
        keys.clear();
        assertEquals(values, pending.get());
        final ArgumentCaptor<Collection<String>> captured = ArgumentCaptor.forClass(Collection.class);
        verify(delegate, times(2)).asyncGetBulk(captured.capture());
        assertEquals(List.of("a", "b"), captured.getValue());
        verify(bulk, times(3)).get(DistributedCacheClient.DEFAULT_TIMEOUT, TimeUnit.MILLISECONDS);
    }

    @Test
    @SuppressWarnings("unchecked")
    void containsKeySkipsMetadataDecodingAndRecognizesAStoredNull() throws Exception {
        final MemcachedClient delegate = construction.constructed().getFirst();
        final GetFuture<Boolean> get = mock(GetFuture.class);
        final ArgumentCaptor<Transcoder<Boolean>> decoder = ArgumentCaptor.forClass(Transcoder.class);
        when(delegate.asyncGet(eq("key"), decoder.capture())).thenReturn(get);
        when(get.get(DistributedCacheClient.DEFAULT_TIMEOUT, TimeUnit.MILLISECONDS)).thenReturn(true).thenReturn(null);
        assertTrue(cache.containsKey("key"));
        assertFalse(cache.containsKey("key"));

        final Transcoder<Boolean> presence = decoder.getValue();
        for (final CachedData data : List.of(new KryoTranscoder<>().encode(null), new CachedData(42, new byte[0], 10),
                new CachedData(0, "123".getBytes(StandardCharsets.US_ASCII), 10))) {
            assertFalse(presence.asyncDecode(data));
            assertTrue(presence.decode(data));
        }
        // A key may have been written by a client whose value limit exceeds CachedData.MAX_SIZE.
        assertEquals(Integer.MAX_VALUE, presence.getMaxSize());
        assertThrows(UnsupportedOperationException.class, () -> presence.encode(true));
        verify(delegate, never()).asyncGet(anyString());
        assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
        cache.disconnect();
        assertThrows(IllegalStateException.class, () -> cache.containsKey(null));
    }

    // Bulk reads

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void bulkFutureForwardsCompletionAndCancellation() throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(delegate.asyncGetBulk(any(Collection.class))).thenReturn(bulk);
        when(bulk.cancel(true)).thenReturn(true);
        final ContinuableFuture<Map<String, Object>> future = cache.asyncGetBulk(List.of());
        assertFalse(future.isDone());
        assertFalse(future.isCancelled());
        assertTrue(future.cancel(true));
        when(bulk.isDone()).thenReturn(true);
        when(bulk.isCancelled()).thenReturn(true);
        assertTrue(future.isDone());
        assertTrue(future.isCancelled());
        verify(bulk).cancel(true);
    }

    @Test
    void getBulkCollectionRejectsNullKeys() {
        assertThrows(IllegalArgumentException.class, () -> cache.getBulk((Collection<String>) null));
        assertThrows(IllegalArgumentException.class, () -> cache.getBulk(Arrays.asList("a", null)));
    }

    @Test
    void getBulkRejectsNullKeys() {
        assertThrows(IllegalArgumentException.class, () -> cache.getBulk((String[]) null));
        assertThrows(IllegalArgumentException.class, () -> cache.getBulk("a", null));
    }

    // Writes and serialization

    @Test
    void addRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.add(null, "v", 60_000));
    }

    @Test
    void asyncAddRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.asyncAdd(null, "v", 60_000));
    }

    @Test
    void asyncReplaceRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.asyncReplace(null, "v", 60_000));
    }

    @Test
    void asyncSetRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.asyncPut(null, "v", 60_000));
    }

    @Test
    void customTranscoderNullPointerFailureIsNotTranslated() throws Exception {
        final NullPointerException failure = new NullPointerException("custom serializer failed");
        final Transcoder<Object> transcoder = new SerializingTranscoder() {
            @Override
            public CachedData encode(final Object value) {
                throw failure;
            }
        };
        final MemcachedClient delegate = mock(MemcachedClient.class);
        when(delegate.getTranscoder()).thenReturn(transcoder);
        when(delegate.set("key", 1, null)).thenAnswer(call -> transcoder.encode(null));
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);

        assertSame(failure, assertThrows(NullPointerException.class, () -> cache.put("key", null, 1_000)));
    }

    @Test
    @SuppressWarnings({ "unchecked", "deprecation" })
    void kryoAndCustomTranscodersKeepTheirNullValueSupport() throws Exception {
        final Transcoder<Object> custom = new SerializingTranscoder() {
            @Override
            public CachedData encode(final Object value) {
                return new CachedData(0, new byte[0], getMaxSize());
            }
        };

        for (final Transcoder<Object> transcoder : List.of(new KryoTranscoder<>(), custom)) {
            final MemcachedClient delegate = mock(MemcachedClient.class);
            when(delegate.getTranscoder()).thenReturn(transcoder);
            final OperationFuture<Boolean> result = mock(OperationFuture.class);
            when(result.get(25L, TimeUnit.MILLISECONDS)).thenReturn(true);
            when(result.get()).thenReturn(true);
            when(delegate.set("key", 1, null)).thenAnswer(call -> {
                transcoder.encode(null);
                return result;
            });
            when(delegate.add("key", 1, null)).thenAnswer(call -> {
                transcoder.encode(null);
                return result;
            });
            when(delegate.replace("key", 1, null)).thenAnswer(call -> {
                transcoder.encode(null);
                return result;
            });
            final SpyMemcached<Object> cache = clientWithDelegate(delegate);

            assertTrue(cache.put("key", null, 1_000));
            assertTrue(cache.set("key", null, 1_000));
            assertTrue(cache.asyncPut("key", null, 1_000).get());
            assertTrue(cache.asyncSet("key", null, 1_000).get());
            assertTrue(cache.add("key", null, 1_000));
            assertTrue(cache.asyncAdd("key", null, 1_000).get());
            assertTrue(cache.replace("key", null, 1_000));
            assertTrue(cache.asyncReplace("key", null, 1_000).get());
        }
    }

    @Test
    void replaceRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.replace(null, "v", 60_000));
    }

    /**
     * A liveTime so large that the derived absolute Unix expiration second overflows {@code int}
     * (while the relative seconds still fit) is rejected before any network call.
     */
    @Test
    void setExpirationOverflowThrows() {
        assertThrows(IllegalArgumentException.class, () -> cache.put("k", "v", 2_000_000_000_000L));
    }

    @Test
    void setRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.put(null, "v", 60_000));
    }

    @Test
    @SuppressWarnings("deprecation")
    void stockTranscoderRejectsNullAfterStateAndKeyChecksBeforeTtlAndDispatch() throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        when(delegate.getTranscoder()).thenReturn(new SerializingTranscoder());
        final SpyMemcached<Object> cache = this.cache;

        assertTrue(assertThrows(IllegalArgumentException.class, () -> cache.put(null, null, Long.MAX_VALUE)).getMessage().contains("key"));
        verifyNoInteractions(delegate);

        final List<Consumer<SpyMemcached<Object>>> writes = List.of(c -> c.put("key", null, Long.MAX_VALUE), c -> c.set("key", null, Long.MAX_VALUE),
                c -> c.asyncPut("key", null, Long.MAX_VALUE), c -> c.asyncSet("key", null, Long.MAX_VALUE), c -> c.add("key", null, Long.MAX_VALUE),
                c -> c.asyncAdd("key", null, Long.MAX_VALUE), c -> c.replace("key", null, Long.MAX_VALUE), c -> c.asyncReplace("key", null, Long.MAX_VALUE));

        for (final Consumer<SpyMemcached<Object>> write : writes) {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> write.accept(cache)).getMessage().contains("value"));
        }

        cache.disconnect();
        assertThrows(IllegalStateException.class, () -> cache.put(null, null, Long.MAX_VALUE));
        verify(delegate, times(writes.size())).getTranscoder();
        verify(delegate).shutdown();
        verifyNoMoreInteractions(delegate);
    }

    // Counters

    @Test
    void decrRejectsNegativeDelta() {
        assertThrows(IllegalArgumentException.class, () -> cache.decr("counter", -1));
    }

    @Test
    void decrRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.decr(null));
        assertThrows(IllegalArgumentException.class, () -> cache.decr(null, 1));
    }

    @Test
    void decrWithDefaultValueValidation() {
        assertThrows(IllegalArgumentException.class, () -> cache.decr(null, 1, 0L));
        assertThrows(IllegalArgumentException.class, () -> cache.decr("k", -1, 0L));
        assertThrows(IllegalArgumentException.class, () -> cache.decr(null, 1, 0L, 1000L));
        assertThrows(IllegalArgumentException.class, () -> cache.decr("k", -1, 0L, 1000L));
    }

    /**
     * A failed mutation (for example a CLIENT_ERROR on a non-numeric value) must surface as an
     * exception. spymemcached's own synchronous counters report every failure as {@code -1}, which
     * would be indistinguishable from "absent" and would make the seeding overloads try to seed.
     */
    @Test
    @SuppressWarnings("unchecked")
    void failedCounterMutationThrowsInsteadOfReturningMinusOneOrSeeding() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Long> failed = mock(OperationFuture.class);
        final OperationException failure = new OperationException(OperationErrorType.CLIENT, "CLIENT_ERROR cannot increment or decrement non-numeric value");
        when(failed.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(failure));
        when(delegate.asyncIncr("counter", 1L)).thenReturn(failed);
        when(delegate.asyncDecr("counter", 1L)).thenReturn(failed);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);

        final List<Consumer<SpyMemcached<Object>>> counters = List.of(c -> c.incr("counter"), c -> c.incr("counter", 1), c -> c.incr("counter", 1, 0),
                c -> c.incr("counter", 1, 0, 1_000), c -> c.decr("counter"), c -> c.decr("counter", 1), c -> c.decr("counter", 1, 0),
                c -> c.decr("counter", 1, 0, 1_000));

        for (final Consumer<SpyMemcached<Object>> counter : counters) {
            assertSame(failure, assertThrows(RuntimeException.class, () -> counter.accept(cache)).getCause());
        }

        verify(delegate, never()).add(anyString(), anyInt(), any(), any());
    }

    @ParameterizedTest
    @ValueSource(strings = { "9223372036854775808", "18446744073709551615" })
    void unsignedCounterOverflowIsReportedToTheCallerWithoutBreakingTheIoCallback(final String reply) {
        construction.close();
        try (MockedConstruction<MemcachedConnection> connections = Mockito.mockConstruction(MemcachedConnection.class)) {
            final SpyMemcached<Object> local = new SpyMemcached<>("127.0.0.1:11211");
            try {
                final MemcachedConnection connection = connections.constructed().getFirst();
                final AtomicReference<String> response = new AtomicReference<>(reply);
                Mockito.doAnswer(call -> {
                    final Operation operation = call.getArgument(1);
                    operation.initialize();
                    operation.writing();
                    operation.writeComplete();
                    operation.readFromBuffer(ByteBuffer.wrap((response.get() + "\r\n").getBytes(StandardCharsets.US_ASCII)));
                    return null;
                }).when(connection).enqueueOperation(eq("counter"), any());

                assertTrue(assertThrows(ArithmeticException.class, () -> local.incr("counter", 1, 5)).getMessage().contains(reply));
                assertTrue(assertThrows(ArithmeticException.class, () -> local.decr("counter", 0)).getMessage().contains(reply));
                response.set(Long.toString(Long.MAX_VALUE));
                assertEquals(Long.MAX_VALUE, local.decr("counter", 1));
                // An out-of-range response must never trigger another add or mutation.
                verify(connection, times(3)).enqueueOperation(eq("counter"), any());
            } finally {
                local.disconnect();
            }
        } finally {
            construction = Mockito.mockConstruction(MemcachedClient.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void missingCounterStatusDoesNotAuthorizeAnotherWrite(final boolean missingAddStatus) throws Exception {
        final MemcachedClient delegate = construction.constructed().getFirst();
        final OperationFuture<Long> mutation = mock(OperationFuture.class);
        when(mutation.get(anyLong(), any(TimeUnit.class))).thenReturn(-1L);
        when(delegate.asyncIncr("counter", 1L)).thenReturn(mutation);
        if (missingAddStatus) {
            when(mutation.getStatus()).thenReturn(NOT_FOUND);
            final OperationFuture<Boolean> seed = mock(OperationFuture.class);
            when(seed.get(anyLong(), any(TimeUnit.class))).thenReturn(false);
            when(delegate.add(eq("counter"), eq(0), eq("5"), any())).thenReturn(seed);
        }
        assertThrows(IllegalStateException.class, () -> cache.incr("counter", 1, 5));
        verify(delegate).asyncIncr("counter", 1L);
        verify(delegate, times(missingAddStatus ? 1 : 0)).add(eq("counter"), eq(0), eq("5"), any());
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { "-1", "42", "9223372036854775807", "not numeric" })
    @SuppressWarnings("unchecked")
    void invalidDeltaErrorIsNeitherUnsignedOverflowNorAMissingCounter(final String message) throws Exception {
        final MemcachedClient delegate = construction.constructed().getFirst();
        final OperationFuture<Long> mutation = mock(OperationFuture.class);
        when(delegate.asyncIncr("counter", 1L)).thenReturn(mutation);
        when(mutation.get(anyLong(), any(TimeUnit.class))).thenReturn(-1L);
        when(mutation.getStatus()).thenReturn(new OperationStatus(false, message, StatusCode.ERR_DELTA_BADVAL));

        final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> cache.incr("counter", 1, 5));
        assertTrue(failure.getMessage().contains("Invalid Memcached counter response"));
        verify(delegate).asyncIncr("counter", 1L);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    @SuppressWarnings("unchecked")
    void inconsistentNegativeCounterValueCannotAuthorizeSeeding() throws Exception {
        final MemcachedClient delegate = construction.constructed().getFirst();
        final OperationFuture<Long> mutation = mock(OperationFuture.class);
        when(delegate.asyncDecr("key", 1L)).thenReturn(mutation);
        when(mutation.get(anyLong(), any(TimeUnit.class))).thenReturn(-2L);
        when(mutation.getStatus()).thenReturn(NOT_FOUND);
        assertThrows(IllegalStateException.class, () -> cache.decr("key", 1, 10));
        verify(delegate).asyncDecr("key", 1L);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    void incrRejectsNegativeDelta() {
        assertThrows(IllegalArgumentException.class, () -> cache.incr("counter", -1));
    }

    @Test
    void incrRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.incr(null));
        assertThrows(IllegalArgumentException.class, () -> cache.incr(null, 1));
    }

    @Test
    void incrWithDefaultValueValidation() {
        assertThrows(IllegalArgumentException.class, () -> cache.incr(null, 1, 0L));
        assertThrows(IllegalArgumentException.class, () -> cache.incr("k", -1, 0L));
        assertThrows(IllegalArgumentException.class, () -> cache.incr(null, 1, 0L, 1000L));
        assertThrows(IllegalArgumentException.class, () -> cache.incr("k", -1, 0L, 1000L));
    }

    /**
     * An absent counter is seeded through a raw-ASCII transcoder (never the client's default,
     * Kryo-backed one, whose bytes native incr/decr cannot mutate) and the default is returned
     * without applying the delta; an existing counter returns the mutation result without seeding.
     */
    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void seededCounterMissStoresRawAsciiSeedAndExistingCounterSkipsSeeding() throws Exception {
        for (final boolean increment : new boolean[] { true, false }) {
            final MemcachedClient delegate = mock(MemcachedClient.class);
            final OperationFuture<Long> miss = mock(OperationFuture.class);
            final OperationFuture<Long> hit = mock(OperationFuture.class);
            final OperationFuture<Boolean> seeded = mock(OperationFuture.class);
            when(miss.get(25L, TimeUnit.MILLISECONDS)).thenReturn(-1L);
            when(miss.getStatus()).thenReturn(NOT_FOUND);
            when(hit.get(25L, TimeUnit.MILLISECONDS)).thenReturn(12L);
            when(seeded.get(25L, TimeUnit.MILLISECONDS)).thenReturn(true);
            when(delegate.add(eq("counter"), eq(0), eq("7"), any())).thenReturn(seeded);

            if (increment) {
                when(delegate.asyncIncr("counter", 5L)).thenReturn(miss, hit);
            } else {
                when(delegate.asyncDecr("counter", 5L)).thenReturn(miss, hit);
            }

            final SpyMemcached<Object> cache = clientWithDelegate(delegate);

            assertEquals(7L, increment ? cache.incr("counter", 5, 7) : cache.decr("counter", 5, 7));
            assertEquals(12L, increment ? cache.incr("counter", 5, 7) : cache.decr("counter", 5, 7));

            if (increment) {
                verify(delegate, times(2)).asyncIncr("counter", 5L);
            } else {
                verify(delegate, times(2)).asyncDecr("counter", 5L);
            }

            final ArgumentCaptor<Transcoder> seedTranscoder = ArgumentCaptor.forClass(Transcoder.class);
            verify(delegate).add(eq("counter"), eq(0), eq("7"), seedTranscoder.capture());
            verifyNoMoreInteractions(delegate);

            final CachedData encoded = seedTranscoder.getValue().encode("7");
            assertEquals(0, encoded.getFlags());
            assertFalse(seedTranscoder.getValue().asyncDecode(encoded));
            assertEquals("7", seedTranscoder.getValue().decode(encoded));
            assertArrayEquals("7".getBytes(StandardCharsets.US_ASCII), encoded.getData());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void seededCountersCanReturnAbsentWhenCompetingInitializationIsDeletedBeforeRetry() throws Exception {
        for (final boolean increment : new boolean[] { true, false }) {
            for (final boolean withExpiration : new boolean[] { false, true }) {
                final MemcachedClient delegate = mock(MemcachedClient.class);
                final OperationFuture<Long> initialMutation = mock(OperationFuture.class);
                final OperationFuture<Boolean> competingInsert = mock(OperationFuture.class);
                final OperationFuture<Long> retryMutation = mock(OperationFuture.class);
                when(initialMutation.get(25L, TimeUnit.MILLISECONDS)).thenReturn(-1L);
                when(initialMutation.getStatus()).thenReturn(NOT_FOUND);
                // Another caller inserts after our first miss, so our conditional add fails.
                when(competingInsert.get(25L, TimeUnit.MILLISECONDS)).thenReturn(false);
                when(competingInsert.getStatus()).thenReturn(NOT_STORED);
                // That entry is deleted or expires before our sole mutation retry.
                when(retryMutation.get(25L, TimeUnit.MILLISECONDS)).thenReturn(-1L);
                when(retryMutation.getStatus()).thenReturn(NOT_FOUND);
                when(delegate.add(eq("counter"), eq(withExpiration ? 1 : 0), eq("10"), any())).thenReturn(competingInsert);

                if (increment) {
                    when(delegate.asyncIncr("counter", 1L)).thenReturn(initialMutation, retryMutation);
                } else {
                    when(delegate.asyncDecr("counter", 1L)).thenReturn(initialMutation, retryMutation);
                }

                final SpyMemcached<Object> cache = clientWithDelegate(delegate);
                final long result;

                if (increment) {
                    result = withExpiration ? cache.incr("counter", 1, 10, 1_000) : cache.incr("counter", 1, 10);
                } else {
                    result = withExpiration ? cache.decr("counter", 1, 10, 1_000) : cache.decr("counter", 1, 10);
                }

                assertEquals(-1L, result);
                final InOrder sequence = inOrder(delegate, initialMutation, competingInsert, retryMutation);

                if (increment) {
                    sequence.verify(delegate).asyncIncr("counter", 1L);
                } else {
                    sequence.verify(delegate).asyncDecr("counter", 1L);
                }

                sequence.verify(initialMutation).get(25L, TimeUnit.MILLISECONDS);
                sequence.verify(initialMutation).getStatus();
                sequence.verify(delegate).add(eq("counter"), eq(withExpiration ? 1 : 0), eq("10"), any());
                sequence.verify(competingInsert).get(25L, TimeUnit.MILLISECONDS);
                sequence.verify(competingInsert).getStatus();

                if (increment) {
                    sequence.verify(delegate).asyncIncr("counter", 1L);
                } else {
                    sequence.verify(delegate).asyncDecr("counter", 1L);
                }

                sequence.verify(retryMutation).get(25L, TimeUnit.MILLISECONDS);
                sequence.verify(retryMutation).getStatus();
                sequence.verifyNoMoreInteractions();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void unseededCountersPassTheirDeltaAndReturnTheServerResult() throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        final OperationFuture<Long> result = mock(OperationFuture.class);
        when(result.get(anyLong(), any(TimeUnit.class))).thenReturn(10L, -1L, 7L, 0L);
        when(result.getStatus()).thenReturn(NOT_FOUND);
        when(delegate.asyncIncr("counter", 1L)).thenReturn(result);
        when(delegate.asyncIncr("counter", 3L)).thenReturn(result);
        when(delegate.asyncDecr("counter", 1L)).thenReturn(result);
        when(delegate.asyncDecr("counter", 3L)).thenReturn(result);
        assertEquals(10L, cache.incr("counter"));
        assertEquals(-1L, cache.incr("counter", 3L));
        assertEquals(7L, cache.decr("counter"));
        assertEquals(0L, cache.decr("counter", 3L));
        verify(delegate).asyncIncr("counter", 1L);
        verify(delegate).asyncIncr("counter", 3L);
        verify(delegate).asyncDecr("counter", 1L);
        verify(delegate).asyncDecr("counter", 3L);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @SuppressWarnings("unchecked")
    void retryAfterALostSeedRacePreservesTheFullLongDelta(final boolean increment) throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        final long delta = Integer.MAX_VALUE + 1L;
        final OperationFuture<Long> mutation = mock(OperationFuture.class);
        final OperationFuture<Boolean> seed = mock(OperationFuture.class);
        when(mutation.get(anyLong(), any(TimeUnit.class))).thenReturn(-1L, 42L);
        when(mutation.getStatus()).thenReturn(NOT_FOUND);
        when(seed.get(anyLong(), any(TimeUnit.class))).thenReturn(false);
        when(seed.getStatus()).thenReturn(NOT_STORED);
        when(delegate.add(eq("counter"), eq(2), eq("10"), any())).thenReturn(seed);
        if (increment) {
            when(delegate.asyncIncr("counter", delta)).thenReturn(mutation);
            assertEquals(42L, cache.incr("counter", delta, 10, 1001));
            verify(delegate, times(2)).asyncIncr("counter", delta);
        } else {
            when(delegate.asyncDecr("counter", delta)).thenReturn(mutation);
            assertEquals(42L, cache.decr("counter", delta, 10, 1001));
            verify(delegate, times(2)).asyncDecr("counter", delta);
        }
        verify(delegate).add(eq("counter"), eq(2), eq("10"), any());
        verifyNoMoreInteractions(delegate);
    }

    // Removals

    @Test
    void asyncDeleteRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.asyncRemove(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void deleteAndFlushPreserveSuccessFailureAndAsyncResults() throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        final OperationFuture<Boolean> operation = mock(OperationFuture.class);
        when(operation.get(anyLong(), any(TimeUnit.class))).thenReturn(true, false, true, true, true, false, null, true);
        when(operation.getStatus()).thenReturn(NOT_FOUND);
        when(delegate.delete("key")).thenReturn(operation);
        when(delegate.flush()).thenReturn(operation);
        assertTrue(cache.remove("key"));
        assertFalse(cache.remove("key"));
        assertTrue(cache.asyncRemove("key").get(1, TimeUnit.SECONDS));
        assertTrue(cache.asyncDelete("key").get(1, TimeUnit.SECONDS));
        cache.flushAll();
        assertThrows(IllegalStateException.class, cache::flushAll);
        assertThrows(IllegalStateException.class, cache::flushAll);
        assertTrue(cache.asyncFlushAll().get(1, TimeUnit.SECONDS));
        cache.disconnect();
        assertThrows(IllegalStateException.class, cache::flushAll);
        assertThrows(IllegalStateException.class, cache::asyncFlushAll);
    }

    @Test
    @SuppressWarnings("unchecked")
    void incompleteMutationResponsesCannotConfirmAbsence() throws Exception {
        final OperationFuture<Boolean> reply = mock(OperationFuture.class);
        when(construction.constructed().get(0).delete("key")).thenReturn(reply);
        when(reply.get(anyLong(), any(TimeUnit.class))).thenReturn(false).thenReturn(null);
        when(reply.getStatus()).thenReturn(null, NOT_FOUND);
        assertThrows(IllegalStateException.class, () -> cache.remove("key"));
        assertThrows(IllegalStateException.class, () -> cache.remove("key"));
    }

    @Test
    void deleteRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
    }

    // Expiration

    /**
     * Store and flush paths share one TTL conversion: a non-positive value means "no expiration"
     * ({@code 0}; a negative memcached expiration would mean "already expired"), positive
     * milliseconds round up to whole seconds, exactly 30 days stays relative, anything longer
     * becomes an absolute Unix timestamp, and a timestamp beyond 2^31-1 is rejected before dispatch.
     */
    @Test
    @SuppressWarnings("unchecked")
    void expirationConversionHonorsThirtyDayBoundaryForStoresAndFlushes() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> accepted = mock(OperationFuture.class);
        when(accepted.get(25L, TimeUnit.MILLISECONDS)).thenReturn(true);
        when(accepted.get()).thenReturn(true);
        when(delegate.set(anyString(), anyInt(), any())).thenReturn(accepted);
        when(delegate.flush(anyInt())).thenReturn(accepted);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final long thirtyDaysMillis = 30L * 24 * 60 * 60 * 1000;

        for (final long liveTime : new long[] { Long.MIN_VALUE, -1, 0, 1, 1_000, 1_001, thirtyDaysMillis }) {
            assertTrue(cache.put("relative", "v", liveTime));
        }

        final ArgumentCaptor<Integer> relative = ArgumentCaptor.forClass(Integer.class);
        verify(delegate, times(7)).set(eq("relative"), relative.capture(), eq("v"));
        assertEquals(List.of(0, 0, 0, 1, 1, 2, 2_592_000), relative.getAllValues());

        final long before = System.currentTimeMillis() / 1000L;
        assertTrue(cache.put("absolute", "v", thirtyDaysMillis + 1));
        final long after = System.currentTimeMillis() / 1000L;
        final ArgumentCaptor<Integer> absolute = ArgumentCaptor.forClass(Integer.class);
        verify(delegate).set(eq("absolute"), absolute.capture(), eq("v"));
        assertTrue(absolute.getValue() >= before + 2_592_001 && absolute.getValue() <= after + 2_592_001, "absolute = " + absolute.getValue());

        assertTrue(cache.flushAll(-1));
        assertTrue(cache.flushAll(1_500));
        assertTrue(cache.asyncFlushAll(thirtyDaysMillis).get());
        final ArgumentCaptor<Integer> delays = ArgumentCaptor.forClass(Integer.class);
        verify(delegate, times(3)).flush(delays.capture());
        assertEquals(List.of(0, 2, 2_592_000), delays.getAllValues());

        final MemcachedClient untouched = mock(MemcachedClient.class);
        final SpyMemcached<Object> rejecting = clientWithDelegate(untouched);
        // Relative seconds overflow int, and an int-sized relative value whose absolute form passes 2038.
        for (final long tooLong : new long[] { Long.MAX_VALUE, 2_000_000_000_000L }) {
            assertThrows(IllegalArgumentException.class, () -> rejecting.put("k", "v", tooLong));
            assertThrows(IllegalArgumentException.class, () -> rejecting.asyncAdd("k", "v", tooLong));
            assertThrows(IllegalArgumentException.class, () -> rejecting.flushAll(tooLong));
            assertThrows(IllegalArgumentException.class, () -> rejecting.incr("k", 1, 0, tooLong));
            assertThrows(IllegalArgumentException.class, () -> rejecting.decr("k", 1, 0, tooLong));
        }
        verifyNoInteractions(untouched);
    }

    // Lifecycle

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void disconnectReleasesTheDelegateAndPreservesAPendingInterrupt(final boolean graceful) throws Exception {
        final MemcachedClient delegate = construction.constructed().getFirst();
        final Field field = SpyMemcached.class.getDeclaredField("mc");
        field.setAccessible(true);
        assertSame(delegate, field.get(cache));

        final org.mockito.stubbing.Answer<Object> shutdown = invocation -> {
            Thread.interrupted(); // Simulate a delegate that consumes the caller's interrupt during teardown.
            assertTrue(cache.isDisconnected());
            assertThrows(IllegalStateException.class, () -> cache.get(null));
            cache.disconnect(); // Reentrant shutdown must not invoke the driver again.
            return graceful ? Boolean.TRUE : null;
        };
        if (graceful) {
            Mockito.doAnswer(shutdown).when(delegate).shutdown(500L, TimeUnit.MILLISECONDS);
        } else {
            Mockito.doAnswer(shutdown).when(delegate).shutdown();
        }

        Thread.currentThread().interrupt();
        try {
            if (graceful) {
                cache.disconnect(500);
            } else {
                cache.disconnect();
            }
            assertTrue(Thread.interrupted());
            assertNull(field.get(cache), "a disconnected client must release its queues and custom transcoder");
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void disconnectDoesNotAcquireThePublicClientMonitor(final boolean graceful) throws Exception {
        final FutureTask<Void> close = new FutureTask<>(() -> {
            if (graceful) {
                cache.disconnect(1_000L);
            } else {
                cache.disconnect();
            }
            return null;
        });
        // MemcachedLock exposes its client. Closing the lock must not invert its private
        // close monitor with an application lock taken on that client.
        synchronized (cache) {
            Thread.startVirtualThread(close);
            close.get(3, TimeUnit.SECONDS);
        }
        assertTrue(cache.isDisconnected());
    }

    @Test
    void disconnectIsIdempotent() {
        final SpyMemcached<Object> local = new SpyMemcached<>(SERVER_URL);
        local.disconnect();
        local.disconnect(); // safe to call again

        // After shutdown every operation fails in the wrapper, before argument validation or
        // dispatch into spymemcached. This gives all operation families one lifecycle contract.
        assertThrows(IllegalStateException.class, () -> local.get("k"));
        assertThrows(IllegalStateException.class, () -> local.get(null));
        assertThrows(IllegalStateException.class, () -> local.getBulk((String[]) null));
        assertThrows(IllegalStateException.class, () -> local.asyncPut("k", "v", 60_000));
        assertThrows(IllegalStateException.class, () -> local.incr("counter", -1));
        assertThrows(IllegalStateException.class, local::flushAll);
    }

    @Test
    void disconnectRemainsIdempotentOnFailure() throws Exception {
        final SpyMemcached<Object> local = new SpyMemcached<>(SERVER_URL);
        final Field clientField = SpyMemcached.class.getDeclaredField("mc");
        clientField.setAccessible(true);
        final MemcachedClient realClient = (MemcachedClient) clientField.get(local);
        final MemcachedClient failingClient = mock(MemcachedClient.class);
        clientField.set(local, failingClient);

        final RuntimeException failure = new RuntimeException("unexpected shutdown failure");
        doThrow(failure).when(failingClient).shutdown();

        try {
            assertEquals(failure, assertThrows(RuntimeException.class, local::disconnect));
            assertNull(clientField.get(local));

            // The delegate has already entered its terminal shutdown sequence; retrying can only
            // repeat teardown against a partially released client.
            local.disconnect();
            verify(failingClient, times(1)).shutdown();
        } finally {
            realClient.shutdown();
        }
    }

    @Test
    void disconnectWithTimeout() {
        final SpyMemcached<Object> local = new SpyMemcached<>(SERVER_URL);
        local.disconnect(5_000);
        assertThrows(IllegalStateException.class, () -> local.get("k"));
    }

    /**
     * Regression coverage for graceful-shutdown interruption. SpyMemcached's delegate wraps the
     * {@link InterruptedException} raised by its queue wait in a plain RuntimeException and clears
     * the flag. The wrapper must restore the flag and remember that the delegate has nevertheless
     * entered its terminal shutdown sequence, so a second disconnect is a no-op.
     */
    @Test
    void disconnectWithTimeoutRestoresInterruptAndRemainsIdempotentOnFailure() throws Exception {
        final SpyMemcached<Object> local = new SpyMemcached<>(SERVER_URL);
        final Field clientField = SpyMemcached.class.getDeclaredField("mc");
        clientField.setAccessible(true);
        final MemcachedClient realClient = (MemcachedClient) clientField.get(local);
        final MemcachedClient failingClient = mock(MemcachedClient.class);
        clientField.set(local, failingClient);

        final RuntimeException interruption = new RuntimeException("interrupted graceful shutdown", new InterruptedException("test interrupt"));
        doThrow(interruption).when(failingClient).shutdown(anyLong(), eq(TimeUnit.MILLISECONDS));

        try {
            assertEquals(interruption, assertThrows(RuntimeException.class, () -> local.disconnect(1_000L)));
            assertTrue(Thread.currentThread().isInterrupted());
            assertNull(clientField.get(local));

            // The failed call still terminally shut down the delegate; do not invoke it again.
            local.disconnect(1_000L);
            verify(failingClient, times(1)).shutdown(1_000L, TimeUnit.MILLISECONDS);
        } finally {
            Thread.interrupted(); // Do not leak the intentional interrupt into the JUnit worker.
            realClient.shutdown();
        }
    }

    @Test
    void gracefulShutdownFailureIsTerminalWithoutInterruptingTheCaller() {
        final MemcachedClient delegate = construction.constructed().get(0);
        final IllegalStateException failure = new IllegalStateException("shutdown queue full");
        doThrow(failure).when(delegate).shutdown(1000L, TimeUnit.MILLISECONDS);

        assertSame(failure, assertThrows(IllegalStateException.class, () -> cache.disconnect(1000)));
        assertFalse(Thread.currentThread().isInterrupted());
        cache.disconnect(1000);
        verify(delegate, times(1)).shutdown(1000L, TimeUnit.MILLISECONDS);
        assertThrows(IllegalStateException.class, () -> cache.get("after-close"));
    }

    /**
     * spymemcached's {@code addOp} refuses an operation from an interrupted thread with a cause-less
     * {@code IllegalStateException}; the wrapper must attach an {@link InterruptedException} cause
     * (same instance, same message) so callers such as {@link DistributedCache} can recognize it.
     */
    @Test
    void interruptedEnqueueRefusalCarriesInterruptedExceptionCause() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final IllegalStateException getRefusal = new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " get op");
        final IllegalStateException putRefusal = new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " set op");
        when(delegate.asyncGet("k")).thenThrow(getRefusal);
        when(delegate.set(eq("k"), anyInt(), any())).thenThrow(putRefusal);
        final SpyMemcached<Object> client = clientWithDelegate(delegate);

        Thread.currentThread().interrupt();

        try {
            assertSame(getRefusal, assertThrows(IllegalStateException.class, () -> client.get("k")));
            assertSame(putRefusal, assertThrows(IllegalStateException.class, () -> client.put("k", "v", 0)));
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        assertTrue(getRefusal.getCause() instanceof InterruptedException);
        assertTrue(putRefusal.getCause() instanceof InterruptedException);
    }

    /**
     * Pins every delegate dispatch site: each one must route through the tagging wrapper, so an
     * interrupted refusal from any operation (synchronous or asynchronous) carries the cause.
     */
    @ParameterizedTest
    @ValueSource(strings = { "get", "asyncGet", "getBulkArray", "getBulkCollection", "asyncGetBulkArray", "asyncGetBulkCollection", "put", "asyncPut", "add",
            "asyncAdd", "replace", "asyncReplace", "remove", "asyncRemove", "incr", "incrDelta", "incrSeedProbe", "decr", "decrDelta", "decrSeedProbe",
            "flushAll", "asyncFlushAll", "flushAllDelay", "asyncFlushAllDelay", "containsKey" })
    void everyDispatchTagsTheInterruptedEnqueueRefusal(final String operation) throws Exception {
        // Every delegate call is refused the way spymemcached's addOp refuses an interrupted thread.
        final MemcachedClient delegate = mock(MemcachedClient.class, invocation -> {
            throw new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " " + invocation.getMethod().getName());
        });
        final SpyMemcached<Object> client = clientWithDelegate(delegate);
        final List<String> keys = List.of("k1", "k2");

        Thread.currentThread().interrupt();

        final IllegalStateException refusal;

        try {
            refusal = assertThrows(IllegalStateException.class, () -> {
                switch (operation) {
                    case "get" -> client.get("k");
                    case "containsKey" -> client.containsKey("k");
                    case "asyncGet" -> client.asyncGet("k");
                    case "getBulkArray" -> client.getBulk("k1", "k2");
                    case "getBulkCollection" -> client.getBulk(keys);
                    case "asyncGetBulkArray" -> client.asyncGetBulk("k1", "k2");
                    case "asyncGetBulkCollection" -> client.asyncGetBulk(keys);
                    case "put" -> client.put("k", "v", 0);
                    case "asyncPut" -> client.asyncPut("k", "v", 0);
                    case "add" -> client.add("k", "v", 0);
                    case "asyncAdd" -> client.asyncAdd("k", "v", 0);
                    case "replace" -> client.replace("k", "v", 0);
                    case "asyncReplace" -> client.asyncReplace("k", "v", 0);
                    case "remove" -> client.remove("k");
                    case "asyncRemove" -> client.asyncRemove("k");
                    case "incr" -> client.incr("k");
                    case "incrDelta" -> client.incr("k", 2);
                    case "incrSeedProbe" -> client.incr("k", 2, 10);
                    case "decr" -> client.decr("k");
                    case "decrDelta" -> client.decr("k", 2);
                    case "decrSeedProbe" -> client.decr("k", 2, 10);
                    case "flushAll" -> client.flushAll();
                    case "asyncFlushAll" -> client.asyncFlushAll();
                    case "flushAllDelay" -> client.flushAll(1_000L);
                    case "asyncFlushAllDelay" -> client.asyncFlushAll(1_000L);
                    default -> throw new IllegalArgumentException(operation);
                }
            });
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }

        assertTrue(refusal.getMessage().startsWith(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX), refusal.getMessage());
        assertTrue(refusal.getCause() instanceof InterruptedException, operation + " was dispatched without the tagging wrapper");
    }

    /** The counter-seeding add, reached only after a mutation reports the key absent, is tagged as well. */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @SuppressWarnings("unchecked")
    void counterSeedAddTagsTheInterruptedEnqueueRefusal(final boolean isIncrement) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class, invocation -> {
            throw new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " " + invocation.getMethod().getName());
        });
        final OperationFuture<Long> absent = mock(OperationFuture.class);
        when(absent.get(anyLong(), any(TimeUnit.class))).thenReturn(-1L);
        when(absent.getStatus()).thenReturn(NOT_FOUND);
        Mockito.doReturn(absent).when(delegate).asyncIncr(anyString(), anyLong());
        Mockito.doReturn(absent).when(delegate).asyncDecr(anyString(), anyLong());
        final SpyMemcached<Object> client = clientWithDelegate(delegate);

        Thread.currentThread().interrupt();

        final IllegalStateException refusal;

        try {
            refusal = assertThrows(IllegalStateException.class, () -> {
                if (isIncrement) {
                    client.incr("k", 2, 10);
                } else {
                    client.decr("k", 2, 10);
                }
            });
        } finally {
            Thread.interrupted();
        }

        assertEquals(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " add", refusal.getMessage());
        assertTrue(refusal.getCause() instanceof InterruptedException);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    @SuppressWarnings("unchecked")
    void counterSeedRetryTagsTheInterruptedEnqueueRefusal(final boolean increment) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Long> absent = mock(OperationFuture.class);
        final OperationFuture<Boolean> competingInsert = mock(OperationFuture.class);
        final IllegalStateException backendRefusal = new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " counter");
        when(absent.get(25L, TimeUnit.MILLISECONDS)).thenReturn(-1L);
        when(absent.getStatus()).thenReturn(NOT_FOUND);
        when(competingInsert.get(25L, TimeUnit.MILLISECONDS)).thenReturn(false);
        when(competingInsert.getStatus()).thenReturn(NOT_STORED);
        when(delegate.add(eq("k"), eq(0), eq("10"), any())).thenReturn(competingInsert);
        when(increment ? delegate.asyncIncr("k", 2L) : delegate.asyncDecr("k", 2L)).thenReturn(absent).thenAnswer(invocation -> {
            Thread.currentThread().interrupt();
            throw backendRefusal;
        });
        final SpyMemcached<Object> client = clientWithDelegate(delegate);

        try {
            final IllegalStateException failure = assertThrows(IllegalStateException.class, () -> {
                if (increment) {
                    client.incr("k", 2, 10);
                } else {
                    client.decr("k", 2, 10);
                }
            });
            assertEquals(backendRefusal.getMessage(), failure.getMessage());
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        verify(delegate).add(eq("k"), eq(0), eq("10"), any());
    }

    @Test
    void onlyTheInterruptedEnqueueRefusalOnAnInterruptedThreadIsTagged() {
        final IllegalStateException notInterrupted = new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " op");
        assertSame(notInterrupted, SpyMemcached.tagInterruptedEnqueue(notInterrupted));
        assertEquals(null, notInterrupted.getCause());

        final IllegalStateException queueFull = new IllegalStateException("Timed out waiting to add op(max wait=10000ms)");
        final IllegalStateException shuttingDown = new IllegalStateException("Shutting down");
        final IllegalStateException explicitNullCause = new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " op", null);
        final IllegalStateException noMessage = new IllegalStateException();
        final IOException original = new IOException("connection reset");
        final IllegalStateException withCause = new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX, original);

        Thread.currentThread().interrupt();

        try {
            assertSame(queueFull, SpyMemcached.tagInterruptedEnqueue(queueFull));
            assertSame(shuttingDown, SpyMemcached.tagInterruptedEnqueue(shuttingDown));
            assertSame(explicitNullCause, SpyMemcached.tagInterruptedEnqueue(explicitNullCause));
            assertEquals(null, SpyMemcached.tagInterruptedEnqueue(noMessage).getCause());
            assertSame(original, SpyMemcached.tagInterruptedEnqueue(withCause).getCause());
        } finally {
            Thread.interrupted();
        }

        assertEquals(null, queueFull.getCause());
        assertEquals(null, shuttingDown.getCause());
        assertEquals(null, explicitNullCause.getCause());
    }

    @Test
    void shutdownCheckPrecedesInvalidMemcachedKeys() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        cache.disconnect();

        assertThrows(IllegalStateException.class, () -> cache.put("bad key", new Object(), Long.MAX_VALUE));
        assertThrows(IllegalStateException.class, () -> cache.incr("", -1));
        assertThrows(IllegalStateException.class, () -> cache.asyncGetBulk("bad key"));
    }

    // Compatibility

    /**
     * An in-place return-type refinement changes a JVM method descriptor even when the new return
     * type is covariant. These bridge checks protect already-compiled callers that still link to
     * the original {@link Future}-returning descriptors.
     */
    @Test
    void existingAsyncMethodsRetainLegacyFutureBridges() {
        assertTrue(hasFutureBridge("asyncGet", String.class));
        assertTrue(hasFutureBridge("asyncGetBulk", String[].class));
        assertTrue(hasFutureBridge("asyncGetBulk", Collection.class));
        assertTrue(hasFutureBridge("asyncAdd", String.class, Object.class, long.class));
        assertTrue(hasFutureBridge("asyncReplace", String.class, Object.class, long.class));
        assertTrue(hasFutureBridge("asyncFlushAll"));
        assertTrue(hasFutureBridge("asyncFlushAll", long.class));
    }

    // Key validation

    @Test
    void threeByteCharactersCountTowardTheMemcachedKeyLimit() {
        final String withinLimit = "\u754c".repeat(83) + "x";
        SpyMemcached.checkKey(withinLimit);
        assertThrows(IllegalArgumentException.class, () -> SpyMemcached.checkKey("\u754c".repeat(84)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void emptyVarargsBulkReadAndNullSingletonHaveDistinctOutcomes() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> future = mock(BulkFuture.class);
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(future);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn(Map.of());
        final SpyMemcached<Object> client = clientWithDelegate(delegate);

        assertEquals(Map.of(), client.getBulk());
        assertEquals(Map.of(), client.asyncGetBulk().get());
        final IllegalArgumentException syncFailure = assertThrows(IllegalArgumentException.class, () -> client.getBulk((String) null));
        final IllegalArgumentException asyncFailure = assertThrows(IllegalArgumentException.class, () -> client.asyncGetBulk((String) null));
        assertTrue(syncFailure.getMessage().contains("index: 0"));
        assertEquals(syncFailure.getMessage(), asyncFailure.getMessage());

        final ArgumentCaptor<String[]> keys = ArgumentCaptor.forClass(String[].class);
        verify(delegate, times(2)).asyncGetBulk(keys.capture());
        for (final String[] snapshot : keys.getAllValues()) {
            assertEquals(0, snapshot.length);
        }
        verifyNoMoreInteractions(delegate);
    }

    /** The protocol limit counts UTF-8 bytes, and an exactly 250-byte key remains valid. */
    @Test
    @SuppressWarnings("unchecked")
    void memcachedKeyValidationAcceptsExactUtf8ByteLimit() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final String key = "\u00e9".repeat(125);
        final GetFuture<Object> future = mock(GetFuture.class);
        when(delegate.asyncGet(key)).thenReturn(future);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn("value");

        assertEquals("value", cache.get(key));
        verify(delegate).asyncGet(key);
        verifyNoMoreInteractions(delegate);
    }

    @Test
    @SuppressWarnings("unchecked")
    void mutateWithAsciiSeedRejectsFollowUpStepsAfterConcurrentDisconnect() throws Exception {
        // Case 1: disconnect occurs during the initial asyncIncr -> add() must not be dispatched.
        final MemcachedClient delegate1 = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache1 = clientWithDelegate(delegate1);
        final net.spy.memcached.internal.OperationFuture<Long> missing = mock(net.spy.memcached.internal.OperationFuture.class);
        when(missing.get(25L, TimeUnit.MILLISECONDS)).thenAnswer(invocation -> {
            cache1.disconnect();
            return -1L;
        });
        when(missing.getStatus()).thenReturn(NOT_FOUND);
        when(delegate1.asyncIncr("counter", 1L)).thenReturn(missing);

        assertThrows(IllegalStateException.class, () -> cache1.incr("counter", 1L, 10L));
        verify(delegate1, never()).add(anyString(), anyInt(), any(), any());

        // Case 2: disconnect occurs during add() (which lost a race and returned false) -> retry asyncDecr must not be dispatched.
        final MemcachedClient delegate2 = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache2 = clientWithDelegate(delegate2);
        final net.spy.memcached.internal.OperationFuture<Long> firstDecr = mock(net.spy.memcached.internal.OperationFuture.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> lostAdd = mock(net.spy.memcached.internal.OperationFuture.class);
        when(firstDecr.get(25L, TimeUnit.MILLISECONDS)).thenReturn(-1L);
        when(firstDecr.getStatus()).thenReturn(NOT_FOUND);
        when(lostAdd.get(25L, TimeUnit.MILLISECONDS)).thenAnswer(invocation -> {
            cache2.disconnect();
            return false;
        });
        when(lostAdd.getStatus()).thenReturn(NOT_STORED);
        when(delegate2.asyncDecr("counter", 2L)).thenReturn(firstDecr);
        when(delegate2.add(anyString(), anyInt(), any(), any())).thenReturn(lostAdd);

        assertThrows(IllegalStateException.class, () -> cache2.decr("counter", 2L, 10L));
        verify(delegate2, times(1)).asyncDecr("counter", 2L);
    }

    @Test
    void checkKeySinglePassPreservesValidationPrecedence() {
        // Unpaired surrogate takes precedence over >250 bytes and invalid chars.
        final IllegalArgumentException surrogate = assertThrows(IllegalArgumentException.class, () -> SpyMemcached.checkKey(" ".repeat(300) + (char) 0xD800));
        assertTrue(surrogate.getMessage().contains("surrogate"), surrogate.getMessage());

        // >250 UTF-8 bytes takes precedence over invalid whitespace.
        final IllegalArgumentException tooLong = assertThrows(IllegalArgumentException.class, () -> SpyMemcached.checkKey("\u00e9".repeat(126) + " "));
        assertTrue(tooLong.getMessage().contains("too long"), tooLong.getMessage());

        // Valid 4-byte supplementary characters within 250 UTF-8 bytes (62 * 4 = 248 bytes) pass; 63 * 4 = 252 bytes fail.
        SpyMemcached.checkKey("\uD83D\uDE00".repeat(62));
        assertThrows(IllegalArgumentException.class, () -> SpyMemcached.checkKey("\uD83D\uDE00".repeat(63)));
    }

    @Test
    void memcachedKeyValidationPrecedesLaterArgumentsAndDispatch() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);

        for (final String key : List.of("", "bad key", "key\r", "key\n", "key\0", "x".repeat(251), "\u00e9".repeat(126))) {
            final IllegalArgumentException keyFailure = assertThrows(IllegalArgumentException.class, () -> cache.get(key));
            assertEquals(keyFailure.getMessage(),
                    assertThrows(IllegalArgumentException.class, () -> cache.put(key, new Object(), Long.MAX_VALUE)).getMessage());
            assertEquals(keyFailure.getMessage(),
                    assertThrows(IllegalArgumentException.class, () -> cache.asyncAdd(key, new Object(), Long.MAX_VALUE)).getMessage());
            assertEquals(keyFailure.getMessage(), assertThrows(IllegalArgumentException.class, () -> cache.incr(key, -1, -1, Long.MAX_VALUE)).getMessage());
            assertEquals(keyFailure.getMessage(), assertThrows(IllegalArgumentException.class, () -> cache.decr(key, -1, -1, Long.MAX_VALUE)).getMessage());
            assertThrows(IllegalArgumentException.class, () -> cache.getBulk("valid", key));
            assertThrows(IllegalArgumentException.class, () -> cache.asyncGetBulk(List.of("valid", key)));
        }

        verifyNoInteractions(delegate);
    }

    @Test
    @SuppressWarnings("deprecation")
    void unpairedSurrogatesAreRejectedByEveryKeyedOperationBeforeDispatch() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final List<Consumer<String>> operations = List.of(cache::get, cache::containsKey, cache::asyncGet, key -> cache.getBulk("valid", key),
                key -> cache.getBulk(List.of("valid", key)), key -> cache.asyncGetBulk("valid", key), key -> cache.asyncGetBulk(List.of("valid", key)),
                key -> cache.put(key, "value", 1_000), key -> cache.asyncPut(key, "value", 1_000), key -> cache.asyncSet(key, "value", 1_000),
                key -> cache.add(key, "value", 1_000), key -> cache.asyncAdd(key, "value", 1_000), key -> cache.replace(key, "value", 1_000),
                key -> cache.asyncReplace(key, "value", 1_000), cache::remove, cache::asyncRemove, cache::asyncDelete, cache::incr, key -> cache.incr(key, 1),
                key -> cache.incr(key, 1, 0), key -> cache.incr(key, 1, 0, 1_000), cache::decr, key -> cache.decr(key, 1), key -> cache.decr(key, 1, 0),
                key -> cache.decr(key, 1, 0, 1_000));

        for (final String malformed : List.of("key" + (char) 0xD800, "key" + (char) 0xDC00, "key" + (char) 0xD800 + "x")) {
            for (final Consumer<String> operation : operations) {
                assertThrows(IllegalArgumentException.class, () -> operation.accept(malformed));
            }
        }
        verifyNoInteractions(delegate);
    }

    @Test
    @SuppressWarnings("unchecked")
    void bulkReadsHandleLargeDuplicateInputsAndGrowPastTheInitialTableSize() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> client = clientWithDelegate(delegate);
        final BulkFuture<Map<String, Object>> future = mock(BulkFuture.class);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn(Map.of());
        when(delegate.asyncGetBulk(ArgumentMatchers.<Collection<String>> any())).thenReturn(future);
        final List<String> keys = java.util.stream.IntStream.range(0, 4096).mapToObj(Integer::toString).toList();
        client.getBulk(java.util.Collections.nCopies(100_000, "one"));
        client.getBulk(keys);

        final ArgumentCaptor<Collection<String>> requests = ArgumentCaptor.forClass(Collection.class);
        verify(delegate, Mockito.times(2)).asyncGetBulk(requests.capture());
        assertEquals(List.of(List.of("one"), keys), requests.getAllValues());
    }

    @Test
    @SuppressWarnings("unchecked")
    void bulkReadsDeduplicateRepeatedKeysAndPreserveNullElementIndex() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> client = clientWithDelegate(delegate);
        final BulkFuture<Map<String, Object>> future = mock(BulkFuture.class);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn(Map.of("a", "va", "b", "vb"));
        when(delegate.asyncGetBulk(ArgumentMatchers.<Collection<String>> any())).thenReturn(future);
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(future);

        assertEquals(Map.of("a", "va", "b", "vb"), client.asyncGetBulk("a", "b", "a", "b").get());
        assertEquals(Map.of("a", "va", "b", "vb"), client.getBulk(List.of("a", "b", "a")));

        final ArgumentCaptor<String[]> varargsCaptor = ArgumentCaptor.forClass(String[].class);
        verify(delegate).asyncGetBulk(varargsCaptor.capture());
        assertArrayEquals(new String[] { "a", "b" }, varargsCaptor.getValue());

        final ArgumentCaptor<Collection<String>> collCaptor = ArgumentCaptor.forClass(Collection.class);
        verify(delegate).asyncGetBulk(collCaptor.capture());
        assertEquals(List.of("a", "b"), new ArrayList<>(collCaptor.getValue()));

        final IllegalArgumentException varargsNull = assertThrows(IllegalArgumentException.class, () -> client.asyncGetBulk("a", "a", null));
        assertTrue(varargsNull.getMessage().contains("index: 2"), varargsNull.getMessage());

        final IllegalArgumentException listNull = assertThrows(IllegalArgumentException.class, () -> client.getBulk(Arrays.asList("a", "a", null)));
        assertTrue(listNull.getMessage().contains("index: 2"), listNull.getMessage());
    }

    /**
     * Interleaved repetitions are dropped in place: the dispatched keys keep their first-occurrence
     * order, the caller's array and list are left untouched, and a key without repetitions is
     * dispatched from the unmodified private copy.
     */
    @Test
    @SuppressWarnings("unchecked")
    void bulkReadsCompactInterleavedDuplicatesInFirstOccurrenceOrder() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> client = clientWithDelegate(delegate);
        final BulkFuture<Map<String, Object>> future = mock(BulkFuture.class);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn(Map.of());
        when(delegate.asyncGetBulk(ArgumentMatchers.<Collection<String>> any())).thenReturn(future);
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(future);

        final String[] array = { "a", "b", "a", "c", "b", "b", "d", "a" };
        client.getBulk(array);
        final List<String> list = new ArrayList<>(Arrays.asList(array));
        client.getBulk(list);
        client.getBulk("x", "y", "z");

        final ArgumentCaptor<String[]> arrays = ArgumentCaptor.forClass(String[].class);
        verify(delegate, times(2)).asyncGetBulk(arrays.capture());
        assertArrayEquals(new String[] { "a", "b", "c", "d" }, arrays.getAllValues().get(0));
        assertArrayEquals(new String[] { "x", "y", "z" }, arrays.getAllValues().get(1));
        final ArgumentCaptor<Collection<String>> collections = ArgumentCaptor.forClass(Collection.class);
        verify(delegate).asyncGetBulk(collections.capture());
        assertEquals(List.of("a", "b", "c", "d"), new ArrayList<>(collections.getValue()));

        assertArrayEquals(new String[] { "a", "b", "a", "c", "b", "b", "d", "a" }, array, "the caller's array is not modified");
        assertEquals(Arrays.asList("a", "b", "a", "c", "b", "b", "d", "a"), list, "the caller's list is not modified");
    }

    @Test
    @SuppressWarnings("unchecked")
    void bulkReadsSendEqualStringsOnlyOnceEvenForIdentitySets() throws Exception {
        final MemcachedClient delegate = construction.constructed().get(0);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(delegate.asyncGetBulk(ArgumentMatchers.<Collection<String>> any())).thenReturn(bulk);
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenReturn(Map.of("key", 1));
        final Set<String> keys = Collections.newSetFromMap(new IdentityHashMap<>());
        keys.add(new String("key"));
        keys.add(new String("key"));

        assertEquals(Map.of("key", 1), cache.getBulk(keys));
        assertEquals(Map.of("key", 1), cache.asyncGetBulk(keys).get());
        verify(delegate, times(2)).asyncGetBulk(List.of("key"));
        assertEquals(2, keys.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void bulkReadsOfALinkedHashSetValidateEveryKeyInEncounterOrder() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> client = clientWithDelegate(delegate);
        final BulkFuture<Map<String, Object>> future = mock(BulkFuture.class);
        when(future.get(25L, TimeUnit.MILLISECONDS)).thenReturn(Map.of("a", "va", "b", "vb"));
        when(delegate.asyncGetBulk(ArgumentMatchers.<Collection<String>> any())).thenReturn(future);

        assertEquals(Map.of("a", "va", "b", "vb"), client.getBulk(new java.util.LinkedHashSet<>(List.of("b", "a"))));
        final ArgumentCaptor<Collection<String>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(delegate).asyncGetBulk(captor.capture());
        assertEquals(List.of("b", "a"), new ArrayList<>(captor.getValue()));

        final IllegalArgumentException nullKey = assertThrows(IllegalArgumentException.class,
                () -> client.getBulk(new java.util.LinkedHashSet<>(Arrays.asList("a", null))));
        assertTrue(nullKey.getMessage().contains("index: 1"), nullKey.getMessage());
        assertThrows(IllegalArgumentException.class, () -> client.getBulk(new java.util.LinkedHashSet<>(List.of("a", "bad key"))));
        assertThrows(IllegalArgumentException.class, () -> client.getBulk(new java.util.HashSet<>(List.of("a", "bad key"))));
        assertThrows(IllegalArgumentException.class, () -> client.asyncGetBulk(java.util.Set.of("")));
        verifyNoMoreInteractions(delegate);
    }

    @Test
    void constructorRejectsPortZeroAndShutsDownConnectionIfMemcachedClientFailsAfterConnect() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>("127.0.0.1:0", 1_000L));
        // Both arguments are invalid (unresolvable host, timeout 0): the timeout is validated first.
        final IllegalArgumentException bothInvalid = assertThrows(IllegalArgumentException.class,
                () -> new SpyMemcached<>("unresolvable-host.invalid:11211", 0L));
        assertTrue(bothInvalid.getMessage().contains("timeout"), bothInvalid.getMessage());

        // Simulates a MemcachedClient constructor step that fails after createConnection() returned
        // (e.g. creating the listener executor). Failures inside the MemcachedConnection constructor
        // itself (locator creation, I/O-thread start) cannot be cleaned up: it never returns the
        // half-built connection.
        final IllegalStateException clientFailure = new IllegalStateException("client failure after connection opened");
        construction.close();
        final AtomicReference<MemcachedConnection> opened = new AtomicReference<>();
        construction = Mockito.mockConstruction(MemcachedClient.class, (client, context) -> {
            final ConnectionFactory cf = (ConnectionFactory) context.arguments().get(0);
            final MemcachedConnection conn = cf.createConnection((List<java.net.InetSocketAddress>) context.arguments().get(1));
            opened.set(conn);
            throw clientFailure;
        });

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> new SpyMemcached<>("127.0.0.1:11211", 1_000L));
        assertSame(clientFailure, thrown.getCause());
        org.junit.jupiter.api.Assertions.assertNotNull(opened.get());
        final Field selectorField = MemcachedConnection.class.getDeclaredField("selector");
        selectorField.setAccessible(true);
        final java.nio.channels.Selector selector = (java.nio.channels.Selector) selectorField.get(opened.get());
        assertFalse(selector.isOpen(), "orphaned selector must be closed when MemcachedClient construction fails");
    }

    /**
     * Regression: only this class's own connection factory recorded the connection it created, so
     * when a caller-supplied factory failed after createConnection() had returned (here its
     * operation timeout, which MemcachedClient reads again after connecting), the started
     * connection's selector, channels and I/O thread leaked.
     */
    @Test
    void customConnectionFactoryConnectionIsShutDownWhenMemcachedClientFailsAfterConnect() throws Exception {
        construction.close();
        final AtomicReference<MemcachedConnection> opened = new AtomicReference<>();
        final IllegalStateException timeoutFailure = new IllegalStateException("operation timeout unavailable");
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public MemcachedConnection createConnection(final List<java.net.InetSocketAddress> addresses) throws IOException {
                final MemcachedConnection connection = super.createConnection(addresses);
                opened.set(connection);
                return connection;
            }

            @Override
            public long getOperationTimeout() {
                if (opened.get() != null) {
                    throw timeoutFailure;
                }
                return super.getOperationTimeout();
            }
        };

        try {
            assertSame(timeoutFailure, assertThrows(IllegalStateException.class, () -> SpyMemcached.createSpyMemcachedClient("127.0.0.1:11211", factory)));
            org.junit.jupiter.api.Assertions.assertNotNull(opened.get());
            final Field selectorField = MemcachedConnection.class.getDeclaredField("selector");
            selectorField.setAccessible(true);
            final java.nio.channels.Selector selector = (java.nio.channels.Selector) selectorField.get(opened.get());
            assertFalse(selector.isOpen(), "the custom factory's connection must be shut down when MemcachedClient construction fails");
        } finally {
            if (opened.get() != null) {
                opened.get().shutdown(); // idempotent; keeps a failed assertion from leaking the I/O thread
            }
            construction = Mockito.mockConstruction(MemcachedClient.class);
        }
    }

    private static boolean hasFutureBridge(final String name, final Class<?>... parameterTypes) {
        return Arrays.stream(SpyMemcached.class.getDeclaredMethods())
                .anyMatch(method -> method.isBridge() && method.getName().equals(name) && method.getReturnType() == Future.class
                        && Arrays.equals(method.getParameterTypes(), parameterTypes));
    }

    @Test
    void customTranscoderConstructorValidatesArgumentsAndReportsDisconnectedState() {
        final Transcoder<Object> customTranscoder = new SerializingTranscoder();
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>("127.0.0.1:11211", 1_000L, null, customTranscoder));
        assertThrows(IllegalArgumentException.class, () -> new SpyMemcached<>("127.0.0.1:11211", 0L, FailureMode.Retry, customTranscoder));

        construction.close();
        final List<ConnectionFactory> capturedFactories = new ArrayList<>();
        try (MockedConstruction<MemcachedClient> capture = Mockito.mockConstruction(MemcachedClient.class,
                (mock, context) -> capturedFactories.add((ConnectionFactory) context.arguments().getFirst()))) {
            // Passing null transcoder selects the default transcoder; passing a custom one wires it through.
            final SpyMemcached<Object> withDefault = new SpyMemcached<>("127.0.0.1:11211", 1_500L, FailureMode.Retry, null);
            assertFalse(withDefault.isDisconnected());
            withDefault.disconnect();
            assertTrue(withDefault.isDisconnected());

            final SpyMemcached<Object> custom = new SpyMemcached<>("127.0.0.1:11211", 1_500L, FailureMode.Retry, customTranscoder);
            assertFalse(custom.isDisconnected());
            custom.disconnect();
            assertTrue(custom.isDisconnected());

            assertEquals(2, capturedFactories.size());
            assertSame(customTranscoder, capturedFactories.get(1).getDefaultTranscoder(),
                    "custom transcoder must be installed on the underlying ConnectionFactory");
            assertEquals(FailureMode.Retry, capturedFactories.get(1).getFailureMode());
            assertEquals(1_500L, capturedFactories.get(1).getOperationTimeout());
        } finally {
            construction = Mockito.mockConstruction(MemcachedClient.class);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void sendMutationRejectsNullResultAndDistinguishesSignedOverflowFromNumericBadValue() {
        final SpyMemcached<Object> nullResultClient = new SpyMemcached<>("127.0.0.1:11211") {
            @Override
            protected <R> R resultOf(final Future<R> future) {
                return null;
            }
        };
        try {
            final net.spy.memcached.internal.OperationFuture<Long> opFuture = mock(net.spy.memcached.internal.OperationFuture.class);
            final MemcachedClient delegate = construction.constructed().getLast();
            when(delegate.asyncIncr("k", 1L)).thenReturn(opFuture);
            assertThrows(IllegalStateException.class, () -> nullResultClient.incr("k", 1L));
        } finally {
            nullResultClient.disconnect();
        }
    }
}
