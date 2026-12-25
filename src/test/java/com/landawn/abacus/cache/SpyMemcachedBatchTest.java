/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.AbstractCollection;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LoggingException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import com.landawn.abacus.LogCapture;

import net.spy.memcached.BroadcastOpFactory;
import net.spy.memcached.CachedData;
import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;
import net.spy.memcached.OperationFactory;
import net.spy.memcached.internal.BulkGetFuture;
import net.spy.memcached.internal.CheckedOperationTimeoutException;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.DeleteOperation;
import net.spy.memcached.ops.GetOperation;
import net.spy.memcached.ops.KeyedOperation;
import net.spy.memcached.ops.Mutator;
import net.spy.memcached.ops.Operation;
import net.spy.memcached.ops.OperationCallback;
import net.spy.memcached.ops.OperationErrorType;
import net.spy.memcached.ops.OperationException;
import net.spy.memcached.ops.OperationState;
import net.spy.memcached.ops.OperationStatus;
import net.spy.memcached.ops.StatusCode;
import net.spy.memcached.ops.StoreOperation;
import net.spy.memcached.ops.StoreType;
import net.spy.memcached.protocol.BaseOperationImpl;
import net.spy.memcached.transcoders.SerializingTranscoder;
import net.spy.memcached.transcoders.Transcoder;

/** Exercises the real ASCII operations, callbacks and futures without starting an I/O thread. */
class SpyMemcachedBatchTest {
    private final MemcachedNode a = mock(MemcachedNode.class);
    private final MemcachedNode b = mock(MemcachedNode.class);
    private MemcachedConnection connection;
    private ConnectionFactory connectionFactory;
    private OperationFactory operationFactory;
    private SpyMemcached<Object> client;
    private Future<?> synchronousRequest;

    @BeforeEach
    void createTwoNodeClient() {
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT);
    }

    private void createTwoNodeClient(final long timeout) {
        createTwoNodeClient(timeout, null);
    }

    private void createTwoNodeClient(final long timeout, final Transcoder<Object> transcoder) {
        createTwoNodeClient(timeout, transcoder, DefaultConnectionFactory.DEFAULT_FAILURE_MODE);
    }

    private void createTwoNodeClient(final long timeout, final Transcoder<Object> transcoder, final FailureMode failureMode) {
        try (MockedConstruction<MemcachedConnection> connections = mockConstruction(MemcachedConnection.class, (mock, context) -> {
            connectionFactory = (ConnectionFactory) context.arguments().get(1);
            operationFactory = (OperationFactory) context.arguments().getLast();
        })) {
            client = new SpyMemcached<>("127.0.0.1:11211,127.0.0.1:11212", timeout, failureMode, transcoder) {
                @Override
                protected <R> R resultOf(final Future<R> future) {
                    // Subclasses can also call the untimed Future.get() from this hook.
                    synchronousRequest = future;
                    return super.resultOf(future);
                }
            };
            connection = connections.constructed().getFirst();
        }
        final NodeLocator locator = mock(NodeLocator.class);
        when(connection.getLocator()).thenReturn(locator);
        when(locator.getAll()).thenReturn(List.of(a, b));
        when(locator.getPrimary("a")).thenReturn(a);
        when(locator.getPrimary("b")).thenReturn(b);
        when(a.isActive()).thenReturn(true);
        when(b.isActive()).thenReturn(true);
    }

    @AfterEach
    void closeClient() {
        client.disconnect();
    }

    // get and containsKey

    @Test
    void temporaryReadFailureDoesNotCountAsAMissingKey() {
        doAnswer(call -> {
            // spymemcached recognizes LOCK_ERROR as ERR_TEMP_FAIL and completes without throwing.
            reply(call.getArgument(1), "LOCK_ERROR");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(RuntimeException.class, () -> client.containsKey("a"));
        assertThrows(RuntimeException.class, () -> client.get("a"));
        final Future<?> read = client.asyncGet("a");
        assertThrows(ExecutionException.class, read::get);
        assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.SECONDS));
        assertEquals(Future.State.FAILED, read.state());
    }

    @Test
    void cancellationAfterTemporaryFailurePreservesTheReportedServerError() {
        doAnswer(call -> {
            final Operation operation = call.getArgument(1);
            reply(operation, "LOCK_ERROR");
            operation.cancel();
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<?> read = client.asyncGet("a");
        assertFalse(read.isCancelled());
        assertInstanceOf(OperationException.class, assertThrows(ExecutionException.class, read::get).getCause());
        assertEquals(Future.State.FAILED, read.state());
        assertInstanceOf(OperationException.class, assertThrows(RuntimeException.class, () -> client.containsKey("a")).getCause());
    }

    @Test
    void temporaryFailureAfterDataCannotPublishAPartialRead() {
        doAnswer(call -> {
            // The driver's value callback runs before the final status. A value alone
            // must not make an unsuccessful request look like a confirmed hit.
            reply(call.getArgument(1), "VALUE a 0 1\r\nx\r\nLOCK_ERROR");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(RuntimeException.class, () -> client.containsKey("a"));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void aMissingTerminalStatusCannotConfirmAMiss(final boolean reconnect) {
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            request.getCallback().complete();
            if (reconnect) {
                request.cancel();
            }
            return null;
        }).when(connection).enqueueOperation(any(), any());

        assertThrowsExactly(IllegalStateException.class, () -> client.containsKey("a"));
        assertThrowsExactly(IllegalStateException.class, () -> client.get("a"));
        final Future<?> read = client.asyncGet("a");
        assertFalse(read.isCancelled());
        assertEquals(IllegalStateException.class, assertThrows(ExecutionException.class, read::get).getCause().getClass());
    }

    @Test
    void theFirstTerminalStatusWinsBeforeTheCompletionCallbackRuns() {
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            final GetOperation.Callback callback = (GetOperation.Callback) request.getCallback();
            callback.gotData("a", 0, new byte[] { 1 });
            callback.receivedStatus(new OperationStatus(true, "END", StatusCode.SUCCESS));
            // A competing callback sharing this reply can arrive between receivedStatus and complete.
            callback.receivedStatus(new OperationStatus(false, "LOCK_ERROR", StatusCode.ERR_TEMP_FAIL));
            callback.complete();
            return null;
        }).when(connection).enqueueOperation(any(), any());

        assertTrue(client.containsKey("a"));
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void singleGetRejectsAnUnrequestedOrRepeatedValueWithoutDecodingIt(final boolean duplicate, final boolean reconnect) throws Exception {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            reply(request, duplicate ? "VALUE a 0 1\r\nx\r\nVALUE a 0 1\r\ny\r\nEND" : "VALUE b 0 1\r\nx\r\nEND");
            if (reconnect) {
                request.cancel();
            }
            return null;
        }).when(connection).enqueueOperation(any(), any());

        // CancellationException also extends IllegalStateException. Keep the invalid reply as the diagnosis.
        assertThrowsExactly(IllegalStateException.class, () -> client.containsKey("a"));
        assertThrowsExactly(IllegalStateException.class, () -> client.get("a"));
        final Future<Object> read = client.asyncGet("a");
        assertEquals(IllegalStateException.class, assertThrows(ExecutionException.class, read::get).getCause().getClass());
        verify(transcoder, never()).asyncDecode(any());
        verify(transcoder, never()).decode(any());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void invalidStoredPayloadCountsAsAReadFailureInsteadOfInvalidCallerInput(final boolean atSetup) {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(atSetup ? 1 : CachedData.MAX_SIZE);
        when(transcoder.decode(any())).thenThrow(new IllegalArgumentException("bad payload"));
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        doAnswer(call -> {
            final GetOperation request = call.getArgument(1);
            final String key = request.getKeys().iterator().next();
            reply(request, "VALUE " + key + " 0 2\r\nxx\r\nEND");
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final IllegalStateException failure = assertThrowsExactly(IllegalStateException.class, () -> client.get("a"));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertThrows(IllegalArgumentException.class, () -> client.get("invalid key"));
        final DistributedCache<String, Object> cache = new DistributedCache<>(client, "", 1, 60_000);
        try {
            assertNull(cache.getOrNull("a"));
            assertNull(cache.getOrNull("a")); // the open circuit skips the second backend request
            verify(connection, times(2)).enqueueOperation(any(), any());
        } finally {
            cache.close();
        }
    }

    @Test
    void presenceReadsAcceptEmptyAndOpaquePayloadsAndDistinguishRealMisses() {
        final AtomicReference<String> response = new AtomicReference<>("VALUE a 0 0\r\n\r\nEND");
        doAnswer(call -> {
            reply(call.getArgument(1), response.get());
            return null;
        }).when(connection).enqueueOperation(any(), any());

        assertTrue(client.containsKey("a"));
        response.set("VALUE a 42 3\r\n123\r\nEND");
        assertTrue(client.containsKey("a"));
        response.set("END");
        assertFalse(client.containsKey("a"));
    }

    @Test
    void presenceReadsAcceptPayloadsAboveTheDefaultTranscoderLimit() {
        client.disconnect();
        final int size = CachedData.MAX_SIZE + 1;
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, new KryoTranscoder<>(size));
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            final GetOperation.Callback callback = (GetOperation.Callback) request.getCallback();
            callback.gotData("a", 0, new byte[size]);
            callback.receivedStatus(new OperationStatus(true, "END", StatusCode.SUCCESS));
            callback.complete();
            return null;
        }).when(connection).enqueueOperation(any(), any());

        assertTrue(client.containsKey("a"));
    }

    // Bulk reads, hits and misses

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkReadStopsIfSnapshottingTheKeysDisconnectsTheClient(final boolean async) {
        final var keys = new AbstractCollection<String>() {
            @Override
            public Iterator<String> iterator() {
                client.disconnect();
                return List.of("a").iterator();
            }

            @Override
            public int size() {
                return 1;
            }
        };

        if (async) {
            assertThrows(IllegalStateException.class, () -> client.asyncGetBulk(keys));
        } else {
            assertThrows(IllegalStateException.class, () -> client.getBulk(keys));
        }
        verify(connection, times(0)).addOperations(any());
    }

    @Test
    void genuineMissesAndEmptyRequestsStillReturnEmptyMaps() throws Exception {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            for (final Operation operation : nodes.values()) {
                reply(operation, "END");
            }
            return null;
        }).when(connection).addOperations(any());

        assertTrue(client.getBulk("a", "b").isEmpty());
        assertEquals(Map.of(), synchronousRequest.get());
        assertTrue(client.asyncGetBulk(List.of("a", "b")).get().isEmpty());
        assertTrue(client.getBulk().isEmpty());
        assertTrue(client.asyncGetBulk(List.of()).get().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = { "foreign", "wrong-node", "duplicate", "extra-value", "sibling-retry" })
    void bulkReadRejectsValuesOutsideTheIndividualRequest(final String violation) {
        client.disconnect();
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, new SerializingTranscoder());
        when(connection.getLocator().getPrimary("c")).thenReturn(a);
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation chunk = nodes.get(a);
            switch (violation) {
                case "foreign" -> reply(chunk, "VALUE other 0 1\r\nx\r\nEND");
                case "wrong-node" -> reply(chunk, "VALUE b 0 1\r\nx\r\nEND");
                case "duplicate" -> reply(chunk, "VALUE c 0 1\r\nx\r\nVALUE c 0 1\r\ny\r\nEND");
                case "extra-value" -> {
                    reply(chunk, "END");
                    reply(nodes.get(b), "VALUE b 0 1\r\nx\r\nVALUE b 0 1\r\ny\r\nEND");
                    return null;
                }
                default -> {
                    // A retry for one key cannot satisfy a sibling from the same chunk.
                    final List<Operation> retries = List.copyOf(operationFactory.clone((KeyedOperation) chunk));
                    final String wrongKey = ((KeyedOperation) retries.getLast()).getKeys().iterator().next();
                    reply(retries.getFirst(), "VALUE " + wrongKey + " 0 1\r\nx\r\nEND");
                    reply(retries.getLast(), "END");
                }
            }
            reply(nodes.get(b), "END");
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b", "c");
        assertInstanceOf(IllegalStateException.class, assertThrows(ExecutionException.class, () -> read.get(1, TimeUnit.SECONDS)).getCause());
        assertEquals(Future.State.FAILED, read.state());
        assertThrows(IllegalStateException.class, () -> client.getBulk(List.of("a", "b", "c")));
    }

    @Test
    void bulkReadAllowsReorderedValuesAndMissesWithinOneChunk() throws Exception {
        client.disconnect();
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, new SerializingTranscoder());
        when(connection.getLocator().getPrimary(any())).thenReturn(a);
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation chunk = nodes.get(a);
            reply(chunk, "VALUE a 0 1\r\n1\r\nVALUE d 0 1\r\n4\r\nVALUE b 0 1\r\n2\r\nEND");
            assertEquals(Set.of("a", "b", "c", "d"), Set.copyOf(((KeyedOperation) chunk).getKeys()));
            return null;
        }).when(connection).addOperations(any());

        assertEquals(Map.of("a", "1", "d", "4", "b", "2"), client.asyncGetBulk("a", "b", "c", "d").get());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkReadTracksMissesAndLateHitsAcrossMultipleBitSetWords(final boolean duplicate) throws Exception {
        client.disconnect();
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, new SerializingTranscoder());
        when(connection.getLocator().getPrimary(any())).thenReturn(a);
        final List<String> keys = java.util.stream.IntStream.range(0, 130).mapToObj(i -> "item" + i).toList();
        final Map<String, Object> expected = new java.util.HashMap<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation chunk = nodes.get(a);
            // The ASCII driver uses a set. Read its order instead of depending on a particular hash layout.
            final List<String> wire = List.copyOf(((KeyedOperation) chunk).getKeys());
            final StringBuilder body = new StringBuilder();
            for (final int offset : new int[] { 0, 63, 129, 64, 128, 1, duplicate ? 64 : 65 }) {
                final String key = wire.get(offset);
                body.append("VALUE ").append(key).append(" 0 1\r\nx\r\n");
                expected.put(key, "x");
            }
            reply(chunk, body.append("END").toString());
            return null;
        }).when(connection).addOperations(any());

        if (duplicate) {
            assertThrowsExactly(IllegalStateException.class, () -> client.getBulk(keys));
        } else {
            final Map<String, Object> found = client.asyncGetBulk(keys).get(1, TimeUnit.SECONDS);
            assertEquals(7, found.size());
            assertEquals(expected, found);
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void synchronousBulkReadsDistinguishInvalidPayloadsFromInvalidKeys(final boolean collection, final boolean atSetup) {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        final IllegalArgumentException rejected = new IllegalArgumentException("bad payload");
        when(transcoder.getMaxSize()).thenReturn(atSetup ? 1 : CachedData.MAX_SIZE);
        when(transcoder.decode(any())).thenThrow(rejected);
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        final AtomicReference<Operation> peer = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            peer.set(nodes.get(b));
            reply(nodes.get(a), "VALUE a 0 2\r\nxx\r\nEND");
            if (!atSetup) {
                // Decoding starts after the last reply. A setup failure can leave a peer queued.
                reply(nodes.get(b), "END");
            }
            return null;
        }).when(connection).addOperations(any());

        final IllegalStateException failure = assertThrowsExactly(IllegalStateException.class, () -> {
            if (collection) {
                client.getBulk(List.of("a", "b"));
            } else {
                client.getBulk("a", "b");
            }
        });
        if (atSetup) {
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            assertTrue(peer.get().isCancelled());
            verify(transcoder, never()).decode(any());
        } else {
            assertSame(rejected, failure.getCause());
        }
        assertThrows(IllegalArgumentException.class, () -> client.getBulk("invalid key"));
        assertThrows(IllegalArgumentException.class, () -> client.getBulk(List.of("invalid key")));
    }

    // Bulk read failures across nodes

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkNodeFailureSurvivesADifferentNodesCancellation(final boolean queueTimeout) {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            if (queueTimeout) {
                expireInQueue(nodes.get(a));
            } else {
                reply(nodes.get(a), "LOCK_ERROR");
            }
            nodes.get(b).cancel();
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b");
        assertFalse(read.isCancelled());
        assertEquals(Future.State.FAILED, read.state());
        final Throwable cause = assertThrows(ExecutionException.class, read::get).getCause();
        assertTrue(queueTimeout ? cause instanceof TimeoutException : cause instanceof OperationException, cause::toString);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void temporaryReadFailureOnEitherNodeFailsTheWholeBatch(final boolean failureFirst) {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> operations = call.getArgument(0);
            reply(operations.get(a), failureFirst ? "LOCK_ERROR" : "END");
            reply(operations.get(b), failureFirst ? "END" : "LOCK_ERROR");
            return null;
        }).when(connection).addOperations(any());
        assertThrows(RuntimeException.class, () -> client.getBulk("a", "b"));
        final Future<?> read = client.asyncGetBulk(List.of("a", "b"));
        assertThrows(ExecutionException.class, read::get);
        assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.SECONDS));
        assertEquals(Future.State.FAILED, read.state());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void pollingABulkReadRecognizesAPermanentFailureBeforeItsPeerReplies(final boolean queueTimeout) {
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            pending.set(nodes.get(b));
            if (queueTimeout) {
                expireInQueue(nodes.get(a));
            } else {
                reply(nodes.get(a), "LOCK_ERROR");
            }
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b");
        final ExecutionException failure = assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        assertTrue(queueTimeout ? failure.getCause() instanceof TimeoutException : failure.getCause() instanceof OperationException);
        assertTrue(pending.get().isCancelled());
        assertFalse(read.isCancelled());
        assertSame(failure, assertThrows(ExecutionException.class, read::get));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void expiredNodeFailsTheWholeBulkReadEvenWhenAnotherNodeRepliesLast(final boolean timeoutFirst) throws Exception {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            assertEquals(2, nodes.size());
            if (timeoutFirst) {
                expireInQueue(nodes.get(a));
            }
            reply(nodes.get(b), "END");
            if (!timeoutFirst) {
                expireInQueue(nodes.get(a));
            }
            return null;
        }).when(connection).addOperations(any());

        assertInstanceOf(TimeoutException.class, assertThrows(RuntimeException.class, () -> client.getBulk("a", "b")).getCause());
        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, synchronousRequest::get).getCause());
        assertInstanceOf(TimeoutException.class, assertThrows(RuntimeException.class, () -> client.getBulk(List.of("a", "b"))).getCause());

        for (final Future<?> read : List.of(client.asyncGetBulk("a", "b"), client.asyncGetBulk(List.of("a", "b")))) {
            assertTrue(read.isDone());
            assertFalse(read.isCancelled());
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, read::get).getCause());
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.SECONDS)).getCause());
            assertEquals(Future.State.FAILED, read.state());
            assertFalse(read.cancel(true));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkReadUsesTheFailureStatusEvenWhenTheOperationHasNoErrorFlag(final boolean timeout) {
        final StatusCode code = timeout ? StatusCode.TIMEDOUT : StatusCode.ERR_INTERNAL;
        final String message = timeout ? "deadline expired" : "SERVER_ERROR busy";
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final OperationCallback callback = nodes.get(a).getCallback();
            callback.receivedStatus(new OperationStatus(false, message, code));
            callback.complete();
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b");
        final ExecutionException failure = assertThrows(ExecutionException.class, read::get);
        assertEquals(timeout ? TimeoutException.class : OperationException.class, failure.getCause().getClass());
        assertTrue(failure.getCause().getMessage().contains(message));
        assertFalse(read.isCancelled());
    }

    @ParameterizedTest
    @CsvSource({ "sync,false", "default,true", "timed,false", "waiting,true", "waiting,false" })
    void failedBulkReadDoesNotWaitForAnUnresponsivePeer(final String mode, final boolean timeout) throws Exception {
        client.disconnect();
        createTwoNodeClient(30_000);
        final AtomicReference<Operation> first = new AtomicReference<>();
        final AtomicReference<Operation> peer = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            first.set(nodes.get(a));
            peer.set(nodes.get(b));
            if (!mode.equals("waiting")) {
                failRead(first.get(), timeout);
            }
            return null;
        }).when(connection).addOperations(any());

        final FutureTask<Throwable> result = new FutureTask<>(() -> {
            if (mode.equals("sync")) {
                return assertThrows(RuntimeException.class, () -> client.getBulk("a", "b")).getCause();
            }
            final Future<?> read = client.asyncGetBulk("a", "b");
            return assertThrows(ExecutionException.class, () -> {
                if (mode.equals("default")) {
                    read.get();
                } else {
                    read.get(30, TimeUnit.SECONDS);
                }
            }).getCause();
        });
        final Thread reader = Thread.ofPlatform().start(result);
        try {
            if (mode.equals("waiting")) {
                awaitCondition("bulk caller waiting for replies", () -> first.get() != null && reader.getState() == Thread.State.TIMED_WAITING);
                failRead(first.get(), timeout);
            }
            final Throwable failure = result.get(5, TimeUnit.SECONDS);
            assertTrue(timeout ? failure instanceof TimeoutException : failure instanceof OperationException, () -> String.valueOf(failure));
            assertTrue(peer.get().isCancelled());
        } finally {
            result.cancel(true);
            reader.join();
        }
    }

    private static void failRead(final Operation operation, final boolean timeout) throws Exception {
        if (timeout) {
            expireInQueue(operation);
        } else {
            reply(operation, "LOCK_ERROR");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkReadDistinguishesAServerErrorFromAnUnansweredRequest(final boolean errorReply) {
        final AtomicReference<OperationException> rejection = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation first = nodes.get(a);
            if (errorReply) {
                rejection.set(assertThrows(OperationException.class, () -> reply(first, "SERVER_ERROR failed read")));
            }
            first.cancel();
            reply(nodes.get(b), "END");
            return null;
        }).when(connection).addOperations(any());

        assertThrows(RuntimeException.class, () -> client.getBulk("a", "b"));
        final ExecutionException failure = assertThrows(ExecutionException.class, synchronousRequest::get);
        if (errorReply) {
            assertSame(rejection.get(), failure.getCause());
        } else {
            assertInstanceOf(CancellationException.class, failure.getCause());
        }
        assertTrue(synchronousRequest.isDone());
    }

    @Test
    void reconnectAfterABulkReadErrorDoesNotHideQueuedWork() {
        final AtomicReference<Operation> queued = new AtomicReference<>();
        final AtomicReference<OperationException> rejection = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            queued.set(nodes.get(b));
            final Operation rejected = nodes.get(a);
            rejection.set(assertThrows(OperationException.class, () -> reply(rejected, "SERVER_ERROR out of memory")));
            rejected.cancel(); // The reconnect runs complete() again for the failed node.
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b");
        assertFalse(read.isDone(), "the failed server must not complete its peer's chunk");
        final ExecutionException failure = assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        assertSame(rejection.get(), failure.getCause());
        assertTrue(queued.get().isCancelled());
        assertSame(failure, assertThrows(ExecutionException.class, read::get));
        assertEquals(Future.State.FAILED, read.state());
    }

    // Read decoding and cancellation

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void undeclaredCheckedDecoderExceptionFailsOnlyItsRead(final boolean bulk) {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        final java.io.IOException failure = new java.io.IOException("cannot schedule decoder");
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.asyncDecode(any())).thenAnswer(_ -> {
            throw failure;
        });
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        doAnswer(call -> {
            reply(call.getArgument(1), "VALUE a 0 1\r\nx\r\nEND");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            reply(nodes.get(a), "VALUE a 0 1\r\nx\r\nEND");
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = bulk ? client.asyncGetBulk("a") : client.asyncGet("a");
        assertSame(failure, assertThrows(ExecutionException.class, read::get).getCause());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void linkageErrorInADecoderFailsOnlyItsReadInsteadOfEndingTheIoThread(final boolean bulk) {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        final NoClassDefFoundError failure = new NoClassDefFoundError("missing/Codec");
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.asyncDecode(any())).thenThrow(failure);
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        doAnswer(call -> {
            reply(call.getArgument(1), "VALUE a 0 1\r\nx\r\nEND");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            reply(nodes.get(a), "VALUE a 0 1\r\nx\r\nEND");
            return null;
        }).when(connection).addOperations(any());

        // The driver's I/O loop catches no Error, so one escaping the inline reply would end its thread.
        final Future<?> read = bulk ? client.asyncGetBulk("a") : client.asyncGet("a");
        assertSame(failure, assertThrows(ExecutionException.class, read::get).getCause());
        final RuntimeException reported = assertThrows(RuntimeException.class, () -> {
            if (bulk) {
                client.getBulk("a");
            } else {
                client.get("a");
            }
        });
        assertSame(failure, reported.getCause());
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void decoderSetupFailureStaysOnTheAffectedFuture(final boolean bulk, final boolean tooLarge) throws Exception {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        final IllegalStateException rejected = new IllegalStateException("cannot prepare this decoder");
        when(transcoder.getMaxSize()).thenReturn(tooLarge ? 1 : CachedData.MAX_SIZE);
        if (!tooLarge) {
            when(transcoder.asyncDecode(any())).thenThrow(rejected).thenReturn(false);
        }
        when(transcoder.decode(any())).thenReturn("next");
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        final AtomicReference<String> response = new AtomicReference<>("VALUE a 0 2\r\nxx\r\nEND");
        doAnswer(call -> {
            reply(call.getArgument(1), response.get());
            return null;
        }).when(connection).enqueueOperation(any(), any());
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            reply(nodes.get(a), response.get());
            return null;
        }).when(connection).addOperations(any());

        // The replies are delivered inline so any exception escaping the I/O callback fails here.
        final Future<?> read = bulk ? client.asyncGetBulk("a") : client.asyncGet("a");
        final ExecutionException failure = assertThrows(ExecutionException.class, () -> read.get(1, TimeUnit.SECONDS));
        if (tooLarge) {
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        } else {
            assertSame(rejected, failure.getCause());
        }
        assertSame(failure.getCause(), assertThrows(ExecutionException.class, read::get).getCause());
        assertEquals(Future.State.FAILED, read.state());
        verify(transcoder, never()).decode(any());
        response.set("VALUE a 0 1\r\ny\r\nEND");
        assertEquals("next", client.get("a"));
    }

    @Test
    void reconnectCannotHideTheOriginalDecoderFailure() {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        final IllegalStateException rejected = new IllegalStateException("decoder unavailable");
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.asyncDecode(any())).thenThrow(rejected);
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            reply(request, "VALUE a 0 1\r\nx\r\nEND");
            request.cancel();
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<?> read = client.asyncGet("a");
        assertFalse(read.isCancelled());
        assertSame(rejected, assertThrows(ExecutionException.class, read::get).getCause());
        assertSame(rejected, assertThrows(ExecutionException.class, () -> read.get(1, TimeUnit.SECONDS)).getCause());
        assertEquals(Future.State.FAILED, read.state());
        assertSame(rejected, assertThrows(IllegalStateException.class, () -> client.get("a")));
    }

    @ParameterizedTest
    @ValueSource(strings = { "get", "put", "add", "replace", "largeReplace", "remove" })
    void reconnectCannotTurnASingleKeyFailureIntoCancellation(final String command) throws Exception {
        final AtomicReference<Operation> request = new AtomicReference<>();
        doAnswer(call -> {
            request.set(call.getArgument(1));
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<?> result = switch (command) {
            case "get" -> client.asyncGet("a");
            case "put" -> client.asyncPut("a", "value", 1_000);
            case "add" -> client.asyncAdd("a", "value", 1_000);
            case "replace" -> client.asyncReplace("a", "value", 1_000);
            case "largeReplace" -> client.asyncReplace("a", new byte[1_000_000], TimeUnit.DAYS.toMillis(31));
            case "remove" -> client.asyncRemove("a");
            default -> throw new AssertionError(command);
        };
        final OperationException rejection = assertThrows(OperationException.class, () -> reply(request.get(), "SERVER_ERROR rejected"));
        // The failed operation remains in the node's read queue until setupResend cancels it.
        request.get().cancel();
        assertTrue(result.isDone());
        assertFalse(result.isCancelled());
        assertEquals(Future.State.FAILED, result.state());
        assertSame(rejection, assertThrows(ExecutionException.class, result::get).getCause());
        assertSame(rejection, assertThrows(ExecutionException.class, () -> result.get(0, TimeUnit.SECONDS)).getCause());
        assertFalse(result.cancel(true));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void disconnectAfterSingleKeyWaitExpiryKeepsTheTimeout(final boolean largeReplace) throws Exception {
        final AtomicReference<Operation> request = new AtomicReference<>();
        doAnswer(call -> {
            request.set(call.getArgument(1));
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<?> result = largeReplace ? client.asyncReplace("a", new byte[1_000_000], TimeUnit.DAYS.toMillis(31)) : client.asyncGet("a");
        request.get().initialize();
        request.get().writing();
        request.get().writeComplete();
        assertThrows(TimeoutException.class, () -> result.get(0, TimeUnit.SECONDS));
        request.get().cancel();
        assertFalse(result.isCancelled());
        assertEquals(Future.State.FAILED, result.state());
        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, result::get).getCause());
    }

    @Test
    void driverDiscardWithoutAnEarlierResponseStillCancelsASingleKeyRequest() {
        doAnswer(call -> {
            final Operation operation = call.getArgument(1);
            operation.cancel();
            return null;
        }).when(connection).enqueueOperation(any(), any());
        for (final Future<?> result : List.of(client.asyncGet("a"), client.asyncAdd("a", "v", 1_000), client.asyncRemove("a"))) {
            assertTrue(result.isCancelled());
            assertEquals(Future.State.CANCELLED, result.state());
            assertThrows(CancellationException.class, result::get);
            assertFalse(result.cancel(true));
        }
    }

    // Races at the single-key wait deadline

    /**
     * A timed wait can expire while the I/O thread is still publishing the reply under the operation's
     * monitor. The driver then flags the completed operation as timed out, which must not change the
     * outcome another caller already received.
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void waitExpiringAsTheReplyArrivesKeepsTheOutcomeAlreadyReported(final boolean read) throws Exception {
        final AtomicReference<Operation> sent = new AtomicReference<>();
        doAnswer(call -> {
            sent.set(call.getArgument(1));
            return null;
        }).when(connection).enqueueOperation(any(), any());
        final Future<?> request = read ? client.asyncGet("a") : client.asyncPut("a", "v", 0L);
        final Object expected = read ? null : Boolean.TRUE;
        final Operation operation = sent.get();
        final FutureTask<Object> expiring = new FutureTask<>(() -> request.get(1L, TimeUnit.MILLISECONDS));
        final Thread waiter = new Thread(expiring);

        synchronized (operation) {
            waiter.start();
            com.landawn.abacus.TestSupport.awaitCondition("the expired wait to reach the operation's monitor", () -> waiter.getState() == Thread.State.BLOCKED);
            reply(operation, read ? "END" : "STORED");
            assertEquals(expected, request.get(5, TimeUnit.SECONDS));
        }

        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, () -> expiring.get(5, TimeUnit.SECONDS)).getCause());
        assertTrue(operation.isTimedOut(), "the driver flagged the completed operation");
        assertEquals(expected, request.get());
        assertEquals(expected, request.get(0L, TimeUnit.MILLISECONDS));
        assertEquals(Future.State.SUCCESS, request.state());
        assertFalse(request.cancel(true));
    }

    @ParameterizedTest
    @CsvSource({ "true,true,false", "true,false,false", "false,true,false", "false,false,false", "true,false,true", "false,false,true" })
    void timeoutReportedDuringDecodingWinsWithOrWithoutPolling(final boolean timed, final boolean poll, final boolean failDecode) throws Exception {
        client.disconnect();
        final CountDownLatch waitExpired = new CountDownLatch(1);
        final CountDownLatch decoding = new CountDownLatch(1);
        final CountDownLatch finishDecode = new CountDownLatch(1);
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.decode(any())).thenAnswer(call -> {
            decoding.countDown();
            assertTrue(finishDecode.await(10, TimeUnit.SECONDS));
            if (failDecode) {
                throw new IllegalStateException("decoder failed after the timeout was reported");
            }
            return "decoded";
        });
        createTwoNodeClient(100, transcoder);
        final AtomicReference<Operation> sent = new AtomicReference<>();
        doAnswer(call -> {
            final Operation op = call.getArgument(1);
            op.setHandlingNode(a);
            sent.set(op);
            return null;
        }).when(connection).enqueueOperation(any(), any());
        // OperationFuture updates the node's timeout count just before flagging the operation.
        doAnswer(call -> {
            waitExpired.countDown();
            assertTrue(decoding.await(10, TimeUnit.SECONDS));
            return null;
        }).when(a).setContinuousTimeout(true);
        final Future<Object> read = client.asyncGet("a");
        final FutureTask<Object> expiring = new FutureTask<>(() -> timed ? read.get(0, TimeUnit.NANOSECONDS) : read.get());
        final FutureTask<Object> decodingRead = new FutureTask<>(read::get);
        try {
            Thread.startVirtualThread(expiring);
            assertTrue(waitExpired.await(5, TimeUnit.SECONDS));
            reply(sent.get(), "VALUE a 0 1\r\nx\r\nEND");
            Thread.startVirtualThread(decodingRead);
            assertTrue(decoding.await(5, TimeUnit.SECONDS));
            final Throwable failure = assertThrows(ExecutionException.class, () -> expiring.get(5, TimeUnit.SECONDS)).getCause();
            assertInstanceOf(TimeoutException.class, timed ? failure : failure.getCause());
            if (poll) {
                assertEquals(Future.State.FAILED, read.state());
            }
        } finally {
            finishDecode.countDown();
        }
        final Throwable failure = assertThrows(ExecutionException.class, () -> decodingRead.get(5, TimeUnit.SECONDS)).getCause();
        assertInstanceOf(TimeoutException.class, assertInstanceOf(ExecutionException.class, failure).getCause());
        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, read::get).getCause());
        assertEquals(Future.State.FAILED, read.state());
        assertFalse(read.cancel(false));
    }

    /**
     * The driver flags an expired wait only after giving up on it, so the selector thread can still
     * end the request in between. A cancellation or failure that lands there stays the outcome, while
     * an ordinary reply gives way to the timeout the driver flags over it.
     */
    @ParameterizedTest
    @CsvSource({ "true,cancel", "false,cancel", "true,cancelRetry", "false,cancelRetry", "true,SERVER_ERROR rejected", "false,SERVER_ERROR rejected",
            "true,LOCK_ERROR", "false,LOCK_ERROR", "true,undecodable", "false,undecodable", "true,hit", "false,hit", "true,END", "false,END", "true,NOT_STORED",
            "false,NOT_STORED" })
    void outcomeArrivingAsTheWaitExpiresIsReportedConsistently(final boolean timed, final String event) throws Exception {
        client.disconnect();
        final IllegalStateException undecodable = new IllegalStateException("cannot prepare the decoder");
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.encode(any())).thenReturn(new CachedData(0, new byte[] { 1 }, CachedData.MAX_SIZE));
        when(transcoder.decode(any())).thenReturn("decoded");
        if (event.equals("undecodable")) {
            when(transcoder.asyncDecode(any())).thenThrow(undecodable);
        }
        createTwoNodeClient(50, transcoder);
        final AtomicReference<Operation> sent = new AtomicReference<>();
        doAnswer(call -> {
            final Operation op = call.getArgument(1);
            op.setHandlingNode(a);
            sent.set(op);
            return null;
        }).when(connection).enqueueOperation(any(), any());
        // OperationFuture updates the node's timeout count just before flagging the operation.
        doAnswer(call -> {
            switch (event) {
                case "cancel" -> sent.get().cancel();
                // Only the retry's own flag is set; the original learns of it through the shared callback.
                case "cancelRetry" -> operationFactory.clone((KeyedOperation) sent.get()).iterator().next().cancel();
                case "SERVER_ERROR rejected" -> assertThrows(OperationException.class, () -> reply(sent.get(), event));
                case "undecodable", "hit" -> reply(sent.get(), "VALUE a 0 1\r\nx\r\nEND");
                default -> reply(sent.get(), event);
            }
            return null;
        }).when(a).setContinuousTimeout(true);

        final Future<?> future = event.equals("NOT_STORED") ? client.asyncAdd("a", "v", 0) : client.asyncGet("a");
        if (timed) {
            assertThrows(TimeoutException.class, () -> future.get(0, TimeUnit.NANOSECONDS));
        } else {
            assertInstanceOf(TimeoutException.class, assertThrows(RuntimeException.class, future::get).getCause());
        }

        final boolean cancelled = event.startsWith("cancel");
        for (int i = 0; i < 2; i++) {
            assertEquals(cancelled, future.isCancelled());
            assertEquals(cancelled ? Future.State.CANCELLED : Future.State.FAILED, future.state());
            for (final Executable read : List.<Executable> of(future::get, () -> future.get(0, TimeUnit.NANOSECONDS))) {
                if (cancelled) {
                    assertThrows(CancellationException.class, read);
                    continue;
                }
                final Throwable cause = assertThrows(ExecutionException.class, read).getCause();
                switch (event) {
                    case "SERVER_ERROR rejected", "LOCK_ERROR" -> assertInstanceOf(OperationException.class, cause);
                    case "undecodable" -> assertSame(undecodable, cause);
                    default -> assertInstanceOf(TimeoutException.class, cause);
                }
            }
        }
        assertFalse(future.cancel(false));
    }

    // Store and delete replies

    @ParameterizedTest
    @CsvSource({ "EXISTS,EXISTS", "unexpected response,unexpected response", "NOT_FOUND,NOT_STORED", "DELETED,STORED" })
    void unexpectedWriteRepliesAreNotReportedAsContentionOrAbsence(final String storeReply, final String deleteReply) {
        doAnswer(call -> {
            final Operation operation = call.getArgument(1);
            // Even a recognized reply can belong to the wrong command.
            reply(operation, operation instanceof DeleteOperation ? deleteReply : storeReply);
            return null;
        }).when(connection).enqueueOperation(any(), any());

        assertThrows(IllegalStateException.class, () -> client.put("a", "v", 0));
        assertThrows(IllegalStateException.class, () -> client.add("a", "v", 0));
        assertThrows(IllegalStateException.class, () -> client.replace("a", "v", 0));
        assertThrows(IllegalStateException.class, () -> client.remove("a"));

        for (final Future<Boolean> write : List.of(client.asyncPut("a", "v", 0), client.asyncAdd("a", "v", 0), client.asyncReplace("a", "v", 0),
                client.asyncRemove("a"))) {
            assertInstanceOf(IllegalStateException.class, assertThrows(ExecutionException.class, write::get).getCause());
            assertInstanceOf(IllegalStateException.class, assertThrows(ExecutionException.class, () -> write.get(0, TimeUnit.SECONDS)).getCause());
            assertEquals(Future.State.FAILED, write.state());
        }
    }

    @Test
    void confirmedNegativeWriteRepliesStillReturnFalse() throws Exception {
        doAnswer(call -> {
            final Operation operation = call.getArgument(1);
            reply(operation, operation instanceof DeleteOperation ? "NOT_FOUND" : "NOT_STORED");
            return null;
        }).when(connection).enqueueOperation(any(), any());

        assertFalse(client.add("a", "v", 0));
        assertFalse(client.replace("a", "v", 0));
        assertFalse(client.remove("a"));
        assertFalse(client.asyncAdd("a", "v", 0).get());
        assertFalse(client.asyncReplace("a", "v", 0).get());
        assertFalse(client.asyncRemove("a").get(0, TimeUnit.SECONDS));
    }

    @Test
    void replaceFitsTheRequestBufferWithStockTranscoderFlags() {
        // In the absence of Kryo, the four digits of the byte-array flags consume three more bytes.
        final SerializingTranscoder transcoder = new SerializingTranscoder();
        transcoder.setCompressionThreshold(Integer.MAX_VALUE);
        final var encoded = transcoder.encode(new byte[1_000]);
        final StoreOperation operation = operationFactory.store(StoreType.replace, "a", encoded.getFlags(), 2_000_000_000, encoded.getData(),
                mock(StoreOperation.Callback.class));
        operation.initialize();
        final String prefix = "replace a " + encoded.getFlags() + " 2000000000 1000\r\n";
        final ByteBuffer request = operation.getBuffer();
        assertEquals(ByteBuffer.wrap(prefix.getBytes(StandardCharsets.US_ASCII)), request.slice(0, prefix.length()));
        assertEquals(prefix.length() + 1000 + 2, request.remaining());
    }

    @ParameterizedTest
    @CsvSource({ "999900,31", "1000000,30", "1000000,31" })
    void replaceEncodesTheWholeRequestAcrossLengthAndExpirationBoundaries(final int size, final int days) throws Exception {
        final String key = "caf\u00e9";
        final byte[] value = new byte[size];
        value[size - 1] = 42;
        doAnswer(call -> {
            final StoreOperation operation = call.getArgument(1);
            operation.initialize();
            final ByteBuffer request = operation.getBuffer();
            final byte[] data = operation.getData();
            final String header = "replace " + key + " " + operation.getFlags() + " " + operation.getExpiration() + " " + data.length + "\r\n";
            final byte[] prefix = header.getBytes(StandardCharsets.UTF_8);
            assertEquals(ByteBuffer.wrap(prefix), request.slice(0, prefix.length));
            assertEquals(ByteBuffer.wrap(data), request.slice(prefix.length, data.length));
            assertEquals(0x0d0a, request.position(prefix.length + data.length).getShort());
            assertFalse(request.hasRemaining());
            // The driver resets a partially written request before a resend.
            assertEquals(0, request.reset().position());
            operation.writing();
            operation.writeComplete();
            assertNull(operation.getBuffer());
            operation.readFromBuffer(ByteBuffer.wrap("STORED\r\n".getBytes(StandardCharsets.US_ASCII)));
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final long ttl = TimeUnit.DAYS.toMillis(days);
        assertTrue(client.replace(key, value, ttl));
        assertTrue(client.asyncReplace(key, value, ttl).get());
    }

    // Counter mutations and seeds

    @ParameterizedTest
    @CsvSource({ "incr,timeout", "decr,timeout", "incr,SERVER_ERROR", "decr,CLIENT_ERROR" })
    void counterKeepsTheFirstFailureAcrossReconnect(final String command, final String failure) {
        final boolean timeout = failure.equals("timeout");
        doAnswer(call -> {
            final Operation operation = call.getArgument(1);
            if (timeout) {
                expireInQueue(operation);
            } else {
                assertThrows(OperationException.class, () -> reply(operation, failure + " rejected"));
            }
            operation.cancel();
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final RuntimeException thrown = assertThrows(RuntimeException.class, () -> {
            if (command.equals("incr")) {
                client.incr("a", 1, 5);
            } else {
                client.decr("a", 1, 5);
            }
        });
        assertEquals(timeout ? StatusCode.TIMEDOUT : StatusCode.ERR_INTERNAL, ((OperationFuture<?>) synchronousRequest).getStatus().getStatusCode());
        assertTrue(timeout ? thrown.getCause() instanceof TimeoutException : thrown.getCause() instanceof OperationException, thrown::toString);
        verify(connection).enqueueOperation(any(), any());
    }

    @Test
    void counterSignalsCompletionOnlyOnceAndRejectsAnEmptyReply() throws Exception {
        final OperationCallback callback = mock(OperationCallback.class);
        final Operation operation = operationFactory.mutate(Mutator.incr, "a", 1, 0, -1, callback);
        reply(operation, "");
        operation.cancel();
        verify(callback).receivedStatus(org.mockito.ArgumentMatchers.argThat(status -> status.getStatusCode() == StatusCode.ERR_CLIENT));
        verify(callback).receivedStatus(any());
        verify(callback).complete();
    }

    @Test
    void mutatorDistinguishesTrueUnsignedOverflowFromNumericErrorResponses() throws Exception {
        doAnswer(call -> {
            reply(call.getArgument(1), "9223372036854775808"); // Long.MAX_VALUE + 1 -> signed long overflow
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(ArithmeticException.class, () -> client.incr("a", 1L));

        // Exceeds unsigned 64-bit max (2^64) -> invalid reply, not a valid 64-bit unsigned counter overflow.
        doAnswer(call -> {
            reply(call.getArgument(1), "18446744073709551616");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(IllegalStateException.class, () -> client.incr("a", 1L));

        // Signed prefix "+42" is rejected by ASCII-digit check rather than accepted by Long.parseLong.
        doAnswer(call -> {
            reply(call.getArgument(1), "+42");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(IllegalStateException.class, () -> client.incr("a", 1L));
    }

    @ParameterizedTest
    @ValueSource(strings = { "", "-1", "-2", "-0", "+15", "+9223372036854775808", "1\uFF12", "invalid", "18446744073709551616" })
    void malformedCounterResultCannotStartASeedingAttempt(final String response) {
        doAnswer(call -> {
            reply(call.getArgument(1), response);
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(IllegalStateException.class, () -> client.incr("a", 1, 5));
        assertThrows(IllegalStateException.class, () -> client.decr("a", 1));
        verify(connection, times(2)).enqueueOperation(any(), any());
    }

    @Test
    void unexpectedSeedingReplyCannotTriggerASecondMutation() {
        final AtomicBoolean first = new AtomicBoolean(true);
        doAnswer(call -> {
            reply(call.getArgument(1), first.getAndSet(false) ? "NOT_FOUND" : "unexpected response");
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertThrows(IllegalStateException.class, () -> client.incr("a", 1, 5));
        verify(connection, times(2)).enqueueOperation(any(), any());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void seedingRetriesOnlyAfterAConfirmedLostAdd(final boolean lostAdd) {
        final ArrayDeque<String> replies = new ArrayDeque<>(lostAdd ? List.of("NOT_FOUND", "NOT_STORED", "24") : List.of("NOT_FOUND", "STORED"));
        doAnswer(call -> {
            reply(call.getArgument(1), replies.remove());
            return null;
        }).when(connection).enqueueOperation(any(), any());
        assertEquals(lostAdd ? 24L : 5L, client.incr("a", 1, 5));
        assertTrue(replies.isEmpty());
    }

    // Flush replies and concurrent dispatch

    @Test
    void aFlushNeedsAnExplicitSuccessFromEveryNode() throws Exception {
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            factory.newOp(a, latch).getCallback().complete();
            reply(factory.newOp(b, latch), "OK");
            return latch;
        });
        assertFalse(client.asyncFlushAll().get());
        assertFalse(client.flushAll(1_000));
        assertThrows(IllegalStateException.class, client::flushAll);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void unsuccessfulFlushCannotBeMaskedByAnotherServersSuccess(final boolean timeout) throws Exception {
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            final Operation first = factory.newOp(a, latch);
            if (timeout) {
                first.timeOut();
            } else {
                reply(first, "NOT_STORED");
            }
            reply(factory.newOp(b, latch), "OK");
            return latch;
        });

        assertThrows(IllegalStateException.class, client::flushAll);
        assertFalse(client.flushAll(1_000));
        assertFalse(client.asyncFlushAll().get());
        assertFalse(client.asyncFlushAll(1_000).get(1, TimeUnit.SECONDS));
    }

    @Test
    void nestedDispatchRestoresTheOuterFlushBetweenNodeRegistrations() throws Exception {
        final AtomicBoolean outer = new AtomicBoolean(true);
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            final Operation first = factory.newOp(a, latch);
            if (outer.getAndSet(false)) {
                expireInQueue(first);
                assertTrue(client.asyncFlushAll(1_000).get());
            } else {
                reply(first, "OK");
            }
            reply(factory.newOp(b, latch), "OK");
            return latch;
        });

        assertFalse(client.asyncFlushAll().get());
    }

    @Test
    void overlappingFlushesHaveIndependentResults() throws Exception {
        final AtomicReference<Operation> firstNode = new AtomicReference<>();
        final AtomicReference<Operation> secondNode = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            firstNode.set(factory.newOp(a, latch));
            secondNode.set(factory.newOp(b, latch));
            return latch;
        });

        final Future<Boolean> earlier = client.asyncFlushAll();
        firstNode.get().timeOut();
        final Operation previous = secondNode.get();
        final Future<Boolean> later = client.asyncFlushAll(1_000);
        reply(firstNode.get(), "OK");
        reply(previous, "OK");
        reply(secondNode.get(), "OK");
        assertTrue(later.get());
        assertFalse(earlier.get());
    }

    // Shutdown barrier

    @Test
    void rejectedShutdownBarrierDoesNotAbandonAnotherServersRequests() throws Exception {
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            final Operation rejected = factory.newOp(a, latch);
            final Operation outstanding = factory.newOp(b, latch);
            assertThrows(OperationException.class, () -> reply(rejected, "ERROR"));
            rejected.cancel(); // Exactly what TCPMemcachedNodeImpl.setupResend does after the error.
            assertEquals(1, latch.getCount(), "the graceful wait must still cover the server that has not answered");
            reply(outstanding, "VERSION 1.6.40");
            assertEquals(0, latch.getCount());
            return latch;
        });
        client.disconnect(5_000);
        verify(connection).shutdown();
    }

    // Synchronous result handling

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @ResourceLock(LogCapture.RESOURCE)
    void failingDiagnosticsDoNotReplaceTimeoutOrInterrupt(final boolean interrupted) throws Exception {
        final Future<?> request = mock(Future.class);
        final Exception failure = interrupted ? new InterruptedException() : new TimeoutException();
        when(request.get(DistributedCacheClient.DEFAULT_TIMEOUT, TimeUnit.MILLISECONDS)).thenThrow(failure);
        try (LogCapture logs = new LogCapture(SpyMemcached.class, Level.WARN)) {
            final LoggingException diagnostic = logs.failOnWrite();
            final RuntimeException thrown = assertThrows(RuntimeException.class, () -> client.resultOf(request));
            assertSame(failure, thrown.getCause());
            assertSame(diagnostic, failure.getSuppressed()[0]);
            assertEquals(interrupted, Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void timeoutPreservesInterruptsDuringFutureCancellation(final boolean alreadyInterrupted) throws Exception {
        final Future<?> request = mock(Future.class);
        final TimeoutException timeout = new TimeoutException("wait expired");
        final InterruptedException interrupted = new InterruptedException("cancellation interrupted");
        when(request.get(DistributedCacheClient.DEFAULT_TIMEOUT, TimeUnit.MILLISECONDS)).thenThrow(timeout);
        when(request.cancel(true)).thenAnswer(_ -> {
            if (alreadyInterrupted) {
                Thread.interrupted(); // A cleanup callback can consume the pending interrupt.
                return true;
            }
            throw interrupted;
        });

        try {
            if (alreadyInterrupted) {
                Thread.currentThread().interrupt();
            }
            assertSame(timeout, assertThrows(RuntimeException.class, () -> client.resultOf(request)).getCause());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(alreadyInterrupted ? List.of() : List.of(interrupted), List.of(timeout.getSuppressed()));
        } finally {
            Thread.interrupted();
        }
    }

    // Partially enqueued batches

    @Test
    void partialEnqueueFailureAbandonsQueuedCommandsOnly() {
        final AtomicReference<Operation> sent = new AtomicReference<>();
        final AtomicReference<Operation> pending = new AtomicReference<>();
        final IllegalStateException rejection = new IllegalStateException("queue full");
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            sent.set(factory.newOp(a, latch));
            sent.get().writing();
            pending.set(factory.newOp(b, latch));
            throw rejection;
        });
        assertSame(rejection, assertThrows(IllegalStateException.class, client::asyncFlushAll));
        assertFalse(sent.get().isCancelled());
        assertTrue(pending.get().isCancelled());

        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            sent.set(nodes.get(a));
            reply(sent.get(), "END");
            pending.set(nodes.get(b));
            throw rejection;
        }).when(connection).addOperations(any());
        assertSame(rejection, assertThrows(IllegalStateException.class, () -> client.getBulk("a", "b")));
        assertFalse(sent.get().isCancelled());
        assertTrue(pending.get().isCancelled());
    }

    // Store buffer lifetime

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void explicitStoreTimeoutReleasesOnlyAQueuedBuffer(final boolean writing) {
        final StoreOperation store = operationFactory.store(StoreType.replace, "a", Integer.MAX_VALUE, Integer.MAX_VALUE, new byte[128],
                mock(StoreOperation.Callback.class));
        store.initialize();
        final ByteBuffer buffer = store.getBuffer();
        assertTrue(buffer.hasRemaining());
        if (writing) {
            store.writing();
        }
        assertFalse(store.isTimedOut(60_000L));
        assertSame(buffer, store.getBuffer());
        store.timeOut();
        assertTrue(store.isTimedOut());
        if (writing) {
            assertSame(buffer, store.getBuffer(), "a writer may still be using the buffer");
            store.writeComplete();
        }
        assertNull(store.getBuffer());
    }

    @Test
    void sizedStoreOperationReleasesWriteBufferOnCancelAndTimeout() {
        // Non-zero flags + large expiration + payload crosses spymemcached's 32-byte header budget, producing SizedStoreOperation.
        final StoreOperation op1 = operationFactory.store(StoreType.replace, "a", 123_456, 2_000_000_000, new byte[1_000_000],
                mock(StoreOperation.Callback.class));
        assertTrue(op1.getClass().getSimpleName().equals("SizedStoreOperation"), op1.getClass().getName());
        op1.initialize();
        assertTrue(op1.getBuffer() != null);
        final ByteBuffer queued = op1.getBuffer();
        queued.get();
        op1.initialize();
        assertSame(queued, op1.getBuffer(), "a queued retry can rewind the existing request");
        assertEquals(0, queued.position());
        op1.cancel();
        assertNull(op1.getBuffer(), "cancelled WRITE_QUEUED store must release its byte buffer");
        op1.initialize();
        assertNull(op1.getBuffer(), "late initialization must not resurrect the cancelled request");

        final StoreOperation op2 = operationFactory.store(StoreType.replace, "a", 123_456, 2_000_000_000, new byte[1_000_000],
                mock(StoreOperation.Callback.class));
        assertTrue(op2.getClass().getSimpleName().equals("SizedStoreOperation"), op2.getClass().getName());
        op2.initialize();
        assertTrue(op2.getBuffer() != null);
        assertTrue(op2.isTimedOut(-1L));
        assertNull(op2.getBuffer(), "timed-out WRITE_QUEUED store must release its byte buffer");
        op2.initialize();
        assertNull(op2.getBuffer(), "late initialization must not resurrect the timed-out request");
    }

    // Operation callbacks

    @Test
    void casDataCallbacksAreForwardedOnlyBeforeTerminalStatus() {
        final StoreOperation.Callback storeDelegate = mock(StoreOperation.Callback.class);
        final StoreOperation storeOp = operationFactory.store(StoreType.set, "a", 0, 60, new byte[] { 1 }, storeDelegate);
        final StoreOperation.Callback wrappedStore = (StoreOperation.Callback) storeOp.getCallback();
        wrappedStore.gotData("a", 41L);
        verify(storeDelegate).gotData("a", 41L);
        wrappedStore.receivedStatus(new OperationStatus(true, "STORED", StatusCode.SUCCESS));
        wrappedStore.gotData("a", 42L);
        wrappedStore.complete();
        wrappedStore.gotData("a", 43L);
        verify(storeDelegate, never()).gotData("a", 42L);
        verify(storeDelegate, never()).gotData("a", 43L);

        final DeleteOperation.Callback deleteDelegate = mock(DeleteOperation.Callback.class);
        final DeleteOperation deleteOp = operationFactory.delete("a", deleteDelegate);
        final DeleteOperation.Callback wrappedDelete = (DeleteOperation.Callback) deleteOp.getCallback();
        wrappedDelete.gotData(41L);
        verify(deleteDelegate).gotData(41L);
        wrappedDelete.receivedStatus(new OperationStatus(true, "DELETED", StatusCode.SUCCESS));
        wrappedDelete.gotData(42L);
        wrappedDelete.complete();
        wrappedDelete.gotData(43L);
        verify(deleteDelegate, never()).gotData(42L);
        verify(deleteDelegate, never()).gotData(43L);
    }

    @Test
    void standaloneOperationsKeepTheFirstReplyWithoutABatch() throws Exception {
        final OperationCallback flushCallback = mock(OperationCallback.class);
        final Operation flush = operationFactory.flush(0, flushCallback);
        reply(flush, "OK");
        flush.cancel();
        verify(flushCallback).receivedStatus(any());
        verify(flushCallback).complete();

        final GetOperation.Callback callback = mock(GetOperation.Callback.class);
        final GetOperation get = operationFactory.get(List.of("a", "b"), callback);
        final var retries = operationFactory.clone(get);
        assertEquals(2, retries.size());
        for (final Operation retry : retries) {
            reply(retry, "END");
        }
        ((GetOperation.Callback) get.getCallback()).gotData("a", 0, new byte[] { 1 });
        verify(callback, never()).gotData(any(), anyInt(), any());
        verify(callback).complete();
    }

    // Redistributed single-key requests

    @ParameterizedTest
    @ValueSource(strings = { "completion", "clone", "get" })
    void singleGetReleasesPartialBodyOnCompletionOrRedistribution(final String path) throws Exception {
        final GetOperation.Callback delegate = mock(GetOperation.Callback.class);
        final GetOperation original = operationFactory.get("a", delegate);
        final GetOperation.Callback callback = (GetOperation.Callback) original.getCallback();
        callback.gotData("a", 0, new byte[] { 1 });

        if ("completion".equals(path)) {
            callback.complete();
        } else if ("clone".equals(path)) {
            assertSame(callback, operationFactory.clone(original).iterator().next().getCallback());
        } else {
            assertSame(callback, operationFactory.get("a", callback).getCallback());
        }
        for (final String field : List.of("key", "value")) {
            final var payload = callback.getClass().getDeclaredField(field);
            payload.setAccessible(true);
            assertNull(payload.get(callback));
        }
        callback.receivedStatus(new OperationStatus(true, "END", StatusCode.SUCCESS));
        callback.complete();
        verify(delegate, never()).gotData(any(), anyInt(), any());
        verify(delegate).complete();
    }

    @Test
    void redistributedSingleKeyGetSuppressesLaterCancelOnOriginalOperation() throws Exception {
        doAnswer(call -> {
            final Operation original = call.getArgument(1);
            final Operation clone = operationFactory.clone((KeyedOperation) original).iterator().next();
            original.addClone(clone);
            // Clone reports temporary server failure, then original is cancelled during reconnect.
            // Reusing FirstReply ensures the earlier ERR_TEMP_FAIL status is not overwritten by CANCELLED.
            reply(clone, "LOCK_ERROR");
            original.cancel();
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<Object> read = client.asyncGet("a");
        assertFalse(read.isCancelled());
        assertEquals(Future.State.FAILED, read.state());
        assertInstanceOf(OperationException.class, assertThrows(ExecutionException.class, () -> read.get(2, TimeUnit.SECONDS)).getCause());
    }

    @Test
    void singleKeyRetryDecodesOnlyAfterEndConfirmsTheBody() throws Exception {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.decode(any())).thenReturn("decoded");
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(call -> {
            final Operation original = call.getArgument(1);
            final Operation clone = operationFactory.clone((KeyedOperation) original).iterator().next();
            original.addClone(clone);
            pending.set(clone);
            reply(clone, "VALUE a 0 1\r\nx");
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<Object> read = client.asyncGet("a");
        assertFalse(read.isDone());
        verify(transcoder, never()).asyncDecode(any());
        pending.get().readFromBuffer(ByteBuffer.wrap("END\r\n".getBytes(StandardCharsets.US_ASCII)));
        assertEquals("decoded", read.get(1, TimeUnit.SECONDS));
        assertEquals("decoded", read.get());
        verify(transcoder).decode(any());
    }

    @ParameterizedTest
    @ValueSource(strings = { "discard", "timeout", "LOCK_ERROR", "CLIENT_ERROR rejected", "SERVER_ERROR rejected" })
    void failedSingleKeyRetryAfterPartialDataKeepsTheTerminalStatus(final String outcome) {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.decode(any())).thenThrow(new IllegalArgumentException("partial payload cannot be decoded"));
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, transcoder);

        doAnswer(call -> {
            final Operation original = call.getArgument(1);
            final Operation clone = operationFactory.clone((KeyedOperation) original).iterator().next();
            original.addClone(clone);
            // The driver delivers VALUE before END confirms the response.
            // Only the retry carries the cancellation or error flag.
            final String partial = "VALUE a 0 1\r\nx";
            switch (outcome) {
                case "timeout" -> {
                    reply(clone, partial);
                    clone.timeOut();
                }
                case "discard" -> {
                    reply(clone, partial);
                    clone.cancel();
                }
                case "LOCK_ERROR" -> reply(clone, partial + "\r\n" + outcome);
                default -> assertThrows(OperationException.class, () -> reply(clone, partial + "\r\n" + outcome));
            }
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<Object> read = client.asyncGet("a");
        if ("discard".equals(outcome)) {
            assertTrue(read.isCancelled());
            assertEquals(Future.State.CANCELLED, read.state());
            assertThrows(CancellationException.class, read::get);
            assertThrows(CancellationException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
            assertThrows(CancellationException.class, () -> client.get("a"));
        } else {
            assertFalse(read.isCancelled());
            assertEquals(Future.State.FAILED, read.state());
            assertRetryFailure(outcome, assertThrows(ExecutionException.class, read::get).getCause());
            assertRetryFailure(outcome, assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.NANOSECONDS)).getCause());
            assertRetryFailure(outcome, assertThrows(RuntimeException.class, () -> client.get("a")).getCause());
        }
        verify(transcoder, never()).asyncDecode(any());
        verify(transcoder, never()).decode(any());
    }

    @ParameterizedTest
    @ValueSource(strings = { "timeout", "discard", "CLIENT_ERROR rejected", "SERVER_ERROR rejected", "ERROR" })
    void redistributedSingleKeyRequestsRetainTheActualFailure(final String outcome) {
        doAnswer(call -> {
            final Operation original = call.getArgument(1);
            final Operation clone = operationFactory.clone((KeyedOperation) original).iterator().next();
            original.addClone(clone);
            switch (outcome) {
                case "timeout" -> expireInQueue(clone);
                case "discard" -> clone.cancel();
                default -> assertThrows(OperationException.class, () -> reply(clone, outcome));
            }
            return null;
        }).when(connection).enqueueOperation(any(), any());

        for (final Future<?> request : List.of(client.asyncGet("a"), client.asyncAdd("a", "v", 0), client.asyncRemove("a"))) {
            assertTrue(request.isDone());
            if ("discard".equals(outcome)) {
                assertTrue(request.isCancelled());
                assertThrows(CancellationException.class, request::get);
                assertEquals(Future.State.CANCELLED, request.state());
            } else {
                assertFalse(request.isCancelled());
                assertEquals(Future.State.FAILED, request.state());
                assertRetryFailure(outcome, assertThrows(ExecutionException.class, request::get).getCause());
            }
        }

        for (final Executable request : List.<Executable> of(() -> client.containsKey("a"), () -> client.get("a"), () -> client.add("a", "v", 0),
                () -> client.remove("a"), () -> client.incr("a", 1, 5))) {
            final RuntimeException failure = assertThrows(RuntimeException.class, request);
            if ("discard".equals(outcome)) {
                assertInstanceOf(CancellationException.class, failure);
            } else {
                assertRetryFailure(outcome, failure.getCause());
            }
        }
        verify(connection, times(8)).enqueueOperation(any(), any()); // A failed increment must never trigger a seeding add.
    }

    private static void assertRetryFailure(final String outcome, final Throwable cause) {
        if ("timeout".equals(outcome)) {
            assertInstanceOf(TimeoutException.class, cause);
        } else {
            final OperationErrorType type = outcome.startsWith("CLIENT") ? OperationErrorType.CLIENT
                    : outcome.startsWith("SERVER") || "LOCK_ERROR".equals(outcome) ? OperationErrorType.SERVER : OperationErrorType.GENERAL;
            assertEquals(type, assertInstanceOf(OperationException.class, cause).getType());
        }
    }

    // Redistributed bulk reads

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkReadsCompleteAfterOneOrTwoRedistributions(final boolean withValues) throws Exception {
        client.disconnect();
        // Use a large timeout (30s) so any expectedNodes accounting bug fails immediately by timing out the test wait.
        createTwoNodeClient(30_000L, new SerializingTranscoder());
        final NodeLocator locator = connection.getLocator();
        when(locator.getPrimary("a1")).thenReturn(a);
        when(locator.getPrimary("a2")).thenReturn(a);
        when(locator.getPrimary("b")).thenReturn(b);

        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation originalA = nodes.get(a);
            final Operation nodeB = nodes.get(b);
            final List<Operation> clones = new java.util.ArrayList<>(operationFactory.clone((KeyedOperation) originalA));
            assertEquals(2, clones.size());
            final Operation firstClone = clones.get(0);
            final Operation secondClone = clones.get(1);
            originalA.addClone(firstClone);
            originalA.addClone(secondClone);

            // Double-redistribute firstClone, complete reCloned with END, then cancel the superseded firstClone.
            // Because cloneGet reuses FirstReply, cancelling firstClone must NOT inject CANCELLED or double-count.
            final Operation reCloned = operationFactory.clone((KeyedOperation) firstClone).iterator().next();
            firstClone.addClone(reCloned);
            final String key = ((KeyedOperation) reCloned).getKeys().iterator().next();
            reply(reCloned, withValues ? "VALUE " + key + " 0 2\r\n" + key + "\r\nEND" : "END");
            firstClone.cancel();

            // The sibling hit and the other node's miss must both survive the cancelled original.
            final String sibling = ((KeyedOperation) secondClone).getKeys().iterator().next();
            reply(secondClone, withValues ? "VALUE " + sibling + " 0 2\r\n" + sibling + "\r\nEND" : "END");
            reply(nodeB, "END");
            return null;
        }).when(connection).addOperations(any());

        final Future<Map<String, Object>> async = client.asyncGetBulk("a1", "a2", "b");
        final Map<String, Object> expected = withValues ? Map.of("a1", "a1", "a2", "a2") : Map.of();
        assertEquals(expected, async.get(2, TimeUnit.SECONDS));
        assertEquals(expected, client.getBulk("a1", "a2", "b"));
    }

    /** Regression: redistributing thousands of keys appends clones in O(1) without CopyOnWriteArrayList quadratic copies. */
    @Test
    void largeMultiKeyRedistributionCompletesPromptly() throws Exception {
        // Verify Batch.operations uses ConcurrentLinkedQueue (O(1) append) rather than CopyOnWriteArrayList (O(N^2)).
        final Class<?> batchClass = Class.forName(SpyMemcached.class.getName() + "$Batch");
        final var ctor = batchClass.getDeclaredConstructor();
        ctor.setAccessible(true);
        final var opsField = batchClass.getDeclaredField("operations");
        opsField.setAccessible(true);
        assertInstanceOf(java.util.concurrent.ConcurrentLinkedQueue.class, opsField.get(ctor.newInstance()));

        final NodeLocator locator = connection.getLocator();
        when(locator.getPrimary(org.mockito.ArgumentMatchers.anyString())).thenReturn(a);
        final int count = 10_000;
        final List<String> keys = new java.util.ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            keys.add("k-" + i);
        }

        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation original = nodes.get(a);
            for (final Operation clone : operationFactory.clone((KeyedOperation) original)) {
                original.addClone(clone);
                reply(clone, "END");
            }
            return null;
        }).when(connection).addOperations(any());

        // Time the entire asyncGetBulk (including clone creation and registration) + get() together.
        final long startNanos = System.nanoTime();
        assertEquals(Map.of(), client.asyncGetBulk(keys).get(5, TimeUnit.SECONDS));
        final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(elapsedMillis < 3_000L, "10,000-key redistribution took too long (" + elapsedMillis + " ms)");
    }

    @Test
    void decoderFailureOnARedistributedValueDoesNotWaitForAnUnrelatedRetry() throws Exception {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(1);
        createTwoNodeClient(30_000, transcoder);
        when(connection.getLocator().getPrimary("c")).thenReturn(a);
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation original = nodes.get(a);
            final List<Operation> retries = List.copyOf(operationFactory.clone((KeyedOperation) original));
            retries.forEach(original::addClone);
            pending.set(retries.getLast());
            final String key = ((KeyedOperation) retries.getFirst()).getKeys().iterator().next();
            reply(retries.getFirst(), "VALUE " + key + " 0 2\r\nxx\r\nEND");
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "c");
        final ExecutionException failure = assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertTrue(pending.get().isCancelled());
        assertSame(failure.getCause(), assertThrows(ExecutionException.class, read::get).getCause());
    }

    @Test
    void timeoutReportedByRedistributedBulkReadRetainsItsType() {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation original = nodes.get(a);
            final Operation retry = operationFactory.clone((KeyedOperation) original).iterator().next();
            original.addClone(retry);
            expireInQueue(retry);
            assertFalse(original.isTimedOut());
            reply(nodes.get(b), "END");
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b");
        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, read::get).getCause());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void redistributedBulkReadPreservesFailuresWhenASiblingFinishes(final boolean timeout) throws Exception {
        final NodeLocator locator = connection.getLocator();
        when(locator.getPrimary("a1")).thenReturn(a);
        when(locator.getPrimary("a2")).thenReturn(a);

        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation original = nodes.get(a);
            final List<Operation> clones = new java.util.ArrayList<>(operationFactory.clone((KeyedOperation) original));
            assertEquals(2, clones.size());
            final Operation firstClone = clones.get(0);
            final Operation secondClone = clones.get(1);
            original.addClone(firstClone);
            original.addClone(secondClone);
            if (timeout) {
                expireInQueue(firstClone);
            } else {
                // spymemcached notifies the callback and then throws OperationException from readFromBuffer.
                assertThrows(OperationException.class, () -> reply(firstClone, "CLIENT_ERROR bad command"));
            }
            // Second clone replies END last — must not overwrite clone 1's failure.
            reply(secondClone, "END");
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a1", "a2");
        final Throwable cause = assertThrows(ExecutionException.class, read::get).getCause();
        if (timeout) {
            assertInstanceOf(TimeoutException.class, cause);
        } else {
            final OperationException opEx = assertInstanceOf(OperationException.class, cause);
            assertEquals(net.spy.memcached.ops.OperationErrorType.CLIENT, opEx.getType());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void clonedBulkReadKeepsTheFirstCancellationUnlessAServerErrorArrives(final boolean serverError) {
        when(connection.getLocator().getPrimary("a2")).thenReturn(a);
        final OperationStatus first = new OperationStatus(false, "first", StatusCode.CANCELLED);
        final OperationStatus next = new OperationStatus(false, "second", serverError ? StatusCode.ERR_TEMP_FAIL : StatusCode.CANCELLED);
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final List<Operation> retries = List.copyOf(operationFactory.clone((KeyedOperation) nodes.get(a)));
            retries.getFirst().getCallback().receivedStatus(first);
            retries.getFirst().getCallback().complete();
            retries.getLast().getCallback().receivedStatus(next);
            retries.getLast().getCallback().complete();
            return null;
        }).when(connection).addOperations(any());
        try (var drivers = mockConstruction(BulkGetFuture.class)) {
            client.asyncGetBulk("a", "a2");
            verify(drivers.constructed().getFirst()).setStatus(serverError ? next : first);
        }
    }

    @Test
    void firstFailedBulkRetryKeepsItsErrorWhenAnotherRetryFailsLater() {
        final AtomicReference<Operation> firstFailure = failRetriesInReverseOrder(false);
        final Future<?> read = client.asyncGetBulk("a", "a2");
        assertSame(firstFailure.get().getException(), assertThrows(ExecutionException.class, read::get).getCause());
    }

    @Test
    void firstExpiredBulkRetryKeepsItsTimeoutWhenAnotherRetryExpiresLater() {
        final AtomicReference<Operation> firstFailure = failRetriesInReverseOrder(true);
        final Future<?> read = client.asyncGetBulk("a", "a2");
        final Throwable failure = assertThrows(ExecutionException.class, read::get).getCause();
        final CheckedOperationTimeoutException timeout = assertInstanceOf(CheckedOperationTimeoutException.class, failure);
        assertEquals(List.of(firstFailure.get()), List.copyOf(timeout.getOperations()));
    }

    private AtomicReference<Operation> failRetriesInReverseOrder(final boolean timeout) {
        final NodeLocator locator = connection.getLocator();
        when(locator.getPrimary("a2")).thenReturn(a);
        final AtomicReference<Operation> firstFailure = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation original = nodes.get(a);
            final List<Operation> retries = List.copyOf(operationFactory.clone((KeyedOperation) original));
            retries.forEach(original::addClone);
            firstFailure.set(retries.getLast());
            if (timeout) {
                expireInQueue(retries.getLast());
                expireInQueue(retries.getFirst());
            } else {
                assertThrows(OperationException.class, () -> reply(retries.getLast(), "CLIENT_ERROR first"));
                assertThrows(OperationException.class, () -> reply(retries.getFirst(), "SERVER_ERROR second"));
            }
            return null;
        }).when(connection).addOperations(any());
        return firstFailure;
    }

    @Test
    void secondRedistributionFailsFastAndCancelsTheSiblingRead() throws Exception {
        final NodeLocator locator = connection.getLocator();
        when(locator.getPrimary("a1")).thenReturn(a);
        when(locator.getPrimary("a2")).thenReturn(a);
        final AtomicReference<Operation> secondCloneRef = new AtomicReference<>();

        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            final Operation original = nodes.get(a);
            final List<Operation> clones = new java.util.ArrayList<>(operationFactory.clone((KeyedOperation) original));
            assertEquals(2, clones.size());
            final Operation firstClone = clones.get(0);
            final Operation secondClone = clones.get(1);
            secondCloneRef.set(secondClone);
            original.addClone(firstClone);
            original.addClone(secondClone);

            // Re-clone firstClone a second time (double redistribution) and fail the re-cloned op.
            final Operation reCloned = operationFactory.clone((KeyedOperation) firstClone).iterator().next();
            firstClone.addClone(reCloned);
            assertThrows(OperationException.class, () -> reply(reCloned, "SERVER_ERROR overloaded"));
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a1", "a2");
        final Throwable cause = assertThrows(ExecutionException.class, () -> read.get(1, TimeUnit.SECONDS)).getCause();
        final OperationException opEx = assertInstanceOf(OperationException.class, cause);
        assertEquals(net.spy.memcached.ops.OperationErrorType.SERVER, opEx.getType());
        assertTrue(secondCloneRef.get().isCancelled(), "unresponsive sibling clone must be cancelled on fail-fast");
    }

    /**
     * Regression: a bulk read initially mapped to a single node ({@code expectedNodes == 1}) can
     * redistribute into multiple clones. If the caller is already waiting inside {@code get()} when
     * one clone fails while a sibling clone stalls, the caller must wake and fail fast instead of
     * blocking until timeout inside the driver's latch.
     */
    @Test
    void failedCloneWakesAWaitingSingleNodeBulkReader() throws Exception {
        client.disconnect();
        createTwoNodeClient(30_000L);
        final NodeLocator locator = connection.getLocator();
        when(locator.getPrimary("a1")).thenReturn(a);
        when(locator.getPrimary("a2")).thenReturn(a);

        final AtomicReference<Operation> firstCloneRef = new AtomicReference<>();
        final AtomicReference<Operation> secondCloneRef = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            assertEquals(1, nodes.size(), "all keys map to a single original node");
            final Operation original = nodes.get(a);
            final List<Operation> clones = new java.util.ArrayList<>(operationFactory.clone((KeyedOperation) original));
            assertEquals(2, clones.size());
            firstCloneRef.set(clones.get(0));
            secondCloneRef.set(clones.get(1));
            original.addClone(clones.get(0));
            original.addClone(clones.get(1));
            return null;
        }).when(connection).addOperations(any());

        final Future<Map<String, Object>> read = client.asyncGetBulk("a1", "a2");
        final AtomicReference<Throwable> observed = new AtomicReference<>();
        final Thread waiter = new Thread(() -> {
            try {
                read.get(30, TimeUnit.SECONDS);
            } catch (final Throwable t) {
                observed.set(t);
            }
        });
        waiter.start();
        awaitCondition("waiter blocked in Batch.awaitNodes",
                () -> waiter.getState() == Thread.State.TIMED_WAITING || waiter.getState() == Thread.State.WAITING);

        // Fail clone 1 while clone 2 never replies.
        assertThrows(OperationException.class, () -> reply(firstCloneRef.get(), "SERVER_ERROR overloaded"));

        waiter.join(2_000L);
        assertFalse(waiter.isAlive(), "caller must fail fast without waiting for stalled sibling clone");
        final ExecutionException ee = assertInstanceOf(ExecutionException.class, observed.get());
        assertInstanceOf(OperationException.class, ee.getCause());
        assertTrue(secondCloneRef.get().isCancelled(), "stalled sibling clone must be cancelled");
    }

    // Bulk read cancellation and polling

    @Test
    void cancellingABulkReadAfterAPollAbandonsEachQueuedNode() {
        final AtomicReference<Map<MemcachedNode, Operation>> operations = new AtomicReference<>();
        doAnswer(call -> {
            operations.set(call.getArgument(0));
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk(List.of("a", "b"));
        assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        assertFalse(read.isDone());
        assertTrue(read.cancel(false));
        assertTrue(operations.get().get(a).isCancelled());
        assertTrue(operations.get().get(b).isCancelled());
        assertFalse(read.cancel(true));
        assertThrows(CancellationException.class, read::get);
        assertEquals(Future.State.CANCELLED, read.state());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkCancellationReachesEveryQueuedOperationEvenWhenTheDriverFails(final boolean throwsOnCancel) {
        final AtomicReference<Map<MemcachedNode, Operation>> queued = new AtomicReference<>();
        doAnswer(call -> {
            queued.set(call.getArgument(0));
            return null;
        }).when(connection).addOperations(any());

        try (var drivers = mockConstruction(BulkGetFuture.class)) {
            final Future<?> read = client.asyncGetBulk("a", "b");
            final var driver = drivers.constructed().getFirst();
            if (throwsOnCancel) {
                final IllegalStateException failure = new IllegalStateException("cancel callback failed");
                when(driver.cancel(true)).thenThrow(failure);
                assertSame(failure, assertThrows(IllegalStateException.class, () -> read.cancel(true)));
            } else {
                when(driver.cancel(true)).thenReturn(false);
                assertTrue(read.cancel(true));
            }
            assertTrue(queued.get().get(a).isCancelled());
            assertTrue(queued.get().get(b).isCancelled());
            assertTrue(read.isCancelled());
            assertFalse(read.cancel(true));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "poll", "sync", "default" })
    void expiredBulkWaitNeverDecodesPartialResults(final String mode) throws Exception {
        client.disconnect();
        final SerializingTranscoder transcoder = mock(SerializingTranscoder.class);
        when(transcoder.getMaxSize()).thenReturn(CachedData.MAX_SIZE);
        when(transcoder.decode(any())).thenReturn("x");
        createTwoNodeClient(1, transcoder);
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            nodes.get(a).setHandlingNode(a);
            nodes.get(b).setHandlingNode(b);
            reply(nodes.get(a), "VALUE a 0 1\r\nx\r\nEND");
            pending.set(nodes.get(b));
            return null;
        }).when(connection).addOperations(any());

        if ("sync".equals(mode)) {
            assertInstanceOf(TimeoutException.class, assertThrows(RuntimeException.class, () -> client.getBulk("a", "b")).getCause());
        } else {
            final Future<Map<String, Object>> read = client.asyncGetBulk("a", "b");
            if ("poll".equals(mode)) {
                assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
                assertFalse(read.isDone());
                verify(transcoder, never()).decode(any());
                reply(pending.get(), "END");
                assertEquals(Map.of("a", "x"), read.get());
                verify(transcoder).decode(any());
                return;
            }
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, read::get).getCause());
            assertTrue(read.isCancelled());
        }
        verify(transcoder, never()).decode(any());
        verify(b).setContinuousTimeout(true);
        assertTrue(pending.get().isCancelled());
    }

    @Test
    void interruptedBulkPollDoesNotConsumeOrCancelThePendingReply() throws Exception {
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            pending.set(nodes.get(a));
            return null;
        }).when(connection).addOperations(any());
        final Future<?> read = client.asyncGetBulk("a");
        try {
            Thread.currentThread().interrupt();
            assertThrows(InterruptedException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
            assertFalse(Thread.currentThread().isInterrupted());
            assertFalse(read.isCancelled());
            reply(pending.get(), "END");
            assertEquals(Map.of(), read.get(1, TimeUnit.SECONDS));
        } finally {
            Thread.interrupted();
            read.cancel(false);
        }
    }

    @Test
    void bulkDecodeFailureAfterTheLastNodeReplySurvivesBothGetVariants() throws Exception {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            reply(nodes.get(a), "END");
            return null;
        }).when(connection).addOperations(any());

        final ExecutionException failure = new ExecutionException(new IllegalArgumentException("invalid value"));
        try (var drivers = mockConstruction(BulkGetFuture.class, (driver, context) -> {
            when(driver.isDone()).thenReturn(true);
            when(driver.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenThrow(failure);
            when(driver.get()).thenThrow(failure);
        })) {
            final Future<?> read = client.asyncGetBulk("a");
            assertSame(failure, assertThrows(ExecutionException.class, () -> read.get(1, TimeUnit.SECONDS)));

            // The synchronous hook also exposes the untimed get on the tracked driver.
            assertSame(failure.getCause(), assertThrows(IllegalStateException.class, () -> client.getBulk("a")).getCause());
            assertSame(failure, assertThrows(ExecutionException.class, synchronousRequest::get));
            verify(drivers.constructed().getLast()).get();
        }
    }

    @Test
    void bulkPollDuringFinalCallbackDoesNotReportAnUnknownTimedOutServer() throws Exception {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            reply(nodes.get(a), "END");
            return null;
        }).when(connection).addOperations(any());

        // Keep the driver's future pending after FirstReply has marked the node
        // complete, as happens just before the delegate signals its latch.
        try (var drivers = mockConstruction(BulkGetFuture.class)) {
            final Future<?> read = client.asyncGetBulk("a");
            final var driver = drivers.constructed().getFirst();
            final TimeoutException failure = assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
            assertEquals(TimeoutException.class, failure.getClass());
            verify(a, never()).setContinuousTimeout(true);
            assertFalse(read.isCancelled());
            when(driver.isDone()).thenReturn(false, true);
            when(driver.get(0, TimeUnit.NANOSECONDS)).thenReturn(Map.of());
            assertEquals(Map.of(), read.get(0, TimeUnit.NANOSECONDS), "completion during the poll");
            assertEquals(Map.of(), read.get(0, TimeUnit.NANOSECONDS), "completion before the poll");
        }
    }

    @Test
    void pollingAPendingBulkReadDoesNotWaitForTheOperationMonitor() throws Exception {
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            pending.set(nodes.get(a));
            return null;
        }).when(connection).addOperations(any());
        final Future<?> read = client.asyncGetBulk("a");
        final FutureTask<TimeoutException> poll = new FutureTask<>(() -> assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS)));
        synchronized (pending.get()) {
            Thread.startVirtualThread(poll);
            poll.get(3, TimeUnit.SECONDS);
        }
        assertFalse(read.isDone());
        assertTrue(read.cancel(true));
    }

    /** The driver drops a connection, with every request on it, after too many consecutive timeouts. */
    @Test
    void pollingOneBulkReadRepeatedlyCountsAsOneTimeout() throws Exception {
        final SocketChannel channel = mock(SocketChannel.class);
        when(channel.isConnected()).thenReturn(true);
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), channel, 128);
        node.connected();
        final List<Operation> requests = new ArrayList<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            nodes.get(a).setHandlingNode(node);
            requests.add(nodes.get(a));
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a");
        for (int i = 0; i < 5; i++) {
            assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        }
        assertEquals(1, node.getContinuousTimeout());

        final Future<?> next = client.asyncGetBulk("a");
        assertThrows(TimeoutException.class, () -> next.get(0, TimeUnit.NANOSECONDS));
        assertEquals(2, node.getContinuousTimeout(), "each unanswered request must still count");
        for (final Operation request : requests) {
            reply(request, "END");
        }
        assertEquals(0, node.getContinuousTimeout(), "a late miss still proves that the server is responding");
        assertEquals(Map.of(), read.get(1, TimeUnit.SECONDS));
        assertEquals(Map.of(), next.get(1, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void bulkRepliesResetOnlyTheirOwnServerOnceEvenBetweenPolls(final boolean pollBeforeHit) throws Exception {
        client.disconnect();
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, new SerializingTranscoder());
        final AtomicReference<Map<MemcachedNode, Operation>> requests = new AtomicReference<>();
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            nodes.forEach((node, operation) -> operation.setHandlingNode(node));
            requests.set(nodes);
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a", "b");
        if (pollBeforeHit) {
            assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        }
        reply(requests.get().get(a), "VALUE a 0 1\r\nx\r\nEND");
        verify(a).setContinuousTimeout(false);
        assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        verify(a, times(pollBeforeHit ? 1 : 0)).setContinuousTimeout(true);
        verify(b).setContinuousTimeout(true);
        verify(b, never()).setContinuousTimeout(false);

        reply(requests.get().get(b), "END");
        verify(b).setContinuousTimeout(false);
        assertEquals(Map.of("a", "x"), read.get());
        assertEquals(Map.of("a", "x"), read.get(0, TimeUnit.NANOSECONDS));
        // Reading a completed future again must not reset timeouts from subsequent requests.
        verify(a).setContinuousTimeout(false);
        verify(b).setContinuousTimeout(false);
    }

    @Test
    void bulkCancellationDoesNotResetTheServerTimeoutCount() {
        doAnswer(call -> {
            final Map<MemcachedNode, Operation> nodes = call.getArgument(0);
            nodes.get(a).setHandlingNode(a);
            return null;
        }).when(connection).addOperations(any());

        final Future<?> read = client.asyncGetBulk("a");
        assertThrows(TimeoutException.class, () -> read.get(0, TimeUnit.NANOSECONDS));
        assertTrue(read.cancel(true));
        verify(a).setContinuousTimeout(true);
        verify(a, never()).setContinuousTimeout(false);
    }

    // Flush polling and callback completion

    @Test
    void pollingACompletedFlushDoesNotWaitForNodeMonitors() throws Exception {
        final AtomicReference<Operation> completed = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            completed.set(factory.newOp(a, latch));
            reply(completed.get(), "OK");
            reply(factory.newOp(b, latch), "OK");
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        assertTrue(flush.isDone());
        final FutureTask<Boolean> poll = new FutureTask<>(() -> flush.get(0, TimeUnit.NANOSECONDS));
        synchronized (completed.get()) {
            // The driver can hold this monitor even after the terminal callbacks ran.
            Thread.startVirtualThread(poll);
            assertTrue(poll.get(3, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void timedFlushWaitsOnlyForOutstandingCallbacks(final boolean accepted) throws Exception {
        final AtomicReference<Operation> completed = new AtomicReference<>();
        final AtomicReference<Operation> pending = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            completed.set(factory.newOp(a, latch));
            reply(completed.get(), "OK");
            pending.set(factory.newOp(b, latch));
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        final FutureTask<Boolean> result = new FutureTask<>(() -> flush.get(10, TimeUnit.SECONDS));
        try {
            synchronized (completed.get()) {
                // Finishing a different node must not probe the first node's monitor again.
                final Thread waiter = Thread.startVirtualThread(result);
                awaitCondition("waiting for the final flush reply", () -> waiter.getState() == Thread.State.TIMED_WAITING);
                reply(pending.get(), accepted ? "OK" : "NOT_STORED");
                assertEquals(accepted, result.get(3, TimeUnit.SECONDS));
            }
            assertTrue(flush.isDone());
            assertEquals(accepted, flush.get(0, TimeUnit.NANOSECONDS));
        } finally {
            result.cancel(true);
            flush.cancel(false);
        }
    }

    @Test
    void flushStaysPendingUntilTheFinalCallbackOpensTheDriversLatch() throws Exception {
        final AtomicReference<Future<Boolean>> result = new AtomicReference<>();
        final AtomicReference<Operation> pending = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2) {
                @Override
                public void countDown() {
                    if (getCount() == 1) {
                        assertFalse(result.get().isDone(), "COMPLETE is published before the driver releases waiting readers");
                    }
                    super.countDown();
                }
            };
            reply(factory.newOp(a, latch), "OK");
            pending.set(factory.newOp(b, latch));
            return latch;
        });

        result.set(client.asyncFlushAll());
        reply(pending.get(), "OK");
        assertTrue(result.get().isDone());
        assertTrue(result.get().get(0, TimeUnit.NANOSECONDS));
    }

    @Test
    void throwingFlushCancellationCallbackStillWakesTheWaitingCaller() throws Exception {
        client.disconnect();
        createTwoNodeClient(30_000);
        final AssertionError failure = new AssertionError("cancel callback failed");
        final AtomicReference<Operation> first = new AtomicReference<>();
        final AtomicReference<Operation> peer = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2) {
                @Override
                public void countDown() {
                    super.countDown();
                    if (getCount() == 1) {
                        throw failure;
                    }
                }
            };
            first.set(factory.newOp(a, latch));
            peer.set(factory.newOp(b, latch));
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        final FutureTask<?> result = new FutureTask<>(() -> assertThrows(CancellationException.class, flush::get));
        final Thread waiter = Thread.ofPlatform().start(result);
        try {
            awaitCondition("flush caller waiting for replies", () -> waiter.getState() == Thread.State.TIMED_WAITING);
            assertSame(failure, assertThrows(AssertionError.class, first.get()::cancel));
            // Observing the flush directly can cancel the peer and wake the waiter itself.
            result.get(5, TimeUnit.SECONDS);
            assertTrue(peer.get().isCancelled());
            assertTrue(flush.isDone());
            assertTrue(flush.isCancelled());
        } finally {
            result.cancel(true);
            waiter.join();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void throwingFlushCompletionCallbackCountsEachReplyExactlyOnce(final boolean failFirst) throws Exception {
        final IllegalStateException failure = new IllegalStateException("reply callback failed");
        final CountDownLatch latch = new CountDownLatch(2) {
            @Override
            public void countDown() {
                super.countDown();
                if (getCount() == (failFirst ? 1 : 0)) {
                    throw failure;
                }
            }
        };
        final AtomicReference<Operation> first = new AtomicReference<>();
        final AtomicReference<Operation> second = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            first.set(factory.newOp(a, latch));
            second.set(factory.newOp(b, latch));
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        if (failFirst) {
            assertSame(failure, assertThrows(IllegalStateException.class, () -> reply(first.get(), "OK")));
            first.get().cancel(); // Reconnect repeats completion for the same node.
            assertEquals(1, latch.getCount());
            assertFalse(flush.isDone());
            reply(second.get(), "OK");
        } else {
            reply(first.get(), "OK");
            assertSame(failure, assertThrows(IllegalStateException.class, () -> reply(second.get(), "OK")));
        }
        assertEquals(0, latch.getCount());
        assertTrue(flush.isDone());
        assertTrue(flush.get(0, TimeUnit.NANOSECONDS));
    }

    @Test
    void rejectedFlushCountsOnlyOnceWhenTheDriverCancelsItDuringReconnect() throws Exception {
        final AtomicReference<Operation> outstanding = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            final Operation rejected = factory.newOp(a, latch);
            outstanding.set(factory.newOp(b, latch));
            assertThrows(OperationException.class, () -> reply(rejected, "CLIENT_ERROR flush_all not allowed"));
            rejected.cancel(); // Exactly what TCPMemcachedNodeImpl.setupResend does after the error.
            assertEquals(1, latch.getCount(), "a duplicate completion must not release another node's wait");
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        assertFalse(flush.isCancelled());
        assertFalse(flush.isDone());
        assertThrows(TimeoutException.class, () -> flush.get(0, TimeUnit.NANOSECONDS));
        assertFalse(outstanding.get().isCancelled());
        reply(outstanding.get(), "OK");
        assertFalse(flush.get());
        assertFalse(flush.get(1, TimeUnit.SECONDS));
        assertFalse(flush.isCancelled());
    }

    @ParameterizedTest
    @CsvSource({ "true,true", "false,true", "true,false", "false,false" })
    void lateReconnectCancellationPreservesTheOriginalFlushReply(final boolean accepted, final boolean beforeCompletion) throws Exception {
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            final Operation first = factory.newOp(a, latch);
            if (beforeCompletion) {
                // Reconnect can cancel the operation between the driver's status and completion callbacks.
                first.getCallback()
                        .receivedStatus(
                                new OperationStatus(accepted, accepted ? "OK" : "NOT_STORED", accepted ? StatusCode.SUCCESS : StatusCode.ERR_NOT_STORED));
            } else {
                reply(first, accepted ? "OK" : "NOT_STORED");
            }
            first.cancel();
            reply(factory.newOp(b, latch), "OK");
            return latch;
        });

        assertEquals(accepted, client.flushAll(1_000));
        final Future<Boolean> flush = client.asyncFlushAll(1_000);
        assertFalse(flush.isCancelled());
        assertTrue(flush.isDone());
        assertEquals(accepted, flush.get(1, TimeUnit.SECONDS));
        assertEquals(accepted, flush.get());
        assertFalse(flush.cancel(false));
    }

    @Test
    void unsentTimeoutCompletesAFlushBeforeItsFirstGet() throws Exception {
        final AtomicReference<Operation> expired = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            expired.set(factory.newOp(a, latch));
            expireInQueue(expired.get());
            reply(factory.newOp(b, latch), "OK");
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        assertTrue(flush.isDone());
        assertFalse(flush.cancel(true));
        assertFalse(expired.get().isCancelled());
        assertFalse(flush.isCancelled());
        assertFalse(flush.get());
        assertEquals(Future.State.SUCCESS, flush.state());
    }

    // Flush cancellation and cleanup

    @ParameterizedTest
    @CsvSource({ "false,false,false", "false,true,false", "true,false,false", "true,true,false", "false,true,true" })
    void synchronousFlushAbandonsPeersOnCancellation(final boolean delayed, final boolean duringWait, final boolean inFlight) throws Exception {
        client.disconnect();
        createTwoNodeClient(30_000);
        final AtomicReference<Operation> first = new AtomicReference<>();
        final AtomicReference<Operation> peer = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            first.set(factory.newOp(a, latch));
            peer.set(factory.newOp(b, latch));
            if (inFlight) {
                peer.get().writing();
            }
            if (!duringWait) {
                first.get().cancel();
            }
            return latch;
        });

        final FutureTask<?> result = new FutureTask<>(() -> assertThrows(CancellationException.class, () -> {
            if (delayed) {
                client.flushAll(1_000);
            } else {
                client.flushAll();
            }
        }));
        final Thread waiter = Thread.ofPlatform().start(result);
        try {
            if (duringWait) {
                awaitCondition("flush caller waiting for replies", () -> peer.get() != null && waiter.getState() == Thread.State.TIMED_WAITING);
                first.get().cancel();
            }
            result.get(5, TimeUnit.SECONDS);
            assertTrue(peer.get().isCancelled());
            assertThrows(CancellationException.class, synchronousRequest::get);
        } finally {
            result.cancel(true);
            waiter.join();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "isDone", "isCancelled", "cancel", "get" })
    void observingACancelledFlushAbandonsOtherQueuedCommands(final String observer) {
        final AtomicReference<Operation> pending = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            factory.newOp(a, latch).cancel();
            pending.set(factory.newOp(b, latch));
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll(1_000);
        switch (observer) {
            case "isDone" -> assertTrue(flush.isDone());
            case "isCancelled" -> assertTrue(flush.isCancelled());
            case "cancel" -> assertFalse(flush.cancel(true));
            case "get" -> assertThrows(CancellationException.class, flush::get);
            default -> throw new AssertionError(observer);
        }
        assertTrue(pending.get().isCancelled());
        assertEquals(Future.State.CANCELLED, flush.state());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void explicitFlushCancellationDoesNotRerunFinishedCallbacks(final boolean expired) {
        final AtomicReference<Operation> done = new AtomicReference<>();
        final AtomicReference<Operation> pending = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            done.set(factory.newOp(a, latch));
            if (expired) {
                done.get().timeOut();
            } else {
                reply(done.get(), "OK");
            }
            pending.set(factory.newOp(b, latch));
            return latch;
        });

        final Future<Boolean> flush = client.asyncFlushAll();
        assertFalse(flush.isDone());
        assertTrue(flush.cancel(false));
        assertFalse(done.get().isCancelled());
        assertTrue(pending.get().isCancelled());
        assertThrows(CancellationException.class, flush::get);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void flushWaitTimeoutSurvivesAnErrorDuringCancellation(final boolean async) {
        // The wrapper waits for node callbacks before it reaches the driver's latch.
        client.disconnect();
        createTwoNodeClient(1);
        final AssertionError error = new AssertionError("cancel callback failed");
        final CountDownLatch latch = new CountDownLatch(2) {
            @Override
            public boolean await(final long timeout, final TimeUnit unit) {
                return false; // Force the driver's own wait to expire as well.
            }

            @Override
            public void countDown() {
                super.countDown();
                if (getCount() == 1) {
                    throw error;
                }
            }
        };
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            factory.newOp(a, latch);
            factory.newOp(b, latch);
            return latch;
        });

        if (async) {
            final Future<Boolean> flush = client.asyncFlushAll();
            final RuntimeException timeout = assertThrows(RuntimeException.class, flush::get);
            assertInstanceOf(TimeoutException.class, timeout.getCause());
            assertEquals(List.of(error), List.of(timeout.getSuppressed()));
            assertSame(timeout, assertThrows(CancellationException.class, flush::get).getCause());
            assertTrue(flush.isCancelled());
        } else {
            final RuntimeException failure = assertThrows(RuntimeException.class, client::flushAll);
            final TimeoutException timeout = assertInstanceOf(TimeoutException.class, failure.getCause());
            assertEquals(List.of(error), List.of(timeout.getSuppressed()));
        }
        assertEquals(0, latch.getCount());
    }

    @ParameterizedTest
    @ValueSource(strings = { "cancel", "cancel-reused", "cancel-error", "enqueue", "enqueue-reused", "enqueue-error", "enqueue-shared" })
    void flushTriesEveryCancellationAndKeepsTheOriginalFailure(final String scenario) {
        final boolean enqueueFailed = scenario.startsWith("enqueue");
        final boolean reuse = scenario.endsWith("-reused");
        final RuntimeException rejection = new UnsupportedOperationException("dispatch rejected");
        final RuntimeException second = reuse ? rejection : new IllegalArgumentException("second cleanup failed");
        final Throwable first = scenario.endsWith("-error") ? new AssertionError("first cleanup failed")
                : reuse || scenario.endsWith("-shared") ? second : new IllegalStateException("first cleanup failed");
        final AtomicReference<Operation> pendingA = new AtomicReference<>();
        final AtomicReference<Operation> pendingB = new AtomicReference<>();
        final CountDownLatch latch = new CountDownLatch(2) {
            @Override
            public void countDown() {
                super.countDown();
                if (getCount() == 0) {
                    throw second;
                }
                if (first instanceof final Error error) {
                    throw error;
                }
                throw (RuntimeException) first;
            }
        };
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            pendingA.set(factory.newOp(a, latch));
            pendingB.set(factory.newOp(b, latch));
            if (enqueueFailed) {
                throw rejection;
            }
            return latch;
        });

        if (enqueueFailed) {
            assertSame(rejection, assertThrows(RuntimeException.class, client::asyncFlushAll));
            assertEquals(reuse ? List.of() : first == second ? List.of(first) : List.of(first, second), List.of(rejection.getSuppressed()));
        } else {
            final Future<Boolean> flush = client.asyncFlushAll();
            assertSame(first, assertThrows(first.getClass(), () -> flush.cancel(true)));
            assertEquals(reuse ? List.of() : List.of(second), List.of(first.getSuppressed()));
            // Check the operations before observing the future, which can itself clean up.
            assertTrue(pendingB.get().isCancelled());
            assertTrue(flush.isCancelled());
            assertThrows(CancellationException.class, flush::get);
        }
        assertTrue(pendingA.get().isCancelled());
        assertTrue(pendingB.get().isCancelled());
        assertEquals(0, latch.getCount());
    }

    // Resending partially written and queued requests

    @ParameterizedTest
    @CsvSource({ "partial,reply", "boundary,reply", "replace,reply", "partial,cancel", "boundary,timeout", "replace,cancel", "partial,expired",
            "boundary,expired", "replace,expired", "partial,SERVER_ERROR object too large for cache", "partial,CLIENT_ERROR rejected", "partial,ERROR",
            "replace,SERVER_ERROR object too large for cache", "replace,CLIENT_ERROR rejected", "replace,ERROR" })
    void reconnectKeepsAPartialWritePairedWithItsOwnReply(final String position, final String outcome) throws Exception {
        client.disconnect();
        createTwoNodeClient(60_000, new SerializingTranscoder());
        final List<Operation> requests = new ArrayList<>();
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            request.initialize();
            requests.add(request);
            return null;
        }).when(connection).enqueueOperation(any(), any());

        // If a frame fills the buffer exactly, the driver marks its successor WRITING
        // before copying even one byte of that successor.
        final Future<Boolean> prior = "boundary".equals(position) ? client.asyncPut("prior", new byte[64], 0) : null;
        final int capacity = prior == null ? 128 : requests.getFirst().getBuffer().remaining();
        final Future<Boolean> first = "replace".equals(position) ? client.asyncReplace("first", new byte[1_024], TimeUnit.DAYS.toMillis(31))
                : client.asyncPut("first", new byte[300], 0);
        final Operation partial = requests.getLast();
        final Future<Boolean> next = client.asyncAdd("lease", "owner", 0);
        final boolean replay = "reply".equals(outcome);
        final int maxBytes = partial.getBuffer().remaining() + requests.getLast().getBuffer().remaining();
        final ByteBuffer expected = ByteBuffer.allocate(maxBytes);
        if (replay) {
            expected.put(partial.getBuffer().duplicate());
        }
        expected.put(requests.getLast().getBuffer().duplicate()).flip();

        // Keep the real ASCII node, queues, request encoders, response parsers and futures.
        // Only the socket is simulated, so the connection can break at an exact byte offset.
        final SocketChannel channel = mock(SocketChannel.class);
        final ByteBuffer sent = ByteBuffer.allocate(maxBytes);
        when(channel.write(any(ByteBuffer.class))).thenAnswer(call -> {
            final ByteBuffer source = call.getArgument(0);
            final int bytes = source.remaining();
            sent.put(source);
            return bytes;
        });
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), channel, capacity);
        for (final Operation request : requests) {
            request.setHandlingNode(node);
            node.addOp(request);
        }
        node.copyInputQueue();
        node.connected();
        node.fillWriteBuffer(false);
        assertSame(partial, node.getCurrentWriteOp());
        assertEquals(OperationState.WRITING, partial.getState());
        assertEquals(prior == null ? capacity : 0, partial.getBuffer().position());
        assertEquals(capacity, node.writeSome());

        // The server can reject a store header while the client is still sending the body.
        // An error leaves the operation in both queues until the driver handles the disconnect.
        final OperationException rejection;
        if (outcome.contains("ERROR")) {
            assertSame(partial, node.getCurrentReadOp());
            assertTrue(partial.getBuffer().hasRemaining());
            final ByteBuffer error = ByteBuffer.wrap((outcome + "\r\n").getBytes(StandardCharsets.US_ASCII));
            rejection = assertThrows(OperationException.class, () -> partial.readFromBuffer(error));
            assertEquals(OperationState.COMPLETE, partial.getState());
            assertTrue(partial.hasErrored());
        } else {
            rejection = null;
        }

        node.reconnecting();
        node.setupResend();
        if (rejection != null) {
            assertNull(partial.getBuffer(), "release the rejected frame before the reconnect delay");
            assertSame(requests.getLast(), node.getCurrentWriteOp());
            assertFalse(node.hasReadOp());
        }
        if (prior != null) {
            assertTrue(prior.isCancelled(), "the earlier request no longer has a connection to answer it");
        }
        if (rejection == null && "replace".equals(position)) {
            // A second disconnect partway through a replay must not register two replies.
            node.connected();
            node.fillWriteBuffer(false);
            assertEquals(capacity, node.writeSome());
            node.reconnecting();
            node.setupResend();
        }
        if ("cancel".equals(outcome)) {
            assertTrue(first.cancel(false));
        } else if ("timeout".equals(outcome)) {
            assertThrows(TimeoutException.class, () -> first.get(0, TimeUnit.NANOSECONDS));
        } else if ("expired".equals(outcome)) {
            // Age only the interrupted write. Let fillWriteBuffer detect expiry on
            // reconnect without timing out the following request or sleeping.
            final Object driver;
            if ("replace".equals(position)) {
                final var delegate = partial.getClass().getDeclaredField("delegate");
                delegate.setAccessible(true);
                driver = delegate.get(partial);
            } else {
                driver = partial;
            }
            final var created = BaseOperationImpl.class.getDeclaredField("creationTime");
            created.setAccessible(true);
            created.setLong(driver, System.nanoTime() - TimeUnit.MINUTES.toNanos(2));
            assertFalse(partial.isTimedOut());
            assertFalse(first.isDone());
        }

        sent.clear();
        node.connected();
        while (node.hasWriteOp()) {
            node.fillWriteBuffer(false);
            assertTrue(node.writeSome() > 0);
        }
        assertEquals(expected, sent.flip(), "the new socket must receive complete request frames in their original order");
        if (replay) {
            assertSame(partial, node.getCurrentReadOp(), "STORED belongs to the resent write, never to the following ADD");
            partial.readFromBuffer(ByteBuffer.wrap("STORED\r\n".getBytes(StandardCharsets.US_ASCII)));
            node.removeCurrentReadOp();
            assertTrue(first.get(1, TimeUnit.SECONDS));
        } else {
            assertTrue(first.isDone());
            if (rejection != null) {
                assertEquals(OperationState.COMPLETE, partial.getState());
                assertFalse(first.isCancelled());
                assertSame(rejection, assertThrows(ExecutionException.class, first::get).getCause());
            } else if ("expired".equals(outcome)) {
                assertTrue(partial.isTimedOutUnsent());
                assertFalse(first.isCancelled());
                assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, first::get).getCause());
            }
            if ("replace".equals(position)) {
                assertNull(partial.getBuffer(), "a discarded retry no longer needs the oversized request buffer");
            }
        }
        assertSame(requests.getLast(), node.getCurrentReadOp());
        node.getCurrentReadOp().readFromBuffer(ByteBuffer.wrap("NOT_STORED\r\n".getBytes(StandardCharsets.US_ASCII)));
        node.removeCurrentReadOp();
        assertFalse(next.get(1, TimeUnit.SECONDS));
        assertFalse(node.hasReadOp());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void reconnectRegistersAnUnstartedRequestJustOnce(final boolean startEmpty) {
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), mock(SocketChannel.class), 128);
        node.reconnecting();
        node.setupResend();
        node.connected();
        if (startEmpty) {
            node.fillWriteBuffer(false);
        }

        final Operation request = operationFactory.get("a", mock(GetOperation.Callback.class));
        request.initialize();
        request.setHandlingNode(node);
        node.addOp(request);
        node.copyInputQueue();
        assertEquals(OperationState.WRITE_QUEUED, request.getState());
        node.fillWriteBuffer(false);
        assertFalse(node.hasWriteOp());
        assertSame(request, node.removeCurrentReadOp());
        assertFalse(node.hasReadOp());
    }

    /**
     * In Redistribute mode MemcachedConnection.queueReconnect takes the unsent requests from the node and adds
     * each back to the same node. It runs on the I/O thread, the only thread that can make room in the queue.
     */
    @Test
    void connectionLossKeepsUnsentRequestsInOrderEvenIfCallersRefillTheQueue() {
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), mock(SocketChannel.class), 128);
        final GetOperation.Callback callback = mock(GetOperation.Callback.class);
        final List<Operation> expected = new ArrayList<>();
        expected.add(enqueueGet(node, callback));

        node.reconnecting();
        node.setupResend();
        final Collection<Operation> toRedistribute = node.destroyInputQueue();
        for (int i = 0; i < DefaultConnectionFactory.DEFAULT_OP_QUEUE_LEN; i++) {
            expected.add(enqueueGet(node, callback));
        }
        for (final Operation request : toRedistribute) {
            assertEquals(OperationState.WRITE_QUEUED, request.getState());
            node.addOp(request); // Blocks for ten seconds and then discards the remaining requests if the queue is full.
        }

        node.copyInputQueue();
        node.connected();
        for (final Operation request : expected) {
            assertSame(request, node.removeCurrentWriteOp());
        }
        assertFalse(node.hasWriteOp());
    }

    @Test
    void connectionLossStillHandsUnsentRequestsToTheDriverForCancellation() {
        client.disconnect();
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT, null, FailureMode.Cancel);
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), mock(SocketChannel.class), 128);
        final GetOperation.Callback callback = mock(GetOperation.Callback.class);
        final List<Operation> requests = List.of(enqueueGet(node, callback), enqueueGet(node, callback));
        node.reconnecting();
        node.setupResend();
        assertEquals(requests, List.copyOf(node.destroyInputQueue()));
        node.copyInputQueue();
        assertFalse(node.hasWriteOp());
    }

    private Operation enqueueGet(final MemcachedNode node, final GetOperation.Callback callback) {
        final Operation request = operationFactory.get("a", callback);
        request.setHandlingNode(node);
        request.initialize();
        node.addOp(request);
        return request;
    }

    // Write queue cleanup during an outage

    @ParameterizedTest
    @CsvSource({ "true,false", "true,true", "false,false", "false,true" })
    void stalledSocketDropsAbandonedWritesWithoutTruncatingTheCurrentFrame(final boolean partialFrame, final boolean cancelFirst) throws Exception {
        client.disconnect();
        createTwoNodeClient(60_000, new SerializingTranscoder());
        final SocketChannel channel = mock(SocketChannel.class);
        when(channel.isConnected()).thenReturn(true);
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), channel, 128);
        node.connected();
        final List<Operation> requests = new ArrayList<>();
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            request.setHandlingNode(node);
            request.initialize();
            node.addOp(request);
            requests.add(request);
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<Boolean> first = client.asyncPut("first", new byte[partialFrame ? 512 : 16], 0);
        final Operation firstOp = requests.getFirst();
        final ByteBuffer expected = ByteBuffer.allocate(1024).put(firstOp.getBuffer().duplicate());
        node.copyInputQueue();
        node.fillWriteBuffer(false);
        assertEquals(0, node.writeSome()); // Connected, but the socket cannot accept even one more byte.
        assertTrue(node.isActive());
        assertEquals(partialFrame ? OperationState.WRITING : OperationState.READING, firstOp.getState());
        if (cancelFirst) {
            assertTrue(first.cancel(false));
        }

        final Future<Boolean> second = client.asyncAdd("live", "owner", 0);
        final Operation live = requests.getLast();
        expected.put(live.getBuffer().duplicate()).flip();
        for (int i = 0; i < 100; i++) {
            assertTrue(client.asyncPut("cancelled" + i, new byte[1024], 0).cancel(false));
            node.copyInputQueue();
        }
        final Future<Boolean> expired = client.asyncPut("forgotten", "v", 0);
        age(requests.getLast(), 150);
        final Future<Boolean> timedOut = client.asyncRemove("timeout");
        assertThrows(TimeoutException.class, () -> timedOut.get(0, TimeUnit.NANOSECONDS));
        node.copyInputQueue();
        assertTrue(expired.isDone(), "the stalled queue must expire unsent requests without waiting for a write");
        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, expired::get).getCause());
        assertSame(partialFrame ? firstOp : live, node.getCurrentWriteOp());
        final var writes = node.getClass().getDeclaredField("writes");
        writes.setAccessible(true);
        assertEquals(partialFrame ? List.of(firstOp, live) : List.of(live), List.copyOf((java.util.Collection<?>) writes.get(node)));

        final ByteBuffer sent = ByteBuffer.allocate(1024);
        when(channel.write(any(ByteBuffer.class))).thenAnswer(call -> {
            final ByteBuffer source = call.getArgument(0);
            final int size = source.remaining();
            sent.put(source);
            return size;
        });
        while (node.getBytesRemainingToWrite() > 0 || node.hasWriteOp()) {
            node.fillWriteBuffer(false);
            assertTrue(node.writeSome() > 0);
        }
        assertEquals(expected, sent.flip(), "even a cancelled frame already in progress must be finished");
        assertSame(firstOp, node.removeCurrentReadOp());
        assertSame(live, node.removeCurrentReadOp());
        assertFalse(node.hasReadOp());
        live.readFromBuffer(ByteBuffer.wrap("STORED\r\n".getBytes(StandardCharsets.US_ASCII)));
        assertTrue(second.get(1, TimeUnit.SECONDS));
    }

    /** A large live backlog is swept only on doubling or periodically, but then loses every abandoned request. */
    @Test
    void largeLiveBacklogIsSweptOnDoublingOrPeriodically() throws Exception {
        client.disconnect();
        createTwoNodeClient(60_000, new SerializingTranscoder());
        final SocketChannel channel = mock(SocketChannel.class);
        when(channel.isConnected()).thenReturn(true);
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), channel, 128);
        node.connected();
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            request.setHandlingNode(node);
            request.initialize();
            node.addOp(request);
            return null;
        }).when(connection).enqueueOperation(any(), any());
        final var writesField = node.getClass().getDeclaredField("writes");
        writesField.setAccessible(true);
        final var writes = (java.util.Collection<?>) writesField.get(node);
        final var lastSweep = node.getClass().getDeclaredField("lastSweepNanos");
        lastSweep.setAccessible(true);

        for (int i = 0; i < 20; i++) {
            client.asyncPut("live" + i, "v", 0);
        }
        node.copyInputQueue(); // The queue was empty before, so nothing shows yet that the socket is stalled.
        node.copyInputQueue(); // Sweeps, finds 20 live requests, and next sweeps early at 40.

        // Move the last sweep instead of sleeping, so a slow machine cannot reach the periodic sweep.
        lastSweep.setLong(node, System.nanoTime() + TimeUnit.HOURS.toNanos(1));
        for (int i = 0; i < 19; i++) {
            assertTrue(client.asyncPut("early" + i, "v", 0).cancel(false));
            node.copyInputQueue();
        }
        assertEquals(39, writes.size(), "each arrival must not rescan a large live backlog");
        assertTrue(client.asyncPut("doubling", "v", 0).cancel(false));
        node.copyInputQueue();
        assertEquals(20, writes.size(), "a doubled queue must be swept at once");

        lastSweep.setLong(node, System.nanoTime() + TimeUnit.HOURS.toNanos(1));
        assertTrue(client.asyncPut("late", "v", 0).cancel(false));
        node.copyInputQueue();
        assertEquals(21, writes.size());
        lastSweep.setLong(node, System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(100));
        node.copyInputQueue();
        assertEquals(20, writes.size(), "abandoned requests must not wait for the backlog to double");
    }

    @Test
    void anOutageDoesNotAccumulateAbandonedRequestsInTheWriteQueue() throws Exception {
        client.disconnect();
        createTwoNodeClient(60_000, new SerializingTranscoder());
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), mock(SocketChannel.class), 128);
        final List<Operation> requests = new ArrayList<>();
        doAnswer(call -> {
            final Operation request = call.getArgument(1);
            request.setHandlingNode(node);
            request.initialize();
            node.addOp(request);
            requests.add(request);
            return null;
        }).when(connection).enqueueOperation(any(), any());

        final Future<Boolean> cancelled = client.asyncPut("cancelled", "value", 0);
        final Future<Boolean> timedOut = client.asyncPut("timedOut", "value", 0);
        final Future<Boolean> forgotten = client.asyncPut("forgotten", "value", 0);
        final Future<Boolean> aging = client.asyncPut("aging", "value", 0);
        final Future<Boolean> recent = client.asyncPut("recent", "value", 0);
        assertTrue(cancelled.cancel(false));
        assertThrows(TimeoutException.class, () -> timedOut.get(0, TimeUnit.NANOSECONDS));
        age(requests.get(2), 150);
        age(requests.get(3), 90);

        node.copyInputQueue();
        assertSame(requests.get(3), node.getCurrentWriteOp(), "abandoned requests must not wait for the server to return");
        assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, forgotten::get).getCause());
        assertFalse(aging.isDone(), "a caller can still be about to report its own timeout");
        assertFalse(recent.isDone());

        // The driver itself skips the request that expired and sends the live one after reconnecting.
        node.connected();
        node.fillWriteBuffer(false);
        assertTrue(aging.isDone());
        assertSame(requests.get(4), node.getCurrentReadOp());
        assertFalse(node.hasWriteOp());
    }

    @Test
    void anAbandonedPartialWriteDoesNotBlockTheQueueDuringAnOutage() throws Exception {
        final SocketChannel channel = mock(SocketChannel.class);
        final MemcachedNode node = connectionFactory.createMemcachedNode(new InetSocketAddress("127.0.0.1", 11211), channel, 128);
        final StoreOperation partial = operationFactory.store(StoreType.replace, "a", Integer.MAX_VALUE, Integer.MAX_VALUE, new byte[300],
                mock(StoreOperation.Callback.class));
        final Operation queued = operationFactory.get("b", mock(GetOperation.Callback.class));
        for (final Operation request : List.of(partial, queued)) {
            request.initialize();
            node.addOp(request);
        }
        node.copyInputQueue();
        node.connected();
        node.fillWriteBuffer(false);
        assertEquals(OperationState.WRITING, partial.getState());
        node.reconnecting();
        node.setupResend();
        node.copyInputQueue();
        assertSame(partial, node.getCurrentWriteOp(), "a live partial write is still resent");

        partial.cancel();
        node.copyInputQueue();
        assertSame(queued, node.getCurrentWriteOp());
        assertNull(partial.getBuffer());
        node.connected();
        node.fillWriteBuffer(false);
        assertSame(queued, node.removeCurrentReadOp());
        assertFalse(node.hasReadOp());
    }

    private static void age(final Operation operation, final long seconds) throws Exception {
        final var created = BaseOperationImpl.class.getDeclaredField("creationTime");
        created.setAccessible(true);
        created.setLong(operation, System.nanoTime() - TimeUnit.SECONDS.toNanos(seconds));
    }

    // ASCII operation helpers

    private static void expireInQueue(final Operation operation) {
        operation.initialize();
        // Exercise TCPMemcachedNodeImpl's exact queue-expiry callback without a clock race.
        assertTrue(operation.isTimedOut(-1L));
    }

    private static void reply(final Operation operation, final String line) throws Exception {
        operation.initialize();
        operation.writing();
        operation.writeComplete();
        operation.readFromBuffer(ByteBuffer.wrap((line + "\r\n").getBytes(StandardCharsets.UTF_8)));
    }
}
