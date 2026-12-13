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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.AbstractCollection;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import net.spy.memcached.BroadcastOpFactory;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;
import net.spy.memcached.OperationFactory;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.DeleteOperation;
import net.spy.memcached.ops.KeyedOperation;
import net.spy.memcached.ops.Mutator;
import net.spy.memcached.ops.Operation;
import net.spy.memcached.ops.OperationCallback;
import net.spy.memcached.ops.OperationException;
import net.spy.memcached.ops.StatusCode;
import net.spy.memcached.ops.StoreOperation;
import net.spy.memcached.ops.StoreType;
import net.spy.memcached.transcoders.SerializingTranscoder;

/** Exercises the real ASCII operations, callbacks and futures without starting an I/O thread. */
class SpyMemcachedBatchTest {
    private final MemcachedNode a = mock(MemcachedNode.class);
    private final MemcachedNode b = mock(MemcachedNode.class);
    private MemcachedConnection connection;
    private OperationFactory operationFactory;
    private SpyMemcached<Object> client;
    private Future<?> synchronousRequest;

    @BeforeEach
    void createTwoNodeClient() {
        createTwoNodeClient(DistributedCacheClient.DEFAULT_TIMEOUT);
    }

    private void createTwoNodeClient(final long timeout) {
        try (MockedConstruction<MemcachedConnection> connections = mockConstruction(MemcachedConnection.class,
                (mock, context) -> operationFactory = (OperationFactory) context.arguments().getLast())) {
            client = new SpyMemcached<>("127.0.0.1:11211,127.0.0.1:11212", timeout) {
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
    void replacementWithStockTranscoderFlagsAlsoFits() {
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
    @ValueSource(booleans = { true, false })
    void lateReconnectCancellationPreservesTheOriginalFlushReply(final boolean accepted) throws Exception {
        when(connection.broadcastOperation(any(), any())).thenAnswer(call -> {
            final BroadcastOpFactory factory = call.getArgument(0);
            final CountDownLatch latch = new CountDownLatch(2);
            final Operation first = factory.newOp(a, latch);
            reply(first, accepted ? "OK" : "NOT_STORED");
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
    @ValueSource(strings = { "cancel", "cancel-reused", "cancel-error", "enqueue", "enqueue-reused", "enqueue-error" })
    void flushTriesEveryCancellationAndKeepsTheOriginalFailure(final String scenario) {
        final boolean enqueueFailed = scenario.startsWith("enqueue");
        final boolean reuse = scenario.endsWith("-reused");
        final RuntimeException rejection = new UnsupportedOperationException("dispatch rejected");
        final Throwable first = scenario.endsWith("-error") ? new AssertionError("first cleanup failed")
                : reuse ? rejection : new IllegalStateException("first cleanup failed");
        final RuntimeException second = reuse ? rejection : new IllegalArgumentException("second cleanup failed");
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
            assertEquals(reuse ? List.of() : List.of(first, second), List.of(rejection.getSuppressed()));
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
