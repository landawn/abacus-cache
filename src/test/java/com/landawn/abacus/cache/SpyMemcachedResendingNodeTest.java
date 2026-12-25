/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.SpyMemcachedTestSupport.clientWithDelegate;
import static com.landawn.abacus.cache.SpyMemcachedTestSupport.offlineClient;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.OperationFactory;
import net.spy.memcached.ops.GetOperation;
import net.spy.memcached.ops.Operation;
import net.spy.memcached.ops.OperationException;
import net.spy.memcached.ops.OperationState;
import net.spy.memcached.ops.StoreOperation;
import net.spy.memcached.ops.StoreType;
import net.spy.memcached.protocol.BaseOperationImpl;
import net.spy.memcached.transcoders.SerializingTranscoder;
import net.spy.memcached.transcoders.Transcoder;

/** Exercises ResendingNode partial-write replay, reconnect queues, and outage sweeps without an I/O thread. */
class SpyMemcachedResendingNodeTest {

    private static final InetSocketAddress NODE_ADDRESS = new InetSocketAddress("127.0.0.1", 11211);

    private MemcachedConnection connection;
    private ConnectionFactory connectionFactory;
    private OperationFactory operationFactory;
    private SpyMemcached<Object> client;

    @BeforeEach
    void setUp() {
        createClient(DistributedCacheClient.DEFAULT_TIMEOUT, null, DefaultConnectionFactory.DEFAULT_FAILURE_MODE);
    }

    @AfterEach
    void tearDown() {
        client.disconnect();
    }

    private void recreateClient(final long timeout, final Transcoder<Object> transcoder) {
        recreateClient(timeout, transcoder, DefaultConnectionFactory.DEFAULT_FAILURE_MODE);
    }

    private void recreateClient(final long timeout, final Transcoder<Object> transcoder, final FailureMode failureMode) {
        client.disconnect();
        createClient(timeout, transcoder, failureMode);
    }

    private void createClient(final long timeout, final Transcoder<Object> transcoder, final FailureMode failureMode) {
        try (MockedConstruction<MemcachedConnection> connections = mockConstruction(MemcachedConnection.class, (mock, context) -> {
            connectionFactory = (ConnectionFactory) context.arguments().get(1);
            operationFactory = (OperationFactory) context.arguments().getLast();
        })) {
            client = new SpyMemcached<>("127.0.0.1:11211,127.0.0.1:11212", timeout, failureMode, transcoder);
            connection = connections.constructed().getFirst();
        }
    }

    private MemcachedNode createNode(final SocketChannel channel, final int bufferSize) {
        return connectionFactory.createMemcachedNode(NODE_ADDRESS, channel, bufferSize);
    }

    // Resending partially written and queued requests

    @ParameterizedTest
    @CsvSource({ "partial,reply", "boundary,reply", "replace,reply", "partial,cancel", "boundary,timeout", "replace,cancel", "partial,expired",
            "boundary,expired", "replace,expired", "partial,SERVER_ERROR object too large for cache", "partial,CLIENT_ERROR rejected", "partial,ERROR",
            "replace,SERVER_ERROR object too large for cache", "replace,CLIENT_ERROR rejected", "replace,ERROR" })
    void reconnectKeepsAPartialWritePairedWithItsOwnReply(final String position, final String outcome) throws Exception {
        recreateClient(60_000, new SerializingTranscoder());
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
        final MemcachedNode node = createNode(channel, capacity);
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

    @Test
    void reconnectDoesNotSendAQueuedLeaseWhoseWaitTimedOut() throws Exception {
        final MemcachedConnection localConnection = mock(MemcachedConnection.class);
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public FailureMode getFailureMode() {
                return FailureMode.Retry;
            }
        };
        try (SocketChannel channel = SocketChannel.open()) {
            final MemcachedNode node = factory.createMemcachedNode(NODE_ADDRESS, channel, factory.getReadBufSize());
            final MemcachedClient delegate = offlineClient(localConnection);
            try {
                doAnswer(invocation -> {
                    final Operation operation = invocation.getArgument(1);
                    operation.setHandlingNode(node);
                    operation.initialize();
                    node.addOp(operation);
                    return null;
                }).when(localConnection).enqueueOperation(eq("lease"), any());

                final SpyMemcached<Object> localClient = clientWithDelegate(delegate);
                final RuntimeException failure = assertThrows(RuntimeException.class, () -> localClient.add("lease", "holder", 60_000L));
                assertInstanceOf(TimeoutException.class, failure.getCause());

                // Retry keeps the input queue across a reconnect. Exercise the real ASCII
                // node's write path to check that this abandoned add produces no wire bytes.
                node.setupResend();
                node.copyInputQueue();
                assertTrue(node.getCurrentWriteOp().isTimedOut());
                assertFalse(node.getCurrentWriteOp().isCancelled(), "the timeout already ran the completion callbacks");
                node.fillWriteBuffer(false);
                assertFalse(node.getWbuf().hasRemaining());
                assertFalse(node.hasWriteOp());
            } finally {
                delegate.shutdown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void reconnectRegistersAnUnstartedRequestJustOnce(final boolean startEmpty) {
        final MemcachedNode node = createNode(mock(SocketChannel.class), 128);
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

    @Test
    void erroredPartialWriteStillInWritingStateIsDiscardedOnSetupResend() {
        final MemcachedNode node = createNode(mock(SocketChannel.class), 128);
        final Operation partial = mock(Operation.class);
        when(partial.getState()).thenReturn(OperationState.WRITING);
        when(partial.getBuffer()).thenReturn(ByteBuffer.allocate(32).mark());
        when(partial.hasErrored()).thenReturn(true);

        node.addOp(partial);
        node.copyInputQueue();
        assertSame(partial, node.getCurrentWriteOp());

        node.reconnecting();
        node.setupResend();
        assertFalse(node.hasWriteOp());
        assertFalse(node.hasReadOp());
    }

    /**
     * In Redistribute mode MemcachedConnection.queueReconnect takes the unsent requests from the node and adds
     * each back to the same node. It runs on the I/O thread, the only thread that can make room in the queue.
     */
    @Test
    void connectionLossKeepsUnsentRequestsInOrderEvenIfCallersRefillTheQueue() {
        final MemcachedNode node = createNode(mock(SocketChannel.class), 128);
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
        recreateClient(DistributedCacheClient.DEFAULT_TIMEOUT, null, FailureMode.Cancel);
        final MemcachedNode node = createNode(mock(SocketChannel.class), 128);
        final GetOperation.Callback callback = mock(GetOperation.Callback.class);
        final List<Operation> requests = List.of(enqueueGet(node, callback), enqueueGet(node, callback));
        node.reconnecting();
        node.setupResend();
        assertEquals(requests, List.copyOf(node.destroyInputQueue()));
        node.copyInputQueue();
        assertFalse(node.hasWriteOp());
    }

    // Write queue cleanup during an outage

    @ParameterizedTest
    @CsvSource({ "true,false", "true,true", "false,false", "false,true" })
    void stalledSocketDropsAbandonedWritesWithoutTruncatingTheCurrentFrame(final boolean partialFrame, final boolean cancelFirst) throws Exception {
        recreateClient(60_000, new SerializingTranscoder());
        final SocketChannel channel = mock(SocketChannel.class);
        when(channel.isConnected()).thenReturn(true);
        final MemcachedNode node = createNode(channel, 128);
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
        assertEquals(partialFrame ? List.of(firstOp, live) : List.of(live), List.copyOf((Collection<?>) writes.get(node)));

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
        recreateClient(60_000, new SerializingTranscoder());
        final SocketChannel channel = mock(SocketChannel.class);
        when(channel.isConnected()).thenReturn(true);
        final MemcachedNode node = createNode(channel, 128);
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
        final var writes = (Collection<?>) writesField.get(node);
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
        recreateClient(60_000, new SerializingTranscoder());
        final MemcachedNode node = createNode(mock(SocketChannel.class), 128);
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
        final MemcachedNode node = createNode(channel, 128);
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

    @Test
    void activeNodeWithBufferedBytesAndEmptyWriteQueueResetsSweepThreshold() throws Exception {
        final SocketChannel channel = mock(SocketChannel.class);
        when(channel.isConnected()).thenReturn(true);
        final MemcachedNode node = createNode(channel, 128);
        node.connected();

        final Operation request = enqueueGet(node, mock(GetOperation.Callback.class));
        node.copyInputQueue();
        node.fillWriteBuffer(false);
        assertEquals(0, node.writeSome());
        assertTrue(node.getBytesRemainingToWrite() > 0);
        assertFalse(node.hasWriteOp());

        final var nextSweepSize = node.getClass().getDeclaredField("nextSweepSize");
        nextSweepSize.setAccessible(true);
        nextSweepSize.setInt(node, 64);

        node.copyInputQueue();
        assertEquals(0, nextSweepSize.getInt(node));
        assertSame(request, node.getCurrentReadOp());
    }

    private Operation enqueueGet(final MemcachedNode node, final GetOperation.Callback callback) {
        final Operation request = operationFactory.get("a", callback);
        request.setHandlingNode(node);
        request.initialize();
        node.addOp(request);
        return request;
    }

    private static void age(final Operation operation, final long seconds) throws Exception {
        final var created = BaseOperationImpl.class.getDeclaredField("creationTime");
        created.setAccessible(true);
        created.setLong(operation, System.nanoTime() - TimeUnit.SECONDS.toNanos(seconds));
    }
}
