package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.SpyMemcachedTestSupport.clientWithDelegate;
import static com.landawn.abacus.cache.SpyMemcachedTestSupport.offlineClient;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.LogCapture;

import net.spy.memcached.BroadcastOpFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;
import net.spy.memcached.internal.BulkFuture;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.Operation;

/** Driver futures used by synchronous SpyMemcached calls, including graceful shutdown. */
class SpyMemcachedFutureTest {

    // getBulk and add

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void synchronousBulkFailureAlsoCancelsPendingNodes(final boolean collection) throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection, mock(MemcachedNode.class), mock(MemcachedNode.class));
        final SpyMemcached<Object> client = clientWithDelegate(delegate);
        final AtomicReference<Operation> pending = new AtomicReference<>();
        doAnswer(invocation -> {
            final Map<MemcachedNode, Operation> dispatched = invocation.getArgument(0);
            final List<Operation> operations = List.copyOf(dispatched.values());
            operations.get(0).cancel();
            pending.set(operations.get(1));
            return null;
        }).when(connection).addOperations(any());

        try {
            assertThrows(RuntimeException.class, () -> {
                if (collection) {
                    client.getBulk(List.of("a", "b"));
                } else {
                    client.getBulk("a", "b");
                }
            });
            assertTrue(pending.get().isCancelled(), "The failed read left another node's request queued");
        } finally {
            delegate.shutdown();
        }
    }

    @Test
    void reconnectDoesNotSendAQueuedLeaseWhoseWaitTimedOut() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public FailureMode getFailureMode() {
                return FailureMode.Retry;
            }
        };
        final InetSocketAddress address = new InetSocketAddress("127.0.0.1", 11211);
        try (SocketChannel channel = SocketChannel.open()) {
            final MemcachedNode node = factory.createMemcachedNode(address, channel, factory.getReadBufSize());
            final MemcachedClient delegate = offlineClient(connection);
            try {
                doAnswer(invocation -> {
                    final Operation operation = invocation.getArgument(1);
                    operation.setHandlingNode(node);
                    operation.initialize();
                    node.addOp(operation);
                    return null;
                }).when(connection).enqueueOperation(eq("lease"), any());

                final SpyMemcached<Object> client = clientWithDelegate(delegate);
                final RuntimeException failure = assertThrows(RuntimeException.class, () -> client.add("lease", "holder", 60_000L));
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

    // flushAll

    @ParameterizedTest
    @CsvSource({ "false, false", "true, false", "false, true", "true, true" })
    void abandonedSynchronousFlushCancelsPendingServersEvenIfOneServerAlreadyCancelled(final boolean delayed, final boolean interrupt) throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final AtomicReference<Operation> pending = new AtomicReference<>();
        when(connection.broadcastOperation(any(), any())).thenAnswer(invocation -> {
            // Use the driver's actual flush future. A single cancelled server makes isDone()
            // true even though get() still waits for the other server's callback.
            final BroadcastOpFactory factory = invocation.getArgument(0);
            final CountDownLatch replies = new CountDownLatch(2);
            factory.newOp(mock(MemcachedNode.class), replies).cancel();
            pending.set(factory.newOp(mock(MemcachedNode.class), replies));
            if (interrupt) {
                Thread.currentThread().interrupt();
            }
            return replies;
        });

        try {
            final RuntimeException failure = assertThrows(RuntimeException.class, () -> {
                if (delayed) {
                    cache.flushAll(1_000L);
                } else {
                    cache.flushAll();
                }
            });
            assertEquals(interrupt, Thread.interrupted());
            assertTrue(interrupt ? failure.getCause() instanceof InterruptedException : failure.getCause() instanceof TimeoutException);
            assertTrue(pending.get().isCancelled(), "An abandoned flush must not remain queued for a later connection");
        } finally {
            Thread.interrupted();
            delegate.shutdown();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousFlushThatCompletedDuringTimeoutCleanupIsLeftAlone() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> flush = mock(OperationFuture.class);
        final TimeoutException timeout = new TimeoutException("late flush reply");
        when(delegate.flush()).thenReturn(flush);
        when(flush.get(25L, TimeUnit.MILLISECONDS)).thenThrow(timeout);
        // All replies arrived between the wait expiring and the cancellation check.
        when(flush.isDone()).thenReturn(true);
        when(flush.isCancelled()).thenReturn(false);

        assertSame(timeout, assertThrows(RuntimeException.class, cache::flushAll).getCause());
        verify(flush, never()).cancel(anyBoolean());
    }

    // disconnect

    /** The delegate starts its timed response wait only after synchronous queue admission finishes. */
    @Test
    void gracefulDisconnectTimeoutDoesNotBoundQueueAdmission() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final NodeLocator locator = mock(NodeLocator.class);
        when(connection.getLocator()).thenReturn(locator);
        when(locator.getAll()).thenReturn(List.of());

        final CountDownLatch broadcastStarted = new CountDownLatch(1);
        final CountDownLatch releaseBroadcast = new CountDownLatch(1);
        when(connection.broadcastOperation(any(), any())).thenAnswer(invocation -> {
            broadcastStarted.countDown();
            if (!releaseBroadcast.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Test did not release the queue-admission gate");
            }
            return new CountDownLatch(0);
        });

        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public MemcachedConnection createConnection(final List<InetSocketAddress> addresses) {
                return connection; // No selector, socket, or network thread is created.
            }
        };
        final MemcachedClient delegate = new MemcachedClient(factory, List.of(new InetSocketAddress("127.0.0.1", 11211)));
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final FutureTask<Void> shutdown = new FutureTask<>(() -> {
            cache.disconnect(1);
            return null;
        });
        final Thread worker = Thread.ofPlatform().daemon(true).unstarted(shutdown);

        try {
            worker.start();
            assertTrue(broadcastStarted.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> shutdown.get(50, TimeUnit.MILLISECONDS),
                    "The 1 ms response timeout cannot expire while queue admission is still blocked");
            verify(connection, never()).shutdown();

            releaseBroadcast.countDown();
            shutdown.get(5, TimeUnit.SECONDS);
            verify(connection).shutdown();
        } finally {
            releaseBroadcast.countDown();
            worker.join(5_000);
            if (worker.isAlive()) {
                worker.interrupt();
                worker.join(5_000);
            }
            delegate.shutdown();
        }

        assertFalse(worker.isAlive(), "The shutdown probe must leave no worker running");
    }

    /**
     * A graceful disconnect first enqueues a no-op through the node's real {@code addOp}, which
     * refuses an interrupted caller with the same cause-less {@code IllegalStateException} as a
     * cache operation. That refusal must carry an {@link InterruptedException} cause like every
     * other dispatch, keep the interrupt status, and still leave the client terminally shut down.
     */
    @Test
    void interruptedGracefulDisconnectRefusalCarriesInterruptedExceptionCause() throws Exception {
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            private final MemcachedConnection connection = mock(MemcachedConnection.class);

            @Override
            public MemcachedConnection createConnection(final List<InetSocketAddress> addresses) {
                return connection; // No selector, socket connect, or network thread is created.
            }
        };
        final InetSocketAddress address = new InetSocketAddress("127.0.0.1", 11211);
        final MemcachedConnection connection = factory.createConnection(List.of(address));
        final NodeLocator locator = mock(NodeLocator.class);

        try (SocketChannel channel = SocketChannel.open()) {
            // A real ASCII node: its addOp is spymemcached's actual queue-admission path.
            final MemcachedNode node = factory.createMemcachedNode(address, channel, factory.getReadBufSize());
            when(connection.getLocator()).thenReturn(locator);
            when(locator.getAll()).thenReturn(List.of(node));
            when(connection.broadcastOperation(any(), any())).thenAnswer(invocation -> {
                final CountDownLatch latch = new CountDownLatch(1);
                node.addOp(invocation.<BroadcastOpFactory> getArgument(0).newOp(node, latch));
                return latch;
            });

            final MemcachedClient delegate = new MemcachedClient(factory, List.of(address));
            final SpyMemcached<Object> cache = clientWithDelegate(delegate);
            final IllegalStateException refusal;

            Thread.currentThread().interrupt();

            try {
                refusal = assertThrows(IllegalStateException.class, () -> cache.disconnect(1_000L));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }

            assertTrue(refusal.getMessage().startsWith(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX), refusal.getMessage());
            assertTrue(refusal.getCause() instanceof InterruptedException, "the graceful no-op enqueue was dispatched without the tagging wrapper");
            verify(connection).shutdown(); // The delegate still ran its terminal shutdown sequence.

            cache.disconnect(1_000L);
            verify(connection, times(1)).broadcastOperation(any(), any());
            assertThrows(IllegalStateException.class, () -> cache.get("k"));
            // The timeout is validated on every call, even after shutdown.
            assertThrows(IllegalArgumentException.class, () -> cache.disconnect(-1L));
        }
    }

    // resultOf and execution failures

    @Test
    void resultOfRejectsNullFutureWithIllegalArgumentException() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        assertThrows(IllegalArgumentException.class, () -> cache.resultOf(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void executionFailureFromAnotherThreadDoesNotInterruptWaitingThread() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final Future<String> delegate = mock(Future.class);
        final InterruptedException workerInterruption = new InterruptedException("asynchronous worker interrupted");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(workerInterruption));

        try {
            final RuntimeException error = assertThrows(RuntimeException.class, () -> cache.resultOf(delegate));
            assertSame(workerInterruption, error.getCause());
            assertFalse(Thread.currentThread().isInterrupted(), "A worker failure must not cancel the waiting thread");
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void executionFailuresPreserveRuntimeIdentityAndWrapErrors() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));

        for (final RuntimeException failure : List.of(new IllegalStateException("worker failed"), new CancellationException("operation cancelled"))) {
            final Future<String> delegate = mock(Future.class);
            when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(failure));
            assertSame(failure, assertThrows(RuntimeException.class, () -> cache.resultOf(delegate)));
        }

        final Future<String> delegate = mock(Future.class);
        final AssertionError failure = new AssertionError("asynchronous worker error");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(failure));
        assertSame(failure, assertThrows(RuntimeException.class, () -> cache.resultOf(delegate)).getCause());
    }

    // resultOf and cancellation after a failed wait

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void synchronousBulkReadPreservesCleanupFailureAfterUnwrapping(final boolean checkingDone) throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final RuntimeException readFailure = new IllegalStateException("node failed");
        final RuntimeException cleanupFailure = new RejectedExecutionException("shutting down");
        when(bulk.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(readFailure));
        if (checkingDone) {
            when(bulk.isDone()).thenThrow(cleanupFailure);
        } else {
            when(bulk.cancel(true)).thenThrow(cleanupFailure);
        }

        assertSame(readFailure, assertThrows(RuntimeException.class, () -> cache.resultOf(bulk)));
        assertEquals(List.of(cleanupFailure), List.of(readFailure.getSuppressed()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousBulkCleanupSkipsCompletedReadsAndAvoidsSelfSuppression() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final RuntimeException failure = new IllegalStateException("disconnected");
        when(bulk.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(failure));
        when(bulk.isDone()).thenReturn(true, false);
        when(bulk.cancel(true)).thenThrow(failure);

        assertSame(failure, assertThrows(RuntimeException.class, () -> cache.resultOf(bulk)));
        verify(bulk, never()).cancel(anyBoolean());
        assertSame(failure, assertThrows(RuntimeException.class, () -> cache.resultOf(bulk)));
        verify(bulk).cancel(true);
        assertEquals(0, failure.getSuppressed().length);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void synchronousInterruptionSurvivesCancellationFailure(final boolean callbackError) throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final Future<String> delegate = mock(Future.class);
        final InterruptedException interruption = new InterruptedException("caller interrupted");
        final Throwable cancellationFailure = callbackError ? new AssertionError("callback failed")
                : new RejectedExecutionException("listener executor has shut down");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(interruption);
        when(delegate.cancel(true)).thenAnswer(call -> {
            Thread.interrupted(); // Simulate a cleanup callback consuming a previously restored status.
            throw cancellationFailure;
        });

        try {
            final RuntimeException error = assertThrows(RuntimeException.class, () -> cache.resultOf(delegate));
            assertSame(interruption, error.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(1, interruption.getSuppressed().length);
            assertSame(cancellationFailure, interruption.getSuppressed()[0]);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void synchronousTimeoutRetainsOriginalFailureWhenCancellationThrows() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final Future<String> delegate = mock(Future.class);
        final TimeoutException timeout = new TimeoutException("server did not respond");
        final RejectedExecutionException cancellationFailure = new RejectedExecutionException("listener executor has shut down");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(timeout);
        when(delegate.cancel(true)).thenThrow(cancellationFailure);

        final RuntimeException error = assertThrows(RuntimeException.class, () -> cache.resultOf(delegate));
        assertSame(timeout, error.getCause());
        assertEquals(1, timeout.getSuppressed().length);
        assertSame(cancellationFailure, timeout.getSuppressed()[0]);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @ResourceLock(LogCapture.RESOURCE)
    void timeoutAndInterruptionProduceDiagnosticsAndCancelTheRequest(final boolean interrupted) throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final Future<String> operation = mock(Future.class);
        final Exception failure = interrupted ? new InterruptedException("cancelled by caller") : new TimeoutException("server silent");
        when(operation.get(25, TimeUnit.MILLISECONDS)).thenThrow(failure);
        try (LogCapture logs = new LogCapture(SpyMemcached.class, Level.WARN)) {
            final RuntimeException thrown = assertThrows(RuntimeException.class, () -> cache.resultOf(operation));
            assertSame(failure, thrown.getCause());
            assertEquals(interrupted, Thread.currentThread().isInterrupted());
            verify(operation).cancel(true);
            assertTrue(logs.messages().stream().anyMatch(message -> message.contains(interrupted ? "interrupted" : "Timed out")));
        } finally {
            Thread.interrupted();
            cache.disconnect();
        }
    }
}
