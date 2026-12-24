package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.SpyMemcachedTestSupport.clientWithDelegate;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.LogCapture;
import com.landawn.abacus.util.ContinuableFuture;

import net.spy.memcached.BroadcastOpFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;
import net.spy.memcached.internal.BulkFuture;
import net.spy.memcached.internal.GetFuture;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.Operation;

/** Service-free regression coverage for future handling and pre-dispatch validation. */

class SpyMemcachedFutureTest {

    // Future contracts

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

    @Test
    @SuppressWarnings("unchecked")
    void asyncFlushAllCancelsDelegateWhenGetTimesOut() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> flushOp = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        final RejectedExecutionException cancelFailure = new RejectedExecutionException("listener executor shut down");
        when(flushOp.get()).thenThrow(timeoutFailure);
        when(flushOp.cancel(true)).thenReturn(true).thenThrow(cancelFailure);
        when(delegate.flush()).thenReturn(flushOp);
        when(delegate.flush(5)).thenReturn(flushOp);

        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final RuntimeException immediateError = assertThrows(RuntimeException.class, () -> cache.asyncFlushAll().get());
        assertSame(timeoutFailure, immediateError);
        // Second call verifies a cancellation failure is suppressed onto the timeout exception rather than masking it.
        final RuntimeException delayedError = assertThrows(RuntimeException.class, () -> cache.asyncFlushAll(5_000L).get());
        assertSame(timeoutFailure, delayedError);
        assertEquals(1, timeoutFailure.getSuppressed().length);
        assertSame(cancelFailure, timeoutFailure.getSuppressed()[0]);
        verify(flushOp, times(2)).cancel(true);

        // Non-timeout RuntimeException from get() and caller-timed get(timeout, unit) must NOT cancel the delegate.
        final net.spy.memcached.internal.OperationFuture<Boolean> otherOp = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException nonTimeout = new IllegalStateException("unexpected state");
        when(otherOp.get()).thenThrow(nonTimeout);
        when(otherOp.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("caller timeout"));
        when(delegate.flush()).thenReturn(otherOp);

        assertSame(nonTimeout, assertThrows(RuntimeException.class, () -> cache.asyncFlushAll().get()));
        assertThrows(TimeoutException.class, () -> cache.asyncFlushAll().get(10L, TimeUnit.MILLISECONDS));
        verify(otherOp, never()).cancel(true);
        verify(otherOp, never()).cancel(false);

        // Unsent queue timeout (delegate returns false or null while delegate.isDone() stays false):
        // FlushFuture must normalize null -> false and mark itself done.
        final net.spy.memcached.internal.OperationFuture<Boolean> unsentOp = mock(net.spy.memcached.internal.OperationFuture.class);
        when(unsentOp.get()).thenReturn(null);
        when(unsentOp.get(anyLong(), any(TimeUnit.class))).thenReturn(null);
        when(unsentOp.isDone()).thenReturn(false);
        when(delegate.flush()).thenReturn(unsentOp);

        final Future<Boolean> f1 = cache.asyncFlushAll();
        assertFalse(f1.isDone());
        assertEquals(Boolean.FALSE, f1.get());
        assertTrue(f1.isDone());

        final Future<Boolean> f2 = cache.asyncFlushAll();
        assertEquals(Boolean.FALSE, f2.get(5L, TimeUnit.SECONDS));
        assertTrue(f2.isDone());
    }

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

    /**
     * Regression: FlushFuture remembered only THAT it had completed, so every later get() waited on
     * the delegate again and could change its answer: {@code false}, {@code isDone() == true}, then
     * {@code true}. A completed future must report its first outcome on every get.
     */
    @Test
    @SuppressWarnings("unchecked")
    void completedFlushFutureReportsItsFirstOutcomeOnEveryGet() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);

        final net.spy.memcached.internal.OperationFuture<Boolean> unsentThenDone = mock(net.spy.memcached.internal.OperationFuture.class);
        when(unsentThenDone.get()).thenReturn(null, true);
        when(unsentThenDone.get(anyLong(), any(TimeUnit.class))).thenReturn(true);
        when(unsentThenDone.isDone()).thenReturn(false);
        when(delegate.flush()).thenReturn(unsentThenDone);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertEquals(Boolean.FALSE, flush.get());
        assertTrue(flush.isDone());
        assertEquals(Boolean.FALSE, flush.get());
        assertEquals(Boolean.FALSE, flush.get(5L, TimeUnit.MILLISECONDS));
        verify(unsentThenDone, times(1)).get();
        verify(unsentThenDone, never()).get(anyLong(), any(TimeUnit.class));
        assertFalse(flush.cancel(true), "a completed future cannot be cancelled");
        assertFalse(flush.isCancelled());
        verify(unsentThenDone, never()).cancel(true);

        // A timeout whose cancellation does not take effect is an outcome too: the call that timed out
        // sees the timeout, and later gets report it as a failure without waiting again.
        final net.spy.memcached.internal.OperationFuture<Boolean> timesOut = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        when(timesOut.get()).thenThrow(timeoutFailure).thenReturn(true);
        when(timesOut.cancel(true)).thenReturn(false);
        when(delegate.flush()).thenReturn(timesOut);

        final Future<Boolean> timedOut = cache.asyncFlushAll();
        assertSame(timeoutFailure, assertThrows(RuntimeException.class, timedOut::get));
        assertTrue(timedOut.isDone());
        assertFalse(timedOut.isCancelled());
        assertSame(timeoutFailure, assertThrows(ExecutionException.class, timedOut::get).getCause());
        assertSame(timeoutFailure, assertThrows(ExecutionException.class, () -> timedOut.get(5L, TimeUnit.MILLISECONDS)).getCause());
        // Regression: Future.state() only maps an ExecutionException to FAILED; the rethrown bare
        // timeout made it throw instead.
        assertEquals(Future.State.FAILED, timedOut.state());
        assertSame(timeoutFailure, timedOut.exceptionNow());
        verify(timesOut, times(1)).get();
        verify(timesOut, times(1)).cancel(true);

        // A cancelled flush reports the cancellation on every get.
        final net.spy.memcached.internal.OperationFuture<Boolean> cancellable = mock(net.spy.memcached.internal.OperationFuture.class);
        when(cancellable.cancel(false)).thenReturn(true);
        when(delegate.flush()).thenReturn(cancellable);

        final Future<Boolean> cancelled = cache.asyncFlushAll();
        assertTrue(cancelled.cancel(false));
        assertTrue(cancelled.isCancelled());
        assertTrue(cancelled.isDone());
        assertThrows(CancellationException.class, cancelled::get);
        assertThrows(CancellationException.class, () -> cancelled.get(5L, TimeUnit.MILLISECONDS));
        verify(cancellable, never()).get();
    }

    /**
     * Regression: spymemcached's {@code OperationFuture.get} reports a flush cancelled while the
     * caller waits as {@code ExecutionException(CancellationException)}. FlushFuture recorded that
     * wrapper, so isCancelled() turned from true to false after the first get, and get threw the
     * wrapper instead of a CancellationException.
     */
    @Test
    @SuppressWarnings("unchecked")
    void flushCancelledWhileWaitingStaysCancelledAcrossGets() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);

        final net.spy.memcached.internal.OperationFuture<Boolean> cancelledOp = mock(net.spy.memcached.internal.OperationFuture.class);
        final CancellationException cancellation = new CancellationException("Cancelled");
        when(cancelledOp.get()).thenThrow(new ExecutionException(cancellation)); // not yet cancelled when get() starts
        when(delegate.flush()).thenReturn(cancelledOp);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertSame(cancellation, assertThrows(CancellationException.class, flush::get));
        assertTrue(flush.isCancelled(), "a cancelled flush must stay cancelled after get()");
        assertTrue(flush.isDone());
        assertSame(cancellation, assertThrows(CancellationException.class, flush::get));
        assertSame(cancellation, assertThrows(CancellationException.class, () -> flush.get(5L, TimeUnit.MILLISECONDS)));
        verify(cancelledOp, times(1)).get();

        // The caller-timed get takes the same path.
        final net.spy.memcached.internal.OperationFuture<Boolean> timedOp = mock(net.spy.memcached.internal.OperationFuture.class);
        final CancellationException timedCancellation = new CancellationException("Cancelled");
        when(timedOp.get(anyLong(), any(TimeUnit.class))).thenThrow(new ExecutionException(timedCancellation));
        when(delegate.flush()).thenReturn(timedOp);

        final Future<Boolean> timedFlush = cache.asyncFlushAll();
        assertSame(timedCancellation, assertThrows(CancellationException.class, () -> timedFlush.get(5L, TimeUnit.SECONDS)));
        assertTrue(timedFlush.isCancelled());
        assertSame(timedCancellation, assertThrows(CancellationException.class, timedFlush::get));
        verify(timedOp, never()).get();

        // Any other execution failure is still reported as an ExecutionException.
        final net.spy.memcached.internal.OperationFuture<Boolean> failedOp = mock(net.spy.memcached.internal.OperationFuture.class);
        final ExecutionException failure = new ExecutionException(new IllegalStateException("server error"));
        when(failedOp.get()).thenThrow(failure);
        when(delegate.flush()).thenReturn(failedOp);

        final Future<Boolean> failedFlush = cache.asyncFlushAll();
        assertSame(failure, assertThrows(ExecutionException.class, failedFlush::get));
        assertFalse(failedFlush.isCancelled());
        assertSame(failure, assertThrows(ExecutionException.class, failedFlush::get));
    }

    /**
     * Regressions: get() must agree with isCancelled(), as the {@link Future} contract requires.
     * <ul>
     * <li>A flush the delegate already reports cancelled (one node's operation of a multi-node flush)
     * waited out the operation timeout and then threw that timeout; it now throws
     * CancellationException at once.</li>
     * <li>After the no-argument get() timed out and cancelled the flush, isCancelled() answered
     * false (contradicting asyncFlushAll's documented "marking the future cancelled/done"), and once
     * that was fixed, every later get still rethrew the timeout. The timed-out call itself still
     * throws the timeout; later calls throw a CancellationException caused by it.</li>
     * </ul>
     */
    @Test
    @SuppressWarnings("unchecked")
    void cancelledFlushGetAgreesWithIsCancelled() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);

        // Multi-node: one node's operation is cancelled, another is still pending.
        final net.spy.memcached.internal.OperationFuture<Boolean> partlyCancelled = mock(net.spy.memcached.internal.OperationFuture.class);
        when(partlyCancelled.isCancelled()).thenReturn(true);
        when(partlyCancelled.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("caller timeout"));
        when(partlyCancelled.get()).thenThrow(new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out")));
        when(delegate.flush()).thenReturn(partlyCancelled);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertTrue(flush.isCancelled());
        assertThrows(CancellationException.class, () -> flush.get(5L, TimeUnit.MILLISECONDS));
        assertThrows(CancellationException.class, flush::get);
        assertTrue(flush.isCancelled());
        assertTrue(flush.isDone());
        verify(partlyCancelled, never()).get();
        verify(partlyCancelled, never()).get(anyLong(), any(TimeUnit.class));

        // Single node: the timeout's own cancellation marks the future cancelled, as documented. An
        // operation already written makes spymemcached's cancel return false, yet marks it cancelled.
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final net.spy.memcached.internal.OperationFuture<Boolean> pending = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException singleTimeout = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        when(pending.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(pending.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            return false;
        });
        when(pending.get()).thenThrow(singleTimeout);
        when(delegate.flush()).thenReturn(pending);

        final Future<Boolean> single = cache.asyncFlushAll();
        assertFalse(single.isCancelled());
        assertSame(singleTimeout, assertThrows(RuntimeException.class, single::get), "the timed-out call itself sees the timeout");
        assertTrue(single.isCancelled(), "the timeout cancelled the flush");
        assertTrue(single.isDone());
        assertSame(singleTimeout, assertThrows(CancellationException.class, single::get).getCause());
        assertSame(singleTimeout, assertThrows(CancellationException.class, () -> single.get(5L, TimeUnit.MILLISECONDS)).getCause());
        verify(pending, times(1)).get();

        // A flush that completed with a result is never reported cancelled, even if its delegate's
        // operations are cancelled afterwards.
        final java.util.concurrent.atomic.AtomicBoolean cancelledLater = new java.util.concurrent.atomic.AtomicBoolean();
        final net.spy.memcached.internal.OperationFuture<Boolean> completed = mock(net.spy.memcached.internal.OperationFuture.class);
        when(completed.get()).thenReturn(true);
        when(completed.isCancelled()).thenAnswer(invocation -> cancelledLater.get());
        when(delegate.flush()).thenReturn(completed);

        final Future<Boolean> done = cache.asyncFlushAll();
        assertEquals(Boolean.TRUE, done.get());
        cancelledLater.set(true);
        assertFalse(done.isCancelled());
        assertEquals(Boolean.TRUE, done.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void cancellationProbeSeesAFlushCancellationRecordedDuringTheProbe() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> operation = mock(OperationFuture.class);
        when(client.flush()).thenReturn(operation);
        when(operation.cancel(true)).thenReturn(true);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        final AtomicBoolean firstProbe = new AtomicBoolean(true);
        when(operation.isCancelled()).thenAnswer(invocation -> {
            if (firstProbe.getAndSet(false)) {
                // The explicit cancellation wins while the observer is inside the driver.
                assertTrue(flush.cancel(true));
                return true;
            }
            return false;
        });

        assertTrue(flush.isCancelled());
        assertEquals(Future.State.CANCELLED, flush.state());
        assertThrows(CancellationException.class, flush::get);
        verify(operation).cancel(true);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void cancellationProbeCannotOverrideAFlushReplyRecordedDuringTheProbe(final boolean poll) throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> operation = mock(OperationFuture.class);
        when(client.flush()).thenReturn(operation);
        when(operation.get()).thenReturn(true);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        final AtomicBoolean firstProbe = new AtomicBoolean(true);
        when(operation.isCancelled()).thenAnswer(invocation -> {
            if (firstProbe.getAndSet(false)) {
                // A reader records the successful result while the observer waits for a node's monitor.
                assertEquals(Boolean.TRUE, flush.get());
                return true; // the driver then discards the node
            }
            return false;
        });

        if (poll) {
            assertTrue(flush.get(0, TimeUnit.NANOSECONDS));
        }
        assertFalse(flush.isCancelled());
        assertEquals(Future.State.SUCCESS, flush.state());
        assertEquals(Boolean.TRUE, flush.get());
    }

    /**
     * Regression: a caller-timed get checked for cancellation only before waiting. When one node's
     * operation was cancelled during the wait, spymemcached's latch still waited for the other node, so
     * the waiter ran to its deadline and threw TimeoutException although the flush was cancelled
     * (another caller already got CancellationException). The timeout is now rechecked.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timedWaitEndingAfterACancellationThrowsCancellation() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final java.util.concurrent.atomic.AtomicBoolean nodeCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch waiting = new CountDownLatch(1);
        final CountDownLatch deadline = new CountDownLatch(1);
        when(op.isCancelled()).thenAnswer(invocation -> nodeCancelled.get());
        when(op.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            waiting.countDown();
            assertTrue(deadline.await(5, TimeUnit.SECONDS));
            throw new TimeoutException("caller timeout");
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> waiter = new FutureTask<>(() -> {
            try {
                flush.get(5L, TimeUnit.SECONDS);
                return null;
            } catch (final Throwable failure) {
                return failure;
            }
        });
        final Thread waiterThread = Thread.ofPlatform().daemon(true).start(waiter);

        try {
            assertTrue(waiting.await(5, TimeUnit.SECONDS));
            nodeCancelled.set(true); // one node's operation is cancelled while the caller waits
            assertThrows(CancellationException.class, flush::get, "a second caller sees the cancellation at once");

            deadline.countDown();
            assertInstanceOf(CancellationException.class, waiter.get(5, TimeUnit.SECONDS), "the waiter must not report a timeout");
            assertTrue(flush.isCancelled());
        } finally {
            deadline.countDown();
            waiterThread.join(5_000);
        }

        // Without a cancellation, the caller's own timeout still passes through and records nothing.
        final net.spy.memcached.internal.OperationFuture<Boolean> slow = mock(net.spy.memcached.internal.OperationFuture.class);
        when(slow.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("caller timeout"));
        when(slow.get()).thenReturn(true);
        when(delegate.flush()).thenReturn(slow);

        final Future<Boolean> slowFlush = cache.asyncFlushAll();
        assertThrows(TimeoutException.class, () -> slowFlush.get(5L, TimeUnit.MILLISECONDS));
        assertFalse(slowFlush.isDone());
        assertEquals(Boolean.TRUE, slowFlush.get());
    }

    /**
     * Regression: the no-argument get() recorded its timeout as the outcome before cancelling the
     * delegate, so while cancel() ran, other callers saw a done future that had timed out, and the same
     * future turned into a cancelled one once cancel() returned. The outcome is now recorded only
     * after the cancellation, once, as its final value.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timeoutOutcomeIsRecordedOnlyAfterTheCancellationFinishes() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch inCancel = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(op.get()).thenThrow(timeoutFailure);
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.isDone()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            inCancel.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS));
            opsCancelled.set(true);
            return false; // already written: spymemcached returns false but marks the operations cancelled
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> timedOut = new FutureTask<>(() -> {
            try {
                flush.get();
                return null;
            } catch (final Throwable failure) {
                return failure;
            }
        });
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);

        try {
            assertTrue(inCancel.await(5, TimeUnit.SECONDS));
            assertFalse(flush.isDone(), "no outcome may be visible while the cancellation is still running");
            assertFalse(flush.isCancelled());

            finishCancel.countDown();
            assertSame(timeoutFailure, timedOut.get(5, TimeUnit.SECONDS), "the call whose wait expired sees its timeout");
        } finally {
            finishCancel.countDown();
            timedOutThread.join(5_000);
        }

        assertTrue(flush.isDone());
        assertTrue(flush.isCancelled());
        assertSame(timeoutFailure, assertThrows(CancellationException.class, flush::get).getCause());
        verify(op, times(1)).get();
        verify(op, times(1)).cancel(true);
    }

    /**
     * Regression: two no-argument gets timing out together could both pass the "not yet recorded"
     * check and both cancel the delegate. spymemcached's operation cancel() is not idempotent, so
     * every node's completion callback ran twice. The cancellation now happens once, under a lock.
     */
    @Test
    @SuppressWarnings("unchecked")
    void simultaneousTimeoutsCancelTheFlushOnce() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final CountDownLatch bothWaiting = new CountDownLatch(2);
        final CountDownLatch secondCancel = new CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicInteger cancelCalls = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        when(op.get()).thenAnswer(invocation -> {
            bothWaiting.countDown();
            assertTrue(bothWaiting.await(5, TimeUnit.SECONDS));
            throw new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        });
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            if (cancelCalls.incrementAndGet() > 1) {
                secondCancel.countDown();
            }
            // Hold the first cancellation so an unserialized second caller would arrive meanwhile
            // (on the passing path no second call comes, so the full hold elapses).
            secondCancel.await(250, TimeUnit.MILLISECONDS);
            opsCancelled.set(true);
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final List<FutureTask<Throwable>> callers = List.of(failureOf(flush), failureOf(flush));
        final List<Thread> threads = callers.stream().map(task -> Thread.ofPlatform().daemon(true).start(task)).toList();

        final Throwable first = callers.get(0).get(10, TimeUnit.SECONDS);
        final Throwable second = callers.get(1).get(10, TimeUnit.SECONDS);
        for (final Thread thread : threads) {
            thread.join(5_000);
        }

        assertEquals(1, cancelCalls.get(), "the flush must be cancelled exactly once");
        // The caller that cancelled sees its own timeout; the other sees the cancellation it caused.
        final Throwable cancellation = first instanceof CancellationException ? first : second;
        final Throwable timeout = cancellation == first ? second : first;
        assertInstanceOf(CancellationException.class, cancellation);
        assertInstanceOf(TimeoutException.class, timeout.getCause());
        assertSame(timeout, cancellation.getCause());
        assertTrue(flush.isCancelled());
    }

    /**
     * Regression: while a timed-out get() was cancelling the nodes one by one, a concurrent get()
     * saw the first node's cancellation and recorded a CancellationException without a cause, which
     * then hid the timeout from every later caller. Such a reader now waits for the cancellation in
     * progress and reports the outcome it records, caused by the timeout.
     */
    @Test
    @SuppressWarnings("unchecked")
    void readerArrivingDuringATimeoutsCancellationGetsTheTimeoutAsCause() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        final java.util.concurrent.atomic.AtomicBoolean firstNodeCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch betweenNodes = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(op.get()).thenThrow(timeoutFailure);
        when(op.isCancelled()).thenAnswer(invocation -> firstNodeCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            firstNodeCancelled.set(true); // the first node is cancelled...
            betweenNodes.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS)); // ...the second one not yet
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> timedOut = failureOf(flush);
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);
        final FutureTask<Throwable> reader = failureOf(flush);
        Thread readerThread = null;

        try {
            assertTrue(betweenNodes.await(5, TimeUnit.SECONDS));
            readerThread = Thread.ofPlatform().daemon(true).start(reader);
            // Let the reader either finish (the old behavior) or wait for the lock the cancellation in
            // progress holds (a ReentrantLock parks: WAITING).
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!reader.isDone() && readerThread.getState() != Thread.State.WAITING && readerThread.getState() != Thread.State.BLOCKED
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }

            finishCancel.countDown();
            assertSame(timeoutFailure, timedOut.get(5, TimeUnit.SECONDS));
            assertSame(timeoutFailure, assertInstanceOf(CancellationException.class, reader.get(5, TimeUnit.SECONDS)).getCause(),
                    "the reader must not record a cancellation that hides the timeout");
        } finally {
            finishCancel.countDown();
            timedOutThread.join(5_000);
            if (readerThread != null) {
                readerThread.join(5_000);
            }
        }

        assertSame(timeoutFailure, assertThrows(CancellationException.class, flush::get).getCause());
        verify(op, times(1)).cancel(true);
    }

    /**
     * Regression: a reader already waiting inside spymemcached's get was woken by a timeout's
     * cancellation and recorded spymemcached's cause-less CancellationException, outside the lock and
     * before the timed-out caller recorded its outcome, so the timeout cause was lost for good. A
     * cancellation reported by the delegate is now recorded under the lock.
     */
    @Test
    @SuppressWarnings("unchecked")
    void readerWokenByATimeoutsCancellationGetsTheTimeoutAsCause() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        final java.util.concurrent.atomic.AtomicInteger getCalls = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch readerWaiting = new CountDownLatch(1);
        final CountDownLatch cancelled = new CountDownLatch(1);
        final CountDownLatch readerWoken = new CountDownLatch(1);
        final java.util.concurrent.atomic.AtomicReference<Thread> readerThread = new java.util.concurrent.atomic.AtomicReference<>();
        final FutureTask<Throwable>[] readerTask = new FutureTask[1];

        when(op.get()).thenAnswer(invocation -> {
            if (getCalls.incrementAndGet() == 1) { // the reader: waits until the cancellation wakes it
                readerWaiting.countDown();
                assertTrue(cancelled.await(5, TimeUnit.SECONDS));
                readerWoken.countDown();
                throw new ExecutionException(new CancellationException("Cancelled"));
            }
            throw timeoutFailure; // the caller whose wait expires
        });
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            cancelled.countDown();
            assertTrue(readerWoken.await(5, TimeUnit.SECONDS));
            // Keep cancelling until the woken reader has either recorded (the old behavior) or is
            // waiting for the lock.
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!readerTask[0].isDone() && readerThread.get().getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        readerTask[0] = failureOf(flush);
        readerThread.set(Thread.ofPlatform().daemon(true).start(readerTask[0]));
        assertTrue(readerWaiting.await(5, TimeUnit.SECONDS));

        final FutureTask<Throwable> timedOut = failureOf(flush);
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);

        try {
            assertSame(timeoutFailure, timedOut.get(10, TimeUnit.SECONDS));
            assertSame(timeoutFailure, assertInstanceOf(CancellationException.class, readerTask[0].get(10, TimeUnit.SECONDS)).getCause(),
                    "the woken reader must not record a cancellation that hides the timeout");
        } finally {
            cancelled.countDown();
            readerWoken.countDown();
            timedOutThread.join(5_000);
            readerThread.get().join(5_000);
        }

        assertSame(timeoutFailure, assertThrows(CancellationException.class, flush::get).getCause());
    }

    /**
     * Regression: spymemcached's flush cancel() returns false for node operations already written,
     * yet marks them cancelled. The wrapper recorded nothing, so a second cancel() reached the delegate
     * again and reran every node's completion callbacks. The cancellation is now recorded whenever the
     * delegate reports it.
     */
    @Test
    @SuppressWarnings("unchecked")
    void cancellingAWrittenFlushTwiceCancelsTheDelegateOnce() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.isDone()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            return false; // already written: reported as not cancelled, but marked cancelled
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertTrue(flush.cancel(true), "the future is cancelled afterwards");
        assertFalse(flush.cancel(true));
        verify(op, times(1)).cancel(true);
        assertTrue(flush.isCancelled());
        assertEquals(Future.State.CANCELLED, flush.state());
        assertThrows(CancellationException.class, flush::get);
        verify(op, never()).get();
    }

    /**
     * Regression: cancel() on a flush that had completed successfully, before anyone read its result,
     * still reached the delegate, whose cancel marks the completed operations cancelled: the future
     * turned into a cancelled one and the successful result was lost.
     */
    @Test
    @SuppressWarnings("unchecked")
    void cancellingACompletedFlushKeepsItsResult() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        when(op.isDone()).thenReturn(true); // the server replied
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true); // spymemcached marks even completed operations cancelled
            return false;
        });
        when(op.get()).thenAnswer(invocation -> {
            if (opsCancelled.get()) {
                throw new ExecutionException(new CancellationException("Cancelled"));
            }
            return true;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertTrue(flush.isDone());
        assertFalse(flush.cancel(true), "a completed flush cannot be cancelled");
        verify(op, never()).cancel(true);
        assertFalse(flush.isCancelled());
        assertEquals(Future.State.SUCCESS, flush.state());
        assertEquals(Boolean.TRUE, flush.get());
    }

    /**
     * Regression: the lock was a monitor, which cannot be acquired with a timeout, so get(timeout)
     * blocked past its deadline while another thread held the lock to cancel the flush (0 ms took
     * as long as that cancellation). A timed call now waits for the lock only within its deadline.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timedGetKeepsItsDeadlineWhileACancellationHoldsTheLock() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch inCancel = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(op.get()).thenThrow(timeoutFailure);
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true); // the first node is cancelled...
            inCancel.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS)); // ...while the cancellation holds the lock
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> timedOut = failureOf(flush);
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);

        try {
            assertTrue(inCancel.await(5, TimeUnit.SECONDS));
            final long started = System.nanoTime();
            assertThrows(TimeoutException.class, () -> flush.get(0L, TimeUnit.MILLISECONDS));
            assertThrows(TimeoutException.class, () -> flush.get(50L, TimeUnit.MILLISECONDS));
            final long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            assertTrue(elapsedMillis < 2_000, "timed gets must not wait for the cancellation to finish: " + elapsedMillis + " ms");

            finishCancel.countDown();
            assertSame(timeoutFailure, timedOut.get(5, TimeUnit.SECONDS));
        } finally {
            finishCancel.countDown();
            timedOutThread.join(5_000);
        }

        assertSame(timeoutFailure, assertThrows(CancellationException.class, () -> flush.get(0L, TimeUnit.MILLISECONDS)).getCause());
    }

    /**
     * Regression: when the reply arrived after a no-argument get()'s wait expired but before its
     * cleanup took the lock, the cleanup still cancelled the completed flush, rerunning the node
     * callbacks and turning the success into a cancellation. It now keeps the result.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timeoutCleanupKeepsAReplyThatArrivedMeanwhile() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final java.util.concurrent.atomic.AtomicBoolean replied = new java.util.concurrent.atomic.AtomicBoolean();
        when(op.get()).thenAnswer(invocation -> {
            if (replied.compareAndSet(false, true)) {
                // The wait expires; the reply arrives right after.
                throw new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
            }
            return true;
        });
        when(op.isDone()).thenAnswer(invocation -> replied.get());
        when(op.get(0L, TimeUnit.NANOSECONDS)).thenReturn(true);
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertEquals(Boolean.TRUE, flush.get(), "the reply that arrived meanwhile is the result");
        verify(op, never()).cancel(true);
        verify(op, never()).cancel(false);
        assertFalse(flush.isCancelled());
        assertEquals(Future.State.SUCCESS, flush.state());
        assertEquals(Boolean.TRUE, flush.get());
    }

    @ParameterizedTest
    @CsvSource({ "false, false", "true, false", "false, true", "true, true" })
    @SuppressWarnings("unchecked")
    void flushTimeoutSurvivesAFailedStatusCheckDuringCleanup(final boolean afterCancellation, final boolean error) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        final RuntimeException timeout = new RuntimeException("flush timeout", new TimeoutException());
        final Throwable probeFailure = error ? new AssertionError("driver status") : new IllegalStateException("driver shutting down");
        when(delegate.flush()).thenReturn(op);
        when(op.get()).thenThrow(timeout);
        if (afterCancellation) {
            when(op.isCancelled()).thenReturn(false, false).thenThrow(probeFailure);
        } else {
            when(op.isDone()).thenThrow(probeFailure);
        }

        final Future<Boolean> flush = clientWithDelegate(delegate).asyncFlushAll();
        assertSame(timeout, assertThrows(RuntimeException.class, flush::get));
        assertEquals(List.of(probeFailure), List.of(timeout.getSuppressed()));
        assertSame(timeout, assertThrows(ExecutionException.class, flush::get).getCause());
        assertEquals(Future.State.FAILED, flush.state());
        assertFalse(flush.cancel(true));
        verify(op, times(afterCancellation ? 1 : 0)).cancel(anyBoolean());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void flushTimeoutKeepsTheOriginalFailureWhenTheLatePollCannotReturnAReply(final boolean sameFailure) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        final RuntimeException timeout = new RuntimeException("flush timeout", new TimeoutException());
        final Exception pollFailure = sameFailure ? timeout : new TimeoutException("late reply unavailable");
        when(delegate.flush()).thenReturn(op);
        when(op.get()).thenThrow(timeout);
        when(op.isDone()).thenReturn(true);
        when(op.get(0L, TimeUnit.NANOSECONDS)).thenThrow(pollFailure);

        final Future<Boolean> flush = clientWithDelegate(delegate).asyncFlushAll();
        assertSame(timeout, assertThrows(RuntimeException.class, flush::get));
        assertEquals(sameFailure ? List.of() : List.of(pollFailure), List.of(timeout.getSuppressed()));
        assertSame(timeout, assertThrows(ExecutionException.class, flush::get).getCause());
        assertEquals(Future.State.FAILED, flush.state());
        verify(op, never()).cancel(anyBoolean());
    }

    @ParameterizedTest
    @CsvSource({ "false, reply", "false, execution", "false, runtime", "true, reply", "true, execution", "true, runtime", "true, timeout" })
    @SuppressWarnings("unchecked")
    void flushKeepsTheReplyAnotherReaderRecordedDuringTheWait(final boolean timed, final String lateOutcome) throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> driver = mock(OperationFuture.class);
        when(client.flush()).thenReturn(driver);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();

        // A zero-time poll wins while the first reader is still inside the delegate.
        // Control the ordering in the driver callback so no sleep is needed.
        final org.mockito.stubbing.Answer<Boolean> wait = call -> {
            if (call.getArguments().length == 2 && call.<Long> getArgument(0) == 0L) {
                return true;
            }
            assertTrue(flush.get(0, TimeUnit.NANOSECONDS));
            return switch (lateOutcome) {
                case "reply" -> false;
                case "execution" -> throw new ExecutionException(new IOException("connection closed"));
                case "runtime" -> throw new IllegalStateException("disconnected");
                default -> throw new TimeoutException("wait expired");
            };
        };
        when(driver.get()).thenAnswer(wait);
        when(driver.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenAnswer(wait);

        assertTrue(timed ? flush.get(5, TimeUnit.SECONDS) : flush.get());
        assertEquals(Future.State.SUCCESS, flush.state());
        assertTrue(flush.resultNow());
        assertFalse(flush.cancel(true));
        verify(driver, never()).cancel(anyBoolean());
    }

    @Test
    @SuppressWarnings("unchecked")
    void unsuccessfulFlushCancellationAllowsLaterCompletion() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> driver = mock(OperationFuture.class);
        when(client.flush()).thenReturn(driver);
        when(driver.cancel(true)).thenReturn(false);
        when(driver.get()).thenReturn(true);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        assertFalse(flush.cancel(true));
        assertFalse(flush.isCancelled());
        assertFalse(flush.isDone());
        assertTrue(flush.get());
        assertEquals(Future.State.SUCCESS, flush.state());
    }

    @ParameterizedTest
    @ValueSource(strings = { "interrupted", "runtime", "error", "unexpected-checked" })
    @SuppressWarnings("unchecked")
    void timedFlushPreservesTheFailureReportedByItsReadWorker(final String kind) throws Exception {
        final Throwable failure = switch (kind) {
            case "interrupted" -> new InterruptedException("worker interrupted");
            case "runtime" -> new IllegalStateException("delegate rejected the read");
            case "error" -> new LinkageError("delegate could not link");
            default -> new IOException("undeclared delegate failure");
        };
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        when(delegate.flush()).thenReturn(op);
        when(op.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenAnswer(invocation -> {
            throw failure;
        });

        final Future<Boolean> flush = clientWithDelegate(delegate).asyncFlushAll();
        if (failure instanceof IOException) {
            assertSame(failure, assertThrows(ExecutionException.class, () -> flush.get(5L, TimeUnit.SECONDS)).getCause());
            assertEquals(Future.State.FAILED, flush.state());
        } else {
            assertSame(failure, assertThrows(failure.getClass(), () -> flush.get(5L, TimeUnit.SECONDS)));
            assertFalse(flush.isDone());
        }
        verify(op, never()).cancel(anyBoolean());
    }

    @ParameterizedTest
    @ValueSource(longs = { 0L, 5L })
    @SuppressWarnings("unchecked")
    void timedFlushReportsCancellationWhenTheDelegateWaitExpiresAtTheSameTime(final long timeoutSeconds) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        final AtomicBoolean cancelled = new AtomicBoolean();
        when(delegate.flush()).thenReturn(op);
        when(op.isCancelled()).thenAnswer(invocation -> cancelled.get());
        when(op.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenAnswer(invocation -> {
            cancelled.set(true);
            throw new TimeoutException("delegate's wait expired");
        });

        final Future<Boolean> flush = clientWithDelegate(delegate).asyncFlushAll();
        assertThrows(CancellationException.class, () -> flush.get(timeoutSeconds, TimeUnit.SECONDS));
        assertEquals(Future.State.CANCELLED, flush.state());
        verify(op, never()).cancel(anyBoolean());
    }

    /**
     * Regression: a timed reader woken by a timeout's cancellation, whose deadline then passed while
     * that cancellation held the lock, threw spymemcached's cancellation unrecorded and without the
     * timeout cause the recorded outcome carries. It now throws TimeoutException, like a timed call
     * that cannot get the lock in time before waiting. The reader's budget is generous so that the
     * cancellation, not the reader's own wait, wakes it: the message identifies that path.
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void timedReaderMissingItsDeadlineDuringACancellationGetsATimeout(final boolean responseArrived) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final RuntimeException timeoutFailure = new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out"));
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch readerWaiting = new CountDownLatch(1);
        final CountDownLatch cancelled = new CountDownLatch(1);
        final CountDownLatch readerDone = new CountDownLatch(1);
        when(op.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            readerWaiting.countDown();
            assertTrue(cancelled.await(5, TimeUnit.SECONDS)); // woken by the cancellation, past its deadline
            if (responseArrived) {
                return true;
            }
            throw new ExecutionException(new CancellationException("Cancelled"));
        });
        when(op.get()).thenThrow(timeoutFailure);
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            cancelled.countDown();
            assertTrue(readerDone.await(5, TimeUnit.SECONDS)); // hold the lock until the reader gives up
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> reader = new FutureTask<>(() -> {
            try {
                flush.get(2_000L, TimeUnit.MILLISECONDS);
                return null;
            } catch (final Throwable failure) {
                return failure;
            } finally {
                readerDone.countDown();
            }
        });
        final Thread readerThread = Thread.ofPlatform().daemon(true).start(reader);
        assertTrue(readerWaiting.await(5, TimeUnit.SECONDS));
        final FutureTask<Throwable> timedOut = failureOf(flush);
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);

        try {
            final TimeoutException readerTimeout = assertInstanceOf(TimeoutException.class, reader.get(10, TimeUnit.SECONDS),
                    "a cause-less cancellation must not escape");
            assertEquals("Timed out waiting for the cancellation of the Memcached flush to complete", readerTimeout.getMessage());
            assertSame(timeoutFailure, timedOut.get(10, TimeUnit.SECONDS));
        } finally {
            cancelled.countDown();
            readerDone.countDown();
            readerThread.join(5_000);
            timedOutThread.join(5_000);
        }

        assertSame(timeoutFailure, assertThrows(CancellationException.class, flush::get).getCause());
    }

    /**
     * Regression: the untimed get() waited for a cancellation in progress with a non-interruptible
     * lock(): an interrupted reader stayed blocked and then threw the cancellation instead of
     * InterruptedException.
     */
    @Test
    @SuppressWarnings("unchecked")
    void untimedReaderWaitingForACancellationIsInterruptible() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch inCancel = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(op.get()).thenThrow(new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out")));
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            inCancel.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS));
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> timedOut = failureOf(flush);
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);
        Thread readerThread = null;

        try {
            assertTrue(inCancel.await(5, TimeUnit.SECONDS));
            final FutureTask<Throwable> reader = failureOf(flush);
            readerThread = Thread.ofPlatform().daemon(true).start(reader);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (readerThread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }

            readerThread.interrupt();
            assertInstanceOf(InterruptedException.class, reader.get(2, TimeUnit.SECONDS), "an interrupted reader must stop waiting");
        } finally {
            finishCancel.countDown();
            timedOutThread.join(5_000);
            if (readerThread != null) {
                readerThread.join(5_000);
            }
        }
    }

    /**
     * Regression (mitigation): a timed get first asked the delegate whether it was cancelled, and
     * spymemcached's per-operation isCancelled() waits, without a deadline, for the operation monitor
     * that a running cancel() holds while it runs the node callbacks: get(0) took as long as the
     * callback. While this future's own cancellation holds the lock, a timed get no longer probes the
     * delegate before getting the lock within its deadline.
     */
    @Test
    @SuppressWarnings("unchecked")
    void zeroTimeoutGetDoesNotProbeTheDelegateWhileOurCancellationRuns() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        final java.util.concurrent.atomic.AtomicBoolean cancelling = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicBoolean opsCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        final CountDownLatch inCancel = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(op.get()).thenThrow(new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out")));
        when(op.isCancelled()).thenAnswer(invocation -> {
            if (cancelling.get()) { // like spymemcached's synchronized isCancelled during a running cancel()
                assertTrue(finishCancel.await(5, TimeUnit.SECONDS));
            }
            return opsCancelled.get();
        });
        when(op.cancel(true)).thenAnswer(invocation -> {
            cancelling.set(true);
            inCancel.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS)); // a slow node callback
            opsCancelled.set(true);
            cancelling.set(false);
            return false;
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> timedOut = failureOf(flush);
        final Thread timedOutThread = Thread.ofPlatform().daemon(true).start(timedOut);
        Thread zeroThread = null;

        try {
            assertTrue(inCancel.await(5, TimeUnit.SECONDS));
            final FutureTask<Throwable> zeroTimeout = new FutureTask<>(() -> {
                try {
                    flush.get(0L, TimeUnit.MILLISECONDS);
                    return null;
                } catch (final Throwable failure) {
                    return failure;
                }
            });
            zeroThread = Thread.ofPlatform().daemon(true).start(zeroTimeout);
            assertInstanceOf(TimeoutException.class, zeroTimeout.get(2, TimeUnit.SECONDS), "get(0) must not wait for the running callback");
        } finally {
            finishCancel.countDown();
            timedOutThread.join(5_000);
            if (zeroThread != null) {
                zeroThread.join(5_000);
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void zeroTimePollAndCancellationCannotEnterTheDelegateTogether() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        when(client.flush()).thenReturn(op);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        final CountDownLatch polling = new CountDownLatch(1);
        final CountDownLatch releasePoll = new CountDownLatch(1);
        when(op.get(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            polling.countDown();
            assertTrue(releasePoll.await(5, TimeUnit.SECONDS));
            throw new TimeoutException();
        });
        final CountDownLatch cancelEntered = new CountDownLatch(1);
        when(op.cancel(true)).thenAnswer(call -> {
            cancelEntered.countDown();
            return true;
        });
        final FutureTask<TimeoutException> poll = new FutureTask<>(() -> assertThrows(TimeoutException.class, () -> flush.get(0, TimeUnit.NANOSECONDS)));
        Thread.ofPlatform().daemon().start(poll);
        assertTrue(polling.await(5, TimeUnit.SECONDS));
        final FutureTask<Boolean> cancel = new FutureTask<>(() -> flush.cancel(true));
        final Thread canceller = Thread.ofPlatform().daemon().start(cancel);
        try {
            // Wait for the canceller to enter the delegate (broken) or park on the wrapper lock.
            final long start = System.nanoTime();
            while (cancelEntered.getCount() != 0 && canceller.getState() != Thread.State.WAITING && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(2)) {
                Thread.onSpinWait();
            }
            assertEquals(1, cancelEntered.getCount());
            assertEquals(Thread.State.WAITING, canceller.getState());
        } finally {
            releasePoll.countDown();
        }
        poll.get(5, TimeUnit.SECONDS);
        assertTrue(cancel.get(5, TimeUnit.SECONDS));
    }

    @Test
    @SuppressWarnings("unchecked")
    void timedReadUsesOnlyTheBudgetLeftAfterTheStatusCheck() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        when(client.flush()).thenReturn(op);
        final long budget = TimeUnit.SECONDS.toNanos(5);
        final java.util.concurrent.atomic.AtomicLong probeDuration = new java.util.concurrent.atomic.AtomicLong();
        when(op.isCancelled()).thenAnswer(call -> {
            final long start = System.nanoTime();
            Thread.sleep(30);
            probeDuration.set(System.nanoTime() - start);
            return false;
        });
        when(op.get(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            final long wait = call.<TimeUnit> getArgument(1).toNanos(call.getArgument(0));
            assertTrue(wait > 0 && wait <= budget - probeDuration.get(), "the delegate must receive only the remaining budget");
            return true;
        });
        assertTrue(clientWithDelegate(client).asyncFlushAll().get(budget, TimeUnit.NANOSECONDS));
    }

    @Test
    @SuppressWarnings("unchecked")
    void readerAlreadyInsideTheDelegateCanTimeOutDuringANodeCallback() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        when(client.flush()).thenReturn(op);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        final Object node = new Object();
        final CountDownLatch readerInside = new CountDownLatch(1);
        final CountDownLatch cancelling = new CountDownLatch(1);
        final CountDownLatch releaseNode = new CountDownLatch(1);
        when(op.get(anyLong(), any(TimeUnit.class))).thenAnswer(call -> {
            readerInside.countDown();
            assertTrue(cancelling.await(5, TimeUnit.SECONDS));
            synchronized (node) {
                throw new ExecutionException(new CancellationException());
            }
        });
        when(op.cancel(true)).thenAnswer(call -> {
            synchronized (node) {
                cancelling.countDown();
                assertTrue(releaseNode.await(5, TimeUnit.SECONDS));
            }
            return true;
        });
        final FutureTask<TimeoutException> reader = new FutureTask<>(() -> assertThrows(TimeoutException.class, () -> flush.get(500, TimeUnit.MILLISECONDS)));
        Thread.ofPlatform().daemon().start(reader);
        assertTrue(readerInside.await(5, TimeUnit.SECONDS));
        final FutureTask<Boolean> cancel = new FutureTask<>(() -> flush.cancel(true));
        Thread.ofPlatform().daemon().start(cancel);
        try {
            assertTrue(cancelling.await(5, TimeUnit.SECONDS));
            reader.get(2, TimeUnit.SECONDS);
        } finally {
            releaseNode.countDown();
        }
        assertTrue(cancel.get(5, TimeUnit.SECONDS));
        assertThrows(CancellationException.class, flush::get);
    }

    @Test
    @SuppressWarnings("unchecked")
    void timeoutCleanupRecognizesOneCancelledNodeWithOtherNodesPending() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        when(client.flush()).thenReturn(op);
        final java.util.concurrent.atomic.AtomicBoolean nodeCancelled = new java.util.concurrent.atomic.AtomicBoolean();
        when(op.get()).thenThrow(new RuntimeException(new TimeoutException()));
        when(op.isCancelled()).thenAnswer(call -> nodeCancelled.get());
        when(op.isDone()).thenAnswer(call -> {
            nodeCancelled.set(true); // Any cancelled node makes the real flush delegate report done.
            return true;
        });
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        assertThrows(CancellationException.class, flush::get);
        assertEquals(Future.State.CANCELLED, flush.state());
        verify(op, times(1)).get();
        verify(op, never()).get(anyLong(), any(TimeUnit.class));
        verify(op, never()).cancel(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void interruptedLateReplyPollRetainsTimeoutAndAllowsAnotherReader() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final net.spy.memcached.internal.OperationFuture<Boolean> op = mock(net.spy.memcached.internal.OperationFuture.class);
        when(client.flush()).thenReturn(op);
        final RuntimeException timeout = new RuntimeException(new TimeoutException());
        final InterruptedException interruption = new InterruptedException("interrupted reading late reply");
        when(op.get()).thenThrow(timeout).thenReturn(true);
        when(op.isDone()).thenReturn(true);
        when(op.get(0L, TimeUnit.NANOSECONDS)).thenThrow(interruption);
        final Future<Boolean> flush = clientWithDelegate(client).asyncFlushAll();
        assertSame(interruption, assertThrows(InterruptedException.class, flush::get));
        assertEquals(List.of(timeout), List.of(interruption.getSuppressed()));
        assertTrue(flush.get());
        verify(op, never()).cancel(true);
    }

    /**
     * Regression: readers excluded one another. An untimed get() held the lock while it asked the
     * delegate whether it was cancelled, and spymemcached's per-operation isCancelled() waits for the
     * operation monitor that a running node callback holds: a timed get() on a flush that had already
     * replied could not get the lock within its deadline and threw TimeoutException. Readers now share
     * the lock, which only a cancellation in progress holds exclusively.
     */
    @Test
    @SuppressWarnings("unchecked")
    void readerProbingTheDelegateDoesNotBlockATimedGet() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        final AtomicBoolean firstProbe = new AtomicBoolean(true);
        final CountDownLatch probing = new CountDownLatch(1);
        final CountDownLatch releaseProbe = new CountDownLatch(1);
        when(op.isCancelled()).thenAnswer(invocation -> {
            if (firstProbe.compareAndSet(true, false)) {
                // Like spymemcached's synchronized isCancelled() while a node callback holds the monitor.
                probing.countDown();
                assertTrue(releaseProbe.await(5, TimeUnit.SECONDS));
            }
            return false;
        });
        when(op.isDone()).thenReturn(true);
        when(op.get()).thenReturn(true);
        when(op.get(0L, TimeUnit.NANOSECONDS)).thenReturn(true);
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> untimed = failureOf(flush);
        final Thread untimedThread = Thread.ofPlatform().daemon(true).start(untimed);

        try {
            assertTrue(probing.await(5, TimeUnit.SECONDS));
            assertEquals(Boolean.TRUE, flush.get(100L, TimeUnit.MILLISECONDS), "readers must not wait for one another");
        } finally {
            releaseProbe.countDown();
            untimedThread.join(5_000);
        }

        assertNull(untimed.get(5, TimeUnit.SECONDS));
        assertEquals(Future.State.SUCCESS, flush.state());
    }

    /**
     * Regression: a response that get() read just before a concurrent cancel() marked the flush
     * cancelled was recorded without the lock, while that cancel() ran. The future, which observers
     * already saw cancelled, became a successful one, and cancel(), having cancelled every node
     * operation, returned false. The reader now records under the lock, so the cancellation wins.
     */
    @Test
    @SuppressWarnings("unchecked")
    void responseReadDuringAConcurrentCancelLeavesTheFlushCancelled() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        final AtomicBoolean opsCancelled = new AtomicBoolean();
        final AtomicReference<Thread> readerThread = new AtomicReference<>();
        final CountDownLatch readerInside = new CountDownLatch(1);
        final CountDownLatch cancelStarted = new CountDownLatch(1);
        when(op.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(op.isDone()).thenAnswer(invocation -> opsCancelled.get());
        when(op.get()).thenAnswer(invocation -> {
            readerInside.countDown();
            assertTrue(cancelStarted.await(5, TimeUnit.SECONDS));
            return false; // read just before the cancellation marked the operations
        });
        when(op.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            cancelStarted.countDown();
            // Give the reader the chance to record its response while this cancellation runs: wait
            // until it waits for the lock (fixed) or has finished (broken).
            final Thread reader = readerThread.get();
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (reader.isAlive() && !waitsForTheReadWriteLock(reader) && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            return false; // already written: reported as not cancelled, but marked cancelled
        });
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        final FutureTask<Throwable> reader = failureOf(flush);
        readerThread.set(Thread.ofPlatform().daemon(true).unstarted(reader));
        readerThread.get().start();

        try {
            assertTrue(readerInside.await(5, TimeUnit.SECONDS));
            assertTrue(flush.cancel(true), "the cancellation took effect");
            assertInstanceOf(CancellationException.class, reader.get(5, TimeUnit.SECONDS));
        } finally {
            cancelStarted.countDown();
            readerThread.get().join(5_000);
        }

        assertTrue(flush.isCancelled());
        assertEquals(Future.State.CANCELLED, flush.state());
        assertThrows(CancellationException.class, flush::get);
    }

    private static boolean waitsForTheReadWriteLock(final Thread thread) {
        final Object blocker = LockSupport.getBlocker(thread);
        return blocker != null && blocker.getClass().getEnclosingClass() == ReentrantReadWriteLock.class;
    }

    /**
     * Regression: a response was recorded even when the delegate reported the flush cancelled by
     * then (cancelled directly, not through this future), so a cancelled flush read as a success.
     */
    @Test
    @SuppressWarnings("unchecked")
    void cancellationTheDelegateReportsWinsOverAResponseReadJustBeforeIt() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        when(op.isCancelled()).thenReturn(false, true); // cancelled between the read and the recording
        when(op.get()).thenReturn(true);
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertThrows(CancellationException.class, flush::get);
        assertTrue(flush.isCancelled());
        assertEquals(Future.State.CANCELLED, flush.state());
        assertThrows(CancellationException.class, () -> flush.get(0L, TimeUnit.MILLISECONDS));
    }

    /**
     * cancel() on a flush the delegate already reports cancelled records the cancellation and
     * returns false without cancelling the node operations again (spymemcached's cancel would rerun
     * their completion callbacks).
     */
    @Test
    @SuppressWarnings("unchecked")
    void cancellingAFlushTheDelegateAlreadyCancelledRecordsTheCancellation() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
        when(op.isCancelled()).thenReturn(true);
        when(op.isDone()).thenReturn(true);
        when(delegate.flush()).thenReturn(op);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertFalse(flush.cancel(true), "an already-cancelled future cannot be cancelled again");
        verify(op, never()).cancel(anyBoolean());
        assertTrue(flush.isCancelled());
        assertEquals(Future.State.CANCELLED, flush.state());
        assertThrows(CancellationException.class, flush::get);
        assertThrows(CancellationException.class, () -> flush.get(1L, TimeUnit.SECONDS));
        verify(op, never()).get();
        verify(op, never()).get(anyLong(), any(TimeUnit.class));
    }

    /**
     * A timed get with budget left on a flush that has already completed polls the available reply
     * (or failure) directly, without a worker thread, and records it.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timedGetOnACompletedFlushPollsTheAvailableOutcome() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> replied = mock(OperationFuture.class);
        when(replied.isDone()).thenReturn(true);
        when(replied.get(0L, TimeUnit.NANOSECONDS)).thenReturn(true);
        when(delegate.flush()).thenReturn(replied);

        final Future<Boolean> flush = clientWithDelegate(delegate).asyncFlushAll();
        assertEquals(Boolean.TRUE, flush.get(5L, TimeUnit.SECONDS));
        verify(replied, times(1)).get(anyLong(), any(TimeUnit.class)); // only the zero-time poll
        verify(replied, never()).get();
        assertEquals(Future.State.SUCCESS, flush.state());
        assertEquals(Boolean.TRUE, flush.get());

        final MemcachedClient failingDelegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> failed = mock(OperationFuture.class);
        final ExecutionException failure = new ExecutionException(new IllegalStateException("flush failed"));
        when(failed.isDone()).thenReturn(true);
        when(failed.get(0L, TimeUnit.NANOSECONDS)).thenThrow(failure);
        when(failingDelegate.flush()).thenReturn(failed);

        final Future<Boolean> failedFlush = clientWithDelegate(failingDelegate).asyncFlushAll();
        assertSame(failure, assertThrows(ExecutionException.class, () -> failedFlush.get(5L, TimeUnit.SECONDS)));
        assertSame(failure, assertThrows(ExecutionException.class, failedFlush::get), "the recorded failure is final");
        assertEquals(Future.State.FAILED, failedFlush.state());
        verify(failed, times(1)).get(anyLong(), any(TimeUnit.class));
    }

    /**
     * Regression: the futures of single-key and bulk operations passed spymemcached's own futures
     * through. Their cancel() marked an operation that had already completed cancelled, losing a
     * result nobody had read yet, and their get() reported a cancelled operation as
     * ExecutionException(CancellationException) rather than the CancellationException the Future
     * contract prescribes.
     */
    @ParameterizedTest
    @ValueSource(strings = { "get", "put", "add", "replace", "remove", "getBulk" })
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void operationFuturesFollowTheFutureCancellationContract(final String operation) throws Exception {
        final Object result = "getBulk".equals(operation) ? Map.of("k", "v") : "get".equals(operation) ? "v" : Boolean.TRUE;

        final MemcachedClient completedClient = mock(MemcachedClient.class);
        final Future completed = stubOperation(completedClient, operation);
        when(completed.isDone()).thenReturn(true);
        when(completed.get()).thenReturn(result);
        when(completed.get(anyLong(), any(TimeUnit.class))).thenReturn(result);
        final Future<?> completedFuture = startOperation(clientWithDelegate(completedClient), operation);
        assertFalse(completedFuture.cancel(true), "a completed operation cannot be cancelled");
        verify(completed, never()).cancel(anyBoolean());
        assertFalse(completedFuture.isCancelled());
        assertEquals(Future.State.SUCCESS, completedFuture.state());
        assertEquals(result, completedFuture.get());
        assertEquals(result, completedFuture.get(1L, TimeUnit.SECONDS));

        final MemcachedClient cancelledClient = mock(MemcachedClient.class);
        final Future cancelled = stubOperation(cancelledClient, operation);
        final CancellationException cancellation = new CancellationException("Cancelled");
        when(cancelled.isDone()).thenReturn(true);
        when(cancelled.isCancelled()).thenReturn(true);
        when(cancelled.get()).thenThrow(new ExecutionException(cancellation));
        when(cancelled.get(anyLong(), any(TimeUnit.class))).thenThrow(new ExecutionException(cancellation));
        final Future<?> cancelledFuture = startOperation(clientWithDelegate(cancelledClient), operation);
        assertSame(cancellation, assertThrows(CancellationException.class, cancelledFuture::get));
        assertSame(cancellation, assertThrows(CancellationException.class, () -> cancelledFuture.get(1L, TimeUnit.SECONDS)));
        assertTrue(cancelledFuture.isCancelled());
        assertEquals(Future.State.CANCELLED, cancelledFuture.state());

        final MemcachedClient failedClient = mock(MemcachedClient.class);
        final Future failed = stubOperation(failedClient, operation);
        final ExecutionException failure = new ExecutionException(new IllegalStateException("operation failed"));
        when(failed.get()).thenThrow(failure);
        when(failed.get(anyLong(), any(TimeUnit.class))).thenThrow(failure);
        final Future<?> failedFuture = startOperation(clientWithDelegate(failedClient), operation);
        assertSame(failure, assertThrows(ExecutionException.class, failedFuture::get), "other failures pass through unchanged");
        assertSame(failure, assertThrows(ExecutionException.class, () -> failedFuture.get(1L, TimeUnit.SECONDS)));

        final MemcachedClient pendingClient = mock(MemcachedClient.class);
        final Future pending = stubOperation(pendingClient, operation);
        when(pending.cancel(true)).thenReturn(true);
        assertTrue(startOperation(clientWithDelegate(pendingClient), operation).cancel(true), "a pending operation is cancelled");
        verify(pending).cancel(true);
    }

    @SuppressWarnings("rawtypes")
    private static Future stubOperation(final MemcachedClient delegate, final String operation) {
        switch (operation) {
            case "get" -> {
                final GetFuture future = mock(GetFuture.class);
                when(delegate.asyncGet("k")).thenReturn(future);
                return future;
            }
            case "getBulk" -> {
                final BulkFuture future = mock(BulkFuture.class);
                when(delegate.asyncGetBulk(any(String[].class))).thenReturn(future);
                return future;
            }
            default -> {
                final OperationFuture future = mock(OperationFuture.class);
                switch (operation) {
                    case "put" -> when(delegate.set(eq("k"), anyInt(), any())).thenReturn(future);
                    case "add" -> when(delegate.add(eq("k"), anyInt(), any())).thenReturn(future);
                    case "replace" -> when(delegate.replace(eq("k"), anyInt(), any())).thenReturn(future);
                    case "remove" -> when(delegate.delete("k")).thenReturn(future);
                    default -> throw new IllegalArgumentException(operation);
                }
                return future;
            }
        }
    }

    private static Future<?> startOperation(final SpyMemcached<Object> cache, final String operation) {
        return switch (operation) {
            case "get" -> cache.asyncGet("k");
            case "put" -> cache.asyncPut("k", "v", 1_000L);
            case "add" -> cache.asyncAdd("k", "v", 1_000L);
            case "replace" -> cache.asyncReplace("k", "v", 1_000L);
            case "remove" -> cache.asyncRemove("k");
            case "getBulk" -> cache.asyncGetBulk("k");
            default -> throw new IllegalArgumentException(operation);
        };
    }

    /**
     * Regression: cancel() on an operation already cancelled asked spymemcached to cancel it again.
     * spymemcached's cancel reruns the operation's completion callbacks and, for a request still
     * queued for write, answers {@code true} every time, so the second cancel reported success.
     */
    @Test
    void cancellingAnOperationTwiceHasNoSecondEffect() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection);

        try {
            final Future<Boolean> store = clientWithDelegate(delegate).asyncPut("k", "v", 1_000L);
            assertTrue(store.cancel(true), "a request still queued for write is cancelled");
            assertTrue(store.isCancelled());
            assertFalse(store.cancel(true), "an already-cancelled operation cannot be cancelled again");
            assertEquals(Future.State.CANCELLED, store.state());
            assertThrows(CancellationException.class, store::get);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * Regression: cancelling an operation already written to its server returned {@code false}
     * (spymemcached's answer: too late to stop the request) although spymemcached had marked it
     * cancelled, so the future then reported itself cancelled and get() threw CancellationException.
     * A caller treating {@code false} as "it completed, read the result" was surprised. cancel() now
     * reports the cancellation, as FlushFuture does.
     */
    @Test
    void cancellingAWrittenOperationReportsTheCancellationItCauses() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection);

        try {
            final Future<Boolean> store = clientWithDelegate(delegate).asyncPut("k", "v", 1_000L);
            final ArgumentCaptor<Operation> dispatched = ArgumentCaptor.forClass(Operation.class);
            verify(connection).enqueueOperation(eq("k"), dispatched.capture());
            dispatched.getValue().writing(); // the I/O thread writes the request
            dispatched.getValue().writeComplete(); // ... and now awaits its reply

            assertTrue(store.cancel(true), "the future is cancelled, although the request may still take effect");
            assertTrue(store.isCancelled());
            assertEquals(Future.State.CANCELLED, store.state());
            assertThrows(CancellationException.class, store::get);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * Regression: after the bounded no-argument get() had cancelled a bulk read, a caller's cancel()
     * cancelled it again (rerunning its completion callbacks) and returned {@code true}.
     */
    @Test
    void bulkGetCancelledByItsBoundedWaitCannotBeCancelledAgain() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection);

        try {
            final ContinuableFuture<Map<String, Object>> bulk = clientWithDelegate(delegate).asyncGetBulk("a", "b");
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, bulk::get).getCause(), "the 25 ms bound expired");
            assertTrue(bulk.isCancelled(), "the expired bound cancelled the request");
            assertFalse(bulk.cancel(true), "a cancelled request cannot be cancelled again");
            assertEquals(Future.State.CANCELLED, bulk.state());
            assertThrows(CancellationException.class, bulk::get);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * Regression: when the client itself discards a bulk read (as its I/O thread does with every
     * request awaiting a reply when a connection is lost), spymemcached's bulk future does not report
     * itself cancelled, yet get() threw a bare CancellationException. Future.state() then threw that
     * CancellationException instead of answering. The read is now reported as failed, with the
     * CancellationException as the cause; a single-key operation reports itself cancelled.
     */
    @Test
    @SuppressWarnings("unchecked")
    void bulkGetDiscardedByTheClientIsReportedAsAFailure() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection);

        try {
            final ContinuableFuture<Map<String, Object>> bulk = clientWithDelegate(delegate).asyncGetBulk("a");
            final ArgumentCaptor<Map<MemcachedNode, Operation>> dispatched = ArgumentCaptor.forClass(Map.class);
            verify(connection).addOperations(dispatched.capture());
            dispatched.getValue().values().forEach(Operation::cancel); // what the I/O thread does on a lost connection

            assertTrue(bulk.isDone());
            assertFalse(bulk.isCancelled(), "nobody cancelled this future");
            assertEquals(Future.State.FAILED, bulk.state());
            assertInstanceOf(CancellationException.class, assertThrows(ExecutionException.class, bulk::get).getCause());
            assertInstanceOf(CancellationException.class, assertThrows(ExecutionException.class, () -> bulk.get(1L, TimeUnit.SECONDS)).getCause());
            assertFalse(bulk.cancel(true), "a completed request cannot be cancelled");
            assertFalse(bulk.isCancelled());
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A future this wrapper asked to cancel is asked only once, and get() and Future.state() agree with
     * isCancelled(). spymemcached's bulk future keeps its cancelled flag in an unsynchronized field
     * written at the end of cancel(); the wrapper runs that cancel under its monitor, which readers of
     * a requested cancellation take too, so they see the flag.
     */
    @Test
    @SuppressWarnings("unchecked")
    void cancellationRequestedByTheWrapperIsIssuedOnceAndReportedConsistently() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final AtomicBoolean opsCancelled = new AtomicBoolean();
        final CancellationException cancellation = new CancellationException("Cancelled");
        when(bulk.isDone()).thenAnswer(invocation -> opsCancelled.get());
        when(bulk.isCancelled()).thenAnswer(invocation -> opsCancelled.get());
        when(bulk.cancel(true)).thenAnswer(invocation -> {
            opsCancelled.set(true);
            return true;
        });
        when(bulk.get()).thenThrow(new ExecutionException(cancellation));
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenThrow(new ExecutionException(cancellation));
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);

        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("k");
        assertTrue(future.cancel(true));
        assertFalse(future.cancel(true), "an already-cancelled future cannot be cancelled again");
        verify(bulk, times(1)).cancel(true);
        assertTrue(future.isCancelled());
        assertEquals(Future.State.CANCELLED, future.state());
        // A cancelled future answers from its own decision, without waiting on the delegate.
        assertThrows(CancellationException.class, future::get);
        assertThrows(CancellationException.class, () -> future.get(1L, TimeUnit.SECONDS));
        verify(bulk, never()).get();
        verify(bulk, never()).get(anyLong(), any(TimeUnit.class));
    }

    /**
     * A normal reply can complete the delegate after cancel() has claimed the cancellation but before
     * the delegate's cancel takes effect (spymemcached then marks the completed read cancelled anyway).
     * An observer in that window must not report CANCELLED while get() still returns the reply, nor
     * return the reply from a read the cancellation then discards: it waits for the cancel to finish,
     * and every answer afterwards agrees.
     */
    @Test
    @SuppressWarnings("unchecked")
    void observersOfACancelRacingAReplyAgreeWithItsOutcome() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final AtomicBoolean replied = new AtomicBoolean();
        final AtomicBoolean cancelled = new AtomicBoolean();
        final CountDownLatch cancelling = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(bulk.isDone()).thenAnswer(invocation -> replied.get() || cancelled.get());
        when(bulk.isCancelled()).thenAnswer(invocation -> cancelled.get());
        when(bulk.cancel(true)).thenAnswer(invocation -> {
            replied.set(true); // the reply arrives just as the cancellation is being applied
            cancelling.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS));
            cancelled.set(true);
            return false; // spymemcached: no longer queued for write
        });
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            if (cancelled.get()) {
                throw new ExecutionException(new CancellationException("Cancelled"));
            }
            return Map.of("k", "v");
        });
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("k");

        final FutureTask<Boolean> canceller = new FutureTask<>(() -> future.cancel(true));
        final FutureTask<Object> observer = new FutureTask<>(() -> {
            final Future.State state = future.state();
            try {
                return List.of(state, future.get());
            } catch (final CancellationException e) {
                return List.of(state, e);
            }
        });
        final FutureTask<Object> reader = new FutureTask<>(() -> {
            try {
                return future.get();
            } catch (final CancellationException e) {
                return e;
            }
        });
        final Thread cancellerThread = new Thread(canceller);
        cancellerThread.start();
        try {
            assertTrue(cancelling.await(5, TimeUnit.SECONDS), "the cancellation must be claimed and in progress");
            final Thread observerThread = new Thread(observer);
            final Thread readerThread = new Thread(reader);
            observerThread.start();
            readerThread.start();
            com.landawn.abacus.TestSupport.awaitCondition("observer to answer or wait for the cancel",
                    () -> observer.isDone() || observerThread.getState() == Thread.State.BLOCKED);
            com.landawn.abacus.TestSupport.awaitCondition("reader to answer or wait for the cancel",
                    () -> reader.isDone() || readerThread.getState() == Thread.State.BLOCKED);
        } finally {
            finishCancel.countDown();
        }

        assertTrue(canceller.get(5, TimeUnit.SECONDS), "the cancellation took effect");
        final List<?> observed = (List<?>) observer.get(5, TimeUnit.SECONDS);
        assertEquals(Future.State.CANCELLED, observed.get(0));
        assertInstanceOf(CancellationException.class, observed.get(1), "state() said CANCELLED, so get() must not return the reply");
        assertInstanceOf(CancellationException.class, reader.get(5, TimeUnit.SECONDS), "the reply was discarded by the cancellation");
        assertTrue(future.isCancelled());
    }

    /**
     * When the client discards one node's part of a multi-server bulk read while another node's part is
     * still pending, spymemcached's bounded wait reports the discard as an ExecutionException instead of
     * a timeout. The read can never succeed, so the wrapper must cancel the pending part (as it does on a
     * timeout) instead of leaving the future RUNNING with a request queued forever.
     */
    @Test
    @SuppressWarnings("unchecked")
    void partiallyDiscardedBulkReadCancelsItsPendingPart() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection, mock(MemcachedNode.class), mock(MemcachedNode.class));

        try {
            final ContinuableFuture<Map<String, Object>> bulk = clientWithDelegate(delegate).asyncGetBulk("a", "b");
            final ArgumentCaptor<Map<MemcachedNode, Operation>> dispatched = ArgumentCaptor.forClass(Map.class);
            verify(connection).addOperations(dispatched.capture());
            final List<Operation> operations = List.copyOf(dispatched.getValue().values());
            assertEquals(2, operations.size(), "one operation per node");
            operations.get(0).cancel(); // the I/O thread discards one node's part on a lost connection

            final ExecutionException failure = assertThrows(ExecutionException.class, bulk::get);
            assertInstanceOf(CancellationException.class, failure.getCause());
            assertTrue(operations.get(1).isCancelled(), "the pending part must not stay queued");
            assertTrue(bulk.isDone(), "the failed read must not keep reporting RUNNING");
            // A client-discarded read is a failure, not a cancellation, even though cleaning it up
            // cancelled its pending part; every later get reports that same failure.
            assertFalse(bulk.isCancelled());
            assertEquals(Future.State.FAILED, bulk.state());
            assertSame(failure, assertThrows(ExecutionException.class, bulk::get));
            assertSame(failure, assertThrows(ExecutionException.class, () -> bulk.get(1L, TimeUnit.SECONDS)));
            assertFalse(bulk.cancel(true), "the read is over");
        } finally {
            delegate.shutdown();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void cancellationProbeCannotMistakeBulkFailureCleanupForCancellation() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(client.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final ExecutionException failure = new ExecutionException(new CancellationException("first node disconnected"));
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenThrow(failure);
        final Future<?> read = clientWithDelegate(client).asyncGetBulk("a", "b");
        final AtomicBoolean cancelled = new AtomicBoolean();
        when(bulk.cancel(true)).thenAnswer(invocation -> cancelled.compareAndSet(false, true));
        when(bulk.isCancelled()).thenAnswer(invocation -> {
            // Complete the failed read between the wrapper's initial state check and the
            // delegate's response to that check. Only the pending second node is cancelled.
            assertSame(failure, assertThrows(ExecutionException.class, read::get));
            return cancelled.get();
        });

        assertFalse(read.isCancelled());
        assertTrue(cancelled.get());
        assertEquals(Future.State.FAILED, read.state());
        assertSame(failure, assertThrows(ExecutionException.class, read::get));
        verify(bulk).isDone();
        verify(bulk).cancel(true);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void failedCancelProbeAllowsRetryUnlessTheOperationHasSinceCompleted(final boolean completed) throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        final IllegalStateException unavailable = new IllegalStateException("status unavailable");
        when(client.delete("key")).thenReturn(removal);
        when(removal.isDone()).thenThrow(unavailable).thenReturn(completed);
        when(removal.get()).thenReturn(true);
        final Future<Boolean> result = clientWithDelegate(client).asyncRemove("key");

        assertSame(unavailable, assertThrows(IllegalStateException.class, () -> result.cancel(true)));
        verify(removal, never()).cancel(anyBoolean());
        assertEquals(!completed, result.cancel(true));
        assertFalse(result.cancel(true));
        if (completed) {
            assertTrue(result.get());
        } else {
            assertThrows(CancellationException.class, result::get);
        }
        verify(removal, times(completed ? 0 : 1)).cancel(true);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void inFlightBulkWaitDistinguishesCallerDeadlineFromDefaultTimeoutCancellation(final boolean callerTimedOut) throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> driver = mock(BulkFuture.class);
        when(client.asyncGetBulk(any(String[].class))).thenReturn(driver);
        final Future<?> read = clientWithDelegate(client).asyncGetBulk("a");
        final TimeoutException defaultTimeout = new TimeoutException("default wait expired");
        final TimeoutException callerTimeout = new TimeoutException("caller wait expired");
        when(driver.get(25L, TimeUnit.MILLISECONDS)).thenThrow(defaultTimeout);
        when(driver.get(5L, TimeUnit.SECONDS)).thenAnswer(call -> {
            assertSame(defaultTimeout, assertThrows(ExecutionException.class, read::get).getCause());
            if (callerTimedOut) {
                throw callerTimeout;
            }
            throw new ExecutionException(new IOException("late failure"));
        });

        if (callerTimedOut) {
            assertSame(callerTimeout, assertThrows(TimeoutException.class, () -> read.get(5, TimeUnit.SECONDS)));
        } else {
            assertSame(defaultTimeout, assertThrows(CancellationException.class, () -> read.get(5, TimeUnit.SECONDS)).getCause());
        }
        assertSame(defaultTimeout, assertThrows(CancellationException.class, read::get).getCause());
        verify(driver).cancel(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void defaultBulkWaitIsBoundedWhileCancellationChecksCompletion() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> driver = mock(BulkFuture.class);
        when(client.asyncGetBulk(any(String[].class))).thenReturn(driver);
        when(driver.get(25L, TimeUnit.MILLISECONDS)).thenReturn(Map.of());
        final CountDownLatch probing = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        when(driver.isDone()).thenAnswer(call -> {
            probing.countDown();
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return false;
        });
        final Future<?> read = clientWithDelegate(client).asyncGetBulk("a");
        final FutureTask<Boolean> cancel = new FutureTask<>(() -> read.cancel(true));
        Thread.startVirtualThread(cancel);
        try {
            assertTrue(probing.await(5, TimeUnit.SECONDS));
            final ExecutionException failure = assertThrows(ExecutionException.class, read::get);
            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("concurrent cancellation"));
        } finally {
            release.countDown();
        }
        assertTrue(cancel.get(5, TimeUnit.SECONDS));
        assertThrows(CancellationException.class, read::get);
        verify(driver).cancel(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedCancelProbeDoesNotDisableSubsequentBulkTimeoutCleanup() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(client.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final TimeoutException timeout = new TimeoutException("no response");
        when(bulk.get(25L, TimeUnit.MILLISECONDS)).thenThrow(timeout);
        when(bulk.isDone()).thenThrow(new IllegalStateException("status unavailable")).thenReturn(false);
        final Future<?> read = clientWithDelegate(client).asyncGetBulk("a", "b");

        assertThrows(IllegalStateException.class, () -> read.cancel(true));
        assertSame(timeout, assertThrows(ExecutionException.class, read::get).getCause());
        assertThrows(CancellationException.class, read::get);
        verify(bulk).cancel(true);
        verify(bulk, never()).get(0L, TimeUnit.MILLISECONDS);
    }

    @ParameterizedTest
    @CsvSource({ "false, false", "true, false", "false, true", "true, true" })
    @SuppressWarnings("unchecked")
    void failingBulkCompletionProbePreservesTheOriginalWaitFailure(final boolean timeout, final boolean error) throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(client.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final Exception failure = timeout ? new TimeoutException("wait expired") : new ExecutionException(new IOException("node failed"));
        final Throwable cleanup = error ? new AssertionError("driver status") : new IllegalStateException("status unavailable");
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenThrow(failure);
        when(bulk.isDone()).thenThrow(cleanup);

        final Future<?> read = clientWithDelegate(client).asyncGetBulk("a", "b");
        final ExecutionException result = assertThrows(ExecutionException.class, read::get);
        assertSame(failure, timeout ? result.getCause() : result);
        assertEquals(List.of(cleanup), List.of(failure.getSuppressed()));
        assertSame(result, assertThrows(ExecutionException.class, () -> read.get(0, TimeUnit.NANOSECONDS)));
        assertEquals(Future.State.FAILED, read.state());
        verify(bulk).isDone();
        verify(bulk, never()).cancel(anyBoolean());
    }

    /**
     * The bounded get's timeout cleanup must not cancel a read whose reply arrived after the wait
     * expired: another caller may already have received that reply, and a completed future must not
     * turn CANCELLED. The timed-out caller gets the reply too.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timeoutCleanupLeavesAReadThatCompletedMeanwhile() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final AtomicBoolean replied = new AtomicBoolean();
        final AtomicBoolean firstWait = new AtomicBoolean(true);
        when(bulk.isDone()).thenAnswer(invocation -> replied.get());
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            if (firstWait.getAndSet(false)) {
                replied.set(true); // the reply arrives just after the wait expired
                throw new TimeoutException("bounded wait expired");
            }
            return Map.of("k", "v");
        });
        when(bulk.get()).thenReturn(Map.of("k", "v"));
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);

        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("k");
        assertEquals(Map.of("k", "v"), future.get(), "the timed-out caller receives the reply that arrived meanwhile");
        verify(bulk).get(0L, TimeUnit.MILLISECONDS);
        verify(bulk, never()).cancel(anyBoolean());
        assertFalse(future.isCancelled());
        assertEquals(Future.State.SUCCESS, future.state());
        assertEquals(Map.of("k", "v"), future.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void bulkReadThatCompletesAfterTheDefaultWaitPreservesTheOriginalFailure(final boolean secondTimeout) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final TimeoutException expired = new TimeoutException("initial wait expired");
        final TimeoutException lateTimeout = new TimeoutException("completed delegate still timed out");
        final ExecutionException lateFailure = new ExecutionException(new IllegalStateException("request failed"));
        final AtomicBoolean replied = new AtomicBoolean();
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        when(bulk.isDone()).thenAnswer(invocation -> replied.get());
        when(bulk.get(anyLong(), eq(TimeUnit.MILLISECONDS))).thenAnswer(invocation -> {
            if (!replied.getAndSet(true)) {
                throw expired;
            }
            throw secondTimeout ? lateTimeout : lateFailure;
        });

        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("k");
        final ExecutionException thrown = assertThrows(ExecutionException.class, future::get);
        if (secondTimeout) {
            assertSame(expired, thrown.getCause());
            assertEquals(List.of(lateTimeout), List.of(expired.getSuppressed()));
        } else {
            assertSame(lateFailure, thrown);
        }
        assertFalse(future.isCancelled());
        verify(bulk, never()).cancel(anyBoolean());
    }

    /**
     * A reader that obtained a reply while a cancellation of that read is being applied must not wait
     * for spymemcached's cancel to finish: its timed get must answer within its own deadline.
     */
    @Test
    @SuppressWarnings("unchecked")
    void timedGetDoesNotWaitForAnInProgressCancel() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final AtomicBoolean replied = new AtomicBoolean();
        final AtomicBoolean cancelled = new AtomicBoolean();
        final CountDownLatch cancelling = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(bulk.isDone()).thenAnswer(invocation -> replied.get() || cancelled.get());
        when(bulk.isCancelled()).thenAnswer(invocation -> cancelled.get());
        when(bulk.cancel(true)).thenAnswer(invocation -> {
            replied.set(true); // the reply arrives while the cancellation is being applied
            cancelling.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS));
            cancelled.set(true);
            return false;
        });
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenReturn(Map.of("k", "v"));
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("k");

        final Thread canceller = new Thread(() -> future.cancel(true));
        canceller.start();
        try {
            assertTrue(cancelling.await(5, TimeUnit.SECONDS), "spymemcached's cancel must be in progress");
            final FutureTask<Object> reader = new FutureTask<>(() -> {
                try {
                    return future.get(1L, TimeUnit.MILLISECONDS);
                } catch (final CancellationException e) {
                    return e;
                }
            });
            new Thread(reader).start();
            assertInstanceOf(CancellationException.class, reader.get(2, TimeUnit.SECONDS),
                    "the reader must answer at once from the decided cancellation, not after spymemcached's cancel");
            assertTrue(future.isCancelled());
            assertTrue(future.isDone());
        } finally {
            finishCancel.countDown();
            canceller.join(5_000);
        }
    }

    /**
     * spymemcached's OperationFuture.isDone() synchronizes on the operation, which its I/O thread holds
     * while it processes a reply. A cancel blocked in that call while deciding must not hold readers
     * past their deadline or make them ignore interruption.
     */
    @Test
    @SuppressWarnings("unchecked")
    void readersWaitingForADecisionKeepTheirDeadlineAndInterruptibility() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        final AtomicReference<Thread> cancellerThread = new AtomicReference<>();
        final CountDownLatch deciding = new CountDownLatch(1);
        final CountDownLatch releaseOperation = new CountDownLatch(1);
        when(removal.isDone()).thenAnswer(invocation -> {
            if (Thread.currentThread() == cancellerThread.get()) {
                deciding.countDown(); // blocked on the operation's monitor, held by the I/O thread
                assertTrue(releaseOperation.await(5, TimeUnit.SECONDS));
            }
            return false;
        });
        when(removal.get()).thenReturn(Boolean.TRUE); // the reply has arrived
        when(removal.get(anyLong(), any(TimeUnit.class))).thenReturn(Boolean.TRUE);
        when(delegate.delete("k")).thenReturn(removal);
        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("k");

        final Thread canceller = new Thread(() -> future.cancel(true));
        cancellerThread.set(canceller);
        canceller.start();
        try {
            assertTrue(deciding.await(5, TimeUnit.SECONDS), "the cancel must be deciding");

            final FutureTask<Object> timedReader = new FutureTask<>(() -> {
                try {
                    return future.get(1L, TimeUnit.MILLISECONDS);
                } catch (final TimeoutException e) {
                    return e;
                }
            });
            new Thread(timedReader).start();
            assertInstanceOf(TimeoutException.class, timedReader.get(2, TimeUnit.SECONDS), "the timed get must keep its 1 ms deadline");

            final FutureTask<Object> poll = new FutureTask<>(() -> outcomeOf(() -> future.get(Long.MIN_VALUE, TimeUnit.DAYS)));
            new Thread(poll).start();
            assertInstanceOf(TimeoutException.class, poll.get(2, TimeUnit.SECONDS), "negative timeouts must remain nonblocking after conversion");

            final FutureTask<Object> untimedReader = new FutureTask<>(() -> {
                try {
                    return future.get();
                } catch (final InterruptedException e) {
                    return e;
                }
            });
            final Thread untimedThread = new Thread(untimedReader);
            untimedThread.start();
            com.landawn.abacus.TestSupport.awaitCondition("untimed reader to wait for the decision",
                    () -> untimedThread.getState() == Thread.State.WAITING || untimedThread.getState() == Thread.State.BLOCKED);
            untimedThread.interrupt();
            assertInstanceOf(InterruptedException.class, untimedReader.get(2, TimeUnit.SECONDS), "the untimed get must stay interruptible");
        } finally {
            releaseOperation.countDown();
            canceller.join(5_000);
        }

        assertTrue(future.isCancelled(), "the cancel decided once the operation monitor was released");
    }

    /**
     * Once an explicit cancel has decided CANCELLED, callers whose waits expire afterwards (inside the
     * bounded get() or a caller-timed get) must report the cancellation too, like any later caller, even
     * while spymemcached's cancel is still running.
     */
    @Test
    @SuppressWarnings("unchecked")
    void waitsExpiringAfterAnExplicitCancelReportTheCancellation() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final AtomicBoolean cancelled = new AtomicBoolean();
        final CountDownLatch waiting = new CountDownLatch(2);
        final CountDownLatch expire = new CountDownLatch(1);
        final CountDownLatch cancelling = new CountDownLatch(1);
        final CountDownLatch finishCancel = new CountDownLatch(1);
        when(bulk.isDone()).thenAnswer(invocation -> cancelled.get());
        when(bulk.isCancelled()).thenAnswer(invocation -> cancelled.get());
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            waiting.countDown();
            assertTrue(expire.await(5, TimeUnit.SECONDS));
            throw new TimeoutException("wait expired");
        });
        when(bulk.cancel(true)).thenAnswer(invocation -> {
            cancelling.countDown();
            assertTrue(finishCancel.await(5, TimeUnit.SECONDS));
            cancelled.set(true);
            return true;
        });
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("k");

        final FutureTask<Object> boundedReader = new FutureTask<>(() -> outcomeOf(future::get));
        final FutureTask<Object> timedReader = new FutureTask<>(() -> outcomeOf(() -> future.get(5, TimeUnit.SECONDS)));
        new Thread(boundedReader).start();
        new Thread(timedReader).start();
        final Thread canceller = new Thread(() -> future.cancel(true));
        try {
            assertTrue(waiting.await(5, TimeUnit.SECONDS), "both readers must be waiting");
            canceller.start();
            assertTrue(cancelling.await(5, TimeUnit.SECONDS), "the cancellation must be decided and in progress");
            expire.countDown(); // both waits expire after the cancellation was decided

            assertInstanceOf(CancellationException.class, boundedReader.get(5, TimeUnit.SECONDS), "bounded get()");
            assertInstanceOf(CancellationException.class, timedReader.get(5, TimeUnit.SECONDS), "caller-timed get()");
            assertInstanceOf(CancellationException.class, outcomeOf(future::get), "a later get()");
        } finally {
            expire.countDown();
            finishCancel.countDown();
            canceller.join(5_000);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void singleKeyTimeoutWithoutCancellationPreservesDriverException() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        final RuntimeException timeout = new RuntimeException("Timed out waiting for operation", new TimeoutException());
        when(delegate.delete("key")).thenReturn(removal);
        when(removal.get()).thenThrow(timeout);

        // The driver's untimed get() wraps its own timeout. A completed operation must not be cancelled again.
        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("key");
        assertSame(timeout, assertThrows(RuntimeException.class, future::get));
        assertFalse(future.isCancelled());
        verify(removal, never()).cancel(anyBoolean());
    }

    @Test
    @SuppressWarnings("unchecked")
    void singleKeyTimeoutAfterExplicitCancellationReportsCancellation() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        when(delegate.delete("key")).thenReturn(removal);
        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("key");
        when(removal.get()).thenAnswer(invocation -> {
            assertTrue(future.cancel(true));
            throw new RuntimeException(new TimeoutException("operation expired"));
        });

        assertThrows(CancellationException.class, future::get);
        assertTrue(future.isCancelled());
        assertThrows(CancellationException.class, future::get);
        verify(removal).cancel(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void repeatedTimeoutDuringLateBulkReadDoesNotSuppressItself() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        final TimeoutException timeout = new TimeoutException("expired");
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            throw timeout;
        });
        when(bulk.isDone()).thenReturn(true);

        final Future<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk("key");
        assertSame(timeout, assertThrows(ExecutionException.class, future::get).getCause());
        verify(bulk, times(2)).get(anyLong(), any(TimeUnit.class));
    }

    /** Runs {@code read} and returns its result or whatever it threw. */
    private static Object outcomeOf(final java.util.concurrent.Callable<?> read) {
        try {
            return read.call();
        } catch (final Exception e) {
            return e;
        }
    }

    /**
     * A failure reply that completes an operation while its cancellation is being applied must not
     * contradict the cancellation: once cancel() returned true and the future reports CANCELLED, every
     * get throws CancellationException rather than the operation's failure.
     */
    @Test
    @SuppressWarnings("unchecked")
    void failureReplyRacingACancelIsReportedAsTheCancellation() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        final AtomicBoolean failed = new AtomicBoolean();
        final AtomicBoolean cancelled = new AtomicBoolean();
        final ExecutionException serverError = new ExecutionException(new IllegalStateException("SERVER_ERROR out of memory"));
        when(removal.isDone()).thenAnswer(invocation -> failed.get() || cancelled.get());
        when(removal.isCancelled()).thenAnswer(invocation -> cancelled.get());
        when(removal.cancel(true)).thenAnswer(invocation -> {
            failed.set(true); // the server's error reply completes the operation mid-cancel
            cancelled.set(true);
            return false;
        });
        when(removal.get()).thenThrow(serverError); // spymemcached reports an errored operation first
        when(removal.get(anyLong(), any(TimeUnit.class))).thenThrow(serverError);
        when(delegate.delete("k")).thenReturn(removal);

        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("k");
        assertTrue(future.cancel(true));
        assertTrue(future.isCancelled());
        assertEquals(Future.State.CANCELLED, future.state());
        assertThrows(CancellationException.class, future::get);
        assertThrows(CancellationException.class, () -> future.get(1L, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    @SuppressWarnings("unchecked")
    void inFlightFailureWaitsForTheCancellationDecision(final boolean timed, final boolean wrappedCancellation) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        final CancellationException observedCancellation = new CancellationException("delegate cancelled");
        final ExecutionException response = new ExecutionException(wrappedCancellation ? observedCancellation : new IllegalStateException("server error"));
        final CountDownLatch reading = new CountDownLatch(1);
        final CountDownLatch failed = new CountDownLatch(1);
        final CountDownLatch deciding = new CountDownLatch(1);
        final CountDownLatch decided = new CountDownLatch(1);
        final AtomicReference<Thread> cancellingThread = new AtomicReference<>();
        when(delegate.delete("key")).thenReturn(removal);
        when(removal.get()).thenAnswer(invocation -> {
            reading.countDown();
            assertTrue(failed.await(5, TimeUnit.SECONDS));
            throw response;
        });
        when(removal.get(anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> removal.get());
        when(removal.isDone()).thenAnswer(invocation -> {
            if (Thread.currentThread() != cancellingThread.get()) {
                return true;
            }
            deciding.countDown();
            assertTrue(decided.await(5, TimeUnit.SECONDS));
            return false;
        });

        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("key");
        final FutureTask<Object> read = new FutureTask<>(() -> outcomeOf(() -> timed ? future.get(10, TimeUnit.SECONDS) : future.get()));
        final FutureTask<Boolean> cancel = new FutureTask<>(() -> future.cancel(true));
        final Thread reader = new Thread(read, "memcached-operation-reader");
        final Thread canceller = new Thread(cancel, "memcached-operation-canceller");
        cancellingThread.set(canceller);
        reader.start();
        try {
            assertTrue(reading.await(5, TimeUnit.SECONDS));
            canceller.start();
            assertTrue(deciding.await(5, TimeUnit.SECONDS));
            failed.countDown();
            com.landawn.abacus.TestSupport.awaitCondition("reader waits for the cancellation decision",
                    () -> java.util.Arrays.stream(reader.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitDecision")));

            decided.countDown();
            assertTrue(cancel.get(5, TimeUnit.SECONDS));
            final CancellationException rejected = assertInstanceOf(CancellationException.class, read.get(5, TimeUnit.SECONDS));
            if (wrappedCancellation) {
                assertSame(observedCancellation, rejected);
            }
            assertEquals(Future.State.CANCELLED, future.state());
            verify(removal).cancel(true);
        } finally {
            failed.countDown();
            decided.countDown();
            reader.join(5_000L);
            canceller.join(5_000L);
        }
    }

    /**
     * Documents a spymemcached behavior the async methods describe: an expired caller-timed get is
     * the operation's own timeout for a single-key future, which then completes as timed out (cancel
     * can no longer affect it), while a bulk read stays pending and can still be cancelled.
     */
    @Test
    void expiredCallerTimedGetCompletesOnlyASingleKeyOperation() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final MemcachedClient delegate = offlineClient(connection);

        try {
            final SpyMemcached<Object> cache = clientWithDelegate(delegate);
            final Future<Boolean> store = cache.asyncPut("k", "v", 1_000L);
            assertThrows(TimeoutException.class, () -> store.get(1L, TimeUnit.MILLISECONDS));
            assertTrue(store.isDone(), "spymemcached completed the operation as timed out");
            assertFalse(store.cancel(true), "a completed operation cannot be cancelled");
            assertFalse(store.isCancelled());
            assertEquals(Future.State.FAILED, store.state());
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, store::get).getCause());

            final Future<Map<String, Object>> bulk = cache.asyncGetBulk("a");
            assertThrows(TimeoutException.class, () -> bulk.get(1L, TimeUnit.MILLISECONDS));
            assertFalse(bulk.isDone(), "a bulk read stays pending after a caller-timed wait");
            assertTrue(bulk.cancel(true));
            assertTrue(bulk.isCancelled());
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * The driver's isDone() checks its latch before it needs the operation's monitor, which an expiring
     * wait holds while it completes the request. A cancel() caught in between is told that the request
     * is still pending, after another caller has already been given the timeout as its outcome.
     */
    @Test
    void expiredWaitReportedDuringACancellationProbeStaysTheOutcome() throws Exception {
        final MemcachedConnection connection = mock(MemcachedConnection.class);
        final AtomicReference<Operation> sent = new AtomicReference<>();
        doAnswer(invocation -> {
            sent.set(invocation.getArgument(1));
            return null;
        }).when(connection).enqueueOperation(anyString(), any());
        final MemcachedClient delegate = offlineClient(connection);

        try {
            final Future<Object> read = clientWithDelegate(delegate).asyncGet("k");
            final FutureTask<Boolean> cancel = new FutureTask<>(() -> read.cancel(true));
            final Thread canceller = Thread.ofPlatform().daemon(true).name("memcached-read-canceller").unstarted(cancel);

            synchronized (sent.get()) {
                canceller.start();
                com.landawn.abacus.TestSupport.awaitCondition("cancel() to pass the latch check and reach the operation's monitor",
                        () -> canceller.getState() == Thread.State.BLOCKED
                                && java.util.Arrays.stream(canceller.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("isDone")));
                assertThrows(TimeoutException.class, () -> read.get(0L, TimeUnit.NANOSECONDS));
                assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, read::get).getCause());
            }

            final boolean cancelled = cancel.get(5, TimeUnit.SECONDS);
            assertInstanceOf(TimeoutException.class, assertThrows(ExecutionException.class, read::get).getCause(), "the reported failure must not change");
            assertEquals(Future.State.FAILED, read.state());
            assertFalse(read.isCancelled());
            assertFalse(cancelled, "the request had already completed");
            assertFalse(sent.get().isCancelled(), "a completed request is left alone");
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A real spymemcached client over a mocked connection that writes nothing: its futures and
     * operations are spymemcached's own, and every request stays queued for write until the test
     * completes or cancels it.
     */
    private static MemcachedClient offlineClient(final MemcachedConnection connection) throws Exception {
        final MemcachedNode node = mock(MemcachedNode.class);
        return offlineClient(connection, node, node);
    }

    /** As {@link #offlineClient(MemcachedConnection)}, with key {@code "a"} on {@code nodeA} and every other key on {@code nodeB}. */
    private static MemcachedClient offlineClient(final MemcachedConnection connection, final MemcachedNode nodeA, final MemcachedNode nodeB) throws Exception {
        final NodeLocator locator = mock(NodeLocator.class);
        when(nodeA.isActive()).thenReturn(true);
        when(nodeB.isActive()).thenReturn(true);
        when(locator.getPrimary(anyString())).thenAnswer(invocation -> "a".equals(invocation.getArgument(0)) ? nodeA : nodeB);
        when(connection.getLocator()).thenReturn(locator);
        final DefaultConnectionFactory factory = new DefaultConnectionFactory() {
            @Override
            public MemcachedConnection createConnection(final List<InetSocketAddress> addresses) {
                return connection; // No selector, socket, or network thread is created.
            }
        };
        return new MemcachedClient(factory, List.of(new InetSocketAddress("127.0.0.1", 11211)));
    }

    /** A task that calls {@code flush.get()} and returns what it threw (or {@code null}). */
    private static FutureTask<Throwable> failureOf(final Future<Boolean> flush) {
        return new FutureTask<>(() -> {
            try {
                flush.get();
                return null;
            } catch (final Throwable failure) {
                return failure;
            }
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void noArgumentGetIsBoundedWhileExplicitTimeoutPassesThrough() throws Exception {
        final Class<?> adapterType = Class.forName(SpyMemcached.class.getName() + "$DefaultTimeoutFuture");
        final Constructor<?> constructor = adapterType.getDeclaredConstructor(Future.class, long.class);
        constructor.setAccessible(true);

        final Future<String> timeoutDelegate = mock(Future.class);
        when(timeoutDelegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new TimeoutException("test timeout"));
        final Future<String> bounded = (Future<String>) constructor.newInstance(timeoutDelegate, 25L);

        final ExecutionException error = assertThrows(ExecutionException.class, bounded::get);
        assertTrue(error.getCause() instanceof TimeoutException);
        verify(timeoutDelegate).get(25L, TimeUnit.MILLISECONDS);
        verify(timeoutDelegate).cancel(true);

        final Future<String> timedDelegate = mock(Future.class);
        when(timedDelegate.get(7L, TimeUnit.SECONDS)).thenReturn("value");
        final Future<String> explicitlyTimed = (Future<String>) constructor.newInstance(timedDelegate, 25L);
        assertEquals("value", explicitlyTimed.get(7L, TimeUnit.SECONDS));
        verify(timedDelegate).get(7L, TimeUnit.SECONDS);
    }

    /**
     * Regression: every no-argument get() whose default wait expired cancelled the delegate, so
     * callers timing out together cancelled a bulk operation more than once (spymemcached's
     * Operation.cancel() reruns its completion callbacks). Only the first now cancels. A cancelled
     * delegate's ExecutionException(CancellationException) is reported as the CancellationException.
     */
    @Test
    @SuppressWarnings("unchecked")
    void boundedGetCancelsOnceAndReportsCancellation() throws Exception {
        final Class<?> adapterType = Class.forName(SpyMemcached.class.getName() + "$DefaultTimeoutFuture");
        final Constructor<?> constructor = adapterType.getDeclaredConstructor(Future.class, long.class);
        constructor.setAccessible(true);

        final Future<String> timeoutDelegate = mock(Future.class);
        final CyclicBarrier together = new CyclicBarrier(2);
        when(timeoutDelegate.get(25L, TimeUnit.MILLISECONDS)).thenAnswer(invocation -> {
            together.await(5, TimeUnit.SECONDS); // both callers' waits expire together
            throw new TimeoutException("test timeout");
        });
        final Future<String> bounded = (Future<String>) constructor.newInstance(timeoutDelegate, 25L);
        final FutureTask<Throwable> first = new FutureTask<>(() -> assertThrows(ExecutionException.class, bounded::get));
        final FutureTask<Throwable> second = new FutureTask<>(() -> assertThrows(ExecutionException.class, bounded::get));
        Thread.ofPlatform().daemon(true).start(first);
        Thread.ofPlatform().daemon(true).start(second);
        assertInstanceOf(TimeoutException.class, first.get(10, TimeUnit.SECONDS).getCause());
        assertInstanceOf(TimeoutException.class, second.get(10, TimeUnit.SECONDS).getCause());
        verify(timeoutDelegate, times(1)).cancel(true);

        final Future<String> cancelledDelegate = mock(Future.class);
        final CancellationException cancellation = new CancellationException("Cancelled");
        when(cancelledDelegate.isDone()).thenReturn(true);
        when(cancelledDelegate.isCancelled()).thenReturn(true);
        when(cancelledDelegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(cancellation));
        when(cancelledDelegate.get(1L, TimeUnit.SECONDS)).thenThrow(new ExecutionException(cancellation));
        final Future<String> cancelled = (Future<String>) constructor.newInstance(cancelledDelegate, 25L);
        assertSame(cancellation, assertThrows(CancellationException.class, cancelled::get));
        assertSame(cancellation, assertThrows(CancellationException.class, () -> cancelled.get(1L, TimeUnit.SECONDS)));
        verify(cancelledDelegate, never()).cancel(anyBoolean());
    }

    @Test
    void resultOfRejectsNullFutureWithIllegalArgumentException() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        assertThrows(IllegalArgumentException.class, () -> cache.resultOf(null));
    }

    @Test
    @SuppressWarnings("unchecked")
    void timedFutureGetPreservesNullTimeUnitContract() throws Exception {
        final Class<?> adapterType = Class.forName(SpyMemcached.class.getName() + "$DefaultTimeoutFuture");
        final Constructor<?> constructor = adapterType.getDeclaredConstructor(Future.class, long.class);
        constructor.setAccessible(true);
        final Future<String> future = (Future<String>) constructor.newInstance(new CompletableFuture<>(), 25L);

        assertThrows(NullPointerException.class, () -> future.get(1, null));
    }

    // Failures and cancellation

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
    void bulkCancellationWinsOverSubsequentDecoderFailure(final boolean timed) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(delegate.asyncGetBulk(any(String[].class))).thenReturn(bulk);
        final Future<Map<String, Object>> read = clientWithDelegate(delegate).asyncGetBulk("k");
        final RuntimeException failure = new IllegalStateException("decoding failed");
        when(bulk.get(anyLong(), any(TimeUnit.class))).thenThrow(failure).thenAnswer(invocation -> {
            assertTrue(read.cancel(true));
            throw failure;
        });

        if (timed) {
            assertSame(failure, assertThrows(RuntimeException.class, () -> read.get(1, TimeUnit.SECONDS)));
            assertThrows(CancellationException.class, () -> read.get(1, TimeUnit.SECONDS));
        } else {
            assertSame(failure, assertThrows(RuntimeException.class, read::get));
            assertThrows(CancellationException.class, read::get);
        }
        assertTrue(read.isCancelled());
    }

    @Test
    @SuppressWarnings("unchecked")
    void bulkTimeoutRetainsOriginalFailureWhenCancellationThrows() throws Exception {
        final Class<?> adapterType = Class.forName(SpyMemcached.class.getName() + "$DefaultTimeoutFuture");
        final Constructor<?> constructor = adapterType.getDeclaredConstructor(Future.class, long.class);
        constructor.setAccessible(true);

        final Future<String> delegate = mock(Future.class);
        final TimeoutException timeout = new TimeoutException("server did not respond");
        final RejectedExecutionException cancellationFailure = new RejectedExecutionException("listener executor has shut down");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(timeout);
        when(delegate.cancel(true)).thenThrow(cancellationFailure);
        final Future<String> bounded = (Future<String>) constructor.newInstance(delegate, 25L);

        final ExecutionException error = assertThrows(ExecutionException.class, bounded::get);
        assertSame(timeout, error.getCause());
        assertEquals(1, timeout.getSuppressed().length);
        assertSame(cancellationFailure, timeout.getSuppressed()[0]);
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

    // Shutdown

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

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void cancellationContractFutureAwaitsInProgressCancelDecisionWhenDelegateThrowsRuntimeException(final boolean timed) throws Exception {
        final CountDownLatch inDeciding = new CountDownLatch(1);
        final CountDownLatch finishDeciding = new CountDownLatch(1);
        final CountDownLatch getEntered = new CountDownLatch(1);
        final Future<String> delegate = mock(Future.class);
        // CancellationContractFuture holds decision == DECIDING while probing delegate.isDone().
        when(delegate.isDone()).thenAnswer(inv -> {
            inDeciding.countDown();
            assertTrue(finishDeciding.await(5, TimeUnit.SECONDS));
            return false;
        });
        when(delegate.cancel(true)).thenReturn(true);
        when(delegate.get()).thenAnswer(inv -> {
            getEntered.countDown();
            assertTrue(inDeciding.await(5, TimeUnit.SECONDS));
            throw new IllegalStateException("raced runtime exception");
        });
        when(delegate.get(1L, TimeUnit.SECONDS)).thenAnswer(inv -> {
            getEntered.countDown();
            assertTrue(inDeciding.await(5, TimeUnit.SECONDS));
            throw new IllegalStateException("raced runtime exception");
        });

        final Class<?> contractType = Class.forName(SpyMemcached.class.getName() + "$CancellationContractFuture");
        final Constructor<?> ctor = contractType.getDeclaredConstructor(Future.class);
        ctor.setAccessible(true);
        final Future<String> future = (Future<String>) ctor.newInstance(delegate);

        final AtomicReference<Throwable> observed = new AtomicReference<>();
        final Thread getter = new Thread(() -> {
            try {
                if (timed) {
                    future.get(1L, TimeUnit.SECONDS);
                } else {
                    future.get();
                }
            } catch (final Throwable t) {
                observed.set(t);
            }
        });
        getter.start();
        // Wait for getter to enter delegate.get() before cancel() enters DECIDING.
        assertTrue(getEntered.await(5, TimeUnit.SECONDS));

        final Thread canceller = new Thread(() -> future.cancel(true));
        canceller.start();
        assertTrue(inDeciding.await(5, TimeUnit.SECONDS));

        // Wait until getter has thrown RuntimeException and blocked inside awaitDecision() on DECIDING.
        com.landawn.abacus.TestSupport.awaitCondition("getter waiting for in-progress cancel decision",
                () -> getter.getState() == Thread.State.WAITING || getter.getState() == Thread.State.TIMED_WAITING);
        finishDeciding.countDown();
        canceller.join(5_000);
        getter.join(5_000);

        assertTrue(observed.get() instanceof CancellationException, "expected CancellationException, got " + observed.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void defaultTimeoutFuturePreservesTimeoutCauseOnSubsequentCancellationExceptions() throws Exception {
        final Class<?> adapterType = Class.forName(SpyMemcached.class.getName() + "$DefaultTimeoutFuture");
        final Constructor<?> constructor = adapterType.getDeclaredConstructor(Future.class, long.class);
        constructor.setAccessible(true);

        final Future<String> delegate = mock(Future.class);
        final TimeoutException timeout = new TimeoutException("timed out on server");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(timeout);
        when(delegate.cancel(true)).thenReturn(true);

        final Future<String> bounded = (Future<String>) constructor.newInstance(delegate, 25L);
        final ExecutionException first = assertThrows(ExecutionException.class, bounded::get);
        assertSame(timeout, first.getCause());

        final CancellationException second = assertThrows(CancellationException.class, bounded::get);
        assertSame(timeout, second.getCause(), "subsequent get() after TIMED_OUT should retain the original TimeoutException cause");
    }

}
