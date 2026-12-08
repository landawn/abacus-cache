package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.SpyMemcachedTestSupport.clientWithDelegate;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.LogCapture;

import net.spy.memcached.BroadcastOpFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.NodeLocator;

/** Service-free regression coverage for future handling and pre-dispatch validation. */

class SpyMemcachedFutureTest {

    // Future contracts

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
        when(otherOp.get(10L, TimeUnit.MILLISECONDS)).thenThrow(new TimeoutException("caller timeout"));
        when(delegate.flush()).thenReturn(otherOp);

        assertSame(nonTimeout, assertThrows(RuntimeException.class, () -> cache.asyncFlushAll().get()));
        assertThrows(TimeoutException.class, () -> cache.asyncFlushAll().get(10L, TimeUnit.MILLISECONDS));
        verify(otherOp, never()).cancel(true);
        verify(otherOp, never()).cancel(false);

        // Unsent queue timeout (delegate returns false or null while delegate.isDone() stays false):
        // FlushFuture must normalize null -> false and mark itself done.
        final net.spy.memcached.internal.OperationFuture<Boolean> unsentOp = mock(net.spy.memcached.internal.OperationFuture.class);
        when(unsentOp.get()).thenReturn(null);
        when(unsentOp.get(5L, TimeUnit.MILLISECONDS)).thenReturn(null);
        when(unsentOp.isDone()).thenReturn(false);
        when(delegate.flush()).thenReturn(unsentOp);

        final Future<Boolean> f1 = cache.asyncFlushAll();
        assertFalse(f1.isDone());
        assertEquals(Boolean.FALSE, f1.get());
        assertTrue(f1.isDone());

        final Future<Boolean> f2 = cache.asyncFlushAll();
        assertEquals(Boolean.FALSE, f2.get(5L, TimeUnit.MILLISECONDS));
        assertTrue(f2.isDone());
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
        when(unsentThenDone.get(5L, TimeUnit.MILLISECONDS)).thenReturn(true);
        when(unsentThenDone.isDone()).thenReturn(false);
        when(delegate.flush()).thenReturn(unsentThenDone);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertEquals(Boolean.FALSE, flush.get());
        assertTrue(flush.isDone());
        assertEquals(Boolean.FALSE, flush.get());
        assertEquals(Boolean.FALSE, flush.get(5L, TimeUnit.MILLISECONDS));
        verify(unsentThenDone, times(1)).get();
        verify(unsentThenDone, never()).get(5L, TimeUnit.MILLISECONDS);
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
        when(timedOp.get(5L, TimeUnit.MILLISECONDS)).thenThrow(new ExecutionException(timedCancellation));
        when(delegate.flush()).thenReturn(timedOp);

        final Future<Boolean> timedFlush = cache.asyncFlushAll();
        assertSame(timedCancellation, assertThrows(CancellationException.class, () -> timedFlush.get(5L, TimeUnit.MILLISECONDS)));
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
        when(partlyCancelled.get(5L, TimeUnit.MILLISECONDS)).thenThrow(new TimeoutException("caller timeout"));
        when(partlyCancelled.get()).thenThrow(new RuntimeException("Timed out waiting for operation", new TimeoutException("timed out")));
        when(delegate.flush()).thenReturn(partlyCancelled);

        final Future<Boolean> flush = cache.asyncFlushAll();
        assertTrue(flush.isCancelled());
        assertThrows(CancellationException.class, () -> flush.get(5L, TimeUnit.MILLISECONDS));
        assertThrows(CancellationException.class, flush::get);
        assertTrue(flush.isCancelled());
        assertTrue(flush.isDone());
        verify(partlyCancelled, never()).get();
        verify(partlyCancelled, never()).get(5L, TimeUnit.MILLISECONDS);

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
        when(op.get(5L, TimeUnit.SECONDS)).thenAnswer(invocation -> {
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
        when(slow.get(5L, TimeUnit.MILLISECONDS)).thenThrow(new TimeoutException("caller timeout"));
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
            // Hold the first cancellation so an unserialized second caller would arrive meanwhile.
            secondCancel.await(500, TimeUnit.MILLISECONDS);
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
            // Let the reader either finish (the old behavior) or block on the cancellation in progress.
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!reader.isDone() && readerThread.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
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

    @Test
    @SuppressWarnings("unchecked")
    void synchronousInterruptionSurvivesCancellationFailure() throws Exception {
        final SpyMemcached<Object> cache = clientWithDelegate(mock(MemcachedClient.class));
        final Future<String> delegate = mock(Future.class);
        final InterruptedException interruption = new InterruptedException("caller interrupted");
        final RejectedExecutionException cancellationFailure = new RejectedExecutionException("listener executor has shut down");
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenThrow(interruption);
        when(delegate.cancel(true)).thenThrow(cancellationFailure);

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

}
