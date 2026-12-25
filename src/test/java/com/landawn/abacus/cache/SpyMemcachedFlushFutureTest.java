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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import net.spy.memcached.MemcachedClient;
import net.spy.memcached.internal.OperationFuture;

/** Cancellation, completion and deadline handling for SpyMemcached.asyncFlushAll futures. */
class SpyMemcachedFlushFutureTest {

    // cancel and isCancelled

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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> partlyCancelled = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> pending = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> completed = mock(OperationFuture.class);
        when(completed.get()).thenReturn(true);
        when(completed.isCancelled()).thenAnswer(invocation -> cancelledLater.get());
        when(delegate.flush()).thenReturn(completed);

        final Future<Boolean> done = cache.asyncFlushAll();
        assertEquals(Boolean.TRUE, done.get());
        cancelledLater.set(true);
        assertFalse(done.isCancelled());
        assertEquals(Boolean.TRUE, done.get());
    }

    // Completion and repeated get calls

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

        final OperationFuture<Boolean> unsentThenDone = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> timesOut = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> cancellable = mock(OperationFuture.class);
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

    @Test
    @SuppressWarnings("unchecked")
    void asyncFlushDistinguishesDelegateTimeoutCallerTimeoutAndUnsentRequests() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> flushOp = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> otherOp = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> unsentOp = mock(OperationFuture.class);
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

        final OperationFuture<Boolean> cancelledOp = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> timedOp = mock(OperationFuture.class);
        final CancellationException timedCancellation = new CancellationException("Cancelled");
        when(timedOp.get(anyLong(), any(TimeUnit.class))).thenThrow(new ExecutionException(timedCancellation));
        when(delegate.flush()).thenReturn(timedOp);

        final Future<Boolean> timedFlush = cache.asyncFlushAll();
        assertSame(timedCancellation, assertThrows(CancellationException.class, () -> timedFlush.get(5L, TimeUnit.SECONDS)));
        assertTrue(timedFlush.isCancelled());
        assertSame(timedCancellation, assertThrows(CancellationException.class, timedFlush::get));
        verify(timedOp, never()).get();

        // Any other execution failure is still reported as an ExecutionException.
        final OperationFuture<Boolean> failedOp = mock(OperationFuture.class);
        final ExecutionException failure = new ExecutionException(new IllegalStateException("server error"));
        when(failedOp.get()).thenThrow(failure);
        when(delegate.flush()).thenReturn(failedOp);

        final Future<Boolean> failedFlush = cache.asyncFlushAll();
        assertSame(failure, assertThrows(ExecutionException.class, failedFlush::get));
        assertFalse(failedFlush.isCancelled());
        assertSame(failure, assertThrows(ExecutionException.class, failedFlush::get));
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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

    // Timed get and polling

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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> slow = mock(OperationFuture.class);
        when(slow.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("caller timeout"));
        when(slow.get()).thenReturn(true);
        when(delegate.flush()).thenReturn(slow);

        final Future<Boolean> slowFlush = cache.asyncFlushAll();
        assertThrows(TimeoutException.class, () -> slowFlush.get(5L, TimeUnit.MILLISECONDS));
        assertFalse(slowFlush.isDone());
        assertEquals(Boolean.TRUE, slowFlush.get());
    }

    @Test
    @SuppressWarnings("unchecked")
    void timedReadUsesOnlyTheBudgetLeftAfterTheStatusCheck() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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

    // Deadlines during cancellation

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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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

    // Replies racing cancellation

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

    // Timeout cleanup, late replies and failures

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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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

    @Test
    @SuppressWarnings("unchecked")
    void timeoutCleanupRecognizesOneCancelledNodeWithOtherNodesPending() throws Exception {
        final MemcachedClient client = mock(MemcachedClient.class);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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

    // Concurrent readers during timeout cleanup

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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
    void readerArrivingDuringTimeoutCleanupGetsTheTimeoutAsCause() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
    void readerWokenByTimeoutCleanupGetsTheTimeoutAsCause() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final SpyMemcached<Object> cache = clientWithDelegate(delegate);
        final OperationFuture<Boolean> op = mock(OperationFuture.class);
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
}
