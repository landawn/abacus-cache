/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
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
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.util.ContinuableFuture;

import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.internal.BulkFuture;
import net.spy.memcached.internal.GetFuture;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.Operation;

/** Cancellation and timeout contracts shared by single-key and bulk SpyMemcached futures. */
class SpyMemcachedOperationFutureContractTest {

    // Shared single-key and bulk contract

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
    void completedCancelledFailedAndPendingOperationsHonorTheFutureContract(final String operation) throws Exception {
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
        verify(cancelled, never()).cancel(anyBoolean());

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

    // Single-key cancellation (CancellationContractFuture)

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
            awaitCondition("reader waits for the cancellation decision",
                    () -> Arrays.stream(reader.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitDecision")));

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

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void runtimeFailureWaitsForTheInProgressCancellationDecision(final boolean timed) throws Exception {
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
        final Thread canceller = new Thread(() -> future.cancel(true));
        getter.start();
        try {
            // Wait for getter to enter delegate.get() before cancel() enters DECIDING.
            assertTrue(getEntered.await(5, TimeUnit.SECONDS));

            canceller.start();
            assertTrue(inDeciding.await(5, TimeUnit.SECONDS));

            // Wait until getter has thrown RuntimeException and blocked inside awaitDecision() on DECIDING.
            awaitCondition("getter waiting for in-progress cancel decision",
                    () -> getter.getState() == Thread.State.WAITING || getter.getState() == Thread.State.TIMED_WAITING);
            finishDeciding.countDown();
        } finally {
            inDeciding.countDown();
            finishDeciding.countDown();
            canceller.join(5_000);
            getter.join(5_000);
        }

        assertTrue(observed.get() instanceof CancellationException, "expected CancellationException, got " + observed.get());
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
        Thread timedReaderThread = null;
        Thread pollThread = null;
        Thread untimedThread = null;
        try {
            assertTrue(deciding.await(5, TimeUnit.SECONDS), "the cancel must be deciding");

            final FutureTask<Object> timedReader = new FutureTask<>(() -> {
                try {
                    return future.get(1L, TimeUnit.MILLISECONDS);
                } catch (final TimeoutException e) {
                    return e;
                }
            });
            timedReaderThread = new Thread(timedReader);
            timedReaderThread.start();
            assertInstanceOf(TimeoutException.class, timedReader.get(2, TimeUnit.SECONDS), "the timed get must keep its 1 ms deadline");

            final FutureTask<Object> poll = new FutureTask<>(() -> outcomeOf(() -> future.get(Long.MIN_VALUE, TimeUnit.DAYS)));
            pollThread = new Thread(poll);
            pollThread.start();
            assertInstanceOf(TimeoutException.class, poll.get(2, TimeUnit.SECONDS), "negative timeouts must remain nonblocking after conversion");

            final FutureTask<Object> untimedReader = new FutureTask<>(() -> {
                try {
                    return future.get();
                } catch (final InterruptedException e) {
                    return e;
                }
            });
            untimedThread = new Thread(untimedReader);
            untimedThread.start();
            final Thread untimedRef = untimedThread;
            awaitCondition("untimed reader to wait for the decision",
                    () -> untimedRef.getState() == Thread.State.WAITING || untimedRef.getState() == Thread.State.BLOCKED);
            untimedThread.interrupt();
            assertInstanceOf(InterruptedException.class, untimedReader.get(2, TimeUnit.SECONDS), "the untimed get must stay interruptible");
        } finally {
            releaseOperation.countDown();
            canceller.join(5_000);
            if (timedReaderThread != null) {
                timedReaderThread.join(5_000);
            }
            if (pollThread != null) {
                pollThread.join(5_000);
            }
            if (untimedThread != null) {
                untimedThread.join(5_000);
            }
        }

        assertTrue(future.isCancelled(), "the cancel decided once the operation monitor was released");
    }

    // Single-key timed get and deadlines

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
    void singleKeyNonTimeoutRuntimeFailureRethrowsWithoutRecordingOutcome() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        final IllegalStateException failure = new IllegalStateException("unexpected driver failure");
        when(delegate.delete("key")).thenReturn(removal);
        when(removal.get()).thenThrow(failure).thenReturn(Boolean.TRUE);

        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("key");
        assertSame(failure, assertThrows(IllegalStateException.class, future::get));
        assertFalse(future.isCancelled());
        assertTrue(future.get());
        verify(removal, never()).cancel(anyBoolean());
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @SuppressWarnings("unchecked")
    void inFlightExecutionFailureReturnsReplyAlreadyReportedByAnotherCaller(final boolean timed) throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final OperationFuture<Boolean> removal = mock(OperationFuture.class);
        when(delegate.delete("key")).thenReturn(removal);
        when(removal.isDone()).thenReturn(true);
        final Future<Boolean> future = clientWithDelegate(delegate).asyncRemove("key");
        final ExecutionException lateFailure = new ExecutionException(new TimeoutException("late timeout"));
        if (timed) {
            when(removal.get()).thenReturn(Boolean.TRUE);
            when(removal.get(1L, TimeUnit.SECONDS)).thenAnswer(_ -> {
                assertTrue(future.get());
                throw lateFailure;
            });
            assertTrue(future.get(1L, TimeUnit.SECONDS));
        } else {
            when(removal.get(1L, TimeUnit.SECONDS)).thenReturn(Boolean.TRUE);
            when(removal.get()).thenAnswer(_ -> {
                assertTrue(future.get(1L, TimeUnit.SECONDS));
                throw lateFailure;
            });
            assertTrue(future.get());
        }
        assertTrue(future.get());
        assertEquals(Future.State.SUCCESS, future.state());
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

        final Future<Object> read = clientWithDelegate(delegate).asyncGet("k");
        final FutureTask<Boolean> cancel = new FutureTask<>(() -> read.cancel(true));
        final Thread canceller = Thread.ofPlatform().daemon(true).name("memcached-read-canceller").unstarted(cancel);
        try {
            synchronized (sent.get()) {
                canceller.start();
                awaitCondition("cancel() to pass the latch check and reach the operation's monitor", () -> canceller.getState() == Thread.State.BLOCKED
                        && Arrays.stream(canceller.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("isDone")));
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
            canceller.join(5_000);
            delegate.shutdown();
        }
    }

    // Bulk cancellation and driver discards (DefaultTimeoutFuture)

    @Test
    @SuppressWarnings({ "unchecked", "rawtypes" })
    void bulkFutureForwardsCompletionAndCancellation() throws Exception {
        final MemcachedClient delegate = mock(MemcachedClient.class);
        final BulkFuture<Map<String, Object>> bulk = mock(BulkFuture.class);
        when(delegate.asyncGetBulk(any(Collection.class))).thenReturn(bulk);
        when(bulk.cancel(true)).thenReturn(true);
        final ContinuableFuture<Map<String, Object>> future = clientWithDelegate(delegate).asyncGetBulk(List.of());
        assertFalse(future.isDone());
        assertFalse(future.isCancelled());
        assertTrue(future.cancel(true));
        when(bulk.isDone()).thenReturn(true);
        when(bulk.isCancelled()).thenReturn(true);
        assertTrue(future.isDone());
        assertTrue(future.isCancelled());
        verify(bulk).cancel(true);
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
        Thread observerThread = null;
        Thread readerThread = null;
        cancellerThread.start();
        try {
            assertTrue(cancelling.await(5, TimeUnit.SECONDS), "the cancellation must be claimed and in progress");
            observerThread = new Thread(observer);
            readerThread = new Thread(reader);
            observerThread.start();
            readerThread.start();
            final Thread observerRef = observerThread;
            final Thread readerRef = readerThread;
            awaitCondition("observer to answer or wait for the cancel", () -> observer.isDone() || observerRef.getState() == Thread.State.BLOCKED);
            awaitCondition("reader to answer or wait for the cancel", () -> reader.isDone() || readerRef.getState() == Thread.State.BLOCKED);

            finishCancel.countDown();
            assertTrue(canceller.get(5, TimeUnit.SECONDS), "the cancellation took effect");
            final List<?> observed = (List<?>) observer.get(5, TimeUnit.SECONDS);
            assertEquals(Future.State.CANCELLED, observed.get(0));
            assertInstanceOf(CancellationException.class, observed.get(1), "state() said CANCELLED, so get() must not return the reply");
            assertInstanceOf(CancellationException.class, reader.get(5, TimeUnit.SECONDS), "the reply was discarded by the cancellation");
        } finally {
            finishCancel.countDown();
            cancellerThread.join(5_000);
            if (observerThread != null) {
                observerThread.join(5_000);
            }
            if (readerThread != null) {
                readerThread.join(5_000);
            }
        }

        assertTrue(future.isCancelled());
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
        Thread readerThread = null;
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
            readerThread = new Thread(reader);
            readerThread.start();
            assertInstanceOf(CancellationException.class, reader.get(2, TimeUnit.SECONDS),
                    "the reader must answer at once from the decided cancellation, not after spymemcached's cancel");
            assertTrue(future.isCancelled());
            assertTrue(future.isDone());
        } finally {
            finishCancel.countDown();
            canceller.join(5_000);
            if (readerThread != null) {
                readerThread.join(5_000);
            }
        }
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
        final Thread boundedReaderThread = new Thread(boundedReader);
        final Thread timedReaderThread = new Thread(timedReader);
        boundedReaderThread.start();
        timedReaderThread.start();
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
            boundedReaderThread.join(5_000);
            timedReaderThread.join(5_000);
            canceller.join(5_000);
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

    // Bulk get with the default timeout

    @Test
    @SuppressWarnings("unchecked")
    void noArgumentGetIsBoundedWhileExplicitTimeoutPassesThrough() throws Exception {
        final Constructor<?> constructor = defaultTimeoutFutureConstructor();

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
    @SuppressWarnings("unchecked")
    void timedFutureGetPreservesNullTimeUnitContract() throws Exception {
        final Constructor<?> constructor = defaultTimeoutFutureConstructor();
        final Future<String> future = (Future<String>) constructor.newInstance(new CompletableFuture<>(), 25L);

        assertThrows(NullPointerException.class, () -> future.get(1, null));
    }

    /**
     * Regression: every no-argument get() whose default wait expired cancelled the delegate, so
     * callers timing out together cancelled a bulk operation more than once (spymemcached's
     * Operation.cancel() reruns its completion callbacks). Only the first now cancels.
     */
    @Test
    @SuppressWarnings("unchecked")
    void simultaneousBoundedTimeoutsCancelTheDelegateOnlyOnce() throws Exception {
        final Constructor<?> constructor = defaultTimeoutFutureConstructor();

        final Future<String> timeoutDelegate = mock(Future.class);
        final CyclicBarrier together = new CyclicBarrier(2);
        when(timeoutDelegate.get(25L, TimeUnit.MILLISECONDS)).thenAnswer(invocation -> {
            together.await(5, TimeUnit.SECONDS); // both callers' waits expire together
            throw new TimeoutException("test timeout");
        });
        final Future<String> bounded = (Future<String>) constructor.newInstance(timeoutDelegate, 25L);
        final FutureTask<Throwable> first = new FutureTask<>(() -> assertThrows(ExecutionException.class, bounded::get));
        final FutureTask<Throwable> second = new FutureTask<>(() -> assertThrows(ExecutionException.class, bounded::get));
        final Thread firstThread = Thread.ofPlatform().daemon(true).start(first);
        final Thread secondThread = Thread.ofPlatform().daemon(true).start(second);
        try {
            assertInstanceOf(TimeoutException.class, first.get(10, TimeUnit.SECONDS).getCause());
            assertInstanceOf(TimeoutException.class, second.get(10, TimeUnit.SECONDS).getCause());
        } finally {
            firstThread.join(5_000);
            secondThread.join(5_000);
        }
        verify(timeoutDelegate, times(1)).cancel(true);
    }

    @Test
    @SuppressWarnings("unchecked")
    void alreadyWaitingReaderReportsItsOwnTimeoutAfterAnotherReaderCancelsTheRequest() throws Exception {
        final Future<String> delegate = mock(Future.class);
        final CountDownLatch waiting = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final TimeoutException delayedTimeout = new TimeoutException("already waiting");
        final TimeoutException winningTimeout = new TimeoutException("cancelled the request");
        // The simultaneous-expiry case can exhaust its wait budget during the cancellation decision.
        // Here the first reader stays inside the delegate until the second has published its timeout.
        when(delegate.get(25L, TimeUnit.MILLISECONDS)).thenAnswer(_ -> {
            waiting.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            throw delayedTimeout;
        }).thenAnswer(_ -> {
            throw winningTimeout;
        });
        final Future<String> bounded = (Future<String>) defaultTimeoutFutureConstructor().newInstance(delegate, 25L);
        final FutureTask<ExecutionException> first = new FutureTask<>(() -> assertThrows(ExecutionException.class, bounded::get));
        final Thread firstThread = Thread.ofPlatform().daemon(true).start(first);
        try {
            assertTrue(waiting.await(5, TimeUnit.SECONDS));
            assertSame(winningTimeout, assertThrows(ExecutionException.class, bounded::get).getCause());
            release.countDown();
            assertSame(delayedTimeout, first.get(5, TimeUnit.SECONDS).getCause());
        } finally {
            release.countDown();
            firstThread.join(5_000);
        }
        assertSame(winningTimeout, assertThrows(CancellationException.class, bounded::get).getCause());
        verify(delegate, times(1)).cancel(true);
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

    @Test
    @SuppressWarnings("unchecked")
    void laterBulkCancellationsRetainTheOriginalTimeoutCause() throws Exception {
        final Constructor<?> constructor = defaultTimeoutFutureConstructor();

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
        final Thread cancelThread = Thread.startVirtualThread(cancel);
        try {
            assertTrue(probing.await(5, TimeUnit.SECONDS));
            final ExecutionException failure = assertThrows(ExecutionException.class, read::get);
            assertInstanceOf(TimeoutException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("concurrent cancellation"));
            release.countDown();
            assertTrue(cancel.get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            cancelThread.join(5_000);
        }
        assertThrows(CancellationException.class, read::get);
        verify(driver).cancel(true);
    }

    // Bulk timeout cleanup and late replies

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

    @Test
    @SuppressWarnings("unchecked")
    void boundedWaitReportsItsOwnTimeoutWhenConcurrentCancelProbeFails() throws Exception {
        final Future<String> delegate = mock(Future.class);
        final CountDownLatch deciding = new CountDownLatch(1);
        final CountDownLatch releaseProbe = new CountDownLatch(1);
        final IllegalStateException probeFailure = new IllegalStateException("status unavailable");
        final TimeoutException waitTimeout = new TimeoutException("bounded wait expired");
        when(delegate.isDone()).thenAnswer(_ -> {
            deciding.countDown();
            assertTrue(releaseProbe.await(5, TimeUnit.SECONDS));
            throw probeFailure;
        }).thenReturn(false);
        when(delegate.get(5_000L, TimeUnit.MILLISECONDS)).thenAnswer(_ -> {
            assertTrue(deciding.await(5, TimeUnit.SECONDS));
            throw waitTimeout;
        });

        final Future<String> bounded = (Future<String>) defaultTimeoutFutureConstructor().newInstance(delegate, 5_000L);
        final FutureTask<Boolean> cancel = new FutureTask<>(() -> bounded.cancel(true));
        final FutureTask<ExecutionException> read = new FutureTask<>(() -> assertThrows(ExecutionException.class, bounded::get));
        final Thread canceller = Thread.ofPlatform().daemon(true).start(cancel);
        final Thread reader = Thread.ofPlatform().daemon(true).unstarted(read);
        try {
            assertTrue(deciding.await(5, TimeUnit.SECONDS));
            reader.start();
            awaitCondition("bounded reader waiting for the cancel probe to finish",
                    () -> reader.getState() == Thread.State.TIMED_WAITING || reader.getState() == Thread.State.WAITING);
            releaseProbe.countDown();

            assertSame(probeFailure, assertThrows(ExecutionException.class, () -> cancel.get(5, TimeUnit.SECONDS)).getCause());
            assertSame(waitTimeout, read.get(5, TimeUnit.SECONDS).getCause());
        } finally {
            deciding.countDown();
            releaseProbe.countDown();
            canceller.join(5_000);
            reader.join(5_000);
        }
        assertFalse(bounded.isCancelled());
        verify(delegate, never()).cancel(anyBoolean());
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

    @Test
    @SuppressWarnings("unchecked")
    void bulkTimeoutRetainsOriginalFailureWhenCancellationThrows() throws Exception {
        final Constructor<?> constructor = defaultTimeoutFutureConstructor();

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

    // Future adapters and outcome capture

    private static Constructor<?> defaultTimeoutFutureConstructor() throws ReflectiveOperationException {
        final Class<?> adapterType = Class.forName(SpyMemcached.class.getName() + "$DefaultTimeoutFuture");
        final Constructor<?> constructor = adapterType.getDeclaredConstructor(Future.class, long.class);
        constructor.setAccessible(true);
        return constructor;
    }

    /** Runs {@code read} and returns its result or whatever it threw. */
    private static Object outcomeOf(final Callable<?> read) {
        try {
            return read.call();
        } catch (final Exception e) {
            return e;
        }
    }
}
