/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.LoggingException;
import org.apache.logging.log4j.core.Filter;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import com.landawn.abacus.LogCapture;
import com.landawn.abacus.cache.DistributedCacheClient;
import com.landawn.abacus.cache.SpyMemcached;

import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;

class MemcachedLockTest {

    private static final String SERVER_URL = "localhost:11211";
    private MockedConstruction<SpyMemcached> construction;

    @BeforeEach
    void interceptClientConstruction() {
        construction = Mockito.mockConstruction(SpyMemcached.class);
    }

    @AfterEach
    void releaseConstructionMock() {
        construction.close();
    }

    // Construction

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = "   ")
    void nullOrBlankServerUrlIsRejectedWithIllegalArgumentException(final String serverUrl) {
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(serverUrl));
    }

    @Test
    void leaseRoutingUsesRetryFailureModeAndDefaultTimeout() {
        construction.close();
        final AtomicReference<ConnectionFactory> factory = new AtomicReference<>();
        try (MockedConstruction<MemcachedClient> clients = Mockito.mockConstruction(MemcachedClient.class,
                (client, context) -> factory.set((ConnectionFactory) context.arguments().getFirst()));
             MemcachedLock<String, String> lock = new MemcachedLock<>("127.0.0.1:11211,127.0.0.1:11212")) {
            assertEquals(FailureMode.Retry, factory.get().getFailureMode());
            assertEquals(DistributedCacheClient.DEFAULT_TIMEOUT, factory.get().getOperationTimeout());
            assertEquals(1, clients.constructed().size());
        } finally {
            construction = Mockito.mockConstruction(SpyMemcached.class);
        }
    }

    @Test
    void timeoutAndKeyPrefixConstructorsValidateAndApplyPrefix() {
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(SERVER_URL, 0L));
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(SERVER_URL, -10L));
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(SERVER_URL, (String) null));
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(SERVER_URL, ""));
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(SERVER_URL, "bad prefix"));
        assertThrows(IllegalArgumentException.class, () -> new MemcachedLock<String, String>(SERVER_URL, "ok:", 0L));
        assertEquals(0, construction.constructed().size(), "invalid arguments must fail before creating SpyMemcached");

        try (MemcachedLock<String, String> prefixed = new MemcachedLock<>(SERVER_URL, "lock:orders:", 2_500L)) {
            when(prefixed.client().add("lock:orders:42", "holder", 10_000L)).thenReturn(true);
            assertFalse(prefixed.isClosed());
            assertTrue(prefixed.tryLock("42", "holder", 10_000L));
            verify(prefixed.client()).add("lock:orders:42", "holder", 10_000L);
        }
    }

    // tryLock

    @Test
    void nonPositiveLiveTimeIsRejectedBeforeAnyNetworkOperation() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();

        assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", 0L));
        assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", -1L));
        assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", "holder", 0L));
        assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", "holder", Long.MIN_VALUE));
        verifyNoInteractions(delegate);
    }

    @Test
    void tryLockRejectsNonPositiveLiveTimeBeforeInvokingToKey() {
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final String target) {
                throw new AssertionError("toKey must not run when liveTime is non-positive");
            }
        }) {
            assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", 0L));
            assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", "holder", -5L));
        }
    }

    @Test
    void nullValueIsStoredAsTheValueLessMarker() {
        final MemcachedLock<String, Object> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<Object> delegate = lock.client();

        final ArgumentCaptor<Object> stored = ArgumentCaptor.forClass(Object.class);
        when(delegate.add(eq("target"), stored.capture(), eq(1_000L))).thenReturn(true, false);

        assertTrue(lock.tryLock("target", null, 1_000L));
        assertFalse(lock.tryLock("target", 1_000L));
        assertEquals(2, stored.getAllValues().size());
        for (final Object marker : stored.getAllValues()) {
            assertTrue(marker instanceof byte[]);
            assertEquals(0, ((byte[]) marker).length);
        }
    }

    /**
     * Acquisition, unlike release, does not clear the interrupt status: spymemcached refuses the add before
     * sending it, so the caller gets a failure without a lock, and the status stays set for its own handling.
     */
    @Test
    void acquisitionOnAnInterruptedThreadFailsWithoutClearingTheStatus() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final List<Boolean> interruptedDuringAdd = new ArrayList<>();
        when(delegate.add("key", "holder", 1_000L)).thenAnswer(invocation -> {
            interruptedDuringAdd.add(Thread.currentThread().isInterrupted());
            try {
                new CountDownLatch(0).await(1, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting to add store", e);
            }
            return true;
        });

        try (lock) {
            Thread.currentThread().interrupt();
            final RuntimeException failure = assertThrows(RuntimeException.class, () -> lock.tryLock("key", "holder", 1_000L));
            assertTrue(failure.getCause() instanceof IllegalStateException);
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(List.of(true), interruptedDuringAdd);
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void acquisitionPreservesAnUndeclaredInterruption() {
        final InterruptedException interruption = new InterruptedException("interrupted acquiring lease");
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            when(lock.client().add("key", "holder", 1_000L)).thenAnswer(invocation -> {
                throw interruption;
            });
            assertSame(interruption, assertThrows(RuntimeException.class, () -> lock.tryLock("key", "holder", 1_000L)).getCause());
            assertTrue(Thread.interrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void clientDisconnectionDuringAcquisitionPropagatesUnwrapped() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final IllegalStateException disconnected = new IllegalStateException("This Memcached client has been disconnected");
        when(lock.client().add("k", "holder", 1_000L)).thenAnswer(call -> {
            lock.close();
            throw disconnected;
        });
        assertSame(disconnected, assertThrows(IllegalStateException.class, () -> lock.tryLock("k", "holder", 1_000L)));
    }

    @ParameterizedTest
    @CsvSource({ "k, Unexpected Memcached mutation response: ERROR",
            "node:disconnected:1, Timed out waiting to add Cmd: add Key: node:disconnected:1 (max wait=10000ms)", "k, metadata serializer disconnected" })
    void concurrentCloseDoesNotMisclassifyOperationalIllegalStateExceptionAsShutdown(final String key, final String message) {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final IllegalStateException error = new IllegalStateException(message);
        when(lock.client().add(key, "holder", 1_000L)).thenAnswer(invocation -> {
            lock.close();
            throw error;
        });

        final RuntimeException wrapped = assertThrows(RuntimeException.class, () -> lock.tryLock(key, "holder", 1_000L));
        assertEquals(RuntimeException.class, wrapped.getClass());
        assertSame(error, wrapped.getCause());
    }

    // isLocked and get

    @Test
    void unreadableMetadataStillCountsAsAHeldLease() {
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            when(lock.client().containsKey("key")).thenReturn(true);
            when(lock.client().get("key")).thenThrow(new IllegalStateException("incompatible metadata"));
            assertTrue(lock.isLocked("key"));
            verify(lock.client(), never()).get(any());
            assertThrows(IllegalStateException.class, () -> lock.get("key"));
        }
    }

    @Test
    void failedPresenceCheckCannotReportAnAvailableLease() {
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            final RuntimeException unavailable = new IllegalStateException("temporary read failure");
            when(lock.client().containsKey("key")).thenThrow(unavailable);
            assertSame(unavailable, assertThrows(RuntimeException.class, () -> lock.isLocked("key")));
            verify(lock.client(), never()).get(any());
        }
    }

    @Test
    void getNormalizesTheValueLessMarkerAndIsLockedReportsPresence() {
        final MemcachedLock<String, Object> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<Object> delegate = lock.client();

        when(delegate.get("valueless")).thenReturn(new byte[0]);
        when(delegate.get("valued")).thenReturn("holder");
        when(delegate.containsKey("valueless")).thenReturn(true);
        when(delegate.containsKey("valued")).thenReturn(true);

        assertTrue(lock.isLocked("valueless"));
        assertNull(lock.get("valueless"));
        assertTrue(lock.isLocked("valued"));
        assertEquals("holder", lock.get("valued"));
        assertFalse(lock.isLocked("absent"));
        assertNull(lock.get("absent"));
    }

    @Test
    void nonEmptyByteArrayLockValuesAreReturnedUnchanged() {
        final MemcachedLock<String, Object> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<Object> delegate = lock.client();
        final byte[] value = { 1, 2 };
        when(delegate.get("key")).thenReturn(value);
        try (lock) {
            assertSame(value, lock.get("key"));
        }
    }

    // tryUnlock and unlockQuietly

    @Test
    void releasePreservesClientValidationExceptions() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final IllegalArgumentException failure = new IllegalArgumentException("invalid client key");
        when(delegate.remove("key")).thenThrow(failure);
        try (lock) {
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> lock.tryUnlock("key")));
            assertSame(failure, assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly("key")));
        }
    }

    /**
     * On a closed lock the quiet release reports {@code false} instead of throwing, so releasing in a
     * {@code finally} block cannot mask the exception thrown by the guarded critical section, and it
     * never reaches the disconnected client. (Communication failures of an open lock are covered by
     * {@link #clientFailuresArePropagatedWrappedOrSwallowedAsDocumented()}.)
     */
    @Test
    void unlockQuietlyOnAClosedLockReturnsFalseWithoutContactingTheClient() {
        final MemcachedLock<String, Long> local = new MemcachedLock<>(SERVER_URL);
        local.close();

        assertFalse(local.unlockQuietly("k"));
        verify(construction.constructed().get(0), never()).remove(any());
    }

    @Test
    void quietReleaseStillValidatesMalformedKeysAfterClose() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        lock.close();

        assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly("\uD800\uDC00\uDC00"));
        assertFalse(lock.unlockQuietly("\uD800\uDC00"));
        verify(delegate).disconnect();
    }

    @Test
    void releaseHandlesUndeclaredClientFailuresAndPreservesInterruption() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final IOException failure = new IOException("disconnected");
        when(delegate.remove("io")).thenAnswer(invocation -> {
            throw failure;
        });
        when(delegate.remove("interrupted")).thenAnswer(invocation -> {
            throw new InterruptedException();
        });

        try (lock) {
            assertFalse(lock.unlockQuietly("io"));
            assertSame(failure, assertThrows(RuntimeException.class, () -> lock.tryUnlock("io")).getCause());
            assertFalse(lock.unlockQuietly("interrupted"));
            assertTrue(Thread.interrupted());
            assertTrue(assertThrows(RuntimeException.class, () -> lock.tryUnlock("interrupted")).getCause() instanceof InterruptedException);
            assertTrue(Thread.interrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void concurrentCloseDoesNotReclassifyAnUnlockTimeoutAsAClosedLock() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final RuntimeException timeout = new RuntimeException("response timed out");
        when(delegate.remove("k")).thenAnswer(invocation -> {
            lock.close();
            throw timeout;
        });

        assertSame(timeout, assertThrows(RuntimeException.class, () -> lock.tryUnlock("k")).getCause());
    }

    // Client failure propagation and shutdown races

    /** Client failures: IAE propagates unchanged, others are wrapped (tryLock/tryUnlock) or swallowed (unlockQuietly). */
    @Test
    void clientFailuresArePropagatedWrappedOrSwallowedAsDocumented() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();

        final IllegalArgumentException tooLarge = new IllegalArgumentException("Cannot cache data larger than 8 bytes");
        when(delegate.add("rejected", "holder", 1_000L)).thenThrow(tooLarge);
        assertSame(tooLarge, assertThrows(IllegalArgumentException.class, () -> lock.tryLock("rejected", "holder", 1_000L)));

        final RuntimeException timeout = new RuntimeException("timed out");
        when(delegate.add("slow", "holder", 1_000L)).thenThrow(timeout);
        final RuntimeException wrappedLock = assertThrows(RuntimeException.class, () -> lock.tryLock("slow", "holder", 1_000L));
        assertSame(timeout, wrappedLock.getCause());

        final IllegalStateException queueFull = new IllegalStateException("queue full");
        when(delegate.remove("slow")).thenThrow(queueFull);
        final RuntimeException wrappedUnlock = assertThrows(RuntimeException.class, () -> lock.tryUnlock("slow"));
        assertSame(queueFull, wrappedUnlock.getCause());
        assertFalse(lock.unlockQuietly("slow"));

        when(delegate.remove("held")).thenReturn(true);
        assertTrue(lock.tryUnlock("held"));
        assertTrue(lock.unlockQuietly("held"));
    }

    /**
     * When close() lands concurrently during an in-flight tryLock or tryUnlock, a shutdown
     * IllegalStateException must propagate unwrapped per the documented contract.
     */
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void concurrentShutdownIllegalStatePropagatesUnwrappedForAcquireAndRelease(final boolean acquire) {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final IllegalStateException shuttingDown = new IllegalStateException("Shutting down");
        if (acquire) {
            when(delegate.add("k", "holder", 1_000L)).thenAnswer(invocation -> {
                lock.close();
                throw shuttingDown;
            });
            assertSame(shuttingDown, assertThrows(IllegalStateException.class, () -> lock.tryLock("k", "holder", 1_000L)));
        } else {
            when(delegate.remove("k")).thenAnswer(invocation -> {
                lock.close();
                throw shuttingDown;
            });
            assertSame(shuttingDown, assertThrows(IllegalStateException.class, () -> lock.tryUnlock("k")));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "This Memcached client has been disconnected", "Shutting down" })
    @ResourceLock(LogCapture.RESOURCE)
    void directClientDisconnectPropagatesShutdownIllegalStateUnwrapped(final String message) {
        try (LogCapture logs = new LogCapture(MemcachedLock.class, Level.WARN);
             MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            final SpyMemcached<String> delegate = lock.client();
            final IllegalStateException disconnected = new IllegalStateException(message);
            when(delegate.isDisconnected()).thenReturn(true);
            when(delegate.add("k", "holder", 1_000L)).thenThrow(disconnected);
            when(delegate.remove("k")).thenThrow(disconnected);

            assertSame(disconnected, assertThrows(IllegalStateException.class, () -> lock.tryLock("k", "holder", 1_000L)));
            assertSame(disconnected, assertThrows(IllegalStateException.class, () -> lock.tryUnlock("k")));
            assertTrue(logs.messages().isEmpty(), "direct disconnect must not log indeterminate-state warnings");
            assertFalse(lock.unlockQuietly("k"));

            // Operational IllegalStateExceptions still wrap even when the client is disconnected.
            final IllegalStateException operational = new IllegalStateException("queue full");
            doThrow(operational).when(delegate).add("k", "holder", 1_000L);
            final RuntimeException wrapped = assertThrows(RuntimeException.class, () -> lock.tryLock("k", "holder", 1_000L));
            assertEquals(RuntimeException.class, wrapped.getClass());
            assertSame(operational, wrapped.getCause());
        }
    }

    // Acquisition and release diagnostics

    @ParameterizedTest
    @ValueSource(strings = { "DEBUG", "OFF" })
    @ResourceLock(LogCapture.RESOURCE)
    void diagnosticsDescribeAcquisitionContentionAndCommunicationFailure(final String level) {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        when(delegate.add("key", "holder", 1000)).thenReturn(true, false).thenThrow(new IllegalStateException("offline"));
        when(delegate.remove("key")).thenReturn(true, false, true, false).thenThrow(new IllegalStateException("offline"));
        try (LogCapture logs = new LogCapture(MemcachedLock.class, Level.valueOf(level));
             lock) {
            assertTrue(lock.tryLock("key", "holder", 1000));
            assertFalse(lock.tryLock("key", "holder", 1000));
            assertTrue(lock.tryUnlock("key"));
            assertFalse(lock.tryUnlock("key"));
            assertTrue(lock.unlockQuietly("key"));
            assertFalse(lock.unlockQuietly("key"));
            assertThrows(RuntimeException.class, () -> lock.tryLock("key", "holder", 1000));
            assertThrows(RuntimeException.class, () -> lock.tryUnlock("key"));
            assertFalse(lock.unlockQuietly("key"));
            if ("DEBUG".equals(level)) {
                for (final String expected : List.of("Acquired lock", "Lock already held", "Released lock", "No lock to release",
                        "acquisition failed for key: key", "Memcached lock release failed for key: key", "Quiet Memcached lock release failed for key: key")) {
                    assertTrue(logs.messages().stream().anyMatch(message -> message.contains(expected)), expected);
                }
            } else {
                assertTrue(logs.messages().isEmpty());
            }
        }
    }

    @Test
    @ResourceLock(LogCapture.RESOURCE)
    void acquisitionWarningDistinguishesQueueRejectionFromAnUnknownLeaseOutcome() {
        try (LogCapture logs = new LogCapture(MemcachedLock.class, Level.WARN);
             MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            for (final RuntimeException failure : List.of(new IllegalStateException("Timed out waiting to add operation"),
                    new IllegalStateException("Interrupted while waiting to add operation"), new IllegalStateException(), new RuntimeException("lost reply"))) {
                doThrow(failure).when(lock.client()).add("key", "holder", 1_000L);
                assertSame(failure, assertThrows(RuntimeException.class, () -> lock.tryLock("key", "holder", 1_000L)).getCause());
            }
            final List<String> warnings = logs.messages();
            assertEquals(4, warnings.size());
            assertTrue(warnings.get(0).contains("rejected before dispatch"));
            assertTrue(warnings.get(1).contains("rejected before dispatch"));
            assertTrue(warnings.get(2).contains("acquisition state may be indeterminate"));
            assertTrue(warnings.get(3).contains("acquisition state may be indeterminate"));
        }
    }

    @Test
    @ResourceLock(LogCapture.RESOURCE)
    void interruptionInLoggingCannotTurnAnAcquiredLeaseIntoAFailure() {
        // Log4j absorbs checked failures during event delivery. A level check reaches the
        // caller directly, as it would with a logging backend written in another JVM language.
        final Configuration config = ((LoggerContext) LogManager.getContext(false)).getConfiguration();
        final Filter filter = mock(Filter.class, call -> {
            if ("filter".equals(call.getMethod().getName())) {
                if (call.getArgument(0) instanceof final Logger logger && MemcachedLock.class.getName().equals(logger.getName())) {
                    throw new InterruptedException("interrupted checking the log level");
                }
                return Filter.Result.NEUTRAL;
            }
            return Mockito.RETURNS_DEFAULTS.answer(call);
        });
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            when(lock.client().add("key", "holder", 1_000L)).thenReturn(true);
            when(lock.client().remove("key")).thenThrow(new IllegalStateException("offline"));

            config.addFilter(filter);
            try {
                assertTrue(lock.tryLock("key", "holder", 1_000L));
                assertTrue(Thread.interrupted());
                assertFalse(lock.unlockQuietly("key"));
                assertTrue(Thread.interrupted());
            } finally {
                Thread.interrupted();
                config.removeFilter(filter);
            }
        }
    }

    @Test
    @ResourceLock(LogCapture.RESOURCE)
    void debugAndWarningAppendersCannotConsumeTheInterruptDuringUnlock() {
        try (LogCapture logs = new LogCapture(MemcachedLock.class, Level.DEBUG);
             MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL)) {
            logs.addFilter(new AbstractFilter() {
                @Override
                public Result filter(final LogEvent event) {
                    Thread.interrupted(); // Simulate an appender whose queue wait consumed the interrupt.
                    return Result.NEUTRAL;
                }
            });
            when(lock.client().remove("k")).thenReturn(true);
            Thread.currentThread().interrupt();
            try {
                assertTrue(lock.tryUnlock("k"));
                assertTrue(Thread.currentThread().isInterrupted());
                lock.close();
                assertFalse(lock.unlockQuietly("k"));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertEquals(2, logs.messages().size());
            assertTrue(logs.messages().get(1).contains("has been closed"));
        }
    }

    @Test
    @ResourceLock(LogCapture.RESOURCE)
    void failedLoggingCannotChangeLeaseOutcomesOrMaskAQuietRelease() {
        try (LogCapture logs = new LogCapture(MemcachedLock.class, Level.DEBUG);
             MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL, 2_500L)) {
            final LoggingException diagnostic = logs.failOnWrite();
            final IllegalStateException refusal = new IllegalStateException("queue full", new InterruptedException());
            when(lock.client().add("key", "holder", 1_000L)).thenReturn(true, false).thenThrow(refusal);
            when(lock.client().remove("key")).thenReturn(true, false).thenThrow(new IllegalStateException("offline"));
            assertTrue(lock.tryLock("key", "holder", 1_000L));
            assertFalse(lock.tryLock("key", "holder", 1_000L));
            assertTrue(lock.tryUnlock("key"));
            assertFalse(lock.tryUnlock("key"));
            assertSame(refusal, assertThrows(RuntimeException.class, () -> lock.tryLock("key", "holder", 1_000L)).getCause());
            assertSame(refusal, assertThrows(RuntimeException.class, () -> lock.tryLock("key", "holder", 1_000L)).getCause());
            assertEquals(1, refusal.getSuppressed().length, "a reused failure must not retain one diagnostic per request");
            assertSame(diagnostic, refusal.getSuppressed()[0]);
            doThrow(diagnostic).when(lock.client()).add("same", "holder", 1_000L);
            assertSame(diagnostic, assertThrows(RuntimeException.class, () -> lock.tryLock("same", "holder", 1_000L)).getCause());
            assertEquals(0, diagnostic.getSuppressed().length);
            assertFalse(lock.unlockQuietly("key"));
            lock.close();
            assertFalse(lock.unlockQuietly("key"));
        }
    }

    // toKey and target validation

    /**
     * {@link MemcachedLock#toKey(Object)} is documented as overridable; the class must therefore not be
     * {@code final}, and an override must be reachable and used. This also covers the {@code toKey}
     * null-target rejection.
     */
    @Test
    void toKeyIsSubclassableAndRejectsNullTarget() {
        assertFalse(Modifier.isFinal(MemcachedLock.class.getModifiers()), "MemcachedLock must not be final - its Javadoc documents subclassing");

        try (NamespacedLock<String> nsLock = new NamespacedLock<>(SERVER_URL)) {
            assertEquals("ns:my-resource", nsLock.testToKey("my-resource"));
            assertThrows(IllegalArgumentException.class, () -> nsLock.testToKey(null));
        }
    }

    /**
     * A minimal subclass that namespaces keys, used to verify {@link MemcachedLock#toKey(Object)} can be
     * overridden. Its constructor builds a {@code SpyMemcached}, which the construction mock intercepts;
     * the test only exercises {@link NamespacedLock#testToKey(String)}, which is a pure transformation.
     */
    static final class NamespacedLock<V> extends MemcachedLock<String, V> {
        NamespacedLock(final String url) {
            super(url);
        }

        @Override
        protected String toKey(final String target) {
            // Delegate to super.toKey first so the base-class null check runs before namespacing.
            return "ns:" + super.toKey(target);
        }

        String testToKey(final String target) {
            return toKey(target);
        }
    }

    @Test
    void nullTargetIsRejectedWithIllegalArgumentExceptionBeforeAnyNetworkOperation() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();

        assertThrows(IllegalArgumentException.class, () -> lock.tryLock(null, 1_000L));
        assertThrows(IllegalArgumentException.class, () -> lock.tryLock(null, "holder", 1_000L));
        assertThrows(IllegalArgumentException.class, () -> lock.isLocked(null));
        assertThrows(IllegalArgumentException.class, () -> lock.get(null));
        assertThrows(IllegalArgumentException.class, () -> lock.tryUnlock(null));
        assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly(null));
        verifyNoInteractions(delegate);
    }

    @Test
    void nullTargetNeverReachesCustomKeyMapping() {
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final String target) {
                throw new AssertionError("Null target reached toKey");
            }
        }) {
            assertThrows(IllegalArgumentException.class, () -> lock.tryLock(null, 1_000L));
            assertThrows(IllegalArgumentException.class, () -> lock.isLocked(null));
            assertThrows(IllegalArgumentException.class, () -> lock.get(null));
            assertThrows(IllegalArgumentException.class, () -> lock.tryUnlock(null));
            assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly(null));
        }
    }

    @Test
    void prefixedLockRejectsTargetWhoseToStringReturnsNullInsteadOfCollidingWithLiteralNull() {
        final Object nullStringTarget = new Object() {
            @Override
            public String toString() {
                return null;
            }
        };

        try (MemcachedLock<Object, String> prefixed = new MemcachedLock<>(SERVER_URL, "lock:")) {
            assertThrows(IllegalArgumentException.class, () -> prefixed.tryLock(nullStringTarget, 1_000L));
            assertThrows(IllegalArgumentException.class, () -> prefixed.isLocked(nullStringTarget));
            assertThrows(IllegalArgumentException.class, () -> prefixed.get(nullStringTarget));
            assertThrows(IllegalArgumentException.class, () -> prefixed.tryUnlock(nullStringTarget));
            assertThrows(IllegalArgumentException.class, () -> prefixed.unlockQuietly(nullStringTarget));
            verifyNoInteractions(prefixed.client());
        }

        // Documented subclasses calling super.toKey(target) must also reject null-returning toString()
        // rather than silently concatenating into "lock:null" and colliding with literal target "null".
        try (MemcachedLock<Object, String> subclassLock = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final Object target) {
                return "lock:" + super.toKey(target);
            }
        }) {
            assertThrows(IllegalArgumentException.class, () -> subclassLock.tryLock(nullStringTarget, 1_000L));
            assertThrows(IllegalArgumentException.class, () -> subclassLock.tryUnlock(nullStringTarget));
            assertThrows(IllegalArgumentException.class, () -> subclassLock.unlockQuietly(nullStringTarget));
            verifyNoInteractions(subclassLock.client());
        }
    }

    /**
     * N.checkArg* treats a long message containing a space as the complete message, so the old
     * {@code "key returned by toKey"} argument produced an IAE whose whole message was that fragment,
     * without saying what was wrong with the key.
     */
    @Test
    void nullKeyFromOverrideIsRejectedBeforeAnyNetworkOperation() {
        try (NullKeyLock lock = new NullKeyLock()) {
            for (final IllegalArgumentException e : List.of(assertThrows(IllegalArgumentException.class, () -> lock.tryLock("target", 1_000L)),
                    assertThrows(IllegalArgumentException.class, () -> lock.isLocked("target")),
                    assertThrows(IllegalArgumentException.class, () -> lock.get("target")),
                    assertThrows(IllegalArgumentException.class, () -> lock.tryUnlock("target")),
                    assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly("target")))) {
                assertEquals("The key returned by toKey must not be null", e.getMessage());
            }
            verifyNoInteractions(lock.client());
        }
    }

    private static final class NullKeyLock extends MemcachedLock<String, String> {

        NullKeyLock() {
            super(SERVER_URL);
        }

        @Override
        protected String toKey(final String target) {
            return null;
        }
    }

    @Test
    void malformedKeyReturnedByOverrideIsRejectedAndPairedSurrogatesAreAccepted() {
        try (MemcachedLock<String, String> overridden = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final String target) {
                return "key" + (char) 0xDC00;
            }
        }) {
            assertThrows(IllegalArgumentException.class, () -> overridden.unlockQuietly("target"));
            verifyNoInteractions(overridden.client());
        }

        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final String key = "key:" + new String(Character.toChars(0x1F600));
        when(delegate.add(key, "holder", 1_000L)).thenReturn(true);
        assertTrue(lock.tryLock(key, "holder", 1_000L));
        verify(delegate).add(key, "holder", 1_000L);
    }

    @ParameterizedTest
    @MethodSource("validSupplementaryKeys")
    void acceptsSupplementaryCodePointBoundariesAndTheExactUtf8KeyLimit(final String key) {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        when(delegate.add(key, "holder", 1_000L)).thenReturn(true);
        when(delegate.remove(key)).thenReturn(true);
        assertTrue(lock.tryLock(key, "holder", 1_000L));
        assertTrue(lock.tryUnlock(key));
        verify(delegate).add(key, "holder", 1_000L);
        verify(delegate).remove(key);
    }

    private static List<String> validSupplementaryKeys() {
        final String firstSupplementary = new String(Character.toChars(Character.MIN_SUPPLEMENTARY_CODE_POINT));
        final String lastSupplementary = new String(Character.toChars(Character.MAX_CODE_POINT));
        return List.of(firstSupplementary, lastSupplementary, firstSupplementary + lastSupplementary, "a".repeat(246) + lastSupplementary,
                "prefix" + firstSupplementary + "suffix");
    }

    @ParameterizedTest
    @MethodSource("invalidClientKeys")
    void lockRejectsKeysExactlyLikeTheClient(final String key) {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);

        final String clientMessage = assertThrows(IllegalArgumentException.class, () -> SpyMemcached.checkKey(key)).getMessage();
        assertEquals(clientMessage, assertThrows(IllegalArgumentException.class, () -> lock.tryLock(key, "holder", 1_000L)).getMessage());
    }

    private static List<String> invalidClientKeys() {
        return List.of("a\uD800x", "\uDC00", "", "has space", "a".repeat(251));
    }

    @ParameterizedTest
    @MethodSource("malformedKeys")
    void malformedKeysCannotAcquireOrReleaseAnotherTargetsLease(final String key) {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        assertThrows(IllegalArgumentException.class, () -> lock.tryLock(key, 1_000));
        assertThrows(IllegalArgumentException.class, () -> lock.tryLock(key, "holder", 1_000));
        assertThrows(IllegalArgumentException.class, () -> lock.isLocked(key));
        assertThrows(IllegalArgumentException.class, () -> lock.get(key));
        assertThrows(IllegalArgumentException.class, () -> lock.tryUnlock(key));
        assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly(key));
        verifyNoInteractions(delegate);
        lock.close();
        assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly(key));
    }

    private static List<String> malformedKeys() {
        return List.of("\uD800", "\uDBFF", "\uDC00", "\uDFFF", "\uDC00\uD800", "a\uD800x", "\uD800\uD800\uDC00", "\uD800\uDC00\uDC00", "\uD800\uDC00\uDBFF",
                "a".repeat(247) + "\uDBFF\uDFFF", "key\uD800", "key\uDC00", "key\uD800x", "x".repeat(251));
    }

    // Interrupts during key derivation

    @ParameterizedTest
    @ValueSource(strings = { "tryLock", "isLocked", "get" })
    void keyDerivationCannotHideAnInterruptFromAcquisitionOrReads(final String operation) {
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final String target) {
                Thread.interrupted(); // Simulate an interruptible callback that clears the flag.
                return target;
            }
        }) {
            final List<Boolean> interruptedDuringCall = new ArrayList<>();
            when(lock.client().add(eq("key"), any(), eq(1_000L))).thenAnswer(_ -> interruptedDuringCall.add(Thread.currentThread().isInterrupted()));
            when(lock.client().containsKey("key")).thenAnswer(_ -> interruptedDuringCall.add(Thread.currentThread().isInterrupted()));
            when(lock.client().get("key")).thenAnswer(_ -> {
                interruptedDuringCall.add(Thread.currentThread().isInterrupted());
                return "holder";
            });

            Thread.currentThread().interrupt();
            try {
                invoke(lock, operation);
                assertEquals(List.of(true), interruptedDuringCall);
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void keyDerivationCannotConsumeAnInterruptDuringRelease(final boolean quiet) {
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final String target) {
                Thread.interrupted(); // Simulate an interruptible callback that clears the flag.
                return target;
            }
        }) {
            when(lock.client().remove("key")).thenAnswer(invocation -> {
                assertFalse(Thread.currentThread().isInterrupted());
                return true;
            });
            final Predicate<String> unlock = quiet ? lock::unlockQuietly : lock::tryUnlock;
            Thread.currentThread().interrupt();
            try {
                assertTrue(unlock.test("key"));
                assertTrue(Thread.currentThread().isInterrupted());
                assertThrows(IllegalArgumentException.class, () -> unlock.test("bad key"));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "tryLock", "isLocked", "get", "tryUnlock", "unlockQuietly" })
    void interruptedExceptionFromKeyDerivationRestoresTheInterruptStatus(final String operation) {
        final InterruptedException interrupted = new InterruptedException("key lookup interrupted");
        try (MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL) {
            @Override
            protected String toKey(final String target) {
                throw MemcachedLockTest.<RuntimeException> undeclared(interrupted);
            }
        }) {
            try {
                assertSame(interrupted, assertThrows(InterruptedException.class, () -> invoke(lock, operation)));
                assertTrue(Thread.currentThread().isInterrupted());
                verifyNoInteractions(lock.client());
            } finally {
                Thread.interrupted();
            }
        }
    }

    private static void invoke(final MemcachedLock<String, String> lock, final String operation) {
        switch (operation) {
            case "tryLock" -> lock.tryLock("key", 1_000L);
            case "isLocked" -> lock.isLocked("key");
            case "get" -> lock.get("key");
            case "tryUnlock" -> lock.tryUnlock("key");
            case "unlockQuietly" -> lock.unlockQuietly("key");
            default -> throw new AssertionError(operation);
        }
    }

    /** Throws a checked exception that the overridden method does not declare, as Kotlin code can. */
    @SuppressWarnings("unchecked")
    private static <E extends Throwable> E undeclared(final Throwable failure) throws E {
        throw (E) failure;
    }

    // Interrupts during release

    /**
     * A release in the {@code finally} block of a cancelled task runs with the interrupt status set.
     * spymemcached 2.12.3 cannot enqueue any operation on such a thread: {@code TCPMemcachedNodeImpl.addOp}
     * first calls {@code authLatch.await(...)}, which throws {@link InterruptedException} for an interrupted
     * thread even when the latch is already open, and rethrows it as
     * {@code IllegalStateException("Interrupted while waiting to add ...")}. The delegate below reproduces
     * that path, so without special handling the delete is never sent and the lease stays held until its TTL.
     */
    @Test
    void releaseFromAnInterruptedThreadIsSentAndPreservesTheInterruptStatus() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        when(delegate.remove("key")).thenAnswer(invocation -> {
            try {
                new CountDownLatch(0).await(1, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting to add delete", e);
            }
            return true;
        });

        try (lock) {
            Thread.currentThread().interrupt();
            assertTrue(lock.unlockQuietly("key"));
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(lock.tryUnlock("key"));
            assertTrue(Thread.currentThread().isInterrupted());
            verify(delegate, times(2)).remove("key");
        } finally {
            Thread.interrupted();
        }
    }

    /**
     * The interrupt status is cleared only for the delete itself and restored when the release fails:
     * {@code tryUnlock} throws and {@code unlockQuietly} returns {@code false}, both with the status set.
     */
    @Test
    void failedReleaseFromAnInterruptedThreadRestoresTheInterruptStatus() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        final List<Boolean> interruptedDuringDelete = new ArrayList<>();
        when(delegate.remove("key")).thenAnswer(invocation -> {
            interruptedDuringDelete.add(Thread.currentThread().isInterrupted());
            throw new IllegalStateException("delete failed");
        });

        try (lock) {
            Thread.currentThread().interrupt();
            final RuntimeException failure = assertThrows(RuntimeException.class, () -> lock.tryUnlock("key"));
            assertEquals("delete failed", failure.getCause().getMessage());
            assertTrue(Thread.currentThread().isInterrupted(), "tryUnlock must restore the status when it throws");

            assertFalse(lock.unlockQuietly("key"));
            assertTrue(Thread.currentThread().isInterrupted(), "unlockQuietly must restore the status when it fails");
            assertEquals(List.of(false, false), interruptedDuringDelete, "the status is cleared only while the delete runs");
        } finally {
            Thread.interrupted();
        }
    }

    /**
     * An interrupt that arrives while waiting for the server's response ends the wait: SpyMemcached
     * restores the status and throws, and the lock reports a failed release (the status stays set).
     */
    @Test
    void interruptDuringTheResponseWaitIsReportedAsAReleaseFailure() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<String> delegate = lock.client();
        when(delegate.remove("key")).thenAnswer(invocation -> {
            // Mirrors SpyMemcached.resultOf: restore the status, then throw an unchecked wrapper.
            Thread.currentThread().interrupt();
            throw new RuntimeException(new InterruptedException("response wait interrupted"));
        });

        try (lock) {
            assertFalse(Thread.currentThread().isInterrupted());
            final RuntimeException failure = assertThrows(RuntimeException.class, () -> lock.tryUnlock("key"));
            assertTrue(failure.getCause().getCause() instanceof InterruptedException);
            assertTrue(Thread.interrupted(), "the interrupt must stay visible to the caller");

            assertFalse(lock.unlockQuietly("key"));
            assertTrue(Thread.interrupted(), "the interrupt must stay visible to the caller");
        } finally {
            Thread.interrupted();
        }
    }

    // client, isClosed and close

    @Test
    void clientReturnsUnderlyingSpyMemcached() {
        final MemcachedLock<String, String> local = new MemcachedLock<>(SERVER_URL);
        assertSame(construction.constructed().get(0), local.client());
        local.close();
    }

    @Test
    void closeDisconnectsUnderlyingClientAndIsIdempotent() {
        final MemcachedLock<String, Long> local = new MemcachedLock<>(SERVER_URL);
        final SpyMemcached<?> mockedClient = construction.constructed().get(0);
        final AtomicReference<MemcachedLock<String, Long>> holder = new AtomicReference<>(local);

        doAnswer(invocation -> {
            // close() must publish its state before entering a potentially slow disconnect.
            assertThrows(IllegalStateException.class, () -> holder.get().isLocked("during-close"));
            return null;
        }).when(mockedClient).disconnect();

        local.close();
        local.close(); // idempotent even though the underlying mock remains callable

        assertTrue(local.isClosed());
        verify(mockedClient, times(1)).disconnect();
        verify(mockedClient, never()).get("during-close");
    }

    @Test
    void closeWithTimeoutValidatesNegativeTimeoutAndIsIdempotent() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        assertFalse(lock.isClosed());
        assertThrows(IllegalArgumentException.class, () -> lock.close(-1L));
        assertFalse(lock.isClosed());

        lock.close(250L);
        assertTrue(lock.isClosed());
        verify(lock.client(), times(1)).disconnect(250L);

        // Idempotent for non-negative timeout, still rejects negative timeout after close.
        lock.close(250L);
        verify(lock.client(), times(1)).disconnect(250L);
        assertThrows(IllegalArgumentException.class, () -> lock.close(-1L));
    }

    @Test
    void closeWithTimeoutDoesNotDeadlockOnExternalMonitor() throws Exception {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        // Holding the public monitor on lock must not block close(long) because it synchronizes on a private lock.
        final CountDownLatch holding = new CountDownLatch(1);
        final CountDownLatch releaseMonitor = new CountDownLatch(1);
        final Thread holder = new Thread(() -> {
            synchronized (lock) {
                holding.countDown();
                try {
                    releaseMonitor.await(5, TimeUnit.SECONDS);
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        holder.start();
        try {
            assertTrue(holding.await(5, TimeUnit.SECONDS));
            lock.close(250L);
            assertTrue(lock.isClosed());
            verify(lock.client(), times(1)).disconnect(250L);
        } finally {
            releaseMonitor.countDown();
            holder.join(5_000);
        }
    }

    @Test
    void ordinaryOperationsCheckClosedStateBeforeArguments() {
        final MemcachedLock<String, String> lock = new MemcachedLock<>(SERVER_URL);
        lock.close();

        assertThrows(IllegalStateException.class, () -> lock.tryLock("k", 1_000L));
        assertThrows(IllegalStateException.class, () -> lock.isLocked("k"));
        assertThrows(IllegalStateException.class, () -> lock.get("k"));
        assertThrows(IllegalStateException.class, () -> lock.tryUnlock("k"));
        assertThrows(IllegalStateException.class, () -> lock.tryLock(null, 1_000L));
        assertThrows(IllegalStateException.class, () -> lock.isLocked(null));
        assertThrows(IllegalStateException.class, () -> lock.get(null));
        assertThrows(IllegalStateException.class, () -> lock.tryUnlock(null));
        assertFalse(lock.unlockQuietly("valid-key"));
        assertThrows(IllegalArgumentException.class, () -> lock.unlockQuietly(null));
    }

    @Test
    void closeDuringKeyDerivationPreventsTheOperationFromReachingTheClient() {
        class ClosingLock extends MemcachedLock<String, String> {
            ClosingLock() {
                super(SERVER_URL);
            }

            @Override
            protected String toKey(final String target) {
                close();
                return target;
            }
        }

        assertThrows(IllegalStateException.class, () -> new ClosingLock().tryLock("key", 1_000));
        assertThrows(IllegalStateException.class, () -> new ClosingLock().isLocked("key"));
        assertThrows(IllegalStateException.class, () -> new ClosingLock().get("key"));
        assertThrows(IllegalStateException.class, () -> new ClosingLock().tryUnlock("key"));
        assertFalse(new ClosingLock().unlockQuietly("key"));

        for (final SpyMemcached<?> client : construction.constructed()) {
            verify(client).disconnect();
            verifyNoMoreInteractions(client);
        }
    }
}
