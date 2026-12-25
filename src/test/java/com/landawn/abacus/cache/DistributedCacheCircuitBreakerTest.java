/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.breakerState;
import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.failedCounter;
import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.intField;
import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.longField;
import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.probeInFlight;
import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.setBreakerState;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.math.BigInteger;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LoggingException;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.LogCapture;
import com.landawn.abacus.parser.KryoParser;

import net.spy.memcached.MemcachedClient;
import redis.clients.jedis.exceptions.JedisClusterOperationException;
import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisException;

/** Service-free regression coverage for {@link DistributedCache}'s circuit-breaker state. */
class DistributedCacheCircuitBreakerTest {

    @Nested
    class ReadAdmission {

        /**
         * Regression guard for the torn-state race: the failure count and its timestamp must be
         * published through one atomic holder, not through independently writable atomics.
         */
        @Test
        void circuitBreakerCountAndTimestampUseOneAtomicState() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            try {
                final Field stateField = DistributedCache.class.getDeclaredField("circuitBreaker");
                stateField.setAccessible(true);

                assertTrue(AtomicReference.class.isAssignableFrom(stateField.getType()));

                final Object state = ((AtomicReference<?>) stateField.get(cache)).get();
                final Field failedCountField = state.getClass().getDeclaredField("failedCount");
                final Field lastFailedTimeField = state.getClass().getDeclaredField("lastFailedTime");
                final Field sequenceField = state.getClass().getDeclaredField("failureSequence");
                failedCountField.setAccessible(true);
                lastFailedTimeField.setAccessible(true);
                sequenceField.setAccessible(true);
                assertEquals(0, failedCountField.getInt(state));
                assertEquals(0L, lastFailedTimeField.getLong(state));
                assertEquals(0L, sequenceField.getLong(state));
                assertThrows(NoSuchFieldException.class, () -> DistributedCache.class.getDeclaredField("failedCounter"));
                assertThrows(NoSuchFieldException.class, () -> DistributedCache.class.getDeclaredField("lastFailedTime"));
            } finally {
                cache.close();
            }
        }

        @Test
        void zeroThresholdOpensAfterFirstRecordedFailure() {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new IllegalStateException("backend unavailable"));

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);

            try {
                assertNull(cache.getOrNull("key")); // records the first failure
                assertNull(cache.getOrNull("key")); // short-circuited; no second backend call
                verify(client, times(1)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(ints = { 0, 1 })
        void firstFailureThresholdCountsOnceEvenAtSaturationAndRecoversOnAMiss(final int threshold) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new IllegalStateException("offline")).thenThrow(new IllegalStateException("offline")).thenReturn(null);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", threshold, 0);
            try {
                assertNull(cache.getOrNull("first"));
                assertNull(cache.getOrNull("second"));
                assertEquals(1, failedCounter(cache));
                assertEquals(2L, longField(breakerState(cache), "failureSequence"));
                assertNull(cache.getOrNull("missing"));
                assertEquals(0, failedCounter(cache));
                verify(client, times(3)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void zeroRetryDelayNeverFailsFastEvenWithFutureFailureTimestampAndLogsDisabledFailFast() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new RuntimeException("backend down")).thenReturn("recovered");

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.WARN)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 0L);
                try {
                    assertNull(cache.getOrNull("key"));
                    assertEquals(1, logs.messages().size());
                    assertTrue(logs.messages().get(0).contains("fail-fast is disabled (retryDelay is 0 ms)"), logs.messages().get(0));

                    // Simulate a future lastFailedTime (negative System.nanoTime() - lastFailedTime delta).
                    setBreakerState(cache, 1, System.nanoTime() + TimeUnit.SECONDS.toNanos(60));
                    assertEquals("recovered", cache.getOrNull("key"));
                    verify(client, times(2)).get(anyString());
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        void openCircuitStillValidatesKeysAndInvokesOverriddenGenerateKey() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> standard = new DistributedCache<>(client, "p:", 1, 60_000L);
            final AtomicInteger overrideCalls = new AtomicInteger();
            final DistributedCache<String, String> subclass = new DistributedCache<>(client, "p:", 1, 60_000L) {
                @Override
                protected String generateKey(final String key) {
                    overrideCalls.incrementAndGet();
                    return super.generateKey(key);
                }
            };

            try {
                setBreakerState(standard, 1, System.nanoTime());
                final Object openState = breakerState(standard);
                assertThrows(IllegalArgumentException.class, () -> standard.getOrNull(null));
                assertSame(openState, breakerState(standard));
                assertNull(standard.getOrNull("valid-key"));

                setBreakerState(subclass, 1, System.nanoTime());
                assertNull(subclass.getOrNull("valid-key"));
                assertEquals(1, overrideCalls.get());
                verify(client, never()).get(anyString());
            } finally {
                standard.close();
                subclass.close();
            }
        }

        @Test
        void nullStringRepresentationsAreRejectedWhileCircuitIsOpen() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<Optional<Object>, String> cache = new DistributedCache<>(client, "", 1, 60_000L);
            try {
                setBreakerState(cache, 1, System.nanoTime());
                final Object before = breakerState(cache);
                final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(Optional.empty()));
                assertTrue(failure.getMessage().contains("Key string representation cannot be null"));
                assertSame(before, breakerState(cache));
                verifyNoInteractions(client);
            } finally {
                cache.close();
            }
        }

        @Test
        void malformedUnicodeKeysAreRejectedWhileCircuitIsOpen() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new IllegalStateException("backend unavailable"));
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);

            try {
                assertNull(cache.getOrNull("valid"));
                final Object failedState = breakerState(cache);

                assertThrows(IllegalArgumentException.class, () -> cache.getOrNull("\uD800"));
                assertThrows(IllegalArgumentException.class, () -> cache.containsKey("\uDC00"));
                assertSame(failedState, breakerState(cache));
                verify(client, times(1)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @Test
        void customKeyGenerationCannotBypassUnicodeValidationWhileCircuitIsOpen() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L) {
                @Override
                protected String generateKey(final String key) {
                    return switch (key) {
                        case "missing" -> null;
                        case "malformed" -> "prefix:\uD800";
                        // Default UTF-8 conversion would alias an isolated surrogate to "?".
                        default -> new String(key.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
                    };
                }
            };

            try {
                setBreakerState(cache, 1, System.nanoTime());
                final Object before = breakerState(cache);
                for (final String key : List.of("\uD800", "\uDC00", "missing", "malformed")) {
                    assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(key));
                    assertThrows(IllegalArgumentException.class, () -> cache.containsKey(key));
                    assertThrows(IllegalArgumentException.class, () -> cache.put(key, "value"));
                    assertThrows(IllegalArgumentException.class, () -> cache.remove(key));
                }
                assertSame(before, breakerState(cache));
                verifyNoInteractions(client);
            } finally {
                cache.close();
            }
        }

        @Test
        void backendValidationFailureDoesNotChangeBreakerState() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final IllegalArgumentException failure = new IllegalArgumentException("encoded key too long");
            when(client.get("a2V5")).thenThrow(failure);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 2, 0);
            try {
                setBreakerState(cache, 1, System.nanoTime());
                final Object before = breakerState(cache);
                assertSame(failure, assertThrows(IllegalArgumentException.class, () -> cache.getOrNull("key")));
                assertSame(before, breakerState(cache));
            } finally {
                cache.close();
            }
        }

        /** An Error from the client is not caught: it propagates and leaves the breaker state unchanged, as documented. */
        @Test
        void clientErrorPropagatesWithoutChangingBreakerState() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final StackOverflowError failure = new StackOverflowError("decoding a deeply nested value");
            when(client.get("a2V5")).thenThrow(failure);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);

            try {
                final Object closedState = breakerState(cache);
                assertSame(failure, assertThrows(StackOverflowError.class, () -> cache.getOrNull("key")));
                assertSame(closedState, breakerState(cache));
            } finally {
                cache.close();
            }
        }

        /**
         * A read in flight when close() disconnects the client fails because of that disconnect; it must
         * not be counted, or a normal shutdown logs a spurious circuit-opened WARN.
         */
        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void readFailingAfterCloseBeganIsAMissThatDoesNotChangeBreakerState() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final AtomicReference<DistributedCache<String, String>> cacheRef = new AtomicReference<>();
            when(client.get("a2V5")).thenAnswer(invocation -> {
                cacheRef.get().close(); // close() lands while this read is in flight
                throw new IllegalStateException("Shutting down");
            });

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.WARN)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);
                cacheRef.set(cache);
                final Object closedState = breakerState(cache);

                assertNull(cache.getOrNull("key"));
                assertTrue(cache.isClosed());
                assertSame(closedState, breakerState(cache));
                assertTrue(logs.messages().isEmpty(), () -> "unexpected WARN: " + logs.messages());
            }
        }

        @Test
        void corruptKryoPayloadCountsAsReadFailureInsteadOfThrowingIllegalArgumentException() throws Exception {
            final KryoParser parser = CacheKryo.sharedParser();
            final byte[] bigIntTag = parser.encode(BigInteger.ZERO);
            final byte[] corrupt = new byte[] { bigIntTag[0], 1 };

            final DistributedCacheClient<Object> client = newClient();
            when(client.get(anyString())).thenAnswer(invocation -> CacheKryo.decode(parser, corrupt, "test"));

            final DistributedCache<String, Object> cache = new DistributedCache<>(client, "", 1, 60_000L);
            try {
                assertNull(cache.getOrNull("valid-key"), "corrupt Kryo payload must be handled as a miss/failure, not crash with NumberFormatException");
                assertEquals(1, failedCounter(cache));
            } finally {
                cache.close();
            }
        }
    }

    @Nested
    class HalfOpenProbes {

        /**
         * Once the retry window has elapsed, reads probe the backend again. The count stays capped at the
         * threshold, so a single failed probe re-opens the circuit at once; that is not a closed-to-open
         * transition, so no second WARN is logged. A successful probe closes the circuit.
         */
        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void expiredRetryWindowProbesBackendAndOneFailedProbeReopensWithoutNewWarning() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenThrow(new IllegalStateException("still unavailable")).thenReturn("value");

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.WARN)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 3, 60_000L);
                try {
                    final long expiredFailureTime = System.nanoTime() - TimeUnit.SECONDS.toNanos(61);
                    setBreakerState(cache, 3, expiredFailureTime);

                    assertNull(cache.getOrNull("key")); // probe reaches the backend and fails
                    verify(client, times(1)).get("a2V5");
                    final Object reopened = breakerState(cache);
                    assertEquals(3, intField(reopened, "failedCount"));
                    assertTrue(longField(reopened, "lastFailedTime") - expiredFailureTime > 0, "the failed probe must restart the retry window");

                    assertNull(cache.getOrNull("key")); // short-circuited by the re-opened circuit
                    verify(client, times(1)).get("a2V5");
                    assertTrue(logs.messages().isEmpty(), "re-opening an already-open circuit is not a new transition");

                    setBreakerState(cache, 3, expiredFailureTime);
                    assertEquals("value", cache.getOrNull("key")); // successful probe
                    assertEquals(0, failedCounter(cache));
                    verify(client, times(2)).get("a2V5");
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        void concurrentReadFailsFastWhileHalfOpenProbeIsInFlight() throws Exception {
            final CountDownLatch probeEntered = new CountDownLatch(1);
            final CountDownLatch releaseProbe = new CountDownLatch(1);
            final String probeKey = Base64.getEncoder().encodeToString("slow".getBytes(StandardCharsets.UTF_8));

            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenAnswer(invocation -> {
                if (probeKey.equals(invocation.getArgument(0))) {
                    probeEntered.countDown();
                    assertTrue(releaseProbe.await(5, TimeUnit.SECONDS));
                    return "slow-value";
                }
                throw new RuntimeException("backend down");
            });

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);
            final ExecutorService pool = Executors.newSingleThreadExecutor();
            try {
                // An old failure whose retry window has elapsed: one half-open probe is admitted,
                // while a concurrent read fails fast without contacting the backend.
                setBreakerState(cache, 1, System.nanoTime() - TimeUnit.SECONDS.toNanos(120));

                final Future<String> probe = pool.submit(() -> cache.getOrNull("slow"));
                assertTrue(probeEntered.await(5, TimeUnit.SECONDS));

                assertNull(cache.getOrNull("gated-while-probing"), "concurrent read must fail fast while half-open probe is in flight");
                verify(client, times(1)).get(anyString());

                releaseProbe.countDown();
                assertEquals("slow-value", probe.get(5, TimeUnit.SECONDS));
                assertEquals(0, failedCounter(cache));
            } finally {
                try {
                    releaseProbe.countDown();
                    pool.shutdownNow();
                    pool.awaitTermination(5, TimeUnit.SECONDS);
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        void halfOpenProbeSlotIsReleasedOnValidationErrorAndAllowsNextReaderToProbe() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final IllegalArgumentException validationError = new IllegalArgumentException("key too long");
            when(client.get(anyString())).thenThrow(validationError).thenReturn("recovered");

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);
            try {
                setBreakerState(cache, 1, System.nanoTime() - TimeUnit.SECONDS.toNanos(120));

                assertSame(validationError, assertThrows(IllegalArgumentException.class, () -> cache.getOrNull("bad-key")));
                assertEquals("recovered", cache.getOrNull("good-key"));
                assertEquals(0, failedCounter(cache));
                verify(client, times(2)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @Test
        @SuppressWarnings("unchecked")
        void releaseProbeRetriesOnCasContentionAndPreservesConcurrentFailure() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final IllegalArgumentException validationError = new IllegalArgumentException("key too long");
            when(client.get(anyString())).thenThrow(validationError);

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);
            final long expired = System.nanoTime() - TimeUnit.MINUTES.toNanos(2);
            setBreakerState(cache, 1, expired, 1L);

            final AtomicReference<Object> state = new AtomicReference<>(breakerState(cache));
            final var stateCtor = state.get().getClass().getDeclaredConstructor(int.class, long.class, long.class, boolean.class);
            stateCtor.setAccessible(true);
            final long concurrentFailureTime = System.nanoTime();
            final Object concurrentFailureState = stateCtor.newInstance(1, concurrentFailureTime, 2L, true);

            final AtomicReference<Object> controlled = mock(AtomicReference.class);
            final AtomicInteger casCalls = new AtomicInteger();
            when(controlled.get()).thenAnswer(invocation -> state.get());
            when(controlled.compareAndSet(any(), any())).thenAnswer(invocation -> {
                if (casCalls.incrementAndGet() == 2) {
                    // Simulate a concurrent pre-open failure advancing failureSequence while releaseProbe() runs.
                    state.set(concurrentFailureState);
                    return false;
                }
                return state.compareAndSet(invocation.getArgument(0), invocation.getArgument(1));
            });

            final Field field = DistributedCache.class.getDeclaredField("circuitBreaker");
            field.setAccessible(true);
            field.set(cache, controlled);

            try {
                assertSame(validationError, assertThrows(IllegalArgumentException.class, () -> cache.getOrNull("bad-key")));
                assertEquals(3, casCalls.get(), "probe admission, contested release retry, and final release must run");
                assertFalse(probeInFlight(cache));
                assertEquals(1, failedCounter(cache));
                assertEquals(2L, longField(breakerState(cache), "failureSequence"));
                assertEquals(concurrentFailureTime, longField(breakerState(cache), "lastFailedTime"));
            } finally {
                cache.close();
            }
        }

        /**
         * Regression: an older read admitted before the circuit opened that fails while a half-open
         * probe is running must NOT clear {@code probeInFlight} and allow a second concurrent probe,
         * and the active probe must still release {@code probeInFlight} cleanly when it finishes.
         */
        @ParameterizedTest
        @ValueSource(ints = { 1, 2 })
        void stalePreOpenFailureDoesNotReleaseActiveHalfOpenProbe(final int threshold) throws Exception {
            final CountDownLatch staleEntered = new CountDownLatch(1);
            final CountDownLatch releaseStale = new CountDownLatch(1);
            final CountDownLatch probeEntered = new CountDownLatch(1);
            final CountDownLatch releaseProbe = new CountDownLatch(1);
            final String staleEncoded = Base64.getEncoder().encodeToString("stale".getBytes(StandardCharsets.UTF_8));
            final String probeEncoded = Base64.getEncoder().encodeToString("probe".getBytes(StandardCharsets.UTF_8));
            final String thirdEncoded = Base64.getEncoder().encodeToString("third".getBytes(StandardCharsets.UTF_8));

            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenAnswer(invocation -> {
                final String k = invocation.getArgument(0);
                if (staleEncoded.equals(k)) {
                    staleEntered.countDown();
                    assertTrue(releaseStale.await(5, TimeUnit.SECONDS));
                    throw new RuntimeException("stale pre-open failure");
                }
                if (probeEncoded.equals(k)) {
                    probeEntered.countDown();
                    assertTrue(releaseProbe.await(5, TimeUnit.SECONDS));
                    return "probe-ok";
                }
                if (thirdEncoded.equals(k)) {
                    return "third-ok";
                }
                throw new RuntimeException("backend down");
            });

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", threshold, 40L);
            final ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                // 1. Stale read admitted while circuit is closed.
                final Future<String> stale = pool.submit(() -> cache.getOrNull("stale"));
                assertTrue(staleEntered.await(5, TimeUnit.SECONDS));

                // 2. Open the circuit and backdate the last failure past the retry delay.
                for (int i = 0; i < threshold; i++) {
                    assertNull(cache.getOrNull("fail-" + i));
                }
                setBreakerState(cache, threshold, System.nanoTime() - TimeUnit.SECONDS.toNanos(5));

                // 3. Half-open probe starts and blocks inside backend.
                final Future<String> probe = pool.submit(() -> cache.getOrNull("probe"));
                assertTrue(probeEntered.await(5, TimeUnit.SECONDS));

                // 4. Stale pre-open request now fails while probe is still in flight.
                releaseStale.countDown();
                assertNull(stale.get(5, TimeUnit.SECONDS));

                // 5. Wait past retryDelay (80 ms > 40 ms) while probe is STILL running: a competing reader
                //    must STILL be gated by probeInFlight and must NOT contact the backend.
                Thread.sleep(80L);
                assertNull(cache.getOrNull("third"));
                verify(client, never()).get(thirdEncoded);

                // 6. Release the probe: it completes and releases probeInFlight cleanly (despite stale failure advancing failureSequence).
                releaseProbe.countDown();
                assertEquals("probe-ok", probe.get(5, TimeUnit.SECONDS));
                assertFalse(probeInFlight(cache), "probe completion must release probeInFlight directly");
                assertEquals(1, failedCounter(cache), "the stale request failed after probe admission");
                // Wait naturally past retryDelay (40 ms) without resetting state via reflection so a stuck probe flag would fail here.
                Thread.sleep(60L);
                assertEquals("third-ok", cache.getOrNull("third"));
                verify(client, times(1)).get(thirdEncoded);
            } finally {
                try {
                    releaseStale.countDown();
                    releaseProbe.countDown();
                    pool.shutdownNow();
                    pool.awaitTermination(5, TimeUnit.SECONDS);
                } finally {
                    cache.close();
                }
            }
        }

        /**
         * Regression: with threshold 2, an older pre-open request succeeding while a half-open probe is
         * active lowers {@code failedCount} from 2 to 1 while keeping {@code probeInFlight = true}.
         * Subsequent reads must still be gated by {@code probeInFlight} until the active probe finishes.
         */
        @Test
        void olderSuccessLoweringCountBelowThresholdDoesNotAdmitConcurrentReadDuringActiveProbe() throws Exception {
            final CountDownLatch olderEntered = new CountDownLatch(1);
            final CountDownLatch releaseOlder = new CountDownLatch(1);
            final CountDownLatch probeEntered = new CountDownLatch(1);
            final CountDownLatch releaseProbe = new CountDownLatch(1);
            final String olderEncoded = Base64.getEncoder().encodeToString("older".getBytes(StandardCharsets.UTF_8));
            final String probeEncoded = Base64.getEncoder().encodeToString("probe".getBytes(StandardCharsets.UTF_8));
            final String concurrentEncoded = Base64.getEncoder().encodeToString("concurrent".getBytes(StandardCharsets.UTF_8));

            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenAnswer(invocation -> {
                final String k = invocation.getArgument(0);
                if (olderEncoded.equals(k)) {
                    olderEntered.countDown();
                    assertTrue(releaseOlder.await(5, TimeUnit.SECONDS));
                    return "older-ok";
                }
                if (probeEncoded.equals(k)) {
                    probeEntered.countDown();
                    assertTrue(releaseProbe.await(5, TimeUnit.SECONDS));
                    return "probe-ok";
                }
                if (concurrentEncoded.equals(k)) {
                    return "concurrent-ok";
                }
                throw new RuntimeException("backend down");
            });

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 2, 40L);
            final ExecutorService pool = Executors.newFixedThreadPool(2);
            try {
                // 1. One failure leaves circuit closed (failedCount=1, seq=1).
                assertNull(cache.getOrNull("fail-1"));
                // 2. Older read enters while closed (observing seq=1) and blocks.
                final Future<String> older = pool.submit(() -> cache.getOrNull("older"));
                assertTrue(olderEntered.await(5, TimeUnit.SECONDS));

                // 3. Second failure opens the circuit (failedCount=2, seq=2); wait past retryDelay without mutating failureSequence.
                assertNull(cache.getOrNull("fail-2"));
                Thread.sleep(80L);

                // 4. Half-open probe starts (probeInFlight=true) and blocks.
                final Future<String> probe = pool.submit(() -> cache.getOrNull("probe"));
                assertTrue(probeEntered.await(5, TimeUnit.SECONDS));

                // 5. Older request succeeds, reducing failedCount 2 -> 1 while probeInFlight remains true.
                releaseOlder.countDown();
                assertEquals("older-ok", older.get(5, TimeUnit.SECONDS));
                assertEquals(1, failedCounter(cache));
                assertTrue(probeInFlight(cache));

                // 6. Concurrent read must still fail fast without hitting the backend while probe is running.
                assertNull(cache.getOrNull("concurrent"));
                verify(client, never()).get(concurrentEncoded);

                // 7. Releasing the probe clears probeInFlight and restores normal traffic immediately.
                releaseProbe.countDown();
                assertEquals("probe-ok", probe.get(5, TimeUnit.SECONDS));
                assertFalse(probeInFlight(cache));
                assertEquals("concurrent-ok", cache.getOrNull("concurrent"));
                verify(client, times(1)).get(concurrentEncoded);
            } finally {
                try {
                    releaseOlder.countDown();
                    releaseProbe.countDown();
                    pool.shutdownNow();
                    pool.awaitTermination(5, TimeUnit.SECONDS);
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void failureDuringLoggingCannotReleaseANewerProbe() throws Exception {
            final CountDownLatch logging = new CountDownLatch(1);
            final CountDownLatch failLogging = new CountDownLatch(1);
            final CountDownLatch secondProbe = new CountDownLatch(1);
            final CountDownLatch finishProbe = new CountDownLatch(1);
            final LoggingException logFailure = new LoggingException("broken diagnostic");
            final DistributedCacheClient<String> client = newClient();
            final IllegalStateException backendFailure = new IllegalStateException("backend failure");
            when(client.get(anyString())).thenThrow(backendFailure).thenAnswer(_ -> {
                secondProbe.countDown();
                assertTrue(finishProbe.await(10, TimeUnit.SECONDS));
                return "recovered";
            });
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000);

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.DEBUG);
                 ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                logs.addFilter(new AbstractFilter() {
                    @Override
                    public Result filter(final LogEvent event) {
                        logging.countDown();
                        try {
                            assertTrue(failLogging.await(10, TimeUnit.SECONDS));
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        throw logFailure;
                    }
                });

                try {
                    final long expired = System.nanoTime() - TimeUnit.MINUTES.toNanos(2);
                    setBreakerState(cache, 1, expired);
                    final Future<String> first = pool.submit(() -> cache.getOrNull("first"));
                    assertTrue(logging.await(5, TimeUnit.SECONDS));
                    // The original probe has already published a new failure. Advance its retry
                    // window while the logging backend is still processing that failure.
                    setBreakerState(cache, 1, expired);
                    final Future<String> second = pool.submit(() -> cache.getOrNull("second"));
                    assertTrue(secondProbe.await(5, TimeUnit.SECONDS));
                    failLogging.countDown();
                    assertNull(first.get(5, TimeUnit.SECONDS), "a logging failure must not escape a cache miss");
                    assertSame(logFailure, backendFailure.getSuppressed()[0]);
                    assertTrue(probeInFlight(cache));
                    assertNull(cache.getOrNull("third"));
                    finishProbe.countDown();
                    assertEquals("recovered", second.get(5, TimeUnit.SECONDS));
                    verify(client, times(2)).get(anyString());
                } finally {
                    failLogging.countDown();
                    finishProbe.countDown();
                }
            } finally {
                cache.close();
            }
        }
    }

    @Nested
    class FailureRecordingAndDiagnostics {

        @Test
        @SuppressWarnings("unchecked")
        void delayedFailureCannotMoveCircuitRetryTimestampBackwards() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new IllegalStateException("backend unavailable"));
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 2, 60_000L);
            final AtomicReference<Object> state = new AtomicReference<>(breakerState(cache));
            final AtomicReference<Object> controlled = mock(AtomicReference.class);
            final AtomicBoolean firstUpdate = new AtomicBoolean(true);
            final CountDownLatch olderFailureReachedUpdate = new CountDownLatch(1);
            final CountDownLatch publishOlderFailure = new CountDownLatch(1);

            when(controlled.get()).thenAnswer(invocation -> state.get());
            when(controlled.getAndUpdate(any())).thenAnswer(invocation -> {
                final UnaryOperator<Object> update = invocation.getArgument(0);
                if (firstUpdate.compareAndSet(true, false)) {
                    olderFailureReachedUpdate.countDown();
                    assertTrue(publishOlderFailure.await(5, TimeUnit.SECONDS));
                }
                return state.getAndUpdate(update);
            });
            final Field field = DistributedCache.class.getDeclaredField("circuitBreaker");
            field.setAccessible(true);
            field.set(cache, controlled);

            final ExecutorService executor = Executors.newSingleThreadExecutor();
            try {
                final Future<?> olderFailure = executor.submit(() -> cache.getOrNull("older"));
                assertTrue(olderFailureReachedUpdate.await(5, TimeUnit.SECONDS));

                // Force a distinct clock tick after the older failure has reached its update boundary.
                final long reachedAt = System.nanoTime();
                while (System.nanoTime() == reachedAt) {
                    Thread.onSpinWait();
                }
                assertNull(cache.getOrNull("newer"));
                final long newerTimestamp = longField(state.get(), "lastFailedTime");

                publishOlderFailure.countDown();
                olderFailure.get(5, TimeUnit.SECONDS);

                assertEquals(2, intField(state.get(), "failedCount"));
                assertTrue(longField(state.get(), "lastFailedTime") - newerTimestamp >= 0,
                        "Publishing a delayed failure must not shorten the newer failure's retry window");
            } finally {
                try {
                    publishOlderFailure.countDown();
                    executor.shutdownNow();
                    executor.awaitTermination(5, TimeUnit.SECONDS);
                } finally {
                    cache.close();
                }
            }
        }

        @ParameterizedTest
        @ValueSource(ints = { 0, 1 })
        @ResourceLock(LogCapture.RESOURCE)
        void immediateRetryLogsOnlyTheFirstCircuitOpening(final int threshold) {
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenThrow(new IllegalStateException("unavailable"));
            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.WARN)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", threshold, 0);
                try {
                    assertNull(cache.getOrNull("key"));
                    assertNull(cache.getOrNull("key"));
                    verify(client, times(2)).get("a2V5");
                    assertEquals(1, logs.messages().size());
                    assertTrue(logs.messages().get(0).contains("after 1 consecutive read failure;"));
                } finally {
                    cache.close();
                }
            }
        }

        @ParameterizedTest
        @ValueSource(strings = { "DEBUG", "OFF" })
        @ResourceLock(LogCapture.RESOURCE)
        void readFailureDiagnosticsRespectLogLevel(final String level) {
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenThrow(new IllegalStateException("server unavailable"));
            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.valueOf(level))) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 2, 0);
                try {
                    assertNull(cache.getOrNull("key"));
                    assertNull(cache.getOrNull("key"));
                    if ("DEBUG".equals(level)) {
                        assertTrue(logs.messages().stream().anyMatch(message -> message.contains("2 consecutive read failures")));
                        assertTrue(logs.messages().stream().anyMatch(message -> message.contains("treated as cache miss")));
                    } else {
                        assertTrue(logs.messages().isEmpty());
                    }
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void firstReadFailureDebugLogReportsPostFailureCountOne() {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new RuntimeException("backend down"));

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.DEBUG)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 3, 60_000L);
                try {
                    assertNull(cache.getOrNull("key"));
                    assertTrue(logs.messages().stream().anyMatch(msg -> msg.contains("consecutive failure count is ~1")), () -> "messages: " + logs.messages());
                } finally {
                    cache.close();
                }
            }
        }

        /**
         * With the supported threshold {@code Integer.MAX_VALUE}, a failure after the count saturated
         * still logs the saturated post-failure count: computing {@code count + 1} before capping it
         * would overflow to {@code -2147483648}.
         */
        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void saturatedFailureCountIsLoggedWithoutOverflow() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new RuntimeException("backend down"));

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.DEBUG)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", Integer.MAX_VALUE, 60_000L);
                try {
                    // Saturated and past the retry delay, so this read probes the backend and fails again.
                    setBreakerState(cache, Integer.MAX_VALUE, System.nanoTime() - TimeUnit.MINUTES.toNanos(2));

                    assertNull(cache.getOrNull("key"));
                    verify(client).get(anyString());
                    assertEquals(Integer.MAX_VALUE, failedCounter(cache));
                    assertTrue(logs.messages().stream().anyMatch(msg -> msg.contains("consecutive failure count is ~" + Integer.MAX_VALUE)),
                            () -> "messages: " + logs.messages());
                    assertFalse(logs.messages().stream().anyMatch(msg -> msg.contains("count is ~-")), () -> "messages: " + logs.messages());
                } finally {
                    cache.close();
                }
            }
        }

        @Test
        @ResourceLock(LogCapture.RESOURCE)
        void diagnosticsDistinguishCallerInterruptsFromAnOpenCircuitWithARecoveryDelay() {
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenThrow(new IllegalStateException("read interrupted", new InterruptedException()))
                    .thenThrow(new IllegalStateException("backend unavailable"));

            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.DEBUG)) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);
                try {
                    Thread.currentThread().interrupt();
                    try {
                        assertNull(cache.getOrNull("key"));
                        assertTrue(Thread.currentThread().isInterrupted());
                    } finally {
                        Thread.interrupted();
                    }
                    assertTrue(logs.messages().stream().anyMatch(message -> message.contains("interrupted thread")));
                    assertFalse(logs.messages().stream().anyMatch(message -> message.contains("circuit breaker opened")));

                    assertNull(cache.getOrNull("key"));
                    assertNull(cache.getOrNull("key"));
                    assertTrue(logs.messages()
                            .stream()
                            .anyMatch(message -> message.contains("after 1 consecutive read failure") && message.contains("until 60000 ms have elapsed")));
                    verify(client, times(2)).get("a2V5");
                } finally {
                    cache.close();
                }
            }
        }
    }

    @Nested
    class RecoveryAfterSuccessfulReads {

        @Test
        void successClearsTheFailureRunButPreservesItsSequence() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenThrow(new IllegalStateException("backend unavailable"))
                    .thenThrow(new IllegalStateException("backend unavailable"))
                    .thenReturn("value");

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 2, 0);

            try {
                assertNull(cache.getOrNull("key"));
                assertNull(cache.getOrNull("key"));

                final Object failedState = breakerState(cache);
                assertEquals(2, intField(failedState, "failedCount"));
                assertEquals(2L, longField(failedState, "failureSequence"));

                // A zero retry delay lets the next read probe the backend immediately.
                assertEquals("value", cache.getOrNull("key"));

                final Object recoveredState = breakerState(cache);
                assertEquals(0, intField(recoveredState, "failedCount"));
                assertEquals(0L, longField(recoveredState, "lastFailedTime"));
                assertEquals(2L, longField(recoveredState, "failureSequence"));
                verify(client, times(3)).get(anyString());
            } finally {
                cache.close();
            }
        }

        /** A concurrent failure survives recovery even when its monotonic timestamp wraps. */
        @Test
        void successPreservesConcurrentFailureAcrossTimestampWrap() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 5, 60_000L);

            try {
                // Both counts are below the threshold. Simulate two consecutive ticks across
                // signed overflow without depending on the host's nanoTime origin.
                final long wrappedNewerStamp = Long.MIN_VALUE;
                setBreakerState(cache, 2, Long.MAX_VALUE);
                when(client.get(anyString())).thenAnswer(invocation -> {
                    setBreakerState(cache, 3, wrappedNewerStamp);
                    return "value";
                });
                assertEquals("value", cache.getOrNull("key"));

                final Object state = breakerState(cache);
                assertEquals(1, intField(state, "failedCount"), "a failure ahead of the success in modular time must survive it");
                assertEquals(wrappedNewerStamp, longField(state, "lastFailedTime"));
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(longs = { Long.MAX_VALUE, -1L })
        void successRetainsFailuresAcrossSignedAndUnsignedSequenceWrap(final long sequence) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 4, 60_000L);
            try {
                setBreakerState(cache, 1, System.nanoTime(), sequence);
                // Use the real failure path across the wrap. Only the failure recorded before
                // this read started should be cleared by its successful response.
                when(client.get(anyString())).thenAnswer(invocation -> {
                    assertNull(cache.getOrNull("failure 1"));
                    assertNull(cache.getOrNull("failure 2"));
                    return "value";
                }).thenThrow(new IllegalStateException("outage"));

                assertEquals("value", cache.getOrNull("slow"));
                final Object result = breakerState(cache);
                assertEquals(2, intField(result, "failedCount"));
                assertEquals(sequence + 2, longField(result, "failureSequence"));
                verify(client, times(3)).get(anyString());
            } finally {
                cache.close();
            }
        }

        /** The sequence distinguishes failures on opposite sides of a circuit check, even at the same timestamp. */
        @Test
        void successPreservesConcurrentFailureInTheSameClockTick() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            // Threshold above the seeded count so the read still reaches the backend.
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 5, 60_000L);

            try {
                // Publish another failure between the circuit check and the response. The failures
                // deliberately share one clock tick, so time alone cannot distinguish the two.
                final long newerFailureTime = System.nanoTime();
                setBreakerState(cache, 1, newerFailureTime);
                when(client.get(anyString())).thenAnswer(invocation -> {
                    setBreakerState(cache, 2, newerFailureTime);
                    return "value";
                }).thenReturn("value");
                assertEquals("value", cache.getOrNull("key"));

                final Object preservedState = breakerState(cache);
                assertEquals(1, intField(preservedState, "failedCount"), "a newer concurrent failure must survive a stale success reset");
                assertEquals(newerFailureTime, longField(preservedState, "lastFailedTime"));

                // The next read starts after both failures, so it can clear the remaining one.
                assertEquals("value", cache.getOrNull("key"));

                final Object resetState = breakerState(cache);
                assertEquals(0, intField(resetState, "failedCount"));
                assertEquals(0L, longField(resetState, "lastFailedTime"));
                verify(client, times(2)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        @SuppressWarnings("unchecked")
        void casRetryPreservesAConcurrentRecoveryDuringProbeAdmissionOrSuccess(final boolean admittingProbe) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenReturn("value");
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", admittingProbe ? 1 : 2, 1_000);
            final Object recovered = breakerState(cache);
            setBreakerState(cache, 1, System.nanoTime() - TimeUnit.SECONDS.toNanos(5));
            final AtomicReference<Object> state = new AtomicReference<>(breakerState(cache));
            final AtomicReference<Object> controlled = mock(AtomicReference.class);
            when(controlled.get()).thenAnswer(invocation -> state.get());
            when(controlled.compareAndSet(any(), any())).thenAnswer(invocation -> {
                // Another reader recovered the backend just as we attempted to claim a
                // probe or reset the failure count. Neither path should overwrite that recovery.
                state.set(recovered);
                return false;
            });
            final Field field = DistributedCache.class.getDeclaredField("circuitBreaker");
            field.setAccessible(true);
            field.set(cache, controlled);

            try {
                assertEquals("value", cache.getOrNull("key"));
                assertSame(recovered, state.get());
                assertEquals(0, intField(state.get(), "failedCount"));
                assertEquals("value", cache.getOrNull("next"));
                verify(controlled, times(1)).compareAndSet(any(), any());
                verify(client, times(2)).get(anyString());
            } finally {
                cache.close();
            }
        }

        /** Four failures precede the read. The one recorded during it cannot keep the circuit open by itself. */
        @Test
        void successKeepsOnlyTheNewerFailureNotTheRunItInterrupted() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 5, 60_000L);
            final long newerFailureTime = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            when(client.get(anyString())).thenAnswer(invocation -> {
                setBreakerState(cache, 5, newerFailureTime);
                return "value";
            }).thenReturn("next");

            try {
                setBreakerState(cache, 4, System.nanoTime() - TimeUnit.SECONDS.toNanos(60));
                assertEquals("value", cache.getOrNull("key"));

                final Object state = breakerState(cache);
                assertEquals(1, intField(state, "failedCount"), "only the failure recorded after the circuit check should survive");
                assertEquals(newerFailureTime, longField(state, "lastFailedTime"));

                // One failure since the last success is below the threshold: the circuit must stay closed.
                assertEquals("next", cache.getOrNull("key"));
                verify(client, times(2)).get(anyString());
            } finally {
                cache.close();
            }
        }

        /**
         * A success whose request started with no failure recorded leaves every failure recorded while it
         * was in flight untouched, the count included: in-flight failures reaching the threshold open the
         * circuit, and the success must not close it again.
         */
        @ParameterizedTest
        @ValueSource(ints = { 1, 3 })
        void successThatStartedWithNoRecordedFailureLeavesEveryFailureRecordedWhileInFlight(final int threshold) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", threshold, 60_000L);
            final AtomicLong inFlightFailureTime = new AtomicLong();
            when(client.get(anyString())).thenAnswer(invocation -> {
                inFlightFailureTime.set(System.nanoTime());
                setBreakerState(cache, threshold, inFlightFailureTime.get());
                return "value";
            });

            try {
                assertEquals("value", cache.getOrNull("key"));

                final Object state = breakerState(cache);
                assertEquals(threshold, intField(state, "failedCount"), "the success must not discard failures recorded while it was in flight");
                assertEquals(inFlightFailureTime.get(), longField(state, "lastFailedTime"));
                assertNull(cache.getOrNull("key"), "the circuit the in-flight failures opened must stay open");
                verify(client, times(1)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @Test
        void slowSuccessPreservesEveryNewFailureEvenAfterCountSaturates() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 3, 60_000L);
            final RuntimeException outage = new IllegalStateException("backend down");

            // Deterministically interleave the responses. The first failing request starts before
            // the circuit opens but finishes after two faster failures bring the count to the cap.
            when(client.get(anyString())).thenThrow(outage).thenAnswer(invocation -> {
                assertNull(cache.getOrNull("delayed failure"));
                return "slow success";
            }).thenAnswer(invocation -> {
                assertNull(cache.getOrNull("fast failure 1"));
                assertNull(cache.getOrNull("fast failure 2"));
                throw outage;
            }).thenThrow(outage);

            try {
                assertNull(cache.getOrNull("prior failure"));
                assertEquals("slow success", cache.getOrNull("slow"));
                assertEquals(3, failedCounter(cache));
                assertNull(cache.getOrNull("must fail fast"));
                verify(client, times(5)).get(anyString());
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void staleSuccessPreservesStateAfterAnotherReadRecovered(final boolean failsAgain) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 5, 60_000L);
            final RuntimeException outage = new IllegalStateException("backend down");
            when(client.get(anyString())).thenThrow(outage).thenAnswer(invocation -> {
                assertNull(cache.getOrNull("first failure"));
                assertEquals("recovered", cache.getOrNull("recovered"));
                if (failsAgain) {
                    assertNull(cache.getOrNull("new failure 1"));
                    assertNull(cache.getOrNull("new failure 2"));
                }
                return "slow success";
            }).thenThrow(outage).thenReturn("recovered").thenThrow(outage);

            try {
                assertNull(cache.getOrNull("prior failure"));
                assertEquals("slow success", cache.getOrNull("slow"));
                assertEquals(failsAgain ? 2 : 0, failedCounter(cache));
            } finally {
                cache.close();
            }
        }

        /**
         * Regression: a successful read sampled its "success time" only after its response, so a reader
         * preempted there looked newer than a failure another reader recorded meanwhile and reset the
         * circuit that failure had just opened. Ordering is now by request start: a slow success must
         * never erase a failure recorded while it was in flight.
         */
        @Test
        void slowSuccessDoesNotResetACircuitOpenedByAFailureRecordedWhileItWasInFlight() throws Exception {
            final CountDownLatch slowEntered = new CountDownLatch(1);
            final CountDownLatch releaseSlow = new CountDownLatch(1);
            final String slowKey = Base64.getEncoder().encodeToString("slow".getBytes(StandardCharsets.UTF_8));

            final DistributedCacheClient<String> client = newClient();
            when(client.get(anyString())).thenAnswer(invocation -> {
                if (slowKey.equals(invocation.getArgument(0))) {
                    slowEntered.countDown();
                    assertTrue(releaseSlow.await(5, TimeUnit.SECONDS));
                    return "slow-value";
                }
                throw new RuntimeException("backend down");
            });

            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);
            final ExecutorService pool = Executors.newSingleThreadExecutor();
            try {
                final Future<String> slow = pool.submit(() -> cache.getOrNull("slow"));
                assertTrue(slowEntered.await(5, TimeUnit.SECONDS));

                // While the slow read is in flight, another read fails and opens the circuit (threshold 1).
                assertNull(cache.getOrNull("bad"));

                releaseSlow.countDown();
                assertEquals("slow-value", slow.get(5, TimeUnit.SECONDS));

                // The newer failure must survive the older success: the circuit is still open and the
                // next read fails fast without contacting the backend.
                assertNull(cache.getOrNull("other"));
                verify(client, times(2)).get(anyString());
            } finally {
                try {
                    releaseSlow.countDown();
                    pool.shutdownNow();
                    pool.awaitTermination(5, TimeUnit.SECONDS);
                } finally {
                    cache.close();
                }
            }
        }
    }

    @Nested
    class CallerInterruption {

        @Test
        void readInterruptedDirectlyByACustomClientPreservesTheFlagAndBreaker() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenAnswer(_ -> {
                throw new InterruptedException("response wait interrupted");
            }).thenReturn("value");
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000L);

            try {
                final Object before = breakerState(cache);
                try {
                    assertNull(cache.getOrNull("key"));
                    assertTrue(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
                assertSame(before, breakerState(cache));
                assertEquals("value", cache.getOrNull("key"));
            } finally {
                cache.close();
            }
        }

        /**
         * A thread that keeps its interrupt flag set can fail on every read even while the
         * backend is healthy. At a threshold of zero, counting one of those failures would
         * open the circuit for all other readers.
         */
        @ParameterizedTest
        @ValueSource(strings = { "tagged-enqueue-refusal", "wrapped-interrupted-exception", "closed-by-interrupt", "interrupted-io",
                "virtual-thread-socket-closed-by-interrupt", "virtual-thread-connect-closed-by-interrupt", "cluster-fallback-suppressed-pool-wait" })
        void readFailingFromTheCallersInterruptIsAMissThatDoesNotChangeBreakerState(final String failureKind) throws Exception {
            final RuntimeException failure = interruptFailure(failureKind);
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenAnswer(invocation -> {
                if (Thread.currentThread().isInterrupted()) {
                    throw failure;
                }

                return "value";
            });
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);

            try {
                final Object closedState = breakerState(cache);
                Thread.currentThread().interrupt();

                try {
                    assertNull(cache.getOrNull("key"));
                    assertNull(cache.getOrNull("key"));
                    assertTrue(Thread.currentThread().isInterrupted(), "the caller's interrupt status must be preserved");
                } finally {
                    Thread.interrupted();
                }

                assertSame(closedState, breakerState(cache));
                assertEquals("value", cache.getOrNull("key"), "the circuit must still be closed for an uninterrupted reader");
                verify(client, times(3)).get("a2V5");
            } finally {
                cache.close();
            }
        }

        /**
         * The interrupt flag alone is not evidence: a genuine backend failure that happens to occur on an
         * interrupted thread (a Redis connection error, a socket timeout, which extends
         * InterruptedIOException, or an ISE with no interrupt cause) must still count toward the breaker.
         */
        @ParameterizedTest
        @ValueSource(strings = { "untagged-state", "connection-error", "socket-timeout", "socket-reset", "connect-refused", "cluster-fallback-pool-timeout",
                "cyclic-suppressed-without-interrupt" })
        void backendFailureOnAnInterruptedThreadIsStillCounted(final String failureKind) throws Exception {
            final RuntimeException failure = switch (failureKind) {
                case "untagged-state" -> new IllegalStateException("backend unavailable");
                case "connection-error" -> new RuntimeException("connection refused", new ConnectException("refused"));
                case "socket-reset" -> new JedisConnectionException(new SocketException("Connection reset"));
                case "connect-refused" -> connectFailure(new ConnectException("Connection refused"));
                case "cluster-fallback-pool-timeout" -> suppressing(new JedisClusterOperationException("No reachable node in cluster."),
                        new JedisException("Could not get a resource from the pool", new NoSuchElementException("Timeout waiting for idle object")));
                case "cyclic-suppressed-without-interrupt" -> {
                    // The interrupt-evidence search must terminate on a graph that refers back to itself.
                    final IllegalStateException outer = new IllegalStateException("backend unavailable");
                    final IllegalStateException inner = new IllegalStateException("node failed", outer);
                    outer.addSuppressed(inner);
                    yield outer;
                }
                default -> new UncheckedIOException(new SocketTimeoutException("read timed out"));
            };
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenThrow(failure);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);

            try {
                final Object closedState = breakerState(cache);
                Thread.currentThread().interrupt();

                try {
                    assertNull(cache.getOrNull("key"));
                } finally {
                    Thread.interrupted();
                }

                final Object state = breakerState(cache);
                assertFalse(closedState == state, "the failure must be recorded");
                assertEquals(1, intField(state, "failedCount"));

                // The zero threshold opened the circuit: the next read fails fast without the backend.
                assertNull(cache.getOrNull("key"));
                verify(client, times(1)).get("a2V5");
            } finally {
                cache.close();
            }
        }

        /**
         * The converse of the test above: interrupt evidence alone is not enough either. A failure that
         * carries it while the calling thread's interrupt status is clear (an interrupt the caller has
         * already handled and cleared, or evidence left over from another thread) says nothing about this
         * caller, so it must still count toward the breaker.
         */
        @ParameterizedTest
        @ValueSource(strings = { "wrapped-interrupted-exception", "closed-by-interrupt", "interrupted-io", "virtual-thread-socket-closed-by-interrupt",
                "virtual-thread-connect-closed-by-interrupt", "cluster-fallback-suppressed-pool-wait" })
        void interruptEvidenceWithoutTheCallersInterruptStatusIsStillCounted(final String failureKind) throws Exception {
            final RuntimeException failure = interruptFailure(failureKind);
            final DistributedCacheClient<String> client = newClient();
            when(client.get("a2V5")).thenThrow(failure);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);

            try {
                final Object closedState = breakerState(cache);
                Thread.interrupted();

                assertNull(cache.getOrNull("key"));
                assertFalse(Thread.currentThread().isInterrupted());

                final Object state = breakerState(cache);
                assertFalse(closedState == state, "the failure must be recorded");
                assertEquals(1, intField(state, "failedCount"));

                // The zero threshold opened the circuit: the next read fails fast without the backend.
                assertNull(cache.getOrNull("key"));
                verify(client, times(1)).get("a2V5");
            } finally {
                cache.close();
            }
        }

        /** End to end: spymemcached's real refusal shape, raised through the SpyMemcached wrapper. */
        @Test
        void spyMemcachedInterruptedEnqueueRefusalDoesNotChangeBreakerState() throws Exception {
            final MemcachedClient delegate = mock(MemcachedClient.class);
            when(delegate.asyncGet("a2V5")).thenAnswer(invocation -> {
                throw new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " get op");
            });
            final DistributedCache<String, Object> cache = new DistributedCache<>(SpyMemcachedTestSupport.clientWithDelegate(delegate), "", 0, 60_000L);

            try {
                final Object closedState = breakerState(cache);
                Thread.currentThread().interrupt();

                try {
                    assertNull(cache.getOrNull("key"));
                    assertTrue(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }

                assertSame(closedState, breakerState(cache));
            } finally {
                cache.close();
            }
        }

        /**
         * End to end on a virtual thread: interrupting a virtual thread blocked in a {@link Socket}
         * read closes the socket, and the JDK reports it as {@code SocketException("Closed by interrupt")}
         * with the interrupt status set but no interrupt cause. Jedis wraps that exception in a
         * {@link JedisConnectionException} ({@code RedisInputStream.ensureFill}). The stub client below
         * performs the same blocking read against a loopback server that never replies.
         */
        @Test
        void virtualThreadSocketReadEndedByTheCallersInterruptDoesNotChangeBreakerState() throws Exception {
            try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
                final DistributedCacheClient<String> client = newClient();
                when(client.get("a2V5")).thenAnswer(invocation -> {
                    try (Socket socket = new Socket(server.getInetAddress(), server.getLocalPort())) {
                        // A missed interrupt ends the read with a SocketTimeoutException, which is counted.
                        socket.setSoTimeout(10_000);
                        socket.getInputStream().read();
                        throw new AssertionError("the loopback server never replies");
                    } catch (final IOException e) {
                        throw new JedisConnectionException(e);
                    }
                });
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 0, 60_000L);

                try {
                    final Object closedState = breakerState(cache);
                    final AtomicReference<Object> result = new AtomicReference<>("not completed");
                    final AtomicBoolean interruptPreserved = new AtomicBoolean();
                    final Thread reader = Thread.ofVirtual().start(() -> {
                        result.set(cache.getOrNull("key"));
                        interruptPreserved.set(Thread.currentThread().isInterrupted());
                    });

                    server.setSoTimeout(20_000);
                    // The accepted connection stays open, so only the interrupt can end the reader's socket I/O
                    // (its connect, if still finishing, or the read that follows).
                    try (Socket accepted = server.accept()) {
                        reader.interrupt();
                        reader.join(TimeUnit.SECONDS.toMillis(20));
                    }

                    assertFalse(reader.isAlive());
                    assertNull(result.get());
                    assertTrue(interruptPreserved.get(), "the caller's interrupt status must be preserved");
                    assertSame(closedState, breakerState(cache));
                } finally {
                    cache.close();
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> DistributedCacheClient<T> newClient() {
        return mock(DistributedCacheClient.class);
    }

    private static RuntimeException interruptFailure(final String failureKind) {
        return switch (failureKind) {
            // The shape SpyMemcached.tagInterruptedEnqueue produces (tagging itself needs the flag set;
            // see spyMemcachedInterruptedEnqueueRefusalDoesNotChangeBreakerState for the real path).
            case "tagged-enqueue-refusal" -> new IllegalStateException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " op",
                    new InterruptedException(SpyMemcached.INTERRUPTED_ENQUEUE_MESSAGE_PREFIX + " op"));
            case "wrapped-interrupted-exception" -> new RuntimeException(new InterruptedException("response wait"));
            case "closed-by-interrupt" -> new UncheckedIOException(new ClosedByInterruptException());
            // The shape a Jedis read takes on an interrupted virtual thread (see
            // virtualThreadSocketReadEndedByTheCallersInterruptDoesNotChangeBreakerState for the real path).
            case "virtual-thread-socket-closed-by-interrupt" -> new JedisConnectionException(new SocketException("Closed by interrupt"));
            // Jedis's DefaultJedisSocketFactory records each failed connect attempt as a suppressed exception.
            case "virtual-thread-connect-closed-by-interrupt" -> new JedisException("Could not get a resource from the pool",
                    connectFailure(new SocketException("Closed by interrupt")));
            // Jedis's cluster random-node fallback reports a node's interrupted pool wait only as a suppressed
            // exception (see JRedisClusterTest.interruptReportedOnlyAsSuppressedByTheRandomPrimaryFallbackIsNotCountedByTheBreaker).
            case "cluster-fallback-suppressed-pool-wait" -> suppressing(new JedisClusterOperationException("No reachable node in cluster."),
                    new JedisException("Could not get a resource from the pool", new InterruptedException()));
            case "interrupted-io" -> new UncheckedIOException(new InterruptedIOException("interrupted read"));
            default -> throw new AssertionError("Unexpected failure kind: " + failureKind);
        };
    }

    /** The shape of Jedis's DefaultJedisSocketFactory connect failure: the attempt is suppressed, not the cause. */
    private static JedisConnectionException connectFailure(final Exception attempt) {
        final JedisConnectionException failure = new JedisConnectionException("Failed to connect to 127.0.0.1:6379.");
        failure.addSuppressed(attempt);
        return failure;
    }

    private static <E extends RuntimeException> E suppressing(final E failure, final Throwable suppressed) {
        failure.addSuppressed(suppressed);
        return failure;
    }
}
