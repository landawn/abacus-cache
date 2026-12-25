/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.breakerState;
import static com.landawn.abacus.cache.DistributedCacheBreakerAccess.setBreakerState;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.LogCapture;

class DistributedCacheTest {

    @Nested
    class Construction {

        @ParameterizedTest
        @CsvSource({ "-1, 1000", "100, -1" })
        void constructorRejectsNegativeBreakerSettingsBeforeDispatch(final int maxFailures, final long retryDelay) {
            final DistributedCacheClient<String> client = newClient();
            assertThrows(IllegalArgumentException.class, () -> new DistributedCache<>(client, "p:", maxFailures, retryDelay));
            verifyNoInteractions(client);
        }

        @ParameterizedTest
        @ValueSource(strings = { "has space", "\n", "\u007F", "\u0080" })
        void constructorRejectsPrefixesUnsafeForBackendKeys(final String prefix) {
            final DistributedCacheClient<String> client = newClient();
            assertThrows(IllegalArgumentException.class, () -> new DistributedCache<>(client, prefix));
            verifyNoInteractions(client);
        }

        /** The shared prefix rule CacheFactory applies before building a client: null normalizes to "", valid prefixes pass through. */
        @Test
        void checkKeyPrefixNormalizesNullAndReportsTheOffendingIndex() {
            assertEquals("", DistributedCache.checkKeyPrefix(null));
            assertEquals("", DistributedCache.checkKeyPrefix(""));
            final String prefix = "tenant:1:";
            assertSame(prefix, DistributedCache.checkKeyPrefix(prefix));

            final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> DistributedCache.checkKeyPrefix("ab c"));
            assertTrue(failure.getMessage().contains("found char 32 at index 2"), failure.getMessage());
        }
    }

    @Nested
    class KeyedOperations {

        @ParameterizedTest
        @ValueSource(strings = { "", "tenant:" })
        void operationsUseTheSameEncodedKeyAndOnlyTheTtl(final String prefix) {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, prefix);
            final String encoded = prefix + "a2V5";
            try {
                when(client.put(encoded, "value", 1234)).thenReturn(true);
                when(client.get(encoded)).thenReturn("value", "value", null);
                assertTrue(cache.put("key", "value", 1234, 5678));
                assertEquals("value", cache.getOrNull("key"));
                assertTrue(cache.containsKey("key"));
                assertFalse(cache.containsKey("key"));
                cache.remove("key");
                cache.clear();
                verify(client).put(encoded, "value", 1234);
                verify(client).remove(encoded);
                verify(client).flushAll();
            } finally {
                cache.close();
            }
            verify(client).disconnect();
        }

        @Test
        void operationsRespectTheSameCustomKeyWithoutReencodingIt() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "unused:") {
                @Override
                protected String generateKey(final String key) {
                    return "custom:" + key;
                }
            };
            try {
                when(client.put("custom:key", "value", 1234)).thenReturn(true);
                when(client.get("custom:key")).thenReturn("value");
                assertTrue(cache.put("key", "value", 1234, 0));
                assertEquals("value", cache.getOrNull("key"));
                assertTrue(cache.containsKey("key"));
                cache.remove("key");
                verify(client, times(2)).get("custom:key");
                verify(client).remove("custom:key");
            } finally {
                cache.close();
            }
        }

        @Test
        void nullKeyPrefixMeansNoPrefixAndNullValueIsForwardedToClient() {
            @SuppressWarnings("unchecked")
            final DistributedCacheClient<String> client = mock(DistributedCacheClient.class);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, null);

            try {
                final String encoded = Base64.getEncoder().encodeToString("k".getBytes(StandardCharsets.UTF_8));
                assertEquals(encoded, cache.generateKey("k"));

                // The null policy for values belongs to the pluggable client; the wrapper forwards null as-is.
                when(client.put(encoded, null, 1_000L)).thenReturn(true);
                assertTrue(cache.put("k", null, 1_000L, 0L));
                verify(client).put(encoded, null, 1_000L);
            } finally {
                cache.close();
            }
        }

        /** The inherited two-argument put stores with the framework default TTL, as the class documentation states. */
        @Test
        void twoArgumentPutUsesFrameworkDefaultLiveTime() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "p:");
            try {
                when(client.put("p:a2V5", "value", Cache.DEFAULT_LIVE_TIME)).thenReturn(true);
                assertTrue(cache.put("key", "value"));
                verify(client).put("p:a2V5", "value", Cache.DEFAULT_LIVE_TIME);
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest(name = "circuit open: {0}")
        @ValueSource(booleans = { false, true })
        void nullKeysAreRejectedRegardlessOfCircuitState(final boolean open) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000);
            try {
                if (open) {
                    setBreakerState(cache, 1, System.nanoTime());
                }
                final Object before = breakerState(cache);
                assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(null));
                assertSame(before, breakerState(cache));
                verifyNoInteractions(client);
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest(name = "circuit open: {0}")
        @ValueSource(booleans = { false, true })
        void nullStringRepresentationsAreRejectedRegardlessOfCircuitState(final boolean open) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<Optional<Object>, String> cache = new DistributedCache<>(client, "", 1, 60_000);
            try {
                if (open) {
                    setBreakerState(cache, 1, System.nanoTime());
                }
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
        void nullArgumentsAreRejectedWithIllegalArgumentExceptionWithoutTouchingClientOrBreaker() throws Exception {
            assertThrows(IllegalArgumentException.class, () -> new DistributedCache<String, String>(null));
            assertThrows(IllegalArgumentException.class, () -> new DistributedCache<String, String>(null, "p:"));
            assertThrows(IllegalArgumentException.class, () -> new DistributedCache<String, String>(null, "p:", 1, 1_000L));

            @SuppressWarnings("unchecked")
            final DistributedCacheClient<String> client = mock(DistributedCacheClient.class);
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "p:", 1, 60_000L);

            try {
                final Object initialState = breakerState(cache);

                assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(null));
                assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
                assertThrows(IllegalArgumentException.class, () -> cache.put(null, "v", 1_000L, 0L));
                assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
                assertThrows(IllegalArgumentException.class, () -> cache.generateKey(null));

                assertSame(initialState, breakerState(cache));
                verifyNoInteractions(client);
            } finally {
                cache.close();
            }
        }
    }

    @Nested
    class UnsupportedViews {

        @Test
        void keySetUnsupported() {
            final DistributedCache<String, String> cache = new DistributedCache<>(newClient());
            try {
                final UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class, cache::keySet);
                assertEquals("keySet() is not supported by DistributedCache", e.getMessage());
            } finally {
                cache.close();
            }
        }

        @Test
        void sizeUnsupported() {
            final DistributedCache<String, String> cache = new DistributedCache<>(newClient());
            try {
                final UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class, cache::size);
                assertEquals("size() is not supported by DistributedCache", e.getMessage());
            } finally {
                cache.close();
            }
        }
    }

    @Nested
    class CloseAndConcurrentAccess {

        @ParameterizedTest
        @ValueSource(strings = { "DEBUG", "OFF" })
        @ResourceLock(LogCapture.RESOURCE)
        void backendFailuresKeepTheCacheClosableAndReportDiagnostics(final String level) {
            final DistributedCacheClient<String> client = newClient();
            try (LogCapture logs = new LogCapture(DistributedCache.class, Level.valueOf(level))) {
                final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 2, 0);
                when(client.get("a2V5")).thenThrow(new IllegalStateException("server unavailable"));
                doThrow(new IllegalStateException("disconnect failed")).when(client).disconnect();
                assertNull(cache.getOrNull("key"));
                assertNull(cache.getOrNull("key"));
                cache.close();
                cache.close();
                assertTrue(cache.isClosed());
                verify(client, times(1)).disconnect();
                if ("DEBUG".equals(level)) {
                    assertTrue(logs.messages().stream().anyMatch(message -> message.contains("2 consecutive read failures")));
                    assertTrue(logs.messages().stream().anyMatch(message -> message.contains("Failed to disconnect")));
                    assertTrue(logs.messages().stream().anyMatch(message -> message.contains("treated as cache miss")));
                } else {
                    assertTrue(logs.messages().isEmpty());
                }
            }
        }

        @Test
        void closeIsIdempotent() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            cache.close();
            cache.close(); // idempotent
            assertTrue(cache.isClosed());
            verify(client, times(1)).disconnect();
        }

        /**
         * Internal lifecycle decisions must read the private field, not dispatch through an overridable
         * accessor. A subclass that decorates {@code isClosed()} must not make {@code close()} disconnect
         * the same client repeatedly.
         */
        @Test
        void closeIdempotenceCannotBeDefeatedByIsClosedOverride() {
            final DistributedCacheClient<String> client = mock(DistributedCacheClient.class);
            final DistributedCache<String, String> cache = new DistributedCache<>(client) {
                @Override
                public boolean isClosed() {
                    return false;
                }
            };

            cache.close();
            cache.close();

            verify(client, times(1)).disconnect();
        }

        @Test
        void closeDetachesTheClientBeforeCallingDisconnectEvenWhenItFails() throws ReflectiveOperationException {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            final var field = DistributedCache.class.getDeclaredField("client");
            field.setAccessible(true);
            assertSame(client, field.get(cache));
            doAnswer(_ -> {
                assertTrue(cache.isClosed());
                assertNull(field.get(cache));
                throw new IllegalStateException("disconnect failed");
            }).when(client).disconnect();

            cache.close();
            assertNull(field.get(cache));
            assertThrows(IllegalStateException.class, cache::clear);
            verify(client).disconnect();
            verifyNoMoreInteractions(client);
        }

        @ParameterizedTest
        @ValueSource(strings = { "get", "put", "remove", "clear" })
        void closeInSubclassCheckCannotDispatchToADetachedClient(final String operation) {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client) {
                private int checks;

                @Override
                protected void assertNotClosed() {
                    super.assertNotClosed();
                    // Keyed operations check again after running the key conversion hook.
                    if (++checks == ("clear".equals(operation) ? 1 : 2)) {
                        close();
                    }
                }
            };
            assertThrows(IllegalStateException.class, () -> {
                switch (operation) {
                    case "get" -> cache.getOrNull("k");
                    case "put" -> cache.put("k", "v");
                    case "remove" -> cache.remove("k");
                    case "clear" -> cache.clear();
                    default -> throw new AssertionError(operation);
                }
            });
            verify(client).disconnect();
            verifyNoMoreInteractions(client);
        }

        @Test
        void disconnectCanWaitForACompletionCallbackThatAlsoClosesTheWrapper() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            doAnswer(_ -> {
                assertTrue(cache.isClosed());
                final Thread callback = Thread.startVirtualThread(cache::close);
                assertTrue(callback.join(Duration.ofSeconds(5)), "disconnect must not hold the wrapper lock while waiting for callbacks");
                return null;
            }).when(client).disconnect();

            cache.close();
            verify(client, times(1)).disconnect();
        }

        @Test
        void closeRestoresADirectInterruptionReportedDuringDisconnect() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            doAnswer(_ -> {
                throw new InterruptedException("disconnect interrupted");
            }).when(client).disconnect();

            try {
                cache.close();
                assertTrue(Thread.currentThread().isInterrupted());
                cache.close();
                assertTrue(cache.isClosed());
                verify(client).disconnect();
            } finally {
                Thread.interrupted();
            }
        }

        @Test
        void closePreservesAnExistingInterruptEvenWhenAClientConsumesItAndFails() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            doAnswer(_ -> {
                Thread.interrupted();
                throw new IllegalStateException("closing client");
            }).when(client).disconnect();

            Thread.currentThread().interrupt();
            try {
                cache.close();
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertTrue(cache.isClosed());
            verify(client).disconnect();
        }

        @Test
        void subclassChecksRejectReadsAfterCloseAndPreserveAnExistingInterrupt() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client) {
            };
            assertFalse(cache.isClosed());
            Thread.currentThread().interrupt();
            try {
                cache.close();
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertTrue(cache.isClosed());
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("key"));
            verify(client).disconnect();
        }

        /**
         * Only exceptions from the client's disconnect are logged and swallowed. An Error (the bundled Redis
         * clients rethrow one after attempting every underlying client) propagates, but the wrapper is
         * already closed and a repeated close does not retry the disconnect.
         */
        @Test
        void closePropagatesDisconnectErrorButStaysClosed() {
            final DistributedCacheClient<String> client = newClient();
            final Error failure = new Error("disconnect error");
            doThrow(failure).when(client).disconnect();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);

            assertSame(failure, assertThrows(Error.class, cache::close));
            assertTrue(cache.isClosed());
            cache.close();
            verify(client, times(1)).disconnect();
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
        }

        @Test
        void operationsAfterCloseThrow() {
            final DistributedCache<String, String> cache = new DistributedCache<>(newClient());
            cache.close();
            assertThrows(IllegalStateException.class, () -> cache.getOrNull("k"));
            assertThrows(IllegalStateException.class, () -> cache.put("k", "v", 0, 0));
            assertThrows(IllegalStateException.class, () -> cache.remove("k"));
            assertThrows(IllegalStateException.class, cache::clear);
        }

        @ParameterizedTest
        @ValueSource(strings = { "get", "containsKey", "put", "remove" })
        void closeDuringKeyConversionPreventsDispatchToTheDisconnectedClient(final String operation) {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<Object, String> cache = new DistributedCache<>(client);
            final Object key = new Object() {
                @Override
                public String toString() {
                    cache.close();
                    return "key";
                }
            };

            assertThrows(IllegalStateException.class, () -> {
                switch (operation) {
                    case "get" -> cache.getOrNull(key);
                    case "containsKey" -> cache.containsKey(key);
                    case "put" -> cache.put(key, "value");
                    case "remove" -> cache.remove(key);
                    default -> throw new AssertionError(operation);
                }
            });
            verify(client).disconnect();
            verifyNoMoreInteractions(client);
        }

        /**
         * The lifecycle check runs before argument validation, so a closed cache reports its closed state
         * even for an invalid key, and the asynchronous wrappers return a future that fails with that
         * {@link IllegalStateException} instead of throwing at the call site (as close() documents).
         */
        @Test
        void closedStateIsReportedBeforeArgumentValidationAndThroughAsyncFutures() throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client);
            cache.close();

            assertThrows(IllegalStateException.class, () -> cache.getOrNull(null));
            assertThrows(IllegalStateException.class, () -> cache.containsKey(null));
            assertThrows(IllegalStateException.class, () -> cache.put(null, "v", 0, 0));
            assertThrows(IllegalStateException.class, () -> cache.remove(null));

            final ExecutionException asyncFailure = assertThrows(ExecutionException.class, () -> cache.asyncGetOrNull("k").get(5, TimeUnit.SECONDS));
            assertTrue(asyncFailure.getCause() instanceof IllegalStateException, () -> "unexpected cause: " + asyncFailure.getCause());

            verify(client).disconnect();
            verifyNoMoreInteractions(client);
        }
    }

    @Nested
    class KeyEncoding {

        @Test
        void generateKeyMatchesStandardBase64AcrossAsciiAndUnicodeLengths() throws Exception {
            for (final String prefix : List.of("", "myapp:")) {
                final DistributedCache<String, String> cache = new DistributedCache<>(newClient(), prefix);
                try {
                    for (final String key : List.of("", "a", "ab", "abc", "abcd", "abcde", "abcdef", "user:1234567", "\u00e9", "\u4e2d\u6587",
                            "a\uD83D\uDE00b")) {
                        final String expectedEncoded = key.isEmpty() ? "-" : Base64.getEncoder().encodeToString(key.getBytes(StandardCharsets.UTF_8));
                        assertEquals(prefix + expectedEncoded, cache.generateKey(key), "prefix=" + prefix + ", key=" + key);
                    }
                } finally {
                    cache.close();
                }
            }

        }

        /**
         * Base64 encodes an empty byte sequence as an empty string, but Memcached rejects an empty key.
         * The wrapper must therefore use a non-empty marker that cannot collide with standard Base64.
         */
        @Test
        void generateKeyEmptyStringUsesMemcachedSafeMarker() {
            final DistributedCache<String, String> cache = new DistributedCache<>(newClient());

            assertEquals("-", cache.generateKey(""));
        }

        /** The documented non-String key path: {@code generateKey(12345)} base64-encodes "12345". */
        @Test
        void generateKeyNonStringKey() {
            final DistributedCache<Integer, String> cache = new DistributedCache<>(newClient());
            try {
                assertEquals("MTIzNDU=", cache.generateKey(12345));
            } finally {
                cache.close();
            }
        }

        /** The key text comes from abacus-common, so a change in its precision also changes the keys of stored entries. */
        @Test
        void generateKeyUsesTheReducedPrecisionOfDateText() {
            final DistributedCache<Date, String> cache = new DistributedCache<>(newClient());
            try {
                assertEquals(cache.generateKey(new Date(1_000L)), cache.generateKey(new Date(1_999L)));
                assertNotEquals(cache.generateKey(new Date(1_999L)), cache.generateKey(new Date(2_000L)));

                final Timestamp first = Timestamp.from(Instant.ofEpochSecond(1, 1));
                final Timestamp second = Timestamp.from(Instant.ofEpochSecond(1, 2));
                assertEquals(cache.generateKey(first), cache.generateKey(second));
                assertNotEquals(cache.generateKey(first), cache.generateKey(new Timestamp(1_001L)));
            } finally {
                cache.close();
            }
        }

        @Test
        void malformedUnicodeKeysCannotAddressAnotherEntryOrChangeBreakerState() throws Exception {
            @SuppressWarnings("unchecked")
            final DistributedCacheClient<String> client = mock(DistributedCacheClient.class);
            final DistributedCache<Object, String> cache = new DistributedCache<>(client, "prefix:", 1, 60_000L);

            try {
                final Object initialState = breakerState(cache);
                for (final String malformed : List.of("\uD800", "\uDC00", "key:\uD800suffix", "key:\uDC00suffix")) {
                    for (final Object key : List.of(malformed, new StringBuilder(malformed))) {
                        assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(key));
                        assertThrows(IllegalArgumentException.class, () -> cache.put(key, "value", 0, 0));
                        assertThrows(IllegalArgumentException.class, () -> cache.remove(key));
                        assertThrows(IllegalArgumentException.class, () -> cache.containsKey(key));
                    }
                }

                assertSame(initialState, breakerState(cache));
                verifyNoInteractions(client);

                // Valid supplementary characters keep the established UTF-8/Base64 wire encoding.
                final String valid = "user:\uD83D\uDE00:\uD800\uDC00";
                final String encoded = "prefix:" + Base64.getEncoder().encodeToString(valid.getBytes(StandardCharsets.UTF_8));
                assertEquals(encoded, cache.generateKey(valid));
                assertEquals(encoded, cache.generateKey(new StringBuilder(valid)));
                assertEquals("prefix:Pz8=", cache.generateKey("??"));
                assertEquals("prefix:-", cache.generateKey(""));
            } finally {
                cache.close();
            }
        }

        @Test
        void customKeyGenerationAcceptsOtherKeyTypesButCannotMapNullToARealKey() {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<Object, String> cache = new DistributedCache<>(client, "") {
                @Override
                protected String generateKey(final Object key) {
                    return "custom-" + key;
                }
            };
            try {
                assertThrows(IllegalArgumentException.class, () -> cache.getOrNull(null));
                assertThrows(IllegalArgumentException.class, () -> cache.containsKey(null));
                assertThrows(IllegalArgumentException.class, () -> cache.put(null, "value"));
                assertThrows(IllegalArgumentException.class, () -> cache.remove(null));
                verifyNoInteractions(client);

                when(client.get("custom-123")).thenReturn("value");
                assertEquals("value", cache.getOrNull(123));
            } finally {
                cache.close();
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = { false, true })
        void customKeyGenerationCannotBypassUnicodeValidation(final boolean open) throws Exception {
            final DistributedCacheClient<String> client = newClient();
            final DistributedCache<String, String> cache = new DistributedCache<>(client, "", 1, 60_000) {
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
                if (open) {
                    setBreakerState(cache, 1, System.nanoTime());
                }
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
    }

    @SuppressWarnings("unchecked")
    private static DistributedCacheClient<String> newClient() {
        return mock(DistributedCacheClient.class);
    }
}
