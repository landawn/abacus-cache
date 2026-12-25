/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class AbstractDistributedCacheClientTest {

    private static final String SERVER_URL = "localhost:11211";

    private final MissingWriteNamesClient<Object> client = new MissingWriteNamesClient<>(SERVER_URL);

    // Construction and server URL

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { " ", "\t", "\n" })
    void constructorRejectsMissingServerUrls(final String serverUrl) {
        assertThrows(IllegalArgumentException.class, () -> new MissingWriteNamesClient<String>(serverUrl));
    }

    @Test
    void serverUrlReturnsTheConfiguredAddress() {
        assertEquals(SERVER_URL, client.serverUrl());
    }

    // Optional operations

    @Test
    void getBulkVarargsUnsupported() {
        assertThrows(UnsupportedOperationException.class, () -> client.getBulk("k1", "k2"));
    }

    @Test
    void getBulkCollectionUnsupported() {
        final Collection<String> keys = Arrays.asList("k1", "k2");
        assertThrows(UnsupportedOperationException.class, () -> client.getBulk(keys));
    }

    @Test
    void flushAllUnsupported() {
        assertThrows(UnsupportedOperationException.class, client::flushAll);
    }

    // Expiration in whole seconds

    @ParameterizedTest
    @CsvSource({ "0, 0", "1, 1", "999, 1", "1000, 1", "1500, 2", "2000, 2", "-1, 0", "-1000, 0", "-9223372036854775808, 0", "2147483647000, 2147483647" })
    void toSecondsWithSupportedDurationReturnsRoundedSeconds(final long millis, final int seconds) {
        assertEquals(seconds, client.toSeconds(millis));
    }

    @Test
    void toSecondsOverflow() {
        // (Integer.MAX_VALUE + 1) * 1000 milliseconds -> seconds exceeds Integer.MAX_VALUE.
        assertThrows(IllegalArgumentException.class, () -> client.toSeconds((Integer.MAX_VALUE + 1L) * 1000L));
    }

    // Key validation

    @Test
    void checkUtf8KeyRejectsNullAndUnpairedSurrogates() {
        assertDoesNotThrow(() -> AbstractDistributedCacheClient.checkUtf8Key("ok"));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkUtf8Key(null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkUtf8Key("bad\uD800"));
    }

    @Test
    void checkBulkKeysValidatesEveryArrayElement() {
        assertDoesNotThrow(() -> AbstractDistributedCacheClient.checkBulkKeys("k1", "k2"));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys((String[]) null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys("k1", null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys("k1", "bad\uDC00"));
    }

    @Test
    void checkBulkKeysValidatesTheCollectionAndItsElements() {
        assertDoesNotThrow(() -> AbstractDistributedCacheClient.checkBulkKeys(java.util.List.of("c1", "c2")));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys((Collection<String>) null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys(Arrays.asList("c1", null)));
    }

    @Test
    void checkBulkKeysReportsTheElementAndCharacterIndices() {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys("ok", "bad\uDC00"));
        assertTrue(ex.getMessage().contains("index 1") && ex.getMessage().contains("index: 3"), ex::getMessage);
    }

    // Failure reporting and inspection

    @Test
    void reporterRethrowingTheBackendFailureDoesNotAttemptSelfSuppression() {
        final IllegalStateException failure = new IllegalStateException("shared failure");
        AbstractDistributedCacheClient.reportFailure(failure, () -> {
            throw failure;
        });
        assertEquals(0, failure.getSuppressed().length);
    }

    @Test
    void repeatedReportsOfASharedFailureKeepOnlyOneDiagnostic() {
        final IllegalStateException shared = new IllegalStateException("backend unavailable");
        final IllegalStateException diagnostic = new IllegalStateException("logger unavailable");
        final AtomicInteger attempts = new AtomicInteger();
        try (var reporters = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                reporters.execute(() -> AbstractDistributedCacheClient.reportFailure(shared, () -> {
                    // Appenders can reuse an exception or create one for each call.
                    throw attempts.incrementAndGet() % 2 == 0 ? diagnostic : new IllegalStateException("another diagnostic");
                }));
            }
        }
        assertEquals(100, attempts.get());
        assertEquals(1, shared.getSuppressed().length);
    }

    @Test
    void containsFailureStopsAtLeavesAndDoesNotRevisitCycles() {
        assertFalse(AbstractDistributedCacheClient.containsFailure(null, t -> true, null));
        assertTrue(AbstractDistributedCacheClient.containsFailure(new InterruptedException(), InterruptedException.class::isInstance, null));
        assertFalse(AbstractDistributedCacheClient.containsFailure(new IllegalStateException("leaf"), InterruptedException.class::isInstance, null));

        final IllegalStateException cycleA = new IllegalStateException("a");
        final IllegalStateException cycleB = new IllegalStateException("b", cycleA);
        cycleA.addSuppressed(cycleB);
        assertFalse(AbstractDistributedCacheClient.containsFailure(cycleA, InterruptedException.class::isInstance, null));
    }
}
