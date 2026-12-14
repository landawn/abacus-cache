/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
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

    // Construction

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = { " ", "\t", "\n" })
    void constructorRejectsMissingServerUrls(final String serverUrl) {
        assertThrows(IllegalArgumentException.class, () -> new MissingWriteNamesClient<String>(serverUrl));
    }

    @Test
    void serverUrl() {
        assertEquals(SERVER_URL, client.serverUrl());
    }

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

    // Bulk reads

    @Test
    void getBulkCollectionUnsupported() {
        final Collection<String> keys = Arrays.asList("k1", "k2");
        assertThrows(UnsupportedOperationException.class, () -> client.getBulk(keys));
    }

    @Test
    void getBulkVarargsUnsupported() {
        assertThrows(UnsupportedOperationException.class, () -> client.getBulk("k1", "k2"));
    }

    // Removals

    @Test
    void flushAllUnsupported() {
        assertThrows(UnsupportedOperationException.class, client::flushAll);
    }

    // Compatibility

    /**
     * The delegation-cycle guard is keyed on (thread, client, name-pair) only — it cannot tell a
     * true cycle from a nested bridged call with a different key. The javadoc therefore requires
     * that an overriding pair member never call back into its bridged counterpart on {@code this},
     * even for a different key. This test pins that documented fail-fast behavior.
     */
    @Test
    void compatibilityDefaultsNestedDifferentKeyDelegationFailsFast() {
        final class IndexWritingLegacyClient extends LegacyNamingClient<String> {

            @Deprecated
            @Override
            public boolean set(final String key, final String value, final long liveTime) {
                super.set(key, value, liveTime);
                if (!key.startsWith("index:")) {
                    put("index:" + key, value, liveTime); // nested bridged call, different key
                }
                return true;
            }
        }

        final IndexWritingLegacyClient nested = new IndexWritingLegacyClient();
        final UnsupportedOperationException failure = assertThrows(UnsupportedOperationException.class, () -> nested.put("k", "v", 0));
        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either put(...) or set(...)",
                failure.getMessage());

        // The guard is released on exit: after the failed call, a direct top-level set(...) still works.
        assertTrue(nested.set("k2", "v2", 0));
        assertEquals("v2", nested.get("k2"));
    }

    /** A proxy handler that genuinely implements the legacy counterpart still uses the defaults. */
    @Test
    void compatibilityDefaultsProxyWithConcreteCounterpartsStillWorks() {
        final AtomicInteger setCalls = new AtomicInteger();
        final AtomicInteger deleteCalls = new AtomicInteger();
        final DistributedCacheClient<String> legacyProxy = newProxy((proxy, method, args) -> {
            if ("set".equals(method.getName())) {
                setCalls.incrementAndGet();
                return true;
            }

            if ("delete".equals(method.getName())) {
                deleteCalls.incrementAndGet();
                return true;
            }

            if (method.isDefault()) {
                return InvocationHandler.invokeDefault(proxy, method, args);
            }

            throw new AssertionError("Unexpected proxy method: " + method);
        });

        assertTrue(legacyProxy.put("k", "v", 0));
        assertTrue(legacyProxy.remove("k"));
        assertEquals(1, setCalls.get());
        assertEquals(1, deleteCalls.get());
    }

    /**
     * A generated proxy declares methods for every interface member, so reflection alone cannot
     * distinguish a real counterpart implementation from a handler that invokes both defaults.
     * Such a cycle must fail predictably instead of overflowing the thread stack.
     */
    @SuppressWarnings("deprecation")
    @Test
    void compatibilityDefaultsRecursiveProxyFailsFast() {
        final DistributedCacheClient<String> recursive = newProxy((proxy, method, args) -> InvocationHandler.invokeDefault(proxy, method, args));

        final UnsupportedOperationException putFailure = assertThrows(UnsupportedOperationException.class, () -> recursive.put("k", "v", 0));
        final UnsupportedOperationException setFailure = assertThrows(UnsupportedOperationException.class, () -> recursive.set("k", "v", 0));
        final UnsupportedOperationException removeFailure = assertThrows(UnsupportedOperationException.class, () -> recursive.remove("k"));
        final UnsupportedOperationException deleteFailure = assertThrows(UnsupportedOperationException.class, () -> recursive.delete("k"));

        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either put(...) or set(...)",
                putFailure.getMessage());
        assertEquals(putFailure.getMessage(), setFailure.getMessage());
        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either remove(...) or delete(...)",
                removeFailure.getMessage());
        assertEquals(removeFailure.getMessage(), deleteFailure.getMessage());
    }

    @SuppressWarnings("unchecked")
    @Test
    void compatibilityGuardsTrackNestedClientsAndMethodPairsByIdentity() {
        final LegacyNamingClient<String> inner = new LegacyNamingClient<>();
        final DistributedCacheClient<String> outer = newProxy((proxy, method, args) -> {
            final DistributedCacheClient<String> self = (DistributedCacheClient<String>) proxy;
            return switch (method.getName()) {
                case "set" -> {
                    assertTrue(inner.put("key", "value", 0));
                    assertTrue(self.remove("key"));
                    assertThrows(UnsupportedOperationException.class, () -> self.put("recursive", "value", 0));
                    yield true;
                }
                case "delete" -> {
                    // The active write is below the remove in the call stack.
                    assertThrows(UnsupportedOperationException.class, () -> self.put("recursive", "value", 0));
                    yield inner.remove("key");
                }
                default -> InvocationHandler.invokeDefault(proxy, method, args);
            };
        });

        assertTrue(outer.put("key", "value", 0));
        assertTrue(outer.put("key", "again", 0), "each nested call must release its own guard");
    }

    @Test
    void compatibilityGuardsAreReleasedAfterAnOverrideThrows() {
        final AtomicInteger calls = new AtomicInteger();
        final DistributedCacheClient<String> legacy = newProxy((proxy, method, args) -> {
            if ("set".equals(method.getName())) {
                if (calls.incrementAndGet() == 1) {
                    throw new IllegalStateException("offline");
                }
                return true;
            }
            return InvocationHandler.invokeDefault(proxy, method, args);
        });

        assertThrows(IllegalStateException.class, () -> legacy.put("key", "value", 0));
        assertTrue(legacy.put("key", "value", 0));
        assertEquals(2, calls.get());
    }

    @SuppressWarnings("unchecked")
    @Test
    void legacyClientMayReferenceAnUnavailableTypeInAnUnrelatedMethod() throws Exception {
        // Load just the fixture in a child loader. Reflection on all of its method signatures
        // would try to resolve the optional return type, although neither cache operation needs it.
        final Class<?> fixture = LegacyNamingClient.class;
        final Class<?> isolated = new ClassLoader(fixture.getClassLoader()) {
            @Override
            protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
                if (name.equals(OptionalApi.class.getName())) {
                    throw new ClassNotFoundException(name);
                }
                return super.loadClass(name, resolve);
            }

            Class<?> loadFixture() throws java.io.IOException {
                try (var in = fixture.getResourceAsStream("/" + fixture.getName().replace('.', '/') + ".class")) {
                    final byte[] bytes = in.readAllBytes();
                    return defineClass(fixture.getName(), bytes, 0, bytes.length);
                }
            }
        }.loadFixture();

        final var constructor = isolated.getDeclaredConstructor();
        constructor.setAccessible(true);
        final DistributedCacheClient<String> legacy = (DistributedCacheClient<String>) constructor.newInstance();
        assertTrue(legacy.put("key", "value", 0));
        assertEquals("value", legacy.get("key"));
        assertTrue(legacy.remove("key"));
        assertFalse(legacy.remove("key"));
    }

    private static final class OptionalApi {
    }

    @Test
    void currentWriteNamesDelegateToLegacyImplementation() {
        final LegacyNamingClient<String> legacy = new LegacyNamingClient<>();
        assertTrue(legacy.put("k", "v", 0));
        assertEquals("v", legacy.get("k"));
        assertTrue(legacy.remove("k"));
        assertNull(legacy.get("k"));
    }

    /**
     * A client that implements neither name in a compatibility pair is malformed, but the failure
     * must still be bounded and diagnosable. The old mutually recursive defaults overflowed the
     * thread stack before a caller could identify the missing method.
     */
    @SuppressWarnings("deprecation")
    @Test
    void missingCompatibilityPairImplementationsFailFast() {
        final MissingWriteNamesClient<String> incomplete = new MissingWriteNamesClient<>();

        final UnsupportedOperationException putFailure = assertThrows(UnsupportedOperationException.class, () -> incomplete.put("k", "v", 0));
        final UnsupportedOperationException setFailure = assertThrows(UnsupportedOperationException.class, () -> incomplete.set("k", "v", 0));
        final UnsupportedOperationException removeFailure = assertThrows(UnsupportedOperationException.class, () -> incomplete.remove("k"));
        final UnsupportedOperationException deleteFailure = assertThrows(UnsupportedOperationException.class, () -> incomplete.delete("k"));

        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either put(...) or set(...)",
                putFailure.getMessage());
        assertEquals(putFailure.getMessage(), setFailure.getMessage());
        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either remove(...) or delete(...)",
                removeFailure.getMessage());
        assertEquals(removeFailure.getMessage(), deleteFailure.getMessage());
    }

    // Expiration

    @Test
    void toSecondsOverflow() {
        // (Integer.MAX_VALUE + 1) * 1000 milliseconds -> seconds exceeds Integer.MAX_VALUE.
        assertThrows(IllegalArgumentException.class, () -> client.toSeconds((Integer.MAX_VALUE + 1L) * 1000L));
    }

    @ParameterizedTest
    @CsvSource({ "0, 0", "1, 1", "999, 1", "1000, 1", "1500, 2", "2000, 2", "-1, 0", "-1000, 0", "-9223372036854775808, 0", "2147483647000, 2147483647" })
    void toSecondsWithSupportedDurationReturnsRoundedSeconds(final long millis, final int seconds) {
        assertEquals(seconds, client.toSeconds(millis));
    }

    @Test
    void checkUtf8KeyAndCheckBulkKeysValidateInputs() {
        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() -> AbstractDistributedCacheClient.checkUtf8Key("ok"));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkUtf8Key(null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkUtf8Key("bad\uD800"));

        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() -> AbstractDistributedCacheClient.checkBulkKeys("k1", "k2"));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys((String[]) null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys("k1", null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys("k1", "bad\uDC00"));

        org.junit.jupiter.api.Assertions.assertDoesNotThrow(() -> AbstractDistributedCacheClient.checkBulkKeys(java.util.List.of("c1", "c2")));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys((Collection<String>) null));
        assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys(Arrays.asList("c1", null)));
    }

    @Test
    void legacyImplementationInheritedThroughAnAbstractRedeclarationStillDispatches() {
        final AbstractLegacyRedeclaringClient<String> legacy = new AbstractLegacyRedeclaringClient<>() {
            @Deprecated
            @Override
            public boolean set(final String key, final String value, final long liveTime) {
                return key.equals("k") && value.equals("v") && liveTime == 42;
            }

            @Deprecated
            @Override
            public boolean delete(final String key) {
                return key.equals("k");
            }
        };
        assertTrue(legacy.put("k", "v", 42));
        assertTrue(legacy.remove("k"));
        assertFalse(legacy.remove("other"));
    }

    private abstract static class AbstractLegacyRedeclaringClient<T> extends MissingWriteNamesClient<T> {
        AbstractLegacyRedeclaringClient() {
            super("redeclared.test:1");
        }

        @Deprecated
        @Override
        public abstract boolean set(String key, T value, long liveTime);

        @Deprecated
        @Override
        public abstract boolean delete(String key);
    }

    /** Client shaped like a binary/source implementation from 2.8.4: only legacy write names. */
    private static class LegacyNamingClient<T> extends AbstractDistributedCacheClient<T> {
        private final Map<String, T> values = new HashMap<>();

        LegacyNamingClient() {
            super("legacy.test:1");
        }

        public OptionalApi diagnostics() {
            return null;
        }

        @Override
        public T get(final String key) {
            return values.get(key);
        }

        @Deprecated
        @Override
        public boolean set(final String key, final T value, final long liveTime) {
            values.put(key, value);
            return true;
        }

        @Deprecated
        @Override
        public boolean delete(final String key) {
            return values.remove(key) != null;
        }

        @Override
        public long incr(final String key) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long incr(final String key, final long delta) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decr(final String key) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decr(final String key, final long delta) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void disconnect() {
        }
    }

    /** Deliberately omits both members of each current/legacy compatibility pair. */
    private static class MissingWriteNamesClient<T> extends AbstractDistributedCacheClient<T> {
        MissingWriteNamesClient() {
            this("missing.test:1");
        }

        MissingWriteNamesClient(final String url) {
            super(url);
        }

        @Override
        public T get(final String key) {
            return null;
        }

        @Override
        public long incr(final String key) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long incr(final String key, final long delta) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decr(final String key) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long decr(final String key, final long delta) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void disconnect() {
        }
    }

    @Test
    void containsFailureHandlesNullDirectMatchLeafAndCyclesAndCheckBulkKeyReportsIndex() {
        assertFalse(AbstractDistributedCacheClient.containsFailure(null, t -> true, null));
        assertTrue(AbstractDistributedCacheClient.containsFailure(new InterruptedException(), InterruptedException.class::isInstance, null));
        assertFalse(AbstractDistributedCacheClient.containsFailure(new IllegalStateException("leaf"), InterruptedException.class::isInstance, null));

        final IllegalStateException cycleA = new IllegalStateException("a");
        final IllegalStateException cycleB = new IllegalStateException("b", cycleA);
        cycleA.addSuppressed(cycleB);
        assertFalse(AbstractDistributedCacheClient.containsFailure(cycleA, InterruptedException.class::isInstance, null));

        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> AbstractDistributedCacheClient.checkBulkKeys("ok", "bad\uDC00"));
        assertTrue(ex.getMessage().contains("index 1") && ex.getMessage().contains("index: 3"), ex::getMessage);
    }

    @SuppressWarnings("unchecked")
    private static <T> DistributedCacheClient<T> newProxy(final InvocationHandler handler) {
        return (DistributedCacheClient<T>) Proxy.newProxyInstance(DistributedCacheClient.class.getClassLoader(),
                new Class<?>[] { DistributedCacheClient.class }, handler);
    }
}
