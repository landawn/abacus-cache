/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/** Both pairs of default methods must dispatch to the implemented name and stop recursive delegation. */
class DistributedCacheClientCompatibilityTest {

    @Test
    void currentWriteNamesDelegateToLegacyImplementation() {
        final LegacyNamingClient<String> legacy = new LegacyNamingClient<>();
        assertTrue(legacy.put("k", "v", 0));
        assertEquals("v", legacy.get("k"));
        assertTrue(legacy.remove("k"));
        assertNull(legacy.get("k"));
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

    /** A proxy handler that genuinely implements the legacy counterpart still uses the defaults. */
    @Test
    void proxyDispatchesToConcreteSetAndDeleteMethods() {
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

            Class<?> loadFixture() throws IOException {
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

    @SuppressWarnings("deprecation")
    @ParameterizedTest(name = "{0}")
    @MethodSource("clientsWithoutConcreteWrites")
    void bothDirectionsRejectMissingWriteAndRemovalImplementations(final String scenario, final DistributedCacheClient<String> client) {
        final UnsupportedOperationException putFailure = assertThrows(UnsupportedOperationException.class, () -> client.put("k", "v", 0));
        final UnsupportedOperationException setFailure = assertThrows(UnsupportedOperationException.class, () -> client.set("k", "v", 0));
        final UnsupportedOperationException removeFailure = assertThrows(UnsupportedOperationException.class, () -> client.remove("k"));
        final UnsupportedOperationException deleteFailure = assertThrows(UnsupportedOperationException.class, () -> client.delete("k"));

        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either put(...) or set(...)",
                putFailure.getMessage());
        assertEquals(putFailure.getMessage(), setFailure.getMessage());
        assertEquals("A DistributedCacheClient implementation must provide a non-recursive implementation of either remove(...) or delete(...)",
                removeFailure.getMessage());
        assertEquals(removeFailure.getMessage(), deleteFailure.getMessage());
    }

    /**
     * The delegation-cycle guard is keyed on (thread, client, name-pair) only — it cannot tell a
     * true cycle from a nested bridged call with a different key. The javadoc therefore requires
     * that an overriding pair member never call back into its bridged counterpart on {@code this},
     * even for a different key. This test pins that documented fail-fast behavior.
     */
    @Test
    void nestedWriteToADifferentKeyStillTripsTheRecursionGuard() {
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

    private static Stream<Arguments> clientsWithoutConcreteWrites() {
        // A proxy declares every interface method, but its handler can still invoke both defaults recursively.
        final DistributedCacheClient<String> proxy = newProxy((self, method, args) -> InvocationHandler.invokeDefault(self, method, args));
        return Stream.of(Arguments.of("missing counterparts", new MissingWriteNamesClient<>()), Arguments.of("recursive proxy", proxy));
    }

    @SuppressWarnings("unchecked")
    private static <T> DistributedCacheClient<T> newProxy(final InvocationHandler handler) {
        return (DistributedCacheClient<T>) Proxy.newProxyInstance(DistributedCacheClient.class.getClassLoader(),
                new Class<?>[] { DistributedCacheClient.class }, handler);
    }

    private static final class OptionalApi {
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
}
