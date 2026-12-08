/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.MoreExecutors;
import com.landawn.abacus.util.Properties;
import com.landawn.abacus.util.u.Optional;

/**
 * Covers the {@link AbstractCache} async wrappers and property helpers via the concrete
 * {@link LocalCache} subclass.
 */

class AbstractCacheTest {

    // Properties

    @Test
    void getPropertiesReturnsMutableProperties() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> props = cache.getProperties();
            assertNotNull(props);
            // Returns the same instance on subsequent calls.
            assertTrue(props == cache.getProperties());
        } finally {
            cache.close();
        }
    }

    /**
     * Regression for the synchronized-wrapper gap: {@link Properties} implements
     * {@code computeIfAbsent} as separate {@code get}/{@code put} calls unless the cache's wrapper
     * delegates it to the synchronized backing map. With separate calls every worker can run the
     * mapping function for the same absent key; the atomic implementation runs it exactly once.
     */
    @Test
    void propertiesComputeIfAbsentIsAtomic() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            final int threads = 16;
            final ExecutorService pool = Executors.newFixedThreadPool(threads);
            final CountDownLatch ready = new CountDownLatch(threads);
            final CountDownLatch start = new CountDownLatch(1);
            final CountDownLatch firstMappingStarted = new CountDownLatch(1);
            final CountDownLatch releaseMapping = new CountDownLatch(1);
            final AtomicInteger mappingCalls = new AtomicInteger();
            final java.util.Queue<Thread> workers = new java.util.concurrent.ConcurrentLinkedQueue<>();
            final List<Future<String>> futures = new ArrayList<>();

            try {
                for (int i = 0; i < threads; i++) {
                    futures.add(pool.submit(() -> {
                        workers.add(Thread.currentThread());
                        ready.countDown();
                        assertTrue(start.await(10, TimeUnit.SECONDS));

                        return cache.getProperties().computeIfAbsent("shared", key -> {
                            mappingCalls.incrementAndGet();
                            firstMappingStarted.countDown();

                            try {
                                assertTrue(releaseMapping.await(10, TimeUnit.SECONDS));
                            } catch (final InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(e);
                            }

                            return "computed";
                        }).toString();
                    }));
                }

                assertTrue(ready.await(10, TimeUnit.SECONDS));
                start.countDown();
                assertTrue(firstMappingStarted.await(10, TimeUnit.SECONDS));

                // Every other worker must be blocked on the same map mutex while the first mapper waits.
                com.landawn.abacus.TestSupport.awaitCondition("competing computeIfAbsent calls to block",
                        () -> mappingCalls.get() == 1 && workers.stream().filter(thread -> thread.getState() == Thread.State.BLOCKED).count() == threads - 1);
                releaseMapping.countDown();

                for (final Future<String> future : futures) {
                    assertEquals("computed", future.get(10, TimeUnit.SECONDS));
                }

                assertEquals(1, mappingCalls.get(), "the mapping function must run once for one absent key");
            } finally {
                releaseMapping.countDown();
                pool.shutdownNow();
            }
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesConcurrentMutationIsThreadSafe() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            final int threads = 8;
            final int perThread = 250;
            final ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                final CountDownLatch start = new CountDownLatch(1);
                final List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    final int id = t;
                    futures.add(pool.submit(() -> {
                        assertTrue(start.await(10, TimeUnit.SECONDS));
                        for (int i = 0; i < perThread; i++) {
                            cache.setProperty("p-" + id + "-" + i, id * perThread + i);
                        }
                        return null;
                    }));
                }
                start.countDown();
                for (final Future<?> f : futures) {
                    f.get(30, TimeUnit.SECONDS);
                }
            } finally {
                pool.shutdownNow();
            }

            assertEquals(threads * perThread, cache.getProperties().size());
            for (int t = 0; t < threads; t++) {
                for (int i = 0; i < perThread; i++) {
                    final Integer value = cache.getProperty("p-" + t + "-" + i);
                    assertNotNull(value);
                    assertEquals(t * perThread + i, value.intValue());
                }
            }
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesDontAffectCacheEntries() {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.put("a", "1");
            cache.setProperty("a", "this-is-a-property");
            // Cache entries and properties live in separate spaces.
            assertEquals("1", cache.getOrNull("a"));
            assertEquals("this-is-a-property", cache.getProperty("a"));
            assertDoesNotThrow(() -> cache.removeProperty("a"));
            assertEquals("1", cache.getOrNull("a"));
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesMergeValidatesValueBeforeFunctionWithoutChangingMapping() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> props = cache.getProperties();
            props.put("key", "original");
            final AtomicInteger calls = new AtomicInteger();

            assertThrows(NullPointerException.class, () -> props.merge("key", null, null));
            assertThrows(NullPointerException.class, () -> props.merge("key", null, (oldValue, newValue) -> {
                calls.incrementAndGet();
                return newValue;
            }));
            assertEquals(0, calls.get());
            assertEquals("original", props.get("key"));
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesNullNamesValuesAndRemappingResultsRemainSupported() {
        final LocalCache<String, String> cache = newCache();
        try {
            assertNull(cache.setProperty(null, null));
            final Properties<String, Object> props = cache.getProperties();
            assertTrue(props.containsKey(null));
            assertNull(cache.getProperty(null));

            assertEquals("initial", props.merge(null, "initial", (oldValue, newValue) -> {
                throw new AssertionError("A null mapping must use the incoming value directly");
            }));
            assertEquals("initial", cache.getProperty(null));
            assertNull(props.merge(null, "replacement", (oldValue, newValue) -> null));
            assertFalse(props.containsKey(null));

            cache.setProperty(null, "final");
            assertEquals("final", cache.removeProperty(null));
            assertNull(cache.removeProperty(null));
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesToStringPreservesDirectSelfReference() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            properties.put("self", properties);
            assertEquals("{self=(this Map)}", properties.toString());
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesToStringSerializesConcurrentMutation() throws Exception {
        final LocalCache<String, String> cache = newCache();
        final CountDownLatch formattingStarted = new CountDownLatch(1);
        final CountDownLatch finishFormatting = new CountDownLatch(1);
        final CountDownLatch mutationStarted = new CountDownLatch(1);
        final AtomicReference<String> formatted = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Properties<String, Object> properties = cache.getProperties();

        properties.put("first", new Object() {
            @Override
            public String toString() {
                formattingStarted.countDown();
                try {
                    assertTrue(finishFormatting.await(5, TimeUnit.SECONDS));
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
                return "value";
            }
        });
        properties.put("second", "tail");
        final Thread reader = new Thread(() -> {
            try {
                formatted.set(properties.toString());
            } catch (final Throwable e) {
                failure.set(e);
            }
        });
        final Thread writer = new Thread(() -> {
            mutationStarted.countDown();
            properties.put("third", "added");
        });

        try {
            reader.start();
            assertTrue(formattingStarted.await(5, TimeUnit.SECONDS));
            writer.start();
            assertTrue(mutationStarted.await(5, TimeUnit.SECONDS));

            // Wait until the writer either blocks on the synchronized map or completes the
            // mutation. The latter deterministically invalidates the old unlocked iterator.
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (writer.isAlive() && writer.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                Thread.yield();
            }
            assertTrue(!writer.isAlive() || writer.getState() == Thread.State.BLOCKED);
            finishFormatting.countDown();
            reader.join(5000);
            writer.join(5000);

            assertFalse(reader.isAlive());
            assertFalse(writer.isAlive());
            assertNull(failure.get());
            assertEquals("{first=value, second=tail}", formatted.get());
            assertEquals("added", properties.get("third"));
        } finally {
            finishFormatting.countDown();
            reader.join(5000);
            writer.join(5000);
            cache.close();
        }
    }

    @ParameterizedTest(name = "existing property: {0}")
    @ValueSource(booleans = { false, true })
    void propertyCallbacksRejectNullWithoutMutatingValues(final boolean existing) {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            if (existing) {
                properties.put("key", "value");
            }
            final Properties<String, Object> before = properties.copy();

            assertThrows(IllegalArgumentException.class, () -> properties.forEach(null));
            assertThrows(IllegalArgumentException.class, () -> properties.replaceAll(null));
            assertThrows(IllegalArgumentException.class, () -> properties.computeIfAbsent("key", null));
            assertThrows(IllegalArgumentException.class, () -> properties.computeIfPresent("key", null));
            assertThrows(IllegalArgumentException.class, () -> properties.compute("key", null));
            assertThrows(IllegalArgumentException.class, () -> properties.merge("key", "other", null));
            assertThrows(NullPointerException.class, () -> properties.merge("key", null, (a, b) -> a));
            assertEquals(before, properties);
        } finally {
            cache.close();
        }
    }

    @Test
    void propertyConditionalUpdatesPreserveExistingValues() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            assertEquals("fallback", properties.getOrDefault("missing", "fallback"));
            assertNull(properties.putIfAbsent("owner", "Ada"));
            assertEquals("Ada", properties.putIfAbsent("owner", "Grace"));
            assertEquals("Ada", properties.getOrDefault("owner", "fallback"));
            assertNull(properties.replace("missing", "value"));
            assertFalse(properties.replace("owner", "wrong", "value"));
            assertTrue(properties.replace("owner", "Ada", "Grace"));
            assertEquals("Grace", properties.replace("owner", "Linus"));
            assertFalse(properties.remove("owner", "Grace"));
            assertTrue(properties.remove("owner", "Linus"));
            assertFalse(properties.containsKey("owner"));
        } finally {
            cache.close();
        }
    }

    @Test
    void propertyCopyIsAnIndependentSnapshot() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            properties.put("key", "before");
            final Properties<String, Object> copy = properties.copy();
            properties.put("key", "after");
            copy.put("copyOnly", 1);
            assertEquals("before", copy.get("key"));
            assertEquals("after", properties.get("key"));
            assertFalse(properties.containsKey("copyOnly"));
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesPutAllAndEqualsSynchronizePeersWithoutDeadlock() throws Exception {
        final LocalCache<String, String> cache1 = newCache();
        final LocalCache<String, String> cache2 = newCache();
        final java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            final Properties<String, Object> p1 = cache1.getProperties();
            final Properties<String, Object> p2 = cache2.getProperties();

            assertThrows(NullPointerException.class, () -> p1.putAll(null));

            p2.put("a", 1);
            p2.put("b", 2);
            p1.putAll(p2);
            p1.putAll(p1); // self-putAll must be a safe no-op
            assertEquals(p1, p1);
            assertEquals(p1, p2);
            assertEquals(p1, Map.of("a", 1, "b", 2));
            assertFalse(p1.equals(null));
            assertFalse(p1.equals("not-a-map"));

            // Symmetric concurrent equals(peer) and putAll(peer) must never AB-BA deadlock.
            final java.util.concurrent.Future<?> f1 = pool.submit(() -> {
                for (int i = 0; i < 500; i++) {
                    p1.put("k" + (i & 7), i);
                    p1.equals(p2);
                    p1.putAll(p2);
                }
            });
            final java.util.concurrent.Future<?> f2 = pool.submit(() -> {
                for (int i = 0; i < 500; i++) {
                    p2.put("k" + (i & 7), i);
                    p2.equals(p1);
                    p2.putAll(p1);
                }
            });
            f1.get(10, TimeUnit.SECONDS);
            f2.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            cache1.close();
            cache2.close();
        }
    }

    @Test
    void propertyRemappingSupportsCreationReplacementAndRemoval() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            assertNull(properties.computeIfPresent("count", (key, value) -> {
                throw new AssertionError("Missing values must not invoke the mapper");
            }));
            assertEquals(1, properties.compute("count", (key, value) -> value == null ? 1 : 0));
            assertEquals(2, properties.computeIfPresent("count", (key, value) -> (Integer) value + 1));
            assertEquals(5, properties.merge("count", 3, (oldValue, value) -> (Integer) oldValue + (Integer) value));
            assertNull(properties.compute("count", (key, value) -> null));
            assertFalse(properties.containsKey("count"));
            properties.put("a", 1);
            properties.put("b", 2);
            properties.replaceAll((key, value) -> (Integer) value * 10);
            final Map<String, Object> visited = new HashMap<>();
            properties.forEach(visited::put);
            assertEquals(Map.of("a", 10, "b", 20), visited);
        } finally {
            cache.close();
        }
    }

    @Test
    void removeProperty() {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.setProperty("foo", "bar");
            final String removed = cache.removeProperty("foo");
            assertEquals("bar", removed);
            assertNull(cache.getProperty("foo"));
        } finally {
            cache.close();
        }
    }

    @Test
    void removePropertyMissing() {
        final LocalCache<String, String> cache = newCache();
        try {
            assertNull(cache.removeProperty("never-set"));
        } finally {
            cache.close();
        }
    }

    @Test
    void setAndGetProperty() {
        final LocalCache<String, String> cache = newCache();
        try {
            assertNull(cache.setProperty("name", "alpha"));
            final String name = cache.getProperty("name");
            assertEquals("alpha", name);
        } finally {
            cache.close();
        }
    }

    @Test
    void setPropertyReturnsPreviousValue() {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.setProperty("name", "v1");
            final String prev = cache.setProperty("name", "v2");
            assertEquals("v1", prev);
            assertEquals("v2", cache.getProperty("name"));
        } finally {
            cache.close();
        }
    }

    // Reads

    @Test
    void getMissing() {
        final LocalCache<String, String> cache = newCache();
        try {
            assertFalse(cache.get("missing").isPresent());
        } finally {
            cache.close();
        }
    }

    @Test
    void getWrapsGetOrNull() {
        final RecordingCache<String, String> cache = new RecordingCache<>();
        try {
            cache.put("k", "v");
            assertTrue(cache.get("k").isPresent());
            assertEquals("v", cache.get("k").get());
            assertFalse(cache.get("missing").isPresent());
        } finally {
            cache.close();
        }
    }

    // Writes

    @Test
    void putTwoArgDelegatesDefaultLiveAndIdleTimesNoSwap() {
        final long liveTime = 111_000L;
        final long idleTime = 222_000L;
        final RecordingCache<String, String> cache = new RecordingCache<>(liveTime, idleTime);
        try {
            assertTrue(cache.put("k", "v"));
            assertEquals(liveTime, cache.lastLiveTime, "defaultLiveTime must be forwarded as liveTime");
            assertEquals(idleTime, cache.lastMaxIdleTime, "defaultMaxIdleTime must be forwarded as maxIdleTime");
        } finally {
            cache.close();
        }
    }

    @Test
    void putTwoArgUsesInterfaceDefaultsWhenConstructedWithoutArgs() {
        final RecordingCache<String, String> cache = new RecordingCache<>();
        try {
            assertTrue(cache.put("k", "v"));
            assertEquals(Cache.DEFAULT_LIVE_TIME, cache.lastLiveTime);
            assertEquals(Cache.DEFAULT_MAX_IDLE_TIME, cache.lastMaxIdleTime);
        } finally {
            cache.close();
        }
    }

    // Async operations

    @Test
    void asyncContainsKeyReportsPresence() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.put("k", "v");
            assertTrue(cache.asyncContainsKey("k").get());
            assertFalse(cache.asyncContainsKey("missing").get());
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncGetOrNullMissing() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            assertNull(cache.asyncGetOrNull("none").get());
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncGetOrNullReturnsPresentValue() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.put("k", "v");
            assertEquals("v", cache.asyncGetOrNull("k").get());
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncGetReturnsPresentValue() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.put("k", "v");
            final ContinuableFuture<Optional<String>> f = cache.asyncGet("k");
            final Optional<String> opt = f.get();
            assertTrue(opt.isPresent());
            assertEquals("v", opt.get());
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncOperationsRunOnDaemonThreads() throws Exception {
        final Boolean daemon = AbstractCache.asyncExecutor.execute(() -> Thread.currentThread().isDaemon()).get();
        assertTrue(daemon, "async cache tasks must run on daemon threads");
    }

    @Test
    void asyncPutStoresValue() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            assertTrue(cache.asyncPut("k", "v").get());
            assertEquals("v", cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncPutWithTimes() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            assertTrue(cache.asyncPut("k", "v", 5000, 5000).get());
            assertEquals("v", cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncRemoveDeletesValue() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            cache.put("k", "v");
            assertNull(cache.asyncRemove("k").get());
            assertNull(cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void asyncValidationFailuresRemainInFuture() {
        final LocalCache<String, String> cache = newCache();
        try {
            final ContinuableFuture<String> invalidKey = assertDoesNotThrow(() -> cache.asyncGetOrNull(null));
            final ExecutionException invalidKeyFailure = assertThrows(ExecutionException.class, () -> invalidKey.get(5, TimeUnit.SECONDS));
            assertTrue(invalidKeyFailure.getCause() instanceof IllegalArgumentException);

            cache.close();
            final ContinuableFuture<Boolean> closedCache = assertDoesNotThrow(() -> cache.asyncPut(null, null));
            final ExecutionException closedFailure = assertThrows(ExecutionException.class, () -> closedCache.get(5, TimeUnit.SECONDS));
            assertTrue(closedFailure.getCause() instanceof IllegalStateException);
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void writeSerializationErrorsPropagateDirectlyAndThroughAsyncFutures() {
        final DistributedCacheClient<Object> client = mock(DistributedCacheClient.class);
        final Cache<String, Object> cache = new DistributedCache<>(client);
        final Object value = new Object();
        final StackOverflowError failure = new StackOverflowError("cyclic serialized value");
        // Inject the client's documented serialization error without exhausting the test thread's stack.
        when(client.put("a2V5", value, Cache.DEFAULT_LIVE_TIME)).thenThrow(failure);

        try {
            assertSame(failure, assertThrows(StackOverflowError.class, () -> cache.put("key", value)));
            assertSame(failure, assertThrows(StackOverflowError.class, () -> cache.put("key", value, Cache.DEFAULT_LIVE_TIME, Cache.DEFAULT_MAX_IDLE_TIME)));

            final ContinuableFuture<Boolean> defaultWrite = assertDoesNotThrow(() -> cache.asyncPut("key", value));
            final ContinuableFuture<Boolean> explicitWrite = assertDoesNotThrow(
                    () -> cache.asyncPut("key", value, Cache.DEFAULT_LIVE_TIME, Cache.DEFAULT_MAX_IDLE_TIME));
            assertSame(failure, assertThrows(ExecutionException.class, () -> defaultWrite.get(5, TimeUnit.SECONDS)).getCause());
            assertSame(failure, assertThrows(ExecutionException.class, () -> explicitWrite.get(5, TimeUnit.SECONDS)).getCause());
        } finally {
            cache.close();
        }
    }

    // Lifecycle

    /**
     * The real JVM-shutdown path, in a fresh child JVM: with abacus-common already initialized (as
     * in any application that used it before shutting down), AbstractCache can be initialized from a
     * shutdown hook and its executor runs tasks on daemon threads. Without abacus-common initialized
     * first, abacus-common's own class initialization fails, which this library cannot intercept;
     * that limitation is documented on createAsyncExecutor and deliberately not asserted here.
     */
    @Test
    void abstractCacheInitializesFromAShutdownHookWhenAbacusCommonIsAlreadyLoaded() throws Exception {
        final String javaBin = java.nio.file.Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        final Process process = new ProcessBuilder(javaBin, "-cp", System.getProperty("java.class.path"), ShutdownHookInitialization.class.getName())
                .redirectErrorStream(true)
                .start();

        final String output;
        try (java.io.InputStream in = process.getInputStream()) {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the child JVM must exit");
            output = new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        } finally {
            process.destroyForcibly();
        }

        assertTrue(output.contains("SHUTDOWN-INIT-OK daemon=true"), output);
    }

    /** Child-JVM entry point for {@link #abstractCacheInitializesFromAShutdownHookWhenAbacusCommonIsAlreadyLoaded()}. */
    public static final class ShutdownHookInitialization {
        public static void main(final String[] args) {
            // Initialize abacus-common (and its own shutdown hooks) while the JVM is still running.
            com.landawn.abacus.util.N.max(1, 2);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    Class.forName(AbstractCache.class.getName(), true, ShutdownHookInitialization.class.getClassLoader());
                    final java.lang.reflect.Field field = AbstractCache.class.getDeclaredField("asyncExecutor");
                    field.setAccessible(true);
                    final AsyncExecutor executor = (AsyncExecutor) field.get(null);
                    final boolean daemon = executor.execute(() -> Thread.currentThread().isDaemon()).get(10, TimeUnit.SECONDS);
                    System.out.println("SHUTDOWN-INIT-OK daemon=" + daemon);
                } catch (final Throwable t) {
                    System.out.println("SHUTDOWN-INIT-FAILED " + t);
                }
                System.out.flush();
            }));
        }
    }

    @Test
    void createAsyncExecutorFallsBackToDaemonPoolDuringJvmShutdown() throws Exception {
        final Method factory = AbstractCache.class.getDeclaredMethod("createAsyncExecutor");
        factory.setAccessible(true);

        try (MockedStatic<MoreExecutors> moreExecutors = Mockito.mockStatic(MoreExecutors.class)) {
            moreExecutors.when(() -> MoreExecutors.getExitingExecutorService(ArgumentMatchers.any(ThreadPoolExecutor.class)))
                    .thenThrow(new IllegalStateException("Shutdown in progress"));

            final AsyncExecutor executor = (AsyncExecutor) factory.invoke(null);
            assertNotNull(executor);

            try {
                final Boolean ranOnDaemon = executor.execute(() -> Thread.currentThread().isDaemon()).get(5, TimeUnit.SECONDS);
                assertTrue(ranOnDaemon);
            } finally {
                ((ExecutorService) executor.getExecutor()).shutdownNow();
            }
        }
    }

    @Test
    void cacheContractDeclaresCloseWithoutBeingAutoCloseable() throws NoSuchMethodException {
        assertFalse(AutoCloseable.class.isAssignableFrom(Cache.class));
        assertFalse(java.io.Closeable.class.isAssignableFrom(Cache.class));
        assertEquals(void.class, Cache.class.getDeclaredMethod("close").getReturnType());
    }

    /**
     * Property mutators are lifecycle-guarded like the data operations: mutating the property bag
     * of a closed cache is a lifecycle bug and fails fast with {@link IllegalStateException}.
     * Property reads remain usable after close, like other configuration accessors.
     */
    @Test
    void propertyMutatorsAfterCloseThrowIllegalStateExceptionWhileReadsStayUsable() {
        final LocalCache<String, String> cache = newCache();
        cache.setProperty("region", "us-east");
        cache.close();

        assertThrows(IllegalStateException.class, () -> cache.setProperty("region", "eu-west"));
        assertThrows(IllegalStateException.class, () -> cache.removeProperty("region"));

        // Reads are configuration accessors and stay usable; the failed mutations changed nothing.
        assertEquals("us-east", cache.getProperty("region"));
        assertEquals("us-east", cache.getProperties().get("region"));
    }

    private LocalCache<String, String> newCache() {
        return new LocalCache<>(100, 0);
    }

    /**
     * Minimal in-memory {@link AbstractCache} used to assert the base-class delegation logic
     * directly, without relying on {@link LocalCache} internals. It records the expiration
     * arguments seen by the four-arg {@link #put(Object, Object, long, long)}.
     */
    private static final class RecordingCache<K, V> extends AbstractCache<K, V> {
        private final Map<K, V> store = new HashMap<>();
        long lastLiveTime = Long.MIN_VALUE;
        long lastMaxIdleTime = Long.MIN_VALUE;
        private boolean closed = false;

        RecordingCache() {
            super();
        }

        RecordingCache(final long defaultLiveTime, final long defaultMaxIdleTime) {
            super(defaultLiveTime, defaultMaxIdleTime);
        }

        @Override
        public V getOrNull(final K key) {
            return store.get(key);
        }

        @Override
        public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime) {
            lastLiveTime = liveTime;
            lastMaxIdleTime = maxIdleTime;
            store.put(key, value);
            return true;
        }

        @Override
        public void remove(final K key) {
            store.remove(key);
        }

        @Override
        public boolean containsKey(final K key) {
            return store.containsKey(key);
        }

        @Override
        public Set<K> keySet() {
            return store.keySet();
        }

        @Override
        public int size() {
            return store.size();
        }

        @Override
        public void clear() {
            store.clear();
        }

        @Override
        public void close() {
            closed = true;
            store.clear();
        }

        @Override
        public boolean isClosed() {
            return closed;
        }
    }
}
