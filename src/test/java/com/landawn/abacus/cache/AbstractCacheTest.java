/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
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

import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Properties;
import com.landawn.abacus.util.u.Optional;

class AbstractCacheTest {

    // Field access

    @Test
    void invalidFieldHandlePreservesTheLookupFailure() {
        final ExceptionInInitializerError failure = assertThrows(ExceptionInInitializerError.class,
                () -> AbstractCache.fieldHandle(MethodHandles.lookup(), "missingField", int.class));
        assertTrue(failure.getCause() instanceof NoSuchFieldException);
    }

    // Asynchronous executor initialization

    @Test
    void asyncOperationsRunOnDaemonThreads() throws Exception {
        final Boolean daemon = AbstractCache.asyncExecutor.execute(() -> Thread.currentThread().isDaemon()).get();
        assertTrue(daemon, "async cache tasks must run on daemon threads");
    }

    @Test
    void createAsyncExecutorFallsBackToDaemonPoolDuringJvmShutdown() throws Exception {
        Class.forName(AbstractCache.class.getName());
        final Runtime runtime = mock(Runtime.class);
        Mockito.doThrow(new IllegalStateException("Shutdown in progress")).when(runtime).addShutdownHook(ArgumentMatchers.any(Thread.class));
        final AsyncExecutor executor;
        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            executor = AbstractCache.createAsyncExecutor();
        }
        try {
            assertTrue(executor.execute(() -> Thread.currentThread().isDaemon()).get(5, TimeUnit.SECONDS));
        } finally {
            ((ExecutorService) executor.getExecutor()).shutdownNow();
        }
    }

    /**
     * The real JVM-shutdown path, in a fresh child JVM: with abacus-common already initialized (as
     * in any application that used it before shutting down), AbstractCache can be initialized from a
     * shutdown hook and its executor runs tasks on daemon threads. Without abacus-common initialized
     * first, abacus-common's own class initialization fails, which this library cannot intercept;
     * that limitation is documented on createAsyncExecutor and deliberately not asserted here.
     */
    @Test
    void abstractCacheInitializesFromAShutdownHookWhenAbacusCommonIsAlreadyLoaded() throws Exception {
        final String javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        // This small probe runs alongside Surefire. The JVM's machine-sized default initial
        // heap can consume nearly a gigabyte before the shutdown hook even starts.
        final Process process = new ProcessBuilder(javaBin, "-Xms16m", "-Xmx128m", "-cp", System.getProperty("java.class.path"),
                ShutdownHookInitialization.class.getName()).redirectErrorStream(true).start();

        final String output;
        try (InputStream in = process.getInputStream()) {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "the child JVM must exit");
            output = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } finally {
            process.destroyForcibly();
        }

        assertTrue(output.contains("SHUTDOWN-INIT-OK daemon=true"), output);
    }

    /** Child-JVM entry point for {@link #abstractCacheInitializesFromAShutdownHookWhenAbacusCommonIsAlreadyLoaded()}. */
    public static final class ShutdownHookInitialization {
        public static void main(final String[] args) {
            // Initialize abacus-common (and its own shutdown hooks) while the JVM is still running.
            N.max(1, 2);

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                try {
                    Class.forName(AbstractCache.class.getName(), true, ShutdownHookInitialization.class.getClassLoader());
                    final Field field = AbstractCache.class.getDeclaredField("asyncExecutor");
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

    // Task admission and worker reuse

    @Test
    void shutdownPoolHonorsACustomRejectionHandlerWithoutRunningTheTask() {
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(2)) {
            final AtomicReference<Runnable> rejected = new AtomicReference<>();
            pool.setRejectedExecutionHandler((task, executor) -> rejected.set(task));
            pool.shutdown();
            final Runnable task = () -> {
                throw new AssertionError("Rejected task ran");
            };
            pool.execute(task);
            assertSame(task, rejected.get());
            assertEquals(0, pool.getTaskCount());
        }
    }

    @Test
    void rejectedSubmissionsDoNotGrowTheCoreWhileAWorkerIsBusy() throws Exception {
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(8)) {
            final CountDownLatch started = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            try {
                pool.submit(() -> {
                    started.countDown();
                    release.await();
                    return null;
                });
                assertTrue(started.await(5, TimeUnit.SECONDS));
                assertThrows(NullPointerException.class, () -> pool.execute(null));
                assertEquals(1, pool.getCorePoolSize());
                pool.shutdown();
                assertThrows(RejectedExecutionException.class, () -> pool.execute(() -> {
                }));
                assertEquals(1, pool.getCorePoolSize());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void serialSubmissionsReuseOneIdleWorkerEvenAfterAnEarlierBurstTimesOut() throws Exception {
        try (ThreadPoolExecutor pool = Mockito.spy(AbstractCache.createAsyncPool(8))) {
            // A failed submission has no afterExecute callback to reverse its contribution.
            assertThrows(NullPointerException.class, () -> pool.execute(null));
            assertSerialWorkerReuse(pool);
            assertEquals(1, pool.getLargestPoolSize());

            final CountDownLatch running = new CountDownLatch(8);
            final CountDownLatch release = new CountDownLatch(1);
            try {
                for (int i = 0; i < 8; i++) {
                    pool.submit(() -> {
                        running.countDown();
                        release.await();
                        return null;
                    });
                }
                assertTrue(running.await(5, TimeUnit.SECONDS), "pending tasks must start without waiting for a full queue");
            } finally {
                release.countDown();
            }

            awaitCondition("burst to finish", () -> pool.getActiveCount() == 0);
            Mockito.clearInvocations(pool);
            assertEquals(42, pool.submit(() -> 42).get(5, TimeUnit.SECONDS));
            Mockito.verify(pool, Mockito.never()).getPoolSize();

            pool.setKeepAliveTime(20, TimeUnit.MILLISECONDS);
            awaitCondition("all idle workers to expire", () -> pool.getPoolSize() == 0);
            pool.setKeepAliveTime(180, TimeUnit.SECONDS);
            assertSerialWorkerReuse(pool);
        }
    }

    @Test
    void serialSubmissionsReuseAnIdleWorkerWhenOneTaskOutlivesTheBurst() throws Exception {
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(8)) {
            final CountDownLatch running = new CountDownLatch(8);
            final CountDownLatch releaseBurst = new CountDownLatch(1);
            final CountDownLatch releaseLast = new CountDownLatch(1);
            try {
                for (int i = 0; i < 8; i++) {
                    final CountDownLatch gate = i == 0 ? releaseLast : releaseBurst;
                    pool.submit(() -> {
                        running.countDown();
                        gate.await();
                        return null;
                    });
                }
                assertTrue(running.await(5, TimeUnit.SECONDS));
                pool.setKeepAliveTime(20, TimeUnit.MILLISECONDS);
                releaseBurst.countDown();
                awaitCondition("only the blocked worker to remain", () -> pool.getPoolSize() == 1);
                pool.setKeepAliveTime(180, TimeUnit.SECONDS);

                final Thread idle = pool.submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
                for (int i = 1; i < 7; i++) {
                    awaitCondition("the second worker to be idle", () -> pool.getActiveCount() == 1);
                    assertSame(idle, pool.submit(Thread::currentThread).get(5, TimeUnit.SECONDS));
                }
                assertEquals(2, pool.getPoolSize());
            } finally {
                releaseBurst.countDown();
                releaseLast.countDown();
            }
        }
    }

    @Test
    void submissionToARetiringIdleWorkerDoesNotWaitForTheBusyWorker() throws Exception {
        // The idle worker can take the marker before this thread locks the queue. Use a fresh pool then.
        boolean submitted = false;
        for (int attempt = 0; attempt < 10 && !submitted; attempt++) {
            submitted = submitWhileTheIdleWorkerRetires();
        }
        assertTrue(submitted, "the idle worker took the marker in every attempt");
    }

    @Test
    void concurrentSubmissionWhileResettingAnIdlePoolStillStartsBothWorkers() throws Exception {
        try (ThreadPoolExecutor pool = Mockito.spy(AbstractCache.createAsyncPool(8))) {
            // Simulate a previous peak whose workers have all expired. Interleave the second
            // submission exactly after the reset decision and before the lower core is visible.
            pool.setCorePoolSize(8);
            final CountDownLatch release = new CountDownLatch(1);
            Mockito.doAnswer(call -> {
                pool.submit(() -> {
                    release.await();
                    return null;
                });
                return call.callRealMethod();
            }).when(pool).setCorePoolSize(1);

            try {
                final Future<Integer> result = pool.submit(() -> 42);
                assertEquals(2, pool.getPoolSize(), "one blocked task must not prevent the other from running");
                assertEquals(42, result.get(5, TimeUnit.SECONDS));
            } finally {
                release.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 3 })
    void retiringWorkersStartOnlyEnoughReplacementsForQueuedTasks(final int demand) throws Exception {
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger created = new AtomicInteger();
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(8)) {
            try {
                final var factory = pool.getThreadFactory();
                // Keep the queue intact while recreating the old peak. ThreadPoolExecutor permits a
                // factory to decline thread creation and still accepts tasks into its queue.
                pool.setThreadFactory(_ -> null);
                final List<Future<Integer>> results = new ArrayList<>();
                for (int i = 0; i < demand; i++) {
                    results.add(pool.submit(() -> 42));
                }
                pool.setCorePoolSize(8);
                assertEquals(demand, pool.getQueue().size());

                // Replacements are registered in the pool but cannot yet increment liveWorkers or
                // consume a task. Each retiring thread therefore sees the same nonempty queue.
                pool.setThreadFactory(worker -> {
                    created.incrementAndGet();
                    return Thread.ofPlatform().daemon().unstarted(() -> {
                        try {
                            release.await();
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        worker.run();
                    });
                });
                for (int i = 0; i < 8; i++) {
                    // Run the real factory's retirement callback after an empty worker body.
                    final Thread retiring = factory.newThread(() -> {
                    });
                    retiring.start();
                    assertTrue(retiring.join(Duration.ofSeconds(5)));
                }
                assertEquals(demand, created.get());
                release.countDown();
                for (final Future<Integer> result : results) {
                    assertEquals(42, result.get(5, TimeUnit.SECONDS));
                }
            } finally {
                release.countDown();
                // A regression that starts no workers must not leave close() waiting on a full queue.
                pool.shutdownNow();
            }
        }
    }

    @Test
    void retiringWorkerIgnoresOutOfMemoryErrorWhenStartingReplacement() throws Exception {
        final AtomicReference<Throwable> uncaught = new AtomicReference<>();
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(8)) {
            try {
                final var originalFactory = pool.getThreadFactory();
                // Queue a task without starting a worker so liveWorkers stays zero while outstanding is one.
                pool.setThreadFactory(_ -> null);
                final Future<Integer> queued = pool.submit(() -> 42);
                assertEquals(1, pool.getQueue().size());

                // Fail replacement creation with OutOfMemoryError as when no native thread is available.
                pool.setThreadFactory(_ -> {
                    throw new OutOfMemoryError("unable to create native thread");
                });
                final Thread retiring = originalFactory.newThread(() -> {
                });
                retiring.setUncaughtExceptionHandler((thread, error) -> uncaught.set(error));
                retiring.start();
                assertTrue(retiring.join(Duration.ofSeconds(5)));
                assertNull(uncaught.get(), "OutOfMemoryError during replacement creation must be absorbed");
                assertEquals(1, pool.getQueue().size(), "queued task must remain intact when replacement fails");

                pool.setThreadFactory(originalFactory);
                assertTrue(pool.prestartCoreThread());
                assertEquals(42, queued.get(5, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void submissionDoesNotShrinkCoreBeforeNewlyStartedWorkersEnterRun() throws Exception {
        final CountDownLatch allowStart = new CountDownLatch(1);
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(8)) {
            try {
                pool.setCorePoolSize(2);
                // Bypass AsyncPool's wrapper so liveWorkers stays 0 while getPoolSize() reaches 2,
                // modeling newly started workers that have not yet entered run().
                pool.setThreadFactory(worker -> Thread.ofPlatform().daemon().unstarted(() -> {
                    try {
                        allowStart.await();
                    } catch (final InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    worker.run();
                }));
                assertEquals(2, pool.prestartAllCoreThreads());
                assertEquals(2, pool.getPoolSize());

                final Future<Integer> result = pool.submit(() -> 42);
                assertEquals(2, pool.getCorePoolSize());

                allowStart.countDown();
                assertEquals(42, result.get(5, TimeUnit.SECONDS));
            } finally {
                allowStart.countDown();
                pool.shutdownNow();
            }
        }
    }

    @Test
    void concurrentSubmittersCanUseEveryWorkerAndEveryQueueSlot() throws Exception {
        final int workers = 8;
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch running = new CountDownLatch(workers);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger completed = new AtomicInteger();
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(workers);
             ExecutorService submitters = Executors.newVirtualThreadPerTaskExecutor()) {
            pool.setCorePoolSize(workers); // A concurrent burst after all workers have expired.
            final List<Future<?>> submissions = new ArrayList<>();
            try {
                for (int i = 0; i < workers; i++) {
                    submissions.add(submitters.submit(() -> {
                        start.await();
                        return pool.submit(() -> {
                            running.countDown();
                            release.await();
                            return null;
                        });
                    }));
                }
                start.countDown();
                for (final Future<?> submission : submissions) {
                    submission.get(5, TimeUnit.SECONDS);
                }
                assertTrue(running.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < 1024; i++) {
                    pool.execute(completed::incrementAndGet);
                }
                assertThrows(RejectedExecutionException.class, () -> pool.execute(completed::incrementAndGet));
                assertEquals(0, completed.get());
                pool.shutdown();
                assertThrows(RejectedExecutionException.class, () -> pool.execute(completed::incrementAndGet));
            } finally {
                start.countDown();
                release.countDown();
            }
        }
        assertEquals(1024, completed.get());
    }

    @Test
    void asyncExecutorBoundsPendingWorkAndIsolatesWorkersFromTheSubmittingRequest() throws Exception {
        // Exercise a private pool with one blocked worker so the shared executor remains available
        // to other tests and the queue cannot drain before the rejection assertion.
        final ThreadPoolExecutor pool = AbstractCache.createAsyncPool(1);
        final AsyncExecutor executor = new AsyncExecutor(pool);

        final InheritableThreadLocal<String> request = new InheritableThreadLocal<>();
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger writes = new AtomicInteger();
        try {
            request.set("first request");
            final ContinuableFuture<String> first = executor.execute(() -> {
                release.await();
                return request.get();
            });
            final int capacity = pool.getQueue().remainingCapacity();
            assertEquals(1024, capacity);
            for (int i = 0; i < capacity; i++) {
                executor.execute(() -> writes.incrementAndGet());
            }
            assertThrows(RejectedExecutionException.class, () -> executor.execute(() -> writes.incrementAndGet()));
            // A continuation is another submission. Rejecting it must leave the accepted task intact.
            assertThrows(RejectedExecutionException.class, () -> first.thenRunAsync(() -> writes.incrementAndGet()));
            assertEquals(0, writes.get());
            release.countDown();
            assertNull(first.get(5, TimeUnit.SECONDS));
            pool.shutdown();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
            assertEquals(capacity, writes.get());
        } finally {
            request.remove();
            release.countDown();
            pool.shutdownNow();
        }
    }

    // Shutdown hook registration

    @Test
    void shutdownHookRejectsInvalidArgumentsAtRegistration() {
        final ExecutorService executor = mock(ExecutorService.class);
        assertThrows(IllegalArgumentException.class, () -> AbstractCache.registerShutdownHook(null, "hook"));
        assertThrows(IllegalArgumentException.class, () -> AbstractCache.registerShutdownHook(executor, null));
        assertThrows(IllegalArgumentException.class, () -> AbstractCache.registerShutdownHook(executor, "  "));
        Mockito.verifyNoInteractions(executor);
    }

    @Test
    void executorShutdownHookRestoresAnInterruptedWait() throws Exception {
        final Runtime runtime = mock(Runtime.class);
        final ExecutorService executor = mock(ExecutorService.class);
        when(executor.awaitTermination(120, TimeUnit.SECONDS)).thenThrow(new InterruptedException());
        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            AbstractCache.registerShutdownHook(executor, "test-shutdown");
        }

        final ArgumentCaptor<Thread> hook = ArgumentCaptor.forClass(Thread.class);
        Mockito.verify(runtime).addShutdownHook(hook.capture());
        try {
            // Run on this thread so the restored status is directly observable.
            hook.getValue().run();
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        Mockito.verify(executor).shutdown();
    }

    // Synchronized properties and conditional updates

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
            assertFalse(properties.replace("missing", "wrong", "value"));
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

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void conditionalPropertyUpdatesCompareOutsideTheLockAndRecheckBeforeCommitting(final boolean remove) throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            final Object monitor = propertyMonitor(properties);
            final AtomicInteger comparisons = new AtomicInteger();
            class Value {
                @Override
                public boolean equals(final Object obj) {
                    // Comparing two property bags could otherwise acquire their monitors in opposite orders.
                    assertFalse(Thread.holdsLock(monitor));
                    if (comparisons.getAndIncrement() == 0) {
                        // Model another writer replacing the value while the comparison is in progress.
                        properties.put("key", "newer");
                    }
                    return obj instanceof Value;
                }

                @Override
                public int hashCode() {
                    return 1;
                }
            }

            properties.put("key", new Value());
            assertFalse(remove ? properties.remove("key", new Value()) : properties.replace("key", new Value(), "replacement"));
            assertEquals("newer", properties.get("key"));

            properties.put("key", new Value());
            assertTrue(remove ? properties.remove("key", new Value()) : properties.replace("key", new Value(), "replacement"));
            assertEquals(remove ? null : "replacement", properties.get("key"));
            properties.clear();
            assertFalse(remove ? properties.remove("key", null) : properties.replace("key", null, "replacement"));
            properties.put("key", null);
            assertTrue(remove ? properties.remove("key", null) : properties.replace("key", null, "replacement"));
            assertEquals(!remove, properties.containsKey("key"));
        } finally {
            cache.close();
        }
    }

    @Test
    void conditionalPropertyUpdatesWithNullExpectedNeverInvokeStoredEquals() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            final Object hostile = new Object() {
                @Override
                public boolean equals(final Object obj) {
                    if (obj == null) {
                        throw new AssertionError("equals(null) must not be called when expected is null");
                    }
                    return this == obj;
                }
            };
            properties.put("k", hostile);
            assertFalse(properties.remove("k", null));
            assertFalse(properties.replace("k", null, "replacement"));
            assertSame(hostile, properties.get("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    void propertyForEachVisitsASnapshotOutsideThePropertyLock() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            final Object monitor = propertyMonitor(properties);
            properties.put("first", 1);
            properties.put(null, null);
            properties.put("last", 3);

            final List<String> visited = new ArrayList<>();
            properties.forEach((key, value) -> {
                // Copying properties to another cache can otherwise acquire two monitors in opposite orders.
                assertFalse(Thread.holdsLock(monitor));
                visited.add(key + "=" + value);
                if ("first".equals(key)) {
                    properties.remove(null);
                    properties.put("last", 4);
                    properties.put("extra", 5);
                }
            });

            assertEquals(List.of("first=1", "null=null", "last=3"), visited);
            assertEquals(Map.of("first", 1, "last", 4, "extra", 5), properties);
        } finally {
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
            final Queue<Thread> workers = new ConcurrentLinkedQueue<>();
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
                awaitCondition("competing computeIfAbsent calls to block",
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

    // Bulk updates and snapshots

    @Test
    void propertyMapDoesNotHoldItsMonitorWhileReadingAnExternalMap() throws Exception {
        final LocalCache<String, String> cache = newCache();
        final Properties<String, Object> properties = cache.getProperties();
        final Object monitor = propertyMonitor(properties);

        // A read-only view can wrap a map that has its own monitor. Check the lock order
        // directly so the regression cannot leave a pair of permanently blocked threads.
        final Map<String, Object> source = new HashMap<>() {
            @Override
            public int size() {
                assertFalse(Thread.holdsLock(monitor), "size() must run outside the destination lock");
                return super.size();
            }

            @Override
            public void forEach(final BiConsumer<? super String, ? super Object> action) {
                assertFalse(Thread.holdsLock(monitor), "source traversal must run outside the destination lock");
                super.forEach(action);
            }
        };
        try {
            source.put("region", "west");
            source.put(null, null);
            final Map<String, Object> view = Collections.unmodifiableMap(source);
            properties.putAll(view);
            assertTrue(properties.equals(view));
            assertEquals(view, properties);
        } finally {
            cache.close();
        }
    }

    @Test
    void propertyPutAllSkipsDestinationLockWhenExternalSourceEmptiesBeforeTraversal() throws Exception {
        final LocalCache<String, String> cache = newCache();
        final ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            properties.put("existing", "value");

            final Map<String, Object> emptiedDuringCopy = new HashMap<>() {
                @Override
                public int size() {
                    return 1;
                }

                @Override
                public void forEach(final BiConsumer<? super String, ? super Object> action) {
                    // Simulates a concurrent source map cleared between size() and forEach().
                }
            };

            synchronized (propertyMonitor(properties)) {
                pool.submit(() -> properties.putAll(emptiedDuringCopy)).get(5, TimeUnit.SECONDS);
            }
            assertEquals(Map.of("existing", "value"), properties);
        } finally {
            pool.shutdownNow();
            cache.close();
        }
    }

    @Test
    void emptyPropertiesEqualOtherEmptyMaps() {
        final LocalCache<String, String> first = newCache();
        final LocalCache<String, String> second = newCache();
        try {
            final Properties<String, Object> p1 = first.getProperties();
            final Properties<String, Object> p2 = second.getProperties();
            assertTrue(p1.equals(Map.of()));
            assertTrue(p1.equals(p2));
            assertFalse(p1.equals(Map.of("a", 1)));
        } finally {
            first.close();
            second.close();
        }
    }

    @Test
    void copyingImmutablePropertiesPreservesSourceOrderAndReplacesExistingValues() {
        final Properties<String, Object> target = new RecordingCache<>().getProperties();
        final Object retained = new Object();
        final Map<String, Object> source = Map.copyOf(Map.of("owner", "before", "value", retained, "size", 3));

        target.putAll(source);
        target.putAll(Map.of("owner", "after"));

        assertEquals(new ArrayList<>(source.keySet()), new ArrayList<>(target.keySet()));
        assertSame(retained, target.get("value"));
        assertEquals("after", target.get("owner"));
        assertEquals("before", source.get("owner"));
    }

    @Test
    void copyingPropertiesFromAnotherCachePreservesOrderNullsAndShallowValues() {
        final Properties<String, Object> source = new RecordingCache<>().getProperties();
        final Properties<String, Object> target = new RecordingCache<>().getProperties();
        final Object value = new Object();
        source.put(null, value);
        source.put("shared", null);
        source.put("extra", "new");
        target.put("shared", "old");
        target.put("onlyInTarget", 1);

        target.putAll(source);
        source.clear();

        assertEquals(Arrays.asList("shared", "onlyInTarget", null, "extra"), new ArrayList<>(target.keySet()));
        assertNull(target.get("shared"));
        assertSame(value, target.get(null));
        assertEquals(1, target.get("onlyInTarget"));
        assertEquals("new", target.get("extra"));
    }

    @Test
    void propertiesPutAllAndEqualsSynchronizePeersWithoutDeadlock() throws Exception {
        final LocalCache<String, String> cache1 = newCache();
        final LocalCache<String, String> cache2 = newCache();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final Properties<String, Object> p1 = cache1.getProperties();
            final Properties<String, Object> p2 = cache2.getProperties();

            assertThrows(NullPointerException.class, () -> p1.putAll(null));
            synchronized (propertyMonitor(p1)) {
                // Empty sources have nothing to commit under the destination monitor.
                pool.submit(() -> p1.putAll(p2)).get(5, TimeUnit.SECONDS);
                pool.submit(() -> p1.putAll(Map.of())).get(5, TimeUnit.SECONDS);
            }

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
            final Future<?> f1 = pool.submit(() -> {
                for (int i = 0; i < 500; i++) {
                    p1.put("k" + (i & 7), i);
                    p1.equals(p2);
                    p1.putAll(p2);
                }
            });
            final Future<?> f2 = pool.submit(() -> {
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
    void propertyValueCallbacksRunOutsideTheMapMonitor() throws Exception {
        final LocalCache<String, String> cache = newCache();
        final LocalCache<String, String> other = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            final Object monitor = propertyMonitor(properties);
            // A callback can acquire an application lock while its owner is reading this bag.
            // Check the lock order directly without leaving deadlocked threads on failure.
            final Object value = new Object() {
                @Override
                public String toString() {
                    assertFalse(Thread.holdsLock(monitor), "toString under property lock");
                    return "value";
                }

                @Override
                public int hashCode() {
                    assertFalse(Thread.holdsLock(monitor), "hashCode under property lock");
                    return 42;
                }

                @Override
                public boolean equals(final Object obj) {
                    assertFalse(Thread.holdsLock(monitor), "equals under property lock");
                    return this == obj;
                }
            };
            properties.put("p", value);
            other.setProperty("p", new Object());
            assertEquals("{p=value}", properties.toString());
            assertEquals("p".hashCode() ^ 42, properties.hashCode());
            assertFalse(properties.equals(other.getProperties()));
            assertTrue(properties.containsValue(value));
            properties.put("p", null);
            assertFalse(properties.containsValue(value));
            assertTrue(properties.containsValue(null));
            properties.clear();
            assertEquals("{}", properties.toString());
            assertEquals(0, properties.hashCode());
            assertEquals(Map.of(), properties);
        } finally {
            cache.close();
            other.close();
        }
    }

    @Test
    void propertyHashAndFormattingFollowMapContractWithNullsAndReplacements() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            final Map<String, Object> expected = new LinkedHashMap<>();
            expected.put("head", 8);
            expected.put(null, 17);
            expected.put("missing", null);
            expected.put("tail", "text");
            properties.putAll(expected);
            properties.put("head", -7);
            expected.put("head", -7);
            assertEquals(expected.hashCode(), properties.hashCode());
            assertEquals(expected.toString(), properties.toString());
            assertEquals(expected, properties);
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void propertiesToStringPreservesDirectSelfReference() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> properties = cache.getProperties();
            properties.put("self", properties);
            assertEquals("{self=(this Map)}", properties.toString());

            properties.clear();
            final Map<Object, Object> raw = (Map<Object, Object>) (Map<?, ?>) properties;
            raw.put(properties, "value");
            assertEquals("{(this Map)=value}", properties.toString());
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesToStringFormatsAnIndependentSnapshotWithoutBlockingWriters() throws Exception {
        final LocalCache<String, String> cache = newCache();
        final CountDownLatch formattingStarted = new CountDownLatch(1);
        final CountDownLatch finishFormatting = new CountDownLatch(1);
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
        final Thread writer = new Thread(() -> properties.put("third", "added"));

        try {
            reader.start();
            assertTrue(formattingStarted.await(5, TimeUnit.SECONDS));
            writer.start();
            writer.join(5000);
            assertFalse(writer.isAlive(), "formatting a user value must not block a writer");
            finishFormatting.countDown();
            reader.join(5000);

            assertFalse(reader.isAlive());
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

    // get and put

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

    // Asynchronous reads and writes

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
    void asyncGetOrNullReturnsNullForAMissingKey() throws Exception {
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
    void asyncPutStoresAValueWithExplicitExpiration() throws Exception {
        final LocalCache<String, String> cache = newCache();
        try {
            assertTrue(cache.asyncPut("k", "v", 5000, 5000).get());
            assertEquals("v", cache.getOrNull("k"));
        } finally {
            cache.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void cancellingAFutureCanLeaveAnAcceptedRemoteWriteInProgress() throws Exception {
        final DistributedCacheClient<String> client = mock(DistributedCacheClient.class);
        final Cache<String, String> cache = new DistributedCache<>(client);
        final CountDownLatch received = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch committed = new CountDownLatch(1);
        when(client.put("a2V5", "value", Cache.DEFAULT_LIVE_TIME)).thenAnswer(invocation -> {
            received.countDown();
            assertTrue(release.await(10, TimeUnit.SECONDS));
            committed.countDown();
            return true;
        });

        try {
            final ContinuableFuture<Boolean> write = cache.asyncPut("key", "value");
            assertTrue(received.await(5, TimeUnit.SECONDS));
            assertTrue(write.cancel(false));
            release.countDown();
            assertTrue(committed.await(5, TimeUnit.SECONDS));
            assertTrue(write.isCancelled());
        } finally {
            release.countDown();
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

    // Property accessors and lifecycle

    @Test
    void getPropertiesReturnsMutableProperties() {
        final LocalCache<String, String> cache = newCache();
        try {
            final Properties<String, Object> props = cache.getProperties();
            assertNotNull(props);
            // Returns the same instance on subsequent calls.
            assertSame(props, cache.getProperties());
        } finally {
            cache.close();
        }
    }

    @Test
    void propertiesDoNotAffectCacheEntries() {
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
    void setPropertyReturnsNullForANewNameAndStoresTheValue() {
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

    @Test
    void removePropertyReturnsTheOldValueAndClearsTheMapping() {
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
    void removePropertyReturnsNullForAMissingName() {
        final LocalCache<String, String> cache = newCache();
        try {
            assertNull(cache.removeProperty("never-set"));
        } finally {
            cache.close();
        }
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

    // Bulk argument validation

    @Test
    void bulkKeyValidationAcceptsNullForbiddingSetsAndChecksOtherViews() {
        final Set<String> concurrent = ConcurrentHashMap.newKeySet();
        concurrent.add("a");
        for (final Set<String> keys : List.of(Set.of("a"), Set.of("a", "b", "c"), concurrent)) {
            assertDoesNotThrow(() -> AbstractCache.validateKeys(keys));
        }
        final Set<String> invalid = new LinkedHashSet<>();
        invalid.add("a");
        invalid.add(null);
        assertThrows(IllegalArgumentException.class, () -> AbstractCache.validateKeys(Collections.unmodifiableSet(invalid)));
    }

    @Test
    void bulkValidationAcceptsMapsThatForbidNullKeysAndValues() {
        final Map<String, String> entries = Map.of("key", "value");
        assertDoesNotThrow(() -> AbstractCache.validateNonNullEntries(new ConcurrentSkipListMap<>(entries)));
        assertDoesNotThrow(() -> AbstractCache.validateNonNullEntries(new Hashtable<>(entries)));
    }

    // Fixtures

    private static void assertSerialWorkerReuse(final ThreadPoolExecutor pool) throws Exception {
        final Thread first = pool.submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
        for (int i = 1; i < 8; i++) {
            // Future.get can wake the caller before the executor finishes retiring the task.
            awaitCondition("worker to become idle", () -> pool.getActiveCount() == 0);
            assertSame(first, pool.submit(Thread::currentThread).get(5, TimeUnit.SECONDS));
        }
    }

    /**
     * Expires the idle worker's keep-alive while it waits for the queue lock, with a submitter behind it
     * in line for the same lock. The worker sees an empty queue and commits to retiring, and only then
     * does the submitter add its task.
     */
    private static boolean submitWhileTheIdleWorkerRetires() throws Exception {
        final long keepAliveMillis = 200;
        final CountDownLatch running = new CountDownLatch(2);
        final CountDownLatch releaseBusy = new CountDownLatch(1);
        final CountDownLatch releaseIdle = new CountDownLatch(1);
        try (ThreadPoolExecutor pool = AbstractCache.createAsyncPool(2)) {
            try {
                for (final CountDownLatch gate : List.of(releaseBusy, releaseIdle)) {
                    pool.submit(() -> {
                        running.countDown();
                        gate.await();
                        return null;
                    });
                }
                assertTrue(running.await(5, TimeUnit.SECONDS));
                pool.setKeepAliveTime(keepAliveMillis, TimeUnit.MILLISECONDS);
                releaseIdle.countDown();
                awaitCondition("the second worker to be idle", () -> pool.getActiveCount() == 1);

                final FutureTask<Integer> task = new FutureTask<>(() -> 42);
                final Thread submitter = Thread.ofPlatform().daemon().unstarted(() -> pool.execute(task));
                final Runnable marker = () -> {
                };
                // Adding the marker wakes the idle worker. removeIf holds the queue lock during its callback.
                pool.getQueue().add(marker);
                final boolean markerRemoved = pool.getQueue().removeIf(queued -> {
                    final long expired = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(keepAliveMillis);
                    submitter.start();
                    awaitCondition("the submitter to wait for the queue and the keep-alive to expire",
                            () -> submitter.getState() == Thread.State.WAITING && System.nanoTime() - expired > 0);
                    return queued == marker;
                });
                if (!markerRemoved) {
                    return false;
                }

                assertEquals(42, task.get(5, TimeUnit.SECONDS));
                return true;
            } finally {
                releaseBusy.countDown();
                releaseIdle.countDown();
            }
        }
    }

    @Test
    void cacheCleanupCollectPreservesPrimaryWhenSuppressedAllocationThrowsOutOfMemoryError() {
        final RuntimeException primary = Mockito.spy(new RuntimeException("primary failure"));
        final IllegalStateException secondary = new IllegalStateException("cleanup failure");
        Mockito.doThrow(new OutOfMemoryError("cannot allocate suppressed array")).when(primary).getSuppressed();

        final Throwable result = CacheCleanup.collect(primary, () -> {
            throw secondary;
        });

        assertSame(primary, result, "CacheCleanup.collect must preserve primary when suppressing throws OutOfMemoryError");
    }

    private static Object propertyMonitor(final Properties<String, Object> properties) throws ReflectiveOperationException {
        final var values = Properties.class.getDeclaredField("values");
        values.setAccessible(true);
        return values.get(properties);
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
