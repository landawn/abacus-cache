/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

class CacheWorkerPoolContractTest {

    @ParameterizedTest(name = "maintenance = {0}")
    @ValueSource(booleans = { false, true })
    void aFailedCallbackCannotLeaveItsClassLoaderOrPriorityOnASharedWorker(final boolean maintenance) throws Exception {
        try (ThreadPoolExecutor pool = maintenance ? AbstractOffHeapCache.createMaintenancePool(1) : AbstractCache.createAsyncPool(1)) {
            final AtomicReference<Thread> worker = new AtomicReference<>();
            final Future<?> failed = pool.submit(() -> {
                final Thread thread = Thread.currentThread();
                worker.set(thread);
                thread.setContextClassLoader(new ClassLoader(null) {
                });
                thread.setPriority(Thread.MIN_PRIORITY);
                throw new IllegalStateException("callback failed");
            });
            assertThrows(ExecutionException.class, () -> failed.get(5, TimeUnit.SECONDS));

            // Observe the next task from inside the worker, before that task's own cleanup runs.
            pool.submit(() -> {
                final Thread thread = Thread.currentThread();
                assertSame(worker.get(), thread);
                assertSame(ClassLoader.getSystemClassLoader(), thread.getContextClassLoader());
                assertEquals(Thread.NORM_PRIORITY, thread.getPriority());
            }).get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest(name = "maintenance = {0}")
    @ValueSource(booleans = { false, true })
    void reusedWorkersAreIndependentOfTheirFirstSubmittersGroupAndPriority(final boolean maintenance) throws Exception {
        final ThreadGroup temporary = new ThreadGroup("temporary-submitter");
        final AtomicReference<Future<Thread>> first = new AtomicReference<>();
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        try (ThreadPoolExecutor pool = maintenance ? AbstractOffHeapCache.createMaintenancePool(1) : AbstractCache.createAsyncPool(1)) {
            final Thread submitter = Thread.ofPlatform()
                    .group(temporary)
                    .priority(Thread.MIN_PRIORITY)
                    .start(() -> first.set(pool.submit(Thread::currentThread)));
            submitter.join(5_000L);
            assertFalse(submitter.isAlive());
            final Thread original = first.get().get(5, TimeUnit.SECONDS);
            final Future<Thread> second = pool.submit(() -> {
                started.countDown();
                release.await();
                return Thread.currentThread();
            });
            try {
                assertTrue(started.await(5, TimeUnit.SECONDS));
                temporary.interrupt();
            } finally {
                release.countDown();
            }
            assertSame(original, second.get(5, TimeUnit.SECONDS));
            assertFalse(temporary.parentOf(original.getThreadGroup()));
            assertEquals(Thread.NORM_PRIORITY, original.getPriority());
            assertTrue(original.isDaemon());
        }
    }

    @Test
    void executorShutdownHooksDoNotCaptureTheInitializingRequest() throws Exception {
        // Initialize unrelated libraries before observing which context the two hooks inherit.
        Class.forName(AbstractOffHeapCache.class.getName());
        final Runtime runtime = mock(Runtime.class);
        final AtomicInteger copies = new AtomicInteger();
        final InheritableThreadLocal<Object> request = new InheritableThreadLocal<>() {
            @Override
            protected Object childValue(final Object value) {
                copies.incrementAndGet();
                return value;
            }
        };

        final ExecutorService async;
        final ExecutorService maintenance;
        try (MockedStatic<Runtime> runtimes = Mockito.mockStatic(Runtime.class)) {
            runtimes.when(Runtime::getRuntime).thenReturn(runtime);
            request.set(new Object());
            try {
                async = (ExecutorService) AbstractCache.createAsyncExecutor().getExecutor();
                maintenance = AbstractOffHeapCache.createMaintenanceExecutor();
            } finally {
                request.remove();
            }
        }

        try (async;
             maintenance) {
            final ArgumentCaptor<Thread> hooks = ArgumentCaptor.forClass(Thread.class);
            Mockito.verify(runtime, Mockito.times(2)).addShutdownHook(hooks.capture());
            assertEquals(0, copies.get(), "shutdown hooks can retain request data for the lifetime of the JVM");
            for (final Thread hook : hooks.getAllValues()) {
                hook.run();
            }
            assertTrue(async.isShutdown());
            assertTrue(maintenance.isShutdown());
        }
    }
}
