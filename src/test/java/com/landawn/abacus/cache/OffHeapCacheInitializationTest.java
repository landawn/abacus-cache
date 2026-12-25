/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static com.landawn.abacus.TestSupport.awaitCondition;
import static com.landawn.abacus.cache.IsolatedOffHeapClasses.assertRawValuesRoundTrip;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.LogCapture;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Throwables;

/** Fresh class loaders isolate codec initialization, assertion settings and scheduler failures. */
class OffHeapCacheInitializationTest {

    // Codec initialization and fallback warnings

    @Test
    void defaultKryoInitializationIsLazyAndRetryableAfterRegistrationFailure() throws Exception {
        assertTrue(ParserFactory.isKryoParserAvailable());
        final IllegalArgumentException invalid = new IllegalArgumentException("conflicting registration");
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::createKryoParser).thenThrow(invalid).thenCallRealMethod();
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertRawValuesRoundTrip(cache);
                parsers.verify(ParserFactory::createKryoParser, Mockito.never());
                assertSame(invalid, assertThrows(IllegalArgumentException.class, () -> cache.put("time", new Timestamp(0))));
                assertFalse(cache.containsKey("time"));
                final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-1, 1));
                assertTrue(cache.put("time", precise));
                assertEquals(precise, cache.getOrNull("time"));
                parsers.verify(ParserFactory::createKryoParser, Mockito.times(2));
            } finally {
                cache.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void singleCustomKryoCallbackUsesTheOriginalParserLazily(final boolean customWriter) throws Exception {
        final var plain = ParserFactory.createKryoParser();
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            classes.base(); // Finish optional dependency detection before counting parser creation.
            parsers.clearInvocations();
            final AtomicInteger calls = new AtomicInteger();
            final Cache<String, Object> cache = classes.newCacheWithSingleCallback(customWriter, plain, calls);
            try {
                assertRawValuesRoundTrip(cache);
                assertEquals(0, calls.get());
                parsers.verify(ParserFactory::createKryoParser, Mockito.never());

                // The ordinary parser stores milliseconds. A precise marker from the default cache
                // writer previously decoded as zero and also misaligned the next array element.
                final Timestamp precise = Timestamp.from(Instant.ofEpochSecond(-12, 345_678_901));
                final Timestamp millis = new Timestamp(precise.getTime());
                assertTrue(cache.put("time", precise));
                assertEquals(millis, cache.getOrNull("time"));
                assertTrue(cache.put("times", new Timestamp[] { precise, null, precise }));
                assertArrayEquals(new Timestamp[] { millis, null, millis }, (Timestamp[]) cache.getOrNull("times"));
                assertEquals(2, calls.get());
                parsers.verify(ParserFactory::createKryoParser, Mockito.times(1));
            } finally {
                cache.close();
            }
        }
    }

    @Test
    void plainCodecConcurrentInitializationCreatesOneParser() throws Exception {
        final var plain = ParserFactory.createKryoParser();
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            classes.base(); // Finish optional dependency detection before stubbing createKryoParser().
            final Cache<String, Object> cache = classes.newCacheWithSingleCallback(false, plain, new AtomicInteger());
            final AtomicReference<FutureTask<Boolean>> contenderTask = new AtomicReference<>();
            final AtomicReference<Thread> contenderThread = new AtomicReference<>();
            try {
                parsers.when(ParserFactory::createKryoParser).thenAnswer(invocation -> {
                    final FutureTask<Boolean> secondPut = new FutureTask<>(() -> cache.put("second", "v2"));
                    contenderTask.set(secondPut);
                    final Thread thread = new Thread(secondPut, "plain-codec-contender");
                    contenderThread.set(thread);
                    thread.start();
                    awaitCondition("contender blocked on PlainCodec monitor", () -> thread.getState() == Thread.State.BLOCKED);
                    return invocation.callRealMethod();
                });

                assertTrue(cache.put("first", "v1"));
                assertTrue(contenderTask.get().get(5, TimeUnit.SECONDS));
                assertEquals("v1", cache.getOrNull("first"));
                assertEquals("v2", cache.getOrNull("second"));
                parsers.verify(ParserFactory::createKryoParser, Mockito.times(1));
            } finally {
                if (contenderThread.get() != null) {
                    contenderThread.get().join(5_000L);
                }
                cache.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "defaults", "customReader", "customWriter" })
    @ResourceLock(LogCapture.RESOURCE)
    void jsonFallbackWarnsOnceAfterUnlockingAndOnlyWhenUsed(final String callbacks) throws Exception {
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             LogCapture log = new LogCapture(KryoFallback.class, Level.WARN);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final boolean customWriter = "customWriter".equals(callbacks);
            final Cache<String, Object> cache = "defaults".equals(callbacks) ? classes.newCache()
                    : classes.newCacheWithSingleCallback(customWriter, ParserFactory.createJsonParser(), new AtomicInteger());
            try {
                final ReentrantReadWriteLock lock = (ReentrantReadWriteLock) classes.field("lifecycleLock").get(cache);
                final AtomicBoolean unlocked = new AtomicBoolean();
                log.addFilter(new AbstractFilter() {
                    @Override
                    public Result filter(final LogEvent event) {
                        // An appender can wait for a concurrent close, which needs the write lock.
                        unlocked.set(lock.getReadHoldCount() == 0 && !lock.isWriteLockedByCurrentThread());
                        return Result.NEUTRAL;
                    }
                });
                assertRawValuesRoundTrip(cache);
                assertTrue(log.messages().isEmpty());
                assertTrue(cache.put("typed", "a"));
                assertEquals(customWriter ? 0 : 1, log.messages().size());
                assertEquals("a", cache.getOrNull("typed"));
                assertTrue(cache.put("typed", "b"));
                assertEquals(1, log.messages().size());
                assertTrue(unlocked.get(), "the first fallback diagnostic must run outside the cache lifecycle lock");
            } finally {
                cache.close();
            }
        }
    }

    // Native memory and assertion settings

    @Test
    void unavailableUnsafeReportsTheInitializationCause() throws Exception {
        try (IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            classes.base(); // Finish parser/executor initialization before denying Unsafe access.
            final SecurityException denied = new SecurityException("Unsafe access denied");
            try (MockedStatic<ClassUtil> access = mockStatic(ClassUtil.class, Mockito.CALLS_REAL_METHODS)) {
                access.when(() -> ClassUtil.setAccessible(any(Field.class), eq(true))).thenThrow(denied);
                final ExceptionInInitializerError failure = assertThrows(ExceptionInInitializerError.class, () -> classes.type("OffHeapCache"));

                assertTrue(failure.getCause().getMessage().contains("Failed to initialize sun.misc.Unsafe"));
                assertSame(denied, failure.getCause().getCause());
            }
        }
    }

    @Test
    void productionModeIgnoresADuplicateSlotReleaseWithoutLosingALiveNeighbor() throws Exception {
        try (IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            classes.disableAssertions();
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertTrue(cache.put("removed", new byte[] { 1 }));
                assertTrue(cache.put("live", new byte[] { 2 }));
                final Object entry = ((Map<?, ?>) classes.field("entries").get(cache)).get("removed");
                final Field firstSlot = entry.getClass().getDeclaredField("firstSlot");
                firstSlot.setAccessible(true);
                final long handle = firstSlot.getLong(entry);
                cache.remove("removed");

                final Method release = classes.base().getDeclaredMethod("releaseSlots", long[].class);
                release.setAccessible(true);
                release.invoke(cache, new long[] { handle });
                assertTrue(cache.put("next", new byte[] { 3 }));
                assertArrayEquals(new byte[] { 2 }, (byte[]) cache.getOrNull("live"));
                assertArrayEquals(new byte[] { 3 }, (byte[]) cache.getOrNull("next"));
                assertEquals(2, cache.size());
            } finally {
                cache.close();
            }
        }
    }

    // Scheduling and lifecycle

    /** A store that shares the rejecting executor can throw the very exception that scheduling then throws. */
    @Test
    @SuppressWarnings("unchecked")
    void sharedStoreAndSchedulingFailureIsNotSuppressedOnItself() throws Exception {
        final RejectedExecutionException rejected = new RejectedExecutionException("shared executor is full");
        final OffHeapStore<String> store = Mockito.mock();
        Mockito.when(store.put(any(), any())).thenThrow(rejected);
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            final Cache<String, Object> cache = classes.newCacheWithStore(store);
            try {
                final AsyncExecutor executor = executors.constructed().getFirst();
                Mockito.doThrow(rejected).when(executor).execute(any(Throwables.Runnable.class));
                assertTrue(cache.put("occupant", new byte[1024 * 1024]));
                assertSame(rejected, assertThrows(RejectedExecutionException.class, () -> cache.put("spill", new byte[1])));
                Mockito.verify(executor).execute(any(Throwables.Runnable.class));
                assertEquals(0, rejected.getSuppressed().length);
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void repeatedStoreAndSchedulingFailuresRetainOneRejectionAndAllowRetry() throws Exception {
        final IllegalStateException unavailable = new IllegalStateException("store unavailable");
        final OffHeapStore<String> store = Mockito.mock();
        Mockito.when(store.put(any(), any())).thenThrow(unavailable);
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            final Cache<String, Object> cache = classes.newCacheWithStore(store);
            try {
                final AsyncExecutor executor = executors.constructed().getFirst();
                final AtomicInteger attempts = new AtomicInteger();
                doAnswer(call -> {
                    throw new RejectedExecutionException("rejected attempt " + attempts.incrementAndGet());
                }).when(executor).execute(any(Throwables.Runnable.class));
                assertTrue(cache.put("occupant", new byte[1024 * 1024]));
                for (int i = 0; i < 10; i++) {
                    assertSame(unavailable, assertThrows(IllegalStateException.class, () -> cache.put("spill", new byte[1])));
                    assertFalse(classes.vacating(cache).get());
                }
                assertEquals(10, attempts.get());
                assertEquals(1, unavailable.getSuppressed().length);
                assertEquals("rejected attempt 1", unavailable.getSuppressed()[0].getMessage());
                doAnswer(call -> {
                    call.<Throwables.Runnable<?>> getArgument(0).run();
                    return null;
                }).when(executor).execute(any(Throwables.Runnable.class));
                assertSame(unavailable, assertThrows(IllegalStateException.class, () -> cache.put("spill", new byte[1])));
                assertTrue(cache.put("spill", new byte[1]));
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void distinctSchedulingFailureTypesAreEachSuppressedOnceOnSharedStoreFailure() throws Exception {
        final IllegalStateException unavailable = new IllegalStateException("store unavailable");
        final OffHeapStore<String> store = Mockito.mock();
        Mockito.when(store.put(any(), any())).thenThrow(unavailable);
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            final Cache<String, Object> cache = classes.newCacheWithStore(store);
            try {
                final AsyncExecutor executor = executors.constructed().getFirst();
                final AtomicInteger attempts = new AtomicInteger();
                doAnswer(_ -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw new RejectedExecutionException("queue full");
                    }
                    throw new IllegalStateException("executor shut down");
                }).when(executor).execute(any(Throwables.Runnable.class));

                assertTrue(cache.put("occupant", new byte[1024 * 1024]));
                for (int i = 0; i < 3; i++) {
                    assertSame(unavailable, assertThrows(IllegalStateException.class, () -> cache.put("spill", new byte[1])));
                }
                assertEquals(3, attempts.get());
                assertEquals(2, unavailable.getSuppressed().length);
                assertEquals(RejectedExecutionException.class, unavailable.getSuppressed()[0].getClass());
                assertEquals(IllegalStateException.class, unavailable.getSuppressed()[1].getClass());
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void pendingVacationIsSingleFlightAndSafeAfterClose() throws Exception {
        final List<Throwables.Runnable<? extends Exception>> tasks = new ArrayList<>();
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class, (executor, context) -> doAnswer(invocation -> {
            tasks.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any(Throwables.Runnable.class)));
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertTrue(cache.put("occupant", new byte[1024 * 1024]));
                assertFalse(cache.put("first", new byte[8192]));
                assertFalse(cache.put("second", new byte[8192]));
                assertEquals(1, tasks.size(), "a pending pass suppresses additional submissions");
                assertTrue(classes.vacating(cache).get());

                cache.close();
                tasks.get(0).run();
                assertTrue(cache.isClosed());
                assertFalse(classes.vacating(cache).get());
                assertThrows(IllegalStateException.class, () -> cache.put("after-close", new byte[1]));
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void recentlyFinishedVacationDebouncesFurtherPressure() throws Exception {
        final List<Throwables.Runnable<? extends Exception>> tasks = new ArrayList<>();
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class, (executor, context) -> doAnswer(invocation -> {
            tasks.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any(Throwables.Runnable.class)));
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertTrue(cache.put("occupant", new byte[1024 * 1024]));
                classes.field("lastVacateFinishedNanos").setLong(cache, System.nanoTime());
                assertFalse(cache.put("crowded-out", new byte[8192]));
                assertTrue(tasks.isEmpty());
                assertFalse(classes.vacating(cache).get());
                assertEquals(1, cache.size());
            } finally {
                cache.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void rejectedVacationCanBeRetriedAfterTheExecutorRecovers() throws Exception {
        final List<Throwables.Runnable<? extends Exception>> tasks = new ArrayList<>();
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses()) {
            final Cache<String, Object> cache = classes.newCache();
            try {
                final AsyncExecutor executor = executors.constructed().get(0);
                final RejectedExecutionException rejected = new RejectedExecutionException("executor overloaded");
                doThrow(rejected).when(executor).execute(any(Throwables.Runnable.class));
                assertTrue(cache.put("occupant", new byte[1024 * 1024]));

                assertSame(rejected, assertThrows(RejectedExecutionException.class, () -> cache.put("crowded-out", new byte[8192])));
                assertFalse(classes.vacating(cache).get());
                assertEquals(1, cache.size());

                doAnswer(invocation -> {
                    tasks.add(invocation.getArgument(0));
                    return null;
                }).when(executor).execute(any(Throwables.Runnable.class));
                assertFalse(cache.put("retry", new byte[8192]));
                assertEquals(1, tasks.size());
                tasks.get(0).run();
                assertFalse(classes.vacating(cache).get());
                assertEquals(0, cache.size());
                assertTrue(cache.put("after-recovery", new byte[] { 1 }));
                assertArrayEquals(new byte[] { 1 }, (byte[]) cache.getOrNull("after-recovery"));
            } finally {
                cache.close();
            }
        }
    }
}
