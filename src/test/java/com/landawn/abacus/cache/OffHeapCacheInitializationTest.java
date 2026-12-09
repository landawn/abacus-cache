/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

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

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Throwables;

/** Startup and scheduler failures require fresh static state, isolated from the rest of the suite. */
class OffHeapCacheInitializationTest {

    // Optional dependencies

    @ParameterizedTest
    @ValueSource(strings = { "", "\"SECONDS\", \"MINUTES\"" })
    void jsonEnumFallbackRejectsAnythingOtherThanOneToken(final String json) {
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> AbstractOffHeapCache
                .deserializeJsonFallback(ParserFactory.createJsonParser(), json.getBytes(StandardCharsets.UTF_8), N.typeOf(TimeUnit.class)));
        assertTrue(failure.getMessage().contains("Expected a single JSON enum token"));
    }

    @Test
    void jsonFallbackPreservesPublicCollectionTypesAndClassicInterfaceArrays() {
        final var parser = ParserFactory.createJsonParser();
        final ArrayList<String> list = new ArrayList<>(List.of("b", "a"));
        final Object restoredList = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(list).getBytes(StandardCharsets.UTF_8),
                N.typeOf(ArrayList.class));
        assertEquals(ArrayList.class, restoredList.getClass());
        assertEquals(list, restoredList);

        final List<?>[] lists = { List.of("second"), List.of("first") };
        final Object restoredArray = AbstractOffHeapCache.deserializeJsonFallback(parser, parser.serialize(lists).getBytes(StandardCharsets.UTF_8),
                N.typeOf(List[].class));
        assertEquals(List[].class, restoredArray.getClass());
        assertArrayEquals(lists, (List<?>[]) restoredArray);
    }

    @Test
    void missingKryoFallsBackToJsonForObjectRoundTrips() throws Exception {
        final Object jsonParser = ParserFactory.createJsonParser();
        try (MockedStatic<ParserFactory> parsers = mockStatic(ParserFactory.class, Mockito.CALLS_REAL_METHODS);
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses(false)) {
            parsers.when(ParserFactory::isKryoParserAvailable).thenReturn(false);
            final Cache<String, Object> cache = classes.newCache();
            try {
                assertSame(jsonParser.getClass(), classes.field("PARSER").get(null).getClass());
                assertTrue(cache.put("key", "a value with \"quotes\""));
                assertEquals("a value with \"quotes\"", cache.getOrNull("key"));

                assertTrue(cache.put("enum", java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(java.util.concurrent.TimeUnit.SECONDS, cache.getOrNull("enum"));

                assertTrue(cache.put("bodyEnum", ConstantBodyEnum.ALPHA));
                assertEquals(ConstantBodyEnum.ALPHA, cache.getOrNull("bodyEnum"));

                assertTrue(cache.put("list", List.of("a", "b")));
                assertEquals(List.of("a", "b"), cache.getOrNull("list"));

                assertTrue(cache.put("set", java.util.Set.of("x", "y")));
                assertEquals(java.util.Set.of("x", "y"), cache.getOrNull("set"));

                assertTrue(cache.put("map", java.util.Map.of("k1", "v1")));
                assertEquals(java.util.Map.of("k1", "v1"), cache.getOrNull("map"));

                // Regression: the JSON writer emits an enum constant's JSON name, which Enum.valueOf
                // (constant names only) rejected on read after a successful put.
                assertTrue(cache.put("aliasedEnum", AliasedEnum.ORIGINAL));
                assertEquals(AliasedEnum.ORIGINAL, cache.getOrNull("aliasedEnum"));
                assertTrue(cache.put("unaliasedEnum", AliasedEnum.PLAIN));
                assertEquals(AliasedEnum.PLAIN, cache.getOrNull("unaliasedEnum"));

                // Regression: plain Collection wrappers were not mapped to an instantiable type, so
                // the read failed with "no default constructor" after a successful put.
                assertTrue(cache.put("unmodifiableCollection", java.util.Collections.unmodifiableCollection(new ArrayList<>(List.of("a", "b")))));
                assertEquals(List.of("a", "b"), new ArrayList<>((java.util.Collection<?>) cache.getOrNull("unmodifiableCollection")));
                assertTrue(cache.put("synchronizedCollection", java.util.Collections.synchronizedCollection(new ArrayList<>(List.of("c")))));
                assertEquals(List.of("c"), new ArrayList<>((java.util.Collection<?>) cache.getOrNull("synchronizedCollection")));

                // Documented limitation: only the top-level type is restored, so elements come back
                // in their JSON-native form.
                assertTrue(cache.put("enumSet", java.util.EnumSet.of(java.util.concurrent.TimeUnit.SECONDS)));
                assertEquals(java.util.Set.of("SECONDS"), cache.getOrNull("enumSet"));
                // Regression: classes the parser cannot instantiate were written fine but failed to read
                // back, top-level (EnumMap: no enum key type) or as an array's component type (abstract
                // EnumSet). They come back as their standard interface types.
                final java.util.EnumMap<java.util.concurrent.TimeUnit, String> enumMap = new java.util.EnumMap<>(java.util.concurrent.TimeUnit.class);
                enumMap.put(java.util.concurrent.TimeUnit.SECONDS, "s");
                assertTrue(cache.put("enumMap", enumMap));
                assertEquals(java.util.Map.of("SECONDS", "s"), cache.getOrNull("enumMap"));
                assertTrue(cache.put("enumSetArray", new java.util.EnumSet<?>[] { java.util.EnumSet.of(java.util.concurrent.TimeUnit.SECONDS) }));
                final Object enumSets = cache.getOrNull("enumSetArray");
                assertEquals(java.util.LinkedHashSet[].class, enumSets.getClass(), "a LinkedHashSet does not fit EnumSet[], so the array is read as is");
                assertEquals(java.util.List.of(java.util.Set.of("SECONDS")), java.util.Arrays.asList((java.util.Set<?>[]) enumSets));

                // Regression: an array declared with a collection or map interface newer than the classic
                // ones was written fine but failed to read back. It is now read through a class
                // implementing that interface (keeping insertion order) and copied back into an array of
                // the declared type: a narrower ArrayList[] rejected other implementations with
                // ArrayStoreException.
                assertTrue(cache.put("sequencedSets", new java.util.SequencedSet<?>[] { new java.util.LinkedHashSet<>(List.of("b", "a")) }));
                final Object sequencedSets = cache.getOrNull("sequencedSets");
                assertEquals(java.util.SequencedSet[].class, sequencedSets.getClass());
                assertEquals(List.of("b", "a"), new ArrayList<>(((java.util.SequencedSet<?>[]) sequencedSets)[0]));

                assertTrue(cache.put("sequencedCollections", new java.util.SequencedCollection<?>[] { new ArrayList<>(List.of("b", "a")) }));
                final Object sequencedCollections = cache.getOrNull("sequencedCollections");
                assertEquals(java.util.SequencedCollection[].class, sequencedCollections.getClass());
                assertEquals(List.of("b", "a"), new ArrayList<>(((java.util.SequencedCollection<?>[]) sequencedCollections)[0]));
                ((java.util.SequencedCollection<?>[]) sequencedCollections)[0] = new java.util.LinkedList<>(List.of("c")); // no ArrayStoreException

                assertTrue(cache.put("nestedSequencedSets", new java.util.SequencedSet<?>[][] { { new java.util.LinkedHashSet<>(List.of("x")) } }));
                final Object nestedSequencedSets = cache.getOrNull("nestedSequencedSets");
                assertEquals(java.util.SequencedSet[][].class, nestedSequencedSets.getClass());
                assertEquals(java.util.SequencedSet[].class, ((Object[]) nestedSequencedSets)[0].getClass());
                assertEquals(java.util.Set.of("x"), ((java.util.SequencedSet<?>[][]) nestedSequencedSets)[0][0]);

                final java.util.LinkedHashMap<String, String> ordered = new java.util.LinkedHashMap<>();
                ordered.put("b", "1");
                ordered.put("a", "2");
                assertTrue(cache.put("sequencedMaps", new java.util.SequencedMap<?, ?>[] { ordered }));
                final Object sequencedMaps = cache.getOrNull("sequencedMaps");
                assertEquals(java.util.SequencedMap[].class, sequencedMaps.getClass());
                assertEquals(ordered, ((java.util.SequencedMap<?, ?>[]) sequencedMaps)[0]);
                assertEquals(List.of("b", "a"), new ArrayList<>(((java.util.SequencedMap<?, ?>[]) sequencedMaps)[0].keySet()));

                assertTrue(cache.put("transferQueues",
                        new java.util.concurrent.TransferQueue<?>[] { new java.util.concurrent.LinkedTransferQueue<>(List.of("b", "a")) }));
                final Object transferQueues = cache.getOrNull("transferQueues");
                assertEquals(java.util.concurrent.TransferQueue[].class, transferQueues.getClass());
                assertEquals(List.of("b", "a"), new ArrayList<>(((java.util.concurrent.TransferQueue<?>[]) transferQueues)[0]));

                // Regression: JDK classes the parser cannot instantiate were read as their bare interface,
                // which the parser builds as a HashMap/HashSet/LinkedList: iteration order was lost, and
                // a value declared as a SequencedMap, SequencedSet or BlockingQueue failed with
                // ClassCastException. They now read as a class implementing all of their interfaces.
                final java.util.LinkedHashMap<String, String> insertionOrdered = new java.util.LinkedHashMap<>();
                insertionOrdered.put("b", "1");
                insertionOrdered.put("a", "2");
                assertTrue(cache.put("unmodifiableMap", java.util.Collections.unmodifiableMap(insertionOrdered)));
                final Object unmodifiableMap = cache.getOrNull("unmodifiableMap");
                assertTrue(unmodifiableMap instanceof java.util.LinkedHashMap<?, ?>, String.valueOf(unmodifiableMap.getClass()));
                assertEquals(List.of("b", "a"), new ArrayList<>(((java.util.Map<?, ?>) unmodifiableMap).keySet()));

                assertTrue(cache.put("sequencedMap", java.util.Collections.unmodifiableSequencedMap(insertionOrdered)));
                assertTrue(cache.getOrNull("sequencedMap") instanceof java.util.SequencedMap<?, ?>);

                assertTrue(cache.put("keySet", insertionOrdered.keySet()));
                final Object keySet = cache.getOrNull("keySet");
                assertTrue(keySet instanceof java.util.SequencedSet<?>, String.valueOf(keySet.getClass()));
                assertEquals(List.of("b", "a"), new ArrayList<>((java.util.Set<?>) keySet));

                final java.util.concurrent.ArrayBlockingQueue<String> bounded = new java.util.concurrent.ArrayBlockingQueue<>(2);
                bounded.add("x");
                assertTrue(cache.put("blockingQueue", bounded));
                final Object blockingQueue = cache.getOrNull("blockingQueue");
                assertTrue(blockingQueue instanceof java.util.concurrent.BlockingQueue<?>, String.valueOf(blockingQueue.getClass()));
                assertEquals(List.of("x"), new ArrayList<>((java.util.Collection<?>) blockingQueue));

                // ...while an array keeps its component type.
                assertTrue(cache.put("enumArray", new java.util.concurrent.TimeUnit[] { java.util.concurrent.TimeUnit.SECONDS }));
                assertArrayEquals(new java.util.concurrent.TimeUnit[] { java.util.concurrent.TimeUnit.SECONDS },
                        (java.util.concurrent.TimeUnit[]) cache.getOrNull("enumArray"));
            } finally {
                cache.close();
            }
        }
    }

    enum AliasedEnum {
        @com.landawn.abacus.annotation.JsonXmlField(name = "renamed")
        ORIGINAL, PLAIN
    }

    enum ConstantBodyEnum {
        ALPHA {
            @Override
            public String toString() {
                return super.toString();
            }
        }
    }

    @Test
    void unavailableUnsafeReportsTheInitializationCause() throws Exception {
        try (IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses(false)) {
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

    // Scheduling and lifecycle

    @Test
    @SuppressWarnings("unchecked")
    void pendingVacationIsSingleFlightAndSafeAfterClose() throws Exception {
        final List<Throwables.Runnable<? extends Exception>> tasks = new ArrayList<>();
        try (MockedConstruction<AsyncExecutor> executors = mockConstruction(AsyncExecutor.class, (executor, context) -> doAnswer(invocation -> {
            tasks.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any(Throwables.Runnable.class)));
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses(true)) {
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
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses(true)) {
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
             IsolatedOffHeapClasses classes = new IsolatedOffHeapClasses(true)) {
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

    /**
     * Reloads only the off-heap implementation (and, when requested, its shared executor).
     * Public cache/store/statistics types remain shared with the parent. Each isolated scheduler
     * is shut down on close, and each test closes its cache to release native memory and its hook.
     */
    private static final class IsolatedOffHeapClasses implements AutoCloseable {
        private final boolean isolateExecutor;
        private final ClassLoader loader;

        IsolatedOffHeapClasses(final boolean isolateExecutor) {
            this.isolateExecutor = isolateExecutor;
            loader = new ClassLoader(OffHeapCacheInitializationTest.class.getClassLoader()) {
                @Override
                protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
                    final String prefix = "com.landawn.abacus.cache.";
                    final String simpleName = name.startsWith(prefix) ? name.substring(prefix.length()).split("\\$")[0] : "";
                    if (!simpleName.equals("OffHeapCache") && !simpleName.equals("AbstractOffHeapCache")
                            && !(isolateExecutor && simpleName.equals("AbstractCache"))) {
                        return super.loadClass(name, resolve);
                    }
                    synchronized (getClassLoadingLock(name)) {
                        Class<?> loaded = findLoadedClass(name);
                        if (loaded == null) {
                            try (InputStream input = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                                if (input == null) {
                                    throw new ClassNotFoundException(name);
                                }
                                final byte[] bytes = input.readAllBytes();
                                // Preserve the production code source so coverage agents instrument these copies too.
                                loaded = defineClass(name, bytes, 0, bytes.length, OffHeapCache.class.getProtectionDomain());
                            } catch (final IOException e) {
                                throw new ClassNotFoundException(name, e);
                            }
                        }
                        if (resolve) {
                            resolveClass(loaded);
                        }
                        return loaded;
                    }
                }
            };
            loader.setDefaultAssertionStatus(true);
        }

        Class<?> type(final String simpleName) throws ClassNotFoundException {
            return Class.forName("com.landawn.abacus.cache." + simpleName, true, loader);
        }

        Class<?> base() throws ClassNotFoundException {
            return type("AbstractOffHeapCache");
        }

        Field field(final String name) throws ReflectiveOperationException {
            final Field field = base().getDeclaredField(name);
            field.setAccessible(true);
            return field;
        }

        @SuppressWarnings("unchecked")
        Cache<String, Object> newCache() throws ReflectiveOperationException {
            final Constructor<?> constructor = type("OffHeapCache").getDeclaredConstructor(int.class, long.class);
            constructor.setAccessible(true);
            return (Cache<String, Object>) constructor.newInstance(1, 0L);
        }

        AtomicBoolean vacating(final Cache<?, ?> cache) throws ReflectiveOperationException {
            return (AtomicBoolean) field("vacating").get(cache);
        }

        @Override
        public void close() throws Exception {
            ((ExecutorService) field("SCHEDULED_EXECUTOR").get(null)).shutdownNow();
            if (isolateExecutor) {
                final Field executor = type("AbstractCache").getDeclaredField("asyncExecutor");
                executor.setAccessible(true);
                ((AsyncExecutor) executor.get(null)).shutdown();
            }
        }
    }
}
