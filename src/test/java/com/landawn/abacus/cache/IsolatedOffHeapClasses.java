/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

import com.landawn.abacus.parser.Parser;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.ByteArrayOutputStream;

/**
 * Load both base classes together because package-private cleanup and executor helpers require the same
 * runtime package and class loader. The public cache, store and statistics interfaces stay
 * shared with the parent. Each fixture owns its scheduler and async pool.
 */
final class IsolatedOffHeapClasses implements AutoCloseable {
    private static final Set<String> ISOLATED = Set.of("OffHeapCache", "ForeignMemoryOffHeapCache", "AbstractOffHeapCache", "AbstractCache", "CacheKryo",
            "CacheCleanup", "KryoFallback");
    private final ClassLoader loader;

    IsolatedOffHeapClasses() {
        loader = new ClassLoader(IsolatedOffHeapClasses.class.getClassLoader()) {
            @Override
            protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
                final String prefix = "com.landawn.abacus.cache.";
                final int nested = name.indexOf('$', prefix.length());
                if (!name.startsWith(prefix) || !ISOLATED.contains(name.substring(prefix.length(), nested < 0 ? name.length() : nested))) {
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

    void disableAssertions() {
        loader.setDefaultAssertionStatus(false);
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

    Cache<String, Object> newCache() throws ReflectiveOperationException {
        return newCache(OffHeapBackend.UNSAFE);
    }

    @SuppressWarnings("unchecked")
    Cache<String, Object> newCache(final OffHeapBackend backend) throws ReflectiveOperationException {
        final String implementation = backend == OffHeapBackend.UNSAFE ? "OffHeapCache" : "ForeignMemoryOffHeapCache";
        final Constructor<?> constructor = type(implementation).getDeclaredConstructor(int.class, long.class);
        constructor.setAccessible(true);
        return (Cache<String, Object>) constructor.newInstance(1, 0L);
    }

    @SuppressWarnings("unchecked")
    Cache<String, Object> newCacheWithSingleCallback(final boolean customWriter, final Parser<?, ?> parser, final AtomicInteger calls)
            throws ReflectiveOperationException {
        final Object builder = type("OffHeapCache").getMethod("builder").invoke(null);
        builder.getClass().getMethod("capacityInMB", int.class).invoke(builder, 2);
        if (customWriter) {
            final BiConsumer<Object, ByteArrayOutputStream> writer = (value, output) -> {
                calls.incrementAndGet();
                parser.serialize(value, output);
            };
            builder.getClass().getMethod("serializer", BiConsumer.class).invoke(builder, writer);
        } else {
            final BiFunction<byte[], Type<Object>, Object> reader = (bytes, type) -> {
                calls.incrementAndGet();
                return parser.deserialize(new ByteArrayInputStream(bytes), type.javaType());
            };
            builder.getClass().getMethod("deserializer", BiFunction.class).invoke(builder, reader);
        }
        return (Cache<String, Object>) builder.getClass().getMethod("build").invoke(builder);
    }

    @SuppressWarnings("unchecked")
    Cache<String, Object> newCacheWithStore(final OffHeapStore<String> store) throws ReflectiveOperationException {
        final Object builder = type("OffHeapCache").getMethod("builder").invoke(null);
        builder.getClass().getMethod("capacityInMB", int.class).invoke(builder, 1);
        builder.getClass().getMethod("offHeapStore", OffHeapStore.class).invoke(builder, store);
        return (Cache<String, Object>) builder.getClass().getMethod("build").invoke(builder);
    }

    AtomicBoolean vacating(final Cache<?, ?> cache) throws ReflectiveOperationException {
        return (AtomicBoolean) field("vacating").get(cache);
    }

    @Override
    public void close() throws Exception {
        ((ExecutorService) field("SCHEDULED_EXECUTOR").get(null)).shutdownNow();
        final Field executor = type("AbstractCache").getDeclaredField("asyncExecutor");
        executor.setAccessible(true);
        ((AsyncExecutor) executor.get(null)).shutdown();
    }

    static void assertRawValuesRoundTrip(final Cache<String, Object> cache) {
        final byte[] bytes = { 1, 2, 3 };
        assertTrue(cache.put("raw", bytes));
        assertArrayEquals(bytes, (byte[]) cache.getOrNull("raw"));
        assertTrue(cache.put("raw", ByteBuffer.allocateDirect(bytes.length).put(bytes)));
        assertArrayEquals(bytes, ((ByteBuffer) cache.getOrNull("raw")).array());
    }
}
