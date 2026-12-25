/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.LogCapture;

class KryoFallbackTest {

    /**
     * The availability check gives the same answer for a missing Kryo and for one the JVM will not let
     * initialize. Only the second is a surprise, and only once a value really needs the fallback.
     */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @ResourceLock(LogCapture.RESOURCE)
    void fallbackWarnsOnceOnlyWhenKryoIsInstalled(final boolean installed) throws Exception {
        final Method warn = warnIfInstalledMethod(new IsolatedCacheClassLoader(installed));
        try (LogCapture log = new LogCapture(KryoFallback.class, Level.WARN)) {
            warn.invoke(null);
            warn.invoke(null);
            assertEquals(installed ? 1 : 0, log.messages().size());
            assertTrue(!installed || log.messages().get(0).contains("--add-opens=java.base/java.io=ALL-UNNAMED"));
        }
    }

    /** The warning is only a diagnostic, so neither the class lookup nor the logger may fail the operation that triggers it. */
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @ResourceLock(LogCapture.RESOURCE)
    void fallbackWarningFailureDoesNotReachTheCaller(final boolean loggerFails) throws Exception {
        final IsolatedCacheClassLoader loader = loggerFails ? new IsolatedCacheClassLoader(true)
                : new IsolatedCacheClassLoader(new IllegalStateException("class loader stopped"));
        final Method warn = warnIfInstalledMethod(loader);
        try (LogCapture log = new LogCapture(KryoFallback.class, Level.WARN)) {
            if (loggerFails) {
                log.failOnWrite();
            }
            warn.invoke(null); // An escaping failure would surface as an InvocationTargetException.
            assertTrue(log.messages().isEmpty());
        }
    }

    @Test
    @ResourceLock(LogCapture.RESOURCE)
    void fallbackWarningPreservesAnInterruptConsumedByTheAppender() throws Exception {
        // The diagnostic runs once per class loader. Avoid changing the application's shared flag.
        final Method warn = warnIfInstalledMethod(new IsolatedCacheClassLoader(true));
        try (LogCapture logs = new LogCapture(KryoFallback.class, Level.WARN)) {
            logs.addFilter(new AbstractFilter() {
                @Override
                public Result filter(final LogEvent event) {
                    Thread.interrupted(); // An appender waiting on its queue can consume the interrupt.
                    return Result.NEUTRAL;
                }
            });

            Thread.currentThread().interrupt();
            try {
                warn.invoke(null);
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            warn.invoke(null);
            assertEquals(1, logs.messages().size());
        }
    }

    @ParameterizedTest
    @MethodSource("initializationFailures")
    @ResourceLock(LogCapture.RESOURCE)
    void fallbackWarningAttachesTheRecoveredInitializationFailure(final Throwable failure) throws Exception {
        final Method warn = warnIfInstalledMethod(new FailingKryoInitClassLoader(failure));
        final AtomicReference<Throwable> loggedCause = new AtomicReference<>();
        try (LogCapture logs = new LogCapture(KryoFallback.class, Level.WARN)) {
            logs.addFilter(new AbstractFilter() {
                @Override
                public Result filter(final LogEvent event) {
                    loggedCause.set(event.getThrown());
                    return Result.NEUTRAL;
                }
            });

            warn.invoke(null);
            assertEquals(1, logs.messages().size());
            assertTrue(logs.messages().get(0).contains("--add-opens=java.base/java.io=ALL-UNNAMED"));
            assertSame(failure, loggedCause.get());
        }
    }

    private static Stream<Throwable> initializationFailures() {
        return Stream.of(new IllegalStateException("Kryo cannot access java.io"), new LinkageError("Kryo initialization failed"));
    }

    private static Method warnIfInstalledMethod(final ClassLoader loader) throws ReflectiveOperationException {
        final Class<?> fallback = Class.forName(KryoFallback.class.getName(), true, loader);
        final Method warn = fallback.getDeclaredMethod("warnIfInstalled");
        warn.setAccessible(true);
        return warn;
    }

    private static final class FailingKryoInitClassLoader extends ClassLoader {
        private final Throwable failure;

        FailingKryoInitClassLoader(final Throwable failure) {
            super(IsolatedCacheClassLoader.class.getClassLoader());
            this.failure = failure;
        }

        @Override
        protected Class<?> loadClass(final String name, final boolean resolve) throws ClassNotFoundException {
            if ("com.landawn.abacus.parser.ParserFactory".equals(name)) {
                if (failure instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                if (failure instanceof Error error) {
                    throw error;
                }
            }
            if (!name.startsWith("com.landawn.abacus.")) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> type = findLoadedClass(name);
                if (type == null) {
                    try (InputStream input = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                        if (input == null) {
                            throw new ClassNotFoundException(name);
                        }
                        final byte[] bytes = input.readAllBytes();
                        type = defineClass(name, bytes, 0, bytes.length, KryoFallback.class.getProtectionDomain());
                    } catch (final IOException e) {
                        throw new ClassNotFoundException(name, e);
                    }
                }
                if (resolve) {
                    resolveClass(type);
                }
                return type;
            }
        }
    }
}
