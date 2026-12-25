/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.filter.AbstractFilter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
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
        final Class<?> fallback = Class.forName(KryoFallback.class.getName(), true, new IsolatedCacheClassLoader(installed));
        final Method warn = fallback.getDeclaredMethod("warnIfInstalled");
        warn.setAccessible(true);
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
        final Method warn = Class.forName(KryoFallback.class.getName(), true, loader).getDeclaredMethod("warnIfInstalled");
        warn.setAccessible(true);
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
        final Class<?> fallback = Class.forName(KryoFallback.class.getName(), true, new IsolatedCacheClassLoader(true));
        final Method warn = fallback.getDeclaredMethod("warnIfInstalled");
        warn.setAccessible(true);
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
}
