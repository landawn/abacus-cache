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

import com.landawn.abacus.LogCapture;

class KryoFallbackTest {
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
