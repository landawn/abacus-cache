/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.cache;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CacheCleanupTest {

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void collectRestoresOrPreservesInterruptFlagWhenPrimaryIsInterruptedException(final boolean alreadyInterrupted) {
        final InterruptedException primary = new InterruptedException("interrupted primary");
        final IllegalStateException secondary = new IllegalStateException("cleanup failure");
        Thread.interrupted();
        if (alreadyInterrupted) {
            Thread.currentThread().interrupt();
        }

        try {
            final Throwable result = CacheCleanup.collect(primary, () -> {
                throw secondary;
            });

            assertSame(primary, result);
            assertArrayEquals(new Throwable[] { secondary }, primary.getSuppressed());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void collectLeavesInterruptFlagClearForNonInterruptedPrimary() {
        final IllegalStateException primary = new IllegalStateException("primary failure");
        final IllegalStateException secondary = new IllegalStateException("cleanup failure");
        Thread.interrupted();

        try {
            final Throwable result = CacheCleanup.collect(primary, () -> {
                throw secondary;
            });

            assertSame(primary, result);
            assertArrayEquals(new Throwable[] { secondary }, primary.getSuppressed());
            assertFalse(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }
}
