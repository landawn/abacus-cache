/*
 * Copyright (C) 2015 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.cache;

import com.landawn.abacus.util.Throwables;

/** Shared cleanup rules for cache wrappers and standalone clients. */
final class CacheCleanup {
    private CacheCleanup() {
    }

    // Pool and connection shutdown can consume an interrupt while awaiting their workers.
    static <E extends Throwable> void run(final Throwables.Runnable<E> step) throws E {
        final Thread caller = Thread.currentThread();
        boolean interrupted = caller.isInterrupted();
        try {
            step.run();
        } catch (final Throwable failure) {
            // A delegate implemented in another JVM language can throw an undeclared InterruptedException.
            interrupted |= failure instanceof InterruptedException;
            throw failure;
        } finally {
            if (interrupted && !caller.isInterrupted()) {
                caller.interrupt();
            }
        }
    }

    /**
     * Runs one cleanup step and returns the first failure, attaching later failures to it.
     * Pass {@code null} to start a series. During rollback, supply the original exception,
     * which is then always the return value.
     */
    static Throwable collect(final Throwable primary, final Throwables.Runnable<?> step) {
        try {
            run(step);
        } catch (final Throwable failure) {
            if (primary == null) {
                return failure;
            }
            suppressOnce(primary, failure);
        } finally {
            if (primary instanceof InterruptedException && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
        return primary;
    }

    /** Attaches an optional secondary failure once by identity, even across cleanup phases. */
    static void suppressOnce(final Throwable primary, final Throwable later) {
        if (later == null || primary == later) {
            return; // Throwable.addSuppressed rejects both null and self-suppression.
        }

        // Supplied pools can reuse both exceptions across retries and concurrent calls.
        // Check and append atomically so a persistent outage cannot retain the same failure repeatedly.
        synchronized (primary) {
            try {
                for (final Throwable recorded : primary.getSuppressed()) {
                    if (recorded == later) {
                        return;
                    }
                }
                primary.addSuppressed(later);
            } catch (final OutOfMemoryError ignored) {
                // getSuppressed() clones the suppressed array and addSuppressed() allocates/grows its
                // list. Prefer preserving the primary failure and running later cleanup steps over
                // aborting the chain with an allocation failure here.
            }
        }
    }
}
