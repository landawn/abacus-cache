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

import java.util.concurrent.atomic.AtomicBoolean;

import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserFactory;

/**
 * Reports that a cache uses its fallback encoding although Kryo is installed.
 *
 * <p>{@link ParserFactory#isKryoParserAvailable()} returns {@code false} both when Kryo is absent and
 * when it cannot initialize, usually because the JVM does not open {@code java.io}. The second case
 * silently changes the encoding and the value types that can be read back.
 */
final class KryoFallback {
    private static final AtomicBoolean checked = new AtomicBoolean();

    private KryoFallback() {
    }

    /** Allows callers holding a cache lock to avoid queuing a diagnostic after the first check. */
    static boolean isChecked() {
        return checked.get();
    }

    /**
     * Logs one warning per class loader if Kryo is installed but unavailable. Call outside cache
     * locks when the fallback encoding is selected, or after the operation that first used it.
     */
    static void warnIfInstalled() {
        if (!checked.compareAndSet(false, true)) {
            return;
        }

        try {
            Class.forName("com.esotericsoftware.kryo.Kryo", false, KryoFallback.class.getClassLoader());
        } catch (final ClassNotFoundException | RuntimeException | LinkageError e) {
            return; // Cannot confirm that Kryo is installed.
        }

        try {
            LoggerFactory.getLogger(KryoFallback.class)
                    .warn("Kryo is on the classpath but cannot be initialized, so a fallback encoding is used instead. It restores fewer value types,"
                            + " and processes that use Kryo cannot read it. Kryo usually needs the JVM option --add-opens=java.base/java.io=ALL-UNNAMED",
                            initializationFailure());
        } catch (final RuntimeException | Error e) {
            // A diagnostic must not fail the cache operation that triggered it.
        }
    }

    /** Repeats the initialization to recover the cause that the availability check discards. */
    private static Throwable initializationFailure() {
        try {
            ParserFactory.createKryoParser();
            return null;
        } catch (final RuntimeException | Error e) {
            return e;
        }
    }
}
