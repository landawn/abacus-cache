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

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.util.N;

/**
 * Common server-address storage and key validation for distributed clients. Subclasses
 * provide thread-safe transport, single-key operations, atomic counters and shutdown.
 * See {@link DistributedCacheClient} for the write and removal compatibility methods.
 *
 * <p>Both bulk-read overloads and {@link #flushAll()} throw
 * {@link UnsupportedOperationException} unless overridden. A backend that supports bulk
 * reads should implement both overloads, validate every key before sending a request and
 * avoid retaining caller-owned arrays or collections.
 *
 * <p>Use {@link #toSeconds(long)} for relative whole-second expiration fields. Backends that
 * interpret long durations as absolute deadlines, including Memcached, need a further conversion.
 *
 * @param <T> the type of objects to be cached
 * @see DistributedCacheClient
 * @see SpyMemcached
 * @see JRedis
 * @see JRedisCluster
 */
public abstract class AbstractDistributedCacheClient<T> implements DistributedCacheClient<T> {

    private final String serverUrl;

    /**
     * Stores the supplied server list verbatim. Subclasses parse the list and establish
     * connections according to their own address syntax.
     *
     * @param serverUrl the server URL(s) for connecting to the distributed cache, must not be {@code null},
     *                  empty, or blank (whitespace-only)
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, or blank
     */
    protected AbstractDistributedCacheClient(final String serverUrl) throws IllegalArgumentException {
        this.serverUrl = N.checkArgNotBlank(serverUrl, cs.serverUrl);
    }

    /**
     * Returns the original server list, including after disconnect.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * client.disconnect();   // releases client resources
     * client.serverUrl();    // still returns the original server list
     * }</pre>
     *
     * @return the server URL(s) for this client, never {@code null} or blank
     */
    @Override
    public String serverUrl() {
        return serverUrl;
    }

    /**
     * Bulk retrieval is optional. This implementation rejects the operation before key validation.
     *
     * <p>Subclasses supporting this operation can snapshot the array and call
     * {@link #checkBulkKeys(String...)} on the copy before routing any keys.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // On a client that inherits the default implementation
     * client.getBulk("one", "two");   // throws UnsupportedOperationException before dispatch
     * }</pre>
     *
     * @param keys the keys to request
     * @return a map of hits in subclasses supporting bulk reads
     * @throws UnsupportedOperationException always in the base implementation
     * @see #getBulk(Collection)
     */
    @Override
    public Map<String, T> getBulk(final String... keys) throws UnsupportedOperationException {
        throw new UnsupportedOperationException("getBulk(String...) is not supported by " + getClass().getName());
    }

    /**
     * Bulk retrieval is optional. This implementation rejects the operation before key validation.
     *
     * <p>Overriding the array overload alone leaves this overload unsupported,
     * even for an empty collection. A subclass can implement both by taking one
     * snapshot and sharing its validation and dispatch logic.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // On a client that inherits the default implementation
     * client.getBulk(List.of());   // throws UnsupportedOperationException even for an empty request
     * }</pre>
     *
     * @param keys the keys to request
     * @return a map of hits in subclasses supporting bulk reads
     * @throws UnsupportedOperationException always in the base implementation
     * @see #getBulk(String...)
     */
    @Override
    public Map<String, T> getBulk(final Collection<String> keys) throws UnsupportedOperationException {
        throw new UnsupportedOperationException("getBulk(Collection) is not supported by " + getClass().getName());
    }

    /**
     * Flushing is optional. An override must document its scope because a flush may also
     * remove data belonging to other applications.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // A test client that inherits the default implementation
     * testClient.flushAll();   // throws UnsupportedOperationException without sending a command
     * }</pre>
     *
     * @throws UnsupportedOperationException always in the base implementation
     */
    @Override
    public void flushAll() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("flushAll() is not supported by " + getClass().getName());
    }

    /**
     * Converts milliseconds to whole seconds, rounding positive durations up. For example,
     * 1 ms becomes 1 second and 1,500 ms becomes 2 seconds. This conversion accounts only for
     * the units. Server clock resolution and eviction may still shorten an entry's lifetime.
     *
     * @param liveTime the time-to-live in milliseconds; zero or negative values are normalized to
     *                 {@code 0} (no expiration) per the {@link DistributedCacheClient#put(String, Object, long)} contract
     * @return the time-to-live in seconds, rounded up if there's a fractional second, or {@code 0} if {@code liveTime <= 0}
     * @throws IllegalArgumentException if the rounded-up second value is greater than {@link Integer#MAX_VALUE}
     *         (approximately 68 years)
     */
    protected int toSeconds(final long liveTime) throws IllegalArgumentException {
        if (liveTime <= 0) {
            return 0;
        }

        final long seconds = Math.ceilDiv(liveTime, 1000L);

        if (seconds > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("liveTime of " + liveTime + " ms exceeds the maximum supported TTL of " + Integer.MAX_VALUE + " seconds");
        }

        return (int) seconds;
    }

    /**
     * Validates that a key can be encoded as UTF-8 without replacing any characters.
     * Java's default UTF-8 conversion replaces unpaired UTF-16 surrogates with {@code '?'},
     * which would otherwise let distinct keys read, overwrite, or remove the same cache entry.
     * Valid surrogate pairs, including supplementary Unicode characters, are accepted.
     *
     * @param key the key or key string representation to validate; must not be {@code null}
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired surrogate
     */
    protected static void checkUtf8Key(final String key) throws IllegalArgumentException {
        N.checkArgNotNull(key, cs.key);

        checkUtf8Surrogates(key, -1);
    }

    private static void checkUtf8Surrogates(final String key, final int elementIndex) {
        for (int i = 0, len = key.length(); i < len; i++) {
            final char ch = key.charAt(i);

            if (Character.isSurrogate(ch)) {
                if (Character.isHighSurrogate(ch) && i + 1 < len && Character.isLowSurrogate(key.charAt(i + 1))) {
                    i++;
                } else if (elementIndex >= 0) {
                    throw new IllegalArgumentException("'keys' element at index " + elementIndex + " contains an unpaired UTF-16 surrogate at index: " + i);
                } else {
                    throw new IllegalArgumentException("key contains an unpaired UTF-16 surrogate at index: " + i);
                }
            }
        }
    }

    /**
     * Validates a bulk-operation key array, rejecting a {@code null} array, {@code null} elements,
     * and keys containing unpaired UTF-16 surrogates.
     * This helper validates the current array contents without retaining a snapshot.
     * For a request that may outlive the caller's ownership of the array, copy the array
     * first and validate the copy that will be sent.
     *
     * @param keys the keys to validate; must not be {@code null} or contain {@code null} elements
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     */
    protected static void checkBulkKeys(final String... keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);

        for (int i = 0, len = keys.length; i < len; i++) {
            checkBulkKey(keys[i], i);
        }
    }

    /**
     * Validates a bulk-operation key collection, rejecting a {@code null} collection, {@code null} elements,
     * and keys containing unpaired UTF-16 surrogates.
     * This helper traverses the collection once and does not make a copy. When a collection
     * can change between iterations, take a private snapshot first and validate that snapshot
     * to ensure the dispatched keys match those checked.
     *
     * @param keys the keys to validate; must not be {@code null} or contain {@code null} elements
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     */
    protected static void checkBulkKeys(final Collection<String> keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);

        int i = 0;
        for (final String key : keys) {
            checkBulkKey(key, i++);
        }
    }

    private static void checkBulkKey(final String key, final int index) {
        if (key == null) {
            throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + index);
        }
        checkUtf8Surrogates(key, index);
    }

    static void warnOnFailure(final Logger logger, final String message, final Exception failure) {
        reportFailure(failure, () -> {
            if (logger.isWarnEnabled()) {
                logger.warn(message, failure);
            }
        });
    }

    // A broken appender must not mask a command failure, turn a cache miss into an
    // exception, or strand other pools during shutdown. Preserve any pending interrupt.
    static void reportFailure(final Exception failure, final Runnable report) {
        boolean interrupted = failure instanceof InterruptedException || Thread.currentThread().isInterrupted();
        try {
            report.run();
        } catch (final Exception diagnostic) {
            interrupted |= diagnostic instanceof InterruptedException;
            if (diagnostic != failure) {
                // A client may reuse one exception across concurrent requests. Keep at most
                // one diagnostic, and give any existing backend evidence priority.
                synchronized (failure) {
                    if (failure.getSuppressed().length == 0) {
                        failure.addSuppressed(diagnostic);
                    }
                }
            }
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Searches causes and suppressed failures, including any backend-specific failures added by
     * {@code collectRelated}. Identity tracking handles cycles, and an explicit stack avoids
     * recursion for deeply nested errors. Keeping the hook here leaves Jedis an optional dependency.
     */
    static boolean containsFailure(final Throwable failure, final Predicate<Throwable> matches, final BiConsumer<Throwable, Deque<Throwable>> collectRelated) {
        if (failure == null) {
            return false;
        }
        if (matches.test(failure)) {
            return true;
        }

        final Throwable firstCause = failure.getCause();
        final Throwable[] firstSuppressed = failure.getSuppressed();
        if (firstCause == null && firstSuppressed.length == 0 && collectRelated == null) {
            return false;
        }

        final Map<Throwable, Boolean> visited = new IdentityHashMap<>(4);
        final Deque<Throwable> pending = new ArrayDeque<>(4);
        visited.put(failure, Boolean.TRUE);
        if (firstCause != null) {
            pending.push(firstCause);
        }
        for (final Throwable suppressed : firstSuppressed) {
            pending.push(suppressed);
        }
        if (collectRelated != null) {
            collectRelated.accept(failure, pending);
        }

        while (!pending.isEmpty()) {
            final Throwable current = pending.pop();
            if (visited.put(current, Boolean.TRUE) != null) {
                continue;
            }

            if (matches.test(current)) {
                return true;
            }

            final Throwable cause = current.getCause();
            if (cause != null) {
                pending.push(cause);
            }
            for (final Throwable suppressed : current.getSuppressed()) {
                pending.push(suppressed);
            }
            if (collectRelated != null) {
                collectRelated.accept(current, pending);
            }
        }

        return false;
    }
}
