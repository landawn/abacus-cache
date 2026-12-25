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

import java.io.InterruptedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.annotation.UnsupportedOperation;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.Charsets;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Strings;

/**
 * Adapts a {@link DistributedCacheClient} to the {@link Cache} API. Reuse one wrapper across
 * threads and close it at component shutdown. Ownership of the client passes to this wrapper
 * only after construction succeeds. Closing it disconnects the client, so independently
 * managed wrappers must have separate clients.
 *
 * <p>Keys are represented by their text, encoded as UTF-8 and then Base64, with an optional
 * literal prefix. Choose distinct prefixes ending with a delimiter outside the Base64 alphabet,
 * such as {@code "users:"} and {@code "orders:"}. For example, prefix {@code "app:"} with key
 * {@code "aaaaaa"} and prefix {@code "app:YWFh"} with key {@code "aaa"} would both address
 * {@code "app:YWFhYWFh"}. A prefix does not limit the scope of {@link #clear()}.
 *
 * <p>With {@link JRedisCluster}, Base64 encoding hides Redis hash tags in the original
 * key. A tag in the literal prefix, such as {@code "{users}:"}, puts every entry of
 * this wrapper in the same slot. Omit the tag to distribute entries across slots.
 *
 * <p>Reads can return a miss during an outage. See {@link #getOrNull(Object)} for the circuit
 * breaker policy. Writes, removals and flushes bypass the breaker and propagate client errors.
 * Only time-to-live affects expiration. {@link #put(Object, Object)} uses the configured default
 * live time ({@link Cache#DEFAULT_LIVE_TIME} unless customized via
 * {@link #DistributedCache(DistributedCacheClient, String, int, long, long)} or
 * {@link CacheFactory#createDistributedCache(DistributedCacheClient, String, int, long, long)}).
 *
 * <pre>{@code
 * DistributedCache<String, User> users = CacheFactory.createDistributedCache(
 *         new JRedis<User>("localhost:6379"), "users:", 10, 500);
 * try {
 *     users.put("123", user, 3_600_000L, 0);
 *     User cached = users.getOrNull("123");
 * } finally {
 *     users.close();
 * }
 * }</pre>
 *
 * @param <K> the type of keys used to identify cache entries
 * @param <V> the type of values stored in the cache
 * @see AbstractCache
 * @see DistributedCacheClient
 * @see CacheFactory
 */
public class DistributedCache<K, V> extends AbstractCache<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(DistributedCache.class);

    /**
     * Default maximum number of consecutive failures before opening the circuit breaker.
     * When the consecutive-failure count reaches this threshold, the circuit opens and subsequent
     * read operations return immediately without attempting cache access until the retry delay expires.
     */
    protected static final int DEFAULT_MAX_FAILURES_BEFORE_CIRCUIT_OPEN = 100;

    /**
     * Default delay in milliseconds before attempting to retry after the circuit breaker opens.
     * When the circuit is open, reads fail fast until this delay has elapsed since the last failure.
     */
    protected static final long DEFAULT_RETRY_DELAY = 1000;

    private static final VarHandle CLIENT = fieldHandle(MethodHandles.lookup(), "client", DistributedCacheClient.class);

    // Null is the terminal state. A retained wrapper must not pin a disconnected client's
    // connection pools, buffers, or application-provided serializers.
    private volatile DistributedCacheClient<V> client;

    private final String keyPrefix;

    private final String emptyCacheKey;

    private final int maxFailuresBeforeCircuitOpen;

    private final long retryDelay;

    // Base64 of an empty byte sequence is the empty string, which is not a legal Memcached key.
    // '-' is outside the standard Base64 alphabet, so it cannot collide with any non-empty encoded key.
    /** Marker used in place of an empty Base64-encoded key part. */
    protected static final String EMPTY_KEY_MARKER = "-";

    // The exact message of the SocketException that java.net.Socket throws (JDK 21+) when an
    // interrupt closes a virtual thread's blocking socket; see isSocketClosedByInterrupt.
    private static final String SOCKET_CLOSED_BY_INTERRUPT_MESSAGE = "Closed by interrupt";

    // Precomputed from retryDelay; TimeUnit.toNanos saturates at Long.MAX_VALUE for huge delays.
    private final long retryDelayNanos;

    private static final CircuitBreakerState INITIAL_STATE = new CircuitBreakerState(0, 0L, 0L, false);

    // Publish the count, timestamp and sequence together. With independent atomics, a concurrent
    // success could clear a newly written timestamp while leaving a positive failure count.
    private final AtomicReference<CircuitBreakerState> circuitBreaker = new AtomicReference<>(INITIAL_STATE);

    /**
     * Takes ownership of the client and uses the default circuit breaker with no key prefix.
     * See {@link CacheFactory#createDistributedCache(DistributedCacheClient)}.
     *
     * @param client the distributed cache client to wrap (must not be {@code null})
     * @throws IllegalArgumentException if {@code client} is {@code null}
     */
    protected DistributedCache(final DistributedCacheClient<V> client) throws IllegalArgumentException {
        this(client, Strings.EMPTY, DEFAULT_MAX_FAILURES_BEFORE_CIRCUIT_OPEN, DEFAULT_RETRY_DELAY);
    }

    /**
     * Takes ownership of the client on success and uses the default circuit breaker.
     * See {@link CacheFactory#createDistributedCache(DistributedCacheClient, String)}.
     *
     * @param client the distributed cache client to wrap (must not be {@code null})
     * @param keyPrefix the key prefix to prepend to all keys (may be empty string or {@code null} for no prefix).
     *        A non-empty prefix is prepended verbatim, so it must consist of printable ASCII characters without
     *        spaces or control characters
     * @throws IllegalArgumentException if {@code client} is {@code null}, or if {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character
     */
    protected DistributedCache(final DistributedCacheClient<V> client, final String keyPrefix) throws IllegalArgumentException {
        this(client, keyPrefix, DEFAULT_MAX_FAILURES_BEFORE_CIRCUIT_OPEN, DEFAULT_RETRY_DELAY);
    }

    /**
     * Wraps a client with the specified key prefix and read circuit breaker.
     * See {@link CacheFactory#createDistributedCache(DistributedCacheClient, String, int, long)}.
     *
     * @param client the distributed cache client to wrap (must not be {@code null})
     * @param keyPrefix the key prefix to prepend to all keys (may be empty string or {@code null} for no prefix).
     *        The prefix is prepended verbatim (only the key part is Base64-encoded), so it must consist of
     *        printable ASCII characters without spaces or control characters. Including at least one character
     *        outside the Base64 alphabet (such as {@code ':'}) is recommended: it guarantees prefixed and
     *        unprefixed namespaces can never collide
     * @param maxFailuresBeforeCircuitOpen number of consecutive read failures that opens the circuit.
     *        Zero and one both open it on the first failure.
     * @param retryDelay milliseconds to skip reads after the most recent failure while the circuit
     *        is open. Zero disables skipping and still counts failures.
     * @throws IllegalArgumentException if {@code client} is {@code null}, {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character, {@code maxFailuresBeforeCircuitOpen}
     *         is negative, or {@code retryDelay} is negative
     */
    protected DistributedCache(final DistributedCacheClient<V> client, final String keyPrefix, final int maxFailuresBeforeCircuitOpen, final long retryDelay)
            throws IllegalArgumentException {
        this(client, keyPrefix, maxFailuresBeforeCircuitOpen, retryDelay, DEFAULT_LIVE_TIME);
    }

    /**
     * Wraps a client with the specified key prefix, read circuit breaker, and default entry time-to-live.
     * See {@link CacheFactory#createDistributedCache(DistributedCacheClient, String, int, long, long)}.
     *
     * @param client the distributed cache client to wrap (must not be {@code null})
     * @param keyPrefix the key prefix to prepend to all keys (may be empty string or {@code null} for no prefix).
     *        A non-empty prefix is prepended verbatim, so it must consist of printable ASCII characters without
     *        spaces or control characters
     * @param maxFailuresBeforeCircuitOpen number of consecutive read failures that opens the circuit.
     *        Zero and one both open it on the first failure.
     * @param retryDelay milliseconds to skip reads after the most recent failure while the circuit
     *        is open. Zero disables skipping and still counts failures.
     * @param defaultLiveTime default time-to-live in milliseconds for entries added via {@link #put(Object, Object)}
     *        ({@code 0} or negative for no expiration)
     * @throws IllegalArgumentException if {@code client} is {@code null}, {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character, {@code maxFailuresBeforeCircuitOpen}
     *         is negative, or {@code retryDelay} is negative
     */
    protected DistributedCache(final DistributedCacheClient<V> client, final String keyPrefix, final int maxFailuresBeforeCircuitOpen, final long retryDelay,
            final long defaultLiveTime) throws IllegalArgumentException {
        super(defaultLiveTime, 0L);

        N.checkArgNotNull(client, cs.client);

        final String normalizedKeyPrefix = checkKeyPrefix(keyPrefix);

        N.checkArgNotNegative(maxFailuresBeforeCircuitOpen, cs.maxFailuresBeforeCircuitOpen);
        N.checkArgNotNegative(retryDelay, cs.retryDelay);

        this.keyPrefix = normalizedKeyPrefix;
        this.emptyCacheKey = this.keyPrefix + EMPTY_KEY_MARKER;
        this.client = client;
        // Zero has always meant "open on the first failure". Normalizing it here makes a zero
        // count an unambiguous healthy state without reserving a sentinel value of nanoTime().
        this.maxFailuresBeforeCircuitOpen = Math.max(1, maxFailuresBeforeCircuitOpen);
        this.retryDelay = retryDelay;
        this.retryDelayNanos = TimeUnit.MILLISECONDS.toNanos(retryDelay);
    }

    /**
     * Validates a key prefix and normalizes {@code null} to the empty string. This is the single
     * definition of the prefix rule: the constructors apply it, and
     * {@link CacheFactory#createCache(String)} applies it before it builds a network client, so a
     * malformed DSL prefix is rejected without DNS lookups, I/O threads, or cluster discovery.
     *
     * <p>The prefix is prepended verbatim to generated keys (only the key part is Base64-encoded), so it
     * must itself be key-safe for the backing store: printable ASCII without spaces or control
     * characters. Rejecting it once here avoids failing every later operation when a backend with strict
     * key rules, such as Memcached, validates the result.
     *
     * @param keyPrefix the key prefix to check; {@code null} or empty means no prefix
     * @return {@code keyPrefix}, or the empty string if it is {@code null}
     * @throws IllegalArgumentException if {@code keyPrefix} contains a non-printable-ASCII character, a
     *         space, or a control character
     */
    static String checkKeyPrefix(final String keyPrefix) throws IllegalArgumentException {
        if (Strings.isEmpty(keyPrefix)) {
            return Strings.EMPTY;
        }

        for (int i = 0, len = keyPrefix.length(); i < len; i++) {
            final char ch = keyPrefix.charAt(i);

            if (ch <= ' ' || ch >= 127) {
                throw new IllegalArgumentException("keyPrefix must contain only printable ASCII characters without spaces or control characters; found char "
                        + (int) ch + " at index " + i);
            }
        }

        return keyPrefix;
    }

    /**
     * Reads one entry using the generated key. A backend exception normally counts as a failure
     * and returns {@code null}. A cache miss and an outage are indistinguishable to callers.
     *
     * <p>With a positive retry delay, once failures reach the threshold, reads skip the client until
     * the retry delay has elapsed since the latest failure. Once that delay expires, a single
     * half-open probe read is admitted while concurrent reads continue failing fast until the
     * probe completes. A successful read, including a miss, clears only failures observed when
     * that read passed its circuit check. Failures recorded while it was in flight still count.
     * A zero retry delay disables both skipping and probe admission control. Failures still
     * count, and only the first crossing of the threshold in a run of failures is logged at WARN.
     *
     * <p>Local key validation runs even when the circuit is open. Client validation runs only
     * when the backend is called. {@link IllegalArgumentException} propagates without affecting
     * the breaker. Other per-entry failures, including decoding failures and Redis type errors,
     * can open the circuit for all keys.
     *
     * <p>A failed read during shutdown or an interrupted read returns a miss without changing
     * the breaker. A direct {@link InterruptedException} from a custom client restores the
     * caller's interrupt status. Wrapped interrupt evidence counts as a caller interruption
     * only while the thread is still interrupted. A socket timeout counts as a backend failure.
     * {@link Error}s propagate unchanged.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * String color = cache.getOrNull("theme");   // returns null on a miss or a suppressed read failure
     * if (color == null) {
     *     color = "blue";
     * }
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @return the cached value, or {@code null} if not found, expired, evicted, stored as {@code null}
     *         (when supported by the client), circuit breaker is open, or on error
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if the key is null, or its string representation or the key returned by
     *         {@link #generateKey(Object)} is null or contains an unpaired UTF-16 surrogate. These checks apply
     *         even while the circuit is open. Also thrown if the request reaches the client and it rejects the
     *         generated cache key (e.g. it exceeds Memcached's 250-byte key limit after prefixing
     *         and Base64 expansion); such validation errors are rethrown and do not affect the circuit
     *         breaker state
     * @throws RuntimeException if converting {@code key} to a string or an overridden {@code generateKey}
     *         fails before the backend read; these failures are not handled by the circuit breaker
     * @see #generateKey(Object)
     * @see DistributedCacheClient#get(String)
     */
    @MayReturnNull
    @Override
    public V getOrNull(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        openClient();

        // Subclasses can add validation in generateKey(). Run that hook before the circuit
        // check, but avoid allocating encoded keys on the built-in fail-fast path.
        final boolean defaultKeyGeneration = getClass() == DistributedCache.class;
        final String keyString = defaultKeyGeneration ? toValidatedKeyString(key) : checkedGeneratedKey(key);
        // A key's toString or a routing override may have closed the cache. Keep this
        // outside the read-failure handler so that shutdown cannot become a cache miss.
        final DistributedCacheClient<V> currentClient = openClient();

        // Read count + timestamp as one coherent snapshot. Elapsed time is measured with
        // System.nanoTime(), so wall-clock corrections cannot extend the fail-fast window.
        // Skip the clock read when retryDelay == 0 so fail-fast is strictly disabled.
        CircuitBreakerState breakerSnapshot = circuitBreaker.get();
        boolean claimedProbe = false;

        if (retryDelayNanos > 0 && (breakerSnapshot.probeInFlight || breakerSnapshot.failedCount >= maxFailuresBeforeCircuitOpen)) {
            // Half-open single-probe gate: while a probe is active, every concurrent reader fails
            // fast even if an older pre-open success meanwhile lowered failedCount below threshold.
            // Once retryDelay elapses with no probe in flight, admit one probe read via CAS so
            // concurrent callers do not flood an unresponsive backend with a thundering herd.
            for (;;) {
                if (breakerSnapshot.probeInFlight) {
                    return null;
                }
                if (breakerSnapshot.failedCount < maxFailuresBeforeCircuitOpen) {
                    break;
                }
                if (System.nanoTime() - breakerSnapshot.lastFailedTime < retryDelayNanos) {
                    return null;
                }
                final CircuitBreakerState probing = new CircuitBreakerState(breakerSnapshot.failedCount, breakerSnapshot.lastFailedTime,
                        breakerSnapshot.failureSequence, true);
                if (circuitBreaker.compareAndSet(breakerSnapshot, probing)) {
                    breakerSnapshot = probing;
                    claimedProbe = true;
                    break;
                }
                breakerSnapshot = circuitBreaker.get();
            }
        }

        boolean probeHandled = false;
        try {
            final String cacheKey = defaultKeyGeneration ? encodeValidatedKey(keyString) : keyString;
            final V result;

            try {
                result = currentClient.get(cacheKey);
            } catch (final IllegalArgumentException e) {
                // A hot invalid key (e.g. over Memcached's length limit) should not disable every read.
                throw e;
            } catch (final Exception e) {
                // A custom client can propagate a checked interruption directly. Unlike a
                // wrapped worker failure, that exception normally clears this thread's flag.
                if (e instanceof InterruptedException || isCausedByCallerInterrupt(e)) {
                    AbstractDistributedCacheClient.reportFailure(e, () -> {
                        if (logger.isDebugEnabled()) {
                            logger.debug("Distributed cache read failed on an interrupted thread (treated as cache miss; not counted by the circuit breaker)",
                                    e);
                        }
                    });

                    return null;
                }

                if (client == null) {
                    // close() marks the cache closed before it disconnects the client, so a read still
                    // in flight then typically fails because of that disconnect. The breaker no longer
                    // matters (every later operation throws), and counting such failures could log a
                    // spurious "circuit breaker opened" WARN during a normal shutdown.
                    return null;
                }

                final CircuitBreakerState previous = recordReadFailure(claimedProbe);
                // The state update released our probe. Logging may block past the
                // next retry window or throw. Never release a later reader's probe.
                probeHandled = true;
                AbstractDistributedCacheClient.reportFailure(e, () -> logReadFailure(e, previous));
                return null;
            }

            // Steady-state fast path: no atomic write when no failure was recorded before the request
            // (failures recorded while it was in flight are left alone) or none is recorded any more.
            if (breakerSnapshot.failedCount > 0 || claimedProbe) {
                for (;;) {
                    final CircuitBreakerState current = circuitBreaker.get();
                    final CircuitBreakerState next = stateAfterSuccess(current, breakerSnapshot.failureSequence, claimedProbe);
                    if (next == current || circuitBreaker.compareAndSet(current, next)) {
                        break;
                    }
                }
                probeHandled = true;
            }

            return result;
        } finally {
            // Always release the half-open probe slot on any non-counting exit (IllegalArgumentException,
            // caller interrupt, shutdown race, or Error) so future readers are never permanently gated.
            if (claimedProbe && !probeHandled) {
                releaseProbe();
            }
        }
    }

    private void releaseProbe() {
        // Because only the single thread holding claimedProbe == true may clear probeInFlight,
        // release it unconditionally even if an older concurrent failure advanced failureSequence.
        for (;;) {
            final CircuitBreakerState current = circuitBreaker.get();
            if (!current.probeInFlight) {
                return;
            }
            final CircuitBreakerState released = new CircuitBreakerState(current.failedCount, current.lastFailedTime, current.failureSequence, false);
            if (circuitBreaker.compareAndSet(current, released)) {
                return;
            }
        }
    }

    private CircuitBreakerState recordReadFailure(final boolean claimedProbe) {
        // Publish the new timestamp and capped count in one CAS update. Besides preventing
        // a torn state, this keeps the counter from overflowing after prolonged outages.
        // Sample the clock inside the update function so a delayed failure cannot overwrite
        // a newer failure's timestamp with an older one and prematurely end the retry delay.
        // A CAS retry after another update also samples the clock again.
        // Preserve probeInFlight unless this failing request is the active probe itself, so an
        // older pre-open request failing late cannot release another thread's half-open probe gate.
        return circuitBreaker.getAndUpdate(
                current -> new CircuitBreakerState(current.failedCount < maxFailuresBeforeCircuitOpen ? current.failedCount + 1 : current.failedCount,
                        System.nanoTime(), current.failureSequence + 1, !claimedProbe && current.probeInFlight));
    }

    private void logReadFailure(final Exception failure, final CircuitBreakerState previousState) {
        // Swallowed by design: the circuit breaker handles recovery, so callers see a cache
        // miss rather than an exception. Logged at debug with the post-failure count to aid
        // diagnosis without flooding logs while the circuit is open.
        if (logger.isDebugEnabled()) {
            // Compared before adding, so a count saturated at Integer.MAX_VALUE cannot overflow.
            final int postFailureCount = previousState.failedCount < maxFailuresBeforeCircuitOpen ? previousState.failedCount + 1
                    : maxFailuresBeforeCircuitOpen;
            logger.debug("Distributed cache read failed (treated as cache miss); consecutive failure count is ~" + postFailureCount, failure);
        }

        // Surface the closed->open transition once at WARN: while the circuit is open
        // every read returns null with only debug-level logging, so without this the
        // cache can be silently disabled in production.
        if (previousState.failedCount == maxFailuresBeforeCircuitOpen - 1 && logger.isWarnEnabled()) {
            final String suffix = retryDelayNanos > 0
                    ? "; reads will fail fast (returning null) until " + retryDelay + " ms have elapsed since the most recent failure"
                    : "; fail-fast is disabled (retryDelay is 0 ms), so subsequent reads will continue attempting the backend";
            logger.warn("Distributed cache circuit breaker opened after " + maxFailuresBeforeCircuitOpen + " consecutive read failure"
                    + (maxFailuresBeforeCircuitOpen == 1 ? "" : "s") + suffix);
        }
    }

    /**
     * Replaces the value and expiration for a key. Only {@code liveTime} is forwarded to
     * the client. Use {@link LocalCache} if entries must also expire after inactivity.
     * Writes proceed even with an open read circuit and leave its state unchanged.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.put("theme", "blue", 60_000, 5_000);   // sends a one-minute TTL and ignores the idle timeout
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @param value the value to cache (null handling depends on underlying cache client implementation)
     * @param liveTime the time-to-live in milliseconds (0 or negative for no expiration)
     * @param maxIdleTime ignored because the distributed client API supports only time-to-live
     * @return {@code true} if the operation was successful, {@code false} otherwise (as reported
     *         by the underlying cache client)
     * @throws IllegalStateException if the cache has been closed, or if the underlying client rejects the
     *         operation due to its state (for example, {@link SpyMemcached} when disconnected, when its
     *         operation queue cannot accept the request, or when Memcached sends an unexpected reply)
     * @throws IllegalArgumentException if the key is null, its string representation or the generated key
     *         is null or contains an unpaired UTF-16 surrogate, if the underlying client rejects the generated
     *         cache key (e.g. it exceeds Memcached's 250-byte key limit after prefixing and Base64
     *         expansion), if the underlying client rejects {@code value} (the bundled {@code SpyMemcached}
     *         client rejects a {@code null} value while spymemcached's stock {@code SerializingTranscoder} is
     *         active, and an encoded value larger than the transcoder's maximum item size), or if
     *         {@code liveTime} is too large for the underlying client's expiration
     *         encoding (the bundled {@code SpyMemcached} client rejects a {@code liveTime} whose absolute
     *         expiration would exceed epoch second {@code 2^31-1} / January 2038, as well as any
     *         {@code liveTime} exceeding {@link Integer#MAX_VALUE} seconds / ~68 years)
     * @throws UnsupportedOperationException if the underlying client implements neither
     *         {@link DistributedCacheClient#put(String, Object, long)} nor its deprecated {@code set} alias
     * @throws RuntimeException if converting {@code key} to a string or an overridden {@code generateKey}
     *         fails, or if the underlying client fails (for example, a network error, timeout, interruption,
     *         cancellation, encoding failure, or server rejection of {@code liveTime} — the bundled Redis
     *         clients pass the millisecond {@code liveTime} directly to Redis, which may reject an extreme
     *         value that cannot be represented as an absolute expiration)
     * @throws StackOverflowError if a Kryo-backed client (such as {@link JRedis}, {@link JRedisCluster},
     *         or {@link SpyMemcached} using {@link KryoTranscoder}) attempts to serialize a cyclic
     *         collection, map, or object array in {@code value}
     * @see #generateKey(Object)
     * @see DistributedCacheClient#put(String, Object, long)
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException, RuntimeException, StackOverflowError {
        openClient();

        final String cacheKey = checkedGeneratedKey(key);
        return openClient().put(cacheKey, value, liveTime);
    }

    /**
     * Invalidates a single key. A missing entry is harmless. The client's deletion result
     * is discarded and any exception propagates without affecting the read circuit.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.remove("theme");   // invalidates only the generated key, even with an open read circuit
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @throws IllegalStateException if the cache has been closed, or if the underlying client rejects the
     *         operation due to its state (for example, {@link SpyMemcached} when disconnected, when its
     *         operation queue cannot accept the request, or when Memcached sends an unexpected reply)
     * @throws IllegalArgumentException if the key is null, its string representation or the generated key
     *         is null or contains an unpaired UTF-16 surrogate, or the underlying client rejects the
     *         generated key (for example, because it exceeds Memcached's key-length limit)
     * @throws UnsupportedOperationException if the underlying client implements neither
     *         {@link DistributedCacheClient#remove(String)} nor its deprecated {@code delete} alias
     * @throws RuntimeException if converting {@code key} to a string or an overridden {@code generateKey}
     *         fails, or if the underlying client's removal operation fails (for example, a network error,
     *         timeout, cancellation, interruption, or server error)
     * @see #clear()
     * @see #generateKey(Object)
     * @see DistributedCacheClient#remove(String)
     */
    @Override
    public void remove(final K key) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException, RuntimeException {
        openClient();

        final String cacheKey = checkedGeneratedKey(key);
        openClient().remove(cacheKey);
    }

    /**
     * Performs a full read and tests for a non-null value. This also returns {@code false}
     * for a suppressed failure, an open circuit, or a cached null. If the value is needed,
     * call {@link #getOrNull(Object)} once to avoid a second network request.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // With a Redis client that stores null as an empty payload
     * cache.put("theme", null);     // stores an entry
     * cache.containsKey("theme");   // returns false because the decoded value is null
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @return {@code true} if the key exists and has a non-null value, {@code false} otherwise,
     *         on error, or when circuit breaker is open
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if the key or its string representation is invalid, as described
     *         by {@link #getOrNull(Object)}
     * @throws RuntimeException if converting {@code key} to a string or an overridden {@code generateKey}
     *         fails before the backend read, as described by {@link #getOrNull(Object)}
     * @see #getOrNull(Object)
     */
    @Override
    public boolean containsKey(final K key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return getOrNull(key) != null;
    }

    /**
     * Key enumeration is unsupported. The client API cannot list keys in a single
     * wrapper's namespace.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.keySet();   // throws UnsupportedOperationException even with a key prefix
     * }</pre>
     *
     * @return this method never returns normally; it always throws
     * @throws UnsupportedOperationException always thrown for distributed caches
     * @see #size()
     * @see #containsKey(Object)
     */
    @UnsupportedOperation
    @Override
    public Set<K> keySet() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("keySet() is not supported by DistributedCache");
    }

    /**
     * Entry counting is unsupported. A server-wide count would include other namespaces
     * and cannot be obtained consistently across all supported backends.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.size();   // throws UnsupportedOperationException even on an empty server
     * }</pre>
     *
     * @return this method never returns normally; it always throws
     * @throws UnsupportedOperationException always thrown for distributed caches
     * @see #keySet()
     * @see #containsKey(Object)
     */
    @UnsupportedOperation
    @Override
    public int size() throws UnsupportedOperationException {
        throw new UnsupportedOperationException("size() is not supported by DistributedCache");
    }

    /**
     * Delegates to {@link DistributedCacheClient#flushAll()}. <b>The key prefix does not
     * limit this operation.</b> With bundled clients this affects every configured Memcached
     * server, every database on each standalone Redis shard, or every Redis Cluster primary.
     * Some servers may already have cleared their data when another one fails. To invalidate
     * specific entries on a shared backend use {@link #remove(Object)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use a dedicated test backend. A prefix does not restrict the flush.
     * testCache.clear();   // requests a server-wide flush
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed, if a Memcached server reports an
     *         unsuccessful flush, or if the underlying client cannot enqueue the flush (for example,
     *         {@link SpyMemcached} when its queue stays full or the calling thread is interrupted)
     * @throws UnsupportedOperationException if the underlying client does not support {@code flushAll}
     *         (the {@link AbstractDistributedCacheClient} base class throws this by default)
     * @throws RuntimeException if the underlying flush fails (for example, a network error, timeout,
     *         cancellation, interruption, or server rejection; propagated from the underlying cache client)
     * @see DistributedCacheClient#flushAll()
     * @see #remove(Object)
     */
    @Override
    public void clear() throws IllegalStateException, UnsupportedOperationException, RuntimeException {
        openClient().flushAll();
    }

    /**
     * Permanently closes this wrapper and disconnects its client without flushing server data.
     * The first call marks the cache closed before starting the disconnect. A concurrent or
     * reentrant close returns immediately, including while the disconnect is still running.
     * Shutdown exceptions are logged. Shutdown preserves the caller's interrupt status and
     * restores it if the client throws an {@link InterruptedException} directly. An {@link Error}
     * propagates, leaving this cache closed.
     *
     * <p>Supported data operations and property mutations via {@link #setProperty(String, Object)}
     * or {@link #removeProperty(String)} started after shutdown throw {@link IllegalStateException}.
     * Direct mutation through {@link #getProperties()} bypasses this check. Asynchronous operations
     * perform this check in the task. Property reads remain available. {@link #keySet()} and {@link #size()} always throw
     * {@link UnsupportedOperationException}. An operation already in progress can race with
     * the client disconnect.
     *
     * <p>Close the wrapper during application shutdown. In particular, the bundled
     * {@link SpyMemcached} uses a non-daemon I/O thread that can otherwise keep the JVM alive.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.close();          // disconnects the client and leaves remote entries in place
     * cache.getOrNull("k");   // throws IllegalStateException
     * }</pre>
     *
     * @throws Error if the underlying client's {@link DistributedCacheClient#disconnect()} throws an {@link Error}
     * @see DistributedCacheClient#disconnect()
     * @see #isClosed()
     * @see #assertNotClosed()
     */
    @Override
    public void close() throws Error {
        // Detach exactly once without taking the public monitor. A client can wait
        // for a completion callback that calls close() again on another thread.
        final DistributedCacheClient<?> currentClient = (DistributedCacheClient<?>) CLIENT.getAndSet(this, null);
        if (currentClient == null) {
            return;
        }

        final boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            currentClient.disconnect();
        } catch (final Exception e) {
            // The cache remains closed. Reporting also restores any interrupt raised during disconnect.
            AbstractDistributedCacheClient.warnOnFailure(logger, "Failed to disconnect distributed cache client " + currentClient.getClass().getName()
                    + "; this cache is closed but client resources may remain allocated", e);
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Reports whether shutdown has begun. A true result can precede completion of
     * {@link DistributedCacheClient#disconnect()}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.close();      // starts permanent shutdown
     * cache.isClosed();   // returns true even if the client failed to disconnect
     * }</pre>
     *
     * @return {@code true} if {@link #close()} has been called, {@code false} otherwise
     * @see #close()
     */
    @Override
    public boolean isClosed() {
        return client == null;
    }

    /**
     * Converts the key to a stable string with {@link N#stringOf(Object)}, or uses the key
     * directly if already a string. Keys with the same text address the same entry, even
     * when their Java types differ. For example, integer {@code 123} and string {@code "123"}
     * both produce {@code "MTIz"} before prefixing. The text can also be less precise than the
     * key. A {@link java.util.Date} keeps only whole seconds and a {@link java.sql.Timestamp} only
     * milliseconds, so unequal keys can read and overwrite the same entry. Use a string or
     * number that identifies such a key completely.
     *
     * <p>The UTF-8 bytes of each non-empty key become standard padded Base64. Each started
     * group of three bytes needs four characters. Memcached's 250-byte limit therefore allows
     * up to 186 UTF-8 bytes without a prefix. Backend limits are enforced by the client.
     * An empty string uses {@value #EMPTY_KEY_MARKER}, which cannot occur in standard Base64.
     * The prefix is prepended verbatim.
     *
     * <p>Overrides must return a non-null key that can be encoded as UTF-8. Data operations
     * check string inputs before calling an override and validate its result even when the
     * read circuit is open. An override that accepts other key types is responsible for
     * validating its own conversion of those keys.
     *
     * @param key the original key, must not be null
     * @return the prefixed and Base64-encoded cache key suitable for distributed cache systems; an
     *         empty encoded key part is represented by {@value #EMPTY_KEY_MARKER}
     * @throws IllegalArgumentException if key is null, or if its string representation
     *         (the key itself for a String key, otherwise {@link N#stringOf(Object)}) is null or contains
     *         an unpaired UTF-16 surrogate
     * @throws RuntimeException if converting a non-string {@code key} with {@link N#stringOf(Object)} fails
     * @see Strings#base64Encode(byte[])
     * @see N#stringOf(Object)
     */
    protected String generateKey(final K key) throws IllegalArgumentException, RuntimeException {
        return encodeValidatedKey(toValidatedKeyString(key));
    }

    private String checkedGeneratedKey(final K key) {
        if (getClass() == DistributedCache.class) {
            return generateKey(key);
        }

        // Check both sides of an override. Converting malformed UTF-16 to bytes can
        // silently replace it with '?', so checking the generated key alone is too late.
        if (key instanceof final String text) {
            AbstractDistributedCacheClient.checkUtf8Key(text);
        } else {
            N.checkArgNotNull(key, cs.key);
        }
        final String generated = generateKey(key);
        AbstractDistributedCacheClient.checkUtf8Key(generated);
        return generated;
    }

    private String toValidatedKeyString(final K key) {
        N.checkArgNotNull(key, cs.key);

        // Fast path for String keys: skip N.stringOf (which may do reflection/formatting
        // for arbitrary types) when the key is already a String.
        final String keyStr = (key instanceof final String s) ? s : N.stringOf(key);
        if (keyStr == null) {
            throw new IllegalArgumentException("Key string representation cannot be null");
        }

        AbstractDistributedCacheClient.checkUtf8Key(keyStr);
        return keyStr;
    }

    private String encodeValidatedKey(final String keyStr) {
        if (keyStr.isEmpty()) {
            return emptyCacheKey;
        }

        // The JDK encoder (and String.getBytes(UTF_8)) are intrinsified; a hand-written table loop
        // measured several times slower for typical and long keys.
        final String base64Key = Strings.base64Encode(keyStr.getBytes(Charsets.UTF_8));

        return keyPrefix.isEmpty() ? base64Key : keyPrefix + base64Key;
    }

    /**
     * Rejects a data operation after shutdown has begun.
     *
     * @throws IllegalStateException if the cache has been closed (i.e., {@link #close()} has been called)
     * @see #isClosed()
     * @see #close()
     */
    protected void assertNotClosed() throws IllegalStateException {
        if (client == null) {
            throw new IllegalStateException("This cache has been closed");
        }
    }

    private DistributedCacheClient<V> openClient() {
        // Preserve subclass checks, then validate and use the same snapshot. A callback
        // or concurrent close can detach the client during the overridable check.
        if (getClass() != DistributedCache.class) {
            assertNotClosed();
        }
        final DistributedCacheClient<V> current = client;
        if (current == null) {
            throw new IllegalStateException("This cache has been closed");
        }
        return current;
    }

    /** Removes only the failures that this read observed when it passed the circuit check. */
    private static CircuitBreakerState stateAfterSuccess(final CircuitBreakerState current, final long sequenceAtStart, final boolean claimedProbe) {
        final boolean nextProbeInFlight = !claimedProbe && current.probeInFlight;

        if (current.failedCount == 0) {
            return nextProbeInFlight == current.probeInFlight ? current : new CircuitBreakerState(0, 0L, current.failureSequence, false);
        }

        // The sequence advances even at the count limit and survives a reset. This distinguishes
        // several failures published during a slow read, even when they share the same clock tick.
        final long newerFailures = current.failureSequence - sequenceAtStart;
        if (newerFailures == 0) {
            return new CircuitBreakerState(0, 0L, current.failureSequence, nextProbeInFlight);
        }

        // Another success may have already cleared part of this newer run. Never restore those failures.
        if (Long.compareUnsigned(newerFailures, current.failedCount) >= 0) {
            return nextProbeInFlight == current.probeInFlight ? current
                    : new CircuitBreakerState(current.failedCount, current.lastFailedTime, current.failureSequence, false);
        }

        return new CircuitBreakerState((int) newerFailures, current.lastFailedTime, current.failureSequence, nextProbeInFlight);
    }

    /**
     * Whether {@code e} was caused by the calling thread's own interrupt rather than by the backend:
     * the interrupt status must still be set and the failure graph must carry interrupt evidence.
     * {@link SocketTimeoutException} extends {@link InterruptedIOException} but reports an
     * unresponsive server, so it does not qualify.
     */
    private static boolean isCausedByCallerInterrupt(final Throwable e) {
        // A single-key read has no broadcast replies. A failed Jedis connection attempt can
        // still carry the only evidence of interruption in a suppressed exception.
        return Thread.currentThread().isInterrupted() && AbstractDistributedCacheClient.containsFailure(e, DistributedCache::isInterruptEvidence, null);
    }

    private static boolean isInterruptEvidence(final Throwable t) {
        return t instanceof InterruptedException || t instanceof ClosedByInterruptException
                || (t instanceof InterruptedIOException && !(t instanceof SocketTimeoutException)) || isSocketClosedByInterrupt(t);
    }

    /**
     * When an interrupt ends a virtual thread's blocking {@code java.net.Socket} read, write, or
     * connect, the JDK closes the socket and throws {@code SocketException("Closed by interrupt")}
     * in place of the {@code InterruptedIOException}, without a cause. Jedis wraps a failed read or
     * write in a {@code JedisConnectionException} (as its cause).
     */
    private static boolean isSocketClosedByInterrupt(final Throwable t) {
        return t instanceof SocketException && SOCKET_CLOSED_BY_INTERRUPT_MESSAGE.equals(t.getMessage());
    }

    /** A zero count means healthy. The sequence advances even when the count has saturated. */
    private record CircuitBreakerState(int failedCount, long lastFailedTime, long failureSequence, boolean probeInFlight) {
    }
}
