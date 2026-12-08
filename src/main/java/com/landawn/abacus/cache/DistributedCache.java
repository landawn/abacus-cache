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
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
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
 * A wrapper cache implementation that provides a standardized Cache interface for distributed cache clients.
 * This class adds key prefixing, error handling with circuit breaker pattern, and adapts distributed cache
 * client operations to the standard Cache interface. It's designed to work with any
 * DistributedCacheClient implementation like Memcached or Redis.
 *
 * <p><b>Key Features:</b>
 * <ul>
 * <li>Automatic key prefixing for namespace isolation</li>
 * <li>Base64 encoding of keys for compatibility with cache systems that restrict key characters</li>
 * <li>Circuit breaker pattern on read operations to protect against cascading failures</li>
 * <li>Transparent error recovery via a configurable fail-fast window after repeated failures</li>
 * <li>Adapts the TTL+idle Cache interface to the TTL-only model used by most distributed caches ({@code maxIdleTime} is ignored);
 *     the two-argument {@link #put(Object, Object)} stores with the framework default TTL,
 *     {@link Cache#DEFAULT_LIVE_TIME} (3 hours)</li>
 * </ul>
 *
 * <p><b>Thread Safety:</b>
 * This class is thread-safe. The circuit breaker state (failure counter and last failure time)
 * is published as one immutable value through an atomic reference, and the close operation is
 * synchronized. Multiple threads can safely perform concurrent cache operations.
 *
 * <p><b>Construction:</b> Constructors are {@code protected}; obtain instances through
 * {@link CacheFactory#createDistributedCache(DistributedCacheClient, String, int, long)} and its overloads.
 * A wrapper takes ownership of the supplied client: {@link #close()} disconnects it. Do not reuse
 * that client afterward or share it among wrappers whose lifecycles are managed independently.
 * Ownership passes only when construction succeeds: a constructor that rejects its arguments leaves
 * the client connected and in the caller's hands.
 * Both the wrapper and its client are intended to be long-lived, application-scoped objects. Closing
 * is an optional terminal application/component lifecycle action, not routine per-operation cleanup.
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // Create once during application setup and share across requests/threads.
 * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
 * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(
 *     client,
 *     "myapp:",           // key prefix for namespace isolation
 *     100,                // max consecutive failures before circuit opens
 *     1000                // retry delay in ms after circuit opens
 * );
 *
 * // Basic operations
 * User user = new User("John");
 * cache.put("user:123", user, 3600000, 0);   // 1 hour TTL, maxIdleTime ignored
 * User cached = cache.getOrNull("user:123");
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

    private final DistributedCacheClient<V> client;

    private final String keyPrefix;

    // Precomputed once: keyPrefix is normalized to Strings.EMPTY in the constructor, so the
    // empty-vs-prefixed branch in key generation is fixed for the instance's lifetime.
    private final boolean hasKeyPrefix;

    private final String emptyCacheKey;

    private final int maxFailuresBeforeCircuitOpen;

    private final long retryDelay;

    // Base64 of an empty byte sequence is the empty string, which is not a legal Memcached key.
    // '-' is outside the standard Base64 alphabet, so it cannot collide with any non-empty encoded key.
    private static final String EMPTY_KEY_MARKER = "-";

    // The exact message of the SocketException that java.net.Socket throws (JDK 21+) when an
    // interrupt closes a virtual thread's blocking socket; see isSocketClosedByInterrupt.
    private static final String SOCKET_CLOSED_BY_INTERRUPT_MESSAGE = "Closed by interrupt";

    // Precomputed from retryDelay; TimeUnit.toNanos saturates at Long.MAX_VALUE for huge delays.
    private final long retryDelayNanos;

    /** Initial, closed state shared by resets (the record is immutable). */
    private static final CircuitBreakerState CLOSED_CIRCUIT = new CircuitBreakerState(0, 0L, false);

    /**
     * The failure count, timestamp, and recorded-failure marker form one logical value and therefore
     * must be published atomically. Keeping the count and timestamp in separate atomics allowed this
     * interleaving:
     * <ol>
     * <li>a successful read reset the count;</li>
     * <li>a concurrent failed read published its timestamp;</li>
     * <li>the successful read then cleared that timestamp;</li>
     * <li>the failed read incremented the count.</li>
     * </ol>
     * The resulting state (positive count, "never failed" timestamp) silently disabled the open
     * circuit until another failure repaired it. One immutable state value in an atomic reference makes
     * every observed state coherent without adding locking to the steady-state successful-read path.
     */
    private final AtomicReference<CircuitBreakerState> circuitBreaker = new AtomicReference<>(CLOSED_CIRCUIT);

    private volatile boolean isClosed = false;

    /**
     * Creates a DistributedCache with default retry configuration.
     * Uses an empty key prefix and default circuit breaker parameters
     * ({@link #DEFAULT_MAX_FAILURES_BEFORE_CIRCUIT_OPEN} consecutive failures, {@link #DEFAULT_RETRY_DELAY} ms retry delay).
     *
     * <p>This constructor is {@code protected}; external callers should obtain instances
     * via {@link CacheFactory#createDistributedCache(DistributedCacheClient)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client);
     *
     * // Cache operations will use circuit breaker protection
     * cache.put("key", new User("John"), 3600000, 0);
     * User user = cache.getOrNull("key");
     * // Retain and share cache; optionally close it during application shutdown.
     * }</pre>
     *
     * @param client the distributed cache client to wrap (must not be {@code null})
     * @throws IllegalArgumentException if {@code client} is {@code null}
     */
    protected DistributedCache(final DistributedCacheClient<V> client) throws IllegalArgumentException {
        this(client, Strings.EMPTY, DEFAULT_MAX_FAILURES_BEFORE_CIRCUIT_OPEN, DEFAULT_RETRY_DELAY);
    }

    /**
     * Creates a DistributedCache with a key prefix and default circuit breaker configuration.
     * All keys will be prefixed for namespace isolation. Uses default circuit breaker parameters
     * ({@link #DEFAULT_MAX_FAILURES_BEFORE_CIRCUIT_OPEN} consecutive failures, {@link #DEFAULT_RETRY_DELAY} ms retry delay).
     *
     * <p>This constructor is {@code protected}; external callers should obtain instances
     * via {@link CacheFactory#createDistributedCache(DistributedCacheClient, String)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // All keys will be prefixed with "myapp:" and Base64 encoded
     * cache.put("user:123", new User("John"), 3600000, 0);
     * // Actual cache key: "myapp:" + Base64("user:123")
     * // Retain and share cache; optionally close it during application shutdown.
     * }</pre>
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
     * Creates a DistributedCache with full configuration including circuit breaker parameters.
     * This is the most flexible constructor allowing full control over key prefixing and
     * circuit breaker behavior. Use this constructor when you need fine-grained control over
     * error handling and retry logic.
     *
     * <p><b>Circuit Breaker Parameters:</b>
     * <ul>
     * <li>{@code maxFailuresBeforeCircuitOpen}: Number of consecutive failures before the circuit opens
     *     ({@code 0} means the first recorded failure)</li>
     * <li>{@code retryDelay}: Milliseconds an open circuit fails fast, measured from the most recent recorded failure</li>
     * </ul>
     *
     * <p>This constructor is {@code protected}; external callers should obtain instances
     * via {@link CacheFactory#createDistributedCache(DistributedCacheClient, String, int, long)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // More aggressive circuit breaker (opens faster, retries sooner)
     * DistributedCacheClient<User> aggressiveClient = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> aggressiveCache = CacheFactory.createDistributedCache(
     *     aggressiveClient,
     *     "myapp:",  // key prefix for namespace isolation
     *     10,        // open circuit after just 10 consecutive failures
     *     500        // retry after 500ms
     * );
     * // Retain aggressiveCache as an application-scoped cache.
     *
     * // More tolerant circuit breaker (slower to open, longer retry delay)
     * DistributedCacheClient<User> tolerantClient = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> tolerantCache = CacheFactory.createDistributedCache(
     *     tolerantClient,
     *     "myapp:",
     *     200,       // allow up to 200 consecutive failures
     *     5000       // wait 5 seconds before retry
     * );
     * // Retain tolerantCache as an application-scoped cache.
     * }</pre>
     *
     * @param client the distributed cache client to wrap (must not be {@code null})
     * @param keyPrefix the key prefix to prepend to all keys (may be empty string or {@code null} for no prefix).
     *        The prefix is prepended verbatim (only the key part is Base64-encoded), so it must consist of
     *        printable ASCII characters without spaces or control characters. Including at least one character
     *        outside the Base64 alphabet (such as {@code ':'}) is recommended: it guarantees prefixed and
     *        unprefixed namespaces can never collide
     * @param maxFailuresBeforeCircuitOpen the number of consecutive recorded read failures that opens the circuit
     *        breaker (must be non-negative): the failure that brings the count to this value opens it.
     *        {@code 0} behaves exactly like {@code 1} (only the internal failure counter, which stays at 0,
     *        differs): every recorded failure opens the circuit for {@code retryDelay} ms, and the
     *        closed-to-open WARN is logged for the first failure recorded after construction or after a
     *        successful read that cleared every recorded failure
     * @param retryDelay delay in milliseconds, measured from the most recent recorded failure, before an open circuit
     *        lets reads attempt the backend again (must be non-negative);
     *        {@code 0} disables fail-fast entirely, so every read attempts the backend (failures are still counted)
     * @throws IllegalArgumentException if {@code client} is {@code null}, {@code keyPrefix} contains a
     *         non-printable-ASCII character, a space, or a control character, {@code maxFailuresBeforeCircuitOpen}
     *         is negative, or {@code retryDelay} is negative
     */
    protected DistributedCache(final DistributedCacheClient<V> client, final String keyPrefix, final int maxFailuresBeforeCircuitOpen, final long retryDelay)
            throws IllegalArgumentException {
        N.checkArgNotNull(client, cs.client);

        final String normalizedKeyPrefix = checkKeyPrefix(keyPrefix);

        N.checkArgNotNegative(maxFailuresBeforeCircuitOpen, cs.maxFailuresBeforeCircuitOpen);
        N.checkArgNotNegative(retryDelay, cs.retryDelay);

        this.keyPrefix = normalizedKeyPrefix;
        final boolean hasPrefix = Strings.isNotEmpty(this.keyPrefix);
        this.hasKeyPrefix = hasPrefix;
        this.emptyCacheKey = hasPrefix ? (this.keyPrefix + EMPTY_KEY_MARKER) : EMPTY_KEY_MARKER;
        this.client = client;
        this.maxFailuresBeforeCircuitOpen = maxFailuresBeforeCircuitOpen;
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
     * Retrieves a value from the distributed cache by its key.
     * This method implements circuit breaker pattern to protect against cascading failures
     * when the distributed cache becomes unavailable. Keys are automatically prefixed and
     * Base64 encoded for compatibility with distributed cache systems that have key format restrictions.
     *
     * <p><b>&#9888;&#65039; Failure-as-miss behavior:</b> an open circuit or a non-validation backend read
     * failure returns {@code null}, indistinguishable from an absent/expired entry. Callers that
     * require availability diagnostics must monitor the breaker warning and backend health separately.
     *
     * <p><b>Circuit Breaker Behavior:</b>
     * The circuit breaker has two effective states (there is no canonical "half-open" single-probe gate):
     * <ul>
     * <li><b>Closed (Normal):</b> Operations proceed normally. Each failure increments the counter
     *     and updates the last-failure timestamp; each success resets both, except for failures recorded
     *     while that successful read was in flight (see State Transitions below).</li>
     * <li><b>Open (Failing Fast):</b> When at least one failure has been recorded, the recorded failure count is at least
     *     {@code maxFailuresBeforeCircuitOpen}, AND the time since the last failure is less than {@code retryDelay}
     *     milliseconds (so a {@code retryDelay} of {@code 0} never fails fast), this method returns
     *     {@code null} immediately without attempting cache access. Once the retry window elapses, ALL
     *     subsequent reads attempt the cache again — there is no single-probe restriction, so a
     *     still-unavailable cache may briefly cause a burst of failures before re-opening the circuit.</li>
     * </ul>
     *
     * <p><b>State Transitions:</b>
     * <ul>
     * <li>Successful operation: Atomically resets the failure count to 0 and clears the recorded-failure marker
     *     (closes circuit), unless concurrent reads recorded failures after this read's request started. Such a
     *     failure may be newer than the response, so it is never erased: if no failure was recorded when the
     *     request started, the success leaves every failure recorded meanwhile untouched (the count, too, so
     *     a circuit those failures opened stays open); otherwise the most recent such failure is kept, with
     *     its timestamp, as a run of one consecutive failure, while the failures counted before the request
     *     are discarded</li>
     * <li>Failed operation: Atomically increments the failure count (capped at the threshold) and records the failure
     *     time using a monotonic clock ({@code System.nanoTime()}), so wall-clock adjustments cannot affect the window</li>
     * <li>Local key conversion/validation runs before the circuit check, so an invalid application key
     *     is rejected consistently even while the circuit is open.</li>
     * <li>All exceptions from the underlying cache client are caught and treated as failures, except
     *     {@link IllegalArgumentException} (a deterministic client-side validation error, e.g. an over-long
     *     generated key), which is rethrown without touching the breaker state, and a failure caused by the
     *     caller's own interrupt (an interrupted caller says nothing about backend availability; the bundled
     *     {@code SpyMemcached} client refuses every operation from such a thread), which is reported as a
     *     miss ({@code null}) without touching the breaker state and with the interrupt status preserved.
     *     A failure counts as interrupt-caused only while the calling thread's interrupt status is still set
     *     <i>and</i> its causes or suppressed exceptions (searched transitively: Jedis reports a failed
     *     connect attempt, and a Redis Cluster's random-node fallback reports each node's failed pool wait,
     *     only as suppressed exceptions) include an {@link InterruptedException},
     *     {@link java.nio.channels.ClosedByInterruptException}, an {@link java.io.InterruptedIOException}
     *     other than {@link java.net.SocketTimeoutException} (a socket timeout is a backend failure), or the
     *     {@link java.net.SocketException} with the message {@code "Closed by interrupt"} that
     *     {@link java.net.Socket} throws when an interrupt closes a virtual thread's blocking socket (as it
     *     does for a bundled Jedis client's read or connect on a virtual thread); any other failure on an
     *     interrupted thread is still counted. The bundled Jedis clients re-assert the interrupt status
     *     that Jedis clears when an interrupt ends its connection-pool wait, so such a failure qualifies
     *     as well. An {@link Error} thrown by the
     *     client is not caught: it propagates and leaves the breaker state unchanged</li>
     * <li>Only {@link IllegalArgumentException} is exempt among deterministic per-entry failures. A stored
     *     value the client cannot decode (for example, the bundled clients' {@code KryoException} for an
     *     {@code incr}/{@code decr} counter or a payload written by another client) or a Redis
     *     {@code WRONGTYPE} reply is counted like an outage, so a hot key that keeps failing this way can
     *     open the circuit for every key</li>
     * <li>A read that was already in flight when {@link #close()} began and then fails (typically
     *     because close disconnects the client) is reported as a miss without touching the breaker state</li>
     * <li>The closed-to-open transition is logged once at WARN level</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe. The failure counter and last-failure timestamp are stored in one
     * immutable state object and updated through an {@link AtomicReference}, preventing torn snapshots.
     *
     * <p><b>Key Processing:</b>
     * The key is normally transformed as follows: {@code key -> keyPrefix + Base64(UTF8(toString(key)))}.
     * The sole special case is an empty string representation: its empty Base64 result is replaced
     * with {@value #EMPTY_KEY_MARKER} so the generated key remains legal for Memcached.
     * Base64 encoding ensures compatibility with cache systems that restrict key characters
     * (e.g., spaces, special characters, Unicode).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:", 100, 1000);
     *
     * // Basic retrieval with null check
     * User user = cache.getOrNull("user:123");          // returns the cached User, or null on miss
     * if (user != null) {
     *     System.out.println("Found: " + user.getName());   // prints when present
     * } else {
     *     // Could be: not found, expired, evicted, circuit open, or network error
     *     System.out.println("Cache miss - loading from database");   // prints on null result
     *     user = loadFromDatabase("user:123");
     *     cache.put("user:123", user, 3600000, 0);      // returns true on successful store
     * }
     *
     * // Cache-aside pattern with circuit breaker protection
     * User getUser(String userId) {
     *     User user = cache.getOrNull("user:" + userId);   // returns cached value or null
     *     if (user == null) {
     *         // Fallback to database (could be cache miss or circuit breaker open)
     *         user = database.findUser(userId);
     *         if (user != null) {
     *             cache.put("user:" + userId, user, 3600000, 0);   // returns true; re-populates cache
     *         }
     *     }
     *     return user;
     * }
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @return the cached value, or {@code null} if not found, expired, evicted, circuit breaker is open, or on error
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if the key is null or its string representation is null or contains
     *         an unpaired UTF-16 surrogate (validated locally by the null check and
     *         {@link #generateKey(Object)} before the circuit breaker is consulted, so these are thrown even
     *         while the circuit is open), or if the request reaches the underlying client and the client rejects the
     *         generated cache key (e.g. it exceeds memcached's 250-character key limit after prefixing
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
        assertNotClosed();

        // Validate the key before consulting the breaker so an open circuit never hides a
        // deterministic local key-conversion failure. For the unsubclassed DistributedCache,
        // defer Base64/prefix encoding until the circuit allows a backend attempt so fail-fast
        // outage reads avoid per-call byte[]/String allocations.
        final boolean defaultKeyGeneration = getClass() == DistributedCache.class;
        final String validatedKeyStr;
        final String precomputedCacheKey;

        if (defaultKeyGeneration) {
            validatedKeyStr = toValidatedKeyString(key);
            precomputedCacheKey = null;
        } else {
            N.checkArgNotNull(key, cs.key);
            validatedKeyStr = null;
            precomputedCacheKey = generateKey(key);
        }

        // Read count + timestamp as one coherent snapshot. Elapsed time is measured with
        // System.nanoTime(), so wall-clock corrections cannot extend the fail-fast window.
        // Skip the clock read when retryDelay == 0 so fail-fast is strictly disabled.
        final CircuitBreakerState breakerSnapshot = circuitBreaker.get();

        if (retryDelayNanos > 0 && breakerSnapshot.hasFailure && breakerSnapshot.failedCount >= maxFailuresBeforeCircuitOpen
                && ((System.nanoTime() - breakerSnapshot.lastFailedTime) < retryDelayNanos)) {
            return null;
        }

        // A success is ordered against concurrent failures by when its REQUEST started, never by a
        // clock sample taken after the response: a reader preempted between its response and such a
        // sample would look newer than a failure recorded meanwhile and reset the circuit that failure
        // had just opened. With no failure recorded before the request, every failure seen afterwards
        // arrived during the request, so the success leaves them all alone. Otherwise stateAfterSuccess
        // compares against the request start: if every recorded failure is older, the circuit closes;
        // if any is newer, the state cannot tell how many are, so it keeps only the newest one as a run
        // of one (a deliberate lower bound - see that method for why erasing or keeping all would be
        // worse). The steady state (no failure recorded before or after) reads no clock.
        final boolean breakerClosedBeforeRequest = !breakerSnapshot.hasFailure;
        final long requestStartNanos = breakerClosedBeforeRequest ? 0L : System.nanoTime();

        final String cacheKey = defaultKeyGeneration ? encodeValidatedKey(validatedKeyStr) : precomputedCacheKey;
        final V result;

        try {
            result = client.get(cacheKey);
        } catch (final IllegalArgumentException e) {
            // A deterministic client-side validation error (e.g. the generated key exceeding
            // memcached's 250-character limit after prefixing and Base64 expansion) indicates a
            // bad key, not an unavailable cache. Rethrow instead of counting it toward the
            // availability breaker: a hot invalid key would otherwise open the circuit and blank
            // reads for ALL keys, with only debug-level evidence.
            throw e;
        } catch (final Exception e) {
            if (isCausedByCallerInterrupt(e)) {
                // The caller's own interrupt, not backend availability, explains this failure:
                // SpyMemcached, for example, refuses every operation from a thread whose interrupt
                // status is set before contacting the server. Counting it would let a single thread
                // that keeps its interrupt flag set open the circuit for ALL threads. Report a miss
                // without touching the breaker and leave the interrupt status set.
                // The flag alone is not evidence: a genuine backend failure on an interrupted thread
                // (e.g. a Redis connection error) carries no interrupt cause and is still counted.
                if (logger.isDebugEnabled()) {
                    logger.debug("Distributed cache read failed on an interrupted thread (treated as cache miss; not counted by the circuit breaker)", e);
                }

                return null;
            }

            if (isClosed) {
                // close() marks the cache closed before it disconnects the client, so a read still
                // in flight then typically fails because of that disconnect. The breaker no longer
                // matters (every later operation throws), and counting such failures could log a
                // spurious "circuit breaker opened" WARN during a normal shutdown.
                return null;
            }

            recordReadFailure(e);
            return null;
        }

        // Steady-state fast path: no atomic write when no failure was recorded before the request
        // (failures recorded while it was in flight are left alone) or none is recorded any more.
        if (!breakerClosedBeforeRequest && circuitBreaker.get() != CLOSED_CIRCUIT) {
            // Closes the circuit if every failure predates this request; otherwise keeps the newest
            // failure as a run of one (a lower bound; see stateAfterSuccess).
            circuitBreaker.getAndUpdate(current -> stateAfterSuccess(current, requestStartNanos));
        }

        return result;
    }

    private void recordReadFailure(final Exception failure) {
        // Publish the new timestamp and capped count in one CAS update. Besides preventing
        // a torn state, this keeps the counter from overflowing after prolonged outages.
        // Sample the clock inside the update function so a delayed failure cannot overwrite
        // a newer failure's timestamp with an older one and prematurely end the retry delay.
        // A CAS retry after another update also samples the clock again.
        final CircuitBreakerState previousState = circuitBreaker.getAndUpdate(current -> new CircuitBreakerState(
                current.failedCount < maxFailuresBeforeCircuitOpen ? current.failedCount + 1 : current.failedCount, System.nanoTime(), true));

        // Swallowed by design: the circuit breaker handles recovery, so callers see a cache
        // miss rather than an exception. Logged at debug with the post-failure count to aid
        // diagnosis without flooding logs while the circuit is open.
        if (logger.isDebugEnabled()) {
            // Compared before adding, so a count saturated at Integer.MAX_VALUE cannot overflow.
            final int postFailureCount = maxFailuresBeforeCircuitOpen == 0 ? 1
                    : previousState.failedCount < maxFailuresBeforeCircuitOpen ? previousState.failedCount + 1 : maxFailuresBeforeCircuitOpen;
            logger.debug("Distributed cache read failed (treated as cache miss); consecutive failure count is ~" + postFailureCount, failure);
        }

        // Surface the closed->open transition once at WARN: while the circuit is open
        // every read returns null with only debug-level logging, so without this the
        // cache can be silently disabled in production.
        final boolean circuitJustOpened = maxFailuresBeforeCircuitOpen == 0 ? !previousState.hasFailure
                : previousState.failedCount == maxFailuresBeforeCircuitOpen - 1;

        if (circuitJustOpened && logger.isWarnEnabled()) {
            final int effectiveFailureThreshold = Math.max(1, maxFailuresBeforeCircuitOpen);
            final String suffix = retryDelayNanos > 0
                    ? "; reads will fail fast (returning null) until " + retryDelay + " ms have elapsed since the most recent failure"
                    : "; fail-fast is disabled (retryDelay is 0 ms), so subsequent reads will continue attempting the backend";
            logger.warn("Distributed cache circuit breaker opened after " + effectiveFailureThreshold + " consecutive read failure"
                    + (effectiveFailureThreshold == 1 ? "" : "s") + suffix);
        }
    }

    /**
     * Stores a key-value pair in the distributed cache with custom expiration settings.
     * If the key already exists, its value and expiration time will be replaced.
     * Keys are automatically prefixed and Base64 encoded for compatibility.
     *
     * <p><b>&#9888;&#65039; maxIdleTime is ignored:</b>
     * Most distributed cache systems (Memcached, Redis) only support time-to-live (TTL) expiration
     * and do not track last access time. Therefore, the {@code maxIdleTime} parameter is
     * <b>ignored</b> by this implementation. Only the {@code liveTime} parameter affects expiration.
     * If you need idle timeout functionality, consider using {@link LocalCache} instead.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Overwrites existing entries with the same key</li>
     * <li>Resets TTL for existing entries</li>
     * <li>Only {@code liveTime} affects expiration ({@code maxIdleTime} is ignored)</li>
     * <li>Returns the underlying client's success result; network errors or timeouts typically
     *     propagate as a {@link RuntimeException} rather than returning {@code false}</li>
     * <li>Does not implement circuit breaker logic (unlike {@link #getOrNull(Object)})</li>
     * <li>Does not affect or reset the circuit breaker failure counter</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe and can be called concurrently from multiple threads.
     * The underlying distributed cache client handles thread-safe operations.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // Cache with 1 hour TTL (maxIdleTime ignored)
     * User user = new User("John");
     * boolean success = cache.put("user:123", user, 3600000, 0);   // returns true on success
     * if (success) {
     *     System.out.println("User cached successfully");   // prints when put returned true
     * } else {
     *     System.out.println("Failed to cache user (underlying client reported failure, e.g. cache full / write rejected)");   // prints when put returned false
     * }
     *
     * // 30 minute TTL; the 30 minute maxIdleTime argument is ignored
     * User guest = new User("Guest");
     * cache.put("user:guest", guest, 1800000, 1800000);   // returns true; idle time ignored
     *
     * // No expiration (permanent until manually deleted or evicted)
     * User admin = loadAdminUser();
     * cache.put("user:admin", admin, 0, 0);             // returns true; liveTime 0 = no expiration
     *
     * // Update existing cache entry with new TTL
     * User updated = cache.getOrNull("user:123");       // returns the previously cached User
     * if (updated != null) {
     *     updated.setLastLogin(System.currentTimeMillis());   // mutate the loaded value before re-caching
     *     cache.put("user:123", updated, 7200000, 0);   // returns true; overwrites with 2 hour TTL
     * }
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @param value the value to cache (null handling depends on underlying cache client implementation)
     * @param liveTime the time-to-live in milliseconds (0 or negative for no expiration)
     * @param maxIdleTime the maximum idle time in milliseconds (<b>IGNORED - not supported by distributed caches</b>)
     * @return {@code true} if the operation was successful, {@code false} otherwise (as reported
     *         by the underlying cache client)
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if the key is null, its string representation is null or contains an
     *         unpaired UTF-16 surrogate, if the underlying client rejects the generated
     *         cache key (e.g. it exceeds memcached's 250-character key limit after prefixing and Base64
     *         expansion), if the underlying client rejects {@code value} (the bundled {@code SpyMemcached}
     *         client rejects a {@code null} value while spymemcached's stock {@code SerializingTranscoder} is
     *         active, and an encoded value larger than the transcoder's maximum item size), or if
     *         {@code liveTime} is too large for the underlying client's expiration
     *         encoding (the bundled {@code SpyMemcached} client rejects a {@code liveTime} whose absolute
     *         expiration would exceed epoch second {@code 2^31-1} / January 2038, as well as any
     *         {@code liveTime} exceeding {@link Integer#MAX_VALUE} seconds / ~68 years)
     * @throws UnsupportedOperationException if the underlying client implements neither
     *         {@link DistributedCacheClient#put(String, Object, long)} nor its deprecated {@code set} alias
     * @throws RuntimeException if key conversion fails, if a network error or timeout occurs, if the underlying client cannot encode
     *         {@code value}, or if the server rejects {@code liveTime} (the bundled Redis clients pass the
     *         millisecond {@code liveTime} directly to Redis, which may reject an extreme value that cannot be
     *         represented as an absolute expiration); propagated from the underlying cache client
     * @throws StackOverflowError if a client using the bundled Kryo transcoder attempts to serialize
     *         a cyclic collection, map, or object array in {@code value}
     * @see #generateKey(Object)
     * @see DistributedCacheClient#put(String, Object, long)
     */
    @Override
    public boolean put(final K key, final V value, final long liveTime, final long maxIdleTime)
            throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException, RuntimeException, StackOverflowError {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);

        return client.put(generateKey(key), value, liveTime);
    }

    /**
     * Removes a key-value pair from the distributed cache.
     * This operation is idempotent - it succeeds whether the key exists or not.
     * Keys are automatically prefixed and Base64 encoded before deletion.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Removes the entry if the key exists</li>
     * <li>Silently succeeds if the key does not exist (no error)</li>
     * <li>Returns void (does not indicate success/failure or key existence)</li>
     * <li>Safe to call multiple times with the same key (idempotent)</li>
     * <li>Network errors or timeouts typically propagate as a {@link RuntimeException} from the underlying client</li>
     * <li>Does not implement circuit breaker logic</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe and can be called concurrently from multiple threads.
     * However, in a distributed environment, concurrent removes from different clients
     * may race, which is inherent to distributed systems.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // Basic removal
     * cache.remove("user:123");   // removes if present, no-op if absent; returns void
     *
     * // Safe to call multiple times (idempotent)
     * cache.remove("user:123");   // removes the entry
     * cache.remove("user:123");   // no-op; no exception thrown
     *
     * // Cache invalidation on update (write-through pattern)
     * void updateUser(User user) {
     *     database.save(user);                    // persist the authoritative copy first
     *     cache.remove("user:" + user.getId());   // invalidates cache; returns void
     * }
     *
     * // Batch removal
     * List<String> userIds = Arrays.asList("123", "456", "789");
     * userIds.forEach(id -> cache.remove("user:" + id));   // removes each key in turn
     *
     * // Remove on business logic event
     * void logoutUser(String sessionId) {
     *     cache.remove("session:" + sessionId);   // evicts the session entry; returns void
     *     database.updateLastLogout(sessionId);   // record the logout in the backing store
     * }
     * }</pre>
     *
     * @param key the cache key, must not be {@code null}
     * @throws IllegalStateException if the cache has been closed
     * @throws IllegalArgumentException if the key is null, its string representation is null or contains an
     *         unpaired UTF-16 surrogate, or the underlying client rejects the
     *         generated key (for example, because it exceeds Memcached's key-length limit)
     * @throws UnsupportedOperationException if the underlying client implements neither
     *         {@link DistributedCacheClient#remove(String)} nor its deprecated {@code delete} alias
     * @throws RuntimeException if key conversion fails, or if the underlying client's removal operation fails
     *         because of a network error or timeout
     * @see #clear()
     * @see #generateKey(Object)
     * @see DistributedCacheClient#remove(String)
     */
    @Override
    public void remove(final K key) throws IllegalStateException, IllegalArgumentException, UnsupportedOperationException, RuntimeException {
        assertNotClosed();

        N.checkArgNotNull(key, cs.key);

        client.remove(generateKey(key));
    }

    /**
     * Checks if the cache contains a specific key with a non-null value.
     * This is implemented by attempting to retrieve the value using {@link #getOrNull(Object)},
     * so it inherits all the same behaviors including circuit breaker logic, key transformation,
     * and error handling.
     *
     * <p><b>Implementation Note:</b>
     * This method calls {@code getOrNull(key) != null}, which means it:
     * <ul>
     * <li>Performs a full GET operation (not a lightweight existence check)</li>
     * <li>May return {@code false} if circuit breaker is open</li>
     * <li>May return {@code false} on network errors (exceptions are caught)</li>
     * <li>Returns {@code false} for expired entries</li>
     * <li>Returns {@code false} if the cached value is null</li>
     * <li>Subject to circuit breaker state (same as {@link #getOrNull(Object)})</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe and inherits the thread-safety guarantees of {@link #getOrNull(Object)}.
     *
     * <p><b>Performance Consideration:</b>
     * Since this method performs a full GET operation, if you need the value afterward,
     * it's more efficient to call {@link #getOrNull(Object)} directly and check for null
     * rather than calling {@code containsKey()} followed by {@code getOrNull()}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // Basic existence check
     * if (cache.containsKey("user:123")) {              // returns true only if value present and non-null
     *     System.out.println("User exists in cache");   // prints when containsKey returned true
     * } else {
     *     System.out.println("User not in cache (or circuit breaker open)");   // prints when containsKey returned false
     * }
     *
     * // Conditional caching
     * if (!cache.containsKey("user:admin")) {           // returns false when absent
     *     User admin = loadAdminUser();
     *     cache.put("user:admin", admin, 0, 0);         // returns true; populates the missing entry
     * }
     *
     * // INEFFICIENT - performs GET twice:
     * if (cache.containsKey("user:123")) {              // first GET (returns true)
     *     User user = cache.getOrNull("user:123");      // second GET operation!
     *     processUser(user);                            // consume the fetched value
     * }
     *
     * // EFFICIENT - performs GET once:
     * User user = cache.getOrNull("user:123");          // single GET; returns value or null
     * if (user != null) {
     *     processUser(user);                            // consume the fetched value
     * }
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
     * Returns the set of keys in the cache.
     * This operation is <b>not supported</b> for distributed caches due to
     * performance and consistency concerns in distributed systems.
     *
     * <p><b>Rationale for not supporting this operation:</b>
     * <ul>
     * <li>Distributed caches like Memcached and Redis do not efficiently support key enumeration</li>
     * <li>Retrieving all keys would require scanning entire cache servers, causing severe performance degradation</li>
     * <li>The result would be inconsistent across concurrent operations in distributed environments</li>
     * <li>Key prefixing and Base64 encoding makes key filtering complex and inefficient</li>
     * <li>Would return keys from all applications sharing the cache servers, not just this instance</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // keySet() is never supported, even on an empty distributed cache.
     * try {
     *     Set<String> keys = cache.keySet();           // throws UnsupportedOperationException
     * } catch (UnsupportedOperationException e) {
     *     // Use containsKey(key) to test a specific key instead of enumerating keys.
     *     boolean present = cache.containsKey("user:123");   // returns false (nothing cached yet)
     * }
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
     * Returns the number of entries in the cache.
     * This operation is <b>not supported</b> for distributed caches due to
     * performance and consistency concerns in distributed systems.
     *
     * <p><b>Rationale for not supporting this operation:</b>
     * <ul>
     * <li>Distributed caches typically do not track total entry count</li>
     * <li>Counting entries would require scanning all cache servers, causing severe performance degradation</li>
     * <li>The count would include entries from all applications sharing the cache servers</li>
     * <li>Key prefixing makes it impossible to count only this cache instance's entries efficiently</li>
     * <li>The result would be immediately stale in concurrent distributed environments</li>
     * <li>No efficient way to distinguish this instance's keys from others without full server scan</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // size() is never supported; it throws even after a successful put.
     * cache.put("user:123", new User("John"), 3600000, 0);   // returns true
     * try {
     *     int count = cache.size();                    // throws UnsupportedOperationException
     * } catch (UnsupportedOperationException e) {
     *     // No entry count is available; probe individual keys with containsKey(key) instead.
     *     boolean present = cache.containsKey("user:123");   // returns true (just cached above)
     * }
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
     * Requests a flush of the scope defined by the underlying {@link DistributedCacheClient}.
     * The bundled clients flush every configured server (or every Redis Cluster primary), not just
     * entries with this wrapper's key prefix. Other implementations may define a narrower database
     * or namespace scope. Use with extreme caution in production environments.
     *
     * <p><b>&#9888;&#65039; Potentially global destructive impact:</b>
     * <ul>
     * <li>With the bundled clients, flushes <b>ALL</b> data in their documented server/cluster scope
     *     (not just keys with this instance's prefix)</li>
     * <li>Can affect all applications sharing that backend scope</li>
     * <li>Cannot be undone - flushed cached data is permanently lost</li>
     * <li>May cause sudden load spike on backend systems as all caches become cold simultaneously</li>
     * <li>Should typically only be used in testing or with dedicated cache servers</li>
     * <li>Does not reset the circuit breaker state</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe. However, due to the potentially global impact, concurrent calls from
     * multiple threads will all trigger flush operations on the distributed cache servers.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // WARNING: This can flush ALL data from every configured cache server!
     * // Not just "myapp:" prefixed keys, but EVERYTHING!
     * cache.clear();   // requests the underlying client's full flush scope; returns void
     *
     * // Safe usage in testing (with dedicated test cache server)
     * // @AfterEach
     * public void cleanupCache() {
     *     if (isTestEnvironment()) {
     *         testCache.clear();   // OK - requests the dedicated servers' full flush scope
     *     }
     * }
     *
     * // Production usage - AVOID or require explicit confirmation
     * public void clearProductionCache(String confirmationToken) {
     *     if (!"CONFIRM_FLUSH_ALL_PRODUCTION".equals(confirmationToken)) {
     *         throw new IllegalArgumentException("Invalid confirmation");   // throws on bad token
     *     }
     *     logger.warn("DANGEROUS: Flushing ALL cache data from production servers");   // audit warning before flush
     *     cache.clear();   // affects all apps sharing these servers; returns void
     *     auditLog.record("CACHE_FLUSH_ALL", getCurrentUser());   // records the destructive action
     * }
     * }</pre>
     *
     * @throws IllegalStateException if the cache has been closed, or if the underlying client reports
     *         the flush as unsuccessful (the bundled {@link SpyMemcached} client does this; note that
     *         with multiple servers its success flag is a last-writer-wins aggregate)
     * @throws UnsupportedOperationException if the underlying client does not support {@code flushAll}
     *         (the {@link AbstractDistributedCacheClient} base class throws this by default)
     * @throws RuntimeException if a network error or timeout occurs (propagated from the underlying cache client)
     * @see DistributedCacheClient#flushAll()
     * @see #remove(Object)
     */
    @Override
    public void clear() throws IllegalStateException, UnsupportedOperationException, RuntimeException {
        assertNotClosed();

        client.flushAll();
    }

    /**
     * Permanently shuts down this cache wrapper and disconnects its owned client from all
     * distributed cache servers.
     * After closing, supported stateful operations - the data operations and the property
     * mutators ({@code setProperty}/{@code removeProperty}) - throw {@link IllegalStateException};
     * property reads remain usable as configuration accessors, while
     * {@link #keySet()} and {@link #size()} remain unsupported and throw
     * {@link UnsupportedOperationException} regardless of lifecycle state.
     * This method is idempotent and thread-safe - calling multiple times has no additional effect after the first call.
     *
     * <p>This is an optional terminal lifecycle operation for an application-scoped cache. Cache
     * wrappers and their pooled clients should normally be retained and shared; do not call this
     * method after each request or cache operation. Note that the bundled {@code SpyMemcached} client runs a
     * non-daemon I/O thread, so an application that relies on the JVM exiting once its own threads finish
     * (rather than on {@code System.exit} or a signal) must close the cache for the JVM to exit.
     *
     * <p><b>Lifecycle effects:</b>
     * <ul>
     * <li>Disconnects from all cache servers</li>
     * <li>Releases network connections and thread pools managed by the underlying cache client</li>
     * <li>Marks cache as closed ({@link #isClosed()} returns true)</li>
     * <li>Does not flush cached data from servers (data remains until expired or evicted)</li>
     * <li>Does not reset circuit breaker state (failure counters remain in their current state)</li>
     * <li>Safe to call multiple times (idempotent)</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is synchronized to ensure thread-safe closure. Multiple threads calling {@code close()}
     * concurrently will be serialized, and only the first call will perform the actual disconnection.
     * A call that arrives while that disconnection is still running waits for it to finish; once it has
     * finished, later calls return at once without additional work.
     *
     * <p><b>Post-Close Behavior:</b>
     * Supported stateful operations <em>started</em> after closing (the data operations, which check
     * {@link #assertNotClosed()}, and the property mutators) throw {@link IllegalStateException};
     * {@link #isClosed()}, {@link #close()}, and the property read accessors do not.
     * {@link #keySet()} and {@link #size()} always throw {@link UnsupportedOperationException}.
     * An operation already in flight when
     * {@code close()} runs is not excluded: it may complete normally, or surface the underlying client's
     * own exception (e.g., a "shutting down" error) instead of {@code IllegalStateException}. For the
     * asynchronous wrappers ({@code asyncGet}, {@code asyncPut}, ...), the closed-check runs inside the
     * submitted task, so the call site receives a normally-returned future that <em>completes
     * exceptionally</em> with the {@code IllegalStateException} rather than throwing directly.
     *
     * <p><b>&#9888;&#65039; Best-effort disconnect:</b> if the underlying client's disconnect throws an
     * exception, this method logs it and still leaves this wrapper permanently closed; client-side
     * connections or threads may therefore require external diagnosis. An {@link Error} (which the
     * bundled Redis clients rethrow after attempting to close every underlying client) is not caught: it
     * propagates from this call, but this wrapper has already been marked closed and a repeated call does
     * not retry the disconnect.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Optional lifecycle callback for an application-scoped cache
     * @PreDestroy
     * public void shutdownCache() {
     *     applicationCache.close(); // also disconnects the client owned by this wrapper
     * }
     *
     * // Lifecycle test: close is idempotent and terminal
     * cache.close();              // marks the cache closed and disconnects its owned client
     * cache.close();              // no-op
     * cache.getOrNull("key");     // throws IllegalStateException (cache is closed)
     * }</pre>
     *
     * @throws Error if the underlying client's {@link DistributedCacheClient#disconnect()} throws an {@link Error}
     * @see DistributedCacheClient#disconnect()
     * @see #isClosed()
     * @see #assertNotClosed()
     */
    @Override
    public synchronized void close() throws Error {
        // Read the private lifecycle state directly. Calling the overridable isClosed() method here
        // lets a subclass accidentally defeat idempotence by returning a synthetic value.
        if (isClosed) {
            return;
        }

        // Mark as closed first to prevent new operations from starting
        // even if disconnect() throws an exception
        isClosed = true;

        try {
            client.disconnect();
        } catch (final Exception e) {
            // Even if disconnect fails, the cache remains closed; not rethrown to keep close() idempotent.
            // Logged at warn because a failed disconnect may leak client-side connections/resources.
            if (logger.isWarnEnabled()) {
                logger.warn("Failed to disconnect distributed cache client " + client.getClass().getName()
                        + "; this cache is closed but client resources may remain allocated", e);
            }
        }
    }

    /**
     * Checks if the cache has been closed.
     * Once a cache is closed via {@link #close()}, it cannot be reopened and should not be used.
     * This method is thread-safe and returns immediately without blocking.
     *
     * <p><b>Behavior:</b>
     * <ul>
     * <li>Returns {@code true} if {@link #close()} has been called, {@code false} otherwise</li>
     * <li>Thread-safe and can be called from multiple threads concurrently</li>
     * <li>Does not throw exceptions even if the cache is in an error state</li>
     * <li>Once true, will always remain true (caches cannot be reopened)</li>
     * <li>Reads the volatile {@code isClosed} field, ensuring visibility across threads</li>
     * </ul>
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe. The {@code isClosed} field is declared as {@code volatile},
     * ensuring that changes made by {@link #close()} are immediately visible to all threads
     * calling this method.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * DistributedCacheClient<User> client = new SpyMemcached<>("localhost:11211");
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     *
     * // Check before operations
     * if (!cache.isClosed()) {                          // returns false while the cache is open
     *     cache.put("user:123", user, 3600000, 0);      // returns true
     * } else {
     *     logger.warn("Cache is closed, skipping cache operation");   // logged when isClosed() is true
     * }
     *
     * // Verify state at application shutdown
     * cache.close();                                    // terminally disconnects the owned client
     * System.out.println("Is closed: " + cache.isClosed());   // isClosed() returns true
     *
     * // Safe guard in long-running operations
     * public void processUsers(List<User> users) {
     *     for (User user : users) {
     *         if (cache.isClosed()) {                   // returns true once close() has been called
     *             logger.warn("Cache closed during processing");   // logged and loop aborted
     *             break;
     *         }
     *         cache.put("user:" + user.getId(), user, 3600000, 0);   // returns true while open
     *     }
     * }
     *
     * // Conditional cleanup in shutdown hooks
     * public void shutdown() {
     *     if (!cache.isClosed()) {                      // returns false if not yet closed
     *         cache.close();                            // disconnects; isClosed() becomes true
     *     }
     * }
     * }</pre>
     *
     * @return {@code true} if {@link #close()} has been called, {@code false} otherwise
     * @see #close()
     */
    @Override
    public boolean isClosed() {
        return isClosed;
    }

    /**
     * Generates the actual cache key by applying prefix and Base64 encoding.
     * This method transforms the application-level key into a format suitable for distributed cache systems
     * that may have restrictions on key characters (e.g., spaces, special characters, Unicode).
     *
     * <p><b>Transformation Process:</b>
     * <ol>
     * <li>Validate key is not null (throws {@link IllegalArgumentException} if null)</li>
     * <li>Convert key to string: the key itself if it is already a {@code String}, otherwise {@code N.stringOf(key)}</li>
     * <li>Reject unpaired UTF-16 surrogates, then encode to UTF-8 bytes:
     *     {@code toString(key).getBytes(Charsets.UTF_8)}</li>
     * <li>Base64 encode: {@code Strings.base64Encode(bytes)}</li>
     * <li>If the Base64 result is empty, substitute {@value #EMPTY_KEY_MARKER}; an empty string is not
     *     a legal Memcached key and this marker cannot collide with standard Base64 output</li>
     * <li>Prepend prefix if configured: {@code keyPrefix + encodedKey}</li>
     * </ol>
     *
     * <p><b>Rationale for Base64 Encoding:</b>
     * <ul>
     * <li>Ensures the encoded key part is ASCII-safe for Memcached (which restricts key characters);
     *     the prefix is prepended verbatim and is validated at construction time to be printable ASCII</li>
     * <li>Handles valid Unicode characters in keys safely; malformed surrogate sequences are
     *     rejected rather than silently replaced, preventing collisions with other string keys</li>
     * <li>Avoids issues with special characters (spaces, newlines, control characters, etc.)</li>
     * <li>Provides consistent key format across different cache systems</li>
     * <li>Eliminates risk of key injection or parsing issues in cache protocols</li>
     * </ul>
     *
     * <p><b>Length Expansion:</b> Base64 turns every started group of 3 UTF-8 bytes into 4 characters
     * (plus the prefix length). With no prefix, Memcached's 250-byte key limit therefore allows at most
     * 186 single-byte UTF-8 characters; multibyte characters or a configured prefix lower that limit.
     * This method does not enforce backend length limits: the Memcached client rejects an oversized
     * generated key when a cache operation uses it. Redis has no comparable 250-byte limit.
     *
     * <p><b>Namespace Isolation:</b> a prefix containing at least one character outside the Base64
     * alphabet (such as {@code ':'}) guarantees prefixed and unprefixed key spaces can never collide;
     * a prefix made purely of Base64-alphabet characters with a length divisible by 4 could in theory
     * collide with the Base64 encoding of a different unprefixed key.
     *
     * <p><b>Key Identity:</b>
     * Callers must supply stable string representations for their keys. Distinct keys with the same
     * string representation, such as the {@code String} {@code "12345"} and the {@code Integer}
     * {@code 12345}, address the same cache entry; this wrapper does not use {@code equals} or
     * include the key's Java type in its encoding.
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe and stateless. Multiple threads can call this method
     * concurrently without synchronization.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // generateKey is protected: these calls run in a subclass or in same-package code. Sharing one
     * // client among the wrappers below is only for illustrating the key format; in an application
     * // each wrapper owns its client (see the class documentation).
     *
     * // With prefix "myapp:"
     * DistributedCache<String, User> cache = CacheFactory.createDistributedCache(client, "myapp:");
     * String cacheKey = cache.generateKey("user:123");
     * // Result: "myapp:dXNlcjoxMjM=" (prefix + Base64 of "user:123")
     *
     * // Without prefix
     * DistributedCache<String, User> cache2 = CacheFactory.createDistributedCache(client, "");
     * String cacheKey2 = cache2.generateKey("user:123");
     * // Result: "dXNlcjoxMjM=" (just Base64 of "user:123")
     *
     * // With Unicode key
     * String unicodeKey = cache.generateKey("用户:123");
     * // Result: "myapp:55So5oi3OjEyMw==" (prefix + Base64 of UTF-8 encoded Unicode)
     *
     * // With spaces and special characters
     * String specialKey = cache.generateKey("my key with spaces!");
     * // Result: "myapp:bXkga2V5IHdpdGggc3BhY2VzIQ==" (safe for all cache systems)
     *
     * // Integer key (converted to string first)
     * DistributedCache<Integer, User> integerCache = CacheFactory.createDistributedCache(client, "myapp:");
     * String intKey = integerCache.generateKey(12345);
     * // Result: "myapp:MTIzNDU=" (prefix + Base64 of "12345")
     *
     * // Empty String key: Base64 would be empty, so a non-empty, collision-free marker is used
     * String emptyKey = cache2.generateKey("");
     * // Result: "-"
     * }</pre>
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

        return hasKeyPrefix ? (keyPrefix + base64Key) : base64Key;
    }

    /**
     * Ensures the cache is not closed before performing operations.
     * This method is called at the beginning of most cache operations to prevent
     * operations on a closed cache, which could lead to resource leaks, network errors,
     * or undefined behavior.
     *
     * <p><b>Usage:</b>
     * This is a protected utility method used internally by cache operation methods
     * ({@link #getOrNull(Object)}, {@link #put(Object, Object, long, long)}, {@link #remove(Object)}, {@link #clear()})
     * to validate cache state before proceeding with operations.
     *
     * <p><b>Thread Safety:</b>
     * This method is thread-safe and reads the volatile {@code isClosed} field to ensure
     * visibility of close operations across threads.
     *
     * @throws IllegalStateException if the cache has been closed (i.e., {@link #close()} has been called)
     * @see #isClosed()
     * @see #close()
     */
    protected void assertNotClosed() throws IllegalStateException {
        if (isClosed) {
            throw new IllegalStateException("This cache has been closed");
        }
    }

    /**
     * Returns the breaker state that a successful read, whose request started at {@code requestStartNanos},
     * publishes over {@code current}. Only reads that started while a failure was recorded call this
     * (whether or not the circuit was open); a read that started with no failure recorded leaves every
     * failure recorded during it untouched.
     *
     * <p>Failures recorded before the request started are superseded by its success, so the circuit
     * closes. Failures recorded after the request started may postdate the response, and erasing them
     * would restart the count with stale availability information. Keeping {@code current} unchanged
     * would be wrong the other way: the failures counted before the request belong to a run that this
     * success interrupted, and keeping them could open the circuit on a single later failure. The state
     * cannot tell how many counted failures are newer than the request, so it keeps the one that
     * certainly is, with its timestamp. That is a lower bound: with a threshold above one, several
     * failures recorded while the request was in flight collapse to one, so reads may reach the
     * backend again before {@code retryDelay} elapses. That is accepted deliberately. The upper bound
     * (leave the state untouched whenever any failure is newer than the request) would, under
     * concurrent traffic against an intermittently failing backend, stop almost every success from
     * resetting the count and open the circuit on a mostly healthy backend. Comparing against the
     * request start rather than a timestamp sampled after the response guarantees that a failure
     * newer than the request is never erased entirely: a reader preempted after its response can no
     * longer appear newer than a failure recorded meanwhile.
     */
    private static CircuitBreakerState stateAfterSuccess(final CircuitBreakerState current, final long requestStartNanos) {
        if (!current.hasFailure) {
            return current;
        }

        // Subtract rather than compare directly: System.nanoTime() values may wrap around.
        if (current.lastFailedTime - requestStartNanos < 0) {
            return CLOSED_CIRCUIT;
        }

        return current.failedCount <= 1 ? current : new CircuitBreakerState(1, current.lastFailedTime, true);
    }

    /**
     * Whether {@code e} was caused by the calling thread's own interrupt rather than by the backend:
     * the interrupt status must still be set and the failure graph must carry interrupt evidence.
     * {@link SocketTimeoutException} extends {@link InterruptedIOException} but reports an
     * unresponsive server, so it does not qualify.
     */
    private static boolean isCausedByCallerInterrupt(final Throwable e) {
        return Thread.currentThread().isInterrupted() && hasInterruptEvidence(e);
    }

    /**
     * Searches the whole failure graph (causes and suppressed exceptions, transitively) for interrupt
     * evidence. A cause-chain search is not enough: Jedis records a failed connect attempt, and a Redis
     * Cluster's random-node fallback ({@code ClusterConnectionProvider.getConnection()}) records each
     * node's failed (possibly interrupted) pool wait, only as suppressed exceptions of the exception it
     * throws. These are the cause and suppressed edges {@code AbstractJedisCacheClient} follows when it
     * restores the interrupt status Jedis consumed, so a failure whose interrupt was restored there is
     * recognized here. (That search also follows cluster broadcast replies, which only a broadcast command
     * such as {@code FLUSHALL} produces, never the single-key read this class guards.) Iterative, with
     * identity-based tracking, so a graph that refers back to itself terminates.
     */
    private static boolean hasInterruptEvidence(final Throwable failure) {
        final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        final Deque<Throwable> pending = new ArrayDeque<>();
        pending.push(failure);

        while (!pending.isEmpty()) {
            final Throwable t = pending.pop();

            if (!visited.add(t)) {
                continue;
            }

            if (isInterruptEvidence(t)) {
                return true;
            }

            final Throwable cause = t.getCause();

            if (cause != null) {
                pending.push(cause);
            }

            for (final Throwable suppressed : t.getSuppressed()) {
                pending.push(suppressed);
            }
        }

        return false;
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

    /**
     * Atomically published circuit-breaker state. {@code hasFailure} is explicit because every
     * {@code long} value is a legal {@link System#nanoTime()} result; using a magic timestamp as a
     * "never failed" sentinel can collide with a real failure time.
     */
    private record CircuitBreakerState(int failedCount, long lastFailedTime, boolean hasFailure) {
    }
}
