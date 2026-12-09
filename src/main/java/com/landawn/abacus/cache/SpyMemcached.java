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

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AddrUtil;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.N;

import net.spy.memcached.CachedData;
import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedClientIF;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.transcoders.SerializingTranscoder;
import net.spy.memcached.transcoders.Transcoder;

/**
 * Preserves the pre-2.8.5 JVM descriptors of asynchronous methods whose source-level return type
 * was refined from {@link Future} to {@link ContinuableFuture}. Implementing this contract causes
 * javac to emit the covariant bridge methods needed by already-compiled clients while the public
 * implementation continues to expose the richer return type to newly compiled code.
 */
interface LegacySpyMemcachedAsyncApi<T> {

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncGet(String)}; see that
     * method for the full contract.
     *
     * @param key the cache key whose associated value is to be retrieved
     * @return a {@link Future} that will yield the cached object of type {@code T}, or {@code null}
     *         if not found, expired, evicted, or stored as {@code null} (when the Kryo transcoder is active)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     */
    Future<T> asyncGet(String key) throws IllegalStateException, IllegalArgumentException;

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncGetBulk(String...)}; see
     * that method for the full contract.
     *
     * @param keys the cache keys whose associated values are to be retrieved
     * @return a {@link Future} that will yield the map of found key-value pairs (including entries
     *         stored with a {@code null} value when the Kryo transcoder is active); the map is never
     *         {@code null} but may be empty
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     */
    Future<Map<String, T>> asyncGetBulk(String... keys) throws IllegalStateException, IllegalArgumentException;

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncGetBulk(Collection)}; see
     * that method for the full contract.
     *
     * @param keys the collection of cache keys whose associated values are to be retrieved
     * @return a {@link Future} that will yield the map of found key-value pairs (including entries
     *         stored with a {@code null} value when the Kryo transcoder is active); the map is never
     *         {@code null} but may be empty
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     */
    Future<Map<String, T>> asyncGetBulk(Collection<String> keys) throws IllegalStateException, IllegalArgumentException;

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncAdd(String, Object, long)};
     * see that method for the full contract.
     *
     * @param key the cache key with which the specified value is to be associated
     * @param value the value to cache
     * @param liveTime the time-to-live in milliseconds
     * @return a {@link Future} that will yield {@code true} if the add succeeded, or {@code false}
     *         if the key already exists
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    Future<Boolean> asyncAdd(String key, T value, long liveTime) throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError;

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncReplace(String, Object, long)};
     * see that method for the full contract.
     *
     * @param key the cache key with which the specified value is to be associated
     * @param value the value to cache
     * @param liveTime the time-to-live in milliseconds
     * @return a {@link Future} that will yield {@code true} if the replacement succeeded, or
     *         {@code false} if the key does not exist
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    Future<Boolean> asyncReplace(String key, T value, long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError;

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncFlushAll()}; see that
     * method for the full contract.
     *
     * @return a {@link Future} that yields the final server callback's result
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     */
    Future<Boolean> asyncFlushAll() throws IllegalStateException;

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncFlushAll(long)}; see that
     * method for the full contract.
     *
     * @param delay the delay in milliseconds before the flush operation is executed
     * @return a {@link Future} that yields the final server callback's result
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code delay} is large enough that its absolute expiration timestamp
     *         would exceed spymemcached's signed 32-bit {@code int} expiration limit (epoch second {@code 2^31-1},
     *         roughly beyond the year 2038)
     */
    Future<Boolean> asyncFlushAll(long delay) throws IllegalStateException, IllegalArgumentException;
}

/**
 * A Memcached distributed cache client implementation backed by the SpyMemcached library.
 * Provides synchronous and asynchronous access to one or more Memcached servers. When the
 * Kryo parser is available on the classpath ({@link ParserFactory#isKryoParserAvailable()}),
 * a {@link KryoTranscoder} is installed for serialization; otherwise the default SpyMemcached
 * transcoder is used.
 *
 * <p>Key features:
 * <ul>
 * <li>Synchronous and {@link ContinuableFuture}-based asynchronous operations.</li>
 * <li>Bulk get operations to reduce network round-trips.</li>
 * <li>Atomic increment/decrement operations.</li>
 * <li>Configurable operation timeout.</li>
 * </ul>
 *
 * <p><b>Thread Safety:</b> Instances of this class are safe for concurrent use by multiple
 * threads. The wrapper delegates to a single shared {@link MemcachedClient}, which performs
 * network I/O on a dedicated selector thread and serializes commands through its internal
 * operation queue; concurrent calls from application threads enqueue operations safely.
 * Disconnect publishes a terminal lifecycle flag before delegate shutdown starts. Cache
 * operations begun afterward fail deterministically with {@link IllegalStateException}; an
 * operation already past its lifecycle check can still race with shutdown and surface the
 * delegate's own shutdown exception.
 *
 * <p><b>Lifecycle contract for all operations:</b> every public cache operation in this class
 * ({@code get}, bulk gets, {@code put}/{@code add}/{@code replace}/{@code remove}, counters and
 * flushes, including their asynchronous and compatibility aliases) checks the terminal flag before
 * argument validation, TTL conversion, value serialization, or delegate dispatch. Once either
 * {@code disconnect} overload begins, each of those methods throws {@link IllegalStateException},
 * as each operation's {@code @throws} list also states. {@link #serverUrl()} remains an immutable
 * configuration accessor and can be queried after disconnect. Repeated no-argument disconnects, and
 * repeated timed disconnects with a non-negative timeout, are no-ops; {@link #disconnect(long)} always
 * validates its argument, so a negative timeout is rejected even after shutdown.
 * Instances own network resources and are intended to be long-lived and application-scoped;
 * optionally disconnect a shared instance once during application shutdown, not after each use.
 * The delegate's network I/O thread is a non-daemon thread, so an application that relies on the
 * JVM exiting when its own threads finish (rather than on {@link System#exit(int)} or a termination
 * signal) must disconnect the client first.
 *
 * <p><b>Interruption:</b> the delegate's enqueue path waits interruptibly, so an operation
 * invoked while the calling thread's interrupt status is already set fails with
 * {@link IllegalStateException} before anything is enqueued, even when the queue has room; the
 * interrupt status is preserved, and this wrapper gives that exception an
 * {@link InterruptedException} cause so callers can tell it from a backend failure. An interrupt
 * during a synchronous method's response wait cancels the operation, restores the interrupt status,
 * and surfaces as a {@link RuntimeException}; a response wait that times out cancels it the same
 * way. Cancellation only stops a request that has not been written to its server yet; one already
 * sent may still take effect, so after such a failure the outcome of a write, counter update, or
 * flush is unknown.
 *
 * <p><b>Key validation:</b> every key must be non-null and contain well-formed UTF-16; unpaired
 * surrogates are rejected before encoding because UTF-8 replacement would alias a different key.
 * The underlying memcached client additionally validates every key on the calling thread and throws
 * {@link IllegalArgumentException} for keys that are empty, longer than 250 bytes (UTF-8), or that
 * contain a space, CR, LF, or NUL byte. This applies to every keyed operation and is included in
 * each method's {@code @throws} list.
 *
 * <p><b>Counter encoding:</b> Memcached's native increment/decrement commands operate only on raw
 * ASCII decimal values. Ordinary values written by {@link #put(String, Object, long)} use the
 * configured transcoder and therefore are not valid native counters when Kryo is active. The
 * increment/decrement overloads with a default value seed a missing key as raw ASCII; continue to
 * access such keys through the counter methods because a Kryo-backed {@link #get(String)} cannot
 * decode that raw representation.
 *
 * <p><b>Asynchronous completion:</b> asynchronous methods return after validation, any required
 * serialization, and operation enqueueing; they do not wait for a server response. Enqueueing can
 * still block when a bounded per-server operation queue is full, for up to the client's maximum
 * queue block time per involved server (10 seconds with spymemcached's default connection
 * settings); bulk gets and flushes enqueue to each involved server in turn. Calling no-argument
 * {@code get()} on a returned future bounds the wait for server responses by the configured
 * operation timeout. When that bound expires, a single-key future (get, store, or remove) throws
 * spymemcached's unchecked {@code RuntimeException} whose cause is a {@link TimeoutException}, a
 * flush future checks for a late reply before cancelling the per-server operations and rethrowing that
 * {@code RuntimeException} (see {@link #asyncFlushAll()}), and a bulk-get future cancels the
 * request and throws {@link ExecutionException} with a {@code TimeoutException} cause, unless the
 * reply arrived after the wait expired, which it then returns (see
 * {@link #asyncGetBulk(String...)}). Value decoding runs after that wait and is not bounded by
 * it; synchronous retrieval methods have the same limitation. In particular, this class wraps
 * spymemcached's otherwise effectively-unbounded bulk-get {@code Future#get()} so a written
 * request to an unresponsive server cannot pin the caller indefinitely.
 * For a single-key future, spymemcached treats any expired wait, including a caller-timed
 * {@code get(timeout, unit)}, as the operation's own timeout: the future completes, a request not
 * yet written is never sent (one already sent may still take effect), every later {@code get}
 * throws {@link ExecutionException} with a timeout cause, and {@code cancel} returns {@code false}.
 * A caller-timed wait leaves bulk-get and flush futures pending.
 *
 * <p><b>Cancellation:</b> cancelling a returned future stops its request only where it has not
 * been written to a server yet; {@code cancel} nevertheless returns {@code true} whenever it leaves
 * the future cancelled, and {@code false}, without effect, once the future has completed or been
 * cancelled. A request that the client discards itself, as it does with every request awaiting a
 * reply when a connection is lost, completes a single-key or flush future as cancelled, but a
 * bulk-get future as failed with an {@link ExecutionException} whose cause is a
 * {@link CancellationException}; when only one server's part of a bulk read is discarded, the
 * other parts are cancelled and the read fails the same way. Once {@code cancel} has cancelled a
 * future, a reply or failure that completes the request meanwhile is discarded.
 *
 * <p><b>Subclassing:</b> the four bulk-get methods ({@link #getBulk(String...)},
 * {@link #getBulk(Collection)}, {@link #asyncGetBulk(String...)}, and
 * {@link #asyncGetBulk(Collection)}) are {@code final}. They copy the caller-supplied key container
 * before validating it and then issue commands only from that private copy, so validation cannot be
 * defeated by mutating the argument afterward; sealing them keeps that guarantee intact for every
 * instance of this type. Every other operation remains overridable.
 *
 * <p>Example usage:
 * <pre>{@code
 * // Construct once during application setup and share across requests/threads.
 * SpyMemcached<User> cache = new SpyMemcached<>("localhost:11211");
 * // Synchronous operations
 * cache.put("user:123", user, 3600000);   // Cache for 1 hour
 * User cached = cache.get("user:123");
 *
 * // Asynchronous operations
 * ContinuableFuture<Boolean> future = cache.asyncPut("user:456", anotherUser, 3600000);
 * boolean success = future.get();   // Wait for completion
 *
 * // Bulk operations
 * Map<String, User> users = cache.getBulk("user:123", "user:456", "user:789");
 * }</pre>
 *
 * @param <T> the type of values stored and retrieved from the cache
 * @see AbstractDistributedCacheClient
 * @see MemcachedClient
 */
public class SpyMemcached<T> extends AbstractDistributedCacheClient<T> implements LegacySpyMemcachedAsyncApi<T> {

    private static final Logger logger = LoggerFactory.getLogger(SpyMemcached.class);
    private static final int MEMCACHED_MAX_RELATIVE_EXPIRATION_SECONDS = 30 * 24 * 60 * 60;

    /**
     * Upper bound for the effective operation timeout. spymemcached converts the configured
     * operation timeout to nanoseconds (roughly {@code creationTime + MILLISECONDS.toNanos(timeout)})
     * when checking whether an in-flight operation has timed out; a huge configured timeout (e.g.
     * {@code Long.MAX_VALUE} as a "no timeout" sentinel) overflows that arithmetic and makes every
     * operation appear instantly timed out. Clamping to ~146 years is "effectively no timeout"
     * without the overflow.
     */
    private static final long MAX_SAFE_OPERATION_TIMEOUT_MILLIS = Long.MAX_VALUE / 2_000_000L;

    /** Message prefix of spymemcached 2.12.x's cause-less interrupted-enqueue refusal. */
    static final String INTERRUPTED_ENQUEUE_MESSAGE_PREFIX = "Interrupted while waiting to add";

    /**
     * Stores counter seeds as raw ASCII decimal bytes (flags 0) — the only representation
     * memcached's native incr/decr can mutate. The client's default transcoder (Kryo when
     * available) must never be used for counter seeds: a Kryo-encoded seed makes every
     * subsequent native incr/decr fail with {@code CLIENT_ERROR cannot increment or decrement
     * non-numeric value}, which also tears down and re-establishes the connection.
     */
    private static final Transcoder<Object> ASCII_COUNTER_TRANSCODER = new Transcoder<>() {
        @Override
        public boolean asyncDecode(final CachedData d) {
            return false;
        }

        @Override
        public CachedData encode(final Object o) {
            return new CachedData(0, String.valueOf(o).getBytes(StandardCharsets.US_ASCII), getMaxSize());
        }

        @Override
        public Object decode(final CachedData d) {
            return new String(d.getData(), StandardCharsets.US_ASCII);
        }

        @Override
        public int getMaxSize() {
            return CachedData.MAX_SIZE;
        }
    };

    private static final class DefaultKryoTranscoderHolder {
        static final KryoTranscoder<Object> INSTANCE = new KryoTranscoder<>();
    }

    private final MemcachedClient mc;

    /**
     * The effective (clamped) operation timeout, used by {@link #resultOf(Future)} as the bound
     * for synchronous waits. spymemcached enforces its internal per-operation timeout only for
     * operations still queued for write; once a request has been written to a wedged server, the
     * caller's wait is the only bound — so this must be the configured timeout itself, matching
     * both the documented contract and the delegate's own synchronous methods.
     */
    private final long operationTimeoutMillis;

    private volatile boolean isShutdown = false;

    /**
     * Creates a new {@code SpyMemcached} instance using {@link DistributedCacheClient#DEFAULT_TIMEOUT}
     * as the operation timeout.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * SpyMemcached<String> cache = new SpyMemcached<>("localhost:11211"); // uses DEFAULT_TIMEOUT
     * cache.put("key1", "value1", 3600000);                               // stores with 3600s TTL; returns true on success
     * // Retain and share cache; optionally disconnect it during application shutdown.
     *
     * // A null/blank serverUrl is rejected before any connection attempt.
     * new SpyMemcached<>((String) null); // throws IllegalArgumentException
     * new SpyMemcached<>("   ");         // throws IllegalArgumentException (blank)
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains
     *         no valid server addresses or an address with a port of 0, or if a host named in
     *         {@code serverUrl} cannot be resolved (rejected before any client resources are created)
     * @throws UncheckedIOException if local client/socket setup fails. Note: connections are established
     *         asynchronously by the SpyMemcached IO thread — a resolvable but unreachable or down server
     *         does <b>not</b> fail construction; operations against it fail later with timeouts.
     * @see #SpyMemcached(String, long)
     */
    public SpyMemcached(final String serverUrl) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, DEFAULT_TIMEOUT);
    }

    /**
     * Creates a new {@code SpyMemcached} instance with the specified operation timeout.
     * The timeout applies to all cache operations (get, put, remove, etc.). If Kryo is available
     * on the classpath (checked via {@link ParserFactory#isKryoParserAvailable()}), it is used
     * for object serialization via {@link KryoTranscoder}; otherwise the default SpyMemcached
     * serialization mechanism is used.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create cache with 5-second operation timeout
     * SpyMemcached<User> cache = new SpyMemcached<>("localhost:11211", 5000); // 5000ms operation timeout
     * cache.put("user:123", user, 3600000);                                   // stores with 3600s TTL; returns true on success
     * // Retain and share cache; optionally disconnect it during application shutdown.
     *
     * // timeout must be strictly positive (checkArgPositive).
     * new SpyMemcached<>("localhost:11211", 0);  // throws IllegalArgumentException
     * new SpyMemcached<>("localhost:11211", -1); // throws IllegalArgumentException
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param timeout the operation timeout in milliseconds; must be positive. Applies to all cache
     *                operations. Extremely large values (beyond a ~146-year safety cap) are clamped,
     *                because spymemcached's internal nanosecond arithmetic would otherwise overflow
     *                and fail every operation instantly.
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, or blank, if
     *         {@code timeout} is not positive, or if {@code serverUrl} contains no valid server
     *         addresses or an address with a port of 0 or names a host that cannot be resolved (checked
     *         in that order, before any client resources are created)
     * @throws UncheckedIOException if local client/socket setup fails. Note: connections are established
     *         asynchronously by the SpyMemcached IO thread — a resolvable but unreachable or down server
     *         does <b>not</b> fail construction; operations against it fail later with timeouts.
     */
    public SpyMemcached(final String serverUrl, final long timeout) throws IllegalArgumentException, UncheckedIOException {
        super(serverUrl);
        // Validated before the server list is parsed: parsing resolves every hostname (which can
        // block on DNS), and an invalid timeout should fail at once, with its own message.
        N.checkArgPositive(timeout, cs.timeout);

        // The getAddressList call is the load-bearing part: it fails fast with a descriptive
        // IllegalArgumentException on any malformed serverUrl before any client resources exist.
        // Parsed once (each parse eagerly resolves every hostname) and reused for client creation.
        // The isEmpty branch is currently unreachable (getAddressList throws rather than returning
        // an empty list) and is kept deliberately as a guard against that contract changing in a
        // future abacus-common release.
        final List<InetSocketAddress> serverAddresses = AddrUtil.getAddressList(serverUrl);

        if (N.isEmpty(serverAddresses)) {
            throw new IllegalArgumentException("No valid server addresses found in: " + serverUrl);
        }

        checkAddresses(serverUrl, serverAddresses);

        // Clamp to the spymemcached-safe maximum: see MAX_SAFE_OPERATION_TIMEOUT_MILLIS.
        final long effectiveTimeout = Math.min(timeout, MAX_SAFE_OPERATION_TIMEOUT_MILLIS);
        operationTimeoutMillis = effectiveTimeout;

        MemcachedClient tempMc = null;
        try {
            final Transcoder<Object> transcoder = ParserFactory.isKryoParserAvailable() ? DefaultKryoTranscoderHolder.INSTANCE : null;
            final ConnectionFactory connFactory = new SpyConnectionFactory(effectiveTimeout, transcoder);

            tempMc = createSpyMemcachedClient(serverUrl, serverAddresses, connFactory);
            this.mc = tempMc;
        } catch (final Exception e) {
            // NOTE: with the current try-block body the shutdown below is unreachable (the only
            // statement after client creation is the field assignment, which cannot throw). It is
            // kept deliberately so that any code later added between creation and the end of the
            // try block cannot silently leak a connected client and its IO thread.
            if (logger.isWarnEnabled()) {
                logger.warn("Failed to create SpyMemcached client for server(s): " + serverUrl + " (timeout=" + timeout + "ms)", e);
            }

            if (tempMc != null) {
                try {
                    tempMc.shutdown();
                } catch (final Throwable shutdownFailure) {
                    if (shutdownFailure != e) {
                        e.addSuppressed(shutdownFailure);
                    }
                }
            }
            throw ExceptionUtil.toRuntimeException(e);
        }
    }

    /**
     * Retrieves an object from the cache by its key.
     * This is a synchronous operation that blocks until complete or timeout is reached.
     * The operation timeout is configured during client construction.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     * The implementation handles concurrent access safely across distributed cache clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple get operation
     * User user = cache.get("user:123"); // returns the cached User, or null if absent
     * if (user != null) {
     *     System.out.println("Found user: " + user.getName()); // prints the cached user's name
     * } else {
     *     System.out.println("User not found in cache"); // printed when get returned null
     * }
     *
     * // Get with fallback to database
     * User loaded = cache.get("user:123"); // returns null if not cached
     * if (loaded == null) {
     *     loaded = database.findUser(123); // load from the source of truth
     *     cache.put("user:123", loaded, 3600000); // re-populate the cache; returns true on success
     * }
     *
     * cache.get((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be retrieved; must not be {@code null}
     * @return the cached object of type {@code T}, or {@code null} if not found, expired, evicted,
     *         or stored as {@code null} (when the Kryo transcoder is active)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or a returned value cannot be decoded
     */
    @SuppressWarnings("unchecked")
    @MayReturnNull
    @Override
    public T get(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        // Route through resultOf (rather than the client's synchronous get) so an interrupt
        // restores the thread's interrupt flag: spymemcached's sync methods wrap
        // InterruptedException in a RuntimeException WITHOUT restoring the flag, silently
        // defeating cooperative cancellation in thread pools.
        final Future<Object> future;
        try {
            future = mc.asyncGet(key);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return (T) resultOf(future);
    }

    /**
     * Asynchronously retrieves an object from the cache by its key.
     * The operation is executed asynchronously by the underlying SpyMemcached client. This method
     * returns after validation and enqueueing without waiting for the server response; enqueueing
     * can still block briefly if the operation queue is full. The returned Future can be used to
     * check completion status and retrieve the result when available. The operation timeout is
     * configured during client construction.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async get
     * ContinuableFuture<User> getFuture = cache.asyncGet("user:123"); // dispatched; never null
     * User user = getFuture.get();                                    // blocks until complete; yields the value or null if absent
     *
     * // Async get with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<User> timedGet = cache.asyncGet("user:123"); // dispatches the get; returns the Future
     * try {
     *     User timedUser = timedGet.get(1000, TimeUnit.MILLISECONDS); // waits up to 1s for the result
     * } catch (TimeoutException e) {
     *     // The expired wait already completed the future as timed out; cancel(true) would return false.
     *     System.out.println("Get operation timed out"); // printed if the result was not ready in time
     * }
     *
     * cache.asyncGet((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be retrieved; must not be {@code null}
     * @return a {@link ContinuableFuture} that will yield the cached object of type {@code T}, or
     *         {@code null} if not found, expired, evicted, or stored as {@code null} (when the Kryo transcoder is active)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     */
    @SuppressWarnings("unchecked")
    @Override
    public ContinuableFuture<T> asyncGet(final String key) throws IllegalStateException, IllegalArgumentException {
        assertNotShutdown();
        checkKey(key);
        final Future<T> future;
        try {
            future = (Future<T>) mc.asyncGet(key);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new CancellationContractFuture<>(future));
    }

    /**
     * Retrieves multiple objects in one batched request. The client generally sends one operation
     * to each server owning at least one requested key, reducing round-trips versus individual gets.
     * Keys not found in the cache or that have expired
     * will not be present in the returned map; keys explicitly stored with a {@code null} value
     * (when the Kryo transcoder is active) are included in the map with a {@code null} value.
     * This is a synchronous operation that blocks until
     * complete or timeout. The caller's array is copied before validation and dispatch, so later
     * mutation cannot change the in-flight request.
     *
     * <p><b>&#9888;&#65039; A missing key is not always a cache miss:</b> when an operation sits
     * unwritten longer than the operation timeout (server stalled or reconnecting, write-queue
     * backlog), the underlying client completes it as timed out without cancelling or erroring it,
     * and the returned map silently lacks that server's keys instead of this method throwing. The
     * single-key {@code get} throws in the identical scenario (spymemcached's flush operations share
     * a similar silent-timeout limitation).
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     * The implementation handles concurrent access safely across distributed cache clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Basic bulk get
     * Map<String, User> users = cache.getBulk("user:1", "user:2", "user:3");         // never null; missing keys are simply absent
     * users.forEach((key, user) -> System.out.println(key + ": " + (user == null ? "null" : user.getName()))); // iterates found entries
     *
     * // Bulk get with missing key handling
     * Map<String, User> admins = cache.getBulk("admin:1", "admin:2", "admin:3"); // returns only the keys present in cache
     * System.out.println("Found " + admins.size() + " out of 3 admins");          // size() <= number of requested keys
     *
     * // Identify missing keys
     * String[] requestedKeys = {"user:1", "user:2", "user:3"};
     * Map<String, User> found = cache.getBulk(requestedKeys); // returns the subset that was cached
     * Arrays.stream(requestedKeys)
     *       .filter(key -> !found.containsKey(key))
     *       .forEach(key -> System.out.println("Missing: " + key)); // prints each requested key absent from the result
     *
     * cache.getBulk((String[]) null);   // throws IllegalArgumentException (keys must not be null)
     * cache.getBulk("user:1", null);    // throws IllegalArgumentException (no null elements allowed)
     * }</pre>
     *
     * @param keys the cache keys whose associated values are to be retrieved; must not be
     *             {@code null} and must not contain {@code null} elements
     * @return a map containing the found key-value pairs (including entries stored with a {@code null}
     *         value when the Kryo transcoder is active); never {@code null}, but possibly empty
     *         if no keys are found
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or a returned value cannot be decoded
     */
    @SuppressWarnings("unchecked")
    @Override
    public final Map<String, T> getBulk(final String... keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        final String[] keySnapshot = snapshotBulkKeys(keys);
        // See get(String): resultOf preserves the interrupt flag, unlike the sync client call.
        final Future<Map<String, Object>> future;
        try {
            future = mc.asyncGetBulk(keySnapshot);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return (Map<String, T>) resultOf(future);
    }

    /**
     * Asynchronously retrieves multiple objects from the cache.
     * This method returns after validation and enqueueing without waiting for server responses;
     * enqueueing can still block briefly if the operation queue is full. The returned Future
     * contains a map of found key-value pairs. Keys not found in the cache or that have expired
     * will not be present in the returned map; keys explicitly stored with a {@code null} value
     * (when the Kryo transcoder is active) are included in the map with a {@code null} value.
     * The client generally sends one operation to each
     * involved server. The caller's array is copied before validation and dispatch.
     *
     * <p><b>&#9888;&#65039; A missing key is not always a cache miss:</b> an operation that sits
     * unwritten longer than the operation timeout is completed as timed out without error, and the
     * future's map silently lacks that server's keys (see {@link #getBulk(String...)}).
     * A no-argument {@link Future#get()} is bounded by the configured operation timeout; if that
     * outer wait expires, the delegate is cancelled and {@link ExecutionException} is thrown with
     * a {@link TimeoutException} cause (a reply that arrived after the wait expired is returned
     * instead, and the read is not cancelled). A caller-supplied timed {@code get} retains the standard
     * {@code TimeoutException} behavior.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async bulk get
     * ContinuableFuture<Map<String, User>> bulkFuture = cache.asyncGetBulk("user:1", "user:2"); // dispatched; never null
     * Map<String, User> users = bulkFuture.get();                                               // bounded by the configured operation timeout
     *
     * // Async bulk get with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Map<String, User>> timedBulk = cache.asyncGetBulk("user:1", "user:2", "user:3"); // dispatches the bulk get
     * try {
     *     Map<String, User> timedUsers = timedBulk.get(2000, TimeUnit.MILLISECONDS); // waits up to 2s
     *     System.out.println("Retrieved " + timedUsers.size() + " users");           // size() <= number of requested keys
     * } catch (TimeoutException e) {
     *     timedBulk.cancel(true); // a bulk read stays pending after a timed wait; abandon it
     * }
     *
     * cache.asyncGetBulk((String[]) null);  // throws IllegalArgumentException (keys must not be null)
     * cache.asyncGetBulk("user:1", null);   // throws IllegalArgumentException (no null elements allowed)
     * }</pre>
     *
     * @param keys the cache keys whose associated values are to be retrieved; must not be
     *             {@code null} and must not contain {@code null} elements
     * @return a {@link ContinuableFuture} that will yield the map of found key-value pairs (including
     *         entries stored with a {@code null} value when the Kryo transcoder is active); the map is
     *         never {@code null} but may be empty
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Override
    public final ContinuableFuture<Map<String, T>> asyncGetBulk(final String... keys) throws IllegalStateException, IllegalArgumentException {
        assertNotShutdown();
        final String[] keySnapshot = snapshotBulkKeys(keys);
        final Future future;
        try {
            future = mc.asyncGetBulk(keySnapshot);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return wrapBulkFuture(future);
    }

    /**
     * Retrieves multiple objects from the cache using a batched collection request. The client
     * generally sends one operation to each server owning at least one requested key. Keys not
     * found in the cache or that have expired
     * will not be present in the returned map; keys explicitly stored with a {@code null} value
     * (when the Kryo transcoder is active) are included in the map with a {@code null} value.
     * This is a synchronous operation that blocks until
     * complete or timeout. The collection is copied and that snapshot is validated before dispatch;
     * later caller mutation cannot affect the request.
     *
     * <p><b>&#9888;&#65039; A missing key is not always a cache miss:</b> an operation that sits
     * unwritten longer than the operation timeout is completed as timed out without error, and the
     * returned map silently lacks that server's keys (see {@link #getBulk(String...)}).
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     * The implementation handles concurrent access safely across distributed cache clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Using a List (requires: import java.util.List;)
     * List<String> userKeys = Arrays.asList("user:123", "user:456", "user:789");
     * Map<String, User> listUsers = cache.getBulk(userKeys); // never null; missing keys are simply absent
     *
     * // Using a Set (requires: import java.util.Set; import java.util.HashSet;)
     * Set<String> keySet = new HashSet<>(Arrays.asList("user:321", "user:654"));
     * Map<String, User> setUsers = cache.getBulk(keySet); // returns only the keys present in cache
     *
     * // Dynamically built key collection (requires: import java.util.stream.Collectors;)
     * List<Integer> userIds = Arrays.asList(101, 102, 103);
     * List<String> keys = userIds.stream()
     *                            .map(id -> "user:" + id)
     *                            .collect(Collectors.toList()); // builds ["user:101", "user:102", "user:103"]
     * Map<String, User> generatedUsers = cache.getBulk(keys);   // returns the cached subset
     *
     * cache.getBulk((Collection<String>) null);      // throws IllegalArgumentException (keys must not be null)
     * cache.getBulk(Arrays.asList("user:1", null));  // throws IllegalArgumentException (no null elements allowed)
     * }</pre>
     *
     * @param keys the collection of cache keys whose associated values are to be retrieved;
     *             must not be {@code null} and must not contain {@code null} elements
     * @return a map containing the found key-value pairs (including entries stored with a {@code null}
     *         value when the Kryo transcoder is active); never {@code null}, but possibly empty
     *         if no keys are found
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or a returned value cannot be decoded
     */
    @SuppressWarnings("unchecked")
    @Override
    public final Map<String, T> getBulk(final Collection<String> keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        final List<String> keySnapshot = snapshotBulkKeys(keys);
        // See get(String): resultOf preserves the interrupt flag, unlike the sync client call.
        final Future<Map<String, Object>> future;
        try {
            future = mc.asyncGetBulk(keySnapshot);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return (Map<String, T>) resultOf(future);
    }

    /**
     * Asynchronously retrieves multiple objects using a collection of keys.
     * This method returns after validation and enqueueing without waiting for server responses;
     * enqueueing can still block briefly if the operation queue is full. The returned Future
     * contains a map of found key-value pairs. Keys not found in the cache or that have expired
     * will not be present in the returned map; keys explicitly stored with a {@code null} value
     * (when the Kryo transcoder is active) are included in the map with a {@code null} value.
     * The client generally sends one operation to each
     * involved server. The collection is copied and that snapshot is validated before dispatch.
     *
     * <p><b>&#9888;&#65039; A missing key is not always a cache miss:</b> an operation that sits
     * unwritten longer than the operation timeout is completed as timed out without error, and the
     * future's map silently lacks that server's keys (see {@link #getBulk(String...)}).
     * No-argument and caller-timed {@code get} behavior is the same as documented by
     * {@link #asyncGetBulk(String...)}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async bulk get with collection
     * Set<String> keys = Set.of("user:1", "user:2");
     * ContinuableFuture<Map<String, User>> userFuture = cache.asyncGetBulk(keys); // dispatched; never null
     * Map<String, User> users = userFuture.get();                                 // bounded by the configured operation timeout
     *
     * // Async bulk get with an explicit caller timeout
     * List<String> userKeys = List.of("user:3", "user:4");
     * ContinuableFuture<Map<String, User>> generatedFuture = cache.asyncGetBulk(userKeys); // dispatches the bulk get
     * Map<String, User> generatedUsers = generatedFuture.get(3000, TimeUnit.MILLISECONDS);  // waits up to 3s
     *
     * cache.asyncGetBulk((Collection<String>) null);     // throws IllegalArgumentException (keys must not be null)
     * cache.asyncGetBulk(Arrays.asList("user:1", null)); // throws IllegalArgumentException (no null elements allowed)
     * }</pre>
     *
     * @param keys the collection of cache keys whose associated values are to be retrieved;
     *             must not be {@code null} and must not contain {@code null} elements
     * @return a {@link ContinuableFuture} that will yield the map of found key-value pairs (including
     *         entries stored with a {@code null} value when the Kryo transcoder is active); the map is
     *         never {@code null} but may be empty
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    @Override
    public final ContinuableFuture<Map<String, T>> asyncGetBulk(final Collection<String> keys) throws IllegalStateException, IllegalArgumentException {
        assertNotShutdown();
        final List<String> keySnapshot = snapshotBulkKeys(keys);
        final Future future;
        try {
            future = mc.asyncGetBulk(keySnapshot);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return wrapBulkFuture(future);
    }

    /**
     * Takes ownership of a stable key-array view before validation and dispatch. A caller retains
     * ownership of a varargs array and may mutate it as soon as this method starts; dispatching the
     * live array after validation would create a time-of-check/time-of-use gap. Repeated keys are
     * dispatched once (and validated once): spymemcached's text protocol would otherwise send each
     * repetition and decode its value again, while the result map has one entry per distinct key
     * either way.
     *
     * @param keys the caller-supplied key array; must not be {@code null}
     * @return a validated private copy of {@code keys}, without repeated keys
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate, an empty key, a key longer than
     *         250 UTF-8 bytes, or a key containing a space, CR, LF, or NUL byte
     */
    private static String[] snapshotBulkKeys(final String... keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);

        if (keys.length == 0) {
            return N.EMPTY_STRING_ARRAY;
        }

        final String[] keySnapshot = keys.clone();
        if (keySnapshot.length == 1) {
            final String key = keySnapshot[0];
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: 0");
            }
            checkKey(key);
            return keySnapshot;
        }

        // Distinct keys are compacted to the front of the private copy in first-occurrence order;
        // the write index never passes the read index, so no unread element is overwritten.
        final Set<String> seen = HashSet.newHashSet(keySnapshot.length);
        int distinct = 0;
        for (int i = 0; i < keySnapshot.length; i++) {
            final String key = keySnapshot[i];
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + i);
            }
            if (seen.add(key)) {
                checkKey(key);
                keySnapshot[distinct++] = key;
            }
        }
        return distinct == keySnapshot.length ? keySnapshot : Arrays.copyOf(keySnapshot, distinct);
    }

    /**
     * Copies the collection, then validates and deduplicates the stable copy. The copy insulates the
     * asynchronous request from later caller mutations, and validating the copy (rather than the live
     * collection) means the validated view is exactly the dispatched view even for
     * custom/concurrent collections. Repeated keys are dispatched once, as for the array variant; a
     * {@link Set} cannot repeat a key, so its copy is only validated.
     *
     * @param keys the caller-supplied key collection; must not be {@code null}
     * @return a validated private copy of {@code keys}, without repeated keys
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate, an empty key, a key longer than
     *         250 UTF-8 bytes, or a key containing a space, CR, LF, or NUL byte
     */
    private static List<String> snapshotBulkKeys(final Collection<String> keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);

        final List<String> keySnapshot = new ArrayList<>(keys);
        final int size = keySnapshot.size();
        if (size == 0) {
            return keySnapshot;
        }
        if (size == 1 || keys instanceof Set) {
            // Efficiency: one key, or a set (whose copy cannot hold a repeated key), needs no
            // deduplication set.
            for (int i = 0; i < size; i++) {
                final String key = keySnapshot.get(i);
                if (key == null) {
                    throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + i);
                }
                checkKey(key);
            }
            return keySnapshot;
        }

        // Compacted in place as in snapshotBulkKeys(String...).
        final Set<String> seen = HashSet.newHashSet(size);
        int distinct = 0;
        for (int i = 0; i < size; i++) {
            final String key = keySnapshot.get(i);
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + i);
            }
            if (seen.add(key)) {
                checkKey(key);
                keySnapshot.set(distinct++, key);
            }
        }
        if (distinct < size) {
            keySnapshot.subList(distinct, size).clear();
        }
        return keySnapshot;
    }

    /**
     * Applies this client's configured timeout to a bulk future's no-argument {@code get()}.
     * spymemcached's {@code BulkGetFuture#get()} waits for {@link Long#MAX_VALUE} milliseconds,
     * unlike its single-operation futures, so a request already written to an unresponsive server
     * can otherwise wait effectively forever. Explicitly timed {@code get} calls are passed through
     * unchanged so the caller's timeout remains authoritative.
     */
    private <R> ContinuableFuture<R> wrapBulkFuture(final Future<R> future) {
        return ContinuableFuture.wrap(new DefaultTimeoutFuture<>(future, operationTimeoutMillis));
    }

    /**
     * Gives a spymemcached operation future the {@link Future} contract's cancellation semantics,
     * which its {@code OperationFuture}, {@code GetFuture} and {@code BulkGetFuture} lack, as
     * {@link FlushFuture} does for flushes:
     * <ul>
     * <li>{@code cancel} on a future that has already completed or been cancelled returns
     * {@code false} and leaves it alone, and the delegate is asked to cancel at most once.
     * spymemcached's {@code cancel} marks even a completed operation cancelled (losing a result not
     * yet read), reruns the operation's completion callbacks on every call, and keeps answering
     * {@code true} for a request that was still queued for write.</li>
     * <li>{@code cancel} returns {@code true} whenever it cancels the future. spymemcached answers
     * {@code false} for a request already written to its server (it can no longer be stopped) but
     * marks it cancelled all the same.</li>
     * <li>Once {@code cancel} has decided to cancel, the future is cancelled whatever the delegate
     * reports afterwards: a reply, a failure reply, or a wait that expires meanwhile yields
     * {@link CancellationException}, so {@code get}, {@code isCancelled()} and
     * {@code Future.state()} agree. No lock is held while deciding, and a reader that has to wait for
     * a decision in progress keeps its own deadline and stays interruptible.</li>
     * <li>{@code get} on a future the delegate reports cancelled throws the
     * {@link CancellationException} itself rather than spymemcached's
     * {@code ExecutionException(CancellationException)}. A bulk read that the client discards itself
     * (as its I/O thread does with every request awaiting a reply when a connection is lost) does not
     * report itself cancelled, so it fails with that wrapper.</li>
     * <li>A bulk read whose wait ends with one node's request failed or discarded while another's is
     * still pending can never succeed: it fails with that failure on every {@code get}, and its
     * pending part is cancelled so nothing stays queued.</li>
     * </ul>
     * Everything else passes straight through. For a single-key operation, an expired timed
     * {@code get} is spymemcached's own operation timeout: it completes the future, after which
     * {@code cancel} returns {@code false}. {@code Future.state()} keeps the JDK's default
     * implementation (callers reach it through {@code ContinuableFuture}), which can still throw
     * {@link CancellationException} if a cancellation lands between its own checks.
     */
    private static class CancellationContractFuture<R> implements Future<R> {

        /** {@link #decision}: no decision yet; the delegate's outcome is this future's outcome. */
        static final int UNDECIDED = 0;
        /** {@link #decision}: being decided; readers that need the outcome wait for it on this object. */
        static final int DECIDING = 1;
        /** {@link #decision}: the delegate had completed first, so its own outcome stands. */
        static final int DECLINED = 2;
        /** {@link #decision}: this future is cancelled, whatever the delegate reports. */
        static final int CANCELLED = 3;
        /** {@link #decision}: this future failed with {@link #failure}, whatever the delegate reports. */
        static final int FAILED = 4;
        /**
         * {@link #decision}: cancelled, like {@link #CANCELLED}, but by the bounded {@code get()} whose
         * wait expired; other callers whose waits expired too report their own timeout.
         */
        static final int TIMED_OUT = 5;

        @SuppressWarnings("rawtypes")
        private static final AtomicIntegerFieldUpdater<CancellationContractFuture> DECISION_UPDATER = AtomicIntegerFieldUpdater
                .newUpdater(CancellationContractFuture.class, "decision");

        final Future<R> delegate;

        /**
         * The one decision to override the delegate's outcome, made by the first {@code cancel} or
         * failed-wait cleanup. The decider claims {@link #DECIDING} before it checks whether the
         * delegate is done, so a reader that obtained the delegate's outcome and then sees
         * {@link #UNDECIDED} knows the decision will be {@link #DECLINED}. The check runs without a
         * lock (spymemcached's {@code isDone()} can block on its operation's monitor); the outcome is
         * then published under this object's monitor, waking readers that wait for it there.
         */
        private volatile int decision;

        /** The failure of a {@link #FAILED} decision; written before the decision is published. */
        private ExecutionException failure;

        CancellationContractFuture(final Future<R> delegate) {
            this.delegate = delegate;
        }

        /**
         * Decides {@code outcome} unless a decision was already claimed or the delegate has completed
         * (which decides {@link #DECLINED}).
         *
         * @param outcome {@link #CANCELLED}, {@link #TIMED_OUT}, or {@link #FAILED}
         * @param outcomeFailure the failure of a {@code FAILED} outcome, otherwise {@code null}
         * @return {@code true} if {@code outcome} was decided, so the caller must cancel the delegate
         */
        private boolean decide(final int outcome, final ExecutionException outcomeFailure) {
            if (!DECISION_UPDATER.compareAndSet(this, UNDECIDED, DECIDING)) {
                return false;
            }

            boolean completed = true; // a throwing isDone() declines

            try {
                completed = delegate.isDone();
            } finally {
                publish(completed ? DECLINED : outcome, completed ? null : outcomeFailure);
            }

            return !completed;
        }

        private synchronized void publish(final int outcome, final ExecutionException outcomeFailure) {
            failure = outcomeFailure;
            decision = outcome;
            notifyAll();
        }

        /** Returns the decision without waiting; one still being made reads as {@link #UNDECIDED}. */
        final int decisionNow() {
            final int current = decision;
            return current == DECIDING ? UNDECIDED : current;
        }

        /** Returns the decision, first waiting, interruptibly, for one being made. */
        final int awaitDecision() throws InterruptedException {
            int current = decision;

            if (current == DECIDING) {
                synchronized (this) {
                    while ((current = decision) == DECIDING) {
                        wait();
                    }
                }
            }

            return current;
        }

        /**
         * Returns the decision, first waiting, interruptibly, for one being made, but only within the
         * {@code timeoutNanos} budget that started at {@code startNanos}.
         */
        final int awaitDecision(final long startNanos, final long timeoutNanos) throws InterruptedException, TimeoutException {
            int current = decision;

            if (current == DECIDING) {
                synchronized (this) {
                    while ((current = decision) == DECIDING) {
                        final long remaining = timeoutNanos - (System.nanoTime() - startNanos);

                        if (remaining <= 0) {
                            throw new TimeoutException("Timed out waiting for a concurrent cancellation of this operation to be decided");
                        }

                        TimeUnit.NANOSECONDS.timedWait(this, remaining);
                    }
                }
            }

            return current;
        }

        /**
         * Cancels the operation unless it has already completed, been cancelled, or failed.
         *
         * @param mayInterruptIfRunning whether the delegate may interrupt work already in progress
         * @return {@code true} if this call cancelled the future (which does not prove that a request
         *         already written to its server was stopped), or {@code false} if it had already
         *         completed, been cancelled, or failed
         * @throws RejectedExecutionException if the delegate's listener executor rejects a cancellation notification
         */
        @Override
        public boolean cancel(final boolean mayInterruptIfRunning) throws RejectedExecutionException {
            if (!decide(CANCELLED, null)) {
                return false;
            }

            // spymemcached marks the operation cancelled even when it answers false (a request
            // already written can no longer be stopped); the future is cancelled either way.
            delegate.cancel(mayInterruptIfRunning);
            return true;
        }

        /**
         * Gives up on the delegate after a failed wait, unless it completed first or the outcome is
         * already decided: decides {@code outcome} and cancels the delegate so nothing stays queued.
         *
         * @param outcome {@link #TIMED_OUT} or {@link #FAILED}
         * @param outcomeFailure the failure of a {@code FAILED} outcome, otherwise {@code null}
         * @param waitFailure the wait failure; a failure of the cancellation itself is suppressed onto it
         * @return {@code true} if this call decided {@code outcome}
         */
        final boolean abandon(final int outcome, final ExecutionException outcomeFailure, final Exception waitFailure) {
            if (!decide(outcome, outcomeFailure)) {
                return false;
            }

            cancelAfterFailure(delegate, waitFailure);
            return true;
        }

        @Override
        public boolean isCancelled() {
            final int current = decisionNow();
            return current == CANCELLED || current == TIMED_OUT || (current != FAILED && delegate.isCancelled());
        }

        @Override
        public boolean isDone() {
            return decision >= CANCELLED || delegate.isDone();
        }

        @Override
        public R get() throws InterruptedException, ExecutionException, CancellationException {
            throwIfDecided(decisionNow());

            final R result;

            try {
                result = delegate.get();
            } catch (final ExecutionException e) {
                abandonIfPartlyPending(e);
                throw settle(e, awaitDecision());
            }

            throwIfDecided(awaitDecision());
            return result;
        }

        /**
         * Waits using the caller-supplied timeout. For a single-key operation spymemcached treats an
         * expired wait as the operation's own timeout: the future completes, a request not yet written
         * is never sent, and every later {@code get} throws an {@link ExecutionException} with a
         * timeout cause. A bulk read stays pending. An outcome another call decided meanwhile (a
         * cancellation or a failure) is reported instead of this wait's own expiry.
         *
         * @param timeout the maximum wait in {@code unit}
         * @param unit the timeout unit
         * @return the delegate result
         * @throws NullPointerException if {@code unit} is {@code null}
         * @throws InterruptedException if the waiting thread is interrupted
         * @throws ExecutionException if the delegate operation or value decoding fails
         * @throws CancellationException if the operation was cancelled
         * @throws TimeoutException if the delegate cannot complete within {@code timeout}
         */
        @Override
        public R get(final long timeout, final TimeUnit unit)
                throws NullPointerException, InterruptedException, ExecutionException, CancellationException, TimeoutException {
            final long timeoutNanos = unit.toNanos(timeout);
            final long startNanos = System.nanoTime();

            throwIfDecided(decisionNow());

            final R result;

            try {
                result = delegate.get(timeout, unit);
            } catch (final ExecutionException e) {
                abandonIfPartlyPending(e);
                throw settle(e, awaitDecision(startNanos, timeoutNanos));
            } catch (final TimeoutException e) {
                final int current = decisionNow();

                if (current != TIMED_OUT) {
                    throwIfDecided(current); // an explicit cancellation or a failure is the outcome
                }

                throw e;
            }

            throwIfDecided(awaitDecision(startNanos, timeoutNanos));
            return result;
        }

        /** Throws the outcome of a {@link #CANCELLED} or {@link #FAILED} decision; otherwise returns. */
        final void throwIfDecided(final int current) throws ExecutionException, CancellationException {
            if (current == CANCELLED || current == TIMED_OUT) {
                throw new CancellationException("Cancelled");
            } else if (current == FAILED) {
                throw failure;
            }
        }

        /**
         * spymemcached's bulk future checks each node operation after its wait expires, so it can report
         * one node's failure or discarded request while another node's request is still pending. Such a
         * read can never succeed: it is decided {@link #FAILED} with this failure, and its pending part
         * is cancelled.
         */
        final void abandonIfPartlyPending(final ExecutionException e) {
            if (!delegate.isDone()) {
                abandon(FAILED, e, e);
            }
        }

        /**
         * Returns the exception to throw for a failed delegate {@code get}, given the {@code current}
         * decision, which overrides it; otherwise a wrapped {@link CancellationException} is thrown bare
         * when the delegate reports itself cancelled.
         */
        final ExecutionException settle(final ExecutionException e, final int current) throws CancellationException {
            if (current == CANCELLED || current == TIMED_OUT) {
                throw e.getCause() instanceof final CancellationException cancellation ? cancellation : new CancellationException("Cancelled");
            } else if (current == FAILED) {
                return failure;
            } else if (e.getCause() instanceof final CancellationException cancellation && delegate.isCancelled()) {
                throw cancellation;
            }

            return e;
        }
    }

    /**
     * Delegating future that also bounds the no-argument {@code get()}: an expired default wait
     * cancels the delegate (once, sharing {@code cancel}'s single decision) and is reported as an
     * {@link ExecutionException}, unless the reply arrived after the wait expired, which is then
     * returned instead, or an explicit cancellation or a failure was decided first, which is then
     * reported. The caller-timed {@code get} passes straight through.
     */
    private static final class DefaultTimeoutFuture<R> extends CancellationContractFuture<R> {

        private final long timeoutMillis;

        /**
         * Creates a future that delegates to {@code delegate} but bounds no-argument {@code get()}
         * waits to {@code timeoutMillis}.
         *
         * @param delegate the future to delegate to
         * @param timeoutMillis the wait bound, in milliseconds, applied to no-argument {@code get()}
         */
        DefaultTimeoutFuture(final Future<R> delegate, final long timeoutMillis) {
            super(delegate);
            this.timeoutMillis = timeoutMillis;
        }

        /**
         * Waits at most the configured timeout for the delegate's result. Unlike the standard
         * contract, an expired wait is reported as an {@link ExecutionException} (after cancelling the
         * delegate) rather than blocking indefinitely.
         *
         * @return the delegate's result
         * @throws InterruptedException if the calling thread is interrupted while waiting
         * @throws ExecutionException if the delegate completed exceptionally, or if the configured
         *         timeout elapsed first (the cause is then a {@link TimeoutException})
         * @throws CancellationException if the operation was cancelled
         */
        @Override
        public R get() throws InterruptedException, ExecutionException, CancellationException {
            final long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
            final long startNanos = System.nanoTime();

            throwIfDecided(decisionNow());

            final R result;

            try {
                result = delegate.get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (final ExecutionException e) {
                abandonIfPartlyPending(e);
                throw settle(e, boundedDecision(startNanos, timeoutNanos));
            } catch (final TimeoutException e) {
                // A timed-out bulk request is no longer useful to this caller. Cancellation also
                // keeps reconnect queues from retaining work that may never receive a response.
                if (abandon(TIMED_OUT, null, e)) {
                    throw new ExecutionException(e);
                }

                final int current = boundedDecision(startNanos, timeoutNanos);

                if (current != DECLINED) {
                    if (current != TIMED_OUT) {
                        throwIfDecided(current); // an explicit cancellation or a failure is the outcome
                    }

                    throw new ExecutionException(e); // timed out together with the caller that cancelled
                }

                // The reply arrived after the wait expired; another caller may already hold it, so
                // the read is not cancelled and this caller gets it too.
                return lateOutcome(e);
            }

            throwIfDecided(boundedDecision(startNanos, timeoutNanos));
            return result;
        }

        /** Waits for a decision in progress within this get's bound; running out is reported as a timeout. */
        private int boundedDecision(final long startNanos, final long timeoutNanos) throws InterruptedException, ExecutionException {
            try {
                return awaitDecision(startNanos, timeoutNanos);
            } catch (final TimeoutException e) {
                throw new ExecutionException(e);
            }
        }

        /** Returns the outcome of a delegate that completed after this caller's wait expired. */
        private R lateOutcome(final TimeoutException waitTimeout) throws InterruptedException, ExecutionException, CancellationException {
            try {
                return delegate.get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (final ExecutionException e) {
                throw settle(e, DECLINED);
            } catch (final TimeoutException unexpected) {
                // Cannot happen (the delegate is done); report the original expiry if it does.
                waitTimeout.addSuppressed(unexpected);
                throw new ExecutionException(waitTimeout);
            }
        }
    }

    /**
     * Stores an object in the cache with a specified time-to-live.
     * This operation replaces any existing value for the key. The method blocks until
     * the operation completes or times out. The liveTime is converted from milliseconds to
     * seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an
     * absolute Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     * The implementation handles concurrent access safely across distributed cache clients.
     * When multiple clients set the same key concurrently, the last write wins.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Cache with 1 hour TTL
     * User user = new User("John", "john@example.com");
     * boolean success = cache.put("user:123", user, 3600000); // 3600000ms -> 3600s TTL; returns true on success
     * if (success) {
     *     System.out.println("User cached successfully"); // printed when the store succeeded
     * }
     *
     * // Cache a guest user with 30 minute TTL
     * User guest = new User("Guest", "guest@example.com");
     * cache.put("user:guest", guest, 1800000); // 1800000ms -> 1800s TTL; returns true on success
     *
     * // Cache with no expiration
     * User admin = loadAdminUser();
     * cache.put("user:admin", admin, 0);   // liveTime 0 -> 0s ("no expiration"); returns true on success
     *
     * // A null value is accepted when the Kryo transcoder is active (Kryo on the classpath, the
     * // default for this wrapper); when the stock SerializingTranscoder is active, the wrapper
     * // rejects a null value with IllegalArgumentException. A null key is always rejected.
     * cache.put("maybe-null", null, 60000); // returns true on success; stores a null value
     *
     * // Updating existing value
     * User existing = cache.get("user:456"); // returns null if not cached
     * if (existing != null) {
     *     existing.setEmail("new@example.com");      // mutate the retrieved object before re-storing
     *     cache.put("user:456", existing, 7200000); // 7200000ms -> 7200s (2-hour) TTL; returns true on success
     * }
     *
     * cache.put((String) null, user, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache; may be {@code null} when the Kryo transcoder is active
     *              (the default with Kryo on the classpath). With the stock spymemcached
     *              {@code SerializingTranscoder} (Kryo absent), a {@code null} value throws
     *              {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return {@code true} if the operation succeeded; {@code false} otherwise
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder, or if the operation
     *         fails or is cancelled, or the response wait times out or is interrupted
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    @Override
    public boolean put(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();
        checkKey(key);
        checkValue(value);
        final int expiration = toMemcachedExpiration(liveTime);
        final Future<Boolean> future;
        try {
            future = mc.set(key, expiration, value);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return Boolean.TRUE.equals(resultOf(future));
    }

    /**
     * Asynchronously stores an object in the cache with a specified time-to-live.
     * The returned Future can be used to check if the operation succeeded. This method returns
     * after validation, synchronous value serialization, and enqueueing without waiting for the
     * server response; enqueueing can still block briefly if the operation queue is full. The
     * liveTime is converted from milliseconds to seconds for Memcached (rounded up if not exact).
     * TTLs longer than 30 days are stored as an absolute Unix expiration timestamp rather than a
     * relative offset.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async set
     * ContinuableFuture<Boolean> storeFuture = cache.asyncPut("user:123", user, 3600000); // dispatched; never null
     * boolean stored = storeFuture.get();                                                 // blocks until complete; yields true on success
     * if (stored) {
     *     System.out.println("Set operation succeeded"); // printed when the store succeeded
     * }
     *
     * // Async set with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedStore = cache.asyncPut("user:456", anotherUser, 7200000); // dispatches the store
     * try {
     *     boolean storedInTime = timedStore.get(1000, TimeUnit.MILLISECONDS); // waits up to 1s for completion
     * } catch (TimeoutException e) {
     *     // The expired wait already completed the future as timed out; a store already sent may still apply.
     *     System.err.println("Set operation timed out"); // printed when the wait elapsed
     * }
     *
     * cache.asyncPut((String) null, user, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache; may be {@code null} when the Kryo transcoder is active
     *              (the default with Kryo on the classpath). With the stock spymemcached
     *              {@code SerializingTranscoder} (Kryo absent), a {@code null} value throws
     *              {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return a {@link ContinuableFuture} that will yield {@code true} on success or {@code false} on failure
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    public ContinuableFuture<Boolean> asyncPut(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();
        checkKey(key);
        checkValue(value);
        final int expiration = toMemcachedExpiration(liveTime);
        final Future<Boolean> future;
        try {
            future = mc.set(key, expiration, value);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new CancellationContractFuture<>(future));
    }

    /**
     * Compatibility alias for {@link #asyncPut(String, Object, long)}.
     *
     * @param key the cache key; must not be {@code null}
     * @param value the value to cache
     * @param liveTime the time-to-live in milliseconds
     * @return a future that completes with the storage result
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     * @deprecated use {@link #asyncPut(String, Object, long)}; retained with its original
     *             {@link Future} return descriptor for source and binary compatibility
     */
    @Deprecated(since = "2.8.5")
    public Future<Boolean> asyncSet(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        return asyncPut(key, value, liveTime);
    }

    /**
     * Adds an object to the cache only if the key doesn't already exist.
     * This operation is atomic and thread-safe across all distributed cache clients. The method blocks until
     * the operation completes or times out. If the key already exists, this operation will
     * fail and return {@code false}. The liveTime is converted from milliseconds to seconds
     * for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an absolute
     * Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Thread Safety:</b> This operation is atomic, ensuring that in concurrent scenarios, only one client
     * will successfully add the key while others will receive {@code false}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple conditional add
     * if (cache.add("user:123", user, 3600000)) {        // returns true only if "user:123" was absent
     *     System.out.println("User added successfully"); // printed when the key did not previously exist
     * } else {
     *     System.out.println("User already exists in cache"); // printed when add returned false (key present)
     * }
     *
     * // Install a shared entry only once (no read-then-write race)
     * boolean installed = cache.add("user:system", systemUser, 0); // no expiration; false when already present
     * System.out.println(installed ? "System user installed" : "System user already exists");
     *
     * cache.add((String) null, user, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache; may be {@code null} when the Kryo transcoder is active
     *              (the default with Kryo on the classpath). With the stock spymemcached
     *              {@code SerializingTranscoder} (Kryo absent), a {@code null} value throws
     *              {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return {@code true} if the object was added; {@code false} if the key already exists
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder, or if the operation
     *         fails or is cancelled, or the response wait times out or is interrupted
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    public boolean add(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();
        checkKey(key);
        checkValue(value);
        final int expiration = toMemcachedExpiration(liveTime);
        final Future<Boolean> future;
        try {
            future = mc.add(key, expiration, value);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return Boolean.TRUE.equals(resultOf(future));
    }

    /**
     * Asynchronously adds an object to the cache only if the key doesn't already exist.
     * This operation is atomic and thread-safe across all distributed cache clients. The method
     * returns after validation, synchronous value serialization, and enqueueing without waiting for
     * the server response; enqueueing can still block briefly if the operation queue is full. If the
     * key already exists, the Future will contain {@code false}. The liveTime is converted from
     * milliseconds to seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are
     * stored as an absolute Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Thread Safety:</b> This operation is atomic, ensuring that in concurrent scenarios, only one client
     * will successfully add the key while others will receive {@code false}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async add
     * ContinuableFuture<Boolean> addFuture = cache.asyncAdd("user:123", user, 3600000); // dispatched; never null
     * if (addFuture.get()) {                                                            // blocks; yields true only if the key was absent
     *     System.out.println("Added");                                                  // printed when the add succeeded
     * } else {
     *     System.out.println("Key already exists"); // printed when add yielded false
     * }
     *
     * // Async add with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedAdd = cache.asyncAdd("user:guest", guest, 1800000); // dispatches the add
     * try {
     *     boolean added = timedAdd.get(500, TimeUnit.MILLISECONDS); // waits up to 500ms
     *     System.out.println("Add successful: " + added); // true if the key was newly added
     * } catch (TimeoutException e) {
     *     // The expired wait already completed the future as timed out; an add already sent may still apply.
     * }
     *
     * cache.asyncAdd((String) null, user, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache; may be {@code null} when the Kryo transcoder is active
     *              (the default with Kryo on the classpath). With the stock spymemcached
     *              {@code SerializingTranscoder} (Kryo absent), a {@code null} value throws
     *              {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return a {@link ContinuableFuture} that will yield {@code true} if the add succeeded, or {@code false}
     *         if the key already exists
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    @Override
    public ContinuableFuture<Boolean> asyncAdd(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();
        checkKey(key);
        checkValue(value);
        final int expiration = toMemcachedExpiration(liveTime);
        final Future<Boolean> future;
        try {
            future = mc.add(key, expiration, value);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new CancellationContractFuture<>(future));
    }

    /**
     * Replaces an object in the cache only if the key already exists.
     * This operation is atomic and thread-safe across all distributed cache clients. The method blocks until
     * the operation completes or times out. If the key doesn't exist, this operation will
     * fail and return {@code false}. The liveTime is converted from milliseconds to seconds
     * for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an absolute
     * Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Thread Safety:</b> This operation is atomic, ensuring that updates are applied atomically even in
     * concurrent scenarios.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple replace operation
     * if (cache.replace("user:123", updatedUser, 3600000)) { // returns true only if "user:123" already exists
     *     System.out.println("User updated");                // printed when the key existed and was replaced
     * } else {
     *     System.out.println("User not found in cache"); // printed when replace returned false (key absent)
     * }
     *
     * // Update existing cache entry
     * User user = cache.get("user:456"); // returns null if not cached
     * if (user != null) {
     *     user.setLastAccess(System.currentTimeMillis()); // update the field before replacing
     *     if (cache.replace("user:456", user, 7200000)) { // 7200000ms -> 7200s TTL; true if the key existed
     *         System.out.println("User access time updated"); // printed on successful replace
     *     }
     * }
     *
     * cache.replace((String) null, updatedUser, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache; may be {@code null} when the Kryo transcoder is active
     *              (the default with Kryo on the classpath). With the stock spymemcached
     *              {@code SerializingTranscoder} (Kryo absent), a {@code null} value throws
     *              {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return {@code true} if the object was replaced; {@code false} if the key does not exist
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder, or if the operation
     *         fails or is cancelled, or the response wait times out or is interrupted
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    public boolean replace(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();
        checkKey(key);
        checkValue(value);
        final int expiration = toMemcachedExpiration(liveTime);
        final Future<Boolean> future;
        try {
            future = mc.replace(key, expiration, value);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return Boolean.TRUE.equals(resultOf(future));
    }

    /**
     * Asynchronously replaces an object in the cache only if the key already exists.
     * This operation is atomic and thread-safe across all distributed cache clients. The method
     * returns after validation, synchronous value serialization, and enqueueing without waiting for
     * the server response; enqueueing can still block briefly if the operation queue is full. If the
     * key doesn't exist, the Future will contain {@code false}. The liveTime is converted from
     * milliseconds to seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are
     * stored as an absolute Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Thread Safety:</b> This operation is atomic, ensuring that updates are applied atomically even in
     * concurrent scenarios.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async replace
     * ContinuableFuture<Boolean> replaceFuture = cache.asyncReplace("user:123", updatedUser, 3600000); // dispatched; never null
     * boolean replaced = replaceFuture.get();                                                          // true only if the key already existed
     * if (replaced) {
     *     System.out.println("Replaced successfully"); // printed when the replace succeeded
     * }
     *
     * // Async replace with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedReplace = cache.asyncReplace("user:admin", updatedAdmin, 86400000); // dispatches the replace
     * try {
     *     boolean replacedInTime = timedReplace.get(1000, TimeUnit.MILLISECONDS); // waits up to 1s
     *     System.out.println("Admin replaced: " + replacedInTime); // true if the key existed
     * } catch (TimeoutException e) {
     *     // The expired wait already completed the future as timed out; a replace already sent may still apply.
     * }
     *
     * cache.asyncReplace((String) null, updatedUser, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache; may be {@code null} when the Kryo transcoder is active
     *              (the default with Kryo on the classpath). With the stock spymemcached
     *              {@code SerializingTranscoder} (Kryo absent), a {@code null} value throws
     *              {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return a {@link ContinuableFuture} that will yield {@code true} if the replacement succeeded, or
     *         {@code false} if the key does not exist
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         if {@code value} is {@code null} while the stock SerializingTranscoder is active;
     *         if {@code liveTime} exceeds the supported relative or absolute expiration range; or if
     *         the encoded value exceeds the active transcoder's maximum item size
     * @throws RuntimeException if {@code value} cannot be serialized by the active transcoder
     * @throws StackOverflowError if the active Kryo transcoder encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    @Override
    public ContinuableFuture<Boolean> asyncReplace(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();
        checkKey(key);
        checkValue(value);
        final int expiration = toMemcachedExpiration(liveTime);
        final Future<Boolean> future;
        try {
            future = mc.replace(key, expiration, value);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new CancellationContractFuture<>(future));
    }

    /**
     * Removes an object from the cache.
     * The method blocks until the operation completes or times out. The return value reflects the
     * server's response: {@code true} when the key existed and was removed (a {@code DELETED}
     * response), {@code false} when the key was not found ({@code NOT_FOUND}).
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     * The implementation handles concurrent access safely across distributed cache clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple delete
     * boolean success = cache.remove("user:123");    // true if the key existed and was removed, false if absent
     * System.out.println("Key removed: " + success); // prints "Key removed: true" or "Key removed: false"
     *
     * // Delete after update
     * User user = cache.get("user:456"); // returns null if not cached
     * if (user != null && user.isInactive()) {
     *     cache.remove("user:456"); // returns true if the key existed
     * }
     *
     * // Delete multiple keys
     * String[] keysToDelete = {"session:1", "session:2", "session:3"};
     * Arrays.stream(keysToDelete).forEach(cache::remove); // deletes each key in turn
     *
     * // Invalidate cache on entity update
     * void updateUser(User user) {
     *     database.save(user); // persist to the source of truth first
     *     cache.remove("user:" + user.getId());   // invalidate cache; returns true if the entry existed
     * }
     *
     * cache.remove((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be removed; must not be {@code null}
     * @return {@code true} if the key existed and was removed; {@code false} if the key was not found
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted
     */
    @Override
    public boolean remove(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        final Future<Boolean> future;
        try {
            future = mc.delete(key);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return Boolean.TRUE.equals(resultOf(future));
    }

    /**
     * Asynchronously removes an object from the cache.
     * The method returns after validation and enqueueing without waiting for the server response;
     * enqueueing can still block briefly if the operation queue is full. The returned Future yields
     * {@code true} when the key existed and was removed (a {@code DELETED} response), or
     * {@code false} when the key was not found ({@code NOT_FOUND}).
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async delete
     * ContinuableFuture<Boolean> removeFuture = cache.asyncRemove("user:123"); // dispatched; never null
     * boolean deleted = removeFuture.get();                                    // true if the key existed, false if absent
     * if (deleted) {
     *     System.out.println("Delete operation acknowledged"); // printed when the key was removed
     * }
     *
     * // Async delete with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedRemove = cache.asyncRemove("session:abc"); // dispatches the delete
     * try {
     *     boolean deletedInTime = timedRemove.get(500, TimeUnit.MILLISECONDS); // waits up to 500ms
     *     System.out.println("Session deleted: " + deletedInTime); // true if the key existed
     * } catch (TimeoutException e) {
     *     // The expired wait already completed the future as timed out; a delete already sent may still apply.
     * }
     *
     * cache.asyncRemove((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be removed; must not be {@code null}
     * @return a {@link ContinuableFuture} that will yield {@code true} if the key existed and was removed, or
     *         {@code false} if the key was not found
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     */
    public ContinuableFuture<Boolean> asyncRemove(final String key) throws IllegalStateException, IllegalArgumentException {
        assertNotShutdown();
        checkKey(key);
        final Future<Boolean> future;
        try {
            future = mc.delete(key);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new CancellationContractFuture<>(future));
    }

    /**
     * Compatibility alias for {@link #asyncRemove(String)}.
     *
     * @param key the cache key to remove; must not be {@code null}
     * @return a future that completes with {@code true} when the key was removed, or {@code false}
     *         when it was absent
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @deprecated use {@link #asyncRemove(String)}; retained with its original {@link Future}
     *             return descriptor for source and binary compatibility
     */
    @Deprecated(since = "2.8.5")
    public Future<Boolean> asyncDelete(final String key) throws IllegalStateException, IllegalArgumentException {
        return asyncRemove(key);
    }

    /**
     * Atomically increments a numeric value by 1.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Only works with string
     * representations of 64-bit unsigned integers stored in Memcached. The value must be stored as a
     * decimal string representation. Although memcached counters are unsigned 64-bit, this client
     * parses responses as a signed {@code long}: keep counter values below 2<sup>63</sup> — a stored
     * value at or above that is valid to the server but unparseable by the client, and every
     * subsequent access fails and tears down the connection.
     *
     * <p><b>Thread Safety:</b> This operation is atomic and thread-safe across all distributed cache clients.
     * Multiple concurrent increment operations are guaranteed to be serialized correctly,
     * ensuring no increments are lost.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple counter
     * long pageViews = cache.incr("page:views"); // returns value+1, or -1 if "page:views" does not exist
     * if (pageViews != -1) {
     *     System.out.println("Page views: " + pageViews); // printed when the key existed
     * } else {
     *     // Initialize the counter via the auto-seeding overload. Do NOT seed counters with
     *     // put(key, "1", ...): put() serializes through the configured transcoder (Kryo when
     *     // available), producing bytes that memcached's native incr/decr cannot mutate.
     *     pageViews = cache.incr("page:views", 1, 1); // seeds absent key with 1; returns 1
     * }
     *
     * // Rate limiting (auto-seeding overload initializes absent keys)
     * String key = "rate:limit:" + userId;
     * long attempts = cache.incr(key, 1, 1, 60000); // seeds absent key with 1 (60s TTL); else returns value+1
     * if (attempts > MAX_ATTEMPTS) {
     *     throw new RateLimitException("Too many requests");
     * }
     *
     * cache.incr((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be incremented; must not be {@code null}
     * @return the value after the increment, or {@code -1} if the key does not exist
     *         (the client maps memcached's {@code NOT_FOUND} response to {@code -1})
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long incr(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        // See get(String): resultOf preserves the interrupt flag, unlike the sync client call.
        // It also surfaces errored/cancelled operations as RuntimeException instead of the
        // ambiguous -1 the sync client returns for ANY failure, so -1 reliably means "absent".
        final Future<Long> future;
        try {
            future = mc.asyncIncr(key, 1);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return resultOf(future);
    }

    /**
     * Atomically increments a numeric value by a specified amount.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Only works with string
     * representations of 64-bit unsigned integers stored in Memcached. The value must be stored as a
     * decimal string representation. Although memcached counters are unsigned 64-bit, this client
     * parses responses as a signed {@code long}: keep counter values below 2<sup>63</sup> — a stored
     * value at or above that is valid to the server but unparseable by the client, and every
     * subsequent access fails and tears down the connection.
     *
     * <p><b>Thread Safety:</b> This operation is atomic and thread-safe across all distributed cache clients.
     * Multiple concurrent increment operations are guaranteed to be serialized correctly,
     * ensuring no increments are lost.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Game score increment
     * long score = cache.incr("player:score", 10); // returns value+10, or -1 if the key is absent
     * if (score != -1) {
     *     System.out.println("New score: " + score); // printed when the key existed
     * } else {
     *     // Initialize via the auto-seeding overload. Do NOT seed counters with put(): it
     *     // serializes through the configured transcoder (Kryo when available), producing
     *     // bytes that memcached's native incr/decr cannot mutate.
     *     score = cache.incr("player:score", 10, 10); // seeds absent key with 10; returns 10
     * }
     *
     * // Batch processing counter
     * long processed = cache.incr("batch:processed", 100); // returns value+100, or -1 if absent
     *
     * // Points system
     * int points = calculatePoints(action);
     * long totalPoints = cache.incr("user:points:" + userId, points); // returns value+points, or -1 if absent
     *
     * // Bandwidth tracking
     * long bytesTransferred = cache.incr("bandwidth:today", fileSize); // returns value+fileSize, or -1 if absent
     * if (bytesTransferred > QUOTA) {
     *     logger.warn("Bandwidth quota exceeded"); // emitted when the running total exceeds QUOTA
     * }
     *
     * cache.incr("counter", -1);        // throws IllegalArgumentException (delta must be non-negative)
     * cache.incr((String) null, 1);     // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be incremented; must not be {@code null}
     * @param delta the amount by which to increment the value; must be non-negative
     * @return the value after the increment, or {@code -1} if the key does not exist
     *         (the client maps memcached's {@code NOT_FOUND} response to {@code -1})
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long incr(final String key, final long delta) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        // See incr(String): resultOf preserves the interrupt flag and disambiguates -1.
        final Future<Long> future;
        try {
            future = mc.asyncIncr(key, delta);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return resultOf(future);
    }

    /**
     * Increments a numeric value, initializing it to {@code defaultValue} when the key
     * doesn't exist. The newly-created entry will not expire (this implementation passes {@code 0}
     * as the expiration to Memcached, which means "no expiration").
     *
     * <p><b>Memcached-Specific Behavior:</b> Unlike {@link #incr(String)} and {@link #incr(String, long)},
     * which return {@code -1} when the key is absent, this overload first-writes the key with
     * {@code defaultValue} when missing. Per this wrapper's ASCII-protocol seeding contract,
     * <b>the increment is NOT applied on the initial insert</b>: when the key is absent the stored
     * value is {@code defaultValue} and that same {@code defaultValue} is returned (not
     * {@code defaultValue + delta}). The {@code delta} only takes effect on subsequent calls when the
     * key already exists. Values are stored as 64-bit unsigned integers in decimal string format;
     * keep seeds and accumulated values below 2<sup>63</sup> (see {@link #incr(String, long)}).
     *
     * <p><b>Thread Safety:</b> Each increment and conditional insert is atomic on the server, but
     * the complete lookup, initialization, and retry sequence is not a transaction. A competing
     * initialization causes one increment retry; a deletion or expiration before that retry can
     * leave the key absent and cause this method to return {@code -1}. Each of the up to three
     * sequential requests (increment, seeding add, retried increment) waits up to the operation
     * timeout on its own, and before that wait starts it may block entering the client's operation
     * queue while the queue is full (up to spymemcached's default op-queue block time of 10 seconds
     * per request). A call can therefore take up to three times the sum of those two bounds.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // First call when key is absent: stores 0, returns 0 (delta is NOT applied on init).
     * long count = cache.incr("counter:views", 1, 0); // seeds absent key with 0 (exp 0); returns 0
     * // Subsequent call: existing value 0 is incremented by 1, returns 1.
     * count = cache.incr("counter:views", 1, 0); // returns 1 (existing 0 + delta 1)
     *
     * // Auto-initializing counter
     * long requestCount = cache.incr("api:requests:" + endpoint, 1, 0);  // first call returns defaultValue 0
     * System.out.println("Request " + requestCount + " to " + endpoint); // prints the post-operation count
     *
     * cache.incr("counter", -1, 0L);    // throws IllegalArgumentException (delta must be non-negative)
     * cache.incr((String) null, 1, 0L); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be incremented; must not be {@code null}
     * @param delta the amount by which to increment the value when the key already exists;
     *              must be non-negative
     * @param defaultValue the initial value to set if the key does not exist; on first-write this
     *                     value is stored verbatim ({@code delta} is NOT added on insert)
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value plus {@code delta};
     *         {@code -1} if the key could neither be found nor seeded (e.g., deleted concurrently
     *         between the seeding attempt and the retry)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long incr(final String key, final long delta, final long defaultValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        // Memcached counters are unsigned 64-bit decimals; a negative seed would be stored as
        // e.g. "-5", which native incr/decr cannot mutate - the same counter-poisoning (plus
        // connection-teardown-per-call) failure mode the ASCII seeding exists to prevent.
        N.checkArgNotNegative(defaultValue, cs.defaultValue);
        // Memcached's "no expiration" sentinel is 0, NOT -1: memcached treats a negative seed
        // expiration as an absolute time in the past, so the counter would be re-seeded on every call.
        return mutateWithAsciiSeed(true, key, delta, defaultValue, 0);
    }

    /**
     * Increments a numeric value, initializing it to {@code defaultValue} with the given
     * expiration when the key doesn't exist. The {@code liveTime} is converted from milliseconds to
     * seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an
     * absolute Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Memcached-Specific Behavior:</b> Unlike {@link #incr(String)} and {@link #incr(String, long)},
     * which return {@code -1} when the key is absent, this overload first-writes the key with
     * {@code defaultValue} when missing. Per this wrapper's ASCII-protocol seeding contract,
     * <b>the increment is NOT applied on the initial insert</b>: when the key is absent the stored
     * value is {@code defaultValue} and that same {@code defaultValue} is returned (not
     * {@code defaultValue + delta}). The {@code delta} only takes effect on subsequent calls when the
     * key already exists. Values are stored as 64-bit unsigned integers in decimal string format;
     * keep seeds and accumulated values below 2<sup>63</sup> (see {@link #incr(String, long)}).
     *
     * <p><b>Thread Safety:</b> Each increment and conditional insert is atomic on the server, but
     * the complete lookup, initialization, and retry sequence is not a transaction. A competing
     * initialization causes one increment retry; a deletion or expiration before that retry can
     * leave the key absent and cause this method to return {@code -1}. Each of the up to three
     * sequential requests (increment, seeding add, retried increment) waits up to the operation
     * timeout on its own, and before that wait starts it may block entering the client's operation
     * queue while the queue is full (up to spymemcached's default op-queue block time of 10 seconds
     * per request). A call can therefore take up to three times the sum of those two bounds.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Hourly counter that expires after 1 hour. First call when key is absent stores 0 and
     * // returns 0; subsequent calls increment by 1.
     * long count = cache.incr("counter:hourly", 1, 0, 3600000); // 3600000ms -> 3600s TTL; first call returns 0
     * System.out.println("Hourly count: " + count);             // prints the post-operation count
     *
     * // Daily quota counter
     * long dailyRequests = cache.incr("quota:daily:" + userId, 1, 0, 86400000); // 86400000ms -> 86400s TTL; first call returns 0
     * if (dailyRequests > DAILY_LIMIT) {
     *     throw new QuotaExceededException("Daily limit reached");
     * }
     *
     * cache.incr("counter", -1, 0L, 1000L);    // throws IllegalArgumentException (delta must be non-negative)
     * cache.incr((String) null, 1, 0L, 1000L); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be incremented; must not be {@code null}
     * @param delta the amount by which to increment the value when the key already exists;
     *              must be non-negative
     * @param defaultValue the initial value to set if the key does not exist; on first-write this
     *                     value is stored verbatim ({@code delta} is NOT added on insert)
     * @param liveTime the time-to-live in milliseconds for the key ({@code 0} or negative means no
     *                 expiration); a positive value is converted to seconds, rounded up if not exact;
     *                 values over 30 days are stored as an absolute expiration timestamp. A TTL whose
     *                 absolute expiration would exceed epoch second 2^31-1 (January 2038) is rejected
     *                 with {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value plus {@code delta};
     *         {@code -1} if the key could neither be found nor seeded (e.g., deleted concurrently
     *         between the seeding attempt and the retry)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative; or if
     *         {@code liveTime} exceeds the supported relative or absolute expiration range
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long incr(final String key, final long delta, final long defaultValue, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        N.checkArgNotNegative(defaultValue, cs.defaultValue); // see incr(String, long, long)
        return mutateWithAsciiSeed(true, key, delta, defaultValue, toMemcachedExpiration(liveTime));
    }

    /**
     * Atomically decrements a numeric value by 1.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Values cannot go below 0
     * (Memcached prevents underflow - attempting to decrement 0 results in 0, not a negative value).
     * Only works with string representations of 64-bit unsigned integers stored in Memcached. The value
     * must be stored as a decimal string representation, and must be below 2<sup>63</sup> — a stored
     * value at or above that is valid to the server but unparseable by this client, and every
     * subsequent access fails and tears down the connection.
     *
     * <p><b>Thread Safety:</b> This operation is atomic and thread-safe across all distributed cache clients.
     * Multiple concurrent decrement operations are guaranteed to be serialized correctly,
     * ensuring no decrements are lost.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Token bucket rate limiting (the auto-seeding overload initializes absent keys; never
     * // seed counters with put() - it stores transcoder-encoded bytes that incr/decr cannot mutate)
     * long remainingTokens = cache.decr("api:tokens:" + userId, 1, 100, 60000); // seeds absent key with 100 (60s TTL)
     * if (remainingTokens == 0) {
     *     throw new RateLimitException("Rate limit exceeded");
     * }
     *
     * // Inventory management
     * long stock = cache.decr("product:stock:123"); // returns value-1 (never below 0), or -1 if absent
     * if (stock == -1) {
     *     // Handle key not found
     *     throw new KeyNotFoundException();
     * } else if (stock == 0) {
     *     // Memcached prevents going below 0
     *     throw new OutOfStockException();
     * }
     *
     * cache.decr((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented; must not be {@code null}
     * @return the value after the decrement (cannot be negative due to Memcached's underflow
     *         clamping), or {@code -1} if the key does not exist
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long decr(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        // See incr(String): resultOf preserves the interrupt flag and disambiguates -1.
        final Future<Long> future;
        try {
            future = mc.asyncDecr(key, 1);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return resultOf(future);
    }

    /**
     * Atomically decrements a numeric value by a specified amount.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Values cannot go below 0
     * (Memcached prevents underflow - if delta is larger than the current value, the result will be 0, not negative).
     * Only works with string representations of 64-bit unsigned integers stored in Memcached. The value
     * must be stored as a decimal string representation, and must be below 2<sup>63</sup> — a stored
     * value at or above that is valid to the server but unparseable by this client, and every
     * subsequent access fails and tears down the connection.
     *
     * <p><b>Thread Safety:</b> This operation is atomic and thread-safe across all distributed cache clients.
     * Multiple concurrent decrement operations are guaranteed to be serialized correctly,
     * ensuring no decrements are lost.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Bulk inventory decrement (the auto-seeding overload initializes absent keys; never seed
     * // counters with put() - it stores transcoder-encoded bytes that incr/decr cannot mutate, and
     * // counters cannot be read back with get())
     * long inventory = cache.decr("product:stock:456", 5); // returns value-5 (clamped at 0), or -1 if absent
     * if (inventory == -1) {
     *     // Key doesn't exist
     *     throw new KeyNotFoundException();
     * } else if (inventory == 0) {
     *     // Either reached 0 or underflow prevented (delta > original value)
     *     System.out.println("Inventory depleted or insufficient"); // printed when the result clamped to 0
     * } else {
     *     System.out.println("Remaining inventory: " + inventory); // prints the post-decrement value
     * }
     *
     * // API quota management
     * int requestCost = calculateCost(request);
     * long quotaRemaining = cache.decr("quota:" + apiKey, requestCost); // returns value-requestCost (>=0), or -1 if absent
     * if (quotaRemaining == -1) {
     *     throw new KeyNotFoundException();
     * } else if (quotaRemaining == 0) {
     *     // Quota exhausted or exceeded
     *     throw new QuotaExceededException();
     * }
     *
     * cache.decr("counter", -1);    // throws IllegalArgumentException (delta must be non-negative)
     * cache.decr((String) null, 1); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented; must not be {@code null}
     * @param delta the amount by which to decrement the value; must be non-negative
     * @return the value after the decrement (cannot be negative due to Memcached's underflow
     *         clamping), or {@code -1} if the key does not exist
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long decr(final String key, final long delta) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        // See incr(String): resultOf preserves the interrupt flag and disambiguates -1.
        final Future<Long> future;
        try {
            future = mc.asyncDecr(key, delta);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return resultOf(future);
    }

    /**
     * Decrements a numeric value, initializing it to {@code defaultValue} when the key
     * doesn't exist. The newly-created entry will not expire (this implementation passes {@code 0}
     * as the expiration to Memcached, which means "no expiration").
     *
     * <p><b>Memcached-Specific Behavior:</b> Unlike {@link #decr(String)} and {@link #decr(String, long)},
     * which return {@code -1} when the key is absent, this overload first-writes the key with
     * {@code defaultValue} when missing. Per this wrapper's ASCII-protocol seeding contract,
     * <b>the decrement is NOT applied on the initial insert</b>: when the key is absent the stored
     * value is {@code defaultValue} and that same {@code defaultValue} is returned (not
     * {@code defaultValue - delta}). The {@code delta} only takes effect on subsequent calls when the
     * key already exists. Values cannot go below {@code 0} (Memcached clamps underflow). Values are
     * stored as 64-bit unsigned integers in decimal string format; keep seeds and accumulated values
     * below 2<sup>63</sup> (see {@link #decr(String, long)}).
     *
     * <p><b>Thread Safety:</b> Each decrement and conditional insert is atomic on the server, but
     * the complete lookup, initialization, and retry sequence is not a transaction. A competing
     * initialization causes one decrement retry; a deletion or expiration before that retry can
     * leave the key absent and cause this method to return {@code -1}. Each of the up to three
     * sequential requests (decrement, seeding add, retried decrement) waits up to the operation
     * timeout on its own, and before that wait starts it may block entering the client's operation
     * queue while the queue is full (up to spymemcached's default op-queue block time of 10 seconds
     * per request). A call can therefore take up to three times the sum of those two bounds.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // First call when key is absent: stores 100, returns 100 (delta NOT applied on init).
     * long remaining = cache.decr("inventory:item123", 1, 100); // seeds absent key with 100 (exp 0); returns 100
     * // Subsequent call: existing value 100 is decremented by 1, returns 99.
     * remaining = cache.decr("inventory:item123", 1, 100); // returns 99 (existing 100 - delta 1)
     *
     * // Auto-initializing quota
     * long quotaRemaining = cache.decr("quota:user:" + userId, 1, 1000); // first call returns defaultValue 1000
     * if (quotaRemaining == 0) {
     *     System.out.println("Quota exhausted"); // printed when the value clamped to 0
     * }
     *
     * cache.decr("counter", -1, 0L);    // throws IllegalArgumentException (delta must be non-negative)
     * cache.decr((String) null, 1, 0L); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented; must not be {@code null}
     * @param delta the amount by which to decrement the value when the key already exists;
     *              must be non-negative
     * @param defaultValue the initial value to set if the key does not exist; on first-write this
     *                     value is stored verbatim ({@code delta} is NOT subtracted on insert)
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value minus {@code delta},
     *         clamped at {@code 0}; {@code -1} if the key could neither be found nor seeded
     *         (e.g., deleted concurrently between the seeding attempt and the retry)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long decr(final String key, final long delta, final long defaultValue) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        N.checkArgNotNegative(defaultValue, cs.defaultValue); // see incr(String, long, long)
        // See incr(String, long, long): Memcached's "no expiration" sentinel is 0, not -1. A -1 seed
        // expiration would store the auto-initialized value already-expired, re-seeding every call.
        return mutateWithAsciiSeed(false, key, delta, defaultValue, 0);
    }

    /**
     * Decrements a numeric value, initializing it to {@code defaultValue} with the given
     * expiration when the key doesn't exist. The {@code liveTime} is converted from milliseconds to
     * seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an
     * absolute Unix expiration timestamp rather than a relative offset.
     *
     * <p><b>Memcached-Specific Behavior:</b> Unlike {@link #decr(String)} and {@link #decr(String, long)},
     * which return {@code -1} when the key is absent, this overload first-writes the key with
     * {@code defaultValue} when missing. Per this wrapper's ASCII-protocol seeding contract,
     * <b>the decrement is NOT applied on the initial insert</b>: when the key is absent the stored
     * value is {@code defaultValue} and that same {@code defaultValue} is returned (not
     * {@code defaultValue - delta}). The {@code delta} only takes effect on subsequent calls when the
     * key already exists. Values cannot go below {@code 0} (Memcached clamps underflow). Values are
     * stored as 64-bit unsigned integers in decimal string format; keep seeds and accumulated values
     * below 2<sup>63</sup> (see {@link #decr(String, long)}).
     *
     * <p><b>Thread Safety:</b> Each decrement and conditional insert is atomic on the server, but
     * the complete lookup, initialization, and retry sequence is not a transaction. A competing
     * initialization causes one decrement retry; a deletion or expiration before that retry can
     * leave the key absent and cause this method to return {@code -1}. Each of the up to three
     * sequential requests (decrement, seeding add, retried decrement) waits up to the operation
     * timeout on its own, and before that wait starts it may block entering the client's operation
     * queue while the queue is full (up to spymemcached's default op-queue block time of 10 seconds
     * per request). A call can therefore take up to three times the sum of those two bounds.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Daily quota that expires after 24 hours. First call when key is absent stores 1000 and
     * // returns 1000; subsequent calls decrement by 1.
     * long remaining = cache.decr("quota:user:123", 1, 1000, 86400000); // 86400000ms -> 86400s TTL; first call returns 1000
     * System.out.println("Remaining quota: " + remaining);              // prints the post-operation value
     *
     * // Hourly rate limit
     * long hourlyLimit = cache.decr("rate:hourly:" + userId, 1, 100, 3600000); // 3600000ms -> 3600s TTL; first call returns 100
     * if (hourlyLimit == 0) {
     *     throw new RateLimitException("Hourly limit reached");
     * }
     *
     * cache.decr("counter", -1, 0L, 1000L);    // throws IllegalArgumentException (delta must be non-negative)
     * cache.decr((String) null, 1, 0L, 1000L); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented; must not be {@code null}
     * @param delta the amount by which to decrement the value when the key already exists;
     *              must be non-negative
     * @param defaultValue the initial value to set if the key does not exist; on first-write this
     *                     value is stored verbatim ({@code delta} is NOT subtracted on insert)
     * @param liveTime the time-to-live in milliseconds for the key ({@code 0} or negative means no
     *                 expiration); a positive value is converted to seconds, rounded up if not exact;
     *                 values over 30 days are stored as an absolute expiration timestamp. A TTL whose
     *                 absolute expiration would exceed epoch second 2^31-1 (January 2038) is rejected
     *                 with {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value minus {@code delta},
     *         clamped at {@code 0}; {@code -1} if the key could neither be found nor seeded
     *         (e.g., deleted concurrently between the seeding attempt and the retry)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative; or if
     *         {@code liveTime} exceeds the supported relative or absolute expiration range
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long decr(final String key, final long delta, final long defaultValue, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        N.checkArgNotNegative(defaultValue, cs.defaultValue); // see incr(String, long, long)
        return mutateWithAsciiSeed(false, key, delta, defaultValue, toMemcachedExpiration(liveTime));
    }

    /**
     * Implements incr/decr-with-default on the ASCII protocol without going through spymemcached's
     * {@code mutateWithDefault}, which seeds an absent key via the client's <em>default</em>
     * transcoder. With the {@link KryoTranscoder} installed (the default when Kryo is on the
     * classpath), that seed is stored as a Kryo-encoded blob that memcached's native incr/decr
     * cannot mutate — every subsequent call then fails with {@code CLIENT_ERROR cannot increment
     * or decrement non-numeric value} and tears down the connection. Instead, the seed is written
     * here with an atomic {@code add} using {@link #ASCII_COUNTER_TRANSCODER} (raw ASCII decimal),
     * the only representation native incr/decr can operate on.
     *
     * <p>Semantics mirror memcached's incr-with-default: when the key is absent, the stored value
     * is {@code defaultValue} and that same value is returned — the delta is NOT applied on the
     * initial insert.
     *
     * <p>Bound: memcached counters are unsigned 64-bit, but spymemcached parses every mutate
     * response with {@code Long.parseLong}; a counter at or above 2<sup>63</sup> throws a
     * {@code NumberFormatException} inside the client's IO thread, which tears down (and
     * reconnects) the whole connection on every access to that key. Validation here cannot prevent
     * accumulated increments from crossing that bound, so the public counter docs instruct callers
     * to keep seeds and values below 2<sup>63</sup> (at most {@code Long.MAX_VALUE}).
     *
     * @param isIncrement {@code true} for incr, {@code false} for decr
     * @param key the counter key, already validated by the calling public method
     * @param delta the non-negative mutation amount, already validated by the calling public method
     * @param defaultValue the seed stored when the key is absent; already validated as non-negative
     *                     by the calling public method
     * @param expiration the memcached expiration for the seed (already converted via
     *                   {@link #toMemcachedExpiration(long)}; {@code 0} = no expiration)
     * @return the post-operation value, or {@code -1} if the key could neither be found nor seeded
     *         (e.g., deleted concurrently between the seeding attempt and the retry)
     * @throws IllegalStateException if an operation cannot be enqueued because the underlying client is
     *         shutting down, the operation queue remains full beyond the client's maximum block time, or
     *         the calling thread is interrupted before or while waiting for queue space
     * @throws RuntimeException if an operation times out, fails, or is cancelled, if the calling thread is
     *         interrupted while waiting, or if the key holds a value that is not an ASCII decimal counter
     */
    private long mutateWithAsciiSeed(final boolean isIncrement, final String key, final long delta, final long defaultValue, final int expiration)
            throws IllegalStateException, RuntimeException {
        // The async variants + resultOf preserve the interrupt flag and surface errored or
        // cancelled operations as RuntimeException, so -1 here reliably means "key absent".
        final Future<Long> firstFuture;
        try {
            firstFuture = isIncrement ? mc.asyncIncr(key, delta) : mc.asyncDecr(key, delta);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        long result = resultOf(firstFuture);

        if (result == -1) {
            // Re-check shutdown before each follow-up step so a mutation that observed the key as
            // absent does not start new work once disconnect() has published isShutdown. This only
            // narrows the race: the check and the enqueue are not atomic, so a step that passes the
            // check just before a concurrent graceful disconnect(timeout) can still be enqueued
            // behind its waitForQueues no-op barrier (spymemcached refuses enqueues only after that
            // wait, once its connection is shut down) and then be abandoned when the client closes.
            assertNotShutdown();

            // Key absent: seed it atomically (add succeeds only if still absent).
            final Future<Boolean> addFuture;
            try {
                addFuture = mc.add(key, expiration, String.valueOf(defaultValue), ASCII_COUNTER_TRANSCODER);
            } catch (final IllegalStateException e) {
                throw tagInterruptedEnqueue(e);
            }
            if (Boolean.TRUE.equals(resultOf(addFuture))) {
                return defaultValue;
            }

            assertNotShutdown();

            // Another thread seeded the key concurrently; apply the mutation to the existing value.
            final Future<Long> retryFuture;
            try {
                retryFuture = isIncrement ? mc.asyncIncr(key, delta) : mc.asyncDecr(key, delta);
            } catch (final IllegalStateException e) {
                throw tagInterruptedEnqueue(e);
            }
            result = resultOf(retryFuture);
        }

        return result;
    }

    /**
     * Requests an immediate flush from every connected Memcached server.
     * Each server that accepts the operation removes all of its keys. The method blocks until the
     * flush completes or times out. Use with extreme caution in production environments
     * as this is a destructive operation that cannot be undone.
     *
     * <p><b>Partial flushes:</b> the command is enqueued to each server in turn, so if enqueueing
     * fails for one server of a multi-server configuration, servers enqueued before it can still be
     * flushed although this method throws. If the response wait times out or is interrupted, the
     * flush is cancelled, which stops it only on servers it has not been sent to yet. After either
     * failure, some servers may have been flushed and others not.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. A server that accepts the command makes
     * the flush visible to all of its clients immediately; the invalidated data cannot be recovered.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // WARNING: This can remove ALL data from every configured cache server!
     * cache.flushAll();                              // blocks for spymemcached's aggregate result; see multi-server caveat below
     * System.out.println("Flush command completed"); // verify servers individually if full-cluster proof is required
     *
     * // Safe usage in testing
     * @AfterEach
     * public void cleanupCache() {
     *     if (isTestEnvironment()) {
     *         cache.flushAll(); // requests a flush from every configured server
     *     }
     * }
     *
     * // Production usage with confirmation
     * public void clearCache(String confirmationToken) {
     *     if (!"CONFIRM_FLUSH_ALL".equals(confirmationToken)) {
     *         throw new IllegalArgumentException("Invalid confirmation");
     *     }
     *     logger.warn("Flushing all cache data"); // audit the impending destructive flush
     *     cache.flushAll(); // requests a flush from every configured server
     *     auditLog.record("CACHE_FLUSH_ALL", user); // record the destructive action
     * }
     * }</pre>
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, if the flush
     *         operations cannot be enqueued because an operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space, or if the flush is
     *         not reported successful. Note that with multiple servers, spymemcached aggregates the per-server
     *         outcomes into a single last-writer-wins flag, so one server's failure can be masked by a later
     *         server's success; the exception is therefore guaranteed only for single-server configurations
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted
     */
    @Override
    public void flushAll() throws IllegalStateException, RuntimeException {
        assertNotShutdown();
        final Future<Boolean> future;
        try {
            future = mc.flush();
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        if (!Boolean.TRUE.equals(resultOf(future))) {
            throw new IllegalStateException("The Memcached flush was not reported successful");
        }
    }

    /**
     * Asynchronously requests a flush from every connected Memcached server. The method returns
     * after enqueueing without waiting for server responses; enqueueing can still block briefly if
     * the operation queue is full. The returned Future can be used to check when the operation
     * completes. Each server that accepts the destructive command invalidates all of its keys, and
     * the operation cannot be undone. Use with extreme caution in production.
     *
     * <p><b>Multi-server and error-reporting limitations:</b> spymemcached stores each server callback
     * into one shared result flag, so the last callback wins, and its flush future leaves the
     * per-operation error/timeout reference unset — server errors and unsent write-queue timeouts
     * therefore surface as {@code false} (or can be masked by another server's {@code true}) rather
     * than as an {@link ExecutionException}. In a multi-server configuration, {@code true}
     * means the final response was successful; it does not prove that every server accepted the
     * flush. A {@code false} result likewise reflects the final response rather than a full tally.
     * As described for {@link #flushAll()}, an enqueue failure can leave earlier servers flushed, and
     * cancelling the returned future stops the flush only on servers it has not been sent to yet.
     * A cancellation that reaches the flush makes {@code cancel} return {@code true} even when every
     * server had already been sent the command (spymemcached marks those operations cancelled but
     * reports {@code false}); a flush that has already completed cannot be cancelled, and its
     * {@code cancel} returns {@code false} without touching it.
     * No-argument {@link Future#get()} waits for server responses up to the configured operation timeout.
     * If the wait expires and a reply is already available during cleanup, the future keeps that result.
     * Otherwise the first caller to attempt cancellation rethrows spymemcached's {@code RuntimeException}
     * with its {@link TimeoutException} cause. Later callers see a {@link CancellationException} caused
     * by that failure, or an {@link ExecutionException} wrapping it if cancellation did not take effect.
     * An interrupt during cleanup throws {@link InterruptedException} with the wait failure suppressed.
     * A caller-timed {@code get(timeout, unit)} never cancels the flush. It throws {@link TimeoutException}
     * if its budget expires while cancellation is still being recorded. Once recorded, every get
     * reports the same outcome. Independently running spymemcached callbacks hold per-operation
     * monitors and can delay status checks or a poll for an immediately available result.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe but its effects are visible immediately to all clients
     * once the flush completes.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple async flush
     * ContinuableFuture<Boolean> flushFuture = cache.asyncFlushAll(); // dispatched; never null
     * boolean flushed = flushFuture.get();                            // see the multi-server result limitation above
     * if (flushed) {
     *     System.out.println("Final server callback reported success");
     * }
     *
     * // Async flush with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedFlush = cache.asyncFlushAll(); // dispatches the flush
     * try {
     *     boolean flushedInTime = timedFlush.get(2000, TimeUnit.MILLISECONDS); // waits up to 2s
     *     System.out.println("Flush completed: " + flushedInTime); // final callback's result
     * } catch (TimeoutException e) {
     *     timedFlush.cancel(true); // stops the flush on servers it was not sent to yet; others stay flushed
     *     logger.warn("Flush operation timed out"); // emitted if the result was not ready within 2s
     * }
     * }</pre>
     *
     * @return a {@link ContinuableFuture} that yields the final server callback's result; for one
     *         server, {@code true} means the flush was accepted and {@code false} means it was not
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     */
    @Override
    public ContinuableFuture<Boolean> asyncFlushAll() throws IllegalStateException {
        assertNotShutdown();
        final Future<Boolean> future;
        try {
            future = mc.flush();
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new FlushFuture(future));
    }

    /**
     * Requests a delayed flush from every connected Memcached server.
     * The method blocks until the scheduling completes or times out. The flush will occur on each
     * server that accepts the command after the delay expires. This destructive operation removes
     * all keys from those servers and cannot be undone. The delay is converted from milliseconds
     * to seconds for Memcached (rounded up if not exact); delays longer than 30 days are converted
     * to an absolute Unix timestamp computed from this client's clock (subject to client/server
     * clock skew).
     * In a multi-server configuration, the boolean is spymemcached's last-callback-wins aggregate
     * and does not prove that every server accepted the request (see {@link #asyncFlushAll()},
     * including the note on server errors and unsent write-queue timeouts returning {@code false}).
     * The partial-flush caveats of {@link #flushAll()} apply to the scheduling request as well.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe but its effects are visible immediately to all clients
     * after the delay period expires.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Schedule a flush to happen in 5 seconds
     * boolean scheduled = cache.flushAll(5000); // 5000ms -> relative delay of 5s; single-server result
     * if (scheduled) {
     *     System.out.println("Flush scheduled for 5 seconds from now"); // printed when scheduling succeeded
     * }
     *
     * // Like set/add/replace expirations, delays over 30 days are sent as an absolute
     * // now+delay Unix timestamp (memcached's protocol rule for all expiration values).
     * cache.flushAll(3_456_000_000L); // 40 days -> absolute timestamp 40 days from now
     *
     * // Delayed flush for maintenance window
     * long delayUntilMaintenance = calculateDelayToMaintenance();
     * boolean maintenanceScheduled = cache.flushAll(delayUntilMaintenance); // converts ms to seconds (rounded up)
     * if (maintenanceScheduled) {
     *     logger.info("Cache flush scheduled for maintenance window"); // emitted once scheduling succeeded
     * }
     * }</pre>
     *
     * @param delay the delay in milliseconds before the flush operation is executed; a positive value
     *              is converted to seconds, rounded up if not exact; values over 30 days are converted
     *              to an absolute Unix expiration timestamp. A value of {@code 0} or negative flushes
     *              immediately.
     * @return the final server callback's result; in a single-server configuration, {@code true}
     *         means the flush was scheduled successfully and {@code false} means it was not
     *         (including server errors or unsent write-queue timeouts, which spymemcached maps to {@code false})
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code delay} is large enough that its absolute expiration timestamp
     *         would exceed spymemcached's signed 32-bit {@code int} expiration limit (epoch second {@code 2^31-1},
     *         roughly beyond the year 2038)
     * @throws RuntimeException if the operation is cancelled or the response wait times out or is interrupted
     */
    public boolean flushAll(final long delay) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();
        // The memcached `flush_all <delay>` argument goes through the server's realtime()
        // conversion just like storage expirations: values above 30 days are interpreted as
        // ABSOLUTE Unix timestamps, not relative seconds. Sending a raw 40-day delay (3456000s)
        // would be read as an epoch time in Feb 1970 - i.e., flush (nearly) immediately instead
        // of in 40 days. toMemcachedExpiration() converts >30-day delays to now+delay timestamps.
        final int expiration = toMemcachedExpiration(delay);
        final Future<Boolean> future;
        try {
            future = mc.flush(expiration);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return Boolean.TRUE.equals(resultOf(future));
    }

    /**
     * Asynchronously schedules a flush after a delay. The method returns after enqueueing without
     * waiting for server responses; enqueueing can still block briefly if the operation queue is
     * full. The flush will occur on each server that accepted it after the delay expires. This is a
     * destructive operation that removes all keys from those servers and cannot be undone. The
     * delay is converted from milliseconds to seconds for Memcached (rounded up if not exact); delays
     * longer than 30 days are converted to an absolute Unix timestamp computed from this client's
     * clock (subject to client/server clock skew).
     * The returned boolean has the same last-callback-wins and error-reporting limitations,
     * no-argument vs. caller-timed {@code get} timeout behavior, and partial-effect caveats on
     * enqueue failure or cancellation as {@link #asyncFlushAll()}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe but its effects are visible immediately to all clients
     * after the delay period expires.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Schedule a flush to happen in 10 seconds
     * ContinuableFuture<Boolean> scheduleFuture = cache.asyncFlushAll(10000); // 10000ms -> relative delay of 10s
     * boolean scheduled = scheduleFuture.get();                               // final callback's result
     *
     * // Like set/add/replace expirations, delays over 30 days are sent as an absolute
     * // now+delay Unix timestamp (memcached's protocol rule for all expiration values).
     * cache.asyncFlushAll(3_456_000_000L); // 40 days -> absolute timestamp 40 days from now
     *
     * // Async delayed flush with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedSchedule = cache.asyncFlushAll(30000); // 30000ms -> relative delay of 30s
     * try {
     *     boolean scheduledInTime = timedSchedule.get(1000, TimeUnit.MILLISECONDS); // waits up to 1s
     *     System.out.println("Flush scheduled: " + scheduledInTime);                // final callback's result
     * } catch (TimeoutException e) {
     *     timedSchedule.cancel(true);              // stops the request only on servers it was not sent to yet
     *     logger.warn("Failed to schedule flush"); // emitted if confirmation was not received within 1s
     * }
     * }</pre>
     *
     * @param delay the delay in milliseconds before the flush operation is executed; a positive value
     *              is converted to seconds, rounded up if not exact; values over 30 days are converted
     *              to an absolute Unix expiration timestamp. A value of {@code 0} or negative flushes
     *              immediately.
     * @return a {@link ContinuableFuture} that yields the final server callback's result; for one
     *         server, {@code true} means the flush was scheduled and {@code false} means it was not
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code delay} is large enough that its absolute expiration timestamp
     *         would exceed spymemcached's signed 32-bit {@code int} expiration limit (epoch second {@code 2^31-1},
     *         roughly beyond the year 2038)
     */
    @Override
    public ContinuableFuture<Boolean> asyncFlushAll(final long delay) throws IllegalStateException, IllegalArgumentException {
        assertNotShutdown();
        // See flushAll(long): flush_all's delay is subject to the server's 30-day absolute-vs-
        // relative rule, so it must be converted exactly like storage expirations.
        final int expiration = toMemcachedExpiration(delay);
        final Future<Boolean> future;
        try {
            future = mc.flush(expiration);
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
        return ContinuableFuture.wrap(new FlushFuture(future));
    }

    /**
     * Disconnects from all Memcached servers and releases resources.
     * After this method returns, the cache client must not be used again; any subsequent
     * operations will fail. This method delegates to {@link MemcachedClient#shutdown()} (the no-arg
     * overload), which initiates an <b>immediate</b> shutdown — in-flight operations are not awaited.
     * Use {@link #disconnect(long)} to allow a graceful response wait for pending operations;
     * its timeout bounds that wait, not the entire shutdown call. Operations still pending when the
     * delegate shuts down are neither completed nor cancelled by it; a thread waiting on one,
     * synchronously or through a returned future, is released only when its wait bound
     * (the operation timeout by default) elapses.
     * This method is idempotent: calling it multiple times has no additional effect.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and uses synchronization to ensure only
     * one disconnect occurs. It publishes the terminal state before delegate shutdown begins, so
     * new cache operations fail with {@link IllegalStateException} while teardown is in progress.
     * Once called, no other operations should be attempted on this client instance.
     *
     * <p>This optional terminal operation is intended for the lifecycle shutdown of the application
     * or component that owns this shared client. It releases network connections, thread pools, and
     * other client resources; it should not be invoked after an individual cache operation or request.
     * It is safe to call multiple times; subsequent calls have no effect.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Optional Spring Bean destruction for the shared application client
     * @PreDestroy
     * public void cleanup() {
     *     if (cache != null) {
     *         cache.disconnect(); // releases connections and threads; no-op if already shut down
     *     }
     * }
     *
     * // Application shutdown hook
     * Runtime.getRuntime().addShutdownHook(new Thread(() -> {
     *     logger.info("Shutting down cache client"); // emitted as the JVM shuts down
     *     cache.disconnect(); // immediate shutdown of the shared client
     * }));
     * }</pre>
     *
     * @throws RuntimeException if the delegate's shutdown sequence fails unexpectedly; the client
     *         remains disconnected, and later calls are no-ops
     */
    @Override
    public synchronized void disconnect() {
        if (!isShutdown) {
            // Publish the terminal state before entering a potentially slow or failing shutdown.
            // Operations beginning after this write fail locally instead of serializing values or
            // allocating delegate futures against a client whose IO thread is being torn down.
            isShutdown = true;
            mc.shutdown();
        }
    }

    /**
     * Disconnects from all Memcached servers, optionally waiting for responses to pending operations.
     * During the first shutdown with a positive timeout, the delegate first enqueues a no-op command
     * for each server, then waits up to {@code timeout} milliseconds for those commands to complete.
     * Once that response wait completes or times out, remaining operations are abandoned and
     * connections are closed. After this method returns, the cache client must not be used again;
     * any subsequent operations will fail. For a non-negative timeout this method is idempotent:
     * calling it multiple times has no additional effect.
     *
     * <p><b>Timeout scope:</b> the timeout bounds only the response wait, not the total duration of
     * this method. Enqueueing the no-op commands can additionally block for up to the client's maximum
     * queue block time per server (10 seconds with this client's connection settings). Waiting to enter
     * this synchronized method behind another disconnect, and resource teardown afterward, are also
     * outside that bound. A zero timeout skips the graceful enqueueing and response wait; it does not
     * guarantee an immediate method return.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and uses synchronization to ensure only
     * one disconnect occurs. It publishes the terminal state before the graceful queue wait begins,
     * so cache operations that start afterwards fail with {@link IllegalStateException} during
     * teardown. An operation already past its shutdown check when this method is called can still be
     * enqueued during the graceful wait, after the no-op barrier, and is then abandoned when the
     * connections close. Once called, no other operations should be attempted on this client instance.
     *
     * <p>This optional terminal operation is intended for lifecycle shutdown of the application or
     * component that owns this shared client, not per-operation cleanup. It releases connections,
     * thread pools, and other resources after the optional graceful response wait. Repeated calls
     * with a valid timeout are no-ops after the first shutdown; the timeout argument is still
     * validated on every call, so a negative value always throws.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Optional application shutdown with a graceful response timeout
     * public void shutdown() {
     *     logger.info("Shutting down cache client");     // emitted before the graceful shutdown
     *     cache.disconnect(10000);                       // response wait: up to 10s; queueing and teardown add time
     *     logger.info("Cache client shutdown complete"); // emitted after disconnect returns
     * }
     *
     * cache.disconnect(0);  // skips the graceful wait; synchronization and teardown can still take time
     * cache.disconnect(-1); // throws IllegalArgumentException (timeout must not be negative)
     * }</pre>
     *
     * @param timeout the maximum response-wait time, in milliseconds, after the graceful no-op commands
     *                have been enqueued; must not be negative. A value of {@code 0} skips graceful
     *                enqueueing and waiting for pending operations. Synchronization, queue admission,
     *                and resource teardown are outside this bound (unlike the constructor's operation
     *                {@code timeout}, this parameter permits zero).
     * @throws IllegalArgumentException if {@code timeout} is negative
     * @throws RuntimeException if the calling thread is interrupted during the graceful wait, or if the
     *         no-op operations used for that wait cannot be enqueued ({@link IllegalStateException});
     *         the client is shut down in either case. With a positive timeout, a caller whose
     *         interrupt status is already set is refused at that enqueue step, and, as for cache
     *         operations, the refusal carries an {@link InterruptedException} cause. Whenever the cause
     *         is {@link InterruptedException}, the calling thread's interrupt status is set when this
     *         method throws.
     */
    public synchronized void disconnect(final long timeout) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNegative(timeout, cs.timeout);

        if (!isShutdown) {
            // See disconnect(): publish first so operations that start after this write fail locally
            // instead of entering during the graceful queue wait. One that passed its shutdown check
            // just before this write can still be enqueued behind the no-op barrier and abandoned.
            // The delegate's shutdown sequence is terminal even if it later throws.
            isShutdown = true;

            try {
                // The graceful wait first enqueues a no-op per server through the same addOp as a
                // cache operation, so an interrupted caller gets the same cause-less refusal; tag
                // that refusal like every other dispatch.
                try {
                    mc.shutdown(timeout, TimeUnit.MILLISECONDS);
                } catch (final IllegalStateException e) {
                    throw tagInterruptedEnqueue(e);
                }
            } catch (final RuntimeException e) {
                // spymemcached wraps InterruptedException from its graceful queue wait without
                // restoring the flag. Preserve cooperative cancellation just as resultOf does.
                if (e.getCause() instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }

                throw e;
            }
        }
    }

    /**
     * Validates a key exactly as this client does before value encoding or backend dispatch, for
     * the ASCII protocol supplied by its {@link DefaultConnectionFactory}. Code that sends keys
     * through a {@code SpyMemcached}, such as {@link com.landawn.abacus.util.MemcachedLock}, can
     * call it to reject a key up front with the same rules and messages.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * SpyMemcached.checkKey("user:42");                       // passes
     * SpyMemcached.checkKey("user 42");                       // throws IllegalArgumentException (contains a space)
     * SpyMemcached.checkKey(String.valueOf((char) 0xD800));   // throws IllegalArgumentException (unpaired surrogate)
     * }</pre>
     *
     * @param key the key to validate
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte
     */
    public static void checkKey(final String key) throws IllegalArgumentException {
        N.checkArgNotNull(key, cs.key);

        final int len = key.length();
        if (len == 0) {
            throw new IllegalArgumentException("Key must contain at least one character.");
        }

        long utf8Len = 0L;
        boolean hasInvalidChar = false;

        for (int i = 0; i < len; i++) {
            final char ch = key.charAt(i);

            if (ch < 0x80) {
                utf8Len++;
                if (ch == ' ' || ch == '\n' || ch == '\r' || ch == '\0') {
                    hasInvalidChar = true;
                }
            } else if (ch < 0x800) {
                utf8Len += 2;
            } else if (Character.isSurrogate(ch)) {
                if (Character.isHighSurrogate(ch) && i + 1 < len && Character.isLowSurrogate(key.charAt(i + 1))) {
                    i++;
                    utf8Len += 4;
                } else {
                    throw new IllegalArgumentException("key contains an unpaired UTF-16 surrogate at index: " + i);
                }
            } else {
                utf8Len += 3;
            }
        }

        if (utf8Len > MemcachedClientIF.MAX_KEY_LENGTH) {
            throw new IllegalArgumentException("Key is too long (maxlen = " + MemcachedClientIF.MAX_KEY_LENGTH + ")");
        }

        if (hasInvalidChar) {
            throw new IllegalArgumentException("Key contains invalid characters:  ``" + key + "''");
        }
    }

    /**
     * Rejects a null value only when the stock fallback transcoder cannot encode it. Kryo and
     * custom transcoders retain their own null-value behavior.
     *
     * @param value the value to validate
     * @throws IllegalArgumentException if {@code value} is {@code null} and the active transcoder
     *         is exactly the stock {@link SerializingTranscoder}
     */
    private void checkValue(final T value) throws IllegalArgumentException {
        if (value == null) {
            final Transcoder<Object> transcoder = mc.getTranscoder();

            // A subclass may deliberately support null, so only normalize the stock implementation.
            if (transcoder != null && transcoder.getClass() == SerializingTranscoder.class) {
                N.checkArgNotNull(value, cs.value);
            }
        }
    }

    /**
     * Rejects cache operations once either disconnect overload has begun. The explicit wrapper
     * check is intentionally performed before key/TTL validation and value serialization, giving
     * every operation the same deterministic lifecycle failure instead of relying on where the
     * underlying client happens to check its connection state.
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     */
    private void assertNotShutdown() throws IllegalStateException {
        if (isShutdown) {
            throw new IllegalStateException("This Memcached client has been disconnected");
        }
    }

    /**
     * Converts a millisecond TTL (or flush delay) to memcached's expiration encoding: {@code 0} for
     * no expiration, relative seconds (rounded up) up to 30 days, and an absolute Unix timestamp
     * beyond that. The absolute form is computed from this client's clock while the server compares
     * it with its own, so clock skew between the two shifts such an expiration by the same amount.
     *
     * @param liveTime the time-to-live in milliseconds; {@code 0} or negative means no expiration
     * @return the memcached expiration value
     * @throws IllegalArgumentException if {@code liveTime} is so large that its absolute expiration
     *         would exceed epoch second 2^31-1 (January 2038)
     */
    private int toMemcachedExpiration(final long liveTime) throws IllegalArgumentException {
        final int seconds = toSeconds(liveTime);

        if (seconds <= MEMCACHED_MAX_RELATIVE_EXPIRATION_SECONDS) {
            return seconds;
        }

        final long expiresAt = System.currentTimeMillis() / 1000L + seconds;

        if (expiresAt > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Time value too large for Memcached expiration: " + liveTime + " ms");
        }

        return (int) expiresAt;
    }

    /**
     * Waits for a {@link Future} to complete and returns its result.
     * Applies the configured (clamped) operation timeout to the future's timed wait and converts
     * {@link InterruptedException}, {@link TimeoutException}, and {@link ExecutionException} into
     * runtime exceptions. On both interrupt and timeout cancellation is attempted; a cancellation
     * failure is suppressed on the original wait failure instead of replacing it. Additionally,
     * when an {@link InterruptedException} occurs the thread's interrupted status is restored
     * before the runtime exception is thrown. An interruption reported by an
     * {@link ExecutionException} belongs to the asynchronous operation and does not interrupt
     * the thread retrieving its result.
     * SpyMemcached retrieval futures may decode values synchronously after their response wait;
     * that additional decoding work is outside the timeout bound.
     *
     * <p>This is a utility method used internally to convert asynchronous operations to
     * synchronous ones by blocking on the Future's result.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Internal usage pattern
     * Future<Boolean> future = mc.set("key", 3600, "value");
     * Boolean result = resultOf(future);
     * }</pre>
     *
     * @param <R> the type of result returned by the {@link Future}
     * @param future the {@link Future} whose result is to be retrieved; must not be {@code null}
     * @return the result value produced by the {@link Future}
     * @throws IllegalArgumentException if {@code future} is {@code null}
     * @throws RuntimeException if the {@link Future} execution fails or is cancelled, the calling
     *         thread is interrupted, or the configured operation timeout elapses
     */
    @MayReturnNull
    protected <R> R resultOf(final Future<R> future) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(future, cs.future);

        try {
            // spymemcached enforces its internal per-operation timeout only for operations still
            // queued for write; once a request has been written to a connected-but-unresponsive
            // server, this wait is the only bound. Waiting exactly the configured timeout matches
            // the delegate's own synchronous methods and the documented contract.
            return future.get(operationTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt(); // Restore interrupt status

            cancelAfterFailure(future, e);

            if (logger.isWarnEnabled()) {
                logger.warn("Thread was interrupted while waiting for a Memcached operation to complete", e);
            }

            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final TimeoutException e) {
            cancelAfterFailure(future, e);

            if (logger.isWarnEnabled()) {
                logger.warn("Timed out waiting for a Memcached operation to complete", e);
            }

            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final ExecutionException e) {
            // Preserve the distinction between this thread's InterruptedException above and a
            // failure raised while executing the asynchronous operation on another thread.
            throw ExceptionUtil.toRuntimeException(e);
        }
    }

    /**
     * Static connection factory so the SpyMemcached IO thread does not retain an implicit outer
     * {@code SpyMemcached} reference.
     */
    private static final class SpyConnectionFactory extends DefaultConnectionFactory {
        private final long effectiveTimeout;
        private final Transcoder<Object> transcoder;
        /**
         * The connection {@link #createConnection} returned, for cleanup if the {@link MemcachedClient}
         * constructor fails afterwards. Set only once the {@code MemcachedConnection} constructor has
         * returned: in spymemcached 2.12.3 that constructor itself opens the selector, opens and
         * configures a socket channel per server, creates the node locator, and starts the I/O
         * thread, so a failure inside it (an {@code IOException} opening or configuring a channel, for
         * example when file descriptors run out; a {@code NumberFormatException} from a malformed
         * {@code net.spy.wakeupDelay} or {@code net.spy.retryQueueSize} system property; an
         * {@code OutOfMemoryError}) never exposes the half-built connection, and its selector and
         * channels cannot be closed from here.
         */
        private volatile MemcachedConnection createdConnection;

        SpyConnectionFactory(final long effectiveTimeout, final Transcoder<Object> transcoder) {
            this.effectiveTimeout = effectiveTimeout;
            this.transcoder = transcoder;
        }

        @Override
        public MemcachedConnection createConnection(final List<InetSocketAddress> addrs) throws IOException {
            final MemcachedConnection connection = super.createConnection(addrs);
            this.createdConnection = connection;
            return connection;
        }

        @Override
        public long getOperationTimeout() {
            return effectiveTimeout;
        }

        @Override
        public Transcoder<Object> getDefaultTranscoder() {
            return transcoder != null ? transcoder : super.getDefaultTranscoder();
        }
    }

    /**
     * Delegating future for {@link MemcachedClient#flush} operations. SpyMemcached's flush
     * {@code OperationFuture} leaves its {@code op} field {@code null}, so when its no-argument
     * {@code get()} times out it does not mark or cancel the underlying node operations (leaving
     * {@code isDone() == false} and causing repeated {@code get()} calls to block again), and after
     * an unsent operation's queue timeout it keeps reporting {@code isDone() == false} although its
     * {@code get()} returns {@code false} at once. Recording the first outcome and cancelling on
     * timeout ensures {@code isDone()}/{@code isCancelled()} reflect termination and normalizes
     * {@code null} results to {@code false}.
     *
     * <p>The first outcome (a result, an {@code ExecutionException}, or a
     * {@code CancellationException}) is kept and reported again by every later {@code get}, as the
     * {@link Future} contract requires of a completed future: a later {@code get()} never waits on
     * the delegate again, so it cannot answer differently (for example {@code false} and then
     * {@code true}) once {@code isDone()} is {@code true}. An interrupted wait or an elapsed caller
     * timeout is not an outcome.
     *
     * <p>spymemcached's {@code OperationFuture.get} reports a cancelled flush as
     * {@code ExecutionException(CancellationException)}. That wrapper is unwrapped before it is
     * recorded, so {@code get} throws the {@code CancellationException} the {@link Future} contract
     * prescribes and {@code isCancelled()} stays {@code true} after the first {@code get}.
     *
     * <p>Concurrent and timed-out callers. A recorded outcome is final and is one of a
     * {@code Boolean}, an {@code ExecutionException}, or a {@code CancellationException}; it never
     * depends on the delegate again, so {@code isDone()}, {@code isCancelled()}, {@code get} and
     * {@code Future.state()} always agree. {@link #cancelLock} is a read-write lock: a cancellation of
     * the delegate holds the write lock while it cancels and records the outcome that cancellation
     * determines, and every reader that probes the delegate or records an outcome holds the read lock.
     * <ul>
     * <li>When the no-argument {@code get()} times out, the flush is cancelled at most once, even when
     * several callers time out together (spymemcached's {@code Operation.cancel()} reruns its
     * completion callbacks), and only then is the outcome recorded: a
     * {@code CancellationException} caused by the timeout, or, if the cancellation did not take
     * effect, an {@code ExecutionException} wrapping it (so {@code state()} reports {@code FAILED}).
     * The call that cancelled throws its timeout, as documented on {@code asyncFlushAll}; other
     * callers get the recorded outcome. A reply that arrived after the wait expired but before the
     * cancellation began is kept instead.</li>
     * <li>A result or a cancellation the delegate reports is recorded under the read lock, so while a
     * cancellation is in progress a reader waits for the outcome it records (caused by the timeout)
     * instead of recording a cancellation without a cause, or a result that a concurrent
     * {@code cancel()} would turn back into a cancellation. A cancellation the delegate reports by
     * then wins over a result read just before it.</li>
     * <li>{@code cancel} records the cancellation whenever the delegate then reports it, because
     * spymemcached's flush {@code cancel} marks every node operation cancelled but returns
     * {@code false} for those already written; a later {@code cancel} therefore finds the outcome
     * recorded and does not cancel them again. A flush that has already completed is not cancelled
     * at all, because cancelling marks its operations cancelled and would turn a successful flush
     * into a cancelled one.</li>
     * <li>Readers share the read lock, so they never wait for one another: a timed {@code get} that
     * cannot get it within its deadline is waiting for a cancellation in progress and throws
     * {@code TimeoutException}. A pending positive-time read runs separately from the thread enforcing
     * the deadline, because after its response latch opens spymemcached takes each operation's
     * monitor, which a running callback holds. An untimed {@code get} waits for the lock
     * interruptibly.</li>
     * </ul>
     */
    private static final class FlushFuture implements Future<Boolean> {
        private final Future<Boolean> delegate;
        /** The final outcome, set once: a {@code Boolean}, an {@code ExecutionException}, or a {@code CancellationException}. */
        private final AtomicReference<Object> outcome = new AtomicReference<>();
        /**
         * Write lock: held by a cancellation of the delegate ({@code cancel}, a no-argument
         * {@code get()}'s timeout cleanup) while it cancels and records the outcome that determines.
         * Read lock: held by readers that probe the delegate or record an outcome it reported. The
         * delegate never calls back into this future (no listener is registered on it), so holding
         * either lock across its {@code cancel} or {@code get} cannot deadlock.
         */
        private final ReentrantReadWriteLock cancelLock = new ReentrantReadWriteLock();

        FlushFuture(final Future<Boolean> delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean cancel(final boolean mayInterruptIfRunning) throws RejectedExecutionException {
            cancelLock.writeLock().lock();
            try {
                if (outcome.get() != null) {
                    return false; // Already completed: a completed future cannot be cancelled.
                }

                if (delegate.isCancelled()) {
                    record(new CancellationException("Memcached flush was cancelled"));
                    return false; // Already cancelled.
                }

                if (delegate.isDone()) {
                    // Completed normally, its result not read yet: cancelling would mark its operations
                    // cancelled and lose that result.
                    return false;
                }

                // spymemcached returns false for node operations already written, yet marks them
                // cancelled: the future is cancelled whenever the delegate now says so.
                final boolean cancelled = delegate.cancel(mayInterruptIfRunning) | delegate.isCancelled();
                return cancelled && outcome.compareAndSet(null, new CancellationException("Memcached flush was cancelled"));
            } finally {
                cancelLock.writeLock().unlock();
            }
        }

        @Override
        public boolean isCancelled() {
            final Object current = outcome.get();

            // A recorded outcome is final. Until one is recorded the delegate decides, and its answer
            // cannot turn back to false: spymemcached's flush future ORs its node operations'
            // cancelled flags, which are never reset.
            return current == null ? delegate.isCancelled() : current instanceof CancellationException;
        }

        @Override
        public boolean isDone() {
            return outcome.get() != null || delegate.isDone();
        }

        @Override
        public Boolean get() throws InterruptedException, ExecutionException, CancellationException {
            if (recordedOrCancelled(false, 0L, 0L)) {
                return report();
            }

            final Boolean response;
            try {
                // SpyMemcached's flush OperationFuture leaves op == null, so delegate.isDone() can
                // stay false even after delegate.get() returns (e.g. false on an unsent timeout);
                // record the outcome explicitly and normalize null to false to prevent unboxing NPEs.
                response = delegate.get();
            } catch (final ExecutionException | CancellationException e) {
                recordDelegateFailure(e, false, 0L, 0L); // an untimed call always gets the lock
                return report();
            } catch (final RuntimeException e) {
                if (!(e.getCause() instanceof TimeoutException)) {
                    throw e;
                }

                if (cancelAfterTimeout(e)) {
                    throw e; // The call that cancelled the flush sees its timeout, as documented.
                }

                return report();
            }

            recordResponse(response, false, 0L, 0L); // an untimed call always gets the lock
            return report();
        }

        @Override
        public Boolean get(final long timeout, final TimeUnit unit) throws InterruptedException, ExecutionException, CancellationException, TimeoutException {
            final long startNanos = System.nanoTime();
            final long timeoutNanos = Math.max(0L, unit.toNanos(timeout));
            if (outcome.get() != null) {
                return report();
            }

            if (!lockRead(true, startNanos, timeoutNanos)) {
                throw cancellationWaitTimedOut();
            }

            try {
                if (recordedOrCancelledUnderLock()) {
                    return report();
                }

                if (remainingNanos(startNanos, timeoutNanos) == 0 || delegate.isDone()) {
                    // A zero-time poll can read a response even when spymemcached's isDone() is false.
                    // Keep cancellation out of the delegate's own synchronized per-operation status check.
                    recordAvailableResponse();
                    return report();
                }
            } finally {
                cancelLock.readLock().unlock();
            }

            final Boolean response;
            try {
                response = awaitDelegate(startNanos, timeoutNanos);
            } catch (final ExecutionException | CancellationException e) {
                if (!recordDelegateFailure(e, true, startNanos, timeoutNanos)) {
                    // The deadline passed while a cancellation in progress held the lock. Its outcome is
                    // not recorded yet, and the delegate's bare cancellation lacks the timeout cause
                    // that outcome will carry: report the caller's timeout instead.
                    throw cancellationWaitTimedOut();
                }
                return report();
            } catch (final TimeoutException e) {
                // A caller-timed wait is not an outcome, unless the flush was cancelled meanwhile.
                if (!recordedOrCancelled(true, startNanos, timeoutNanos)) {
                    throw e;
                }
                return report();
            }

            if (!recordResponse(response, true, startNanos, timeoutNanos)) {
                throw cancellationWaitTimedOut();
            }

            return report();
        }

        /** Polls the response latch under a lock. A caller timeout leaves the outcome open. */
        private void recordAvailableResponse() throws InterruptedException, TimeoutException {
            final Boolean response;
            try {
                response = delegate.get(0L, TimeUnit.NANOSECONDS);
            } catch (final ExecutionException | CancellationException e) {
                record(unwrapCancellation(e));
                return;
            } catch (final TimeoutException e) {
                if (!recordedOrCancelledUnderLock()) {
                    throw e;
                }
                return;
            }

            recordResponseUnderLock(response);
        }

        /**
         * spymemcached times only its latch wait. After the latch opens it takes each operation's
         * monitor, which a running callback (such as a simultaneous cancellation) can still hold.
         * Bound the caller's wait independently: only a pending positive-time read needs a worker;
         * interrupting it leaves the flush alone.
         */
        private Boolean awaitDelegate(final long startNanos, final long timeoutNanos) throws InterruptedException, ExecutionException, TimeoutException {
            final FutureTask<Boolean> read = new FutureTask<>(() -> delegate.get(remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS));
            Thread.startVirtualThread(read);
            try {
                return read.get(remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS);
            } catch (final ExecutionException e) {
                // Unwrap only the worker boundary. Preserve the delegate's original failure.
                switch (e.getCause()) {
                    case final ExecutionException failure -> throw failure;
                    case final TimeoutException failure -> throw failure;
                    case final InterruptedException failure -> throw failure;
                    case final RuntimeException failure -> throw failure;
                    case final Error failure -> throw failure;
                    default -> throw e;
                }
            } finally {
                read.cancel(true);
            }
        }

        private static long remainingNanos(final long startNanos, final long timeoutNanos) {
            return Math.max(0L, timeoutNanos - (System.nanoTime() - startNanos));
        }

        private void record(final Object first) {
            outcome.compareAndSet(null, first);
        }

        private static TimeoutException cancellationWaitTimedOut() {
            return new TimeoutException("Timed out waiting for the cancellation of the Memcached flush to complete");
        }

        /**
         * Acquires the read lock: without a deadline (interruptibly) for an untimed call, otherwise
         * only within what remains of {@code timeoutNanos} since {@code startNanos}. Only a
         * cancellation in progress (the write lock) can keep it.
         *
         * @return {@code true} if the read lock is held
         */
        private boolean lockRead(final boolean timed, final long startNanos, final long timeoutNanos) throws InterruptedException {
            if (!timed) {
                // Interruptible, as get() promises: an interrupted reader stops waiting for the
                // cancellation in progress instead of reporting its outcome later.
                cancelLock.readLock().lockInterruptibly();
                return true;
            }

            return cancelLock.readLock().tryLock(remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS);
        }

        /**
         * Returns whether an outcome is recorded, first recording a cancellation if the delegate
         * reports the flush cancelled (spymemcached's own get would wait out the timeout first). The
         * probe runs under the read lock, which every wrapper-initiated cancellation excludes.
         *
         * @return whether an outcome was found within the available time
         */
        private boolean recordedOrCancelled(final boolean timed, final long startNanos, final long timeoutNanos) throws InterruptedException {
            if (outcome.get() != null) {
                return true;
            } else if (!lockRead(timed, startNanos, timeoutNanos)) {
                return false;
            }

            try {
                return recordedOrCancelledUnderLock();
            } finally {
                cancelLock.readLock().unlock();
            }
        }

        private boolean recordedOrCancelledUnderLock() {
            if (outcome.get() == null && delegate.isCancelled()) {
                record(new CancellationException("Memcached flush was cancelled"));
            }
            return outcome.get() != null;
        }

        /**
         * Records a response spymemcached's get returned, under the read lock.
         *
         * @return {@code false} if a timed call's deadline passed before it got the lock (nothing is
         *         recorded); always {@code true} for an untimed call
         */
        private boolean recordResponse(final Boolean response, final boolean timed, final long startNanos, final long timeoutNanos)
                throws InterruptedException {
            if (outcome.get() != null) {
                return true;
            } else if (!lockRead(timed, startNanos, timeoutNanos)) {
                return false;
            }

            try {
                recordResponseUnderLock(response);
                return true;
            } finally {
                cancelLock.readLock().unlock();
            }
        }

        /**
         * Records a response; the caller holds the read lock, and a cancellation the delegate reports
         * by now wins over the response. Without the lock, a response read just before a concurrent
         * {@code cancel()} could turn a future that observers already saw cancelled
         * ({@code isCancelled() == true}, {@code state() == CANCELLED}) into a successful one, while
         * that {@code cancel()}, having cancelled every node operation, returned {@code false}.
         */
        private void recordResponseUnderLock(final Boolean response) {
            if (outcome.get() == null) {
                record(delegate.isCancelled() ? new CancellationException("Memcached flush was cancelled") : Boolean.TRUE.equals(response));
            }
        }

        /**
         * Records the failure spymemcached's get reported. A cancellation is recorded under the read
         * lock: a waiter that a timeout's cancellation woke up would otherwise record it without the
         * timeout as its cause before the timed-out caller records its outcome.
         *
         * @return {@code false} if a timed call's deadline passed before it got the lock (nothing is
         *         recorded); always {@code true} for an untimed call
         */
        private boolean recordDelegateFailure(final Exception failure, final boolean timed, final long startNanos, final long timeoutNanos)
                throws InterruptedException {
            final Exception unwrapped = unwrapCancellation(failure);

            if (!(unwrapped instanceof final CancellationException cancellation)) {
                record(unwrapped);
                return true;
            } else if (!lockRead(timed, startNanos, timeoutNanos)) {
                return false;
            }

            try {
                record(cancellation);
                return true;
            } finally {
                cancelLock.readLock().unlock();
            }
        }

        /**
         * After the no-argument {@code get()} timed out: unless an outcome is recorded, the flush is
         * cancelled already, or it completed meanwhile, cancels the delegate once and records the
         * outcome that determines. An interruption acquiring the lock or reading a late reply
         * carries the original timeout as a suppressed exception.
         *
         * @return {@code true} if this caller should rethrow its original timeout
         */
        private boolean cancelAfterTimeout(final RuntimeException timeout) throws InterruptedException {
            try {
                cancelLock.writeLock().lockInterruptibly();
                try {
                    if (outcome.get() != null) {
                        return false;
                    }

                    // isDone() also means that ANY node was cancelled. Check cancellation after
                    // isDone so a partial cancellation cannot masquerade as an available reply.
                    final boolean done = delegate.isDone();
                    if (recordedOrCancelledUnderLock()) {
                        return false;
                    }

                    if (done) {
                        // Cleanup has already used the operation timeout. Only poll for the reply,
                        // and never cancel a completed operation (its callbacks would run again).
                        try {
                            recordAvailableResponse();
                        } catch (final TimeoutException | RuntimeException e) {
                            if (e != timeout) {
                                timeout.addSuppressed(e);
                            }
                            record(new ExecutionException(timeout));
                            return true;
                        }
                        return false;
                    }

                    cancelAfterFailure(delegate, timeout);
                    record(delegate.isCancelled() ? cancellationCausedBy(timeout) : new ExecutionException(timeout));
                    return true;
                } finally {
                    cancelLock.writeLock().unlock();
                }
            } catch (final InterruptedException e) {
                e.addSuppressed(timeout);
                throw e;
            }
        }

        private static CancellationException cancellationCausedBy(final Exception timeout) {
            final CancellationException cancelled = new CancellationException("Memcached flush was cancelled after get() timed out");
            cancelled.initCause(timeout);
            return cancelled;
        }

        /** Returns the {@code CancellationException} spymemcached wraps in an {@code ExecutionException}, else {@code e}. */
        private static Exception unwrapCancellation(final Exception e) {
            return e instanceof ExecutionException && e.getCause() instanceof final CancellationException cancellation ? cancellation : e;
        }

        /** Returns or rethrows the recorded outcome, whichever thread recorded it first. */
        private Boolean report() throws ExecutionException {
            final Object current = outcome.get();

            if (current instanceof final Boolean result) {
                return result;
            } else if (current instanceof final ExecutionException e) {
                throw e;
            } else {
                throw (CancellationException) current;
            }
        }
    }

    /**
     * spymemcached's {@code TCPMemcachedNodeImpl.addOp} turns an interrupted enqueue wait into an
     * {@code IllegalStateException("Interrupted while waiting to add ...")} with no cause, which looks
     * exactly like a backend failure (for example, to {@link DistributedCache}'s circuit breaker).
     * Attach the missing interrupt evidence. The message prefix separates this refusal from its
     * sibling {@code "Timed out waiting to add"} and from {@code "Shutting down"}.
     */
    static IllegalStateException tagInterruptedEnqueue(final IllegalStateException e) {
        final String message = e.getMessage();

        if (e.getCause() == null && message != null && message.startsWith(INTERRUPTED_ENQUEUE_MESSAGE_PREFIX) && Thread.currentThread().isInterrupted()) {
            try {
                e.initCause(new InterruptedException(message));
            } catch (final IllegalStateException alreadyInitialized) {
                // Constructed with an explicit null cause; it cannot be tagged in place.
            }
        }

        return e;
    }

    /** Preserves the wait failure if cancellation races with delegate shutdown. */
    private static void cancelAfterFailure(final Future<?> future, final Exception failure) {
        try {
            future.cancel(true);
        } catch (final RuntimeException cancellationFailure) {
            failure.addSuppressed(cancellationFailure);
        }
    }

    /**
     * Creates a {@link MemcachedClient} with the specified connection factory.
     * Wraps any {@link IOException} thrown during client construction in an
     * {@link UncheckedIOException} for easier handling by callers.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * ConnectionFactory factory = new DefaultConnectionFactory();
     * MemcachedClient client = createSpyMemcachedClient("localhost:11211", factory);
     *
     * createSpyMemcachedClient("localhost:11211", null); // throws IllegalArgumentException (connFactory must not be null)
     * }</pre>
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace,
     *                  or both; must not be {@code null}, empty, or blank
     * @param connFactory the connection factory configured with timeout and transcoder settings;
     *                    must not be {@code null}
     * @return a configured {@link MemcachedClient} instance
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, contains invalid
     *         addresses, or names a host that cannot be resolved (all checked before {@code connFactory}
     *         and before any client resources are created), or if {@code connFactory} is {@code null}
     *         or supplies a non-positive operation timeout
     * @throws UncheckedIOException if local client/socket setup fails. Connections are established
     *         asynchronously by the SpyMemcached IO thread, so an unreachable or down server does
     *         not cause this method to fail
     * @throws RuntimeException if a custom {@code connFactory} fails while creating or configuring client resources
     */
    protected static MemcachedClient createSpyMemcachedClient(final String serverUrl, final ConnectionFactory connFactory)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        // Parsing validates serverUrl (IllegalArgumentException), preserving signature order.
        final List<InetSocketAddress> serverAddresses = AddrUtil.getAddressList(serverUrl);
        if (N.isEmpty(serverAddresses)) {
            throw new IllegalArgumentException("No valid server addresses found in: " + serverUrl);
        }
        checkAddresses(serverUrl, serverAddresses);
        // Reject eagerly with this library's IllegalArgumentException convention instead of
        // spymemcached's NullPointerException("Connection factory required").
        N.checkArgNotNull(connFactory, cs.connFactory);

        return createSpyMemcachedClient(serverUrl, serverAddresses, connFactory);
    }

    /**
     * Rejects invalid ports and hostnames that could not be resolved while {@code serverUrl} was parsed.
     * {@link AddrUtil#getAddressList(String)} accepts port 0, which no server listens on: spymemcached
     * would open a channel that never connects and fail every operation routed to it by timeout, so
     * it is rejected up front. It also returns an unresolved {@link InetSocketAddress}
     * instead of failing. spymemcached would then open its NIO selector and a socket channel for
     * every address up to and including the unresolved one before the non-blocking connect throws
     * {@code UnresolvedAddressException}; none of those channels (nor the selector) is closed on
     * that failure path, so every failed construction would leak file descriptors.
     *
     * @param serverUrl the configured server list, used only in the error message
     * @param serverAddresses the parsed addresses
     * @throws IllegalArgumentException if any address has a non-positive port or is unresolved
     */
    private static void checkAddresses(final String serverUrl, final List<InetSocketAddress> serverAddresses) throws IllegalArgumentException {
        for (final InetSocketAddress address : serverAddresses) {
            if (address.getPort() <= 0) {
                throw new IllegalArgumentException("Invalid server port '" + address.getPort() + "' in: " + serverUrl);
            }
            if (address.isUnresolved()) {
                throw new IllegalArgumentException("Cannot resolve host '" + address.getHostString() + "' in: " + serverUrl);
            }
        }
    }

    /**
     * Constructs the delegate from validated addresses and a connection factory.
     *
     * @param serverUrl the original server list, used in failure messages
     * @param serverAddresses the non-empty, resolved address list
     * @param connFactory the non-null connection factory
     * @return the initialized Memcached client
     * @throws IllegalArgumentException if {@code connFactory} supplies a non-positive operation timeout
     * @throws UncheckedIOException if creating the selector or client sockets fails
     * @throws RuntimeException if a custom {@code connFactory} fails while creating or configuring client resources
     */
    private static MemcachedClient createSpyMemcachedClient(final String serverUrl, final List<InetSocketAddress> serverAddresses,
            final ConnectionFactory connFactory) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        // Whichever factory is used, the connection its createConnection returns must be known here:
        // MemcachedClient calls further factory methods afterwards (auth descriptor, listener
        // executor, operation timeout), and if one throws, the started connection must be shut down.
        // This class's own factory records it; a caller-supplied one is wrapped to capture it.
        final AtomicReference<MemcachedConnection> createdByCustomFactory = new AtomicReference<>();
        final ConnectionFactory factory = connFactory instanceof SpyConnectionFactory ? connFactory : capturingFactory(connFactory, createdByCustomFactory);

        try {
            return new MemcachedClient(factory, serverAddresses);
        } catch (final IOException e) {
            // Only createConnection throws IOException, from inside the MemcachedConnection
            // constructor, before any connection exists that could be shut down here.
            throw new UncheckedIOException("Failed to create Memcached client for server(s): " + serverUrl, e);
        } catch (final RuntimeException | Error e) {
            shutdownCreatedConnection(factory instanceof final SpyConnectionFactory own ? own.createdConnection : createdByCustomFactory.get(), e);
            throw e;
        }
    }

    /**
     * Wraps a caller-supplied factory so that the connection its {@code createConnection} returns is
     * recorded in {@code created}; every call is delegated unchanged. spymemcached never checks a
     * factory's concrete class, so the proxy is transparent to it.
     */
    private static ConnectionFactory capturingFactory(final ConnectionFactory factory, final AtomicReference<MemcachedConnection> created) {
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[] { ConnectionFactory.class },
                (_, method, args) -> {
                    final Object result;
                    try {
                        result = method.invoke(factory, args);
                    } catch (final InvocationTargetException e) {
                        throw e.getCause();
                    }

                    if (result instanceof final MemcachedConnection connection && "createConnection".equals(method.getName())) {
                        created.set(connection);
                    }

                    return result;
                });
    }

    private static void shutdownCreatedConnection(final MemcachedConnection connection, final Throwable primaryFailure) {
        // The MemcachedClient constructor failed AFTER createConnection() returned (e.g. an
        // OutOfMemoryError creating the listener executor or registering the auth observer, or a
        // custom factory method that throws): shut down the orphaned MemcachedConnection so its
        // selector, channels, and I/O thread do not leak. A failure INSIDE createConnection happens
        // in the MemcachedConnection constructor, which never returns the half-built connection;
        // nothing can be closed for it here (see SpyConnectionFactory.createdConnection).
        if (connection != null) {
            try {
                connection.shutdown();
            } catch (final Throwable closeFailure) {
                if (closeFailure != primaryFailure) {
                    primaryFailure.addSuppressed(closeFailure);
                }
            }
        }
    }
}
