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
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AddrUtil;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.N;

import lombok.experimental.Delegate;
import net.spy.memcached.CachedData;
import net.spy.memcached.ConnectionFactory;
import net.spy.memcached.DefaultConnectionFactory;
import net.spy.memcached.FailureMode;
import net.spy.memcached.MemcachedClient;
import net.spy.memcached.MemcachedClientIF;
import net.spy.memcached.MemcachedConnection;
import net.spy.memcached.MemcachedNode;
import net.spy.memcached.OperationFactory;
import net.spy.memcached.internal.BulkFuture;
import net.spy.memcached.internal.CheckedOperationTimeoutException;
import net.spy.memcached.internal.GetFuture;
import net.spy.memcached.internal.OperationFuture;
import net.spy.memcached.ops.DeleteOperation;
import net.spy.memcached.ops.FlushOperation;
import net.spy.memcached.ops.GetOperation;
import net.spy.memcached.ops.KeyedOperation;
import net.spy.memcached.ops.Mutator;
import net.spy.memcached.ops.MutatorOperation;
import net.spy.memcached.ops.NoopOperation;
import net.spy.memcached.ops.Operation;
import net.spy.memcached.ops.OperationCallback;
import net.spy.memcached.ops.OperationErrorType;
import net.spy.memcached.ops.OperationException;
import net.spy.memcached.ops.OperationState;
import net.spy.memcached.ops.OperationStatus;
import net.spy.memcached.ops.StatusCode;
import net.spy.memcached.ops.StoreOperation;
import net.spy.memcached.ops.StoreType;
import net.spy.memcached.protocol.ascii.AsciiMemcachedNodeImpl;
import net.spy.memcached.protocol.ascii.AsciiOperationFactory;
import net.spy.memcached.transcoders.SerializingTranscoder;
import net.spy.memcached.transcoders.Transcoder;

/**
 * Preserves the pre-2.8.5 JVM descriptors of asynchronous methods whose source-level return type
 * was refined from {@link Future} to {@link ContinuableFuture}. Implementing this contract causes
 * javac to emit the covariant bridge methods needed by already-compiled clients while the public
 * implementation continues to expose the richer return type to newly compiled code.
 *
 * @param <T> the type of values stored and retrieved from the cache
 */
interface LegacySpyMemcachedAsyncApi<T> {

    /**
     * Legacy {@link Future}-typed descriptor of {@link SpyMemcached#asyncGet(String)}; see that
     * method for the full contract.
     *
     * @param key the cache key whose associated value is to be retrieved
     * @return a {@link Future} that will yield the cached object of type {@code T}, or {@code null}
     *         if absent, stored as {@code null}, or decoded as {@code null} by the active transcoder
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
     * @return a {@link Future} that yields {@code true} if all servers accepted the flush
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
     * @return a {@link Future} that yields {@code true} if all servers accepted the flush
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
 * Provides synchronous and asynchronous access to one or more Memcached servers. Unless a
 * {@linkplain #SpyMemcached(String, long, FailureMode, Transcoder) custom transcoder} is supplied,
 * this client uses a {@link KryoTranscoder} when {@link ParserFactory#isKryoParserAvailable()}
 * returns {@code true}. Otherwise the default SpyMemcached transcoder handles common scalar
 * values and uses Java serialization for other objects.
 * All readers and writers of a key must agree on its encoding. The default transcoder can
 * return {@code null} for undecodable data. Use {@link #containsKey(String)} to test presence
 * independently of decoding. A single-key read rejects an unrelated or duplicate value before
 * decoding it. A temporary read error fails the operation, including bulk reads.
 * A bulk read that encounters a server error or a queue timeout stops waiting for other
 * servers and attempts to cancel the remaining work.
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
 * operation queue. A caller-supplied transcoder must also be safe for concurrent use.
 * Disconnect publishes a terminal lifecycle flag before delegate shutdown starts. Cache
 * operations begun afterward fail deterministically with {@link IllegalStateException}; an
 * operation already past its lifecycle check can still race with shutdown and surface the
 * delegate's own shutdown exception.
 *
 * <p><b>Lifecycle contract for all operations:</b> every public cache operation in this class
 * ({@code get}, {@code containsKey}, bulk gets, {@code put}/{@code add}/{@code replace}/{@code remove}, counters and
 * flushes, including their asynchronous and compatibility aliases) checks the terminal flag before
 * argument validation, TTL conversion, value serialization, or delegate dispatch. Once either
 * {@code disconnect} overload begins, each of those methods throws {@link IllegalStateException},
 * as each operation's {@code @throws} list also states. {@link #serverUrl()} remains an immutable
 * configuration accessor and can be queried after disconnect. Repeated no-argument disconnects, and
 * repeated timed disconnects with a non-negative timeout, are no-ops; {@link #disconnect(long)} always
 * validates its argument, so a negative timeout is rejected even after shutdown.
 * Instances own network resources and are intended to be long-lived and application-scoped;
 * disconnect a shared instance once when its owner shuts down.
 * The delegate's network I/O thread is a non-daemon thread, so an application that relies on the
 * JVM exiting when its own threads finish (rather than on {@link System#exit(int)} or a termination
 * signal) must disconnect the client first.
 *
 * <p><b>Interruption:</b> the delegate's enqueue path waits interruptibly, so an operation
 * invoked while the calling thread's interrupt status is already set fails with
 * {@link IllegalStateException} before anything is enqueued, even when the queue has room; the
 * interrupt status is preserved, and this wrapper gives that exception an
 * {@link InterruptedException} cause so callers can tell it from a backend failure. An interrupt
 * during a synchronous response wait restores the interrupt status and surfaces as a
 * {@link RuntimeException}. After an interruption or timeout this wrapper cancels any still-pending
 * request. Spymemcached already completes a single-key operation on timeout. A command whose
 * transmission has started may still take effect, so the outcome of a write, counter update or
 * flush can be unknown.
 *
 * <p><b>Key validation:</b> every key must be non-null and contain well-formed UTF-16; unpaired
 * surrogates are rejected before encoding because UTF-8 replacement would alias a different key.
 * The underlying memcached client additionally validates every key on the calling thread and throws
 * {@link IllegalArgumentException} for keys that are empty, longer than 250 bytes (UTF-8), or that
 * contain a space, CR, LF, or NUL byte. This applies to every keyed operation and is included in
 * each method's {@code @throws} list.
 *
 * <p><b>Routing:</b> With multiple servers the default {@link FailureMode#Redistribute}
 * can redirect a key to a different server when the primary is unreachable or still connecting.
 * The servers do not replicate these writes. A read after a successful write can therefore
 * miss the value or return an older one once the primary connects.
 * Conditional writes and counters are atomic only on the server that handles the command.
 * Pass {@link FailureMode#Retry} to {@link #SpyMemcached(String, long, FailureMode)} to keep
 * single-key operations on the primary. Bulk reads can still select an available alternate server.
 *
 * <p>Stores return {@code false} only for {@code NOT_STORED}, and deletes only for
 * {@code NOT_FOUND}. An unexpected reply fails the operation with {@link IllegalStateException}.
 * An asynchronous caller receives that failure as the cause of an {@link ExecutionException}.
 *
 * <p><b>Counter encoding.</b> Reserve separate keys for native counters, ordinary cache entries
 * and leases. The increment/decrement overloads with a default value seed a missing key with
 * ASCII decimal digits. Use a zero delta to read an existing counter. Kryo payloads and native
 * counters both use flags of zero. An ordinary {@link #get(String)} may reject a counter or
 * misinterpret its digits as a serialized value. In the other direction, a native mutation may
 * reject a serialized value or overwrite it if its bytes happen to look like decimal digits.
 * Memcached accepts unsigned 64-bit values. The public counter
 * methods return signed {@code long} values. If the server reports a value larger than
 * {@link Long#MAX_VALUE}, the mutation has already taken effect. The caller receives an
 * {@link ArithmeticException} and the connection remains usable. Only a {@code NOT_FOUND}
 * response allows the client to seed a counter. An invalid server reply raises
 * {@link IllegalStateException} without issuing another write. A reconnect after a counter
 * timeout or rejection preserves the original failure.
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
 * {@link #asyncGetBulk(String...)}). The response timeout excludes value decoding for both
 * synchronous and asynchronous retrieval. A decoder can run on a worker or on the thread
 * retrieving the result, depending on the transcoder. In particular, this class wraps
 * spymemcached's otherwise effectively-unbounded bulk-get {@code Future#get()} so a written
 * request to an unresponsive server cannot pin the caller indefinitely.
 * For a single-key future, spymemcached treats an expired wait, including a caller-timed
 * {@code get(timeout, unit)}, as the operation's own timeout. The future completes and
 * {@code cancel} returns {@code false}. An unsent request is skipped, but one already sent may
 * still take effect. The caller whose wait expired sees its timeout. If a concurrent caller
 * already reported a reply or a failure, or the request was cancelled or failed just before the
 * timeout took effect, later calls see that outcome. Otherwise later calls and any still decoding
 * the reply throw {@link ExecutionException} with a timeout cause.
 * A caller-timed wait leaves bulk-get and flush futures pending.
 *
 * <p><b>Cancellation:</b> cancelling a returned future stops its request only where it has not
 * been written to a server yet; {@code cancel} nevertheless returns {@code true} whenever it leaves
 * the future cancelled, and {@code false}, without effect, once the future has completed or been
 * cancelled. If the driver throws while checking completion before an explicit cancellation,
 * the exception propagates and the caller can retry cancellation. A request that the client
 * discards itself, as it does with every request awaiting a
 * reply when a connection is lost, completes a single-key or flush future as cancelled, but a
 * bulk-get future as failed with an {@link ExecutionException} whose cause is a
 * {@link CancellationException}; when only one server's part of a bulk read is discarded, the
 * other parts are cancelled and the read fails the same way. If the server sent an error before the
 * disconnect, both single-key and bulk requests preserve that error as the cause. A reconnect
 * also leaves an already timed-out single-key request in the failed state. Once {@code cancel} has cancelled a
 * future, a reply or failure that completes the request meanwhile is discarded.
 * If a disconnect interrupts a partially written command, the driver rewinds that command.
 * A server error received during the write prevents a replay. The client also checks for
 * cancellation or expiry before resending on the new connection.
 * A fully transmitted command can still take effect even when its reply is lost.
 *
 * <p><b>Subclassing:</b> the four bulk-get methods ({@link #getBulk(String...)},
 * {@link #getBulk(Collection)}, {@link #asyncGetBulk(String...)}, and
 * {@link #asyncGetBulk(Collection)}) are {@code final}. They snapshot the keys, validate them
 * and pass each distinct string to the driver once, in first-occurrence order. This applies
 * even to sets that compare keys by identity. The driver groups keys by server and may reorder
 * them on the wire. Later changes to the caller's container have no effect on dispatch.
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
     * operation timeout to nanoseconds by multiplying the milliseconds by one million
     * when checking whether an in-flight operation has timed out; a huge configured timeout (e.g.
     * {@code Long.MAX_VALUE} as a "no timeout" sentinel) overflows that arithmetic and makes every
     * operation appear instantly timed out. Clamping to ~146 years is "effectively no timeout"
     * without the overflow.
     */
    private static final long MAX_SAFE_OPERATION_TIMEOUT_MILLIS = Long.MAX_VALUE / 2_000_000L;

    /** Message prefix of spymemcached 2.12.x's cause-less interrupted-enqueue refusal. */
    static final String INTERRUPTED_ENQUEUE_MESSAGE_PREFIX = "Interrupted while waiting to add";

    /**
     * Writes the requested counter seed as ASCII decimal bytes with flags zero. An object
     * transcoder can produce nonnumeric bytes or digits representing a different number.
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

    /** A GET still transfers the payload. Its presence alone answers the question, even for a stored null or a native counter. */
    private static final Transcoder<Boolean> PRESENCE_TRANSCODER = new Transcoder<>() {
        @Override
        public boolean asyncDecode(final CachedData data) {
            return false;
        }

        @Override
        public CachedData encode(final Boolean value) {
            throw new UnsupportedOperationException("The presence transcoder is read-only");
        }

        @Override
        public Boolean decode(final CachedData data) {
            return Boolean.TRUE;
        }

        @Override
        public int getMaxSize() {
            // The driver has already read the byte[] when it constructs CachedData. A second
            // size limit here would fail on its I/O thread for entries written with a larger codec.
            return Integer.MAX_VALUE;
        }
    };

    private static final class DefaultKryoTranscoderHolder {
        static final KryoTranscoder<Object> INSTANCE = new KryoTranscoder<>();
    }

    // Keep the delegate available as the private shutdown monitor until teardown finishes.
    // Dropping it afterward also releases the node queues, buffers and custom transcoder.
    private volatile MemcachedClient mc;

    /**
     * The effective (clamped) operation timeout, used by {@link #resultOf(Future)} as the bound
     * for synchronous waits. spymemcached enforces its internal per-operation timeout only for
     * operations still queued for write; once a request has been written to a wedged server, the
     * caller's wait is the only bound — so this must be the configured timeout itself, matching
     * both the documented contract and the delegate's own synchronous methods.
     */
    private final long operationTimeoutMillis;

    private volatile boolean isShutdown;

    /**
     * Creates a new {@code SpyMemcached} instance using {@link DistributedCacheClient#DEFAULT_TIMEOUT}
     * as the operation timeout.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * SpyMemcached<String> cache = new SpyMemcached<>("localhost:11211"); // uses DEFAULT_TIMEOUT
     * cache.put("key1", "value1", 3600000);                               // stores with 3600s TTL; returns true on success
     * // Retain and share cache, then disconnect it during application shutdown.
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
     * The timeout applies to all cache operations (get, put, remove, etc.). If Kryo can initialize
     * ({@link ParserFactory#isKryoParserAvailable()}), this client uses {@link KryoTranscoder}.
     * If Kryo is absent or initialization fails, it uses spymemcached's {@link SerializingTranscoder}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create cache with 5-second operation timeout
     * SpyMemcached<User> cache = new SpyMemcached<>("localhost:11211", 5000); // 5000ms operation timeout
     * cache.put("user:123", user, 3600000);                                   // stores with 3600s TTL; returns true on success
     * // Retain and share cache, then disconnect it during application shutdown.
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
        this(serverUrl, timeout, DefaultConnectionFactory.DEFAULT_FAILURE_MODE);
    }

    /**
     * Creates a client with an explicit policy for single-key requests when their primary server
     * is unavailable. {@link FailureMode#Retry} queues the request for that same server, subject
     * to the operation timeout. {@link FailureMode#Cancel} rejects it, even while the initial
     * connection is being established. {@link FailureMode#Redistribute} is the default, which
     * can route the request to another server. Spymemcached chooses servers for bulk reads
     * independently of this policy.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * SpyMemcached<String> cache = new SpyMemcached<>(servers, 2_000, FailureMode.Retry);
     * try {
     *     cache.get("theme");   // waits for the assigned server subject to the operation timeout
     * } finally {
     *     cache.disconnect();   // stops the I/O thread
     * }
     * }</pre>
     *
     * @param serverUrl one or more resolvable {@code host:port} addresses separated by commas or whitespace
     * @param timeout the positive operation timeout in milliseconds, capped as in {@link #SpyMemcached(String, long)}
     * @param failureMode the non-null spymemcached routing policy
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, or blank, an
     *         address is invalid (including port {@code 0}) or unresolved, no servers are specified,
     *         {@code timeout} is not positive, or {@code failureMode} is {@code null}
     * @throws UncheckedIOException if local client or socket setup fails
     */
    public SpyMemcached(final String serverUrl, final long timeout, final FailureMode failureMode) throws IllegalArgumentException, UncheckedIOException {
        this(serverUrl, timeout, failureMode, null);
    }

    /**
     * Creates a client with explicit routing policy and optional custom {@link Transcoder}.
     * When {@code transcoder} is {@code null}, a {@link KryoTranscoder} is installed only if
     * {@link ParserFactory#isKryoParserAvailable()} returns {@code true}. If Kryo is missing or
     * cannot initialize, spymemcached's default {@link SerializingTranscoder} is used.
     * A custom transcoder can be called concurrently. Keep {@link Transcoder#getMaxSize()} and
     * {@link Transcoder#asyncDecode(CachedData)} fast because the driver's I/O thread calls them.
     * A payload above that limit or an exception preparing the decoder fails the
     * affected read. Asynchronous reads expose the cause through {@link ExecutionException}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use matching transcoders on the readers and writers of these keys.
     * SpyMemcached<String> cache = new SpyMemcached<>(servers, 2_000, FailureMode.Retry, new SerializingTranscoder());
     * try {
     *     cache.put("theme", "blue", 60_000);   // uses the explicit transcoder even when Kryo is available
     * } finally {
     *     cache.disconnect();                   // releases the client
     * }
     * }</pre>
     *
     * @param serverUrl one or more resolvable {@code host:port} addresses separated by commas or whitespace
     * @param timeout the positive operation timeout in milliseconds, capped as in {@link #SpyMemcached(String, long)}
     * @param failureMode the non-null spymemcached routing policy
     * @param transcoder optional custom value transcoder, or {@code null} to use the default transcoder
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, or blank, an
     *         address is invalid (including port {@code 0}) or unresolved, no servers are specified,
     *         {@code timeout} is not positive, or {@code failureMode} is {@code null}
     * @throws UncheckedIOException if local client or socket setup fails
     */
    public SpyMemcached(final String serverUrl, final long timeout, final FailureMode failureMode, final Transcoder<Object> transcoder)
            throws IllegalArgumentException, UncheckedIOException {
        super(serverUrl);
        // Validated before the server list is parsed: parsing resolves every hostname (which can
        // block on DNS), and an invalid timeout should fail at once, with its own message.
        N.checkArgPositive(timeout, cs.timeout);
        N.checkArgNotNull(failureMode, cs.failureMode);

        final List<InetSocketAddress> serverAddresses = resolveAddresses(serverUrl);

        // Clamp to the spymemcached-safe maximum: see MAX_SAFE_OPERATION_TIMEOUT_MILLIS.
        final long effectiveTimeout = Math.min(timeout, MAX_SAFE_OPERATION_TIMEOUT_MILLIS);
        operationTimeoutMillis = effectiveTimeout;

        try {
            Transcoder<Object> effectiveTranscoder = transcoder;
            if (transcoder == null) {
                if (ParserFactory.isKryoParserAvailable()) {
                    effectiveTranscoder = DefaultKryoTranscoderHolder.INSTANCE;
                } else {
                    KryoFallback.warnIfInstalled();
                }
            }
            mc = createSpyMemcachedClient(serverUrl, serverAddresses, new SpyConnectionFactory(effectiveTimeout, effectiveTranscoder, failureMode));
        } catch (final RuntimeException e) {
            warnOnFailure(logger, "Failed to create SpyMemcached client for server(s): " + serverUrl + " (timeout=" + timeout + "ms)", e);
            throw e;
        }
    }

    /**
     * Reads and decodes one entry. The configured timeout limits the wait for the server
     * response. Enqueueing the command and decoding the value can take additional time.
     * Use {@link #containsKey(String)} to check presence without decoding the value.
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
     *     if (loaded != null) {
     *         cache.put("user:123", loaded, 3600000); // also works with transcoders that reject null
     *     }
     * }
     *
     * cache.get((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be retrieved; must not be {@code null}
     * @return the cached object of type {@code T}, or {@code null} if not found, expired, evicted,
     *         stored as {@code null}, or decoded as {@code null} by the active transcoder
     * @throws IllegalStateException if the response is inconsistent with the requested key,
     *         the decoder rejects the received payload as an invalid argument, this
     *         client has been disconnected or is being disconnected, or the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the transcoder throws while decoding a value
     */
    @MayReturnNull
    @Override
    public T get(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return resultOf(enqueueGet(key));
    }

    /**
     * Checks whether the server currently has an entry for {@code key}. This performs a GET and
     * transfers the stored bytes without deserializing the value. A stored {@code null}, a native
     * counter and an empty payload all count as present, even if the payload exceeds this
     * client's value transcoder limit. The result can change immediately.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.incr("views", 1, 1, 60_000);   // creates or increments a native counter
     * cache.containsKey("views");          // returns true without decoding it as an object
     * }</pre>
     *
     * @param key a valid Memcached key as defined by {@link #checkKey(String)}
     * @return {@code true} if the server returned an entry, or {@code false} for a confirmed miss
     * @throws IllegalStateException if disconnected, unable to enqueue the request, or the server
     *         returned an inconsistent response
     * @throws IllegalArgumentException if the key is invalid
     * @throws RuntimeException if the request fails, times out, is cancelled or is interrupted
     */
    public boolean containsKey(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        final MemcachedClient client = openClient();
        checkKey(key);
        return Boolean.TRUE.equals(resultOf(enqueue(() -> client.asyncGet(key, PRESENCE_TRANSCODER))));
    }

    /**
     * Asynchronously retrieves an object from the cache by its key.
     * The operation is executed asynchronously by the underlying SpyMemcached client. This method
     * returns after validation and enqueueing without waiting for the server response; enqueueing
     * can still block briefly if the operation queue is full. The returned Future can be used to
     * check completion status and retrieve the result when available. The operation timeout is
     * configured during client construction. An inconsistent reply or a decoder failure
     * completes the future exceptionally. Its {@code get()} reports the cause through
     * {@link ExecutionException}.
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
     *         {@code null} if absent, stored as {@code null}, or decoded as {@code null} by the active transcoder
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     */
    @Override
    public ContinuableFuture<T> asyncGet(final String key) throws IllegalStateException, IllegalArgumentException {
        return ContinuableFuture.wrap(new CancellationContractFuture<>(enqueueGet(key)));
    }

    // Keep validation and dispatch identical for both APIs. Synchronous reads still go through
    // resultOf to restore the interrupt status that the delegate's blocking get discards.
    @SuppressWarnings("unchecked")
    private Future<T> enqueueGet(final String key) {
        final MemcachedClient client = openClient();
        checkKey(key);
        return (Future<T>) enqueue(() -> client.asyncGet(key));
    }

    /**
     * Retrieves multiple objects in one batched request. The client generally sends one operation
     * to each server owning at least one requested key, reducing round-trips versus individual gets.
     * The result omits missing and expired keys. With the Kryo transcoder, a stored {@code null}
     * appears as a mapping to {@code null}. The caller's array is copied before validation
     * and dispatch, so later mutations cannot change the request.
     *
     * <p>If any server's request expires in the write queue, the whole read fails with a timeout
     * cause. This keeps keys omitted by a stalled or reconnecting server from being mistaken for
     * cache misses. A temporary read error from any server also fails the entire read.
     * Each server may return its hits in any order. A duplicate value or a value for
     * a key outside that server's request fails the read.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and can be called concurrently from multiple threads.
     * The implementation handles concurrent access safely across distributed cache clients.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Basic bulk get
     * Map<String, User> users = cache.getBulk("user:1", "user:2", "user:3");                                   // never null; missing keys are simply absent
     * users.forEach((key, user) -> System.out.println(key + ": " + (user == null ? "null" : user.getName()))); // iterates found entries
     *
     * // Bulk get with missing key handling
     * Map<String, User> admins = cache.getBulk("admin:1", "admin:2", "admin:3"); // returns only the keys present in cache
     * System.out.println("Found " + admins.size() + " out of 3 admins");         // size() <= number of requested keys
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
     * @throws IllegalStateException if a server returns an unrequested or repeated key,
     *         the decoder rejects a stored payload as an invalid argument,
     *         this client has been disconnected or is being disconnected, or the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the transcoder throws while decoding a value
     */
    @Override
    public final Map<String, T> getBulk(final String... keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return resultOf(enqueueBulkGet(keys));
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
     * <p>If a server's request expires before it is written, the future fails with an
     * {@link ExecutionException} whose cause is a {@link TimeoutException}. A temporary
     * read error on any server also fails the entire read, even if another server is pending.
     * A duplicate or unrequested key in a server's reply fails the future with an
     * {@link IllegalStateException} cause, even if another server was asked for that key.
     * A no-argument {@link Future#get()} is bounded by the configured operation timeout; if that
     * outer wait expires, the delegate is cancelled and {@link ExecutionException} is thrown with
     * a {@link TimeoutException} cause (a reply that arrived after the wait expired is returned
     * instead, and the read is not cancelled). A caller-supplied timed {@code get} retains the standard
     * {@code TimeoutException} behavior. Repeated polls count at most once toward each server's
     * consecutive timeout limit. A successful reply, including a miss, resets that server's count
     * even if another server has not replied.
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
    @Override
    public final ContinuableFuture<Map<String, T>> asyncGetBulk(final String... keys) throws IllegalStateException, IllegalArgumentException {
        return wrapBulkFuture(enqueueBulkGet(keys));
    }

    @SuppressWarnings("unchecked")
    private Future<Map<String, T>> enqueueBulkGet(final String[] keys) {
        final MemcachedClient client = openClient();
        final String[] snapshot = snapshotBulkKeys(keys);
        final Future<?> future = Batch.dispatch(() -> client.asyncGetBulk(snapshot), BulkReadFuture::new);
        return (Future<Map<String, T>>) future;
    }

    /**
     * Retrieves multiple objects from the cache using a batched collection request. The client
     * generally sends one operation to each server owning at least one requested key. The client
     * validates a snapshot of the collection before dispatch. Later mutations cannot affect the request.
     * The rules for missing keys, stored nulls, timeouts and invalid replies are the same as for
     * {@link #getBulk(String...)}.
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
     * @throws IllegalStateException if a server returns an unrequested or repeated key,
     *         the decoder rejects a stored payload as an invalid argument,
     *         this client has been disconnected or is being disconnected, or the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element or a
     *         key with an unpaired UTF-16 surrogate, or contains a key that fails the memcached client's key
     *         validation (empty, longer than 250 UTF-8 bytes, or containing a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the transcoder throws while decoding a value
     */
    @Override
    public final Map<String, T> getBulk(final Collection<String> keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return resultOf(enqueueBulkGet(keys));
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
     * <p>A timeout in any server's write queue or an invalid reply fails the whole read, as described by
     * {@link #asyncGetBulk(String...)}.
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
     * Map<String, User> generatedUsers = generatedFuture.get(3000, TimeUnit.MILLISECONDS); // waits up to 3s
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
    @Override
    public final ContinuableFuture<Map<String, T>> asyncGetBulk(final Collection<String> keys) throws IllegalStateException, IllegalArgumentException {
        return wrapBulkFuture(enqueueBulkGet(keys));
    }

    @SuppressWarnings("unchecked")
    private Future<Map<String, T>> enqueueBulkGet(final Collection<String> keys) {
        openClient();
        final List<String> snapshot = snapshotBulkKeys(keys);
        // Collection.toArray can run application code, including disconnect().
        final MemcachedClient client = openClient();
        final Future<?> future = Batch.dispatch(() -> client.asyncGetBulk(snapshot), BulkReadFuture::new);
        return (Future<Map<String, T>>) future;
    }

    /**
     * Takes ownership of a stable key-array view before validation and dispatch. A caller retains
     * ownership of a varargs array and may mutate it as soon as this method starts; dispatching the
     * live array after validation would create a time-of-check/time-of-use gap. Repeated keys are
     * validated and dispatched once. This avoids repeating the driver's key validation and
     * routing work before the ASCII operation builds its own set.
     *
     * @param keys the caller-supplied key array; must not be {@code null}
     * @return a validated private copy of {@code keys}, without repeated keys
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate, an empty key, a key longer than
     *         250 UTF-8 bytes, or a key containing a space, CR, LF, or NUL byte
     */
    private static String[] snapshotBulkKeys(final String... keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);
        return keys.length == 0 ? N.EMPTY_STRING_ARRAY : validateAndCompact(keys.clone(), false);
    }

    /**
     * Copies, validates and deduplicates the collection in iteration order. The array returned by
     * {@link Collection#toArray(java.util.function.IntFunction)} doubles as the dispatch buffer.
     *
     * @param keys the caller-supplied key collection; must not be {@code null}
     * @return a validated private copy of {@code keys}, without repeated keys
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate, an empty key, a key longer than
     *         250 UTF-8 bytes, or a key containing a space, CR, LF, or NUL byte
     */
    private static List<String> snapshotBulkKeys(final Collection<String> keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);
        final String[] raw = keys.toArray(String[]::new);
        if (raw.length == 0) {
            return List.of();
        }
        // An arbitrary Set can use identity or a comparator inconsistent with String.equals.
        // Only skip deduplication for known implementations with string equality.
        final Class<?> type = keys.getClass();
        final boolean distinct = type == HashSet.class || type == LinkedHashSet.class || type == Set.of().getClass();
        return Arrays.asList(validateAndCompact(raw, distinct));
    }

    private static String[] validateAndCompact(final String[] snapshot, final boolean alreadyDistinct) {
        // At most six equality checks for a tiny request avoid a HashSet, table and one node per
        // key. For larger duplicate-heavy inputs, cap the initial table and grow with distinct keys.
        final Set<String> seen = alreadyDistinct || snapshot.length <= 4 ? null : HashSet.newHashSet(Math.min(snapshot.length, 1024));
        int distinct = 0;

        for (int i = 0; i < snapshot.length; i++) {
            final String key = snapshot[i];
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + i);
            }

            if (alreadyDistinct || (seen == null ? !containsEarlierKey(snapshot, distinct, key) : seen.add(key))) {
                checkKey(key);
                // The write index never passes the read index, so this preserves encounter order.
                snapshot[distinct++] = key;
            }
        }

        return distinct == snapshot.length ? snapshot : Arrays.copyOf(snapshot, distinct);
    }

    private static boolean containsEarlierKey(final String[] keys, final int count, final String key) {
        for (int i = 0; i < count; i++) {
            if (key.equals(keys[i])) {
                return true;
            }
        }
        return false;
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
     * <li>The first reply or failure any {@code get} reports for a single-key operation is kept. In
     * spymemcached, a caller whose timed wait expires just as the reply arrives marks the completed
     * operation timed out, so a reply already returned to one caller would become a failure.
     * An expired wait is kept the same way, unless a cancellation or a failure completed the
     * operation first; that earlier outcome then stands, so {@code get} still agrees with
     * {@code isCancelled()}.</li>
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
        private final StatusCode negativeReply;

        /**
         * The one decision to override the delegate's outcome, made by {@code cancel} or failed-wait
         * cleanup. A failed status check during explicit cancellation leaves the request eligible for
         * another attempt. The decider claims {@link #DECIDING} before it checks whether the
         * delegate is done, so a reader that obtained the delegate's outcome and then sees
         * {@link #UNDECIDED} knows the decision will be {@link #DECLINED}. The check runs without a
         * lock (spymemcached's {@code isDone()} can block on its operation's monitor); the outcome is
         * then published under this object's monitor, waking readers that wait for it there.
         */
        private volatile int decision;

        /** The failure of a {@link #FAILED} decision; written before the decision is published. */
        private ExecutionException failure;
        /** The timeout wait failure of a {@link #TIMED_OUT} decision; written before the decision is published. */
        private Exception timeoutCause;
        /** First single-key outcome, published under this object's monitor and read without blocking. */
        private volatile Outcome<R> reported;

        CancellationContractFuture(final Future<R> delegate) {
            this(delegate, null);
        }

        CancellationContractFuture(final Future<R> delegate, final StatusCode negativeReply) {
            this.delegate = delegate;
            this.negativeReply = negativeReply;
        }

        private R checkResult(final R value) throws ExecutionException {
            return negativeReply == null ? checkReadResult(delegate, value) : checkMutationReply(delegate, value, negativeReply);
        }

        /**
         * Returns or throws the first outcome reported by any {@code get}. The driver can still flag a
         * completed single-key operation as timed out: a timed wait that expired before the reply was
         * published flags it afterwards. A bulk read has no such flag and builds a new map per call.
         *
         * @param value the delegate's reply, ignored if {@code failure} is not {@code null}
         * @param failure the delegate's failure, or {@code null} for a reply
         * @return the first reported reply
         * @throws ExecutionException if a failure was reported first
         */
        private R firstOutcome(final R value, final ExecutionException failure) throws ExecutionException {
            if (isBulkRead(delegate)) {
                if (failure != null) {
                    throw failure;
                }
                return value;
            }

            return recordOutcome(value, failure).result();
        }

        private synchronized Outcome<R> recordOutcome(final R value, final ExecutionException failure) {
            if (reported == null) {
                reported = new Outcome<>(value, failure);
            }
            return reported;
        }

        private void recordTimeout(final TimeoutException timeout) {
            // The expiring caller keeps its own timeout. A decoder that already passed the
            // driver's timeout check must still observe it if no reply was reported first.
            if (!isBulkRead(delegate) && !failedBeforeTimeout()) {
                recordOutcome(null, new ExecutionException(timeout));
            }
        }

        /**
         * Whether a cancellation or a failure completed the operation between this wait's expiry and
         * the driver's timeout flag. {@link FirstReply} keeps the earlier status. Recording the timeout
         * over it would make {@code get} contradict {@code isCancelled()}, or hide a server error, so
         * leave the outcome for the next {@code get} to recover through
         * {@link SpyMemcached#firstFailure(Future, ExecutionException, StatusCode, String)}.
         */
        private boolean failedBeforeTimeout() {
            final OperationStatus status = singleKeyStatus(delegate);
            if (status == null || status.isSuccess()) {
                return false;
            }
            final StatusCode code = status.getStatusCode();
            // Only a miss (for reads/deletes) or NOT_STORED (for stores) is an ordinary reply that
            // the timeout supersedes like a value; any other non-success status (e.g. EXISTS,
            // NOT_FOUND on a store, or an unrecognized reply) is a protocol failure to preserve.
            return code != StatusCode.TIMEDOUT && code != expectedNegativeStatus();
        }

        private StatusCode expectedNegativeStatus() {
            return negativeReply != null ? negativeReply : StatusCode.ERR_NOT_FOUND;
        }

        private record Outcome<V>(V value, ExecutionException failure) {
            V result() throws ExecutionException {
                if (failure != null) {
                    throw failure;
                }
                return value;
            }
        }

        /**
         * Decides {@code outcome} unless a decision was already claimed or the delegate has completed
         * (which decides {@link #DECLINED}). An explicit cancellation is also declined if a {@code get}
         * has already reported this operation's outcome.
         *
         * @param outcome {@link #CANCELLED}, {@link #TIMED_OUT}, or {@link #FAILED}
         * @param waitFailure the failed wait that prompted cleanup, or {@code null} for explicit cancellation
         * @return {@code true} if {@code outcome} was decided, so the caller must cancel the delegate
         */
        private boolean decide(final int outcome, final Exception waitFailure) {
            if (!DECISION_UPDATER.compareAndSet(this, UNDECIDED, DECIDING)) {
                return false;
            }

            // Only a successful completion check can rule out cancellation. If the probe itself
            // throws, release the claim so a retry or a later bulk timeout can still cancel work.
            int result = UNDECIDED;
            ExecutionException terminalFailure = null;
            Exception recordedTimeout = null;

            try {
                if (delegate.isDone()) {
                    result = DECLINED;
                    return false;
                }

                result = outcome;
                terminalFailure = waitFailure instanceof final ExecutionException e ? e : null;
                recordedTimeout = outcome == TIMED_OUT ? waitFailure : null;
            } catch (final RuntimeException | Error probeFailure) {
                if (waitFailure == null) {
                    throw probeFailure;
                }

                // With unknown completion status it is unsafe to cancel or poll for a late result.
                // Keep the original failed wait visible to every reader, just as on a failed cancel.
                CacheCleanup.suppressOnce(waitFailure, probeFailure);
                result = FAILED;
                terminalFailure = waitFailure instanceof final ExecutionException e ? e : new ExecutionException(waitFailure);
                return false;
            } finally {
                publish(result, terminalFailure, recordedTimeout);
            }

            return decision == outcome; // publish() can still decline a cancellation
        }

        private synchronized void publish(final int outcome, final ExecutionException outcomeFailure, final Exception recordedTimeout) {
            failure = outcomeFailure;
            timeoutCause = recordedTimeout;
            // The driver's isDone() reads its latch before it takes the operation's monitor. A wait that
            // expires in between completes the operation under that monitor without marking it COMPLETE,
            // so the probe can report a request pending whose timeout a get() has already recorded.
            decision = outcome == CANCELLED && reported != null ? DECLINED : outcome;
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
         * @param waitFailure the wait failure; a failure of the cancellation itself is suppressed onto it
         * @return {@code true} if this call decided {@code outcome}
         */
        final boolean abandon(final int outcome, final Exception waitFailure) {
            if (!decide(outcome, waitFailure)) {
                return false;
            }

            cancelAfterFailure(delegate, waitFailure);
            return true;
        }

        @Override
        public boolean isCancelled() {
            final int current = decisionNow();
            if (current >= CANCELLED) {
                return current != FAILED;
            }

            // A concurrent failed bulk read publishes FAILED before cancelling the still-pending
            // nodes. Never expose that cleanup as a user cancellation, even mid-probe.
            final boolean cancelled = delegate.isCancelled();
            if (decision == FAILED || (!cancelled && (isBulkRead(delegate) || !delegate.isDone()))) {
                return false;
            }
            // A retry reports its status to the original future, but only the operation that
            // actually ran has its cancellation flag set. A reconnect can also do the reverse.
            final OperationStatus status = singleKeyStatus(delegate);
            return status == null ? cancelled : status.getStatusCode() == StatusCode.CANCELLED;
        }

        @Override
        public boolean isDone() {
            return decision >= CANCELLED || delegate.isDone();
        }

        @Override
        public R get() throws InterruptedException, ExecutionException, CancellationException {
            // Read this before the decision. A timeout recorded just after a cancellation was
            // published does not replace it, and one recorded before declines the cancellation.
            final Outcome<R> previous = reported;
            throwIfDecided(decisionNow());
            if (previous != null) {
                return previous.result();
            }

            final R result;

            try {
                result = checkResult(delegate.get());
            } catch (final ExecutionException e) {
                abandonIfPartlyPending(e);
                return firstOutcome(null, settle(e, awaitDecision()));
            } catch (final RuntimeException e) {
                // OperationFuture.get() wraps a timeout in RuntimeException. Wait for any concurrent
                // decision in progress so cancel() winning the race is observed consistently.
                throwIfDecided(awaitDecision());
                if (e.getCause() instanceof final TimeoutException timeout) {
                    recordTimeout(timeout);
                }
                throw e;
            }

            throwIfDecided(awaitDecision());
            return firstOutcome(result, null);
        }

        /**
         * Waits using the caller-supplied timeout. For single-key operations an expired wait
         * completes the future. Later calls report the timeout as an {@link ExecutionException}
         * unless another caller reported a reply or failure first. A bulk read stays pending.
         * An explicit cancellation or bulk failure decided meanwhile overrides the wait's expiry.
         *
         * @param timeout the maximum wait in {@code unit}
         * @param unit the timeout unit
         * @return the delegate result
         * @throws NullPointerException if {@code unit} is {@code null}
         * @throws InterruptedException if the waiting thread is interrupted
         * @throws ExecutionException if the delegate operation or value decoding fails
         * @throws CancellationException if the operation was cancelled
         * @throws TimeoutException if the delegate cannot complete within {@code timeout}, or if a
         *         concurrent {@code cancel} is still being decided when it expires
         */
        @Override
        public R get(final long timeout, final TimeUnit unit)
                throws NullPointerException, InterruptedException, ExecutionException, CancellationException, TimeoutException {
            // Saturating conversion can yield Long.MIN_VALUE. Subtracting elapsed time from
            // that value would turn a nonblocking poll into a centuries-long wait.
            final long timeoutNanos = Math.max(0L, unit.toNanos(timeout));
            final long startNanos = System.nanoTime();

            final Outcome<R> previous = reported; // before the decision, as in get()
            throwIfDecided(decisionNow());
            if (previous != null) {
                return previous.result();
            }

            final R result;

            try {
                result = checkResult(delegate.get(timeout, unit));
            } catch (final ExecutionException e) {
                abandonIfPartlyPending(e);
                return firstOutcome(null, settle(e, awaitDecision(startNanos, timeoutNanos)));
            } catch (final RuntimeException e) {
                // A decoder can fail while another caller is deciding cancellation; wait within our budget.
                throwIfDecided(awaitDecision(startNanos, timeoutNanos));
                throw e;
            } catch (final TimeoutException e) {
                final int current = decisionNow();

                if (current != TIMED_OUT) {
                    throwIfDecided(current); // an explicit cancellation or a failure is the outcome
                }

                recordTimeout(e);
                throw e;
            }

            throwIfDecided(awaitDecision(startNanos, timeoutNanos));
            return firstOutcome(result, null);
        }

        /** Throws the outcome of a {@link #CANCELLED}, {@link #TIMED_OUT}, or {@link #FAILED} decision; otherwise returns. */
        final void throwIfDecided(final int current) throws ExecutionException, CancellationException {
            if (current == CANCELLED) {
                throw new CancellationException("Cancelled");
            } else if (current == TIMED_OUT) {
                throw cancellationForTimeout();
            } else if (current == FAILED) {
                throw failure;
            }
        }

        private CancellationException cancellationForTimeout() {
            final CancellationException cancelled = new CancellationException("Cancelled after get() timed out");
            if (timeoutCause != null) {
                cancelled.initCause(timeoutCause);
            }
            return cancelled;
        }

        /**
         * spymemcached's bulk future checks each node operation after its wait expires, so it can report
         * one node's failure or discarded request while another node's request is still pending. Such a
         * read can never succeed: it is decided {@link #FAILED} with this failure, and its pending part
         * is cancelled.
         */
        final void abandonIfPartlyPending(final ExecutionException e) {
            // Only a bulk read can fail before all of its operations finish. decide() checks
            // completion once after claiming the decision, so a competing reader need not probe.
            if (isBulkRead(delegate)) {
                abandon(FAILED, e);
            }
        }

        /**
         * Returns the exception to throw for a failed delegate {@code get}, given the {@code current}
         * decision, which overrides it; otherwise a wrapped {@link CancellationException} is thrown bare
         * when the delegate reports itself cancelled.
         */
        final ExecutionException settle(final ExecutionException e, final int current) throws CancellationException {
            if (current == CANCELLED) {
                throw e.getCause() instanceof final CancellationException cancellation ? cancellation : new CancellationException("Cancelled");
            } else if (current == TIMED_OUT) {
                throw cancellationForTimeout();
            } else if (current == FAILED) {
                return failure;
            }

            final ExecutionException outcome = firstFailure(delegate, e, expectedNegativeStatus(), negativeReply != null ? "mutation" : "read");
            if (outcome.getCause() instanceof final CancellationException cancellation && isCancelled()) {
                throw cancellation;
            }
            return outcome;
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
            } catch (final RuntimeException e) {
                throwIfDecided(boundedDecision(startNanos, timeoutNanos));
                throw e;
            } catch (final TimeoutException e) {
                // A timed-out bulk request is no longer useful to this caller. Cancellation also
                // keeps reconnect queues from retaining work that may never receive a response.
                if (abandon(TIMED_OUT, e)) {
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
                // The budget has already elapsed. Only poll for a reply that won the race.
                return delegate.get(0L, TimeUnit.MILLISECONDS);
            } catch (final ExecutionException e) {
                throw settle(e, DECLINED);
            } catch (final TimeoutException unexpected) {
                // Cannot happen (the delegate is done); report the original expiry if it does.
                CacheCleanup.suppressOnce(waitTimeout, unexpected);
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
     * // KryoTranscoder accepts null. If Kryo is missing or cannot initialize, the stock
     * // SerializingTranscoder fallback rejects null values. A null key is always rejected.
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
     * @param value the value to cache. {@link KryoTranscoder} accepts {@code null}. The stock
     *              {@link SerializingTranscoder} (whether used as the fallback when Kryo is unavailable
     *              or supplied explicitly) rejects {@code null} with {@code IllegalArgumentException}.
     *              Any other custom transcoder (including a {@code SerializingTranscoder} subclass)
     *              defines its own policy
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return {@code true} for a {@code STORED} reply or {@code false} for {@code NOT_STORED}
     * @throws IllegalStateException if the client is disconnecting or disconnected, if the queue stays full
     *         or the thread is interrupted during enqueueing, or if the server sends an unexpected reply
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
        return mutationResult(enqueueStore(StoreType.set, key, value, liveTime), StatusCode.ERR_NOT_STORED);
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
     * @param value the value to cache. {@link KryoTranscoder} accepts {@code null}. The stock
     *              {@link SerializingTranscoder} (whether used as the fallback when Kryo is unavailable
     *              or supplied explicitly) rejects {@code null} with {@code IllegalArgumentException}.
     *              Any other custom transcoder (including a {@code SerializingTranscoder} subclass)
     *              defines its own policy
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return a {@link ContinuableFuture} that yields {@code true} for {@code STORED} or {@code false} for {@code NOT_STORED}.
     *         The future completes exceptionally if the server sends an unexpected reply.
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
        return ContinuableFuture.wrap(new CancellationContractFuture<>(enqueueStore(StoreType.set, key, value, liveTime), StatusCode.ERR_NOT_STORED));
    }

    /**
     * Compatibility alias for {@link #asyncPut(String, Object, long)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Migrate an existing Future variable without changing its declared type.
     * Future<Boolean> write = cache.asyncPut("theme", "blue", 60_000);   // dispatches the write
     * }</pre>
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
     * The receiving server performs the check and write atomically. The method blocks until
     * the operation completes or times out. If the key already exists, this operation will
     * fail and return {@code false}. The liveTime is converted from milliseconds to seconds
     * for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an absolute
     * Unix expiration timestamp rather than a relative offset.
     *
     * <p>Only one concurrent add of an absent key can succeed on the same server while that
     * entry remains present. The default routing policy can change servers during an outage.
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
     * // Install a shared entry only once.
     * cache.add("user:system", systemUser, 0);   // returns false if the key already exists
     *
     * cache.add((String) null, user, 3600000); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated; must not be {@code null}
     * @param value the value to cache. {@link KryoTranscoder} accepts {@code null}. The stock
     *              {@link SerializingTranscoder} (whether used as the fallback when Kryo is unavailable
     *              or supplied explicitly) rejects {@code null} with {@code IllegalArgumentException}.
     *              Any other custom transcoder (including a {@code SerializingTranscoder} subclass)
     *              defines its own policy
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return {@code true} if the object was added; {@code false} if the key already exists
     * @throws IllegalStateException if the client is disconnecting or disconnected, if the queue stays full
     *         or the thread is interrupted during enqueueing, or if the server sends an unexpected reply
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
        return mutationResult(enqueueStore(StoreType.add, key, value, liveTime), StatusCode.ERR_NOT_STORED);
    }

    /**
     * Asynchronously adds an object to the cache only if the key doesn't already exist.
     * The receiving server performs the check and write atomically. The method
     * returns after validation, synchronous value serialization, and enqueueing without waiting for
     * the server response; enqueueing can still block briefly if the operation queue is full. If the
     * key already exists, the Future will contain {@code false}. The liveTime is converted from
     * milliseconds to seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are
     * stored as an absolute Unix expiration timestamp rather than a relative offset.
     *
     * <p>Only one concurrent add of an absent key can succeed on the same server while that
     * entry remains present. The default routing policy can change servers during an outage.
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
     * @param value the value to cache. {@link KryoTranscoder} accepts {@code null}. The stock
     *              {@link SerializingTranscoder} (whether used as the fallback when Kryo is unavailable
     *              or supplied explicitly) rejects {@code null} with {@code IllegalArgumentException}.
     *              Any other custom transcoder (including a {@code SerializingTranscoder} subclass)
     *              defines its own policy
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return a {@link ContinuableFuture} that will yield {@code true} if the add succeeded, or {@code false}
     *         if the key already exists.
     *         The future completes exceptionally if the server sends an unexpected reply.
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
        return ContinuableFuture.wrap(new CancellationContractFuture<>(enqueueStore(StoreType.add, key, value, liveTime), StatusCode.ERR_NOT_STORED));
    }

    /**
     * Replaces an object in the cache only if the key already exists.
     * The receiving server performs the check and write atomically. The method blocks until
     * the operation completes or times out. If the key doesn't exist, this operation will
     * fail and return {@code false}. The liveTime is converted from milliseconds to seconds
     * for Memcached (rounded up if not exact). TTLs longer than 30 days are stored as an absolute
     * Unix expiration timestamp rather than a relative offset.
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
     * @param value the value to cache. {@link KryoTranscoder} accepts {@code null}. The stock
     *              {@link SerializingTranscoder} (whether used as the fallback when Kryo is unavailable
     *              or supplied explicitly) rejects {@code null} with {@code IllegalArgumentException}.
     *              Any other custom transcoder (including a {@code SerializingTranscoder} subclass)
     *              defines its own policy
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return {@code true} if the object was replaced; {@code false} if the key does not exist
     * @throws IllegalStateException if the client is disconnecting or disconnected, if the queue stays full
     *         or the thread is interrupted during enqueueing, or if the server sends an unexpected reply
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
        return mutationResult(enqueueStore(StoreType.replace, key, value, liveTime), StatusCode.ERR_NOT_STORED);
    }

    /**
     * Asynchronously replaces an object in the cache only if the key already exists.
     * The receiving server performs the check and write atomically. The method
     * returns after validation, synchronous value serialization, and enqueueing without waiting for
     * the server response; enqueueing can still block briefly if the operation queue is full. If the
     * key doesn't exist, the Future will contain {@code false}. The liveTime is converted from
     * milliseconds to seconds for Memcached (rounded up if not exact). TTLs longer than 30 days are
     * stored as an absolute Unix expiration timestamp rather than a relative offset.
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
     * @param value the value to cache. {@link KryoTranscoder} accepts {@code null}. The stock
     *              {@link SerializingTranscoder} (whether used as the fallback when Kryo is unavailable
     *              or supplied explicitly) rejects {@code null} with {@code IllegalArgumentException}.
     *              Any other custom transcoder (including a {@code SerializingTranscoder} subclass)
     *              defines its own policy
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative means no expiration); a
     *                 positive value is converted to seconds, rounded up if not exact; values over 30
     *                 days are stored as an absolute expiration timestamp. A TTL whose absolute
     *                 expiration would exceed epoch second 2^31-1 (January 2038) is rejected with
     *                 {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return a {@link ContinuableFuture} that will yield {@code true} if the replacement succeeded, or
     *         {@code false} if the key does not exist.
     *         The future completes exceptionally if the server sends an unexpected reply.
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
        return ContinuableFuture.wrap(new CancellationContractFuture<>(enqueueStore(StoreType.replace, key, value, liveTime), StatusCode.ERR_NOT_STORED));
    }

    private Future<Boolean> enqueueStore(final StoreType type, final String key, final T value, final long liveTime) {
        final MemcachedClient client = openClient();
        checkKey(key);
        checkValue(client, value);
        final int expiration = toMemcachedExpiration(liveTime);
        return enqueue(() -> switch (type) {
            case set -> client.set(key, expiration, value);
            case add -> client.add(key, expiration, value);
            case replace -> client.replace(key, expiration, value);
        });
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
     * @throws IllegalStateException if the client is disconnecting or disconnected, if the queue stays full
     *         or the thread is interrupted during enqueueing, or if the server sends an unexpected reply
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted
     */
    @Override
    public boolean remove(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        return mutationResult(enqueueRemove(key), StatusCode.ERR_NOT_FOUND);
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
     *         {@code false} if the key was not found.
     *         The future completes exceptionally if the server sends an unexpected reply.
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         operation cannot be enqueued because the operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     */
    public ContinuableFuture<Boolean> asyncRemove(final String key) throws IllegalStateException, IllegalArgumentException {
        return ContinuableFuture.wrap(new CancellationContractFuture<>(enqueueRemove(key), StatusCode.ERR_NOT_FOUND));
    }

    private Future<Boolean> enqueueRemove(final String key) {
        final MemcachedClient client = openClient();
        checkKey(key);
        return enqueue(() -> client.delete(key));
    }

    /**
     * Compatibility alias for {@link #asyncRemove(String)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // The replacement also works with an existing Future variable.
     * Future<Boolean> removal = cache.asyncRemove("theme");   // resolves to false if the key was absent
     * }</pre>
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
     * decimal string representation. An unsigned server result exceeding {@link Long#MAX_VALUE}
     * raises {@link ArithmeticException} after the server applies the increment.
     *
     * <p>The receiving server serializes concurrent updates to this counter. The default
     * routing policy can direct updates to different servers during an outage.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple counter
     * long pageViews = cache.incr("page:views"); // returns value+1, or -1 if "page:views" does not exist
     * if (pageViews != -1) {
     *     System.out.println("Page views: " + pageViews); // printed when the key existed
     * } else {
     *     // The seeding overload writes ASCII digits independently of the value transcoder.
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
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long incr(final String key) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutate(Mutator.incr, key, 1L);
    }

    /**
     * Atomically increments a numeric value by a specified amount.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Only works with string
     * representations of 64-bit unsigned integers stored in Memcached. The value must be stored as a
     * decimal string representation. An unsigned server result exceeding {@link Long#MAX_VALUE}
     * raises {@link ArithmeticException} after the server applies the increment.
     *
     * <p>The receiving server serializes concurrent updates to this counter. The default
     * routing policy can direct updates to different servers during an outage.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Game score increment
     * long score = cache.incr("player:score", 10); // returns value+10, or -1 if the key is absent
     * if (score != -1) {
     *     System.out.println("New score: " + score); // printed when the key existed
     * } else {
     *     // Use the seeding overload to initialize this dedicated counter key.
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
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long incr(final String key, final long delta) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutate(Mutator.incr, key, delta);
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
     * @param defaultValue the non-negative initial value stored for an absent key.
     *                     The first insert stores this value unchanged, without applying {@code delta}.
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value plus {@code delta};
     *         {@code -1} if the key could neither be found nor seeded (e.g., deleted concurrently
     *         between the seeding attempt and the retry)
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long incr(final String key, final long delta, final long defaultValue)
            throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutateWithAsciiSeed(Mutator.incr, key, delta, defaultValue, 0L);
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
     * @param defaultValue the non-negative initial value stored for an absent key.
     *                     The first insert stores this value unchanged, without applying {@code delta}.
     * @param liveTime the time-to-live in milliseconds for the key ({@code 0} or negative means no
     *                 expiration); a positive value is converted to seconds, rounded up if not exact;
     *                 values over 30 days are stored as an absolute expiration timestamp. A TTL whose
     *                 absolute expiration would exceed epoch second 2^31-1 (January 2038) is rejected
     *                 with {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value plus {@code delta};
     *         {@code -1} if the key could neither be found nor seeded (e.g., deleted concurrently
     *         between the seeding attempt and the retry)
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative; or if
     *         {@code liveTime} exceeds the supported relative or absolute expiration range
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long incr(final String key, final long delta, final long defaultValue, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutateWithAsciiSeed(Mutator.incr, key, delta, defaultValue, liveTime);
    }

    /**
     * Atomically decrements a numeric value by 1.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Values cannot go below 0
     * (Memcached prevents underflow - attempting to decrement 0 results in 0, not a negative value).
     * Only works with string representations of 64-bit unsigned integers stored in Memcached. The value
     * must be stored as a decimal string representation. An unsigned server result exceeding
     * {@link Long#MAX_VALUE} raises {@link ArithmeticException} after the server applies the decrement.
     *
     * <p>The receiving server serializes concurrent updates to this counter. The default
     * routing policy can direct updates to different servers during an outage.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Initialize an absent token count in the native counter format.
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
     *     // Either the last unit was taken (1 -> 0) or stock was already 0 (Memcached clamps at 0)
     *     System.out.println("Inventory reached zero");
     * }
     *
     * cache.decr((String) null); // throws IllegalArgumentException (key must not be null)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented; must not be {@code null}
     * @return the value after the decrement (cannot be negative due to Memcached's underflow
     *         clamping), or {@code -1} if the key does not exist
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or fails the memcached client's key validation (empty, longer than 250 UTF-8 bytes, or containing
     *         a space, CR, LF, or NUL byte)
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long decr(final String key) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutate(Mutator.decr, key, 1L);
    }

    /**
     * Atomically decrements a numeric value by a specified amount.
     *
     * <p><b>Memcached-Specific Behavior:</b> If the key doesn't exist, returns -1. Values cannot go below 0
     * (Memcached prevents underflow - if delta is larger than the current value, the result will be 0, not negative).
     * Only works with string representations of 64-bit unsigned integers stored in Memcached. The value
     * must be stored as a decimal string representation. An unsigned server result exceeding
     * {@link Long#MAX_VALUE} raises {@link ArithmeticException} after the server applies the decrement.
     *
     * <p>The receiving server serializes concurrent updates to this counter. The default
     * routing policy can direct updates to different servers during an outage.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Decrement an existing counter. Use a zero delta to read it without changing its value.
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
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    @Override
    public long decr(final String key, final long delta) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutate(Mutator.decr, key, delta);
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
     * @param defaultValue the non-negative initial value stored for an absent key.
     *                     The first insert stores this value unchanged, without applying {@code delta}.
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value minus {@code delta},
     *         clamped at {@code 0}; {@code -1} if the key could neither be found nor seeded
     *         (e.g., deleted concurrently between the seeding attempt and the retry)
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long decr(final String key, final long delta, final long defaultValue)
            throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutateWithAsciiSeed(Mutator.decr, key, delta, defaultValue, 0L);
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
     * @param defaultValue the non-negative initial value stored for an absent key.
     *                     The first insert stores this value unchanged, without applying {@code delta}.
     * @param liveTime the time-to-live in milliseconds for the key ({@code 0} or negative means no
     *                 expiration); a positive value is converted to seconds, rounded up if not exact;
     *                 values over 30 days are stored as an absolute expiration timestamp. A TTL whose
     *                 absolute expiration would exceed epoch second 2^31-1 (January 2038) is rejected
     *                 with {@code IllegalArgumentException} (spymemcached's signed 32-bit {@code int} expiration limit).
     * @return the value after the operation: {@code defaultValue} if the key did not exist (no
     *         delta applied on insert), otherwise the previously stored value minus {@code delta},
     *         clamped at {@code 0}; {@code -1} if the key could neither be found nor seeded
     *         (e.g., deleted concurrently between the seeding attempt and the retry)
     * @throws IllegalStateException if the server returns an invalid counter reply, the client is
     *         disconnecting or disconnected, the operation queue remains full beyond its maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16
     *         surrogate, is empty, exceeds 250 UTF-8 bytes, or contains a space, CR, LF, or NUL byte;
     *         or if {@code delta} is negative or {@code defaultValue} is negative; or if
     *         {@code liveTime} exceeds the supported relative or absolute expiration range
     * @throws ArithmeticException if the server applied the mutation but the result exceeds {@link Long#MAX_VALUE}
     * @throws RuntimeException if the operation fails or is cancelled, the response wait times out
     *         or is interrupted, or the key holds a value that is not an ASCII decimal counter (e.g. a value previously stored via {@code put})
     */
    public long decr(final String key, final long delta, final long defaultValue, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException {
        return mutateWithAsciiSeed(Mutator.decr, key, delta, defaultValue, liveTime);
    }

    private MemcachedClient counterClient(final String key, final long delta) {
        final MemcachedClient client = openClient();
        checkKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        return client;
    }

    private long mutate(final Mutator operation, final String key, final long delta) {
        return sendMutation(counterClient(key, delta), operation, key, delta);
    }

    // Use the asynchronous operation even for synchronous counters. The driver's blocking API
    // loses the interrupt flag and returns the same -1 for errors and a missing key.
    private long sendMutation(final MemcachedClient client, final Mutator operation, final String key, final long delta) {
        final OperationFuture<Long> future = enqueue(() -> operation == Mutator.incr ? client.asyncIncr(key, delta) : client.asyncDecr(key, delta));
        final Long boxed;
        try {
            boxed = resultOf(future);
        } catch (final RuntimeException failure) {
            throw unexpectedStatusFailure(future, failure, StatusCode.ERR_NOT_FOUND, "counter");
        }
        if (boxed == null) {
            throw new IllegalStateException("Unexpected null Memcached counter response: " + future.getStatus());
        }
        final long result = boxed;
        if (result < 0) {
            // Spymemcached uses -1 for every unsuccessful status. Only a miss permits a
            // seeding add. An out-of-range reply means the server already applied the delta.
            final OperationStatus status = future.getStatus();
            if (status != null && status.getStatusCode() == StatusCode.ERR_DELTA_BADVAL) {
                throw deltaOverflowFailure(status);
            }
            if (result != -1 || status == null || status.getStatusCode() != StatusCode.ERR_NOT_FOUND) {
                // The driver accepts signed replies, including a literal "-1". Only the
                // protocol's NOT_FOUND status proves it is safe to try a seeding add.
                throw ExceptionUtil.toRuntimeException(responseFailure("counter", status));
            }
        }
        return result;
    }

    /**
     * Validates an {@code ERR_DELTA_BADVAL} counter reply emitted by {@link CacheOperationFactory#mutate}
     * and converts it into {@link ArithmeticException} for unsigned 64-bit values above
     * {@link Long#MAX_VALUE}, or {@link IllegalStateException} for any malformed or in-range reply.
     */
    private static RuntimeException deltaOverflowFailure(final OperationStatus status) {
        final String message = status.getMessage();
        if (!isAsciiDigits(message)) {
            return new IllegalStateException("Invalid Memcached counter response: " + message);
        }
        final long unsigned;
        try {
            unsigned = Long.parseUnsignedLong(message);
        } catch (final NumberFormatException malformed) {
            return new IllegalStateException("Invalid Memcached counter response: " + message, malformed);
        }
        if (unsigned >= 0L) {
            return new IllegalStateException("Invalid Memcached counter response: " + message);
        }
        return new ArithmeticException("Memcached counter result does not fit in a signed long: " + message);
    }

    /** Returns whether {@code value} is non-null, non-empty, and composed solely of ASCII decimal digits {@code '0'..'9'}. */
    private static boolean isAsciiDigits(final String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            final char ch = value.charAt(i);
            if (ch < '0' || ch > '9') {
                return false;
            }
        }
        return true;
    }

    /**
     * Implements incr/decr-with-default on the ASCII protocol without going through spymemcached's
     * {@code mutateWithDefault}, which seeds an absent key via the client's <em>default</em>
     * transcoder. A Kryo payload can provoke {@code CLIENT_ERROR} or be interpreted as an
     * unintended decimal number. Seeding with an atomic {@code add} and
     * {@link #ASCII_COUNTER_TRANSCODER} preserves the requested decimal value.
     *
     * <p>Semantics mirror memcached's incr-with-default: when the key is absent, the stored value
     * is {@code defaultValue} and that same value is returned — the delta is NOT applied on the
     * initial insert.
     *
     * <p>A successful mutation whose result does not fit in a signed {@code long} is reported
     * as an arithmetic failure. Never seed or retry it, since the delta already took effect.
     *
     * @param operation the counter operation
     * @param key the counter key
     * @param delta the non-negative mutation amount
     * @param defaultValue the non-negative seed stored when the key is absent
     * @param liveTime the seed lifetime in milliseconds, with non-positive values meaning no expiration
     * @return the post-operation value, or {@code -1} if the key could neither be found nor seeded
     *         (e.g., deleted concurrently between the seeding attempt and the retry)
     * @throws IllegalArgumentException if a key, delta, seed or expiration is invalid
     * @throws IllegalStateException if the server returns an invalid counter or seeding reply or an operation
     *         cannot be enqueued because the underlying client is
     *         shutting down, the operation queue remains full beyond the client's maximum block time, or
     *         the calling thread is interrupted before or while waiting for queue space
     * @throws ArithmeticException if a mutation produces a value above {@link Long#MAX_VALUE}
     * @throws RuntimeException if an operation times out, fails, or is cancelled, if the calling thread is
     *         interrupted while waiting, or if the key holds a value that is not an ASCII decimal counter
     */
    private long mutateWithAsciiSeed(final Mutator operation, final String key, final long delta, final long defaultValue, final long liveTime) {
        final MemcachedClient client = counterClient(key, delta);
        // The server cannot mutate a negative ASCII seed. Validate the seed and TTL before
        // any mutation, even when a hit would not use either one.
        N.checkArgNotNegative(defaultValue, cs.defaultValue);
        final int expiration = toMemcachedExpiration(liveTime);
        final long result = sendMutation(client, operation, key, delta);

        if (result != -1) {
            return result;
        }

        // Recheck before each follow-up request. A graceful disconnect can start between
        // round-trips and leave work enqueued behind its queue-draining barrier.
        final MemcachedClient seedClient = openClient();
        final OperationFuture<Boolean> addFuture = enqueue(() -> seedClient.add(key, expiration, String.valueOf(defaultValue), ASCII_COUNTER_TRANSCODER));
        if (mutationResult(addFuture, StatusCode.ERR_NOT_STORED)) {
            return defaultValue;
        }

        // Only a confirmed lost add justifies applying the delta to a competing writer's value.
        return sendMutation(openClient(), operation, key, delta);
    }

    /**
     * Requests an immediate flush from every configured Memcached server.
     * Each server that accepts the operation removes all of its keys. The method blocks until the
     * flush completes or times out. Use with extreme caution in production environments
     * as this is a destructive operation that cannot be undone.
     *
     * <p><b>Partial flushes:</b> each server must report success. The command is enqueued to
     * each server in turn. If enqueueing fails, the client attempts to cancel commands still
     * waiting to be written. A driver cancellation also ends the wait and abandons queued
     * commands on other servers. Cleanup continues across servers if a cancellation callback fails.
     * Later failures are suppressed on the original failure. If the response wait times out or is
     * interrupted, the client also attempts to cancel outstanding requests even if another server's request was already
     * cancelled. A command whose transmission has begun can still take effect.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe. A server that accepts the command makes
     * the flush visible to all of its clients immediately; the invalidated data cannot be recovered.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use only with dedicated test servers. The flush affects every namespace.
     * @AfterEach
     * void clearTestCache() {
     *     cache.flushAll();   // waits for all servers and throws if any reject the flush
     * }
     * }</pre>
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, if the flush
     *         operations cannot be enqueued because an operation queue remains full beyond the client's maximum
     *         block time or the calling thread is interrupted before or while waiting for queue space, or if the flush is
     *         not reported successful by every server
     * @throws CancellationException if the driver discards a pending flush
     * @throws RuntimeException if the operation fails, the response wait times out or is interrupted
     */
    @Override
    public void flushAll() throws IllegalStateException, CancellationException, RuntimeException {
        if (!Boolean.TRUE.equals(resultOf(enqueueFlush()))) {
            throw new IllegalStateException("The Memcached flush was not reported successful");
        }
    }

    /**
     * Asynchronously requests a flush from every configured Memcached server. The method returns
     * after enqueueing without waiting for server responses; enqueueing can still block briefly if
     * the operation queue is full. The returned Future can be used to check when the operation
     * completes. Each server that accepts the destructive command invalidates all of its keys, and
     * the operation cannot be undone. Use with extreme caution in production.
     *
     * <p><b>Multi-server results:</b> each server must accept the flush for the future to return
     * {@code true}. A rejection, server error or timeout in a server's write queue makes the
     * aggregate result {@code false}, even if another server subsequently reports success.
     * As described for {@link #flushAll()}, an enqueue failure can leave earlier servers flushed, and
     * cancelling the returned future stops the flush only on servers it has not been sent to yet.
     * A cancellation that reaches the flush makes {@code cancel} return {@code true} even when every
     * server had already been sent the command (spymemcached marks those operations cancelled but
     * reports {@code false}); a flush that has already completed cannot be cancelled, and its
     * {@code cancel} returns {@code false} without touching it. If the driver discards a pending
     * request, the future reports cancellation and abandons requests still queued for transmission.
     * If cancellation callbacks fail, the client attempts the remaining cancellations before
     * propagating the first failure with any subsequent failures suppressed.
     * Each node's first status stands even if a reconnect cancels its operation before completion.
     * Requests whose transmission has already begun can still take effect.
     * No-argument {@link Future#get()} waits for server responses up to the configured operation timeout.
     * If the wait expires and a reply is already available during cleanup, the future keeps that result.
     * Otherwise the first caller to attempt cancellation rethrows a {@code RuntimeException}
     * with its {@link TimeoutException} cause. Later callers see a {@link CancellationException} caused
     * by that failure, or an {@link ExecutionException} wrapping it if cancellation did not take effect.
     * An interrupt during cleanup throws {@link InterruptedException} with the wait failure suppressed.
     * A caller-timed {@code get(timeout, unit)} never cancels the flush. It throws {@link TimeoutException}
     * if its budget expires while a cancellation requested through this future is still being recorded.
     * If the driver has cancelled the flush, it throws {@link CancellationException} even with a zero
     * timeout. It first waits, within its budget, for the remaining commands to be abandoned. Timed
     * callers share one cleanup task, which continues in the background after a caller's deadline
     * even if no one polls the future again. Once recorded, every get reports the same outcome.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe but its effects are visible immediately to all clients
     * once the flush completes.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use only with dedicated test servers. Dispatch one flush.
     * ContinuableFuture<Boolean> flush = cache.asyncFlushAll();   // requests a flush from every server
     * try {
     *     boolean accepted = flush.get(2, TimeUnit.SECONDS);   // true only if every server accepted it
     * } catch (TimeoutException e) {
     *     flush.cancel(true);   // best effort, commands already sent can still take effect
     *     throw e;
     * }
     * }</pre>
     *
     * @return a {@link ContinuableFuture} that yields {@code true} when every server accepted the
     *         flush, or {@code false} when any server reported failure or timed out before transmission
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     */
    @Override
    public ContinuableFuture<Boolean> asyncFlushAll() throws IllegalStateException {
        return ContinuableFuture.wrap(new FlushFuture(enqueueFlush()));
    }

    private Future<Boolean> enqueueFlush() {
        return Batch.dispatch(openClient()::flush, (_, batch) -> new NodeFlushFuture(batch, operationTimeoutMillis));
    }

    /**
     * Requests a delayed flush from every configured Memcached server.
     * The method blocks until the scheduling completes or times out. The flush will occur on each
     * server that accepts the command after the delay expires. This destructive operation removes
     * all keys from those servers and cannot be undone. The delay is converted from milliseconds
     * to seconds for Memcached (rounded up if not exact); delays longer than 30 days are converted
     * to an absolute Unix timestamp computed from this client's clock (subject to client/server
     * clock skew).
     * As with {@link #asyncFlushAll()}, a successful result requires a successful response
     * from every configured server.
     * The partial-flush caveats of {@link #flushAll()} apply to the scheduling request as well.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe but its effects are visible immediately to all clients
     * after the delay period expires.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Schedule a flush to happen in 5 seconds
     * boolean scheduled = cache.flushAll(5000); // relative delay of 5s on each server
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
     * @return {@code true} if every server accepted the flush, or {@code false} if any server
     *         reported failure or timed out before transmission
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code delay} is large enough that its absolute expiration timestamp
     *         would exceed spymemcached's signed 32-bit {@code int} expiration limit (epoch second {@code 2^31-1},
     *         roughly beyond the year 2038)
     * @throws CancellationException if the driver discards a pending flush
     * @throws RuntimeException if the operation fails, or the response wait times out or is interrupted
     */
    public boolean flushAll(final long delay) throws IllegalStateException, IllegalArgumentException, CancellationException, RuntimeException {
        return Boolean.TRUE.equals(resultOf(enqueueFlush(delay)));
    }

    /**
     * Asynchronously schedules a flush after a delay. The method returns after enqueueing without
     * waiting for server responses; enqueueing can still block briefly if the operation queue is
     * full. The flush will occur on each server that accepted it after the delay expires. This is a
     * destructive operation that removes all keys from those servers and cannot be undone. The
     * delay is converted from milliseconds to seconds for Memcached (rounded up if not exact); delays
     * longer than 30 days are converted to an absolute Unix timestamp computed from this client's
     * clock (subject to client/server clock skew).
     * The result requires every server to accept the flush. Timeout and cancellation behavior
     * and the possibility of a partial flush are described by {@link #asyncFlushAll()}.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe but its effects are visible immediately to all clients
     * after the delay period expires.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Schedule a flush to happen in 10 seconds
     * ContinuableFuture<Boolean> scheduleFuture = cache.asyncFlushAll(10000); // 10000ms -> relative delay of 10s
     * boolean scheduled = scheduleFuture.get();                               // true if every server accepted it
     *
     * // Like set/add/replace expirations, delays over 30 days are sent as an absolute
     * // now+delay Unix timestamp (memcached's protocol rule for all expiration values).
     * cache.asyncFlushAll(3_456_000_000L); // 40 days -> absolute timestamp 40 days from now
     *
     * // Async delayed flush with timeout (requires: import java.util.concurrent.TimeoutException;)
     * ContinuableFuture<Boolean> timedSchedule = cache.asyncFlushAll(30000); // 30000ms -> relative delay of 30s
     * try {
     *     boolean scheduledInTime = timedSchedule.get(1000, TimeUnit.MILLISECONDS); // waits up to 1s
     *     System.out.println("Flush scheduled: " + scheduledInTime);                // true if every server accepted it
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
     * @return a {@link ContinuableFuture} that yields {@code true} if every server accepted the
     *         flush, or {@code false} if any server reported failure or timed out before transmission
     * @throws IllegalStateException if this client has been disconnected or is being disconnected, or if the
     *         flush operations cannot be enqueued because an operation queue remains full beyond the client's
     *         maximum block time or the calling thread is interrupted before or while waiting for queue space
     * @throws IllegalArgumentException if {@code delay} is large enough that its absolute expiration timestamp
     *         would exceed spymemcached's signed 32-bit {@code int} expiration limit (epoch second {@code 2^31-1},
     *         roughly beyond the year 2038)
     */
    @Override
    public ContinuableFuture<Boolean> asyncFlushAll(final long delay) throws IllegalStateException, IllegalArgumentException {
        return ContinuableFuture.wrap(new FlushFuture(enqueueFlush(delay)));
    }

    private Future<Boolean> enqueueFlush(final long delay) {
        final MemcachedClient client = openClient();
        // flush_all uses the same expiration encoding as stores. A raw 40-day delay would
        // be interpreted as a timestamp in 1970 and flush almost immediately.
        final int expiration = toMemcachedExpiration(delay);
        return Batch.dispatch(() -> client.flush(expiration), (_, batch) -> new NodeFlushFuture(batch, operationTimeoutMillis));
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
     * The wrapper releases its reference to the driver even if shutdown fails.
     * The calling thread retains any pending interrupt.
     *
     * <p>Call this method when the application or component that owns the shared client shuts
     * down. It releases network connections, thread pools, and other client resources.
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
    public void disconnect() {
        shutdown(-1L);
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
     * queue block time per server (10 seconds with this client's connection settings). Waiting for
     * another disconnect in progress, and resource teardown afterward, are also
     * outside that bound. A zero timeout skips the graceful enqueueing and response wait; it does not
     * guarantee an immediate method return.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe and uses synchronization to ensure only
     * one disconnect occurs. It publishes the terminal state before the graceful queue wait begins,
     * so cache operations that start afterwards fail with {@link IllegalStateException} during
     * teardown. An operation already past its shutdown check when this method is called can still be
     * enqueued during the graceful wait, after the no-op barrier, and is then abandoned when the
     * connections close. The wrapper releases its reference to the driver even if shutdown
     * fails. The calling thread retains any pending interrupt.
     *
     * <p>Call this method when the application or component that owns the shared client shuts
     * down. It releases connections, thread pools, and other resources after the optional
     * graceful response wait. Repeated calls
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
     * @throws RuntimeException if the calling thread is interrupted during the graceful wait, if the
     *         no-op operations used for that wait cannot be enqueued ({@link IllegalStateException}),
     *         or if the delegate's shutdown sequence fails unexpectedly;
     *         the client is shut down in any case. With a positive timeout, a caller whose
     *         interrupt status is already set is refused at that enqueue step, and, as for cache
     *         operations, the refusal carries an {@link InterruptedException} cause. Whenever the cause
     *         is {@link InterruptedException}, the calling thread's interrupt status is set when this
     *         method throws.
     */
    public void disconnect(final long timeout) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNegative(timeout, cs.timeout);
        shutdown(timeout);
    }

    private void shutdown(final long timeout) {
        final MemcachedClient client = mc;
        if (client == null) {
            return;
        }

        // Serialize teardown on the private delegate. MemcachedLock may already hold its
        // close lock, so taking the public client monitor would risk a lock-order inversion.
        synchronized (client) {
            if (isShutdown) {
                return;
            }
            // Publish first, even if teardown throws. A negative timeout denotes the no-arg overload.
            isShutdown = true;
            final Thread caller = Thread.currentThread();
            boolean interrupted = caller.isInterrupted();
            try {
                if (timeout < 0) {
                    client.shutdown();
                } else {
                    // The no-op commands use the regular queue and can get the same
                    // cause-less refusal when an interrupted caller tries to enqueue them.
                    enqueue(() -> client.shutdown(timeout, TimeUnit.MILLISECONDS));
                }
            } catch (final Exception e) {
                // The driver's graceful wait wraps InterruptedException without restoring the flag.
                interrupted |= e instanceof InterruptedException || e.getCause() instanceof InterruptedException;
                throw e;
            } finally {
                mc = null;
                if (interrupted && !caller.isInterrupted()) {
                    caller.interrupt();
                }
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
     * @param client the delegate captured for the write
     * @param value the value to validate
     * @throws IllegalArgumentException if {@code value} is {@code null} and the active transcoder
     *         is exactly the stock {@link SerializingTranscoder}
     */
    private static void checkValue(final MemcachedClient client, final Object value) throws IllegalArgumentException {
        if (value == null) {
            final Transcoder<Object> transcoder = client.getTranscoder();

            // A subclass may deliberately support null, so only normalize the stock implementation.
            if (transcoder != null && transcoder.getClass() == SerializingTranscoder.class) {
                N.checkArgNotNull(value, cs.value);
            }
        }
    }

    /**
     * Returns whether this client has begun or completed disconnection.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.disconnect();       // begins terminal shutdown
     * cache.isDisconnected();   // returns true even if the delegate has already been released
     * }</pre>
     *
     * @return {@code true} if {@link #disconnect()} or {@link #disconnect(long)} (with a non-negative
     *         timeout) has begun or completed disconnection
     */
    public boolean isDisconnected() {
        return isShutdown;
    }

    /** Enqueues one delegate operation, tagging cause-less interrupted-enqueue refusals with an {@link InterruptedException} cause. */
    private static <R> R enqueue(final Supplier<R> action) {
        try {
            return action.get();
        } catch (final IllegalStateException e) {
            throw tagInterruptedEnqueue(e);
        }
    }

    /**
     * Rejects cache operations once either disconnect overload has begun. The explicit wrapper
     * check is intentionally performed before key/TTL validation and value serialization, giving
     * every operation the same deterministic lifecycle failure instead of relying on where the
     * underlying client happens to check its connection state.
     *
     * @return the delegate to use for this dispatch, even if a concurrent disconnect
     *         subsequently clears the wrapper's reference
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     */
    private MemcachedClient openClient() throws IllegalStateException {
        final MemcachedClient client = mc;
        if (client == null || isShutdown) {
            throw new IllegalStateException("This Memcached client has been disconnected");
        }
        return client;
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
     * runtime exceptions. Interrupts, timeouts and failed bulk reads trigger cancellation of
     * any outstanding requests. Cleanup failures are suppressed on the wait failure or, for
     * an unwrapped {@link ExecutionException}, on the runtime exception returned to the caller.
     * When an {@link InterruptedException} occurs the thread's interrupted status is restored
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
     * // Subclass usage pattern
     * Future<Boolean> future = asyncPut("key", value, 3_600_000L);
     * Boolean result = resultOf(future);
     * }</pre>
     *
     * @param <R> the type of result returned by the {@link Future}
     * @param future the {@link Future} whose result is to be retrieved; must not be {@code null}
     * @return the result value produced by the {@link Future}
     * @throws IllegalArgumentException if {@code future} is {@code null}
     * @throws IllegalStateException if a single or bulk read rejects a stored payload with
     *         {@link IllegalArgumentException} after key validation, or receives an unexpected or
     *         inconsistent server response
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
            return checkReadResult(future, future.get(operationTimeoutMillis, TimeUnit.MILLISECONDS));
        } catch (final InterruptedException e) {
            try {
                cancelAfterFailure(future, e, true);

                warnOnFailure(logger, "Thread was interrupted while waiting for a Memcached operation to complete", e);
            } finally {
                // Cleanup can itself consume the status. Restore it after the last callback.
                Thread.currentThread().interrupt();
            }

            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final TimeoutException e) {
            // A single-key timeout already ran its completion callbacks. Cancelling it again
            // would run those callbacks twice and turn the reported timeout into cancellation.
            cancelAfterFailure(future, e, true);

            warnOnFailure(logger, "Timed out waiting for a Memcached operation to complete", e);

            throw ExceptionUtil.toRuntimeException(e, true);
        } catch (final ExecutionException e) {
            // BulkGetFuture checks per-node failures before reporting a timeout. A discarded
            // request can therefore fail this read while requests to other nodes remain queued.
            // Convert first so cleanup diagnostics survive unwrapping the ExecutionException.
            final ExecutionException reported = firstFailure(future, e, future instanceof GetFuture<?> ? StatusCode.ERR_NOT_FOUND : null,
                    future instanceof GetFuture<?> ? "read" : "operation");
            final boolean bulk = isBulkRead(future);
            // Both read paths have already validated the keys. Keep a payload rejection
            // distinct from invalid caller input and still cancel any pending bulk peers.
            final RuntimeException failure = (bulk || future instanceof GetFuture<?>) && reported.getCause() instanceof IllegalArgumentException
                    ? new IllegalStateException("Memcached decoder rejected the stored value", reported.getCause())
                    : ExceptionUtil.toRuntimeException(reported);
            if (bulk) {
                cancelAfterFailure(future, failure, true);
            }

            // Preserve the distinction between this thread's InterruptedException above and a
            // failure raised while executing the asynchronous operation on another thread.
            throw failure;
        }
    }

    private static boolean isBulkRead(final Future<?> future) {
        return future instanceof BulkFuture<?> || future instanceof BulkReadFuture<?>;
    }

    // Called only after completion or a confirmed driver cancellation. The callback has
    // supplied a status by then, so getStatus() does not start a second wait on the driver.
    private static OperationStatus singleKeyStatus(final Future<?> future) {
        if (future instanceof final GetFuture<?> read) {
            return read.getStatus();
        }
        return future instanceof final OperationFuture<?> operation ? operation.getStatus() : null;
    }

    // OperationFuture inspects its error and cancellation flags before the timeout flag.
    // Recover an earlier status for both synchronous and asynchronous callers, including
    // LOCK_ERROR, which the driver reports without setting the operation's error flag. A wait
    // that expires just as the operation ends sets the timeout flag over that earlier status too.
    private static ExecutionException firstFailure(final Future<?> future, final ExecutionException failure, final StatusCode expectedNegativeReply,
            final String command) {
        final OperationStatus status = singleKeyStatus(future);
        if (status != null) {
            final StatusCode code = status.getStatusCode();
            final boolean timedOut = failure.getCause() instanceof TimeoutException;
            if (code == StatusCode.TIMEDOUT && !timedOut) {
                return new ExecutionException(new TimeoutException(status.getMessage()));
            }
            if (code == StatusCode.CANCELLED && timedOut) {
                // Only the redistributed operation that ran has its cancellation flag set.
                return new ExecutionException(new CancellationException(status.getMessage()));
            }
            if (timedOut || failure.getCause() instanceof CancellationException) {
                if (status instanceof final RejectedReply rejection) {
                    return new ExecutionException(rejection.cause);
                }
                if (code == StatusCode.ERR_TEMP_FAIL || code == StatusCode.ERR_INTERNAL) {
                    return new ExecutionException(serverFailure(status));
                }
                if (code == StatusCode.ERR_DELTA_BADVAL) {
                    // Counter overflow (> Long.MAX_VALUE) means the server already applied the delta;
                    // recover it even if a redistributed clone was followed by original.cancel().
                    return new ExecutionException(deltaOverflowFailure(status));
                }
                // Recover unexpected replies (e.g. EXISTS, ERR_CLIENT, unrecognized lines with null
                // statusCode, NOT_FOUND on a store, or NOT_STORED on a delete) that arrived before
                // a wait-expiry timeout or original-operation cancellation.
                if (!status.isSuccess() && code != StatusCode.TIMEDOUT && code != StatusCode.CANCELLED
                        && (expectedNegativeReply != null ? code != expectedNegativeReply
                                : code != StatusCode.ERR_NOT_FOUND && code != StatusCode.ERR_NOT_STORED)) {
                    return new ExecutionException(responseFailure(command, status));
                }
            }
        }
        return failure;
    }

    private boolean mutationResult(final Future<Boolean> future, final StatusCode negativeReply) {
        try {
            return checkMutationReply(future, resultOf(future), negativeReply);
        } catch (final ExecutionException failure) {
            throw ExceptionUtil.toRuntimeException(failure);
        } catch (final RuntimeException failure) {
            throw unexpectedStatusFailure(future, failure, negativeReply, "mutation");
        }
    }

    private static RuntimeException unexpectedStatusFailure(final Future<?> future, final RuntimeException failure, final StatusCode expectedNegative,
            final String command) {
        // resultOf() is protected and overridable, so mutationResult() and sendMutation() keep
        // calling it directly. If a store received NOT_FOUND or a delete/counter received
        // NOT_STORED just before a timeout or original-op cancellation, upgrade it here once the
        // command's expected negative status is known.
        // An override can also fail on its own deadline while the request is still pending. The driver's
        // getStatus() would then wait for the reply, up to another operation timeout, and could replace
        // the override's exception with its own. Only a completed request has a status to recover.
        if ((failure instanceof CancellationException || failure.getCause() instanceof TimeoutException || failure.getCause() instanceof CancellationException)
                && future.isDone()) {
            final OperationStatus status = singleKeyStatus(future);
            if (status != null && !status.isSuccess()) {
                final StatusCode code = status.getStatusCode();
                // A reply can arrive after the latch wait expires but before the driver marks
                // the operation timed out. The server has already applied a valid unsigned result.
                if (code == StatusCode.ERR_DELTA_BADVAL) {
                    return deltaOverflowFailure(status);
                }
                if (code != StatusCode.TIMEDOUT && code != StatusCode.CANCELLED && code != expectedNegative) {
                    return ExceptionUtil.toRuntimeException(responseFailure(command, status));
                }
            }
        }
        return failure;
    }

    private static <R> R checkMutationReply(final Future<?> future, final R value, final StatusCode negativeReply) throws ExecutionException {
        // The ASCII driver maps every unrecognized store or delete reply to false. A lease
        // caller must not mistake a protocol failure for contention or a missing lease.
        if (!Boolean.TRUE.equals(value)) {
            final OperationStatus status = singleKeyStatus(future);
            if (value == null || status == null || status.getStatusCode() != negativeReply) {
                throw new ExecutionException(responseFailure("mutation", status));
            }
        }
        return value;
    }

    private static <R> R checkReadResult(final Future<?> future, final R value) throws ExecutionException {
        if (future instanceof final GetFuture<?> read) {
            final OperationStatus status = read.getStatus();
            if (status != null && !status.isSuccess() && status.getStatusCode() != StatusCode.ERR_NOT_FOUND) {
                throw new ExecutionException(responseFailure("read", status));
            }
        }
        return value;
    }

    // The driver checks flags on the original operation even when a retry supplied the
    // response. Only the callback status distinguishes a failed retry from a normal miss.
    private static Throwable responseFailure(final String command, final OperationStatus status) {
        if (status instanceof final RejectedReply rejection) {
            return rejection.cause;
        }
        if (status != null) {
            final StatusCode code = status.getStatusCode();
            if (code == StatusCode.CANCELLED) {
                return new CancellationException(status.getMessage());
            }
            if (code == StatusCode.TIMEDOUT) {
                return new TimeoutException(status.getMessage());
            }
            if (code == StatusCode.ERR_INTERNAL || code == StatusCode.ERR_TEMP_FAIL) {
                return serverFailure(status);
            }
        }
        return new IllegalStateException("Unexpected Memcached " + command + " response: " + status);
    }

    private static OperationException serverFailure(final OperationStatus status) {
        // The ASCII driver maps CLIENT_ERROR, SERVER_ERROR and a bare ERROR to ERR_INTERNAL.
        // It retains the whole line for the first two and a null message for the last.
        final String message = status.getMessage();
        if (message == null) {
            return new OperationException();
        }
        return new OperationException(message.startsWith("CLIENT_ERROR") ? OperationErrorType.CLIENT : OperationErrorType.SERVER, message);
    }

    // Preserve the callback identity. Multiple node failures can arrive in a different
    // order from dispatch, and a retry can be the only operation with an error flag.
    private record ReadFailure(OperationStatus status, FirstReply source) {
    }

    // Keep the first failure across both node replies and redistributed clones.
    // A server error, invalid reply or timeout can supersede a cancellation.
    private static boolean preferReadFailure(final OperationStatus current, final OperationStatus next) {
        return current == null || (current.getStatusCode() == StatusCode.CANCELLED && next.getStatusCode() != StatusCode.CANCELLED);
    }

    /**
     * Spymemcached creates the node operations synchronously on the dispatching thread, then
     * exposes only an aggregate future. Keep the per-request state available to the operation
     * factory for exactly that call. Concurrent and reentrant dispatches have separate batches.
     */
    private static final class Batch {
        private static final ScopedValue<Batch> CURRENT = ScopedValue.newInstance();

        // Lock-free O(1) append so redistributing large multi-key bulk reads avoids CopyOnWriteArrayList's O(N^2) copies.
        private final Collection<Operation> operations = new ConcurrentLinkedQueue<>();
        /** Count of original per-node operations whose callbacks call {@link #nodeCompleted()}; excludes redistributed clones. */
        private volatile int expectedNodes;
        private volatile ReadFailure readFailure;
        private volatile boolean flushFailed;
        private volatile boolean flushCancelled;
        private volatile int completedNodes;

        private synchronized void addNodeOperation(final Operation operation) {
            expectedNodes++;
            operations.add(operation);
        }

        private synchronized void recordReadFailure(final OperationStatus status, final FirstReply source) {
            if (preferReadFailure(readFailure == null ? null : readFailure.status, status)) {
                readFailure = new ReadFailure(status, source);
                notifyAll();
            }
        }

        // The driver releases its aggregate latch only after ALL callbacks. Wake waiting
        // callers on a terminal failure too. Never cancel a peer from a callback that holds
        // a node's operation monitor, since another thread may be cancelling in reverse order.
        private synchronized void nodeCompleted() {
            // Successful intermediate replies cannot release a waiter.
            if (++completedNodes == expectedNodes || flushCancelled) {
                notifyAll();
            }
        }

        // Serialize the counter updates with each other, without taking the operation or callback
        // monitor on a timed poll. A late reply must clear even a timeout racing that reply.
        private synchronized void recordReadSuccess(final BulkGetReply reply) {
            MemcachedConnection.opSucceeded(reply.pending);
            reply.pending = null;
        }

        private synchronized void recordReadTimeout(final BulkGetReply reply) {
            // The driver disconnects a server after too many consecutive timeouts. Count a slow
            // request only once, and never let a later poll undo the reset from its reply.
            if (reply.pending != null && !reply.timeoutReported) {
                reply.timeoutReported = true;
                MemcachedConnection.opTimedOut(reply.pending);
            }
        }

        private boolean awaitingNodes() {
            return completedNodes < expectedNodes && !flushCancelled && readFailure == null;
        }

        // Dispatch has finished before a caller can wait, so expectedNodes is now stable.
        // Pass only the remaining budget to the driver for its final status and value checks.
        // Do not skip the wait when expectedNodes == 1: a single-node bulk read can redistribute
        // into multiple clones, and waiting here lets a failing clone wake the caller immediately
        // instead of stalling on a sibling clone inside the driver's latch.
        private long awaitNodes(final long timeoutNanos) throws InterruptedException {
            if (expectedNodes == 0 || timeoutNanos <= 0 || !awaitingNodes()) {
                return Math.max(0, timeoutNanos);
            }
            final long start = System.nanoTime();
            synchronized (this) {
                while (awaitingNodes()) {
                    final long remaining = timeoutNanos - (System.nanoTime() - start);
                    if (remaining <= 0) {
                        return 0;
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
            }
            return Math.max(0, timeoutNanos - (System.nanoTime() - start));
        }

        static <R> Future<R> dispatch(final ScopedValue.CallableOp<Future<R>, RuntimeException> send, final BiFunction<Future<R>, Batch, Future<R>> track) {
            final Batch batch = new Batch();
            try {
                final Future<R> result = ScopedValue.where(CURRENT, batch).call(send);
                return batch.operations.isEmpty() ? result : track.apply(result, batch);
            } catch (final RuntimeException | Error failure) {
                // A later queue can reject a request after earlier queues accepted it. No
                // aggregate future reaches the caller, so abandon any work still waiting to write.
                batch.cancelPending(true, failure);
                if (failure instanceof final IllegalStateException refusal) {
                    throw tagInterruptedEnqueue(refusal);
                }
                throw failure;
            }
        }

        /**
         * Abandon queued commands after partial dispatch or a driver cancellation. An explicit
         * cancellation of the entire flush also ends waits for commands already in flight.
         * Preserve a dispatch failure if cleanup itself fails.
         */
        private boolean cancelPending(final boolean queuedOnly, final Throwable dispatchFailure) {
            boolean cancelled = false;
            Throwable failure = dispatchFailure;
            for (final Operation operation : operations) {
                try {
                    // The ASCII node holds this monitor while moving WRITE_QUEUED to WRITING.
                    // Cancelling an operation twice would also run its completion callbacks twice.
                    synchronized (operation) {
                        final OperationState state = operation.getState();
                        if ((queuedOnly ? state == OperationState.WRITE_QUEUED : state != OperationState.COMPLETE) && !operation.isCancelled()
                                && !operation.isTimedOut()) {
                            operation.cancel();
                            cancelled = true;
                        }
                    }
                } catch (final RuntimeException | Error cleanup) {
                    // A failing callback must not strand a destructive flush on the next
                    // server. Report cleanup failures only after trying the entire batch.
                    if (failure == null) {
                        failure = cleanup;
                    } else {
                        CacheCleanup.suppressOnce(failure, cleanup);
                    }
                }
            }
            if (dispatchFailure == null) {
                if (failure instanceof final RuntimeException exception) {
                    throw exception;
                }
                if (failure instanceof final Error error) {
                    throw error;
                }
            }
            return cancelled;
        }
    }

    /**
     * Supplies an exactly sized request when the driver's fixed allowance is insufficient.
     * Keep its operation state, reply parser, routing and callbacks, including on a retry.
     */
    private static final class SizedStoreOperation implements StoreOperation {
        private interface LocalMethods {
            void initialize();

            ByteBuffer getBuffer();

            void writeComplete();

            void cancel();

            void timeOut();

            boolean isTimedOut(long ttlMillis);
        }

        @Delegate(excludes = LocalMethods.class)
        private final StoreOperation delegate;
        private final byte[] header;
        private ByteBuffer buffer;

        SizedStoreOperation(final StoreOperation delegate, final byte[] header) {
            this.delegate = delegate;
            this.header = header;
        }

        @Override
        public synchronized void initialize() {
            // The driver re-enqueues an unwritten request by initializing the same operation
            // again. Cancellation or expiry can win after the driver's initial state check.
            if (delegate.isCancelled() || delegate.isTimedOut()) {
                return;
            }
            if (buffer != null) {
                buffer.reset();
                return;
            }
            final byte[] data = delegate.getData();
            // TCPMemcachedNodeImpl resets the buffer to its mark when resending a request.
            buffer = ByteBuffer.allocate(header.length + data.length + 2).put(header).put(data).put((byte) '\r').put((byte) '\n').flip().mark();
        }

        @Override
        public synchronized ByteBuffer getBuffer() {
            return buffer;
        }

        @Override
        public synchronized void writeComplete() {
            delegate.writeComplete();
            buffer = null;
        }

        /** Drops the frame of a request that will not be sent, or sent again. */
        synchronized void releaseBuffer() {
            buffer = null;
        }

        // The I/O thread locks the queued operation while checking and changing its state.
        // Cancellation and timeout must still acquire that same monitor.
        @Override
        public synchronized void cancel() {
            final boolean wasQueued = delegate.getState() == OperationState.WRITE_QUEUED;
            try {
                delegate.cancel();
            } finally {
                if (wasQueued) {
                    // Release the serialized payload immediately when cancelled before transmission,
                    // even if a listener callback throws.
                    buffer = null;
                }
            }
        }

        @Override
        public synchronized void timeOut() {
            final boolean wasQueued = delegate.getState() == OperationState.WRITE_QUEUED;
            try {
                delegate.timeOut();
            } finally {
                if (wasQueued) {
                    buffer = null;
                }
            }
        }

        @Override
        public synchronized boolean isTimedOut(final long ttlMillis) {
            final boolean wasQueued = delegate.getState() == OperationState.WRITE_QUEUED;
            boolean timedOut = false;
            try {
                timedOut = delegate.isTimedOut(ttlMillis);
                return timedOut;
            } finally {
                if (wasQueued && (timedOut || delegate.isTimedOut())) {
                    // delegate.isTimedOut(long) updates timedout and invokes callbacks directly without calling timeOut().
                    buffer = null;
                }
            }
        }
    }

    /** Stateless adapter for the ASCII driver. All request-specific state lives in the operations, callbacks or batch. */
    private static final class CacheOperationFactory extends AsciiOperationFactory {
        private static final CacheOperationFactory INSTANCE = new CacheOperationFactory();

        @Override
        public GetOperation get(final String key, final GetOperation.Callback callback) {
            if (callback instanceof final SingleGetReply reply) {
                // Redistribution shares completion state, but a partial VALUE belongs
                // only to the operation that received it.
                reply.clearPayload();
            }
            return super.get(key, callback instanceof FirstReply ? callback : new SingleGetReply(key, callback));
        }

        @Override
        public StoreOperation store(final StoreType type, final String key, final int flags, final int expiration, final byte[] data,
                final StoreOperation.Callback callback) {
            final StoreOperation operation = super.store(type, key, flags, expiration, data, FirstReply.single(callback));
            // Spymemcached 2.12.3 reserves 32 bytes beyond the key and data. With flags zero,
            // set and add always fit. A replace with a ten-digit expiration fits up to 999,999 bytes.
            if (flags == 0 && (type != StoreType.replace || data.length < 1_000_000)) {
                return operation;
            }

            final String suffix = " " + flags + " " + expiration + " " + data.length + "\r\n";
            // Count the space before the key and the CRLF after the data as well.
            if (type.name().length() + 1 + suffix.length() + 2 <= 32) {
                return operation;
            }
            return new SizedStoreOperation(operation, (type.name() + " " + key + suffix).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public DeleteOperation delete(final String key, final DeleteOperation.Callback callback) {
            return super.delete(key, FirstReply.single(callback));
        }

        @Override
        public MutatorOperation mutate(final Mutator type, final String key, final long delta, final long defaultValue, final int expiration,
                final OperationCallback callback) {
            if (callback instanceof FirstReply) {
                // A retry already holds both the validation adapter and the completion guard.
                return super.mutate(type, key, delta, defaultValue, expiration, callback);
            }
            // A reconnect can cancel a completed mutation. Keep the first status so a
            // timeout cannot become a cancellation or prompt another counter update.
            return super.mutate(type, key, delta, defaultValue, expiration, new FirstReply(new OperationCallback() {
                @Override
                public void receivedStatus(final OperationStatus status) {
                    // Long.parseLong also accepts signs (even "-0") and non-ASCII digits.
                    // The protocol permits only unsigned ASCII decimal digits in a result.
                    if (status.isSuccess() && !isAsciiDigits(status.getMessage())) {
                        callback.receivedStatus(new OperationStatus(false, status.getMessage(), StatusCode.ERR_CLIENT));
                        return;
                    }
                    try {
                        callback.receivedStatus(status);
                    } catch (final NumberFormatException e) {
                        // Memcached returns unsigned 64-bit decimals. The driver's asyncMutate
                        // callback parses a signed long before setting the result. Letting that
                        // exception escape disconnects the I/O thread and discards unrelated replies.
                        callback.receivedStatus(new OperationStatus(false, status.getMessage(), StatusCode.ERR_DELTA_BADVAL));
                    }
                }

                @Override
                public void complete() {
                    callback.complete();
                }
            }, null));
        }

        @Override
        public GetOperation get(final Collection<String> keys, final GetOperation.Callback callback) {
            // The driver can complete a node twice (error reply, then cancellation on reconnect).
            // Counting that chunk twice would release the bulk latch before the other servers reply.
            final Batch batch = Batch.CURRENT.isBound() ? Batch.CURRENT.get() : null;
            final BulkGetReply reply = new BulkGetReply(callback, batch);
            final GetOperation operation = super.get(keys, reply);
            // GetOperationImpl copies the input into a HashSet. Use its actual wire order.
            reply.keys = operation.getKeys();
            if (batch != null) {
                reply.pending = operation;
                batch.addNodeOperation(operation);
            }
            return operation;
        }

        /**
         * Replaces spymemcached's {@code MultiGetOperationCallback} (whose {@code receivedStatus}
         * blindly overwrites {@code mostRecentStatus}, letting a later {@code END} hide an earlier
         * server error or timeout on a redistributed clone). Tracks every cloned operation in the
         * parent {@link Batch#operations} (without incrementing {@link Batch#expectedNodes}) so
         * failures fail fast and preserve exact error types and timeout causes.
         */
        @Override
        protected Collection<? extends Operation> cloneGet(final KeyedOperation op) {
            final Collection<String> keys = op.getKeys();
            final OperationCallback original = op.getCallback();

            if (original instanceof final FirstReply firstReply) {
                if (firstReply.bulkRead != null) {
                    final Batch batch = firstReply.bulkRead;
                    final ClonedBulkGetCallback aggregator = new ClonedBulkGetCallback(firstReply, batch, keys.size());
                    final List<Operation> clones = new ArrayList<>(keys.size());
                    for (final String key : keys) {
                        final GetOperation clone = super.get(key, new SingleGetReply(key, aggregator));
                        batch.operations.add(clone);
                        clones.add(clone);
                    }
                    return clones;
                }

                if (firstReply.delegate instanceof final ClonedBulkGetCallback aggregator && keys.size() == 1) {
                    // Re-cloning a previously cloned 1-key bulk operation: reuse firstReply so
                    // completing the re-clone suppresses any later cancellation on the superseded clone.
                    final GetOperation clone = get(keys.iterator().next(), firstReply);
                    aggregator.batch.operations.add(clone);
                    return List.of(clone);
                }

                if (keys.size() == 1) {
                    // Reuse firstReply so a later cancel/timeout on the original op cannot double-deliver.
                    return List.of(get(keys.iterator().next(), firstReply));
                }
            }

            return super.cloneGet(op);
        }

        @Override
        public FlushOperation flush(final int delay, final OperationCallback callback) {
            final Batch batch = Batch.CURRENT.isBound() ? Batch.CURRENT.get() : null;
            if (batch == null) {
                return super.flush(delay, new FirstReply(callback, null));
            }
            final FlushOperation operation = super.flush(delay, new OperationCallback() {
                // A CLIENT_ERROR first completes this node's reply. During reconnect the
                // driver then cancels and completes the same operation again. Counting both
                // would open the shared latch while a different server is still pending.
                private boolean completed;
                private boolean statusReceived;
                private boolean accepted;

                @Override
                public synchronized void receivedStatus(final OperationStatus status) {
                    // A reconnect can also cancel between the first status and complete().
                    if (!completed && !statusReceived) {
                        statusReceived = true;
                        accepted = status.isSuccess();
                        if (status.getStatusCode() == StatusCode.CANCELLED) {
                            batch.flushCancelled = true;
                        }
                        callback.receivedStatus(status);
                    }
                }

                @Override
                public synchronized void complete() {
                    if (!completed) {
                        completed = true;
                        // A completion without an explicit OK cannot confirm that the flush ran.
                        if (!accepted) {
                            batch.flushFailed = true;
                        }
                        try {
                            callback.complete();
                        } finally {
                            // Count the node even if the driver callback throws.
                            batch.nodeCompleted();
                        }
                    }
                }
            });
            batch.addNodeOperation(operation);
            return operation;
        }

        @Override
        public NoopOperation noop(final OperationCallback callback) {
            // A graceful shutdown counts one completion per server. A rejected no-op completes
            // again when the driver reconnects, which would end the wait for another server.
            return super.noop(new FirstReply(callback, null));
        }
    }

    /**
     * Aggregates cloned 1-key {@link GetOperation}s created when spymemcached redistributes a
     * multi-key bulk read. Unlike spymemcached's {@code MultiGetOperationCallback}, preserves the
     * first failure status (preferring non-cancellation errors over cancellations). The individual
     * {@link FirstReply} callbacks notify the parent batch immediately.
     */
    private static final class ClonedBulkGetCallback implements GetOperation.Callback {
        private final FirstReply original;
        private final Batch batch;
        private int remaining;
        private OperationStatus failureStatus;
        private OperationStatus lastStatus;

        ClonedBulkGetCallback(final FirstReply original, final Batch batch, final int count) {
            this.original = original;
            this.batch = batch;
            this.remaining = count;
        }

        @Override
        public synchronized void receivedStatus(final OperationStatus status) {
            if (!status.isSuccess() && status.getStatusCode() != StatusCode.ERR_NOT_FOUND) {
                if (preferReadFailure(failureStatus, status)) {
                    failureStatus = status;
                }
            } else {
                lastStatus = status;
            }
        }

        @Override
        public synchronized void complete() {
            if (--remaining == 0) {
                final OperationStatus terminal = failureStatus != null ? failureStatus : lastStatus;
                if (terminal != null) {
                    original.receivedStatus(terminal);
                }
                original.complete();
            }
        }

        @Override
        public void gotData(final String key, final int flags, final byte[] data) {
            // The single-key retry has reached END. Let it report any preparation
            // failure immediately, even while another retry is still outstanding.
            synchronized (original) {
                original.forwardValue(key, flags, data);
            }
        }
    }

    // The driver constructs CachedData and asks the transcoder about scheduling on the
    // selector thread. An exception thrown there closes the connection and discards unrelated
    // reads. An Error ends that thread, and the client never sends or receives again.
    private static final class RejectedReply extends OperationStatus {
        private final Throwable cause;

        RejectedReply(final Throwable cause) {
            super(false, "Cannot accept Memcached reply", StatusCode.ERR_CLIENT);
            this.cause = cause;
        }
    }

    /**
     * The I/O thread can complete an operation with a server error, then cancel it during
     * reconnect. Likewise a caller can time out before the reply arrives. The first terminal
     * status ends data delivery, including CAS values, even if completion is still pending.
     * Synchronized so callbacks invoked across different monitors or threads (e.g. a cloned
     * operation or custom factory caller) observe a single consistent state.
     */
    private static class FirstReply implements GetOperation.Callback, StoreOperation.Callback, DeleteOperation.Callback {
        private final OperationCallback delegate;
        private final Batch bulkRead;
        private RejectedReply rejection;
        boolean statusReceived;
        volatile boolean completed;

        private static FirstReply single(final OperationCallback callback) {
            // The driver passes the existing callback into the factory on redistribution.
            return callback instanceof final FirstReply original ? original : new FirstReply(callback, null);
        }

        FirstReply(final OperationCallback delegate, final Batch bulkRead) {
            this.delegate = delegate;
            this.bulkRead = bulkRead;
        }

        @Override
        public synchronized void receivedStatus(final OperationStatus status) {
            // Retries share the callback and can interleave a second status before complete().
            if (!statusReceived) {
                statusReceived = true;
                // A server error or cancellation takes precedence over a partial VALUE.
                final OperationStatus terminal = rejection != null && (status.isSuccess() || status.getStatusCode() == StatusCode.ERR_NOT_FOUND) ? rejection
                        : status;
                rejection = null;
                // BulkGetFuture stores only the last status. A miss is a normal empty chunk,
                // but a later success or cancellation must not hide a failed chunk.
                if (!terminal.isSuccess() && terminal.getStatusCode() != StatusCode.ERR_NOT_FOUND) {
                    if (bulkRead != null) {
                        bulkRead.recordReadFailure(terminal, this);
                    } else if (delegate instanceof final ClonedBulkGetCallback retry) {
                        retry.batch.recordReadFailure(terminal, this);
                    }
                } else if (bulkRead != null && this instanceof final BulkGetReply chunk) {
                    // BulkGetFuture does not reset the node counter when the whole batch succeeds.
                    // Record each original node once, as soon as its own reply arrives.
                    bulkRead.recordReadSuccess(chunk);
                }
                delegate.receivedStatus(terminal);
            }
        }

        @Override
        public synchronized void complete() {
            if (!completed) {
                if (!statusReceived) {
                    // A bare completion supplies no evidence of either a hit or a miss.
                    receivedStatus(new RejectedReply(new IllegalStateException("Missing terminal Memcached response")));
                }
                completed = true;
                try {
                    delegate.complete();
                } finally {
                    if (bulkRead != null) {
                        bulkRead.nodeCompleted();
                    }
                }
            }
        }

        @Override
        public synchronized void gotData(final String key, final int flags, final byte[] data) {
            try {
                forwardValue(key, flags, data);
            } catch (final Throwable failure) {
                // Drain the reply through END, including when a custom transcoder throws an
                // undeclared checked exception or a linkage error on the selector thread.
                rejection = new RejectedReply(failure);
            }
        }

        // Caller holds this reply's monitor, including when forwarding a redistributed hit.
        private void forwardValue(final String key, final int flags, final byte[] data) {
            if (!statusReceived && rejection == null) {
                if (this instanceof final BulkGetReply chunk && !chunk.claim(key)) {
                    throw new IllegalStateException("Unexpected or repeated VALUE in a Memcached bulk reply");
                }
                ((GetOperation.Callback) delegate).gotData(key, flags, data);
            }
        }

        @Override
        public synchronized void gotData(final String key, final long cas) {
            if (!statusReceived) {
                ((StoreOperation.Callback) delegate).gotData(key, cas);
            }
        }

        @Override
        public synchronized void gotData(final long cas) {
            if (!statusReceived) {
                ((DeleteOperation.Callback) delegate).gotData(cas);
            }
        }
    }

    /**
     * Spymemcached shares one result map across servers, so checking membership in the
     * original request alone lets one server overwrite another's hit. Consume the keys
     * assigned to this operation once each, without changing the set used for retries.
     */
    private static final class BulkGetReply extends FirstReply {
        // Set before dispatch and accessed under the batch monitor. Retry clones share this accounting.
        private Operation pending;
        private boolean timeoutReported;
        private Collection<String> keys;
        private Iterator<String> ordered;
        private int index;
        private BitSet skipped;
        private Set<String> remaining;

        BulkGetReply(final GetOperation.Callback callback, final Batch batch) {
            super(callback, batch);
        }

        private boolean claim(final String key) {
            if (remaining != null) {
                return remaining.remove(key);
            }

            // Normally hits follow the request order and the server omits misses.
            // Keep only one bit per skipped position until we see an out-of-order hit.
            if (ordered == null) {
                ordered = keys.iterator();
            }
            while (ordered.hasNext()) {
                final int current = index++;
                if (ordered.next().equals(key)) {
                    return true;
                }
                if (skipped == null) {
                    skipped = new BitSet(keys.size());
                }
                skipped.set(current);
            }
            if (skipped == null) {
                return false;
            }

            // Redistributed requests can finish in any order. Switch once to keyed
            // removal so reversed replies still take linear time overall.
            remaining = HashSet.newHashSet(skipped.cardinality());
            int position = 0;
            for (final String candidate : keys) {
                if (skipped.get(position++)) {
                    remaining.add(candidate);
                }
            }
            skipped = null;
            return remaining.remove(key);
        }

        @Override
        public synchronized void receivedStatus(final OperationStatus status) {
            ordered = null;
            skipped = null;
            remaining = null;
            super.receivedStatus(status);
        }
    }

    /**
     * VALUE arrives before END. On a redistributed GET the driver's future checks the original
     * operation's flags and can run a pending decoder even when the retry was discarded or
     * failed. Keep the single body until success so a decoder cannot mask the terminal status.
     */
    private static final class SingleGetReply extends FirstReply {
        private final String requestedKey;
        private String key;
        private int flags;
        private byte[] value;

        SingleGetReply(final String requestedKey, final GetOperation.Callback delegate) {
            super(delegate, null);
            this.requestedKey = requestedKey;
        }

        @Override
        public synchronized void gotData(final String key, final int flags, final byte[] data) {
            if (!statusReceived) {
                // Only one VALUE is legal. A duplicate invalidates the key even if it matches.
                this.key = value == null ? key : null;
                this.flags = flags;
                value = data;
            }
        }

        @Override
        public synchronized void receivedStatus(final OperationStatus status) {
            if (statusReceived) {
                return;
            }
            final byte[] data = value;
            final String receivedKey = key;
            clearPayload();
            if (status.isSuccess()) {
                // The driver checks the returned key only with a Java assertion. Fail the read
                // through its status channel instead of decoding unrelated data on a normal JVM.
                if (!requestedKey.equals(receivedKey) || data == null) {
                    super.receivedStatus(new RejectedReply(new IllegalStateException("Expected exactly one VALUE for the requested key")));
                    return;
                }
                super.gotData(receivedKey, flags, data);
            }
            super.receivedStatus(status);
        }

        @Override
        public synchronized void complete() {
            // Some terminal paths complete without ever delivering a status.
            clearPayload();
            super.complete();
        }

        private synchronized void clearPayload() {
            value = null;
            key = null;
        }
    }

    /** Checks each contributing server before exposing a bulk read to the caller. */
    private record BulkReadFuture<R>(Future<R> delegate, Batch batch) implements Future<R> {
        @Override
        public R get() throws InterruptedException, ExecutionException {
            batch.awaitNodes(Long.MAX_VALUE);
            checkReadFailure();
            final R response;
            try {
                response = delegate.get();
            } catch (final ExecutionException failure) {
                checkReadFailure();
                throw failure;
            }
            checkReadFailure();
            return response;
        }

        @Override
        public R get(final long timeout, final TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            final long remaining = batch.awaitNodes(unit.toNanos(timeout));
            checkReadFailure();
            if (remaining == 0 && !delegate.isDone()) {
                // BulkGetFuture.get(0, ...) decodes every partial hit before reporting expiry.
                // A poll must not run or fail on a decoder while another server is still pending.
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                final List<Operation> pending = timedOutOperations();
                checkReadFailure();
                if (!delegate.isDone()) {
                    // The final callback marks its reply complete before it opens the
                    // driver's latch. No server timed out if all replies have arrived.
                    if (pending.isEmpty()) {
                        throw new TimeoutException("Timed out waiting for Memcached bulk read completion");
                    }
                    throw new CheckedOperationTimeoutException("Timed out waiting for a Memcached bulk read", pending);
                }
            }
            final R response;
            try {
                response = delegate.get(remaining, TimeUnit.NANOSECONDS);
            } catch (final ExecutionException | TimeoutException failure) {
                // A terminal reply racing the deadline or a reconnect takes precedence.
                checkReadFailure();
                throw failure;
            }
            checkReadFailure();
            return response;
        }

        private List<Operation> timedOutOperations() {
            final List<Operation> pending = new ArrayList<>();
            // Keep the driver's timeout accounting for each original node, excluding retry clones.
            for (final Operation operation : batch.operations) {
                if (operation.getCallback() instanceof final BulkGetReply reply && !reply.completed) {
                    // The I/O thread can still hold the operation monitor at the deadline.
                    pending.add(operation);
                    batch.recordReadTimeout(reply);
                }
            }
            return pending;
        }

        private void checkReadFailure() throws ExecutionException {
            final ReadFailure failure = batch.readFailure;
            if (failure != null) {
                throw nodeReadFailure(failure);
            }
        }

        private ExecutionException nodeReadFailure(final ReadFailure failure) {
            final OperationStatus status = failure.status;
            if (status instanceof final RejectedReply rejection) {
                return new ExecutionException(rejection.cause);
            }
            if (status.getStatusCode() == StatusCode.CANCELLED) {
                return new ExecutionException(new CancellationException("Memcached bulk read was cancelled"));
            }
            final boolean timeout = status.getStatusCode() == StatusCode.TIMEDOUT;
            for (final Operation operation : batch.operations) {
                if (operation.getCallback() != failure.source) {
                    continue;
                }
                if (timeout && operation.isTimedOut()) {
                    return new ExecutionException(new CheckedOperationTimeoutException("Bulk read timed out before dispatch", operation));
                }
                if (!timeout && operation.hasErrored()) {
                    return new ExecutionException(operation.getException());
                }
            }
            return new ExecutionException(timeout ? new TimeoutException(status.getMessage()) : serverFailure(status));
        }

        @Override
        public boolean cancel(final boolean mayInterruptIfRunning) {
            final boolean delegateCancelled;
            try {
                delegateCancelled = delegate.cancel(mayInterruptIfRunning); // Also stops outstanding decoding tasks.
            } catch (final RuntimeException | Error failure) {
                // A failing callback on one node must not strand remaining nodes or redistributed clones.
                batch.cancelPending(false, failure);
                throw failure;
            }
            return batch.cancelPending(false, null) || delegateCancelled;
        }

        @Override
        public boolean isCancelled() {
            return delegate.isCancelled();
        }

        @Override
        public boolean isDone() {
            return delegate.isDone();
        }
    }

    /** The driver's flush result only reflects the last node. Use our per-node callbacks as the source of truth. */
    private record NodeFlushFuture(Batch batch, long timeoutMillis) implements Future<Boolean> {
        @Override
        public Boolean get() throws InterruptedException, ExecutionException {
            try {
                return get(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (final TimeoutException e) {
                // Match OperationFuture.get() so FlushFuture can apply its default-timeout cleanup.
                throw new RuntimeException("Timed out waiting for a Memcached flush", e);
            }
        }

        @Override
        public Boolean get(final long timeout, final TimeUnit unit) throws InterruptedException, TimeoutException {
            final Boolean response = awaitResponse(unit.toNanos(timeout));
            if (response != null) {
                return response;
            }
            // End outstanding waits as well as abandoning queued writes. A command
            // already being transmitted may still take effect on its server.
            final CancellationException failure = new CancellationException("Memcached flush was cancelled");
            batch.cancelPending(false, failure);
            throw failure;
        }

        /** Returns null only when cancellation cleanup is needed. */
        private Boolean awaitResponse(final long timeoutNanos) throws InterruptedException, TimeoutException {
            batch.awaitNodes(timeoutNanos);
            // The counter is published after each callback. Reading it before the status
            // flags means a completed flush needs no further driver latch or monitor probes.
            final boolean complete = batch.completedNodes == batch.expectedNodes;
            if (batch.flushCancelled) {
                return null;
            }
            if (!complete) {
                throw new TimeoutException("Timed out waiting for a Memcached flush");
            }
            return !batch.flushFailed;
        }

        @Override
        public boolean cancel(final boolean mayInterruptIfRunning) {
            return batch.cancelPending(false, null);
        }

        @Override
        public boolean isCancelled() {
            final boolean cancelled = batch.flushCancelled;
            if (cancelled && batch.completedNodes < batch.expectedNodes) {
                // The driver reports the entire flush cancelled when ANY node cancels.
                // Never leave a destructive command queued after observing cancellation,
                // while skipping the scan once every node operation has completed.
                batch.cancelPending(true, null);
            }
            return cancelled;
        }

        @Override
        public boolean isDone() {
            // A queue expiry stays WRITE_QUEUED. Conversely, a normal reply sets COMPLETE
            // before opening the driver's latch. Count the actual callbacks in either case.
            return isCancelled() || batch.completedNodes == batch.expectedNodes;
        }
    }

    /**
     * Spymemcached 2.12.3 drains the response queue and rewinds a partially written
     * command on reconnect. Only a live WRITING request can be replayed. It skips the
     * driver's WRITE_QUEUED branch, so restore its response slot before resending it.
     * Otherwise the next operation can consume the retry's reply and a failed ADD can appear to succeed.
     *
     * <p>The driver's unbounded write queue can grow during an outage or while a connected socket
     * stops accepting bytes. Reclaim abandoned requests in either case. On a live connection the
     * current frame must finish, even after cancellation, to preserve framing and reply order.
     */
    private static final class ResendingNode implements MemcachedNode {
        private interface LocalMethods {
            void copyInputQueue();

            Collection<Operation> destroyInputQueue();

            void setupResend();

            void fillWriteBuffer(boolean optimizeGets);
        }

        @Delegate(excludes = LocalMethods.class)
        private final MemcachedNode delegate;
        private final BlockingQueue<Operation> replies;
        private final BlockingQueue<Operation> writes;
        private final long timeoutMillis;
        private final FailureMode failureMode;
        // Only the selector thread drains the write queue and updates this state.
        private boolean resuming;
        private int nextSweepSize;
        private long lastSweepNanos;

        ResendingNode(final MemcachedNode delegate, final BlockingQueue<Operation> replies, final BlockingQueue<Operation> writes, final long timeoutMillis,
                final FailureMode failureMode) {
            this.delegate = delegate;
            this.replies = replies;
            this.writes = writes;
            this.timeoutMillis = timeoutMillis;
            this.failureMode = failureMode;
        }

        /**
         * On a lost connection in Redistribute mode, the driver adds each of these unwritten requests
         * back to this same node. It does so on the selector thread, which alone makes room in the
         * bounded queue. If callers refill the queue first, that thread blocks itself, stalls every
         * server and drops the remaining requests. A caller's later request can also overtake its
         * earlier one. Move the requests to the write queue in their original order instead.
         */
        @Override
        public Collection<Operation> destroyInputQueue() {
            if (failureMode != FailureMode.Redistribute) {
                return delegate.destroyInputQueue();
            }
            copyInputQueue();
            return List.of();
        }

        @Override
        public void copyInputQueue() {
            final boolean backedUp = !writes.isEmpty() || delegate.getBytesRemainingToWrite() > 0;
            delegate.copyInputQueue();
            if (delegate.isActive()) {
                if (backedUp && !writes.isEmpty()) {
                    pruneStalledWrites();
                } else {
                    nextSweepSize = 0;
                }
                return;
            }

            // Requests arrive in age order, so checking the head is enough to bound the queue. The
            // driver never sends a request older than the operation timeout. Allow twice that so a
            // caller waiting for the full timeout still reports its own expiry. The clamped operation
            // timeout leaves room for the doubling in the driver's conversion to nanoseconds.
            Operation head = delegate.getCurrentWriteOp();
            while (head != null && abandoned(head)) {
                discardCurrentWrite(head);
                head = delegate.getCurrentWriteOp();
            }
        }

        private void pruneStalledWrites() {
            final long now = System.nanoTime();
            // A live head can hide abandoned requests. For a large live backlog, sweep only
            // on doubling or periodically so individual arrivals do not cause quadratic work.
            if (writes.size() < nextSweepSize && now - lastSweepNanos < TimeUnit.MILLISECONDS.toNanos(Math.min(timeoutMillis, 100))) {
                return;
            }

            writes.removeIf(op -> op.getState() == OperationState.WRITE_QUEUED && abandoned(op));
            lastSweepNanos = now;
            final int remaining = writes.size();
            nextSweepSize = remaining <= 16 ? 0 : (int) Math.min(Integer.MAX_VALUE, 2L * remaining);
        }

        private boolean abandoned(final Operation op) {
            synchronized (op) {
                // The driver's age check can rerun timeout callbacks even for an expired operation.
                return op.isCancelled() || op.isTimedOut() || op.isTimedOut(2 * timeoutMillis);
            }
        }

        @Override
        public void setupResend() {
            delegate.setupResend();
            // Release rejected writes immediately, even if reconnect takes a long time.
            checkPartialWrite(false);
            resuming = true;
        }

        @Override
        public void fillWriteBuffer(final boolean optimizeGets) {
            if (resuming) {
                resuming = false;
                // Cancellation or expiry can still win during reconnect.
                checkPartialWrite(true);
            }
            delegate.fillWriteBuffer(optimizeGets);
        }

        private void checkPartialWrite(final boolean beforeWrite) {
            final Operation head = delegate.getCurrentWriteOp();
            if (head == null) {
                return;
            }

            synchronized (head) {
                final OperationState state = head.getState();
                if (state == OperationState.WRITE_QUEUED) {
                    return; // The driver registers an unstarted command's reply itself.
                }

                // A server can reject the header before the body is fully written. The
                // driver clears its own buffer on COMPLETE, but a SizedStoreOperation
                // owns a separate buffer that setupResend can rewind and leave queued.
                if (state != OperationState.WRITING || head.hasErrored() || head.isCancelled() || head.isTimedOut()
                        || (beforeWrite && head.isTimedOut(timeoutMillis))) {
                    discardCurrentWrite(head);
                } else if (beforeWrite) {
                    replies.add(head);
                }
            }
        }

        private void discardCurrentWrite(final Operation head) {
            delegate.removeCurrentWriteOp();
            if (head instanceof final SizedStoreOperation store) {
                store.releaseBuffer();
            }
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }

    /**
     * Static connection factory so the SpyMemcached IO thread does not retain an implicit outer
     * {@code SpyMemcached} reference.
     */
    private static final class SpyConnectionFactory extends DefaultConnectionFactory {
        private final long effectiveTimeout;
        private final Transcoder<Object> transcoder;
        private final FailureMode failureMode;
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

        SpyConnectionFactory(final long effectiveTimeout, final Transcoder<Object> transcoder, final FailureMode failureMode) {
            this.effectiveTimeout = effectiveTimeout;
            this.transcoder = transcoder;
            this.failureMode = failureMode;
        }

        @Override
        public FailureMode getFailureMode() {
            return failureMode;
        }

        @Override
        public OperationFactory getOperationFactory() {
            return CacheOperationFactory.INSTANCE;
        }

        @Override
        public MemcachedNode createMemcachedNode(final SocketAddress address, final SocketChannel channel, final int bufferSize) {
            // Use the same queues and limits as DefaultConnectionFactory's ASCII node.
            final BlockingQueue<Operation> replies = createReadOperationQueue();
            final BlockingQueue<Operation> writes = createWriteOperationQueue();
            final MemcachedNode node = new AsciiMemcachedNodeImpl(address, channel, bufferSize, replies, writes, createOperationQueue(),
                    getOpQueueMaxBlockTime(), getOperationTimeout(), getAuthWaitTime(), this);
            return new ResendingNode(node, replies, writes, effectiveTimeout, failureMode);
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
     * Keeps the first terminal outcome of a flush for all waiting threads. {@link NodeFlushFuture}
     * handles per-node status. This wrapper coordinates waits and cancellation of the whole flush.
     * A successful reply, including {@code false}, is final even if the driver later cancels a
     * node. A delegate's {@code ExecutionException(CancellationException)} becomes a direct
     * {@link CancellationException}, as required by {@link Future}.
     *
     * <p>The driver's keyless flush future leaves pending commands alone when {@code get()} times
     * out. Under the write lock, the first caller to time out polls for a late reply and otherwise
     * cancels once, recording the timeout as the cause of the cancellation or execution failure.
     * Only that caller rethrows the original wait failure. A caller-supplied deadline or an
     * interruption ends that caller's wait without deciding the outcome, unless the deadline
     * passes after the driver has cancelled the flush: that cancellation is then recorded.
     *
     * <p>Readers can wait concurrently. They take the read lock before publishing a reply or
     * cancellation so that the cancellation above, including its timeout cause, cannot be
     * overwritten by a delegate callback. A timed read can wait directly for the tracked replies.
     * Cancellation cleanup or an untracked driver's post-latch probes can require operation monitors.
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
        /** Guarded by this object's monitor. Only a driver cancellation with outstanding peers needs a worker. */
        private DriverCleanup driverCleanup;

        /** The outcome of a driver cancellation and the task abandoning its other commands, whose failures it suppresses. */
        private record DriverCleanup(CancellationException cancellation, FutureTask<Boolean> task) {
        }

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
                final boolean cancelled = delegate.cancel(mayInterruptIfRunning) || delegate.isCancelled();
                return cancelled && outcome.compareAndSet(null, new CancellationException("Memcached flush was cancelled"));
            } finally {
                cancelLock.writeLock().unlock();
            }
        }

        @Override
        public boolean isCancelled() {
            final Object current = outcome.get();

            if (current != null) {
                return current instanceof CancellationException;
            }
            if (!delegate.isCancelled()) {
                return false;
            }

            // The driver can cancel a node after another caller has already recorded a reply.
            // Recheck after the potentially blocking delegate probe so a final result stays final.
            final Object recorded = outcome.get();
            return recorded == null || recorded instanceof CancellationException;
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
                // A keyless flush can produce null. Record a definite true/false result
                // before a later cancellation can change what another caller observes.
                response = delegate.get();
            } catch (final ExecutionException | CancellationException e) {
                recordDelegateFailure(e, false, 0L, 0L); // an untimed call always gets the lock
                return report();
            } catch (final RuntimeException e) {
                if (!(e.getCause() instanceof TimeoutException)) {
                    if (recordedOrCancelled(false, 0L, 0L)) {
                        return report();
                    }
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

            if (delegate instanceof final NodeFlushFuture tracked) {
                return timedTrackedResult(tracked, startNanos, timeoutNanos);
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
            } catch (final RuntimeException e) {
                if (recordedOrCancelled(true, startNanos, timeoutNanos)) {
                    return report();
                }
                throw e;
            }

            if (!recordResponse(response, true, startNanos, timeoutNanos)) {
                throw cancellationWaitTimedOut();
            }

            return report();
        }

        /**
         * Waits on callback counts only. Even a zero-time poll must avoid isDone() and isCancelled():
         * cancellation can arrive between a flag check and either probe, which can then block on a node.
         */
        private Boolean timedTrackedResult(final NodeFlushFuture tracked, final long startNanos, final long timeoutNanos)
                throws InterruptedException, ExecutionException, TimeoutException {
            // A zero-time poll can skip both the callback wait and the interruptible lock.
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }

            final Boolean response;
            try {
                response = tracked.awaitResponse(remainingNanos(startNanos, timeoutNanos));
            } catch (final TimeoutException timeout) {
                if (outcome.get() != null) {
                    return report();
                }
                // Cancellation can arrive as awaitResponse constructs its timeout. No worker
                // has started on this path, so arrange cleanup even if our budget is exhausted.
                if (!tracked.batch.flushCancelled) {
                    throw timeout;
                }
                return awaitDriverCancellation(tracked, startNanos, timeoutNanos);
            }

            if (response == null) {
                return awaitDriverCancellation(tracked, startNanos, timeoutNanos);
            }
            if (!recordResponse(response, true, startNanos, timeoutNanos)) {
                throw cancellationWaitTimedOut();
            }
            return report();
        }

        /**
         * Reports a flush the driver has cancelled. That outcome is already certain, and isDone() and
         * isCancelled() expose it, so an exhausted budget must not turn it into a timeout. The budget only
         * bounds the wait for the other nodes' commands to be abandoned.
         */
        private Boolean awaitDriverCancellation(final NodeFlushFuture tracked, final long startNanos, final long timeoutNanos)
                throws InterruptedException, ExecutionException, TimeoutException {
            // The read lock excludes only a cancellation made through this future, whose outcome can carry
            // a timeout cause. Concurrent zero-time polls must not exclude, and so time out, one another.
            if (!lockRead(true, startNanos, timeoutNanos)) {
                throw cancellationWaitTimedOut();
            }

            final DriverCleanup cleanup;
            try {
                if (outcome.get() != null) {
                    return report();
                }
                if (tracked.batch.completedNodes == tracked.batch.expectedNodes) {
                    record(new CancellationException("Memcached flush was cancelled"));
                    return report();
                }

                cleanup = startDriverCleanup(tracked.batch);
                if (remainingNanos(startNanos, timeoutNanos) == 0) {
                    record(cleanup.cancellation);
                    return report();
                }
            } finally {
                cancelLock.readLock().unlock();
            }

            try {
                cleanup.task.get(remainingNanos(startNanos, timeoutNanos), TimeUnit.NANOSECONDS);
            } catch (final TimeoutException stillCleaning) {
                // A callback can hold a node's operation monitor. Leave the shared cleanup running.
            } catch (final ExecutionException e) {
                // The cleanup itself failed, for example on an exhausted heap. The flush is cancelled anyway.
                CacheCleanup.suppressOnce(cleanup.cancellation, e.getCause());
            }

            if (!recordDelegateFailure(cleanup.cancellation, true, startNanos, timeoutNanos)) {
                throw cancellationWaitTimedOut();
            }
            return report();
        }

        /** Starts abandoning the other nodes' commands, or returns the cleanup an earlier caller started. */
        private synchronized DriverCleanup startDriverCleanup(final Batch batch) {
            if (driverCleanup == null) {
                final CancellationException cancellation = new CancellationException("Memcached flush was cancelled");
                final DriverCleanup cleanup = new DriverCleanup(cancellation, new FutureTask<>(() -> batch.cancelPending(false, cancellation)));
                // Publish only after start succeeds. A slow peer must retain at most one
                // worker for the entire flush, without inheriting a caller's thread locals.
                Thread.ofVirtual().inheritInheritableThreadLocals(false).start(cleanup.task);
                driverCleanup = cleanup;
            }
            return driverCleanup;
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

        private Boolean awaitDelegate(final long startNanos, final long timeoutNanos) throws InterruptedException, ExecutionException, TimeoutException {
            // Untracked delegates can wait on node monitors after their latch opens.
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
                // Tracked replies already account for every node. Read the callback flag
                // directly so publishing a result never triggers a scan of node monitors.
                final boolean cancelled = delegate instanceof final NodeFlushFuture tracked ? tracked.batch.flushCancelled : delegate.isCancelled();
                record(cancelled ? new CancellationException("Memcached flush was cancelled") : Boolean.TRUE.equals(response));
            }
        }

        /**
         * Records the failure spymemcached's get reported under the read lock so a concurrent
         * cancellation holding the write lock cannot race with either a cancellation or a
         * non-cancellation failure.
         *
         * @return {@code false} if a timed call's deadline passed before it got the lock (nothing is
         *         recorded); always {@code true} for an untimed call
         */
        private boolean recordDelegateFailure(final Exception failure, final boolean timed, final long startNanos, final long timeoutNanos)
                throws InterruptedException {
            if (outcome.get() != null) {
                return true;
            } else if (!lockRead(timed, startNanos, timeoutNanos)) {
                return false;
            }

            try {
                record(unwrapCancellation(failure));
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
                        recordAvailableResponse();
                        return false;
                    }

                    cancelAfterFailure(delegate, timeout);
                    record(delegate.isCancelled() ? cancellationCausedBy(timeout) : new ExecutionException(timeout));
                    return true;
                } catch (final TimeoutException | RuntimeException | Error e) {
                    // A failed status check during shutdown is secondary to the original wait
                    // timeout. Record the failure so another waiter cannot cancel the flush again.
                    CacheCleanup.suppressOnce(timeout, e);
                    record(new ExecutionException(timeout));
                    return true;
                } finally {
                    cancelLock.writeLock().unlock();
                }
            } catch (final InterruptedException e) {
                CacheCleanup.suppressOnce(e, timeout);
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
        cancelAfterFailure(future, failure, false);
    }

    private static void cancelAfterFailure(final Future<?> future, final Exception failure, final boolean onlyIfPending) {
        // A Future implementation or completion listener may wait during cancellation.
        // Preserve the failed wait and the caller's interrupt even if that callback fails.
        CacheCleanup.collect(failure, () -> {
            // A flush is the driver's keyless OperationFuture. It reports done when ANY
            // node cancels, but get() waits for ALL nodes. A failed wait can therefore
            // leave a destructive command queued on another node even when isDone() is true.
            // The tracked flush already skips finished operations. Its aggregate isDone()
            // can report cancellation while other servers still have outstanding requests.
            if (!onlyIfPending || future instanceof NodeFlushFuture || !future.isDone()
                    || (future instanceof final OperationFuture<?> op && op.getKey() == null && op.isCancelled())) {
                future.cancel(true);
            }
        });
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
        final List<InetSocketAddress> serverAddresses = resolveAddresses(serverUrl);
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
     * @param serverUrl the configured server list
     * @return the resolved, non-empty server list
     * @throws IllegalArgumentException if the server list is invalid or any address is unresolved
     */
    private static List<InetSocketAddress> resolveAddresses(final String serverUrl) throws IllegalArgumentException {
        CacheFactory.checkServerListCharacters(serverUrl);
        final List<InetSocketAddress> serverAddresses = AddrUtil.getAddressList(serverUrl);
        if (N.isEmpty(serverAddresses)) {
            throw new IllegalArgumentException("No valid server addresses found in: " + serverUrl);
        }

        for (final InetSocketAddress address : serverAddresses) {
            if (address.getPort() <= 0) {
                throw new IllegalArgumentException("Invalid server port '" + address.getPort() + "' in: " + serverUrl);
            }
            if (address.isUnresolved()) {
                throw new IllegalArgumentException("Cannot resolve host '" + address.getHostString() + "' in: " + serverUrl);
            }
        }
        return serverAddresses;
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
            CacheCleanup.collect(primaryFailure, connection::shutdown);
        }
    }
}
