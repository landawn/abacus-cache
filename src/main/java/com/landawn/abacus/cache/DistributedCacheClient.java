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

import java.util.Collection;
import java.util.Map;

import com.landawn.abacus.annotation.MayReturnNull;

/**
 * Thread-safe access to a distributed cache by string key. Implementations handle transport
 * and serialization. Reuse a client across requests and {@link #disconnect()} it at shutdown.
 * A {@link DistributedCache} wrapper assumes responsibility for disconnecting its client.
 *
 * <p>Bundled clients reject null keys and unpaired UTF-16 surrogates. Additional restrictions
 * such as length and whitespace depend on the backend. Use distinct keys for serialized
 * objects and native counters. Each counter command is atomic, but an operation can time out
 * after the server applied it. Memcached can also return an unsigned result above
 * {@link Long#MAX_VALUE}, in which case {@link SpyMemcached} throws {@link ArithmeticException}
 * after the mutation. Retrying in either case can apply the change twice.
 * {@link JRedisCluster} can retry internally after a connection failure.
 *
 * <p>Implement either {@link #put(String, Object, long)} or its legacy alias {@link #set},
 * and either {@link #remove(String)} or its legacy alias {@link #delete}. The defaults forward
 * to the other name. An implementation must not delegate back to the default for that pair
 * on the same client and thread, even with another key. Such cycles, including the case where
 * neither method is implemented, throw {@link UnsupportedOperationException}.
 *
 * <pre>{@code
 * DistributedCacheClient<User> users = new JRedis<>("localhost:6379");
 * try {
 *     users.put("user:123", user, 3_600_000L);
 *     User cached = users.get("user:123");
 *     long visits = users.incr("visits:123");
 * } finally {
 *     users.disconnect();
 * }
 * }</pre>
 *
 * @param <T> the type of objects to be cached
 * @see SpyMemcached
 * @see JRedis
 * @see JRedisCluster
 * @see DistributedCache
 */
public interface DistributedCacheClient<T> {

    /**
     * Default timeout in milliseconds. The bundled Redis clients apply this separately to
     * waits for an available pooled connection, connection establishment and socket reads.
     */
    long DEFAULT_TIMEOUT = 1000;

    /**
     * Constant identifier for Memcached client type.
     */
    String MEMCACHED = "Memcached";

    /**
     * Constant identifier for Redis client type.
     */
    String REDIS = "Redis";

    /**
     * Constant identifier for Redis Cluster client type.
     */
    String REDIS_CLUSTER = "RedisCluster";

    /**
     * Returns the configured server addresses, using the implementation's address-list syntax.
     *
     * @return the server URL(s), never {@code null} or blank
     */
    String serverUrl();

    /**
     * Retrieves a value from the cache by its key.
     *
     * <p>A miss and a cached null have the same result. Use {@link #getBulk(String...)} for
     * multiple independent keys when supported.
     *
     * @param key the cache key, must not be {@code null}
     * @return the cached value, or {@code null} if not found, expired, evicted, or stored as {@code null}
     *         (where the implementation supports {@code null} values)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction
     * @throws RuntimeException if submitting or executing the backend operation fails, or the response
     *         wait times out or is interrupted, or a returned value cannot be decoded (when applicable)
     */
    @MayReturnNull
    T get(String key) throws IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Retrieves multiple values from the cache. Implementations may batch requests by server or
     * issue individual gets when backend topology requires it. Separate requests can observe
     * changes made during the call. The bundled clients validate all keys before dispatch,
     * collapse duplicate keys and make no guarantee about result iteration order.
     *
     * <p>Missing keys are omitted. Both Redis clients also omit entries that decode to
     * {@code null}. With {@link SpyMemcached} and {@link KryoTranscoder}, a stored null
     * remains in the map, so {@link Map#containsKey(Object)} distinguishes it from a miss.
     *
     * <pre>{@code
     * Map<String, User> found = client.getBulk("user:123", "user:456");
     * boolean returned = found.containsKey("user:456");
     * }</pre>
     *
     * @param keys the cache keys to retrieve; a supporting implementation requires a non-null array
     *             with no null elements
     * @return a map of found key-value pairs, never {@code null} (may be empty if no keys are found)
     * @throws UnsupportedOperationException if the implementation does not support bulk retrieval
     *         (the {@link AbstractDistributedCacheClient} base class throws this by default)
     * @throws IllegalStateException if bulk retrieval is supported and this client has been
     *         disconnected or is being disconnected
     * @throws IllegalArgumentException if bulk retrieval is supported and {@code keys} is
     *         {@code null}, contains a null element, or contains a key rejected by the implementation
     * @throws RuntimeException if submitting or executing the backend operation fails, or the response
     *         wait times out or is interrupted, or a returned value cannot be decoded (when applicable)
     */
    Map<String, T> getBulk(String... keys) throws UnsupportedOperationException, IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Retrieves the supplied keys with the same semantics as {@link #getBulk(String...)}.
     *
     * @param keys the cache keys to retrieve; a supporting implementation requires a non-null
     *             collection with no null elements
     * @return a map of found key-value pairs, never {@code null} (may be empty if no keys are found)
     * @throws UnsupportedOperationException if the implementation does not support bulk retrieval
     *         (the {@link AbstractDistributedCacheClient} base class throws this by default)
     * @throws IllegalStateException if bulk retrieval is supported and this client has been
     *         disconnected or is being disconnected
     * @throws IllegalArgumentException if bulk retrieval is supported and {@code keys} is
     *         {@code null}, contains a null element, or contains a key rejected by the implementation
     * @throws RuntimeException if submitting or executing the backend operation fails, or the response
     *         wait times out or is interrupted, or a returned value cannot be decoded (when applicable)
     */
    Map<String, T> getBulk(Collection<String> keys) throws UnsupportedOperationException, IllegalStateException, IllegalArgumentException, RuntimeException;

    /**
     * Replaces a value and its expiration. Non-positive lifetimes request no expiration.
     * Memcached rounds positive durations up to seconds and uses an absolute timestamp for
     * durations beyond 30 days. It rejects absolute expirations beyond January 2038. Redis
     * uses {@code SET ... PX} with millisecond precision and rejects expiration times beyond
     * its representable range.
     *
     * <p>The default delegates to {@link #set}. New implementations should override this method.
     *
     * @param key the cache key, must not be {@code null}
     * @param value the value to cache; may be {@code null} if supported by the implementation. Support for
     *              {@code null} values is implementation-defined: the bundled Redis clients store it as an
     *              empty payload, {@link SpyMemcached} with {@link KryoTranscoder} stores a Kryo null marker
     *              (returning {@code null} from {@code get} and retaining the key mapped to {@code null} in
     *              {@code getBulk}), and a Memcached client using spymemcached's stock
     *              {@code SerializingTranscoder} rejects it with {@code IllegalArgumentException}
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative for no expiration)
     * @return {@code true} if the operation was successful, {@code false} otherwise
     * @throws UnsupportedOperationException if the concrete client supplies neither a
     *         non-recursive {@code put} nor a non-recursive {@code set} implementation
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction; if {@code value} is {@code null}
     *         or exceeds an implementation-specific size limit and the implementation rejects it; or if
     *         the client itself finds {@code liveTime} too large to represent, as {@link SpyMemcached} does
     * @throws RuntimeException if {@code value} cannot be encoded by the implementation (including a
     *         {@code null} value it does not support), a backend request fails or is cancelled (including
     *         an extreme {@code liveTime} that the Redis server rejects), or the response wait times out
     *         or is interrupted
     * @throws StackOverflowError if a Kryo-backed implementation encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     */
    @SuppressWarnings("deprecation")
    default boolean put(final String key, final T value, final long liveTime)
            throws UnsupportedOperationException, IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        try (var _ = DistributedCacheClientBridge.write(this)) {
            return set(key, value, liveTime);
        }
    }

    /**
     * Legacy name for {@link #put(String, Object, long)}.
     *
     * <p>The default delegates to {@code put} and detects delegation cycles per client and thread.
     *
     * @param key the cache key, must not be {@code null}
     * @param value the value to cache; may be {@code null} if supported by the implementation (see
     *              {@link #put(String, Object, long)})
     * @param liveTime the time-to-live in milliseconds ({@code 0} or negative for no expiration)
     * @return {@code true} if the operation was successful, {@code false} otherwise
     * @throws UnsupportedOperationException if the concrete client supplies neither a
     *         non-recursive {@code put} nor a non-recursive {@code set} implementation
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction; if {@code value} is {@code null}
     *         or exceeds an implementation-specific size limit and the implementation rejects it; or if
     *         the client itself finds {@code liveTime} too large to represent, as {@link SpyMemcached} does
     * @throws RuntimeException if {@code value} cannot be encoded by the implementation (including a
     *         {@code null} value it does not support), a backend request fails or is cancelled (including
     *         an extreme {@code liveTime} that the Redis server rejects), or the response wait times out
     *         or is interrupted
     * @throws StackOverflowError if a Kryo-backed implementation encounters a cycle made only of
     *         collections, maps, or arrays in {@code value}
     * @deprecated Use {@link #put(String, Object, long)}. Retained for source and binary
     *             compatibility with clients compiled against version 2.8.4 and earlier.
     */
    @Deprecated(since = "2.8.5", forRemoval = false)
    default boolean set(final String key, final T value, final long liveTime)
            throws UnsupportedOperationException, IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        try (var _ = DistributedCacheClientBridge.write(this)) {
            return put(key, value, liveTime);
        }
    }

    /**
     * Deletes an entry if present. The default delegates to {@link #delete(String)}.
     * The result describes the acknowledged attempt. For example, if a Redis Cluster
     * primary deleted a key but the reply was lost, an automatic retry may return
     * {@code false} or delete a replacement written between attempts.
     *
     * @param key the cache key, must not be {@code null}
     * @return {@code true} if the key existed and was removed, otherwise {@code false}
     * @throws UnsupportedOperationException if the concrete client supplies neither a
     *         non-recursive {@code remove} nor a non-recursive {@code delete} implementation
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction
     * @throws RuntimeException if submitting or executing the backend operation fails, or the response
     *         wait times out or is interrupted
     */
    @SuppressWarnings("deprecation")
    default boolean remove(final String key) throws UnsupportedOperationException, IllegalStateException, IllegalArgumentException, RuntimeException {
        try (var _ = DistributedCacheClientBridge.removal(this)) {
            return delete(key);
        }
    }

    /**
     * Legacy name for {@link #remove(String)}.
     *
     * <p>The default delegates to {@code remove} and detects delegation cycles per client and thread.
     *
     * @param key the cache key, must not be {@code null}
     * @return {@code true} if the key existed and was removed; {@code false} otherwise
     * @throws UnsupportedOperationException if the concrete client supplies neither a
     *         non-recursive {@code remove} nor a non-recursive {@code delete} implementation
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction
     * @throws RuntimeException if submitting or executing the backend operation fails, or the response
     *         wait times out or is interrupted
     * @deprecated Use {@link #remove(String)}. Retained for source and binary compatibility with
     *             clients compiled against version 2.8.4 and earlier.
     */
    @Deprecated(since = "2.8.5", forRemoval = false)
    default boolean delete(final String key) throws UnsupportedOperationException, IllegalStateException, IllegalArgumentException, RuntimeException {
        try (var _ = DistributedCacheClientBridge.removal(this)) {
            return remove(key);
        }
    }

    /**
     * Increments a native counter by one. Memcached needs a counter seeded as ASCII
     * decimal digits, for example with {@link SpyMemcached#incr(String, long, long)}.
     * Redis creates a missing counter without an expiration.
     *
     * @param key the cache key, must not be {@code null}
     * @return the value after increment. For non-existent keys: Memcached returns -1
     *         (no auto-initialization); Redis creates the key (effective value after
     *         increment is 1).
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction
     * @throws RuntimeException if a backend request fails or is cancelled, the response wait times out
     *         or is interrupted, the key holds a value that is not a valid integer counter, or the
     *         result exceeds the backend's supported counter range
     * @throws ArithmeticException if Memcached returned a result above {@link Long#MAX_VALUE}
     */
    long incr(String key) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException;

    /**
     * Increments a native counter by a non-negative amount. With zero, Redis reads the
     * current value or creates a missing counter at zero without an expiration.
     *
     * @param key the cache key, must not be {@code null}
     * @param delta the increment amount, must be non-negative
     * @return the value after increment. For non-existent keys: Memcached returns -1
     *         (no auto-initialization); Redis creates the key (effective value after
     *         increment is {@code delta}).
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction, or if {@code delta} is negative
     * @throws RuntimeException if a backend request fails or is cancelled, the response wait times out
     *         or is interrupted, the key holds a value that is not a valid integer counter, or the
     *         result exceeds the backend's supported counter range
     * @throws ArithmeticException if Memcached returned a result above {@link Long#MAX_VALUE}
     */
    long incr(String key, long delta) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException;

    /**
     * Decrements a native counter by one. Memcached clamps existing counters at zero,
     * so a result of zero cannot distinguish taking the last unit from an already empty
     * counter. Redis allows negative results and creates missing counters without expiration.
     *
     * @param key the cache key, must not be {@code null}
     * @return the value after decrement. Memcached clamps at 0 (values cannot go negative)
     *         and returns -1 if the key doesn't exist; Redis allows negative values and
     *         creates non-existent keys (effective value after decrement is -1).
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction
     * @throws RuntimeException if a backend request fails or is cancelled, the response wait times out
     *         or is interrupted, the key holds a value that is not a valid integer counter, or the
     *         result exceeds the backend's supported counter range
     * @throws ArithmeticException if Memcached returned a result above {@link Long#MAX_VALUE}
     */
    long decr(String key) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException;

    /**
     * Decrements a native counter by a non-negative amount. Memcached clamps the result at
     * zero. Redis allows negative results. A zero delta creates a missing Redis key at zero.
     *
     * @param key the cache key, must not be {@code null}
     * @param delta the decrement amount, must be non-negative
     * @return the value after decrement. Memcached clamps at 0 (values cannot go negative)
     *         and returns -1 if the key doesn't exist; Redis allows negative values and
     *         creates non-existent keys (effective value after decrement is {@code -delta}).
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or violates an implementation-specific key restriction, or if {@code delta} is negative
     * @throws RuntimeException if a backend request fails or is cancelled, the response wait times out
     *         or is interrupted, the key holds a value that is not a valid integer counter, or the
     *         result exceeds the backend's supported counter range
     * @throws ArithmeticException if Memcached returned a result above {@link Long#MAX_VALUE}
     */
    long decr(String key, long delta) throws IllegalStateException, IllegalArgumentException, ArithmeticException, RuntimeException;

    /**
     * Flushes the backend scope defined by the client. <b>This can delete data belonging to
     * other applications.</b> A flush across multiple servers is not atomic. Some servers may
     * have processed the request even if another fails. Use {@link #remove(String)} for
     * selective invalidation.
     *
     * @throws UnsupportedOperationException if the implementation does not support flushing all entries
     *         (the {@link AbstractDistributedCacheClient} base class throws this by default)
     * @throws IllegalStateException if flushing is supported and this client has been disconnected
     *         or is being disconnected, or if a backend reports an unsuccessful flush (for example,
     *         {@link SpyMemcached})
     * @throws RuntimeException if submitting or executing the backend operation fails, or the response
     *         wait times out or is interrupted
     */
    void flushAll() throws UnsupportedOperationException, IllegalStateException, RuntimeException;

    /**
     * Disconnects from all cache servers and releases resources.
     * Subsequent data operations on the bundled clients throw {@link IllegalStateException}.
     * Their {@link #serverUrl()} accessors remain available for diagnostics.
     *
     * <p>Stop submitting operations before disconnecting. Implementations should make repeated
     * calls harmless. The bundled {@link SpyMemcached} runs a non-daemon I/O thread, so disconnect
     * it if the JVM must exit when application threads finish.
     *
     * @throws RuntimeException if an implementation surfaces an unexpected shutdown failure
     * @throws Error if closing an underlying resource throws an {@link Error}
     */
    void disconnect() throws RuntimeException, Error;
}

/**
 * Per-thread stack of active compatibility calls. Normal interface dispatch selects the actual
 * override. If neither name is implemented, the second default encounters the first one's guard.
 * Reflecting on a client instead can force the JVM to resolve unrelated optional parameter and
 * return types, preventing valid calls when an optional library is absent.
 */
final class DistributedCacheClientBridge implements AutoCloseable {
    private static final ThreadLocal<DistributedCacheClientBridge> ACTIVE = new ThreadLocal<>();

    private final DistributedCacheClientBridge parent;
    private final DistributedCacheClient<?> client;
    private final boolean write;

    static DistributedCacheClientBridge write(final DistributedCacheClient<?> client) {
        return new DistributedCacheClientBridge(client, true);
    }

    static DistributedCacheClientBridge removal(final DistributedCacheClient<?> client) {
        return new DistributedCacheClientBridge(client, false);
    }

    private DistributedCacheClientBridge(final DistributedCacheClient<?> client, final boolean write) {
        parent = ACTIVE.get();
        this.client = client;
        this.write = write;

        // Usually there is no parent. A wrapper can delegate to another client, or a write
        // to a removal. Only the same operation on the same instance indicates a cycle.
        for (DistributedCacheClientBridge frame = parent; frame != null; frame = frame.parent) {
            if (frame.client == client && frame.write == write) {
                throw new UnsupportedOperationException("A DistributedCacheClient implementation must provide a non-recursive implementation of either "
                        + (write ? "put(...) or set(...)" : "remove(...) or delete(...)"));
            }
        }
        ACTIVE.set(this);
    }

    @Override
    public void close() {
        if (parent == null) {
            ACTIVE.remove(); // A pooled thread must not retain the client after the call.
        } else {
            ACTIVE.set(parent);
        }
    }
}
