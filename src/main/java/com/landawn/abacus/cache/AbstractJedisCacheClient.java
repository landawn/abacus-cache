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

import java.net.InetSocketAddress;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import com.esotericsoftware.kryo.KryoException;
import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.parser.KryoParser;
import com.landawn.abacus.parser.ParserFactory;
import com.landawn.abacus.util.AddrUtil;
import com.landawn.abacus.util.Charsets;
import com.landawn.abacus.util.N;

import redis.clients.jedis.ConnectionPoolConfig;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.exceptions.JedisBroadcastException;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.SetParams;

/**
 * Abstract base class for Jedis-backed distributed cache clients that serialize values with Kryo.
 * It implements all the per-key cache operations once, against the {@link UnifiedJedis} command
 * surface, and delegates the single backend-specific decision — <em>which</em> client should run a
 * command for a given key — to the abstract {@link #clientFor(byte[])} hook. This lets standalone
 * client-side sharding ({@link JRedis}) and Redis Cluster ({@link JRedisCluster}) share identical
 * command, serialization, and key-encoding logic.
 *
 * <p>Since Jedis 7, both the standalone client ({@code RedisClient}) and the cluster client
 * ({@code RedisClusterClient}) extend {@link UnifiedJedis}, so the GET/SET/DEL/INCR/DECR command
 * bodies are the same regardless of topology. The concrete subclass decides routing:
 * <ul>
 *   <li>{@link JRedis} hashes the key client-side and returns the owning shard's client;</li>
 *   <li>{@link JRedisCluster} returns its single cluster client, which routes by hash slot
 *       to the owning node using the cluster slot map.</li>
 * </ul>
 *
 * <p><b>Serialization:</b> values are encoded with a shared {@link KryoParser}. {@code null} values
 * are stored as an empty byte array and decode back to {@code null}. Keys are encoded as UTF-8;
 * unpaired UTF-16 surrogates are rejected to prevent distinct strings from encoding to the same key.
 * The parser does not track object references, so shared references are duplicated in the payload
 * and a value whose object graph contains a cycle cannot be stored: {@code put} fails with a
 * {@code KryoException} (a cycle through object fields) or a bare {@link StackOverflowError} (a cycle
 * made only of collections, maps, or arrays).
 *
 * <p><b>Redis-Specific Behaviors</b> (common to both subclasses):
 * <ul>
 *   <li>Increment/decrement operations auto-initialize non-existent keys to 0</li>
 *   <li>Decrement operations can result in negative values (unlike Memcached)</li>
 *   <li>All string keys are encoded using UTF-8</li>
 *   <li>Counter keys and object keys are disjoint worlds: {@code incr}/{@code decr} store raw
 *       ASCII digits that {@code get} cannot deserialize (Kryo decode fails), and {@code incr}/
 *       {@code decr} on a {@code put}-stored value always fails because its Kryo bytes are not a
 *       Redis integer — even when the logical value is a number. Read counters back with
 *       {@code incr(key, 0)} or {@code decr(key, 0)}, never with {@code get}. Caveat: reading an
 *       absent or expired counter this way re-creates it as a persistent key with value 0
 *       (Redis {@code INCRBY} auto-initializes missing keys and sets no TTL)</li>
 * </ul>
 *
 * <p><b>Thread Safety:</b> Thread-safe. Each command is dispatched through a {@link UnifiedJedis}
 * client that maintains its own internal connection pool and transparently borrows and returns a
 * connection per command, so instances may be freely shared across threads. {@link #disconnect()}
 * publishes the shutdown state before closing those pools, so operations started after shutdown
 * begins fail with {@link IllegalStateException}. An operation that already passed its lifecycle
 * check may still race with shutdown and surface the underlying Jedis close/connection exception;
 * callers should quiesce users before disconnecting when that distinction matters.
 *
 * <p><b>Interruption:</b> Jedis waits interruptibly for a pooled connection (when the pool is
 * exhausted) and for a cluster retry backoff, but it wraps the resulting
 * {@link InterruptedException} in a {@link JedisException} without restoring the thread's interrupt
 * status. Every command of this client restores that status before the exception propagates, so
 * the interrupt is not lost and callers such as {@link DistributedCache} can tell the failure from
 * a backend failure. One gap is internal to Jedis: when a cluster node's interrupted pool wait is
 * followed by a successful attempt on another node (the random-node fallback or a slot-cache
 * refresh), Jedis discards that failure, and the command completes with the interrupt lost. A
 * socket read on a platform thread is not interruptible; on a virtual thread, an interrupt closes
 * the connection and the command fails with the interrupt status still set. {@link #disconnect()}
 * likewise keeps an interrupt status that was set when it was called (see that method).
 *
 * @param <T> the type of objects to be cached
 * @see JRedis
 * @see JRedisCluster
 * @see AbstractDistributedCacheClient
 */
abstract class AbstractJedisCacheClient<T> extends AbstractDistributedCacheClient<T> {

    /**
     * Holds the Kryo parser shared by all Jedis cache clients, created on first access. It must not
     * be a static field of this class: a throwing static initializer surfaces as an
     * {@link ExceptionInInitializerError} on the first construction and as a bare
     * {@link NoClassDefFoundError} ("Could not initialize class ...") on every later one. Every
     * instance passes {@link #requireKryoAvailable()} before it can reach this holder.
     */
    private static final class KryoParserHolder {
        /** The shared parser, created on first access of this holder class. */
        static final KryoParser KRYO_PARSER = ParserFactory.createKryoParser();
    }

    /**
     * Rejects construction when Kryo is absent. The Kryo wire format is this client family's
     * documented serialization contract, so unlike the backends that fall back to another format,
     * a missing Kryo dependency must fail — with an actionable message, on every attempt.
     *
     * <p>{@link ParserFactory#isKryoParserAvailable()} also reports {@code false} when Kryo is on the
     * classpath but a {@link KryoParser} cannot be created (for example, when the JVM denies the
     * reflective access Kryo needs on JDK 17+), so the message covers both causes.
     *
     * @throws IllegalStateException if Kryo is not on the classpath or its parser cannot be initialized
     */
    private static void requireKryoAvailable() throws IllegalStateException {
        if (!ParserFactory.isKryoParserAvailable()) {
            throw new IllegalStateException("Kryo is required by the Jedis cache clients (JRedis/JRedisCluster) but is not available;"
                    + " add the optional com.esotericsoftware:kryo dependency, or, if it is already on the classpath, make sure"
                    + " abacus-common's KryoParser can be initialized (on JDK 17+ it may need --add-opens for java.base packages)");
        }
    }

    private volatile boolean isShutdown = false;

    /**
     * Constructs an AbstractJedisCacheClient with the specified server URL.
     *
     * @param serverUrl the server URL(s); must not be {@code null}, empty, or blank
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, or blank
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized
     */
    protected AbstractJedisCacheClient(final String serverUrl) throws IllegalArgumentException, IllegalStateException {
        super(serverUrl);

        // Before any subclass builds its pool-owning Jedis clients.
        requireKryoAvailable();
    }

    /**
     * Creates the default connection-pool configuration shared by {@link JRedis} and {@link JRedisCluster}.
     *
     * @return a fresh {@link ConnectionPoolConfig} with JMX MBean registration disabled
     */
    protected static ConnectionPoolConfig buildPoolConfig() {
        final ConnectionPoolConfig poolConfig = new ConnectionPoolConfig();
        // Disable commons-pool2 JMX registration so pools that are not explicitly closed or are
        // stranded by a partway cluster topology-discovery failure are not pinned until JVM exit;
        // commons-pool2's EvictionTimer holds only a WeakReference to each pool's evictor.
        poolConfig.setJmxEnabled(false);
        return poolConfig;
    }

    /**
     * Validates and converts a constructor timeout, shared by both concrete constructors so their
     * validation stays identical.
     *
     * @param timeout the connection and socket timeout in milliseconds
     * @return a client config with both the connection and socket timeout set to {@code timeout}
     * @throws IllegalArgumentException if {@code timeout} is not positive or exceeds
     *         {@link Integer#MAX_VALUE} (the underlying Jedis API accepts an {@code int} timeout)
     */
    protected static JedisClientConfig buildClientConfig(final long timeout) throws IllegalArgumentException {
        N.checkArgPositive(timeout, cs.timeout);

        if (timeout > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("timeout exceeds maximum value: " + timeout + " (max: " + Integer.MAX_VALUE + ")");
        }

        final int timeoutMillis = (int) timeout;

        return DefaultJedisClientConfig.builder().connectionTimeoutMillis(timeoutMillis).socketTimeoutMillis(timeoutMillis).build();
    }

    /**
     * Parses a constructor server URL into socket addresses, shared by both concrete constructors
     * so their validation stays identical.
     *
     * @param serverUrl one or more {@code host:port} addresses separated by commas, whitespace, or
     *                  both; must not be {@code null} or empty
     * @return the parsed addresses; never empty
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, malformed, or yields
     *         no addresses
     */
    protected static List<InetSocketAddress> resolveServerAddresses(final String serverUrl) throws IllegalArgumentException {
        final List<InetSocketAddress> addressList = AddrUtil.getAddressList(serverUrl);

        // Currently unreachable (getAddressList throws rather than returning an empty list); kept
        // deliberately as a guard against that contract changing in a future abacus-common release.
        if (N.isEmpty(addressList)) {
            throw new IllegalArgumentException("No valid server addresses found in: " + serverUrl);
        }

        for (final InetSocketAddress address : addressList) {
            if (address.getPort() <= 0) {
                throw new IllegalArgumentException("Invalid port in serverUrl: " + serverUrl);
            }
        }

        return addressList;
    }

    /**
     * Returns the Jedis client that should execute a command for the given key.
     * This is the single point of backend variation: {@link JRedis} maps the key to one of several
     * standalone shards via client-side hashing, while {@link JRedisCluster} returns its single
     * cluster client (which performs hash-slot routing internally and therefore ignores the
     * client-side mapping).
     *
     * @param keyBytes the UTF-8 encoded key bytes; must not be {@code null} when the implementation
     *                 requires client-side routing; a cluster implementation may ignore this argument
     * @return the {@link UnifiedJedis} client that owns the key, never {@code null}
     * @throws IllegalArgumentException if {@code keyBytes} is {@code null} and the implementation
     *         requires the key for client-side routing
     */
    protected abstract UnifiedJedis clientFor(byte[] keyBytes) throws IllegalArgumentException;

    /**
     * Retrieves a value from the cache by its key.
     * The value is deserialized from its binary representation using Kryo parser.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis GET command. If the key
     * does not exist or has expired, {@code null} is returned. The operation is O(1) time complexity.
     *
     * <p><b>&#9888;&#65039; Counter keys cannot be read with this method:</b> keys created by {@code incr}/{@code decr}
     * hold raw ASCII digits, not Kryo-serialized bytes, so deserialization fails. Read counters back
     * with {@code incr(key, 0)} (or {@code decr(key, 0)}) instead — but note that reading an absent
     * or expired counter this way re-creates it as a persistent key with value 0.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * User user = cache.get("user:123");                            // the cached User, or null if absent
     *
     * // Edge: a missing or expired key returns null (not an exception)
     * User missing = cache.get("does:not:exist");                   // returns null
     *
     * // Negative: a null key is rejected
     * User bad = cache.get(null);                                   // throws IllegalArgumentException
     *
     * // Negative: a counter key created by incr()/decr() cannot be deserialized by get()
     * cache.incr("page:views");
     * cache.get("page:views");                                      // throws KryoException (decode failure)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be retrieved. Must not be {@code null}.
     * @return the cached value, or {@code null} if not found, expired, evicted, or stored as {@code null}
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws RuntimeException if acquiring a Redis connection or executing GET fails, Redis rejects the
     *         command, or the returned bytes cannot be decoded by the configured Kryo serializers
     * @see #put(String, Object, long)
     * @see #remove(String)
     */
    @MayReturnNull
    @Override
    public T get(final String key) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);

        return decode(runCommand(() -> clientFor(keyBytes).get(keyBytes)));
    }

    /**
     * Retrieves multiple values from the cache, returning a map of only the keys that were found.
     * Keys that are absent, expired, or decode to {@code null} are omitted from the result.
     *
     * <p><b>Behavior:</b> Each <em>distinct</em> key is looked up once on its owning client (standalone
     * shards batch every lookup per shard via {@code MGET}, so a key holding a non-string value reads
     * as a miss; cluster clients issue one {@code GET} per distinct key, which fails with
     * {@code WRONGTYPE} for such a key) and the found values are assembled into the returned map. Duplicate input keys
     * therefore produce one map entry and one backend lookup, rather than observing the same key
     * repeatedly at different instants. The keys are validated up-front, before any network call is made.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // "user:1" exists, "user:2" is missing
     * Map<String, User> found = cache.getBulk("user:1", "user:2");   // size == 1; contains only "user:1"
     *
     * // Edge: no arguments -> empty (never null) map; no GET is issued
     * Map<String, User> none = cache.getBulk();                      // returns an empty map
     *
     * // Negative: a null element throws; no GET is issued for any key
     * cache.getBulk("user:1", null, "user:3");                      // throws IllegalArgumentException
     * }</pre>
     *
     * @param keys the cache keys to retrieve; must not be {@code null} or contain {@code null} elements
     * @return a map of the found key-value pairs, never {@code null} (empty if no keys are found)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     * @throws RuntimeException if acquiring a Redis connection or executing the read command fails, Redis rejects the
     *         command, or the returned bytes cannot be decoded by the configured Kryo serializers
     * @see #get(String)
     * @see DistributedCacheClient#getBulk(Collection)
     */
    @Override
    public Map<String, T> getBulk(final String... keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();

        N.checkArgNotNull(keys, cs.keys);

        if (keys.length == 0) {
            return new HashMap<>();
        }

        return fetchBulk(snapshotBulkKeys(Arrays.asList(keys)));
    }

    /**
     * Retrieves multiple values from the cache, returning a map of only the keys that were found.
     * Collection-based counterpart of {@link DistributedCacheClient#getBulk(String...)}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * List<String> ids = List.of("user:1", "user:2", "user:3");
     * Map<String, User> users = cache.getBulk(ids);                  // contains only the keys that exist
     *
     * // Edge: empty collection -> empty (never null) map; no GET is issued
     * Map<String, User> none = cache.getBulk(List.of());            // returns an empty map
     *
     * // Negative: a null collection throws (validated before any network call)
     * cache.getBulk((Collection<String>) null);                     // throws IllegalArgumentException
     * }</pre>
     *
     * @param keys the collection of cache keys to retrieve; must not be {@code null} or contain {@code null} elements
     * @return a map of the found key-value pairs, never {@code null} (empty if no keys are found)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     * @throws RuntimeException if acquiring a Redis connection or executing the read command fails, Redis rejects the
     *         command, or the returned bytes cannot be decoded by the configured Kryo serializers
     * @see #get(String)
     * @see DistributedCacheClient#getBulk(String...)
     */
    @Override
    public Map<String, T> getBulk(final Collection<String> keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();

        return fetchBulk(snapshotBulkKeys(keys));
    }

    /**
     * Copies and validates distinct keys in one pass. Besides insulating the operation from later
     * caller mutations, the single pass avoids the validate-then-iterate time-of-check/time-of-use
     * gap that would otherwise be observable for concurrent or custom collections.
     *
     * @param keys the keys to copy and validate; must not be {@code null} or contain {@code null} elements
     * @return a private snapshot of the distinct validated keys, in first-occurrence order, never {@code null}
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     */
    private Map<String, byte[]> snapshotBulkKeys(final Collection<String> keys) throws IllegalArgumentException {
        N.checkArgNotNull(keys, cs.keys);

        final Iterator<String> it = keys.iterator();
        if (!it.hasNext()) {
            return Map.of();
        }

        // Deduplicate and encode via getKeyBytes(key) once per distinct key so subclass
        // getKeyBytes overrides validate up-front (before any network call) and the default
        // path avoids scanning each key twice. LinkedHashMap preserves first-occurrence order.
        // Cap initial table size so huge duplicate-heavy collections do not over-allocate.
        final Map<String, byte[]> keyBytesSnapshot = LinkedHashMap.newLinkedHashMap(Math.min(keys.size(), 64));
        // Unsubclassed JRedis/JRedisCluster already produce a fresh UTF-8 byte[] from String.getBytes;
        // custom subclasses keep a defensive clone because an overridden getKeyBytes may reuse a buffer.
        final Class<?> runtimeClass = getClass();
        final Function<String, byte[]> encoder = (runtimeClass == JRedis.class || runtimeClass == JRedisCluster.class) ? AbstractJedisCacheClient::utf8KeyBytes
                : key -> getKeyBytes(key).clone();
        int index = 0;

        while (it.hasNext()) {
            final String key = it.next();
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + index);
            }

            // One hash lookup per key; a throwing getKeyBytes leaves the snapshot unchanged.
            keyBytesSnapshot.computeIfAbsent(key, encoder);
            index++;
        }

        return keyBytesSnapshot;
    }

    private static byte[] utf8KeyBytes(final String key) {
        checkUtf8Key(key);
        return key.getBytes(Charsets.UTF_8);
    }

    /**
     * Fetches each distinct key from an already validated and encoded snapshot, one {@code GET} per
     * key (the Redis Cluster client keeps this: its keys rarely share a hash slot, and Jedis splits a
     * multi-slot {@code MGET} into one command per run of consecutive same-slot keys anyway).
     * Package-private: only {@link JRedis} overrides it.
     *
     * @param keyBytesByKey the private, validated snapshot mapping distinct keys to encoded key bytes
     * @return the found non-null values, indexed by key
     * @throws RuntimeException if acquiring a Redis connection or executing GET fails, Redis rejects
     *         the command, or a returned payload cannot be decoded by the configured Kryo serializers
     */
    Map<String, T> fetchBulk(final Map<String, byte[]> keyBytesByKey) throws RuntimeException {
        if (keyBytesByKey.isEmpty()) {
            return new HashMap<>();
        }

        final Map<String, T> result = HashMap.newHashMap(keyBytesByKey.size());

        for (final Map.Entry<String, byte[]> entry : keyBytesByKey.entrySet()) {
            final byte[] keyBytes = entry.getValue();
            final T value = decode(runCommand(() -> clientFor(keyBytes).get(keyBytes)));

            if (value != null) {
                result.put(entry.getKey(), value);
            }
        }

        return result;
    }

    /**
     * Stores a key-value pair in the cache with a specified time-to-live.
     * The value is serialized using Kryo parser before storage. If the key already exists,
     * its value and TTL will be replaced.
     *
     * <p><b>Redis-specific behavior:</b> When {@code liveTime} is positive, this operation uses the
     * Redis SET command with the {@code PX} option, which atomically sets both the value and a
     * millisecond-precision expiration time — the requested {@code liveTime} is passed unchanged,
     * with no client-side rounding to seconds. Redis may reject an extreme value that cannot be
     * represented as an absolute server-side expiration. When {@code liveTime} is 0 or negative, a
     * plain SET command is used without expiration, meaning the key will persist until explicitly
     * deleted. If the key already exists, the previous value and TTL are completely replaced.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Cache with 1 hour TTL (3600000 ms -> SET ... PX 3600000)
     * boolean success = cache.put("user:123", user, 3600000);       // returns true when Redis replies "OK"
     *
     * // Edge: liveTime <= 0 means NO expiration -> plain SET (no PX)
     * cache.put("forever", user, 0);                                // uses SET; key never auto-expires
     *
     * // Edge: a null value is allowed; it is stored as an empty byte array
     * cache.put("empty:key", (User) null, 3600000);                // returns true; get(...) later returns null
     *
     * // Negative: a null key is rejected
     * cache.put(null, user, 60000);                                // throws IllegalArgumentException
     * }</pre>
     *
     * @param key the cache key with which the specified value is to be associated. Must not be {@code null}.
     * @param value the value to cache. May be {@code null} (stored as empty byte array).
     * @param liveTime the time-to-live in milliseconds. Positive values are passed unchanged to
     *        SET ... PX (subject to Redis's representable expiration range). 0 or negative means no
     *        expiration (plain SET).
     * @return {@code true} when Redis acknowledges the write with "OK" (the normal success reply). An
     *         unconditional {@code SET} either replies "OK" or fails with a {@code JedisException}, so in
     *         practice this returns {@code true} on success and throws on failure rather than returning {@code false}
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws RuntimeException if serialization of {@code value} fails, a network error or timeout occurs,
     *         or Redis rejects {@code liveTime} as an out-of-range expiration
     * @throws StackOverflowError if {@code value}'s object graph contains a cycle made only of
     *         collections, maps, or arrays (Kryo tracks no object references by default)
     * @see #get(String)
     * @see #remove(String)
     */
    @Override
    public boolean put(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);
        final byte[] valueBytes = encode(value);

        // As in every operation, clientFor runs inside runCommand, so a routing override that fails
        // with a Jedis exception carrying a consumed interrupt gets the caller's interrupt restored.
        if (liveTime <= 0) {
            // liveTime <= 0 means no expiration, use a plain SET.
            return "OK".equals(runCommand(() -> clientFor(keyBytes).set(keyBytes, valueBytes)));
        }

        // SET ... PX atomically sets the value and a millisecond-precision expiration, honoring the
        // requested liveTime exactly (SET ... EX would round a sub-second TTL up to a whole second).
        return "OK".equals(runCommand(() -> clientFor(keyBytes).set(keyBytes, valueBytes, SetParams.setParams().px(liveTime))));
    }

    /**
     * Removes the mapping for a key from the cache if it is present.
     *
     * <p><b>Redis-specific behavior:</b> This method uses the Redis DEL command to remove the key.
     * The operation is O(1) time complexity. The return value reflects Redis's DEL semantics (which
     * returns the number of keys removed): {@code true} when the key existed and was removed,
     * {@code false} when the key did not exist at the time the command was issued.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * cache.put("user:123", user, 60000);                          // key now present
     * boolean removed = cache.remove("user:123");                  // returns true (DEL count == 1)
     *
     * // Edge: deleting a key that does not exist returns false (DEL count == 0)
     * boolean wasThere = cache.remove("never:set");                // returns false
     *
     * // Negative: a null key is rejected
     * cache.remove(null);                                          // throws IllegalArgumentException
     * }</pre>
     *
     * @param key the cache key whose associated value is to be removed. Must not be {@code null}.
     * @return {@code true} if Redis reported at least one key was actually removed; {@code false}
     *         if the key did not exist at the time the {@code DEL} command was issued
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws JedisException if acquiring a Redis connection or executing DEL fails, including a timeout
     *         or a server response rejecting the command
     * @see #get(String)
     * @see #put(String, Object, long)
     */
    @Override
    public boolean remove(final String key) throws IllegalStateException, IllegalArgumentException, JedisException {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);

        return runLongCommand(() -> clientFor(keyBytes).del(keyBytes)) > 0L;
    }

    /**
     * Atomically increments a numeric value by 1.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis INCR command. If the key doesn't exist,
     * it will be automatically created with value 1 (Redis initializes to 0, then increments by 1).
     * This differs from Memcached which returns -1 for non-existent keys. The operation is O(1) time complexity.
     * If the key is not an integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p><b>Thread Safety:</b> The Redis INCR command is atomic on the server side, so concurrent
     * increments — whether from separate client instances or multiple threads sharing this pooled
     * client — are serialized correctly by Redis and no increments are lost.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long pageViews = cache.incr("page:views");                   // returns 1 the first time, 2 the second, ...
     *
     * // Negative: a null key is rejected
     * cache.incr(null);                                           // throws IllegalArgumentException
     *
     * // Negative: incrementing a non-integer value fails on the server
     * cache.put("name", "Alice", 0);
     * cache.incr("name");                                        // throws JedisDataException (a JedisException)
     * }</pre>
     *
     * @param key the cache key whose associated value is to be incremented. Must not be {@code null}.
     * @return the value after increment (will be 1 if the key did not exist before)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws JedisException if acquiring a Redis connection or executing the counter command fails,
     *         including a timeout, a server rejection, a non-integer value at {@code key}, or a result
     *         outside Redis's signed 64-bit integer range
     * @see #incr(String, long)
     * @see #decr(String)
     */
    @Override
    public long incr(final String key) throws IllegalStateException, IllegalArgumentException, JedisException {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);

        return runLongCommand(() -> clientFor(keyBytes).incr(keyBytes));
    }

    /**
     * Atomically increments a numeric value by a specified amount.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis INCRBY command. If the key doesn't exist,
     * it will be automatically created with the delta value. The operation is O(1) time complexity.
     * If the key is not an integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long score = cache.incr("player:score:123", 10);            // returns 10 the first time
     *
     * // Edge: a delta of 0 returns the current value unchanged
     * long current = cache.incr("player:score:123", 0);
     *
     * // Negative: a negative delta is rejected by this wrapper (for cross-backend portability)
     * cache.incr("counter", -1);                                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param key the cache key whose associated value is to be incremented. Must not be {@code null}.
     * @param delta the increment amount; must be non-negative. Although the Redis INCRBY command itself
     *              supports negative deltas, this implementation rejects them with an
     *              {@link IllegalArgumentException} for portability across cache backends (e.g.
     *              SpyMemcached, which also rejects negative deltas).
     * @return the value after increment (will be equal to delta if the key did not exist before)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or {@code delta} is negative
     * @throws JedisException if acquiring a Redis connection or executing the counter command fails,
     *         including a timeout, a server rejection, a non-integer value at {@code key}, or a result
     *         outside Redis's signed 64-bit integer range
     * @see #incr(String)
     * @see #decr(String, long)
     */
    @Override
    public long incr(final String key, final long delta) throws IllegalStateException, IllegalArgumentException, JedisException {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);
        N.checkArgNotNegative(delta, cs.delta);

        return runLongCommand(() -> clientFor(keyBytes).incrBy(keyBytes, delta));
    }

    /**
     * Atomically decrements a numeric value by 1.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis DECR command. If the key doesn't exist,
     * it will be automatically created with value -1. Unlike Memcached where values cannot go below 0,
     * Redis allows negative values. The operation is O(1) time complexity. If the key is not an
     * integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long stock = cache.decr("product:stock:123");                // value after decrement
     *
     * // Edge: a fresh key auto-initializes to 0 then -1 (Redis allows negatives)
     * long first = cache.decr("brand:new:counter");               // returns -1 the first time
     *
     * // Negative: a null key is rejected
     * cache.decr(null);                                          // throws IllegalArgumentException
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented. Must not be {@code null}.
     * @return the value after decrement (can be negative in Redis, will be -1 if the key did not exist before)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws JedisException if acquiring a Redis connection or executing the counter command fails,
     *         including a timeout, a server rejection, a non-integer value at {@code key}, or a result
     *         outside Redis's signed 64-bit integer range
     * @see #decr(String, long)
     * @see #incr(String)
     */
    @Override
    public long decr(final String key) throws IllegalStateException, IllegalArgumentException, JedisException {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);

        return runLongCommand(() -> clientFor(keyBytes).decr(keyBytes));
    }

    /**
     * Atomically decrements a numeric value by a specified amount.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis DECRBY command. If the key doesn't exist,
     * it will be automatically created with the negative delta value. Unlike Memcached where values
     * cannot go below 0, Redis allows negative values. The operation is O(1) time complexity. If the
     * key is not an integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long inventory = cache.decr("product:stock:456", 5);        // value after subtracting 5
     *
     * // Edge: a delta of 0 returns the current value unchanged
     * long current = cache.decr("quota:abc", 0);
     *
     * // Negative: a negative delta is rejected by this wrapper
     * cache.decr("counter", -1);                                 // throws IllegalArgumentException
     * }</pre>
     *
     * @param key the cache key whose associated value is to be decremented. Must not be {@code null}.
     * @param delta the decrement amount; must be non-negative. Although the Redis DECRBY command itself
     *              supports negative deltas, this implementation rejects them with an
     *              {@link IllegalArgumentException} for portability across cache backends (e.g.
     *              SpyMemcached, which also rejects negative deltas).
     * @return the value after decrement (can be negative in Redis, will be equal to {@code -delta}
     *         if the key did not exist before)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null}, contains an unpaired UTF-16 surrogate,
     *         or {@code delta} is negative
     * @throws JedisException if acquiring a Redis connection or executing the counter command fails,
     *         including a timeout, a server rejection, a non-integer value at {@code key}, or a result
     *         outside Redis's signed 64-bit integer range
     * @see #decr(String)
     * @see #incr(String, long)
     */
    @Override
    public long decr(final String key, final long delta) throws IllegalStateException, IllegalArgumentException, JedisException {
        assertNotShutdown();

        final byte[] keyBytes = getKeyBytes(key);
        N.checkArgNotNegative(delta, cs.delta);

        return runLongCommand(() -> clientFor(keyBytes).decrBy(keyBytes, delta));
    }

    /**
     * Removes all keys from all connected Redis instances. Concrete subclasses implement this
     * according to their topology (every standalone shard for {@link JRedis}; every cluster master
     * node for {@link JRedisCluster}).
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws RuntimeException if acquiring a backend connection or executing FLUSHALL fails,
     *         including a timeout or a server response rejecting the command
     * @see #disconnect()
     */
    @Override
    public abstract void flushAll() throws IllegalStateException, RuntimeException;

    /**
     * Disconnects from all Redis instances and releases resources.
     * After calling this method, the client cannot be used anymore and any subsequent
     * operations will fail or throw exceptions.
     *
     * <p>This template method is idempotent: the first call marks the instance shut down and then
     * closes the underlying client(s) (via {@code closeClients()}); subsequent calls are no-ops.
     * Publishing shutdown first prevents new operations from starting while pool closure is in
     * progress. It does not remove any data from Redis; it only closes client-side connections.
     * Redis clients are intended to be long-lived and shared; this terminal operation is appropriate
     * for optional component or application shutdown, not routine per-request cleanup.
     *
     * <p><b>Interruption:</b> closing the JVM's last commons-pool2 pool waits (up to 10 seconds by
     * default) for the shared idle-eviction thread to stop, and commons-pool2 swallows the
     * {@link InterruptedException} that ends that wait. A caller whose interrupt status is set on
     * entry therefore skips the wait and still has the status set on return; an interrupt that
     * arrives while this method is waiting ends the wait but is lost.
     *
     * <p><b>Thread Safety:</b> This method is thread-safe, but once called, no other operations should be
     * attempted on this client instance from any thread.
     *
     * @throws Error if closing an underlying client raises an error; standalone shards are all
     *         attempted before the first error is rethrown
     * @see #flushAll()
     */
    @Override
    public final synchronized void disconnect() throws Error {
        // Guard with isShutdown so repeated calls are safe.
        if (isShutdown) {
            return;
        }

        // Publish shutdown before closing potentially slow pools. Operations already in flight are
        // not forcibly cancelled, but no operation beginning after this write may enter a client.
        isShutdown = true;

        // Closing the last pool cancels commons-pool2's shared evictor, and EvictionTimer.cancel
        // swallows the InterruptedException its termination wait throws, clearing the status of an
        // interrupted caller. Re-assert a status that was set on entry once the clients are closed.
        final boolean interrupted = Thread.currentThread().isInterrupted();

        try {
            closeClients();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Closes the underlying Jedis client(s). Invoked at most once, by the idempotent
     * {@link #disconnect()} template. Implementations should make a best-effort attempt to close every
     * client even if one fails (logging per-client failures), rather than aborting on the first error.
     *
     * @throws Error if an underlying client raises an error while closing
     */
    protected abstract void closeClients() throws Error;

    /**
     * Rejects an operation once {@link #disconnect()} has begun. Concrete topology-specific
     * operations such as {@code flushAll()} call this hook as well as the common per-key methods.
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     */
    protected final void assertNotShutdown() throws IllegalStateException {
        if (isShutdown) {
            throw new IllegalStateException("This Redis cache client has been disconnected");
        }
    }

    /**
     * Runs one Jedis command, restoring the calling thread's interrupt status if Jedis consumed it
     * (via {@code restoreInterruptIfConsumed}). Concrete topology-specific operations route their
     * commands through this hook as well, or, when they must continue past a failure (as
     * {@code JRedis.flushAll()} does across shards), call {@code restoreInterruptIfConsumed} directly.
     *
     * @param <R> the command's result type
     * @param command the command to run on the calling thread
     * @return the command's result
     * @throws RuntimeException whatever the command throws, unchanged
     */
    protected static <R> R runCommand(final Supplier<R> command) throws RuntimeException {
        try {
            return command.get();
        } catch (final RuntimeException e) {
            restoreInterruptIfConsumed(e);
            throw e;
        }
    }

    /**
     * Primitive {@code long} counterpart of {@link #runCommand(Supplier)} that avoids boxing
     * {@code del}/{@code incr}/{@code decr} results.
     *
     * @param command the command to run on the calling thread
     * @return the command's primitive {@code long} result
     * @throws RuntimeException whatever the command throws, unchanged
     */
    protected static long runLongCommand(final LongSupplier command) throws RuntimeException {
        try {
            return command.getAsLong();
        } catch (final RuntimeException e) {
            restoreInterruptIfConsumed(e);
            throw e;
        }
    }

    /**
     * Jedis turns an interrupted wait into a {@link JedisException} without restoring the
     * interrupt status ({@code Pool.getResource} for an exhausted connection pool,
     * {@code ClusterCommandExecutor.sleep} for a cluster retry backoff). Because the
     * {@link InterruptedException} was thrown, and its status cleared, on the calling thread itself,
     * re-assert it here; otherwise a cancelled task keeps running, and {@link DistributedCache}'s
     * circuit breaker counts the caller's interrupt as a backend failure. Jedis does not always
     * report that wait as a cause: a cluster broadcast ({@code FLUSHALL}) reports per-node failures
     * as {@link JedisBroadcastException} replies, and the cluster's random-node fallback
     * ({@code ClusterConnectionProvider.getConnection()}) attaches a node's failure to its
     * "No reachable node" exception as a suppressed exception. Both are inspected too.
     *
     * @param e a failure thrown by a Jedis command on the calling thread
     */
    static void restoreInterruptIfConsumed(final RuntimeException e) {
        if (carriesInterrupt(e)) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Searches the whole failure graph (causes, suppressed exceptions, and broadcast replies) for an
     * {@link InterruptedException}. Iterative, with identity-based tracking, so a graph that refers
     * back to itself is inspected once rather than recursed into until the stack overflows.
     *
     * @param failure the failure to inspect
     * @return {@code true} if an {@link InterruptedException} is reachable from {@code failure}
     */
    private static boolean carriesInterrupt(final Throwable failure) {
        final Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        final Deque<Throwable> pending = new ArrayDeque<>();
        pending.push(failure);

        while (!pending.isEmpty()) {
            final Throwable t = pending.pop();

            if (!visited.add(t)) {
                continue;
            }

            if (t instanceof InterruptedException) {
                return true;
            }

            final Throwable cause = t.getCause();

            if (cause != null) {
                pending.push(cause);
            }

            for (final Throwable suppressed : t.getSuppressed()) {
                pending.push(suppressed);
            }

            if (t instanceof final JedisBroadcastException broadcast) {
                for (final Object reply : broadcast.getReplies().values()) {
                    if (reply instanceof final Throwable replyFailure) {
                        pending.push(replyFailure);
                    }
                }
            }
        }

        return false;
    }

    /**
     * Converts a string key to UTF-8 encoded bytes for Redis operations.
     * All Redis operations use binary-safe keys, so strings must be converted to bytes.
     * Unpaired UTF-16 surrogates are rejected rather than replaced with {@code '?'}, which would
     * cause distinct string keys to address the same Redis entry.
     *
     * <p>An override may return a reused buffer: callers consume the result before the next call on
     * the same thread, and bulk reads keep a private copy of each distinct key's bytes. Overrides
     * also run once per distinct key before a bulk read sends anything, so they can validate keys.
     *
     * @param key the cache key to convert. Must not be {@code null}.
     * @return the UTF-8 encoded byte array representation of the key, never {@code null}
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @see #encode(Object)
     * @see #decode(byte[])
     */
    protected byte[] getKeyBytes(final String key) throws IllegalArgumentException {
        checkUtf8Key(key);

        return key.getBytes(Charsets.UTF_8);
    }

    /**
     * Serializes an object to bytes using Kryo for storage in Redis.
     * Null objects are encoded as empty byte arrays.
     *
     * <p><b>Thread Safety:</b> Thread-safe; the {@link KryoParser} instance is shared and safe for concurrent use.
     *
     * @param value the value to encode. May be {@code null}.
     * @return the serialized byte array, or an empty array if {@code value} is {@code null}. Never {@code null}.
     * @throws RuntimeException if a Kryo serializer cannot encode {@code value}, including a cycle
     *         through object fields
     * @throws StackOverflowError if {@code value} contains a cycle made only of collections, maps, or arrays
     * @see #decode(byte[])
     */
    protected byte[] encode(final Object value) throws RuntimeException, StackOverflowError {
        return value == null ? N.EMPTY_BYTE_ARRAY : KryoParserHolder.KRYO_PARSER.encode(value);
    }

    /**
     * Deserializes bytes to an object using Kryo.
     * Empty or {@code null} byte arrays are decoded as {@code null}.
     *
     * <p><b>Thread Safety:</b> Thread-safe; the {@link KryoParser} instance is shared and safe for concurrent use.
     *
     * <p>A payload that is not Kryo data, such as the ASCII digits of a counter written by
     * {@code incr}/{@code decr}, fails with a {@code KryoException}. Kryo data carries no format
     * marker, so other foreign bytes (for example, text written by another Redis client) are not
     * always detected: they usually fail the same way, occasionally with another runtime exception
     * (such as a {@link ClassCastException}), and some short strings decode into an unrelated object
     * (such as an empty {@code OptionalInt}). Arbitrary binary data can also carry a garbage length
     * prefix that makes Kryo allocate a huge array, failing with an {@link OutOfMemoryError}, which
     * is not converted: the stored bytes are trusted input to this client. Some foreign payloads make
     * decoding fail with an {@link IncompatibleClassChangeError}: when the leading bytes resolve to
     * an abstract registered class (the digits {@code '6'} and {@code '9'} map to
     * {@code InputStream}/{@code OutputStream}), Kryo's generated constructor accessor raises an
     * {@link InstantiationError}, and other bytes can build a type-confused object graph whose
     * interface calls fail. That error is converted to a {@code KryoException}, with the error as its
     * cause, so a foreign payload does not escape as an {@link Error}. An incompatibly changed
     * application class (for example, one that no longer implements an interface a custom
     * serializer calls) can raise the same two errors, and their type cannot tell the cases apart,
     * so the exception message names both causes. The other subclasses ({@link NoSuchMethodError},
     * {@link NoSuchFieldError}, {@link IllegalAccessError}, {@link AbstractMethodError}) only signal
     * such a class incompatibility and are not converted. A {@link NoClassDefFoundError} (a payload
     * naming a missing class, a class that cannot be initialized, or, on a case-insensitive file
     * system, a class name in the wrong case) is converted to a {@code KryoException} as well. Note
     * that {@link DistributedCache#getOrNull} counts a {@code KryoException} toward its circuit
     * breaker like any other read failure, so a hot key that keeps failing this way (for example a
     * missing dependency) can open the circuit for every key.
     *
     * @param bytes the byte array to decode. May be {@code null} or empty.
     * @return the deserialized object, or {@code null} if the byte array is {@code null} or empty
     * @throws RuntimeException if deserialization fails (usually a {@code KryoException} for invalid
     *         or incompatible payloads)
     * @see #encode(Object)
     */
    @MayReturnNull
    protected T decode(final byte[] bytes) throws RuntimeException {
        if (bytes == null || bytes.length == 0) {
            return null;
        }

        try {
            return KryoParserHolder.KRYO_PARSER.decode(bytes);
        } catch (final NoClassDefFoundError e) {
            // Foreign payloads whose bytes look like a class name differing only in letter case on a
            // case-insensitive file system (or referencing a class whose dependency is absent) trigger
            // NoClassDefFoundError inside Class.forName; convert to KryoException like other decode errors.
            throw KryoDecodeFailure.of(e);
        } catch (final IncompatibleClassChangeError e) {
            // InstantiationError (counter digits) and the bare parent thrown by a type-confused graph
            // decoded from foreign text are the foreign-payload signatures, though an incompatibly
            // changed application class can raise them too; see the method documentation. The other
            // subclasses are linkage failures of the application's classes only.
            if (e.getClass() != IncompatibleClassChangeError.class && !(e instanceof InstantiationError)) {
                throw e;
            }

            throw KryoDecodeFailure.of(e);
        }
    }

    /**
     * Builds the {@code KryoException} for a decode failure. Kept in a nested class so the only
     * bytecode reference to the Kryo exception type is resolved lazily, at the moment of such a
     * failure: a {@code throw new KryoException(...)} in {@link #decode(byte[])} itself would make
     * the verifier load the Kryo class when linking this class, replacing the actionable
     * {@link IllegalStateException} raised when Kryo is absent with a bare {@code NoClassDefFoundError}.
     */
    private static final class KryoDecodeFailure {
        private KryoDecodeFailure() {
        }

        static RuntimeException of(final LinkageError e) {
            return new KryoException("Cannot decode the cached bytes as a Kryo payload (" + e.getMessage()
                    + "): either the entry was not written by this client's Kryo encoding (e.g. an incr/decr counter), or a class used while decoding"
                    + " is unavailable or binary-incompatible with the code that uses it", e);
        }
    }
}
