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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.MayReturnNull;
import com.landawn.abacus.logging.Logger;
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
 * <p><b>Serialization:</b> The default Kryo parser preserves nanosecond timestamps, keeps the
 * offset of a {@link java.time.ZonedDateTime} whose local time occurs twice when clocks go back,
 * and handles {@link java.util.UUID} without reflective access to its fields. Global UUID
 * registrations and custom timestamp or {@code ZonedDateTime} serializers configured before the
 * first use of the default cache codec take precedence. Use a fresh key namespace when
 * upgrading readers and writers of these types together. A null value is stored as an empty byte
 * array. Unpaired UTF-16 surrogates in keys are rejected before UTF-8 conversion.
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
 *   <li>Keep counter keys separate from object keys. Redis stores counters as signed decimal
 *       strings. Mixing these with Kryo usually fails, but some registrations can make a valid
 *       object payload look exactly like a counter. A counter operation can then silently
 *       overwrite the object. Read counters with {@code incr(key, 0)} or {@code decr(key, 0)}.
 *       Both create a missing or expired counter with value zero and no expiration.</li>
 * </ul>
 *
 * <p><b>Thread Safety:</b> Thread-safe. Each command is dispatched through a {@link UnifiedJedis}
 * client that maintains its own internal connection pool and transparently borrows and returns a
 * connection per command, so instances may be freely shared across threads. {@link #disconnect()}
 * publishes the shutdown state before closing those pools, so operations started after shutdown
 * begins fail with {@link IllegalStateException}. Commands already running can finish. If shutdown
 * starts during a bulk read, a subsequent batch or key can fail its own admission check.
 *
 * <p><b>Interruption:</b> Jedis waits interruptibly for a pooled connection (when the pool is
 * exhausted) and for a cluster retry backoff, but it wraps the resulting
 * {@link InterruptedException} in a {@link JedisException} without restoring the thread's interrupt
 * status. Every command of this client restores that status before the exception propagates, so
 * the interrupt is not lost and callers such as {@link DistributedCache} can tell the failure from
 * a backend failure. A checked exception thrown directly by a supplied client is wrapped in a
 * {@link JedisException} with the original exception as its cause.
 * The client also preserves an interrupt already set when a command or
 * connection probe starts, even if Jedis retries successfully and discards the first failure.
 * An interrupt arriving during such a retry can still be lost if Jedis clears it and hides
 * the failure. A socket read on a platform thread is not interruptible. On a virtual thread, an interrupt closes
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

    private final ActiveCommands commands = new ActiveCommands();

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
     * Creates a default connection-pool configuration with JMX disabled and a bounded pool wait.
     *
     * @param timeout the maximum pool wait time in milliseconds, from 1 to {@link Integer#MAX_VALUE}
     * @return a fresh {@link ConnectionPoolConfig}
     * @throws IllegalArgumentException if {@code timeout} is not positive or exceeds {@link Integer#MAX_VALUE}
     */
    static ConnectionPoolConfig buildPoolConfig(final long timeout) throws IllegalArgumentException {
        final int timeoutMillis = CacheFactory.checkRedisTimeout(timeout);
        final ConnectionPoolConfig poolConfig = new ConnectionPoolConfig();
        // Socket timeouts only apply after borrowing a connection. Without a separate limit
        // here an exhausted pool can block even a cache read indefinitely.
        poolConfig.setMaxWait(Duration.ofMillis(timeoutMillis));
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
    static JedisClientConfig buildClientConfig(final long timeout) throws IllegalArgumentException {
        final int timeoutMillis = CacheFactory.checkRedisTimeout(timeout);

        return DefaultJedisClientConfig.builder().connectionTimeoutMillis(timeoutMillis).socketTimeoutMillis(timeoutMillis).build();
    }

    /**
     * Parses a constructor server URL into unresolved socket addresses without performing blocking
     * DNS lookups (Jedis resolves hostnames itself when opening sockets), preserving literal hosts
     * such as {@code ::1} without canonical expansion and validating ports in {@code [1, 65535]}.
     *
     * @param serverUrl one or more {@code host:port} (or {@code [ipv6]:port}) addresses separated by
     *                  commas, whitespace, or both; must not be {@code null}, empty, or blank
     * @return the parsed unresolved addresses; never empty
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, malformed,
     *         yields no addresses, or contains a port outside {@code [1, 65535]}
     */
    static List<InetSocketAddress> resolveServerAddresses(final String serverUrl) throws IllegalArgumentException {
        N.checkArgNotBlank(serverUrl, cs.serverUrl);
        CacheFactory.checkServerListCharacters(serverUrl);

        final List<String> tokens = AddrUtil.getServerList(serverUrl);
        if (N.isEmpty(tokens)) {
            throw new IllegalArgumentException("No valid server addresses found in: " + serverUrl);
        }

        final List<InetSocketAddress> addressList = new ArrayList<>(tokens.size());
        for (final String token : tokens) {
            addressList.add(parseHostPort(token, serverUrl));
        }

        return addressList;
    }

    private static InetSocketAddress parseHostPort(final String token, final String serverUrl) throws IllegalArgumentException {
        final String host;
        final int portStart;

        if (token.startsWith("[")) {
            final int closeBracket = token.indexOf(']');
            if (closeBracket <= 1 || closeBracket + 2 >= token.length() || token.charAt(closeBracket + 1) != ':') {
                throw new IllegalArgumentException("Invalid host:port address '" + token + "' in serverUrl: " + serverUrl);
            }
            host = token.substring(1, closeBracket);
            if (!CacheFactory.isBracketedIpv6Host(host)) {
                throw new IllegalArgumentException("Invalid IPv6 host '" + token + "' in serverUrl: " + serverUrl);
            }
            portStart = closeBracket + 2;
        } else {
            final int colon = token.lastIndexOf(':');
            if (colon <= 0 || colon == token.length() - 1) {
                throw new IllegalArgumentException("Invalid host:port address '" + token + "' in serverUrl: " + serverUrl);
            }
            host = token.substring(0, colon);
            // Only a host belongs here. createUnresolved accepts URI components and
            // malformed literals verbatim, deferring the error until the first command.
            for (int i = 0; i < host.length(); i++) {
                if (CacheFactory.isRedisHostDelimiter(host.charAt(i))) {
                    throw new IllegalArgumentException("Invalid host in serverUrl: " + token);
                }
            }
            portStart = colon + 1;
        }

        final int port = CacheFactory.parseRedisPort(token, portStart);
        if (port < 0) {
            throw new IllegalArgumentException("Invalid port '" + token.substring(portStart) + "' in serverUrl: " + serverUrl);
        }

        return InetSocketAddress.createUnresolved(host, port);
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
     * @throws IllegalStateException if pool closure has begun
     */
    protected abstract UnifiedJedis clientFor(byte[] keyBytes) throws IllegalArgumentException, IllegalStateException;

    /**
     * Retrieves a value from the cache by its key.
     * The value is deserialized from its binary representation using Kryo parser.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis GET command. If the key
     * does not exist or has expired, {@code null} is returned. Redis looks up the key in constant
     * time on average. Transfer and decoding costs depend on the size of the value.
     *
     * <p>Use this method only for object keys. Decoding a native counter may throw a Kryo exception
     * or yield an unrelated object, depending on the registered serializers. Read counters with
     * {@code incr(key, 0)} or {@code decr(key, 0)}. Both create a missing or expired counter with
     * value zero and no expiration.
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
     * // Use the native counter commands for counter keys
     * long pageViews = cache.incr("page:views", 0);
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

        final byte[] keyBytes = snapshotKey(key);

        return read(keyBytes);
    }

    final T read(final byte[] keyBytes) {
        final UnifiedJedis client = route(keyBytes);
        return decode(dispatch(() -> client.get(keyBytes)));
    }

    /**
     * Checks whether Redis currently holds an entry for {@code key} using the Redis {@code EXISTS}
     * command without transferring or deserializing the stored payload. A stored {@code null}, a
     * native counter, and an empty byte array all count as present.
     *
     * @param key the cache key to test; must not be {@code null}
     * @return {@code true} if the key exists in Redis, {@code false} otherwise
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws JedisException if acquiring a Redis connection or executing {@code EXISTS} fails
     * @see #get(String)
     */
    public boolean containsKey(final String key) throws IllegalStateException, IllegalArgumentException, JedisException {
        assertNotShutdown();

        final byte[] keyBytes = snapshotKey(key);
        final UnifiedJedis client = route(keyBytes);
        return dispatch(() -> client.exists(keyBytes));
    }

    final UnifiedJedis route(final byte[] keyBytes) {
        if (usesBuiltInEncoding()) {
            return clientFor(keyBytes);
        }
        // A previous batch can disconnect during decoding, or the router can disconnect
        // itself. Stop before invoking another hook (including put's value encoder).
        // dispatch still checks atomically when admitting the actual Jedis command.
        assertNotShutdown();
        final UnifiedJedis client = runCommand(() -> clientFor(keyBytes));
        assertNotShutdown();
        if (client == null) {
            throw new IllegalStateException("clientFor(byte[]) must not return null");
        }
        return client;
    }

    /**
     * Retrieves multiple values from the cache, returning a map of only the keys that were found.
     * Keys that are absent, expired, or decode to {@code null} are omitted from the result.
     *
     * <p>All keys are validated and duplicates are removed before the first request.
     * Standalone clients batch up to 1,000 keys per shard using {@code MGET}, which reports a
     * non-string value as a miss. Cluster clients batch multiple keys that map to the same hash slot
     * (such as hash-tagged keys) with {@code MGET} and issue {@code GET} for single-key slots.
     * If the only reported errors are {@code TRYAGAIN} replies during slot migration, the
     * cluster client retries each key with a separate {@code MGET}, preserving the non-string miss rule.
     * Subclasses of {@link JRedisCluster} use individual {@code GET} commands so custom key
     * encoding and routing apply. A {@code GET} fails with {@code WRONGTYPE} for a non-string
     * value. Separate requests can observe different points in time.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // "user:1" exists, "user:2" is missing
     * Map<String, User> found = cache.getBulk("user:1", "user:2");   // size == 1; contains only "user:1"
     *
     * // Edge: no arguments -> empty (never null) map; no Redis command is issued
     * Map<String, User> none = cache.getBulk();                      // returns an empty map
     *
     * // Negative: a null element throws; no Redis command is issued for any key
     * cache.getBulk("user:1", null, "user:3");                      // throws IllegalArgumentException
     * }</pre>
     *
     * @param keys the cache keys to retrieve; must not be {@code null} or contain {@code null} elements
     * @return a map of the found key-value pairs, never {@code null} (empty if no keys are found)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code keys} is {@code null}, contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     * @throws RuntimeException if acquiring a Redis connection or executing the read command fails, Redis rejects the
     *         command, a Redis node returns the wrong number of results for an {@code MGET} batch, or the
     *         returned bytes cannot be decoded by the configured Kryo serializers
     * @see #get(String)
     * @see #getBulk(Collection)
     */
    @Override
    public Map<String, T> getBulk(final String... keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();

        N.checkArgNotNull(keys, cs.keys);

        if (keys.length == 0) {
            return new HashMap<>();
        }

        return fetchBulk(snapshotBulkKeys(keys));
    }

    /**
     * Retrieves multiple values from the cache, returning a map of only the keys that were found.
     * The validation, batching and null-value rules of {@link #getBulk(String...)} apply.
     * This method traverses the input once and never calls {@link Collection#size()}.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * List<String> ids = List.of("user:1", "user:2", "user:3");
     * Map<String, User> users = cache.getBulk(ids);                  // contains only the keys that exist
     *
     * // Edge: empty collection -> empty (never null) map; no Redis command is issued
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
     *         command, a Redis node returns the wrong number of results for an {@code MGET} batch, or the
     *         returned bytes cannot be decoded by the configured Kryo serializers
     * @see #get(String)
     * @see #getBulk(String...)
     */
    @Override
    public Map<String, T> getBulk(final Collection<String> keys) throws IllegalStateException, IllegalArgumentException, RuntimeException {
        assertNotShutdown();

        return fetchBulk(snapshotBulkKeys(keys));
    }

    /**
     * Copies and validates distinct keys from a non-null array in one pass, insulating the
     * operation from concurrent caller mutation of the array.
     *
     * @param keys the non-null key array to copy and validate; must not contain {@code null} elements
     * @return a private snapshot of the distinct validated keys, in first-occurrence order, never {@code null}
     * @throws IllegalArgumentException if {@code keys} contains a {@code null} element,
     *         or contains a key with an unpaired UTF-16 surrogate
     */
    private Map<String, byte[]> snapshotBulkKeys(final String[] keys) throws IllegalArgumentException {
        final Map<String, byte[]> keyBytesSnapshot = LinkedHashMap.newLinkedHashMap(Math.min(keys.length, 1024));
        final Function<String, byte[]> encoder = usesBuiltInEncoding() ? AbstractJedisCacheClient::validateBulkKey : this::snapshotKey;

        for (int i = 0; i < keys.length; i++) {
            final String key = keys[i];
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + i);
            }

            keyBytesSnapshot.computeIfAbsent(key, encoder);
        }

        return keyBytesSnapshot;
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
            // A custom Collection.iterator()/hasNext() may have called disconnect().
            assertNotShutdown();
            return Map.of();
        }

        // Some collections compute size() by traversing the input. Grow only with distinct keys.
        // Overrides of getKeyBytes may validate or reuse a buffer, so capture their bytes here.
        final Map<String, byte[]> keyBytesSnapshot = new LinkedHashMap<>();
        final Function<String, byte[]> encoder = usesBuiltInEncoding() ? AbstractJedisCacheClient::validateBulkKey : this::snapshotKey;
        int index = 0;

        do {
            final String key = it.next();
            assertNotShutdown();
            if (key == null) {
                throw new IllegalArgumentException("'keys' cannot contain a null element at index: " + index);
            }

            // One hash lookup per key; a throwing getKeyBytes leaves the snapshot unchanged.
            keyBytesSnapshot.computeIfAbsent(key, encoder);
            index++;
        } while (it.hasNext());

        return keyBytesSnapshot;
    }

    // The built-in encoder has no side effects. Keep only validated strings until the key is
    // routed to a GET or an MGET batch, bounding the live UTF-8 buffers for large requests.
    private static final byte[] DEFERRED_KEY = new byte[0];

    final boolean usesBuiltInEncoding() {
        return getClass() == JRedis.class || getClass() == JRedisCluster.class;
    }

    private static byte[] validateBulkKey(final String key) {
        checkUtf8Key(key);
        return DEFERRED_KEY;
    }

    static byte[] bulkKeyBytes(final Map.Entry<String, byte[]> entry) {
        // Identity distinguishes the private marker from a valid empty Redis key.
        return entry.getValue() == DEFERRED_KEY ? entry.getKey().getBytes(Charsets.UTF_8) : entry.getValue();
    }

    private byte[] snapshotKey(final String key) {
        if (usesBuiltInEncoding()) {
            return getKeyBytes(key);
        }

        // A bulk request can run caller code both when iterating the keys and when
        // encoding them. Either callback can disconnect before the next key is read.
        assertNotShutdown();
        // A routing prefix added by an override can turn null into the literal "null",
        // and String.getBytes replaces unpaired surrogates with '?'. Validate before
        // either conversion can alias another key, even if the override skips super.
        checkUtf8Key(key);
        final byte[] bytes = getKeyBytes(key);
        assertNotShutdown();
        if (bytes == null) {
            throw new IllegalStateException("getKeyBytes(String) must not return null");
        }
        // Even single-key commands can re-enter the client during serialization or routing
        // and overwrite a subclass's scratch buffer.
        return bytes.clone();
    }

    /**
     * Fetches each distinct key from an already validated snapshot, one {@code GET} per key.
     * Package-private: {@link JRedis} overrides this to batch per shard via {@code MGET}, and
     * {@link JRedisCluster} overrides this to batch same-slot keys via {@code MGET} while using
     * {@code GET} for single-key slots.
     *
     * @param keyBytesByKey the private, validated snapshot mapping keys to encoded bytes or the deferred marker
     * @return the found non-null values, indexed by key
     * @throws RuntimeException if acquiring a Redis connection or executing GET fails, Redis rejects
     *         the command, or a returned payload cannot be decoded by the configured Kryo serializers
     */
    Map<String, T> fetchBulk(final Map<String, byte[]> keyBytesByKey) throws RuntimeException {
        if (keyBytesByKey.isEmpty()) {
            return new HashMap<>();
        }

        final Map<String, T> result = HashMap.newHashMap(Math.min(keyBytesByKey.size(), 1024));

        for (final Map.Entry<String, byte[]> entry : keyBytesByKey.entrySet()) {
            final byte[] keyBytes = bulkKeyBytes(entry);
            final T value = read(keyBytes);

            if (value != null) {
                result.put(entry.getKey(), value);
            }
        }

        return result;
    }

    final void readBatch(final UnifiedJedis client, final byte[][] encoded, final Iterator<String> names, final Map<String, T> result) {
        decodeBatch(dispatch(() -> client.mget(encoded)), encoded.length, names, result);
    }

    /** MGET replies are positional. Validate the full batch before decoding any entry. */
    final void decodeBatch(final List<byte[]> values, final int expected, final Iterator<String> names, final Map<String, T> result) {
        if (values == null || values.size() != expected) {
            throw new JedisException("Expected " + expected + " MGET results, received " + (values == null ? "null" : values.size()));
        }

        for (final byte[] bytes : values) {
            // A nil reply still consumes a key. Iteration also keeps sequential lists linear.
            final String key = names.next();
            final T decoded = decode(bytes);
            if (decoded != null) {
                result.put(key, decoded);
            }
        }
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
     * plain SET command removes any previous expiration. Redis can still evict the entry.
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
     * cache.put("empty:key", (User) null, 3600000);                // stores a zero-length payload
     * cache.containsKey("empty:key");                              // returns true while the entry exists
     * cache.get("empty:key");                                      // returns null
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

        final byte[] keyBytes = snapshotKey(key);
        // A routing override can re-enter put(). Finish routing before borrowing a subclass
        // encoder's scratch buffer so a nested write cannot replace the outer value.
        final UnifiedJedis client = route(keyBytes);
        final byte[] valueBytes = encodedBytesOf(value);

        if (liveTime <= 0) {
            return "OK".equals(dispatch(() -> client.set(keyBytes, valueBytes)));
        }

        // SET ... PX atomically sets the value and a millisecond-precision expiration, honoring the
        // requested liveTime exactly (SET ... EX would round a sub-second TTL up to a whole second).
        return "OK".equals(dispatch(() -> client.set(keyBytes, valueBytes, SetParams.setParams().px(liveTime))));
    }

    /**
     * Atomically stores a key-value pair only if the key does not already exist ({@code SET ... NX [PX]}).
     *
     * @param key the cache key; must not be {@code null}
     * @param value the value to cache; may be {@code null} (stored as an empty byte array)
     * @param liveTime the time-to-live in milliseconds; positive values set a millisecond expiration
     *        ({@code PX}), while {@code 0} or negative means no expiration
     * @return {@code true} if the key was absent and stored ({@code OK}), {@code false} if Redis
     *         returned {@code nil} (normally because the key already existed).
     *         <b>Redis Cluster retry caveat:</b> {@link JRedisCluster} delegates to Jedis's
     *         automatic cluster retry mechanism; because {@code SET ... NX} is not idempotent, if
     *         Redis commits the first attempt and the reply is lost in transit, a retry sees the
     *         newly created key and returns {@code false} even though this call inserted it.
     *         Callers requiring strict once-only ownership detection on a cluster should store a
     *         unique token and verify the stored value on {@code false}
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws RuntimeException if serialization fails, a network error or timeout occurs, or Redis rejects the command
     * @throws StackOverflowError if {@code value} contains a cycle made only of collections, maps, or arrays
     * @see #put(String, Object, long)
     * @see #replace(String, Object, long)
     */
    public boolean add(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        return conditionalPut(key, value, liveTime, true);
    }

    /**
     * Atomically replaces the value of an existing key only if the key already exists ({@code SET ... XX [PX]}).
     *
     * @param key the cache key; must not be {@code null}
     * @param value the replacement value; may be {@code null} (stored as an empty byte array)
     * @param liveTime the time-to-live in milliseconds; positive values set a millisecond expiration
     *        ({@code PX}), while {@code 0} or negative removes any existing expiration
     * @return {@code true} if the key existed and was updated ({@code OK}), {@code false} if the key did not exist
     *         (under {@link JRedisCluster}, a retry after a lost reply can also observe {@code false} if the key
     *         expired or was deleted between attempts)
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws IllegalArgumentException if {@code key} is {@code null} or contains an unpaired UTF-16 surrogate
     * @throws RuntimeException if serialization fails, a network error or timeout occurs, or Redis rejects the command
     * @throws StackOverflowError if {@code value} contains a cycle made only of collections, maps, or arrays
     * @see #put(String, Object, long)
     * @see #add(String, Object, long)
     */
    public boolean replace(final String key, final T value, final long liveTime)
            throws IllegalStateException, IllegalArgumentException, RuntimeException, StackOverflowError {
        return conditionalPut(key, value, liveTime, false);
    }

    private boolean conditionalPut(final String key, final T value, final long liveTime, final boolean onlyIfAbsent) {
        assertNotShutdown();

        final byte[] keyBytes = snapshotKey(key);
        final UnifiedJedis client = route(keyBytes);
        final byte[] valueBytes = encodedBytesOf(value);

        final SetParams params = onlyIfAbsent ? SetParams.setParams().nx() : SetParams.setParams().xx();
        if (liveTime > 0) {
            params.px(liveTime);
        }

        return "OK".equals(dispatch(() -> client.set(keyBytes, valueBytes, params)));
    }

    private byte[] encodedBytesOf(final T value) {
        final byte[] valueBytes = encode(value);
        if (valueBytes == null) {
            throw new IllegalStateException("encode(Object) must not return null");
        }

        // A Jedis callback (for example a key preprocessor) can issue a nested write
        // before Jedis consumes our payload. Only overrides can return a scratch buffer.
        return usesBuiltInEncoding() || valueBytes.length == 0 ? valueBytes : valueBytes.clone();
    }

    /**
     * Removes the mapping for a key from the cache if it is present.
     *
     * <p><b>Redis-specific behavior:</b> This method uses the Redis DEL command to remove the key.
     * The result describes the acknowledged attempt. If {@link JRedisCluster} loses the reply
     * after a successful deletion, an automatic retry can find the key absent and return
     * {@code false}. It can also delete a replacement written between attempts.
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

        final byte[] keyBytes = snapshotKey(key);

        final UnifiedJedis client = route(keyBytes);
        return dispatchLong(() -> client.del(keyBytes)) > 0L;
    }

    /**
     * Atomically increments a numeric value by 1.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis INCR command. If the key doesn't exist,
     * it will be automatically created with value 1 (Redis initializes to 0, then increments by 1).
     * This differs from Memcached which returns -1 for non-existent keys. The operation is O(1) time complexity.
     * If the key is not an integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p>Redis serializes concurrent increments on the server. A lost response leaves the
     * outcome uncertain, and a retry can apply the increment again. The cluster client may
     * retry internally after a connection failure.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long pageViews = cache.incr("page:views");                   // returns 1 the first time, 2 the second, ...
     *
     * // Negative: a null key is rejected
     * cache.incr(null);                                           // throws IllegalArgumentException
     *
     * // Negative: incrementing a non-integer value fails on the server
     * cache.put("name", "Alice", 0);                             // stores the string using Kryo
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

        final byte[] keyBytes = snapshotKey(key);

        final UnifiedJedis client = route(keyBytes);
        return dispatchLong(() -> client.incr(keyBytes));
    }

    /**
     * Atomically increments a numeric value by a specified amount.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis INCRBY command. If the key doesn't exist,
     * it will be automatically created with the delta value. The operation is O(1) time complexity.
     * If the key is not an integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p>Redis serializes concurrent increments on the server. A lost response leaves the
     * outcome uncertain, and a retry can apply the increment again. The cluster client may
     * retry internally after a connection failure.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long score = cache.incr("player:score:123", 10);            // returns 10 the first time
     *
     * // Edge: a delta of 0 returns the current value (and initializes a missing key to 0 with no expiration)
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

        final byte[] keyBytes = snapshotCounterKey(key, delta);
        final UnifiedJedis client = route(keyBytes);
        return dispatchLong(() -> client.incrBy(keyBytes, delta));
    }

    /**
     * Atomically decrements a numeric value by 1.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis DECR command. If the key doesn't exist,
     * it will be automatically created with value -1. Unlike Memcached where values cannot go below 0,
     * Redis allows negative values. The operation is O(1) time complexity. If the key is not an
     * integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p>Redis serializes concurrent decrements on the server. A lost response leaves the
     * outcome uncertain, and a retry can apply the decrement again. The cluster client may
     * retry internally after a connection failure.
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

        final byte[] keyBytes = snapshotKey(key);

        final UnifiedJedis client = route(keyBytes);
        return dispatchLong(() -> client.decr(keyBytes));
    }

    /**
     * Atomically decrements a numeric value by a specified amount.
     *
     * <p><b>Redis-specific behavior:</b> This operation uses the Redis DECRBY command. If the key doesn't exist,
     * it will be automatically created with the negative delta value. Unlike Memcached where values
     * cannot go below 0, Redis allows negative values. The operation is O(1) time complexity. If the
     * key is not an integer or the result exceeds Redis's signed 64-bit range, an error occurs.
     *
     * <p>Redis serializes concurrent decrements on the server. A lost response leaves the
     * outcome uncertain, and a retry can apply the decrement again. The cluster client may
     * retry internally after a connection failure.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * long inventory = cache.decr("product:stock:456", 5);        // value after subtracting 5
     *
     * // Edge: a delta of 0 returns the current value (and initializes a missing key to 0 with no expiration)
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

        final byte[] keyBytes = snapshotCounterKey(key, delta);
        final UnifiedJedis client = route(keyBytes);
        return dispatchLong(() -> client.decrBy(keyBytes, delta));
    }

    /** Validates key before delta, avoiding UTF-8 byte[] allocation on built-in clients when delta is invalid. */
    private byte[] snapshotCounterKey(final String key, final long delta) {
        if (usesBuiltInEncoding()) {
            checkUtf8Key(key);
            N.checkArgNotNegative(delta, cs.delta);
            return key.getBytes(Charsets.UTF_8);
        }

        final byte[] keyBytes = snapshotKey(key);
        N.checkArgNotNegative(delta, cs.delta);
        return keyBytes;
    }

    /**
     * Removes all keys from all connected Redis instances. Concrete subclasses implement this
     * according to their topology (every standalone shard for {@link JRedis}; every cluster primary
     * node for {@link JRedisCluster}).
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws RuntimeException if acquiring a backend connection or executing FLUSHALL fails,
     *         including a timeout or a server response rejecting the command
     * @see #disconnect()
     */
    @Override
    public abstract void flushAll() throws IllegalStateException, RuntimeException;

    static void checkFlushReply(final String reply) {
        // Jedis can return null without sending FLUSHALL when its cluster view has no primaries.
        if (!"OK".equals(reply)) {
            throw new JedisException("Redis did not acknowledge FLUSHALL (expected OK, received " + reply + ")");
        }
    }

    /**
     * Disconnects from all Redis instances and releases resources.
     * Subsequent data operations throw {@link IllegalStateException}. The configured
     * {@link #serverUrl()} remains available for diagnostics.
     *
     * <p>The first call prevents new commands immediately. If no command is running, this call
     * closes the pools. Otherwise, the last command to finish closes them. A concurrent or
     * reentrant disconnect never waits for a command or another disconnect. Finish outstanding
     * operations before disconnecting if pool closure must be complete on return. If a custom
     * key encoder or router disconnects the client, the operation stops before invoking the next
     * encoder or router. Replies to commands already sent can still be decoded.
     * The built-in clients release references to their Jedis pools and routing tables when
     * pool closure begins, even if cleanup fails. Disconnecting leaves data on Redis intact.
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
     * @throws Error if this call closes the clients and cleanup raises an error. When cleanup
     *         is deferred, the last command instead observes the failure.
     * @see #flushAll()
     */
    @Override
    public final void disconnect() throws Error {
        if (commands.beginDisconnect()) {
            closePools();
        }
    }

    /**
     * Lock-free admission gate coordinating command dispatch with {@link #disconnect()}.
     * Jedis Cluster can rediscover its seed nodes and recreate closed pools during a redirect,
     * so closing pools must wait until every admitted command completes.
     *
     * <p>State encoding in {@link #state}: bit 63 ({@link #SHUTDOWN_BIT} = {@link Long#MIN_VALUE})
     * marks shutdown, and bits 0..62 hold the count of running commands. Each successful
     * {@link #enter()} is paired with one {@link #leave(Throwable)}; whichever of
     * {@link #beginDisconnect()} or {@link #leave(Throwable)} observes the final transition to
     * {@code SHUTDOWN_BIT} (zero active commands) closes the pools exactly once.
     */
    private final class ActiveCommands {
        private static final long SHUTDOWN_BIT = Long.MIN_VALUE;

        private final AtomicLong state = new AtomicLong();

        boolean isShutdown() {
            return state.get() < 0L;
        }

        boolean beginDisconnect() {
            while (true) {
                final long current = state.get();
                if (current < 0L) {
                    return false;
                }
                if (state.compareAndSet(current, current | SHUTDOWN_BIT)) {
                    return current == 0L;
                }
            }
        }

        void enter() {
            while (true) {
                final long current = state.get();
                if (current < 0L) {
                    throw new IllegalStateException("This Redis cache client has been disconnected");
                }
                if (state.compareAndSet(current, current + 1L)) {
                    return;
                }
            }
        }

        void leave(final Throwable commandFailure) {
            if (state.decrementAndGet() != SHUTDOWN_BIT) {
                return;
            }

            if (commandFailure == null) {
                closePools();
            } else {
                CacheCleanup.collect(commandFailure, AbstractJedisCacheClient.this::closeClients);
            }
        }
    }

    final <R> R dispatch(final Supplier<R> command) {
        Throwable failure = null;
        commands.enter();
        try {
            return runCommand(command);
        } catch (final Throwable e) {
            failure = e;
            throw e;
        } finally {
            commands.leave(failure);
        }
    }

    private long dispatchLong(final LongSupplier command) {
        Throwable failure = null;
        commands.enter();
        try {
            return runLongCommand(command);
        } catch (final Throwable e) {
            failure = e;
            throw e;
        } finally {
            commands.leave(failure);
        }
    }

    static void closeClient(final UnifiedJedis client, final Logger logger, final String message) {
        try {
            client.close();
        } catch (final Exception failure) {
            // A supplied client may report an interrupted close directly or wrap it like a command failure.
            restoreInterruptIfConsumed(failure);
            warnOnFailure(logger, message, failure);
        }
    }

    private void closePools() {
        // Closing the last pool cancels commons-pool2's shared evictor, and EvictionTimer.cancel
        // swallows the InterruptedException its termination wait throws, clearing the status of an
        // interrupted caller. Re-assert a status that was set on entry once the clients are closed.
        CacheCleanup.run(this::closeClients);
    }

    /**
     * Closes the underlying clients once, after shutdown has started and the last command
     * has finished. Implementations should attempt to close every client even if one fails.
     *
     * @throws Error if an underlying client raises an error while closing
     */
    protected abstract void closeClients() throws Error;

    final boolean isDisconnected() {
        return commands.isShutdown();
    }

    // Routing happens before command admission. A concurrent disconnect can detach the pools
    // after the operation's initial shutdown check. Validate and use the same snapshot.
    static <C> C requireConnected(final C current) {
        if (current == null) {
            throw new IllegalStateException("This Redis cache client has been disconnected");
        }
        return current;
    }

    /**
     * Rejects an operation once {@link #disconnect()} has begun. Concrete topology-specific
     * operations such as {@code flushAll()} call this hook as well as the common per-key methods.
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     */
    protected final void assertNotShutdown() throws IllegalStateException {
        if (isDisconnected()) {
            throw new IllegalStateException("This Redis cache client has been disconnected");
        }
    }

    /**
     * Runs one Jedis command or client construction, preserving the caller's interrupt status.
     * A failure reporting an interrupted wait also restores an interrupt received during the call.
     *
     * @param <R> the command's result type
     * @param command the command to run on the calling thread
     * @return the command's result
     * @throws RuntimeException the original runtime exception or a {@link JedisException}
     *         wrapping an undeclared checked exception from a supplied client
     */
    static <R> R runCommand(final Supplier<R> command) throws RuntimeException {
        // A cluster fallback can consume a pre-existing interrupt on one node and succeed on
        // another. In that case no exception reaches us, so inspecting failures alone is insufficient.
        final boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            return command.get();
        } catch (final Exception e) {
            throw commandFailure(e);
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Primitive {@code long} counterpart of {@link #runCommand(Supplier)} that avoids boxing
     * {@code del}/{@code incr}/{@code decr} results.
     */
    private static long runLongCommand(final LongSupplier command) throws RuntimeException {
        final boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            return command.getAsLong();
        } catch (final Exception e) {
            throw commandFailure(e);
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static RuntimeException commandFailure(final Exception failure) {
        // A client supplied by another JVM language can throw InterruptedException directly.
        // Normalize it like Jedis so callers and multi-shard operations see the same contract.
        final RuntimeException reported = failure instanceof final RuntimeException runtime ? runtime : new JedisException(failure);
        restoreInterruptIfConsumed(reported);
        return reported;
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
     * @param e a failure thrown by a Jedis command or pool close on the calling thread
     */
    static void restoreInterruptIfConsumed(final Exception e) {
        if (Thread.currentThread().isInterrupted()) {
            return;
        }

        // Avoid traversal storage for a direct pool interrupt or an ordinary leaf error.
        final Throwable cause = e.getCause();
        if (e instanceof InterruptedException || cause instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return;
        }
        if (cause == null && !(e instanceof JedisBroadcastException) && e.getSuppressed().length == 0) {
            return;
        }

        final boolean interrupted = containsFailure(e, t -> t instanceof InterruptedException, (t, pending) -> {
            if (t instanceof final JedisBroadcastException broadcast) {
                for (final Object reply : broadcast.getReplies().values()) {
                    if (reply instanceof final Throwable replyFailure) {
                        pending.push(replyFailure);
                    }
                }
            }
        });

        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Converts a string key to UTF-8 encoded bytes for Redis operations.
     * All Redis operations use binary-safe keys, so strings must be converted to bytes.
     * Unpaired UTF-16 surrogates are rejected rather than replaced with {@code '?'}, which would
     * cause distinct string keys to address the same Redis entry.
     *
     * <p>An override may reuse a buffer on the same thread. Commands snapshot the bytes before
     * executing any further hooks. Bulk reads invoke the override once per distinct key before
     * sending anything, so overrides can also validate keys.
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
     * The default encoder reserves the empty byte array for {@code null}. A serializer
     * that discards the entire payload for a non-null value fails before dispatch.
     * An override may reuse a buffer on the same thread. Writes take a snapshot before
     * passing the result to Jedis, whose callbacks can re-enter the encoder.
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
        return value == null ? N.EMPTY_BYTE_ARRAY : CacheKryo.requireNonEmptyPayload(CacheKryo.sharedParser().encode(value));
    }

    /**
     * Deserializes bytes to an object using Kryo.
     * Empty or {@code null} byte arrays are decoded as {@code null}.
     *
     * <p><b>Thread Safety:</b> Thread-safe; the {@link KryoParser} instance is shared and safe for concurrent use.
     *
     * <p>Read only data from a trusted, compatible writer. Kryo has no format tag. Foreign
     * bytes can fail to decode, produce an unrelated value, or trigger very large allocations.
     * Keep native Redis counters in a separate namespace. This method converts a missing class,
     * an attempt to instantiate an abstract class or a bare {@link IncompatibleClassChangeError}
     * into a Kryo exception. Other linkage errors, such as {@link NoSuchMethodError}, propagate.
     *
     * @param bytes the byte array to decode. May be {@code null} or empty.
     * @return the deserialized object, or {@code null} if the byte array is {@code null} or empty
     * @throws RuntimeException if deserialization fails (usually a {@code KryoException} for invalid
     *         or incompatible payloads)
     * @see #encode(Object)
     */
    @MayReturnNull
    protected T decode(final byte[] bytes) throws RuntimeException {
        return bytes == null || bytes.length == 0 ? null : CacheKryo.decode(CacheKryo.sharedParser(), bytes, "this client's Kryo encoding");
    }
}
