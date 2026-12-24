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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.zip.CRC32;

import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.N;

import redis.clients.jedis.Connection;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.UnifiedJedis;

/**
 * A Redis-based distributed cache client implementation using Jedis with client-side sharding.
 * This class provides a distributed caching solution that connects to one or more <b>standalone</b>
 * Redis instances for horizontal scaling and data distribution. Objects are serialized using Kryo for
 * efficient storage and retrieval. For a <b>Redis Cluster</b> deployment (where the servers cooperate
 * and shard by hash slot), use {@link JRedisCluster} instead.
 *
 * <p><b>Key Features:</b>
 * <ul>
 *   <li>Client-side sharding across multiple standalone Redis instances for horizontal scaling</li>
 *   <li>A thread-safe {@link RedisClient} (with its own internal connection pool) per shard</li>
 *   <li>Per-shard {@code MGET} batching (at most 1000 keys per command) for {@link #getBulk} requests (a key holding a non-string
 *       value, written by another application, reads as a miss there, while {@link #get} fails
 *       with Redis's {@code WRONGTYPE} error)</li>
 *   <li>Efficient object serialization using Kryo parser ({@code null} values stored as empty byte arrays)</li>
 *   <li>Atomic operations for counters ({@code incr}/{@code decr})</li>
 *   <li>Millisecond-precision TTL support via {@code SET ... PX}</li>
 * </ul>
 *
 * <p><b>Serialization and counters.</b> Values use Kryo without reference tracking. Cache acyclic
 * graphs only. The default parser preserves nanosecond timestamps and supports {@link java.util.UUID}
 * without opening {@code java.util} to reflection. It preserves the offset of a
 * {@link java.time.ZonedDateTime} during a clock overlap and reads the previous default formats.
 * It honors global UUID registrations and custom timestamp and {@code ZonedDateTime} serializers. Complete the
 * same global registrations on each node before using any default cache codec and keep them
 * stable for as long as cached data can be read.
 * Upgrade all readers before writing UUIDs, sub-millisecond timestamps or the later occurrence
 * of a repeated local time, or use a fresh prefix. If a global registration takes the built-in
 * {@code ZonedDateTime} ID, older readers can reject any new {@code ZonedDateTime} value.
 * The cache assigns a free ID in that case, leaving the application's registration intact.
 * Counters use decimal strings and need separate keys from serialized objects.
 * {@code incr(key, 0)} reads a counter and creates it without expiration if missing.
 *
 * <p><b>Sharding:</b> Each distinct {@code host:port} gets its own {@link RedisClient}. Repeating
 * an endpoint with the same host text (case-sensitive) and port gives it more routing positions
 * while sharing its pool. A key is routed by hashing its UTF-8 bytes with CRC-32 modulo the number
 * of positions, so a given key always maps to the same shard within a fixed topology.
 * The mapping is purely client-side: the standalone Redis servers do not coordinate with each other.
 * Changing the number or order of servers changes the mapping for many keys. Existing data is not
 * migrated or invalidated: changing the topology can produce misses or expose stale entries left
 * on a newly selected shard. All clients sharing this cache must use the same ordered server list.
 * With a single server there is exactly one shard and no hashing is performed.
 *
 * <p><b>Thread Safety &amp; Interruption:</b> This client is thread-safe. Each shard is backed by a
 * {@link RedisClient}, which maintains its own internal connection pool and transparently borrows and
 * returns a connection for each command, so the client may be freely shared across threads. If Jedis
 * consumes the calling thread's interrupt status during a pool wait, this client restores the interrupt
 * flag before propagating the exception, and {@link #disconnect()} keeps a status that was set when it
 * was called although closing the shard pools can clear it.
 * Share one client and call {@link #disconnect()} at application shutdown. Disconnect rejects
 * new commands immediately. If a command is in flight, the last command closes the pools.
 *
 * <p><b>Default connection pooling.</b> The URL and timeout constructors use up to 8 connections
 * per distinct endpoint. When all are in use, the pool waits up to the configured timeout
 * for a returned connection. The other constructors use the supplied pools or pool configuration.
 * Each default pool and its idle-eviction task are created eagerly. Because no RESP protocol
 * version is configured, Jedis also probes each shard once while building its client: it borrows
 * one pooled connection (performing the protocol handshake) and returns it to the pool, so
 * constructing a {@code JRedis} contacts every server, one shard at a time. A failed probe is
 * ignored. An unreachable or unresponsive shard can delay construction without failing it.
 * DNS resolution, separate connection attempts for each resolved address, and multiple socket
 * reads during the handshake can together take longer than the configured timeout. Address
 * parsing (malformed {@code host:port}, invalid port) fails during construction with
 * {@link IllegalArgumentException}; an unresolvable hostname, however, does NOT fail construction:
 * its probe fails after name resolution, without a connection attempt, and, like an unreachable
 * server, it surfaces on the first operation routed to that shard.
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // Create cache client with multiple Redis instances
 * JRedis<User> cache = new JRedis<>("localhost:6379,localhost:6380");
 *
 * // Store and retrieve objects
 * User user = new User("John", "john@example.com");
 * cache.put("user:123", user, 3600000);   // Cache for 1 hour
 * User cached = cache.get("user:123");
 *
 * // Use atomic counters
 * long pageViews = cache.incr("page:views");
 *
 * // At application shutdown, after the final operation
 * cache.disconnect();
 * }</pre>
 *
 * @param <T> the type of objects to be cached
 * @see AbstractDistributedCacheClient
 * @see JRedisCluster
 * @see RedisClient
 */
public class JRedis<T> extends AbstractJedisCacheClient<T> {

    private static final Logger logger = LoggerFactory.getLogger(JRedis.class);

    // Release both the pools and the optional weighted routing table when the last command exits.
    private volatile Shards shards;

    /**
     * Creates a new JRedis instance with the default timeout.
     * The server URL should contain comma- or whitespace-separated {@code host:port} pairs for one or
     * more Redis instances.
     * Data is distributed across all specified Redis instances using client-side sharding for
     * horizontal scaling.
     *
     * <p>Each Redis instance becomes a shard backed by its own connection pool. When storing or
     * retrieving data, the owning shard is determined by hashing the key with CRC-32 modulo the number
     * of configured addresses, including repeated addresses.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Pass "localhost:6379" alone for one Redis instance.
     * String servers = "localhost:6379,localhost:6380,localhost:6381";
     * JRedis<User> cache = new JRedis<>(servers);
     * try {
     *     cache.serverUrl();                         // returns the original server list
     *     cache.put("user:123", user, 3_600_000);    // stores the value on one shard for an hour
     * } finally {
     *     cache.disconnect();                        // closes all three connection pools
     * }
     * }</pre>
     *
     * @param serverUrl the Redis server URL(s) as comma- or whitespace-separated {@code host:port} pairs. Must not be {@code null}, empty, or blank.
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains an invalid server address
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized (checked
     *         before any shard client is built)
     * @throws RuntimeException if a shard's client pool cannot be constructed (the shard clients
     *         already built are closed first). Note that an unresolvable hostname does NOT fail
     *         construction: the failure surfaces on the first operation routed to that shard.
     * @see #JRedis(String, long)
     */
    public JRedis(final String serverUrl) throws IllegalArgumentException, IllegalStateException, RuntimeException {
        this(serverUrl, DEFAULT_TIMEOUT);
    }

    /**
     * Creates a new JRedis instance with a specified timeout.
     * The server URL should contain comma- or whitespace-separated {@code host:port} pairs for one or
     * more Redis instances.
     * The timeout applies to pool waits, connection establishment and socket reads on every
     * shard. Data is distributed across all specified Redis instances using client-side sharding.
     * Repeated endpoints with the same case-sensitive host and port share one connection
     * pool and retain one routing position per occurrence.
     *
     * <p>Each wait has its own timeout. The waits can add up, and the socket read timeout
     * does not cover serialization or socket writes.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Cache with 5 second timeout
     * JRedis<Data> cache = new JRedis<>("redis1:6379,redis2:6379", 5000);   // timeout in milliseconds
     * String url = cache.serverUrl();                                       // returns "redis1:6379,redis2:6379"
     *
     * // Use the cache
     * Data data = new Data("value");
     * cache.put("key", data, 7200000);                                      // Cache for 2 hours; returns true
     * Data retrieved = cache.get("key");                                    // the cached Data, or null
     *
     * // Negative: a non-positive timeout is rejected (checkArgPositive)
     * JRedis<Data> zero = new JRedis<>("localhost:6379", 0);              // throws IllegalArgumentException
     *
     * // Negative: a timeout above Integer.MAX_VALUE ms cannot fit the int Jedis API
     * JRedis<Data> tooBig = new JRedis<>("localhost:6379", Integer.MAX_VALUE + 1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param serverUrl the Redis server URL(s) as comma- or whitespace-separated {@code host:port} pairs. Must not be {@code null}, empty, or blank.
     * @param timeout the pool wait, connection and socket read timeout in milliseconds, from 1 to {@link Integer#MAX_VALUE}
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains an invalid server address,
     *         or if {@code timeout} is not positive or exceeds {@link Integer#MAX_VALUE}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized (checked
     *         after {@code timeout} and non-blank {@code serverUrl} validation, before server addresses are parsed or any shard client is built)
     * @throws RuntimeException if a shard's client pool cannot be constructed (the shard clients
     *         already built are closed first). Note that an unresolvable hostname does NOT fail
     *         construction: the failure surfaces on the first operation routed to that shard.
     * @see #JRedis(String)
     */
    public JRedis(final String serverUrl, final long timeout) throws IllegalArgumentException, IllegalStateException, RuntimeException {
        this(serverUrl, buildClientConfig(timeout), buildPoolConfig(timeout));
    }

    /**
     * Creates a new {@code JRedis} instance with custom Jedis client and connection-pool configurations.
     * Use this constructor when authentication (password/ACL), TLS/SSL, non-default database selection,
     * client naming, or custom pool sizing is required.
     * Repeated endpoints with the same case-sensitive host and port share one connection
     * pool and retain one routing position per occurrence.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * GenericObjectPoolConfig<Connection> pools = new GenericObjectPoolConfig<>();
     * pools.setMaxTotal(8);   // limits each pool to eight connections
     * pools.setMaxWait(Duration.ofSeconds(1));   // the default waits forever for a free connection
     * JRedis<String> cache = new JRedis<>(servers, clientConfig, pools);
     * try {
     *     cache.get("theme");   // borrows a connection from the owning shard
     * } finally {
     *     cache.disconnect();   // closes the pools
     * }
     * }</pre>
     *
     * @param serverUrl the Redis server URL(s) as comma- or whitespace-separated {@code host:port} pairs;
     *                  must not be {@code null}, empty, or blank
     * @param clientConfig the Jedis client configuration (timeouts, credentials, TLS, database, etc.); must not be {@code null}
     * @param poolConfig the commons-pool2 configuration applied to each shard's connection pool; must not be {@code null}.
     *                   When exhausted, the pool fails immediately if {@code blockWhenExhausted} is {@code false}.
     *                   Otherwise it waits up to {@code maxWait}, indefinitely for a negative duration (the pool default)
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or invalid,
     *         or if {@code clientConfig} or {@code poolConfig} is {@code null}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized
     * @throws RuntimeException if a shard's client pool cannot be constructed (any already-built shard clients are closed first)
     * @see #JRedis(String, long)
     * @see #JRedis(String, List)
     */
    public JRedis(final String serverUrl, final JedisClientConfig clientConfig, final GenericObjectPoolConfig<Connection> poolConfig)
            throws IllegalArgumentException, IllegalStateException, RuntimeException {
        super(serverUrl);

        N.checkArgNotNull(clientConfig, cs.clientConfig);
        N.checkArgNotNull(poolConfig, cs.poolConfig);
        final List<InetSocketAddress> addressList = resolveServerAddresses(serverUrl);

        final ArrayList<HostAndPort> endpoints = new ArrayList<>(addressList.size());
        for (final InetSocketAddress addr : addressList) {
            // HostAndPort compares the exact host text, preserving case-sensitive IPv6 zone IDs.
            // getHostString() avoids reverse DNS lookups.
            endpoints.add(new HostAndPort(addr.getHostString(), addr.getPort()));
        }
        final int[] shardIndices = endpoints.size() > 1 ? compactShards(endpoints, HashMap.newHashMap(endpoints.size())) : null;
        final List<RedisClient> shardClients = new ArrayList<>(endpoints.size());

        try {
            for (final HostAndPort endpoint : endpoints) {
                shardClients.add(runCommand(() -> RedisClient.builder().hostAndPort(endpoint).clientConfig(clientConfig).poolConfig(poolConfig).build()));
            }
            shards = new Shards(shardClients, shardIndices);
        } catch (final Throwable e) {
            // Closing a pool can clear the interrupt status (see AbstractJedisCacheClient.disconnect()),
            // so capture it before cleanup (runCommand already restored any consumed interrupt).
            boolean interrupted = e instanceof InterruptedException || Thread.currentThread().isInterrupted();

            // If a later shard's construction fails, close the already-built ones: each owns a
            // connection pool (holding the construction probe's idle connection) and a scheduled
            // evictor task that would otherwise linger until garbage collection, with no reference
            // left to close them.
            for (final RedisClient built : shardClients) {
                try {
                    built.close();
                } catch (final Throwable suppressed) {
                    if (suppressed instanceof final Exception cleanupFailure) {
                        restoreInterruptIfConsumed(cleanupFailure);
                    }
                    CacheCleanup.suppressOnce(e, suppressed);
                }
                // A later pool can consume an interrupt that arrived while this one closed.
                interrupted |= Thread.currentThread().isInterrupted();
            }

            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }

            throw e;
        }
    }

    /**
     * Creates a {@code JRedis} around caller-supplied, pre-built {@link RedisClient} shard instances.
     * This instance takes ownership of {@code clients} and closes each shard on {@link #disconnect()};
     * if this constructor throws, the caller retains ownership and must close them.
     * Repeating the same client instance gives it additional routing positions. Bulk reads,
     * {@link #flushAll()} and {@link #disconnect()} still operate on each distinct instance once
     * (subject to the batch size for bulk reads).
     *
     * <p>Failures from supplied clients are propagated by reference. Reusing an exception
     * across calls also reuses its suppressed failures. In particular, a previous shard's
     * interrupted pool wait can then appear to belong to a later command and set that
     * caller's interrupt status. A fresh exception per failed operation avoids this ambiguity.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * JRedis<String> cache = new JRedis<>("orders", List.of(east, east, west));
     * try {
     *     cache.serverUrl();    // returns "orders" regardless of the clients' addresses
     * } finally {
     *     cache.disconnect();   // closes east once and west once
     * }
     * }</pre>
     *
     * @param serverUrl the server URL(s) to report via {@link #serverUrl()}; must not be {@code null}, empty, or blank
     * @param clients the ordered list of pre-built shard clients; must not be {@code null}, empty, or contain {@code null} elements
     * @throws IllegalArgumentException if {@code serverUrl} is blank or {@code clients} is {@code null}, empty, or contains {@code null}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized
     */
    public JRedis(final String serverUrl, final List<RedisClient> clients) throws IllegalArgumentException, IllegalStateException {
        super(serverUrl);

        N.checkArgNotNull(clients, cs.clients);
        // Validate the actual snapshot. A concurrent list can become empty between a
        // separate size check and iteration, leaving no shard for the modulo calculation.
        final ArrayList<RedisClient> copy = new ArrayList<>(clients.size());
        for (final RedisClient client : clients) {
            if (client == null) {
                throw new IllegalArgumentException("'clients' cannot contain a null element at index: " + copy.size());
            }
            copy.add(client);
        }
        N.checkArgNotEmpty(copy, cs.clients);

        final int[] shardIndices = copy.size() > 1 ? compactShards(copy, new IdentityHashMap<>(copy.size())) : null;
        shards = new Shards(copy, shardIndices);
    }

    private static <S> int[] compactShards(final ArrayList<S> slots, final Map<S, Integer> indices) {
        // Keep routing weights without sending a second destructive FLUSHALL to a client
        // that has already acknowledged the first one. A write can arrive between calls.
        for (final S shard : slots) {
            indices.putIfAbsent(shard, indices.size());
        }
        if (indices.size() == slots.size()) {
            return null;
        }

        final int[] routing = indices.size() == 1 ? null : new int[slots.size()];
        if (routing != null) {
            for (int i = 0; i < slots.size(); i++) {
                final S shard = slots.get(i);
                routing[i] = indices.get(shard);
                // First-occurrence order guarantees that the destination never exceeds i.
                slots.set(routing[i], shard);
            }
        }
        slots.subList(indices.size(), slots.size()).clear();
        slots.trimToSize();
        return routing;
    }

    /**
     * Selects the pooled client for the shard that owns the given key.
     * With a single shard this is always the sole client (no hashing). With multiple shards the key's
     * UTF-8 bytes are hashed with CRC-32 modulo the number of routing positions, giving a deterministic, process-stable
     * mapping (CRC-32 does not depend on JVM identity hashing or locale).
     *
     * @param keyBytes the UTF-8 encoded key bytes; must not be {@code null}
     * @return the {@link RedisClient} for the shard that owns the key, never {@code null}
     * @throws IllegalArgumentException if {@code keyBytes} is {@code null}
     * @throws IllegalStateException if pool closure has begun
     */
    @Override
    protected RedisClient clientFor(final byte[] keyBytes) throws IllegalArgumentException {
        N.checkArgNotNull(keyBytes, cs.keyBytes);
        final Shards current = requireConnected(shards);
        return current.clients.size() == 1 ? current.clients.getFirst() : current.clients.get(current.indexFor(keyBytes, new CRC32()));
    }

    /** Distinct clients in first-occurrence order and the mapping for repeated positions, if any. */
    private record Shards(List<RedisClient> clients, int[] indices) {
        int indexFor(final byte[] keyBytes, final CRC32 crc) {
            crc.reset();
            crc.update(keyBytes);
            // CRC32.getValue() is unsigned 32-bit, so the remainder is non-negative.
            return indices == null ? (int) (crc.getValue() % clients.size()) : indices[(int) (crc.getValue() % indices.length)];
        }
    }

    /**
     * Reads the keys with Redis {@code MGET}, which every standalone shard answers in key order. The
     * keys are grouped by the client {@link #clientFor(byte[])} routes them to, exactly as single-key
     * reads and writes are routed, so a subclass's routing override applies to bulk reads too; each
     * group is read with one {@code MGET} per {@value #MGET_BATCH_SIZE} keys, so a very large bulk
     * read does not block a shard with one unbounded command. Every key is read with {@code MGET},
     * even a shard's only one: a key holding a non-string value (written by another application)
     * reads as a miss here, whereas {@link #get(String)} (Redis {@code GET}) fails with
     * {@code WRONGTYPE}. Each batch must contain exactly one reply per requested key, including
     * misses. The reply count is checked before decoding any value from that batch.
     *
     * @param keyBytesByKey the private, validated snapshot mapping keys to encoded bytes or the deferred marker
     * @return the found non-null values, indexed by key
     * @throws RuntimeException if routing a key, acquiring a Redis connection, or executing
     *         {@code MGET} fails, Redis rejects the command, or a returned payload cannot be decoded
     *         by the configured Kryo serializers
     */
    @Override
    Map<String, T> fetchBulk(final Map<String, byte[]> keyBytesByKey) throws RuntimeException {
        final int keyCount = keyBytesByKey.size();
        if (keyCount == 0) {
            return new HashMap<>();
        }

        // Size the result conservatively because a very large request can have few hits.
        final Map<String, T> result = HashMap.newHashMap(Math.min(keyCount, MGET_BATCH_SIZE));
        final Shards current = requireConnected(shards);
        final List<RedisClient> clients = current.clients;
        final int shardCount = clients.size();
        if (usesBuiltInEncoding()) {
            if (shardCount == 1) {
                // Two independent cursors over our stable insertion-ordered snapshot avoid a
                // second list of names and an extra copy of each batch's byte-array references.
                final var entries = keyBytesByKey.entrySet().iterator();
                final Iterator<String> names = keyBytesByKey.keySet().iterator();
                final RedisClient soleClient = clients.getFirst();
                for (int remaining = keyCount; remaining > 0;) {
                    assertNotShutdown();
                    final byte[][] encoded = new byte[Math.min(remaining, MGET_BATCH_SIZE)][];
                    for (int i = 0; i < encoded.length; i++) {
                        encoded[i] = bulkKeyBytes(entries.next());
                    }
                    readBatch(soleClient, encoded, names, result);
                    remaining -= encoded.length;
                }
                return result;
            }

            // Built-in multi-shard fast path: reuse one CRC32 across all keys and index batches
            // directly by shard without IdentityHashMap hashing or non-deterministic flush order.
            final MgetBatch[] shardBatches = new MgetBatch[shardCount];
            final int expectedKeys = Math.ceilDiv(keyCount, shardCount);
            final CRC32 crc = new CRC32();

            for (final Map.Entry<String, byte[]> entry : keyBytesByKey.entrySet()) {
                final byte[] bytes = bulkKeyBytes(entry);
                final int shard = current.indexFor(bytes, crc);
                MgetBatch batch = shardBatches[shard];
                if (batch == null) {
                    batch = new MgetBatch(clients.get(shard), expectedKeys);
                    shardBatches[shard] = batch;
                }
                batch.add(this, entry.getKey(), bytes, result);
            }

            for (final MgetBatch batch : shardBatches) {
                if (batch != null) {
                    batch.flush(this, result);
                }
            }
            return result;
        }

        // All keys have already been validated. Route each UTF-8 buffer once and release full
        // batches immediately, keeping at most one partial batch per shard. A routing override
        // can return a different client from any of the configured pools, so group by identity.
        final Map<UnifiedJedis, MgetBatch> batches = new IdentityHashMap<>(Math.min(shardCount, keyCount));
        // A custom router may return thousands of clients even with one configured shard.
        // In that case size each new batch for one key and grow it only as needed.
        final Function<UnifiedJedis, MgetBatch> newBatch = client -> new MgetBatch(client, 1);

        for (final Map.Entry<String, byte[]> entry : keyBytesByKey.entrySet()) {
            final byte[] bytes = bulkKeyBytes(entry);
            batches.computeIfAbsent(route(bytes), newBatch).add(this, entry.getKey(), bytes, result);
        }

        for (final MgetBatch batch : batches.values()) {
            batch.flush(this, result);
        }
        return result;
    }

    /** The most keys a single {@code MGET} carries. */
    static final int MGET_BATCH_SIZE = 1000;

    /** Names match replies by position, including nil replies for missing keys. */
    private static final class MgetBatch {
        private final UnifiedJedis client;
        private String[] keys;
        private byte[][] encoded;
        private int count;

        MgetBatch(final UnifiedJedis client, final int expectedKeys) {
            this.client = client;
            final int capacity = Math.max(1, Math.min(expectedKeys, MGET_BATCH_SIZE));
            keys = new String[capacity];
            encoded = new byte[capacity][];
        }

        <T> void add(final JRedis<T> owner, final String key, final byte[] bytes, final Map<String, T> result) {
            if (encoded == null) {
                encoded = new byte[keys.length][];
            } else if (count == keys.length) {
                final int newCapacity = Math.min(MGET_BATCH_SIZE, Math.max(count + 1, count + (count >> 1)));
                keys = Arrays.copyOf(keys, newCapacity);
                encoded = Arrays.copyOf(encoded, newCapacity);
            }
            keys[count] = key;
            encoded[count] = bytes;
            count++;
            if (count == MGET_BATCH_SIZE) {
                flush(owner, result);
            }
        }

        <T> void flush(final JRedis<T> owner, final Map<String, T> result) {
            if (count == 0) {
                return;
            }

            final int batchSize = count;
            // Hand off exact-size arrays directly. Never reuse an array passed to Jedis.
            final byte[][] payload = batchSize == encoded.length ? encoded : Arrays.copyOf(encoded, batchSize);
            encoded = null;
            owner.readBatch(client, payload, Arrays.asList(keys).iterator(), result);
            Arrays.fill(keys, 0, batchSize, null);
            count = 0;
        }
    }

    /**
     * Removes all keys from all connected standalone Redis instances.
     * This is a destructive operation that affects all data across all shards and all databases
     * within each Redis instance. Use with extreme caution in production environments.
     *
     * <p><b>Redis-specific behavior:</b> This operation issues the Redis FLUSHALL command on each
     * shard. It removes all keys from all databases (not just the currently selected database). If a
     * FLUSHALL on one shard fails, the remaining shards are still attempted while the client
     * is open. A concurrent disconnect stops further dispatch. Already issued commands can
     * still take effect. The first runtime exception is rethrown with each distinct later
     * exception suppressed once. An {@link Error} stops the remaining dispatches immediately.
     *
     * <p><b>&#9888;&#65039; Destructive operation:</b> This operation affects ALL databases on each Redis instance, not just the one
     * being used by this client. If other applications share the same Redis instances, their data will
     * also be deleted.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Use only dedicated test shards.
     * testClient.flushAll();   // flushes every database on each shard
     * }</pre>
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws RuntimeException if acquiring a shard connection or executing FLUSHALL fails, or if
     *         a shard fails to acknowledge the flush with {@code OK}. The first
     *         such exception is rethrown after all reachable shards have been attempted, with later
     *         failures attached as suppressed exceptions
     * @throws Error if a shard command or a deferred pool close raises an error, with any
     *         earlier shard failures retained on it
     * @see #disconnect()
     */
    @Override
    public void flushAll() throws IllegalStateException, RuntimeException {
        assertNotShutdown();

        final List<RedisClient> clients = requireConnected(shards).clients;
        RuntimeException firstException = null;

        for (int shardIndex = 0; shardIndex < clients.size(); shardIndex++) {
            final RedisClient shardClient = clients.get(shardIndex);

            try {
                checkFlushReply(dispatch(shardClient::flushAll));
            } catch (final RuntimeException e) {
                if (firstException == null) {
                    firstException = e;
                } else {
                    CacheCleanup.suppressOnce(firstException, e);
                }

                // Once admission closes, each remaining dispatch would repeat the same
                // local refusal without contacting a shard. Keep the first failure intact.
                final boolean disconnected = isDisconnected();
                if (!(disconnected && e instanceof IllegalStateException)) {
                    warnOnFailure(logger, "Redis flushAll() failure on shard index " + shardIndex, e);
                }
                if (disconnected) {
                    break;
                }
            } catch (final Error fatal) {
                // The last command may also close all pools for a concurrent disconnect.
                // A fatal failure takes precedence, but earlier shards may already have failed.
                if (firstException != null) {
                    CacheCleanup.suppressOnce(fatal, firstException);
                }
                throw fatal;
            }
        }

        if (firstException != null) {
            throw firstException;
        }
    }

    /**
     * Closes every shard's {@link RedisClient}, shutting down its connection pool. Best-effort: a
     * failure closing one shard is logged at WARN level and does not prevent the remaining shards from
     * being closed. An {@link Error} thrown by a close is rethrown only after every shard has been
     * attempted (later distinct {@code Error}s attached as suppressed; runtime exceptions are logged)
     * — aborting on the first shard would leave the
     * remaining pools permanently unclosable, because {@code disconnect()} marks the client shut down
     * even on failure. Reuse of the same {@code Error} instance by multiple clients is tolerated
     * without attempting illegal self-suppression. Invoked once by the idempotent
     * {@link #disconnect()} template. Subsequent calls after the shards are detached have no effect.
     * (Jedis 8's {@code UnifiedJedis.close()} itself swallows every
     * {@link Exception} raised while closing its pool, so normally only an {@link Error} escapes it.)
     *
     * @throws Error if closing a shard raises an error; all shards are attempted before the first
     *         error is rethrown, with later distinct errors attached as suppressed exceptions
     */
    @Override
    protected void closeClients() throws Error {
        final Shards current = shards;
        if (current == null) {
            return;
        }
        shards = null;
        final List<RedisClient> clients = current.clients;
        Error firstError = null;
        boolean interrupted = false;

        for (int shardIndex = 0; shardIndex < clients.size(); shardIndex++) {
            try {
                closeClient(clients.get(shardIndex), logger, "Failed to close Redis client for shard index " + shardIndex + " during disconnect()");
            } catch (final Error e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    CacheCleanup.suppressOnce(firstError, e);
                }
            }
            // The next pool may consume an interrupt reported by this one.
            interrupted |= Thread.currentThread().isInterrupted();
        }

        if (interrupted && !Thread.currentThread().isInterrupted()) {
            Thread.currentThread().interrupt();
        }
        if (firstError != null) {
            throw firstError;
        }
    }
}
