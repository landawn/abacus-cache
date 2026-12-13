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
import redis.clients.jedis.exceptions.JedisException;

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
 * without opening {@code java.util} to reflection. The parser reads the previous default formats.
 * It honors existing global UUID registrations and custom timestamp serializers. Complete the
 * same global registrations on each node before using any default cache codec and keep them
 * stable for as long as cached data can be read.
 * Upgrade all readers before writing UUIDs or sub-millisecond timestamps, or use a fresh prefix.
 * Counters use decimal strings and need separate keys from serialized objects.
 * {@code incr(key, 0)} reads a counter and creates it without expiration if missing.
 *
 * <p><b>Sharding:</b> Each configured {@code host:port} becomes an independent shard backed by its
 * own {@link RedisClient}. A key is routed to a shard by hashing its UTF-8 bytes with CRC-32
 * modulo the number of shards, so a given key always maps to the same shard within a fixed topology.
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
 * <p><b>Connection pooling:</b> Each shard's {@link RedisClient} uses up to 8 connections.
 * When all are in use, the pool waits up to the configured timeout for a returned connection.
 * Each shard's pool object
 * (and its idle-eviction task) is created eagerly during construction. Because no RESP protocol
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
 * // Retain and share the client; optionally disconnect it during application shutdown.
 * }</pre>
 *
 * @param <T> the type of objects to be cached
 * @see AbstractDistributedCacheClient
 * @see JRedisCluster
 * @see RedisClient
 */
public class JRedis<T> extends AbstractJedisCacheClient<T> {

    private static final Logger logger = LoggerFactory.getLogger(JRedis.class);

    /** One internally-pooled client per shard, in the order the addresses were supplied. Never empty. */
    private final List<RedisClient> clients;

    /**
     * Creates a new JRedis instance with the default timeout.
     * The server URL should contain comma- or whitespace-separated {@code host:port} pairs for one or
     * more Redis instances.
     * Data is distributed across all specified Redis instances using client-side sharding for
     * horizontal scaling.
     *
     * <p>Each Redis instance becomes a shard backed by its own connection pool. When storing or
     * retrieving data, the owning shard is determined by hashing the key with CRC-32 modulo the shard
     * count, ensuring a stable distribution of keys across all servers.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Single Redis instance
     * JRedis<User> cache = new JRedis<>("localhost:6379");           // uses DEFAULT_TIMEOUT
     * String url = cache.serverUrl();                                // returns "localhost:6379" (preserved verbatim)
     *
     * // Multiple Redis instances for sharding
     * JRedis<User> sharded = new JRedis<>("localhost:6379,localhost:6380,localhost:6381");
     *
     * // Use the cache
     * User user = new User("Alice", "alice@example.com");
     * cache.put("user:123", user, 3600000);                         // returns true on success
     * // Retain and share cache/sharded; optionally disconnect them during application shutdown.
     *
     * // Negative: null serverUrl is rejected up-front
     * JRedis<User> bad = new JRedis<>((String) null);               // throws IllegalArgumentException
     *
     * // Negative: blank serverUrl is rejected (checkArgNotBlank)
     * JRedis<User> blank = new JRedis<>("   ");                     // throws IllegalArgumentException
     * }</pre>
     *
     * @param serverUrl the Redis server URL(s) as comma- or whitespace-separated {@code host:port} pairs. Must not be {@code null}, empty, or blank.
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains no valid server addresses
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
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains no valid server addresses,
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
     *
     * @param serverUrl the Redis server URL(s) as comma- or whitespace-separated {@code host:port} pairs;
     *                  must not be {@code null}, empty, or blank
     * @param clientConfig the Jedis client configuration (timeouts, credentials, TLS, database, etc.); must not be {@code null}
     * @param poolConfig the commons-pool2 configuration applied to each shard's connection pool; must not be {@code null}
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

        final List<RedisClient> shardClients = new ArrayList<>(addressList.size());

        try {
            for (final InetSocketAddress addr : addressList) {
                // Use getHostString() (returns the literal host or IP) instead of getHostName(), which
                // performs a reverse DNS lookup.
                shardClients.add(runCommand(() -> RedisClient.builder()
                        .hostAndPort(new HostAndPort(addr.getHostString(), addr.getPort()))
                        .clientConfig(clientConfig)
                        .poolConfig(poolConfig)
                        .build()));
            }
        } catch (final RuntimeException | Error e) {
            // Closing a pool can clear the interrupt status (see AbstractJedisCacheClient.disconnect()),
            // so capture it before cleanup (runCommand already restored any consumed interrupt).
            final boolean interrupted = Thread.currentThread().isInterrupted();

            // If a later shard's construction fails, close the already-built ones: each owns a
            // connection pool (holding the construction probe's idle connection) and a scheduled
            // evictor task that would otherwise linger until garbage collection, with no reference
            // left to close them.
            for (final RedisClient built : shardClients) {
                try {
                    built.close();
                } catch (final RuntimeException | Error suppressed) {
                    // Attach any cleanup failure (including an Error) as suppressed so it neither masks
                    // the original construction failure nor aborts closing the remaining shards.
                    if (suppressed != e) {
                        e.addSuppressed(suppressed);
                    }
                }
            }

            if (interrupted) {
                Thread.currentThread().interrupt();
            }

            throw e;
        }

        clients = shardClients;
    }

    /**
     * Creates a {@code JRedis} around caller-supplied, pre-built {@link RedisClient} shard instances.
     * This instance takes ownership of {@code clients} and closes each shard on {@link #disconnect()};
     * if this constructor throws, the caller retains ownership and must close them.
     *
     * @param serverUrl the server URL(s) to report via {@link #serverUrl()}; must not be {@code null}, empty, or blank
     * @param clients the ordered list of pre-built shard clients; must not be {@code null}, empty, or contain {@code null} elements
     * @throws IllegalArgumentException if {@code serverUrl} is blank or {@code clients} is {@code null}, empty, or contains {@code null}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized
     */
    public JRedis(final String serverUrl, final List<RedisClient> clients) throws IllegalArgumentException, IllegalStateException {
        super(serverUrl);

        N.checkArgNotEmpty(clients, cs.clients);
        final List<RedisClient> copy = new ArrayList<>(clients.size());
        int index = 0;
        for (final RedisClient client : clients) {
            if (client == null) {
                throw new IllegalArgumentException("'clients' cannot contain a null element at index: " + index);
            }
            copy.add(client);
            index++;
        }

        this.clients = List.copyOf(copy);
    }

    /**
     * Selects the pooled client for the shard that owns the given key.
     * With a single shard this is always the sole client (no hashing). With multiple shards the key's
     * UTF-8 bytes are hashed with CRC-32 modulo the shard count, giving a deterministic, process-stable
     * mapping (CRC-32 does not depend on JVM identity hashing or locale).
     *
     * @param keyBytes the UTF-8 encoded key bytes; must not be {@code null}
     * @return the {@link RedisClient} for the shard that owns the key, never {@code null}
     * @throws IllegalArgumentException if {@code keyBytes} is {@code null}
     */
    @Override
    protected RedisClient clientFor(final byte[] keyBytes) throws IllegalArgumentException {
        return clients.get(shardIndexFor(keyBytes));
    }

    private int shardIndexFor(final byte[] keyBytes) {
        N.checkArgNotNull(keyBytes, cs.keyBytes);

        final int shardCount = clients.size();

        if (shardCount == 1) {
            return 0;
        }

        final CRC32 crc = new CRC32();
        crc.update(keyBytes);

        // CRC32.getValue() is unsigned 32-bit in [0, 2^32 - 1], so plain remainder is non-negative.
        return (int) (crc.getValue() % shardCount);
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
                crc.reset();
                crc.update(bytes);
                final int shard = (int) (crc.getValue() % shardCount);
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
            final byte[][] payload;
            if (batchSize == encoded.length) {
                // Hand off the exact-size array directly without copying, and drop our reference
                // so a subsequent batch never mutates an array previously passed to client.mget().
                payload = encoded;
                encoded = null;
            } else {
                payload = Arrays.copyOf(encoded, batchSize);
                Arrays.fill(encoded, 0, batchSize, null);
            }
            owner.readBatch(client, payload, keys, batchSize, result);
            Arrays.fill(keys, 0, batchSize, null);
            count = 0;
        }
    }

    private void readBatch(final UnifiedJedis client, final byte[][] encoded, final Iterator<String> names, final Map<String, T> result) {
        // Use MGET even for a single key so a non-string value consistently reads as a miss.
        final List<byte[]> values = dispatch(() -> client.mget(encoded));
        if (values == null || values.size() != encoded.length) {
            throw new JedisException("Expected " + encoded.length + " MGET results, received " + (values == null ? "null" : values.size()));
        }

        for (final byte[] bytes : values) {
            final String key = names.next(); // A nil result still occupies a position.
            final T decoded = decode(bytes);
            if (decoded != null) {
                result.put(key, decoded);
            }
        }
    }

    private void readBatch(final UnifiedJedis client, final byte[][] encoded, final String[] names, final int count, final Map<String, T> result) {
        final List<byte[]> values = dispatch(() -> client.mget(encoded));
        if (values == null || values.size() != count) {
            throw new JedisException("Expected " + count + " MGET results, received " + (values == null ? "null" : values.size()));
        }

        for (int i = 0; i < count; i++) {
            final T decoded = decode(values.get(i));
            if (decoded != null) {
                result.put(names[i], decoded);
            }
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
     * still take effect. The first failure is rethrown with later failures suppressed.
     *
     * <p><b>&#9888;&#65039; Destructive operation:</b> This operation affects ALL databases on each Redis instance, not just the one
     * being used by this client. If other applications share the same Redis instances, their data will
     * also be deleted.
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws RuntimeException if acquiring a shard connection or executing FLUSHALL fails, or if
     *         a shard fails to acknowledge the flush with {@code OK}. The first
     *         such exception is rethrown after all reachable shards have been attempted, with later
     *         failures attached as suppressed exceptions
     * @see #disconnect()
     */
    @Override
    public void flushAll() throws IllegalStateException, RuntimeException {
        assertNotShutdown();

        RuntimeException firstException = null;

        for (int shardIndex = 0; shardIndex < clients.size(); shardIndex++) {
            final RedisClient shardClient = clients.get(shardIndex);

            try {
                checkFlushReply(dispatch(shardClient::flushAll));
            } catch (final RuntimeException e) {
                if (firstException == null) {
                    firstException = e;
                } else if (e != firstException) {
                    firstException.addSuppressed(e);
                }

                // Once admission closes, each remaining dispatch would repeat the same
                // local refusal without contacting a shard. Keep the first failure intact.
                final boolean disconnected = isDisconnected();
                if (logger.isWarnEnabled() && !(disconnected && e instanceof IllegalStateException)) {
                    logger.warn("Redis flushAll() failure on shard index " + shardIndex, e);
                }
                if (disconnected) {
                    break;
                }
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
     * {@link #disconnect()} template. (Jedis 8's {@code UnifiedJedis.close()} itself swallows every
     * {@link Exception} raised while closing its pool, so normally only an {@link Error} escapes it.)
     *
     * @throws Error if closing a shard raises an error; all shards are attempted before the first
     *         error is rethrown, with later distinct errors attached as suppressed exceptions
     */
    @Override
    protected void closeClients() throws Error {
        Error firstError = null;

        for (int shardIndex = 0; shardIndex < clients.size(); shardIndex++) {
            @SuppressWarnings("resource")
            final RedisClient shardClient = clients.get(shardIndex);

            try {
                shardClient.close();
            } catch (final RuntimeException e) {
                if (logger.isWarnEnabled()) {
                    logger.warn("Failed to close Redis client for shard index " + shardIndex + " during disconnect(); continuing with remaining shards", e);
                }
            } catch (final Error e) {
                if (firstError == null) {
                    firstError = e;
                } else if (e != firstError) {
                    // addSuppressed forbids self-suppression. A shared/reused Error instance must
                    // not abort the cleanup loop and strand the remaining shard pools.
                    firstError.addSuppressed(e);
                }
            }
        }

        if (firstError != null) {
            throw firstError;
        }
    }
}
