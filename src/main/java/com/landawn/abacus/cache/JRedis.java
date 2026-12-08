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
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.N;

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
 * <p><b>Serialization &amp; Counters:</b> Values are encoded with a shared {@code KryoParser} without
 * object-reference tracking (cyclic object graphs fail with {@code KryoException} or
 * {@link StackOverflowError}, and shared references are duplicated). Keys are UTF-8 encoded, rejecting
 * unpaired UTF-16 surrogates. Counter keys ({@code incr}/{@code decr}, which auto-initialize missing
 * keys to {@code 0} and allow negative results) store raw ASCII digits and must not be mixed with
 * {@code put}/{@code get} object keys; read counters back with {@code incr(key, 0)}.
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
 * Instances are intended to be long-lived and application-scoped; optionally call
 * {@link #disconnect()} once during application shutdown rather than around each cache use.
 *
 * <p><b>Connection pooling:</b> Each shard's {@link RedisClient} uses the default connection pool
 * configuration (Apache Commons Pool): at most 8 connections per shard, and a command that finds
 * all of them in use waits, with no time limit, until one is returned. Each shard's pool object
 * (and its idle-eviction task) is created eagerly during construction. Because no RESP protocol
 * version is configured, Jedis also probes each shard once while building its client: it borrows
 * one pooled connection (performing the protocol handshake) and returns it to the pool, so
 * constructing a {@code JRedis} contacts every server, one shard at a time. A failed probe is
 * ignored: an unreachable or unresponsive shard delays construction (by up to the connect timeout
 * plus the socket timeout) but does not fail it. Address
 * parsing (malformed {@code host:port}, invalid port) fails during construction with
 * {@link IllegalArgumentException}; an unresolvable hostname, however, does NOT fail construction:
 * its probe fails at once, without a connection attempt or a timeout, and, like an unreachable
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
    public JRedis(final String serverUrl) throws IllegalArgumentException, RuntimeException {
        this(serverUrl, DEFAULT_TIMEOUT);
    }

    /**
     * Creates a new JRedis instance with a specified timeout.
     * The server URL should contain comma- or whitespace-separated {@code host:port} pairs for one or
     * more Redis instances.
     * The timeout applies to both connection establishment and socket read operations on every
     * shard. Data is distributed across all specified Redis instances using client-side sharding.
     *
     * <p>The timeout bounds individual connection and socket read waits. It is not an end-to-end
     * deadline: waiting for a pooled connection (unbounded while all of the shard's connections are
     * in use) and serialization add time, and socket writes are not
     * bounded by a socket read timeout.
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
     * @param timeout the connection and socket timeout in milliseconds. Must be positive and must not exceed {@link Integer#MAX_VALUE} (since the underlying Jedis API accepts an {@code int} timeout).
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains no valid server addresses,
     *         or if {@code timeout} is not positive or exceeds {@link Integer#MAX_VALUE}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized (checked
     *         after {@code serverUrl} is found non-blank and before any shard client is built)
     * @throws RuntimeException if a shard's client pool cannot be constructed (the shard clients
     *         already built are closed first). Note that an unresolvable hostname does NOT fail
     *         construction: the failure surfaces on the first operation routed to that shard.
     * @see #JRedis(String)
     */
    public JRedis(final String serverUrl, final long timeout) throws IllegalArgumentException, RuntimeException {
        super(serverUrl);

        final JedisClientConfig clientConfig = buildClientConfig(timeout);
        final List<InetSocketAddress> addressList = resolveServerAddresses(serverUrl);

        final List<RedisClient> shardClients = new ArrayList<>(addressList.size());

        try {
            for (final InetSocketAddress addr : addressList) {
                // Use getHostString() (returns the literal host or IP) instead of getHostName(), which
                // performs a reverse DNS lookup. Reverse DNS can block startup, fail if no PTR record
                // exists, or substitute a hostname that Jedis would then resolve again. Shard routing
                // itself depends only on the cache-key bytes and the configured address order.
                shardClients.add(RedisClient.builder()
                        .hostAndPort(new HostAndPort(addr.getHostString(), addr.getPort()))
                        .clientConfig(clientConfig)
                        .poolConfig(buildPoolConfig())
                        .build());
            }
        } catch (final RuntimeException | Error e) {
            // Closing a pool can clear the interrupt status (see AbstractJedisCacheClient.disconnect()),
            // so note a status the caller set before the cleanup clears it.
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
                    // Throwable.addSuppressed rejects self-suppression. It is unusual but legal for
                    // two collaborators to throw the same reusable exception/error instance; never
                    // let that edge case replace the construction failure with IllegalArgumentException.
                    if (suppressed != e) {
                        e.addSuppressed(suppressed);
                    }
                }
            }

            // Re-assert the interrupt only after the cleanup, which could clear it again: the status
            // the caller had set, or the one Jedis consumed while building the failing shard.
            if (interrupted) {
                Thread.currentThread().interrupt();
            } else if (e instanceof final RuntimeException re) {
                restoreInterruptIfConsumed(re);
            }

            throw e;
        }

        clients = shardClients;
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

        return Math.floorMod(crc.getValue(), shardCount);
    }

    /**
     * Reads the keys with Redis {@code MGET}, which every standalone shard answers in key order. The
     * keys are grouped by the client {@link #clientFor(byte[])} routes them to, exactly as single-key
     * reads and writes are routed, so a subclass's routing override applies to bulk reads too; each
     * group is read with one {@code MGET} per {@value #MGET_BATCH_SIZE} keys, so a very large bulk
     * read does not block a shard with one unbounded command. Every key is read with {@code MGET},
     * even a shard's only one: a key holding a non-string value (written by another application)
     * reads as a miss here, whereas {@link #get(String)} (Redis {@code GET}) fails with
     * {@code WRONGTYPE}.
     *
     * @param keyBytesByKey the private, validated snapshot mapping distinct keys to encoded key bytes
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

        final Map<String, T> result = HashMap.newHashMap(keyCount);

        if (clients.size() == 1 && getClass() == JRedis.class) {
            // One shard and no routing override: every key goes to the sole client, so skip grouping.
            fetchShardBulk(clients.get(0), new ArrayList<>(keyBytesByKey.entrySet()), result);
            return result;
        }

        // The grouping runs inside runCommand, like the single-key paths' clientFor calls, so a routing
        // override that fails with a Jedis exception carrying a consumed interrupt gets the caller's
        // interrupt flag restored.
        final Map<UnifiedJedis, List<Map.Entry<String, byte[]>>> byClient = runCommand(() -> groupByClient(keyBytesByKey));

        for (final Map.Entry<UnifiedJedis, List<Map.Entry<String, byte[]>>> group : byClient.entrySet()) {
            fetchShardBulk(group.getKey(), group.getValue(), result);
        }

        return result;
    }

    /** The most keys a single {@code MGET} carries; larger bulk reads are split into several. */
    static final int MGET_BATCH_SIZE = 1000;

    private Map<UnifiedJedis, List<Map.Entry<String, byte[]>>> groupByClient(final Map<String, byte[]> keyBytesByKey) {
        final Map<UnifiedJedis, List<Map.Entry<String, byte[]>>> byClient = new IdentityHashMap<>();

        for (final Map.Entry<String, byte[]> entry : keyBytesByKey.entrySet()) {
            byClient.computeIfAbsent(clientFor(entry.getValue()), _ -> new ArrayList<>()).add(entry);
        }

        return byClient;
    }

    /**
     * Reads one shard's keys with {@code MGET}, at most {@value #MGET_BATCH_SIZE} keys per command.
     * {@code MGET} is used even for a single key, so a key holding a non-string value always reads as
     * a miss, however many other requested keys share its shard (a one-key {@code GET} would fail
     * with {@code WRONGTYPE} instead).
     */
    private void fetchShardBulk(final UnifiedJedis shardClient, final List<Map.Entry<String, byte[]>> shardEntries, final Map<String, T> result) {
        final int size = shardEntries.size();

        for (int from = 0; from < size; from += MGET_BATCH_SIZE) {
            final int batchSize = Math.min(MGET_BATCH_SIZE, size - from);
            final byte[][] rawKeys = new byte[batchSize][];
            for (int i = 0; i < batchSize; i++) {
                rawKeys[i] = shardEntries.get(from + i).getValue();
            }

            final List<byte[]> rawValues = runCommand(() -> shardClient.mget(rawKeys));
            if (rawValues != null) {
                final int replyCount = Math.min(batchSize, rawValues.size());
                for (int i = 0; i < replyCount; i++) {
                    final T decoded = decode(rawValues.get(i));
                    if (decoded != null) {
                        result.put(shardEntries.get(from + i).getKey(), decoded);
                    }
                }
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
     * FLUSHALL on one shard fails, the remaining shards are still attempted. Every failure is logged
     * at WARN level with its shard index; the first failure is rethrown after all shards have been
     * processed, with additional failures attached to it as suppressed exceptions.
     *
     * <p><b>&#9888;&#65039; Destructive operation:</b> This operation affects ALL databases on each Redis instance, not just the one
     * being used by this client. If other applications share the same Redis instances, their data will
     * also be deleted.
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws RuntimeException if acquiring a shard connection or executing FLUSHALL fails; the first
     *         such exception is rethrown after all remaining shards have been attempted, with later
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
                shardClient.flushAll();
            } catch (final RuntimeException e) {
                // Re-assert an interrupt that the shard's pool consumed (see runCommand) before the
                // remaining shards are attempted.
                restoreInterruptIfConsumed(e);

                if (logger.isWarnEnabled()) {
                    // The log line is the only place the failing shard's INDEX is recorded; the
                    // exception itself is rethrown (or attached as suppressed) for programmatic use.
                    logger.warn("Redis flushAll() failure on shard index " + shardIndex + "; continuing with remaining shards", e);
                }

                if (firstException == null) {
                    firstException = e;
                } else if (e != firstException) {
                    firstException.addSuppressed(e);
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
