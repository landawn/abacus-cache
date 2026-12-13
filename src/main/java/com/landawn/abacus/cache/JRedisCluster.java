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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.util.Charsets;
import com.landawn.abacus.util.N;

import redis.clients.jedis.Connection;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisClientConfig;
import redis.clients.jedis.RedisClusterClient;
import redis.clients.jedis.exceptions.JedisException;

/**
 * A Redis-based distributed cache client implementation backed by a <b>Redis Cluster</b>.
 * Unlike {@link JRedis} — which shards client-side across independent standalone servers — this class
 * targets a Redis Cluster, where the servers cooperate and shard data themselves by hash slot. A
 * single {@link RedisClusterClient} discovers the cluster topology from the supplied seed nodes and
 * uses it to send every command directly to the slot-owning node (following {@code MOVED}/{@code ASK}
 * redirects when its cached topology is stale). Objects are serialized using Kryo ({@code null}
 * values are stored as empty byte arrays; cyclic object graphs fail with {@code KryoException} or
 * {@link StackOverflowError}). For {@link java.util.UUID} and nanosecond timestamps use a
 * separate key namespace during upgrades, as described in {@link JRedis}.
 *
 * <p><b>Serialization &amp; Counters:</b> Keys are UTF-8 encoded, rejecting unpaired UTF-16 surrogates.
 * Counter keys ({@code incr}/{@code decr}, which auto-initialize missing keys to {@code 0} and allow
 * negative results) store raw ASCII digits and must not be mixed with {@code put}/{@code get} object
 * keys. Reading with {@code incr(key, 0)} creates a missing counter without an expiration.
 * Each counter command executes atomically on its primary. Jedis can retry after a connection
 * failure, so losing the response to an applied command can cause a single client call to
 * change the counter more than once.
 *
 * <p><b>When to use this vs {@link JRedis}:</b>
 * <ul>
 *   <li>{@link JRedis} — several <em>standalone</em> Redis servers that do not know about each other;
 *       this client distributes keys across them with client-side CRC-32 hashing.</li>
 *   <li>{@link JRedisCluster} — a single logical <em>Redis Cluster</em> (servers started in cluster
 *       mode); the cluster shards by hash slot and this client follows the cluster protocol. It will
 *       <b>not</b> work against standalone servers that are not in cluster mode.</li>
 * </ul>
 *
 * <p><b>Seed nodes:</b> the server URL is a comma- or whitespace-separated list of {@code host:port}
 * cluster nodes used only to bootstrap topology discovery; you need not list every node. The client
 * maintains the full slot-to-node map internally and refreshes it as the cluster changes.
 *
 * <p><b>Thread Safety &amp; Interruption:</b> This client is thread-safe. The single
 * {@link RedisClusterClient} maintains an internal connection pool per node and transparently borrows
 * and returns connections per command, so it may be freely shared across threads. If Jedis consumes
 * the calling thread's interrupt status during a pool wait or retry backoff, this client restores the
 * interrupt flag before propagating the exception. An interrupt set before a command, topology
 * discovery, or {@link #disconnect()} is preserved even if the operation succeeds. An interrupt
 * received during a retry can still be lost if Jedis consumes it and discards the failed attempt.
 * Share one client and call {@link #disconnect()} at application shutdown. Disconnect rejects
 * new commands immediately. The last command in flight closes the pools, so a redirection
 * cannot recreate them after shutdown.
 *
 * <p>{@link #flushAll()} broadcasts {@code FLUSHALL} to every primary in the client's cluster view.
 *
 * <p><b>Usage Examples:</b>
 * <pre>{@code
 * // Connect to a Redis Cluster via a few seed nodes
 * JRedisCluster<User> cache = new JRedisCluster<>("10.0.0.1:7000,10.0.0.2:7000,10.0.0.3:7000");
 *
 * // Store and retrieve objects (each key is routed to its slot-owning node by hash slot)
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
 * @see JRedis
 * @see RedisClusterClient
 */
public class JRedisCluster<T> extends AbstractJedisCacheClient<T> {

    private static final Logger logger = LoggerFactory.getLogger(JRedisCluster.class);

    /** CCITT CRC-16/XMODEM (poly 0x1021) lookup table for Redis Cluster hash-slot calculation. */
    private static final int[] CRC16_TABLE = new int[256];

    static {
        for (int i = 0; i < 256; i++) {
            int crc = i << 8;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 0x8000) != 0 ? ((crc << 1) ^ 0x1021) : (crc << 1);
            }
            CRC16_TABLE[i] = crc & 0xFFFF;
        }
    }

    private final RedisClusterClient cluster;

    /**
     * Creates a new JRedisCluster instance with the default timeout.
     * The server URL should contain comma- or whitespace-separated {@code host:port} pairs for one or
     * more Redis Cluster seed nodes. The cluster topology is discovered automatically; you need not
     * enumerate every node.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // A single seed node is enough to discover the whole cluster
     * JRedisCluster<User> cache = new JRedisCluster<>("10.0.0.1:7000");        // uses DEFAULT_TIMEOUT
     * String url = cache.serverUrl();                                          // returns "10.0.0.1:7000" (verbatim)
     *
     * // Several seed nodes for resilient bootstrapping
     * JRedisCluster<User> ha = new JRedisCluster<>("10.0.0.1:7000,10.0.0.2:7000,10.0.0.3:7000");
     * // Retain and share cache/ha; optionally disconnect them during application shutdown.
     *
     * // Negative: null serverUrl is rejected up-front
     * JRedisCluster<User> bad = new JRedisCluster<>((String) null);           // throws IllegalArgumentException
     *
     * // Negative: blank serverUrl is rejected (checkArgNotBlank)
     * JRedisCluster<User> blank = new JRedisCluster<>("   ");                  // throws IllegalArgumentException
     * }</pre>
     *
     * <p><b>Implementation note:</b> if topology discovery fails partway (after Jedis has created
     * per-node connection pools internally but before the client is fully constructed), the
     * builder throws and this wrapper receives no handle it could close. This wrapper disables
     * commons-pool JMX MBean registration on its default pool configuration so any stranded pools
     * remain eligible for garbage collection (and commons-pool's {@code EvictionTimer} cancels
     * their idle-eviction tasks automatically once collected); still, avoid tight construction-retry
     * loops against a partially unavailable cluster.
     *
     * @param serverUrl the Redis Cluster seed node(s) as comma- or whitespace-separated {@code host:port} pairs (ports must be in {@code [1, 65535]}). Must not be {@code null}, empty, or blank.
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains no valid server addresses (including port {@code 0} or out-of-range ports)
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized (checked
     *         before the cluster client is built)
     * @throws RuntimeException if seed resolution, initial topology discovery, or client construction fails
     * @see #JRedisCluster(String, long)
     */
    public JRedisCluster(final String serverUrl) throws IllegalArgumentException, IllegalStateException, RuntimeException {
        this(serverUrl, DEFAULT_TIMEOUT);
    }

    /**
     * Creates a new JRedisCluster instance with a specified timeout.
     * The server URL should contain comma- or whitespace-separated {@code host:port} pairs for one or
     * more Redis Cluster seed nodes. The timeout applies to pool waits, connection establishment
     * and socket reads against every cluster node.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Cluster cache with a 5 second timeout
     * JRedisCluster<Data> cache = new JRedisCluster<>("10.0.0.1:7000,10.0.0.2:7000", 5000);
     * String url = cache.serverUrl();                                          // returns the verbatim seed list
     *
     * // Use the cache
     * Data data = new Data("value");
     * cache.put("key", data, 7200000);                                        // Cache for 2 hours; returns true
     * Data retrieved = cache.get("key");                                      // the cached Data, or null
     *
     * // Negative: a non-positive timeout is rejected (checkArgPositive)
     * JRedisCluster<Data> zero = new JRedisCluster<>("10.0.0.1:7000", 0);     // throws IllegalArgumentException
     *
     * // Negative: a timeout above Integer.MAX_VALUE ms cannot fit the int Jedis API
     * JRedisCluster<Data> tooBig = new JRedisCluster<>("10.0.0.1:7000", Integer.MAX_VALUE + 1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * <p><b>Implementation note:</b> a partway topology-discovery failure can strand
     * Jedis-internal connection pools; see {@link #JRedisCluster(String)} for details.
     *
     * <p><b>Cluster retry amplification:</b> the timeout is per attempt. The underlying cluster
     * client retries an operation across redirects and failures (5 attempts by default, with a
     * total retry budget of about 5&times; the socket timeout), so a single operation against a
     * failing cluster can block for several multiples of the configured timeout — unlike
     * {@link JRedis}, which makes exactly one attempt.
     * Each node's pool holds up to 8 connections. When all are in use, each wait for a returned
     * connection has its own timeout. Topology discovery and serialization also take time, and
     * the socket read timeout does not bound socket writes.
     *
     * @param serverUrl the Redis Cluster seed node(s) as comma- or whitespace-separated {@code host:port} pairs. Must not be {@code null}, empty, or blank.
     * @param timeout the pool wait, connection and socket read timeout in milliseconds, from 1 to {@link Integer#MAX_VALUE}
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}, empty, blank, or contains no valid server addresses,
     *         or if {@code timeout} is not positive or exceeds {@link Integer#MAX_VALUE}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized (checked
     *         after {@code timeout} and non-blank {@code serverUrl} validation, before server addresses are parsed or the cluster client is built)
     * @throws RuntimeException if seed resolution, initial topology discovery, or client construction fails
     * @see #JRedisCluster(String)
     */
    public JRedisCluster(final String serverUrl, final long timeout) throws IllegalArgumentException, IllegalStateException, RuntimeException {
        this(serverUrl, buildClientConfig(timeout), buildPoolConfig(timeout));
    }

    /**
     * Creates a new {@code JRedisCluster} instance with custom Jedis client and connection-pool configurations.
     * Use this constructor when authentication (password/ACL), TLS/SSL, client naming, or custom pool sizing
     * is required.
     *
     * @param serverUrl the Redis Cluster seed node(s) as comma- or whitespace-separated {@code host:port} pairs
     *                  (ports in {@code [1, 65535]}); must not be {@code null}, empty, or blank
     * @param clientConfig the Jedis client configuration (timeouts, credentials, TLS, etc.); must not be {@code null}
     * @param poolConfig the commons-pool2 configuration applied to each node's connection pool; must not be {@code null}
     * @throws IllegalArgumentException if {@code serverUrl} is blank or malformed, or if {@code clientConfig} or {@code poolConfig} is {@code null}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized
     * @throws RuntimeException if seed resolution, initial topology discovery, or client construction fails
     * @see #JRedisCluster(String, long)
     * @see #JRedisCluster(String, RedisClusterClient)
     */
    public JRedisCluster(final String serverUrl, final JedisClientConfig clientConfig, final GenericObjectPoolConfig<Connection> poolConfig)
            throws IllegalArgumentException, IllegalStateException, RuntimeException {
        super(serverUrl);

        N.checkArgNotNull(clientConfig, cs.clientConfig);
        N.checkArgNotNull(poolConfig, cs.poolConfig);
        final List<InetSocketAddress> addressList = resolveServerAddresses(serverUrl);

        final Set<HostAndPort> nodes = LinkedHashSet.newLinkedHashSet(addressList.size());

        for (final InetSocketAddress addr : addressList) {
            // Use getHostString() (the literal host or IP) rather than getHostName(), which performs a
            // blocking reverse-DNS lookup that can fail or hang during bootstrap.
            nodes.add(new HostAndPort(addr.getHostString(), addr.getPort()));
        }

        cluster = runCommand(() -> RedisClusterClient.builder().nodes(nodes).clientConfig(clientConfig).poolConfig(poolConfig).build());
    }

    /**
     * Creates a {@code JRedisCluster} around an already-built {@link RedisClusterClient}.
     * The other constructors build the cluster client themselves (which eagerly discovers the cluster
     * topology); this constructor takes a ready client instead, so it does not open any connection on
     * its own. This instance takes ownership of {@code cluster} and closes it on {@link #disconnect()};
     * if this constructor throws, the caller keeps ownership and must close {@code cluster} itself.
     *
     * @param serverUrl the seed node URL(s) to report via {@link #serverUrl()}; must not be {@code null}, empty, or blank
     * @param cluster the pre-built cluster client to use; must not be {@code null}
     * @throws IllegalArgumentException if {@code serverUrl} is {@code null}/empty/blank or {@code cluster} is {@code null}
     * @throws IllegalStateException if the optional Kryo dependency is not on the classpath or cannot be initialized
     */
    public JRedisCluster(final String serverUrl, final RedisClusterClient cluster) throws IllegalArgumentException, IllegalStateException {
        super(serverUrl);

        this.cluster = N.checkArgNotNull(cluster, cs.cluster);
    }

    /**
     * Groups keys by Redis Cluster hash slot and batches slots with multiple keys (e.g., hash-tagged
     * keys) into {@code MGET} commands of at most {@value JRedis#MGET_BATCH_SIZE} keys, while sending
     * {@code GET} for single-key slots. Keeps only {@link String} keys per slot and encodes UTF-8
     * bytes lazily per dispatched batch (flushing any slot immediately upon reaching
     * {@value JRedis#MGET_BATCH_SIZE} keys), preserving bounded temporary memory on large bulk reads.
     * Subclasses overriding routing or encoding fall back to the per-key
     * {@link AbstractJedisCacheClient#fetchBulk(Map)} path.
     */
    @Override
    Map<String, T> fetchBulk(final Map<String, byte[]> keyBytesByKey) throws RuntimeException {
        final int keyCount = keyBytesByKey.size();
        if (keyCount <= 1 || !usesBuiltInEncoding()) {
            return super.fetchBulk(keyBytesByKey);
        }

        final Map<String, T> result = HashMap.newHashMap(Math.min(keyCount, JRedis.MGET_BATCH_SIZE));
        final Map<Integer, SlotGroup> bySlot = LinkedHashMap.newLinkedHashMap(Math.min(keyCount, 1024));
        for (final String key : keyBytesByKey.keySet()) {
            // Compute the Redis Cluster slot directly over UTF-8 code units without allocating
            // a byte[] and without depending on Jedis's mutable SafeEncoder.DEFAULT_CHARSET.
            final int slot = utf8ClusterSlot(key);
            final SlotGroup group = bySlot.computeIfAbsent(slot, _ -> new SlotGroup());
            group.add(key);
            if (group.size() == JRedis.MGET_BATCH_SIZE) {
                readSlotBatch(group, result);
                group.clearAfterFlush();
            }
        }

        for (final SlotGroup group : bySlot.values()) {
            final int size = group.size();
            if (size == 1 && !group.multiKey) {
                final T value = read(group.firstKey.getBytes(Charsets.UTF_8));
                if (value != null) {
                    result.put(group.firstKey, value);
                }
            } else if (size > 0) {
                // Multi-key slots stay on MGET even for a 1-key tail (e.g. 1,001 keys in one slot)
                // so non-string handling is consistent across the entire slot rather than boundary-dependent.
                readSlotBatch(group, result);
            }
        }

        return result;
    }

    /**
     * Computes the Redis Cluster hash slot ({@code CRC16(UTF-8) & 16383}) directly from {@code key}
     * without allocating a {@code byte[]} and independently of {@code SafeEncoder.DEFAULT_CHARSET}.
     */
    static int utf8ClusterSlot(final String key) {
        int start = 0;
        int end = key.length();
        final int open = key.indexOf('{');
        if (open >= 0) {
            final int close = key.indexOf('}', open + 1);
            if (close > open + 1) {
                start = open + 1;
                end = close;
            }
        }

        int crc = 0;
        for (int i = start; i < end; i++) {
            final char c = key.charAt(i);
            if (c < 0x80) {
                crc = crc16Byte(crc, c);
            } else if (c < 0x800) {
                crc = crc16Byte(crc, 0xC0 | (c >>> 6));
                crc = crc16Byte(crc, 0x80 | (c & 0x3F));
            } else if (Character.isHighSurrogate(c) && i + 1 < end && Character.isLowSurrogate(key.charAt(i + 1))) {
                final int cp = Character.toCodePoint(c, key.charAt(++i));
                crc = crc16Byte(crc, 0xF0 | (cp >>> 18));
                crc = crc16Byte(crc, 0x80 | ((cp >>> 12) & 0x3F));
                crc = crc16Byte(crc, 0x80 | ((cp >>> 6) & 0x3F));
                crc = crc16Byte(crc, 0x80 | (cp & 0x3F));
            } else {
                crc = crc16Byte(crc, 0xE0 | (c >>> 12));
                crc = crc16Byte(crc, 0x80 | ((c >>> 6) & 0x3F));
                crc = crc16Byte(crc, 0x80 | (c & 0x3F));
            }
        }

        return crc & 0x3FFF;
    }

    private static int crc16Byte(final int crc, final int unsignedByte) {
        return ((crc << 8) ^ CRC16_TABLE[((crc >>> 8) ^ unsignedByte) & 0xFF]) & 0xFFFF;
    }

    private void readSlotBatch(final SlotGroup group, final Map<String, T> result) {
        assertNotShutdown();
        final int batchLen = group.size();
        final byte[][] encoded = new byte[batchLen][];
        for (int i = 0; i < batchLen; i++) {
            encoded[i] = group.keyAt(i).getBytes(Charsets.UTF_8);
        }
        final List<byte[]> values = dispatch(() -> cluster.mget(encoded));
        if (values == null || values.size() != batchLen) {
            throw new JedisException("Expected " + batchLen + " MGET results, received " + (values == null ? "null" : values.size()));
        }
        for (int i = 0; i < batchLen; i++) {
            final T decoded = decode(values.get(i));
            if (decoded != null) {
                result.put(group.keyAt(i), decoded);
            }
        }
    }

    /** Compact slot accumulator storing only String keys (encoding UTF-8 lazily per batch). */
    private static final class SlotGroup {
        String firstKey;
        List<String> keys;
        /** True once this slot has flushed an MGET batch, keeping any 1-key remainder on MGET too. */
        boolean multiKey;

        void add(final String key) {
            if (firstKey == null) {
                firstKey = key;
            } else {
                if (keys == null) {
                    keys = new ArrayList<>(4);
                    keys.add(firstKey);
                }
                keys.add(key);
            }
        }

        int size() {
            return keys != null ? keys.size() : (firstKey == null ? 0 : 1);
        }

        String keyAt(final int index) {
            return keys != null ? keys.get(index) : firstKey;
        }

        void clearAfterFlush() {
            firstKey = null;
            keys = null;
            multiKey = true;
        }
    }

    /**
     * Returns the single cluster client for every key. A {@link RedisClusterClient} routes commands to
     * the slot-owning node by hash slot, so the key argument is intentionally ignored here (this class
     * performs no client-side shard selection of its own).
     *
     * @param keyBytes the UTF-8 encoded key bytes (ignored; the cluster routes by hash slot)
     * @return the {@link RedisClusterClient}, never {@code null}
     */
    @Override
    protected RedisClusterClient clientFor(final byte[] keyBytes) {
        return cluster;
    }

    /**
     * Requests removal of <b>all keys, including other applications' data</b>, from every
     * primary in the client's current cluster view. A role change can leave that view stale
     * and a former primary can return {@code READONLY}. Jedis reports broadcast failures
     * after attempting the other nodes, which may already have flushed their data.
     *
     * @throws IllegalStateException if this client has been disconnected or is being disconnected
     * @throws JedisException if the broadcast returns no {@code OK} acknowledgement (including
     *         when Jedis knows of no primaries), or if flushing one or more cluster nodes fails
     *         (typically a {@code JedisBroadcastException} reporting the per-node outcomes)
     * @see #disconnect()
     */
    @Override
    public void flushAll() throws IllegalStateException, RuntimeException {
        assertNotShutdown();

        // RedisClusterClient.flushAll() is a broadcast command: Jedis sends FLUSHALL to every primary
        // node and aggregates the per-node results, so no manual node iteration is required here.
        checkFlushReply(dispatch(cluster::flushAll));
    }

    /**
     * Closes the underlying {@link RedisClusterClient}, shutting down the connection pools for every
     * cluster node. Best-effort: a failure is logged at WARN level. Invoked once by the idempotent
     * {@link #disconnect()} template. (Jedis 8's {@code UnifiedJedis.close()} itself swallows every
     * {@link Exception} raised while closing the node pools, so normally only an {@link Error} escapes it.)
     *
     * @throws Error if closing the underlying cluster client raises an error
     */
    @Override
    protected void closeClients() throws Error {
        try {
            cluster.close();
        } catch (final RuntimeException e) {
            if (logger.isWarnEnabled()) {
                logger.warn("Failed to close the Redis Cluster client during disconnect()", e);
            }
        }
    }
}
