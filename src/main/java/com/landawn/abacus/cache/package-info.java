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

/**
 * The Abacus caching framework: one {@link com.landawn.abacus.cache.Cache Cache} interface over
 * in-memory, off-heap, third-party, and distributed cache backends.
 *
 * <p>Implementations of {@code Cache} share a contract — {@code Optional}-based reads,
 * per-entry time-to-live and idle timeout where the backend supports it, asynchronous variants
 * returning {@link com.landawn.abacus.util.ContinuableFuture ContinuableFuture}, a property bag for
 * custom configuration, and an explicit {@link com.landawn.abacus.cache.Cache#close() close()}
 * operation for retiring a cache early. Backend changes also require checking differences in
 * expiration, key encoding, enumeration, failure handling, and the scope of {@code clear()}.
 *
 * <h2>Contents</h2>
 *
 * <p><b>Core contract</b>
 * <ul>
 * <li>{@link com.landawn.abacus.cache.Cache} — the interface every cache implements.</li>
 * <li>{@link com.landawn.abacus.cache.AbstractCache} — base class supplying the asynchronous
 *     operations, default TTL/idle handling, and property management.</li>
 * <li>{@link com.landawn.abacus.cache.CacheFactory} — creates caches programmatically or from a
 *     configuration string such as {@code "Memcached(localhost:11211)"}.</li>
 * </ul>
 *
 * <p><b>In-memory</b>
 * <ul>
 * <li>{@link com.landawn.abacus.cache.LocalCache} — thread-safe on-heap cache backed by a keyed
 *     object pool, with capacity-based eviction plus per-entry TTL and idle timeout.</li>
 * </ul>
 *
 * <p><b>Off-heap</b>
 * <ul>
 * <li>{@code AbstractOffHeapCache} — shared implementation that stores serialized values in
 *     native memory divided into 1 MiB segments of equally sized slots. Keys, indexing metadata,
 *     and temporary serialization buffers still consume heap memory.</li>
 * <li>{@link com.landawn.abacus.cache.OffHeapCache} — {@code sun.misc.Unsafe}-based implementation; on
 *     JDK 24+ run it with {@code --sun-misc-unsafe-memory-access=allow} (by default the JVM warns, and
 *     with {@code --sun-misc-unsafe-memory-access=deny} the class fails to initialize).</li>
 * <li>{@link com.landawn.abacus.cache.ForeignMemoryOffHeapCache} — same design on the Foreign
 *     Function &amp; Memory API ({@code java.lang.foreign}), the preferred choice on modern JDKs: its own
 *     memory access needs no JVM flag, but it zero-fills (and so commits) its whole native region at
 *     construction.</li>
 * <li>{@link com.landawn.abacus.cache.OffHeapStore} — the interface of an optional, application-supplied
 *     secondary store (typically disk-backed) that receives values native memory cannot hold, or that a
 *     store selector routes there; this package provides no implementation.</li>
 * </ul>
 *
 * <p><b>Third-party wrappers</b>
 * <ul>
 * <li>{@link com.landawn.abacus.cache.CaffeineCache} and {@link com.landawn.abacus.cache.Ehcache} —
 *     adapt a pre-configured Caffeine or Ehcache 3.x instance. The wrapper ignores the
 *     {@code liveTime}/{@code maxIdleTime} arguments and uses the delegate's expiration policy.
 *     By default, closing either wrapper detaches the supplied cache and leaves its entries intact
 *     (optional constructors transfer invalidation or close ownership when desired).</li>
 * </ul>
 *
 * <p><b>Distributed</b>
 * <ul>
 * <li>{@link com.landawn.abacus.cache.DistributedCache} — adapts any client to {@code Cache},
 *     adding key prefixing, Base64 key encoding, and a circuit breaker on reads.
 *     Its {@link com.landawn.abacus.cache.DistributedCache#clear() clear()} requests a
 *     backend-wide flush even when the cache uses a prefix. Some clients reject the operation.</li>
 * <li>{@link com.landawn.abacus.cache.DistributedCacheClient} and
 *     {@link com.landawn.abacus.cache.AbstractDistributedCacheClient} — the client-side contract and
 *     its base class.</li>
 * <li>{@link com.landawn.abacus.cache.SpyMemcached} — Memcached client, with
 *     {@link com.landawn.abacus.cache.KryoTranscoder} for compact Kryo payloads.</li>
 * <li>{@link com.landawn.abacus.cache.JRedis} (client-side sharding across standalone servers) and
 *     {@link com.landawn.abacus.cache.JRedisCluster} (Redis Cluster), sharing command and
 *     serialization logic through the package-private {@code AbstractJedisCacheClient}.</li>
 * </ul>
 *
 * <p><b>Statistics</b>
 * <ul>
 * <li>{@link com.landawn.abacus.cache.CacheStats} — snapshot returned by {@code LocalCache.stats()}
 *     and {@code CaffeineCache.stats()}. Memory measurements are optional. Caffeine reports
 *     hit, miss, and eviction counts only when statistics recording is enabled.</li>
 * <li>{@link com.landawn.abacus.cache.OffHeapCacheStats} — the off-heap caches' separate snapshot
 *     record (not a {@code CacheStats} subtype), with off-heap specifics such as segment allocation
 *     and disk I/O timings.</li>
 * </ul>
 *
 * <h2>Choosing expiration settings</h2>
 *
 * <p>Durations on {@link com.landawn.abacus.cache.Cache#put(Object, Object, long, long) put}
 * are in milliseconds. Local and off-heap caches support both a total lifetime and an
 * idle timeout. A successful read refreshes the idle timer. It cannot extend the total
 * lifetime. Periodic eviction controls when expired entries are reclaimed, so a size
 * estimate can include entries that a read would already treat as missing.
 *
 * <p>Distributed caches forward only the total lifetime. The server and client determine
 * its effective precision. Caffeine and Ehcache use the policy configured on the
 * supplied delegate for both kinds of expiration.
 *
 * <h2>Example</h2>
 *
 * <p>A cache normally lives as long as the component that owns it:
 *
 * <pre>{@code
 * import com.landawn.abacus.util.u.Optional;
 *
 * class UserService {
 *     // Capacity 1000, evict every 60s, 1h default TTL, 30min default idle timeout.
 *     // Alternative construction; review backend-specific semantics before switching:
 *     //     CacheFactory.createCache("Redis(localhost:6379,myapp:cache:,5000)")
 *     private final Cache<String, User> cache =
 *             CacheFactory.createLocalCache(1000, 60_000, 3_600_000, 1_800_000);
 *
 *     User load(String id) {
 *         String key = "user:" + id;
 *         Optional<User> cached = cache.get(key);
 *
 *         if (cached.isPresent()) {
 *             return cached.get();
 *         }
 *
 *         User user = readFromDatabase(id);
 *         if (user != null) {
 *             cache.put(key, user);        // the cache's default TTL and idle timeout
 *         }
 *         return user;
 *     }
 *
 *     void preload(String id, User user) {
 *         if (user != null) {
 *             cache.put("user:" + id, user, 5000, 2000);   // expires after 5s total or 2s idle
 *         }
 *     }
 *
 *     // Cache is not AutoCloseable by design: close() belongs in the owner's shutdown
 *     // path, not in a try-with-resources block around a few operations.
 *     void shutdown() {
 *         cache.close();
 *     }
 * }
 * }</pre>
 *
 * <h2>Dependencies</h2>
 *
 * <p>The backing libraries — Kryo, SpyMemcached, Jedis, Caffeine, and Ehcache — are declared with
 * {@code provided} scope, as is {@code abacus-common}. Supply {@code abacus-common} and the libraries
 * needed by your selected backend on the runtime classpath. Kryo is optional for the off-heap
 * caches, which fall back to JSON serialization, and for Memcached, which uses SpyMemcached's
 * default transcoder when Kryo is absent. The Redis clients require Kryo. On current JDKs Kryo can
 * initialize only with {@code --add-opens=java.base/java.io=ALL-UNNAMED}. Without that flag it is
 * treated as absent even when it is on the classpath, and a warning is logged once: when an off-heap
 * cache first uses its JSON fallback, or when a Memcached client that needs the fallback is created.
 *
 * <p>Keep Kryo registrations and time-zone rules consistent across readers and writers.
 * The cache's default Kryo serializers preserve the nanoseconds of {@link java.sql.Timestamp}
 * and distinguish both occurrences of a {@link java.time.ZonedDateTime} when clocks go back.
 * When an entry omits the offset, the reader uses the earlier occurrence. Decoding fails if
 * the reader cannot resolve the zone or the stored local time falls in a gap in its rules.
 *
 * <h2>Lifecycle and thread safety</h2>
 *
 * <p>The built-in cache implementations support concurrent use. Custom pools, stores, serializers,
 * callbacks, and client implementations must satisfy the thread-safety contracts of their adapters.
 * Asynchronous operations on {@link com.landawn.abacus.cache.AbstractCache} share a bounded
 * executor. Saturation can reject a submission immediately. Accepted operations report
 * exceptions through the returned future. A callback submission can fail independently,
 * so keep the original future to check the outcome. Wait for a write before submitting a
 * dependent read. Independent operations may run out of order. Cancelling a future can
 * leave a started operation running, including a write to a remote server.
 *
 * <p>The cache owner should finish outstanding work and call
 * {@link com.landawn.abacus.cache.Cache#close() close()} when retiring a cache. For example,
 * the default local pool's shutdown hook keeps the pool reachable until it closes, even
 * with periodic eviction disabled. {@code Cache} does not extend {@link java.lang.AutoCloseable}.
 * Repeated close calls are safe, and a closed cache cannot be reopened. Built-in caches reject
 * subsequent data operations with {@link java.lang.IllegalStateException}. Unsupported operations,
 * such as {@code keySet()} or {@code size()} on {@code Ehcache}, continue to throw
 * {@link java.lang.UnsupportedOperationException}.
 *
 * @see com.landawn.abacus.cache.Cache
 * @see com.landawn.abacus.cache.CacheFactory
 */
package com.landawn.abacus.cache;
