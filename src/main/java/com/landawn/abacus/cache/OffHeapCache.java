/*
 * Copyright (c) 2015, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.cache;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Field;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;

import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.pool.ActivityPrint;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.ByteArrayOutputStream;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.function.TriFunction;
import com.landawn.abacus.util.function.TriPredicate;

import lombok.Data;
import lombok.experimental.Accessors;

// --sun-misc-unsafe-memory-access=allow is what this class itself needs on JDK 24+ (JEP 498); the
// opens/exports below are for serialization libraries (e.g. Kryo), not for Unsafe access:
//--sun-misc-unsafe-memory-access=allow --add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED

/**
 * Stores serialized values in native memory allocated with {@code sun.misc.Unsafe}.
 * Keys, expiration metadata and slot bookkeeping remain on the Java heap.
 * See {@link ForeignMemoryOffHeapCache} for the same cache operations backed by a shared arena.
 *
 * <p>{@link CacheFactory#createOffHeapCache(int)} checks for expired entries every three seconds
 * and defaults to a three-hour TTL and a 30-minute idle timeout. With {@link #builder()}, all
 * three settings default to zero, disabling periodic maintenance and both expiration limits.
 *
 * <p>Key features:
 * <ul>
 * <li>Direct memory allocation outside JVM heap</li>
 * <li>Automatic reclamation of emptied segments so they can be reused for a different slot size</li>
 * <li>Optional disk spillover when memory is full</li>
 * <li>Configurable serialization (defaults to Kryo if available, otherwise JSON)</li>
 * <li>Per-entry TTL and idle timeout</li>
 * <li>Comprehensive performance statistics</li>
 * </ul>
 *
 * <p>Important notes:
 * <ul>
 * <li>Not designed for tiny objects (&lt; 128 bytes after serialization)</li>
 * <li>A successful put copies the value's bytes. Keep keys immutable while cached and while
 *     the cache may still need them to retry a failed {@link OffHeapStore#remove(Object)}.</li>
 * <li>With either default codec, the type registry can map a top-level date subclass to its
 *     JDK base type. The original subclass and its extra state may be lost. Kryo's default
 *     date serializer can also truncate a {@link java.sql.Timestamp} subclass to milliseconds,
 *     even in an array that retains its component type. Supply both serialization callbacks
 *     when subclass identity, state or precision must be preserved.</li>
 * <li>The paired Kryo defaults preserve nanoseconds for exact {@link java.sql.Timestamp} values, including in
 *     arrays and bean properties, and support {@link java.util.UUID} without opening
 *     {@code java.util} to reflection. They also keep the offset of a {@link java.time.ZonedDateTime}
 *     whose local time occurs twice when clocks go back. An existing global UUID registration, or a
 *     custom timestamp or {@code ZonedDateTime} serializer, takes precedence. Finish global
 *     registrations before using any built-in
 *     cache codec and keep them stable. Configure both serialization callbacks to use
 *     different codecs or to handle types Kryo cannot instantiate, such as
 *     {@code Collections.unmodifiableList(...)} wrappers. When exactly one callback is
 *     supplied, its counterpart uses the ordinary Kryo parser without these cache-specific
 *     registrations. Its standard timestamp encoding has millisecond precision, and its standard
 *     {@code ZonedDateTime} encoding cannot tell the two occurrences of a repeated local time apart.</li>
 * <li>If Kryo is absent from the classpath, or cannot initialize because the JVM does not open
 *     {@code java.io} to it (see the flags below), the default callbacks serialize values as JSON,
 *     which cannot restore erased type arguments. Elements of collections, maps, generic optionals
 *     and holders come back in their JSON-native forms. JDK collection and map classes
 *     the JSON parser cannot instantiate come back as an instantiable JDK class implementing the
 *     same collection/map interfaces, including in arrays. Insertion-ordered stand-ins preserve
 *     iteration order. Custom comparators are lost, so sorted values may change order or fail
 *     to deserialize. For example, an {@code EnumSet<TimeUnit>} reads back as a {@code LinkedHashSet<String>}
 *     (a caller expecting an {@code EnumSet} gets a {@link ClassCastException}), an {@code EnumMap}
 *     as a {@code LinkedHashMap} with {@code String} keys, and an {@code EnumSet<?>[]} as a
 *     {@code LinkedHashSet<?>[]}. Arrays keep their declared component type when the parser can
 *     reconstruct assignable elements. For example, an {@code AbstractSequentialList<?>[]} reads
 *     back with the same array type and {@code LinkedList} elements. Bean properties keep their
 *     declared generic types.</li>
 * <li>The JSON fallback requires a type the parser can reconstruct. For example, the stock
 *     parser rejects {@link java.time.Year} and {@link java.util.BitSet}. It stores only the
 *     text of a {@link java.util.regex.Pattern}, losing flags supplied separately to
 *     {@link java.util.regex.Pattern#compile(String, int)}. Supply both callbacks when
 *     the parser cannot preserve the value's behavior.</li>
 * <li>The paired JSON defaults wrap top-level text and generic optionals in
 *     arrays to preserve isolated UTF-16 surrogates and distinguish empty strings from absent
 *     values. Typed arrays of optionals, holders and {@link com.landawn.abacus.util.u.Nullable}
 *     preserve null elements, empty wrappers and wrapped nulls, including in nested arrays.</li>
 * <li>The paired JSON defaults preserve millisecond precision for top-level
 *     {@link java.util.Date}, {@link java.sql.Date} and {@link java.sql.Time} values, and
 *     nanosecond precision for top-level {@link java.sql.Timestamp} values and timestamp
 *     arrays of any dimension. These date formats require integer JSON components. A timestamp
 *     array can contain null elements or rows. Missing elements and fractional fields fail decoding.
 *     Arrays of {@link java.time.Instant}, {@link java.time.OffsetDateTime} and
 *     {@link java.time.ZonedDateTime} retain nanoseconds and any offset or zone ID.
 *     Arrays of date subclasses require custom callbacks. Other nested dates
 *     follow the JSON parser's formatting rules.</li>
 * <li>The cache can read older JSON arrays, but it cannot recover precision or null states
 *     lost during encoding. Older readers may not understand nested timestamps with
 *     nanoseconds or arrays with distinct null and empty wrappers. If you customize just
 *     one callback, the other uses the ordinary parser format.</li>
 * <li>{@code byte[]} and {@link java.nio.ByteBuffer} values bypass serialization. A buffer stores
 *     bytes from index zero up to, but excluding, its position. A flipped buffer therefore stores
 *     zero bytes. Memory puts stage direct and read-only buffers through a heap scratch array
 *     (one block at a time for multi-block values).
 *     Disk writes and reads require a heap array large enough for the entire value. Buffer reads
 *     return independent writable, array-backed heap buffers for all inputs, including direct,
 *     read-only, and file-mapped buffers. A returned buffer's position and limit both equal the
 *     number of stored bytes, mirroring how a put reads its value, so call {@code flip()} before
 *     reading from it. The returned buffer uses {@link java.nio.ByteOrder#BIG_ENDIAN}.
 *     Set its byte order explicitly before reading little-endian data. Use {@code ByteBuffer}
 *     as the cache's value type because the cache cannot restore a file mapping.</li>
 * <li>Uses {@code Unsafe} memory access, which can trigger a warning on JDK 24+ (see below)</li>
 * <li><b>Native-memory accounting:</b> {@code Unsafe.allocateMemory} reserves native memory outside
 *     both the Java heap and {@code -XX:MaxDirectMemorySize}, so size OS/container memory limits
 *     to include the cache capacity</li>
 * <li>Memory is allocated during construction and normally retained for the application lifetime;
 *     a registered JVM shutdown hook releases it at process shutdown, and {@link #close()} is
 *     available for deliberate early decommissioning</li>
 * </ul>
 *
 * <p>The following JVM flag explicitly permits {@code sun.misc.Unsafe} memory access on JDK 24+
 * (JEP 498). In {@code warn} mode, the JVM prints its
 * single {@code Unsafe} memory-access warning when this class is initialized (its static initializer
 * is the first {@code Unsafe} memory-access call), unless another library already triggered that
 * one-time warning earlier. Under
 * {@code --sun-misc-unsafe-memory-access=deny} (selectable today, and the JDK's planned future
 * default) that call throws {@code UnsupportedOperationException}, so class initialization fails
 * with an {@link ExceptionInInitializerError} caused by it:
 * <pre>
 * --sun-misc-unsafe-memory-access=allow
 * </pre>
 *
 * <p>Additional flags for serialization libraries such as Kryo (not for this class
 * itself &mdash; {@code jdk.unsupported} exports and opens {@code sun.misc} unconditionally, so no
 * {@code --add-exports} flag is needed to reach {@code Unsafe}). The default Kryo codec cannot
 * initialize without the {@code java.io} flag. The first use of the JSON fallback then triggers
 * a warning after the cache releases its lifecycle lock. The warning is shared across caches
 * in the same class loader. The other flags matter only for some value types.
 * <pre>
 * --add-exports=java.base/sun.nio.ch=ALL-UNNAMED
 * --add-opens=java.base/java.lang=ALL-UNNAMED
 * --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
 * --add-opens=java.base/java.io=ALL-UNNAMED
 * </pre>
 *
 * <p>Example of an application-wide cache:
 * <pre>{@code
 * OffHeapCache<String, byte[]> cache = OffHeapCache.<String, byte[]>builder()
 *     .capacityInMB(100)
 *     .evictDelay(60000)
 *     .defaultLiveTime(3600000)
 *     .defaultMaxIdleTime(1800000)
 *     .build();
 *
 * byte[] largeByteArray = new byte[1024];
 * cache.put("key1", largeByteArray);
 * byte[] cached = cache.getOrNull("key1");
 *
 * OffHeapCacheStats stats = cache.stats();
 * System.out.println("Memory utilization: " + stats.memoryUtilization());
 * }</pre>
 *
 * <p><b>Capacity and eviction.</b> Each 1 MiB segment holds slots of one size. For example,
 * with the default 8 KiB maximum block size, an 8,193-byte value needs one 8 KiB slot and
 * one 64-byte slot in separate segments. It cannot fit in a 1 MiB cache. A replacement also
 * needs free slots while the prior value remains readable. If allocation
 * fails for a value that could fit in an empty cache and disk fallback is unavailable or
 * declines the write, the put normally returns {@code false}. It may also request asynchronous
 * eviction, even with periodic maintenance disabled. If the shared executor rejects that
 * request, the put throws {@link RejectedExecutionException} (or {@link IllegalStateException}
 * if the shared async executor was shut down). A disk fallback write that throws
 * also requests eviction. Its exception stays primary and retains the first scheduling failure
 * of each type as a suppressed exception. Failures after a successful disk write do not request
 * eviction. A pass removes expired memory entries first, then selects the least recently accessed
 * memory entries to reach the target.
 * A pending pass or one completed in the last three seconds suppresses another request.
 * Oversized values that could never fit and disk-only writes skip pressure eviction.
 *
 * <p><b>Thread Safety:</b> This cache is thread-safe for concurrent reads, writes, removals, and
 * statistics queries. {@link #close()} coordinates with in-flight operations and cannot be called
 * reentrantly from a cache callback (serializer, deserializer, store selector, promotion predicate,
 * or {@link OffHeapStore} method), which throws {@link IllegalStateException}. Only in the store
 * calls that {@code close()} itself makes (removing disk-backed entries, closing the store) does
 * such a call return at once instead, the cache already being closed. (For the builder's own thread
 * safety, see {@link Builder}.)
 *
 * @param <K> the type of keys used to identify cache entries
 * @param <V> the type of values stored in the cache
 * @see OffHeapCacheStats
 * @see OffHeapStore
 * @see ForeignMemoryOffHeapCache
 */
public class OffHeapCache<K, V> extends AbstractOffHeapCache<K, V> {

    private static final Logger logger = LoggerFactory.getLogger(OffHeapCache.class);

    private static final sun.misc.Unsafe UNSAFE;

    static {
        try {
            final Field f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
            ClassUtil.setAccessible(f, true);
            UNSAFE = (sun.misc.Unsafe) f.get(null);
        } catch (final Exception e) {
            throw new RuntimeException("Failed to initialize sun.misc.Unsafe for off-heap memory allocation", e);
        }
    }

    @SuppressWarnings("removal")
    private static final long BYTE_ARRAY_BASE = UNSAFE.arrayBaseOffset(byte[].class);

    private static final VarHandle DEALLOCATED = fieldHandle(MethodHandles.lookup(), "deallocated", int.class);

    // Must keep NO field initializer (not even "= 0"): deallocate() can run inside the super
    // constructor's failure cleanup before subclass instance field initializers execute.
    private volatile int deallocated;

    /**
     * Creates an OffHeapCache with the specified capacity in megabytes.
     * Uses default eviction delay of 3 seconds (3000 milliseconds) and default expiration times
     * ({@link Cache#DEFAULT_LIVE_TIME 3 hours TTL} and {@link Cache#DEFAULT_MAX_IDLE_TIME 30 minutes idle time}).
     * Memory is allocated at construction time and normally retained for the application lifetime.
     * The cache uses Kryo serialization by default if available, otherwise falls back to JSON serialization.
     *
     * <p><b>Memory Management:</b>
     * The memory is allocated immediately from native (off-heap) memory using sun.misc.Unsafe.
     * A registered JVM shutdown hook releases it at process shutdown; {@link #close()} is available
     * for deliberate early release. The actual allocation size is {@code capacityInMB * 1048576L}
     * bytes (1MB = 1,048,576 bytes).
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Create a 100MB application-wide cache through the public factory
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(100);
     *
     * byte[] largeData = new byte[1024];
     * cache.put("key1", largeData);
     * byte[] retrieved = cache.getOrNull("key1");
     * }</pre>
     *
     * @param capacityInMB the total off-heap memory to allocate in megabytes. Must be positive.
     *                     The actual capacity will be {@code capacityInMB * 1048576L} bytes.
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if native memory allocation fails, or if the Java heap cannot hold the
     *         per-megabyte segment bookkeeping
     * @throws IllegalStateException if the JVM is already shutting down when the cache registers its shutdown hook
     * @throws RejectedExecutionException if the maintenance scheduler rejects the maintenance task (this constructor
     *         always schedules one, using a 3000 ms eviction delay)
     */
    OffHeapCache(final int capacityInMB) throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        this(capacityInMB, DEFAULT_EVICT_DELAY);
    }

    /**
     * Creates an OffHeapCache with specified capacity and eviction delay.
     * Uses default {@link Cache#DEFAULT_LIVE_TIME TTL of 3 hours} and
     * {@link Cache#DEFAULT_MAX_IDLE_TIME idle time of 30 minutes}.
     * The eviction delay controls how frequently the cache scans for expired entries and reclaims empty segments.
     * The cache uses Kryo serialization by default if available, otherwise falls back to JSON serialization.
     *
     * <p><b>Memory Management:</b>
     * Memory is allocated immediately from native (off-heap) memory. The eviction process runs
     * periodically at the specified interval to remove expired entries and reclaim memory from
     * empty segments. Setting evictDelay to 0 or negative disables periodic maintenance, but
     * expired entries will still be removed lazily on access.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // 200MB cache with 60 second eviction interval
     * OffHeapCache<Long, Data> cache = CacheFactory.createOffHeapCache(200, 60000);
     *
     * Data data = new Data();
     * cache.put(123L, data, 7200000, 3600000);   // 2h TTL, 1h idle
     * Data retrieved = cache.getOrNull(123L);
     * }</pre>
     *
     * @param capacityInMB the total off-heap memory to allocate in megabytes. Must be positive.
     *                     The actual capacity will be {@code capacityInMB * 1048576L} bytes.
     * @param evictDelay the delay between eviction runs in milliseconds. Use 0 or negative to disable periodic maintenance.
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if native memory allocation fails, or if the Java heap cannot hold the
     *         per-megabyte segment bookkeeping
     * @throws IllegalStateException if the JVM is already shutting down when the cache registers its shutdown hook
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance scheduler rejects its task
     */
    OffHeapCache(final int capacityInMB, final long evictDelay)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        this(capacityInMB, evictDelay, DEFAULT_LIVE_TIME, DEFAULT_MAX_IDLE_TIME);
    }

    /**
     * Creates an OffHeapCache with fully specified basic parameters.
     * Memory is allocated at construction time and normally retained for the application lifetime;
     * a registered JVM shutdown hook releases it at process shutdown.
     * This constructor provides complete control over cache timing behavior.
     * The cache uses Kryo serialization by default if available, otherwise falls back to JSON serialization.
     *
     * <p><b>Memory Management:</b>
     * Native memory is allocated immediately. The default max block size (8192 bytes) is used,
     * and the default vacating factor (0.2) controls how much of the cache is evicted (LRU first)
     * under memory pressure.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // 500MB, 30s eviction, 1h TTL, 30min idle
     * OffHeapCache<String, byte[]> cache = CacheFactory.createOffHeapCache(500, 30000, 3600000, 1800000);
     *
     * cache.put("key1", "data".getBytes());
     * byte[] data = cache.getOrNull("key1");
     * }</pre>
     *
     * @param capacityInMB the total off-heap memory to allocate in megabytes. Must be positive.
     *                     The actual capacity will be {@code capacityInMB * 1048576L} bytes.
     * @param evictDelay the delay between eviction runs in milliseconds. Use 0 or negative to disable periodic maintenance.
     * @param defaultLiveTime default time-to-live for entries in milliseconds. Use 0 or negative for no TTL expiration.
     * @param defaultMaxIdleTime default maximum idle time for entries in milliseconds. Use 0 or negative for no idle timeout.
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive
     * @throws OutOfMemoryError if native memory allocation fails, or if the Java heap cannot hold the
     *         per-megabyte segment bookkeeping
     * @throws IllegalStateException if the JVM is already shutting down when the cache registers its shutdown hook
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance scheduler rejects its task
     */
    OffHeapCache(final int capacityInMB, final long evictDelay, final long defaultLiveTime, final long defaultMaxIdleTime)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        this(capacityInMB, DEFAULT_MAX_BLOCK_SIZE, evictDelay, defaultLiveTime, defaultMaxIdleTime, DEFAULT_VACATING_FACTOR, null, null, null, false, null,
                null);
    }

    /**
     * Package-private constructor with complete configuration for use by the Builder.
     * This constructor is called internally by the Builder's build() method and should not be
     * invoked directly. It provides access to all advanced configuration options including
     * custom serialization, disk spillover, and memory management tuning.
     *
     * <p>This is the most flexible constructor, delegating to the parent {@link AbstractOffHeapCache} with all
     * configuration parameters. All constructors of this class are package-private; for typical usage,
     * obtain an instance through the builder obtained from {@link #builder()} or via {@link CacheFactory}.
     *
     * <p><b>Memory Management:</b>
     * Memory is allocated immediately using sun.misc.Unsafe.allocateMemory(). The maxBlockSize parameter
     * controls how values are stored - values larger than maxBlockSize are split across multiple blocks.
     * The {@code vacatingFactor} controls how much of the cache is evicted (LRU first) when off-heap memory cannot satisfy a put
     * that no disk store absorbs.
     *
     * @param capacityInMB the total off-heap memory to allocate in megabytes. Must be positive.
     *                     The actual capacity will be {@code capacityInMB * 1048576L} bytes.
     * @param maxBlockSize maximum size of a single memory block in bytes for memory allocation efficiency.
     *                     Must be between 1024 and {@code SEGMENT_SIZE} (1,048,576). The value is rounded up to the
     *                     nearest multiple of {@code MIN_BLOCK_SIZE} (64 bytes). Values larger than {@code maxBlockSize}
     *                     will be split across multiple blocks. Unlike {@link Builder#build()}, this
     *                     constructor performs no {@code 0}-to-default substitution; pass 8192 for the
     *                     conventional block size.
     * @param evictDelay the delay between eviction runs in milliseconds. Use {@code 0} or negative to disable periodic maintenance.
     * @param defaultLiveTime default time-to-live for entries in milliseconds. Use {@code 0} or negative for no TTL expiration.
     * @param defaultMaxIdleTime default maximum idle time for entries in milliseconds. Use {@code 0} or negative for no idle timeout.
     * @param vacatingFactor target fraction of memory entries to reclaim in a pressure eviction
     *                       pass, in {@code [0.0, 1.0]}. Expired entries count toward the target.
     *                       A value of {@code 0.0} selects the default ({@code 0.2}).
     * @param serializer custom serializer for converting values to byte streams, or {@code null} for default serialization
     *                   (Kryo if available, otherwise JSON). The serializer should write the complete serialized
     *                   form to the provided {@link ByteArrayOutputStream}.
     * @param deserializer custom deserializer for converting bytes to values, or {@code null} for default deserialization
     *                     (Kryo if available, otherwise JSON). The function receives the byte array and type
     *                     information, and must return a non-{@code null} deserialized value (returning {@code null}
     *                     fails reads with {@link IllegalStateException}).
     * @param offHeapStore optional disk store for spillover when memory is full, or {@code null} for memory-only cache.
     *                     When configured, values that don't fit in memory can be stored to disk instead of being rejected.
     * @param statsTimeOnDisk whether to collect detailed disk I/O timing statistics. When {@code true}, tracks min/max/average
     *                        read and write times to disk. This has minimal performance overhead.
     * @param testerForLoadingItemFromDiskToMemory predicate to determine when to load items from disk back to memory
     *                                             based on access patterns. Receives the {@link ActivityPrint}, size, and
     *                                             I/O elapsed time. Return {@code true} to promote the value to memory.
     *                                             Use {@code null} to disable automatic promotion. Never consulted
     *                                             for disk-only values or those too large for this cache's native memory.
     * @param storeSelector function to determine storage location for each put operation. Receives the key, value,
     *                      and size, and should return: {@code 0} for default (try memory, fallback to disk), {@code 1} for memory
     *                      only (never store to disk), or {@code 2} for disk only (always store to disk, and never
     *                      promote it into memory). Use {@code null} for default behavior (always try memory first).
     * @throws IllegalArgumentException if {@code capacityInMB} is not positive, if {@code maxBlockSize} is
     *                                  outside [1024, 1048576], or if {@code vacatingFactor} is NaN or outside [0.0, 1.0]
     * @throws OutOfMemoryError if native memory allocation fails, or if the Java heap cannot hold the
     *         per-megabyte segment bookkeeping
     * @throws IllegalStateException if the JVM is already shutting down when the cache registers its shutdown hook
     * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance scheduler rejects its task
     */
    OffHeapCache(final int capacityInMB, final int maxBlockSize, final long evictDelay, final long defaultLiveTime, final long defaultMaxIdleTime,
            final float vacatingFactor, final BiConsumer<? super V, ByteArrayOutputStream> serializer,
            final BiFunction<byte[], Type<V>, ? extends V> deserializer, final OffHeapStore<K> offHeapStore, final boolean statsTimeOnDisk,
            final TriPredicate<ActivityPrint, Integer, Long> testerForLoadingItemFromDiskToMemory,
            final TriFunction<? super K, ? super V, Integer, Integer> storeSelector)
            throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
        super(capacityInMB, maxBlockSize, evictDelay, defaultLiveTime, defaultMaxIdleTime, vacatingFactor, serializer, deserializer, offHeapStore,
                statsTimeOnDisk, testerForLoadingItemFromDiskToMemory, storeSelector, logger);
    }

    /**
     * Allocates off-heap memory using sun.misc.Unsafe.
     * This memory is outside the JVM heap and must be explicitly freed via {@link #deallocate()}.
     * The allocated memory address is used for direct byte-level operations.
     * This is an internal method called automatically during cache construction and should not be called directly.
     *
     * <p>The memory is allocated from the native heap, not managed by the Java garbage collector.
     * This reduces GC pressure but requires manual deallocation via {@link #deallocate()} to prevent memory leaks.
     * The allocated memory is uninitialized and may contain arbitrary data.
     *
     * <p><b>Memory Management:</b>
     * This method uses {@code sun.misc.Unsafe#allocateMemory(long)} which directly allocates native memory
     * from the operating system. The memory remains allocated until explicitly freed. Unlike heap memory,
     * this allocation does not trigger garbage collection or affect heap usage statistics.
     *
     * @param capacityInBytes the number of bytes to allocate. Must be non-negative. Through normal construction
     *                        this is always positive and a multiple of {@code SEGMENT_SIZE} (1,048,576 bytes),
     *                        since the region is sized as {@code capacityInMB * 1048576L}.
     * @return the base address (pointer) of the allocated memory block in native memory. This address is
     *         used for all subsequent memory access operations via copyToMemory and copyFromMemory.
     * @throws IllegalArgumentException if {@code capacityInBytes} is negative, even on a repeated call
     * @throws IllegalStateException if the size is non-negative and this cache has already allocated
     *         its native region, including after close
     * @throws OutOfMemoryError if the allocation fails due to insufficient native memory available on the system
     * @see #deallocate()
     * @see #copyToMemory(long, byte[], int, int)
     * @see #copyFromMemory(long, byte[], int, int)
     */
    @SuppressWarnings("removal")
    @Override
    protected long allocate(final long capacityInBytes) throws IllegalArgumentException, IllegalStateException, OutOfMemoryError {
        if (capacityInBytes < 0L) {
            throw new IllegalArgumentException("capacityInBytes must be non-negative: " + capacityInBytes);
        }

        // The constructor assigns baseAddress exactly once. A second allocation, even
        // after close(), would have no owner to release it.
        if (baseAddress != 0L) {
            throw new IllegalStateException("This off-heap memory region has already been allocated");
        }

        // Unsafe.allocateMemory aligns the size up to a heap word (8 bytes), which wraps to a
        // negative long for sizes > Long.MAX_VALUE - 7 and causes the JDK to throw
        // IllegalArgumentException instead of OutOfMemoryError.
        if (capacityInBytes > Long.MAX_VALUE - 7L) {
            throw new OutOfMemoryError("Requested off-heap allocation exceeds addressable native memory: " + capacityInBytes);
        }

        return UNSAFE.allocateMemory(capacityInBytes);
    }

    /**
     * Deallocates the off-heap memory allocated by allocate().
     * Called to release native memory and prevent memory leaks: by {@link #close()}, or by the
     * constructor's failure cleanup when an initialization step after the allocation fails.
     * This is an internal method and should not be called directly.
     *
     * <p>Once called, the base memory address becomes invalid and must not be accessed.
     * All cache operations should be stopped before calling this method. The method uses
     * sun.misc.Unsafe to free the native memory back to the operating system.
     *
     * <p><b>Memory Management:</b>
     * This method uses {@code sun.misc.Unsafe#freeMemory(long)} to return the allocated native memory
     * to the operating system. Once deallocated, any subsequent call to {@code deallocate()}, and any
     * subsequent in-bounds call to {@link #copyToMemory(long, byte[], int, int)} or
     * {@link #copyFromMemory(long, byte[], int, int)}, throws {@link IllegalStateException} rather than
     * risking a native double-free or use-after-free (an out-of-bounds copy still throws
     * {@link IndexOutOfBoundsException} first, as in {@link ForeignMemoryOffHeapCache}). If the native
     * region has never been allocated ({@code baseAddress == 0}), this method is a harmless no-op.
     *
     * @throws IllegalStateException if the native memory region has already been deallocated
     * @see #close()
     * @see #allocate(long)
     */
    @SuppressWarnings("removal")
    @Override
    protected void deallocate() throws IllegalStateException {
        if (baseAddress == 0L) {
            return;
        }

        if (!DEALLOCATED.compareAndSet(this, 0, 1)) {
            throw new IllegalStateException("This off-heap memory region has already been deallocated");
        }

        // The region is intentionally not zeroed before being freed: freeMemory() returns it to the
        // OS, and during normal operation a slot is always fully written before it is ever read, so
        // no stale bytes are exposed. Zeroing here would only add cost.
        UNSAFE.freeMemory(baseAddress);
    }

    /**
     * Copies bytes from a Java array to off-heap memory.
     * Uses unsafe operations for efficient memory transfer, bypassing standard
     * Java array access for maximum performance. This is an internal method
     * called automatically during cache put operations (and when a disk-backed value is promoted
     * back into memory) and should not be called directly.
     *
     * <p>The method performs bounds-checked bulk memory copying via {@code sun.misc.Unsafe.copyMemory}.
     * The supplied {@code srcOffset} is a zero-based array index; this implementation validates both
     * the heap-array range and the destination native region before copying, matching
     * {@link ForeignMemoryOffHeapCache}.
     *
     * @param startPtr the destination memory address in off-heap memory. Must be a valid address
     *                 within the allocated memory region.
     * @param srcBytes the source byte array from which to copy data. Must not be null.
     * @param srcOffset the zero-based source-array index. Must be non-negative.
     * @param len the number of bytes to copy. Must be non-negative (a value of 0 performs no copy), fit at the destination address,
     *            and satisfy {@code srcOffset + len <= srcBytes.length}.
     * @throws IllegalArgumentException if {@code srcBytes} is {@code null} (including for a zero-length copy)
     * @throws IndexOutOfBoundsException if {@code srcOffset}, {@code len}, or the computed destination
     *         offset is negative or exceeds the array or allocated region bounds
     * @throws IllegalStateException if the native memory region has not been allocated or has already been deallocated
     * @see #allocate(long)
     * @see #copyFromMemory(long, byte[], int, int)
     */
    @SuppressWarnings("removal")
    @Override
    protected void copyToMemory(final long startPtr, final byte[] srcBytes, final int srcOffset, final int len)
            throws IllegalArgumentException, IndexOutOfBoundsException, IllegalStateException {
        N.checkArgNotNull(srcBytes, cs.srcBytes);

        // Validate both heap and native bounds before Unsafe.copyMemory so a negative offset
        // cannot read the byte[] object header and an out-of-range pointer cannot corrupt memory.
        // Bounds come before the deallocation check, as in ForeignMemoryOffHeapCache, whose
        // MemorySegment.copy checks bounds before the arena's liveness.
        Objects.checkFromIndexSize(srcOffset, len, srcBytes.length);
        Objects.checkFromIndexSize(startPtr - baseAddress, len, capacityInBytes);

        if (deallocated != 0) {
            throw new IllegalStateException("This off-heap memory region has been deallocated");
        }
        if (baseAddress == 0L) {
            throw new IllegalStateException("This off-heap memory region has not been allocated");
        }
        if (len == 0) {
            return;
        }

        UNSAFE.copyMemory(srcBytes, BYTE_ARRAY_BASE + srcOffset, null, startPtr, len);
    }

    /**
     * Copies bytes from off-heap memory to a Java array.
     * Uses unsafe operations for efficient memory transfer, bypassing standard
     * Java array access for maximum performance. This is an internal method
     * called automatically during cache get operations and should not be called directly.
     *
     * <p>The method performs bounds-checked bulk memory copying via {@code sun.misc.Unsafe.copyMemory}.
     * The supplied {@code destOffset} is a zero-based array index; this implementation validates both
     * the heap-array range and the source native region before copying, matching
     * {@link ForeignMemoryOffHeapCache}.
     *
     * @param startPtr the source memory address in off-heap memory from which to copy data. Must be a
     *                 valid address within the allocated memory region.
     * @param bytes the destination byte array. Must not be null and must satisfy
     *              {@code destOffset + len <= bytes.length}.
     * @param destOffset the zero-based destination-array index. Must be non-negative.
     * @param len the number of bytes to copy. Must be non-negative (a value of 0 performs no copy) and must not exceed the available
     *            space in the destination array starting from destOffset.
     * @throws IllegalArgumentException if {@code bytes} is {@code null} (including for a zero-length copy)
     * @throws IndexOutOfBoundsException if {@code destOffset}, {@code len}, or the computed source
     *         offset is negative or exceeds the array or allocated region bounds
     * @throws IllegalStateException if the native memory region has not been allocated or has already been deallocated
     * @see #allocate(long)
     * @see #copyToMemory(long, byte[], int, int)
     */
    @SuppressWarnings("removal")
    @Override
    protected void copyFromMemory(final long startPtr, final byte[] bytes, final int destOffset, final int len)
            throws IllegalArgumentException, IndexOutOfBoundsException, IllegalStateException {
        N.checkArgNotNull(bytes, cs.bytes);

        Objects.checkFromIndexSize(destOffset, len, bytes.length);
        Objects.checkFromIndexSize(startPtr - baseAddress, len, capacityInBytes);

        if (deallocated != 0) {
            throw new IllegalStateException("This off-heap memory region has been deallocated");
        }
        if (baseAddress == 0L) {
            throw new IllegalStateException("This off-heap memory region has not been allocated");
        }
        if (len == 0) {
            return;
        }

        UNSAFE.copyMemory(null, startPtr, bytes, BYTE_ARRAY_BASE + destOffset, len);
    }

    /**
     * Creates a new builder for constructing {@link OffHeapCache} instances.
     * The returned builder exposes fluent configuration for capacity, expiration policies,
     * block sizing, serializers, and optional disk spillover.
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Each call returns a fresh Builder pre-populated with default values
     * OffHeapCache.Builder<String, Data> b = OffHeapCache.builder(); // never null; a new instance each call
     *
     * // Basic configuration
     * OffHeapCache<String, Data> cache = OffHeapCache.<String, Data>builder()
     *     .capacityInMB(100)             // required; must be positive or build() throws IAE
     *     .evictDelay(60000)             // scan for expired entries every 60s
     *     .defaultLiveTime(3600000)      // 1h TTL
     *     .defaultMaxIdleTime(1800000)   // 30min idle timeout
     *     .build();                      // returns a ready-to-use OffHeapCache (native memory allocated)
     *
     * // Advanced configuration with disk spillover
     * // OffHeapStore is an interface; supply your own implementation (e.g., a file-backed store).
     * OffHeapStore<String> diskStore = myFileBackedOffHeapStore(Paths.get("/tmp/cache"));
     * OffHeapCache<String, byte[]> advancedCache = OffHeapCache.<String, byte[]>builder()
     *     .capacityInMB(200)
     *     .maxBlockSizeInBytes(16384)    // values larger than this are split across multiple slots
     *     .evictDelay(30000)
     *     .vacatingFactor(0.3f)          // evict 30% of entries (LRU first) under memory pressure
     *     .offHeapStore(diskStore)       // spill overflow entries to disk
     *     .statsTimeOnDisk(true)
     *     .build();                      // returns an application-scoped OffHeapCache
     * }</pre>
     *
     * @param <K> the type of keys used to identify cache entries
     * @param <V> the type of values stored in the cache
     * @return a new {@link Builder} instance initialized with default configuration values
     * @see Builder
     * @see Builder#build()
     */
    public static <K, V> Builder<K, V> builder() {
        return new Builder<>();
    }

    /**
     * Builder class for creating OffHeapCache instances with custom configuration.
     * Provides a fluent API for setting all cache parameters including capacity,
     * eviction policies, serialization, and disk spillover options. All setters
     * return the builder instance for method chaining.
     *
     * <p>Functional callback setters ({@code serializer}, {@code deserializer},
     * {@code testerForLoadingItemFromDiskToMemory}, and {@code storeSelector}) reject {@code null}
     * immediately; {@link #offHeapStore(OffHeapStore)} accepts {@code null} for memory-only mode. Numeric options are validated by {@link #build()}. Lombok's
     * {@code @Data} and {@code @Accessors(chain = true, fluent = true)} generate the fluent getters (and
     * {@code equals}/{@code hashCode}/{@code toString}), while all fluent setters are declared explicitly.
     * All fields have sensible defaults (except {@code capacityInMB}, which is required) and can be overridden
     * as needed before calling {@link #build()}.
     * Custom serializers, deserializers, promotion predicates, storage selectors, and
     * stores may be invoked concurrently and therefore must be thread-safe.
     *
     * <p><b>Thread Safety:</b> A builder is not thread-safe: configure it and call {@link #build()} on
     * one thread, or synchronize externally. The cache it builds is safe for concurrent use.
     *
     * <p><b>&#9888;&#65039; Store ownership:</b> A built cache assumes ownership of its configured
     * {@link OffHeapStore} and closes it during explicit early shutdown or from the cache's JVM
     * shutdown hook. If {@link #build()} fails after the native memory was allocated (an
     * {@link IllegalStateException} from registering the shutdown hook, a {@link RejectedExecutionException}
     * from scheduling maintenance, or an {@link Error} raised in between), the store is closed
     * as part of that cleanup; a failure before or during the allocation (an invalid argument, or an
     * {@link OutOfMemoryError} sizing the segment table or allocating the native region) leaves it
     * open and owned by the caller. Give a store to one cache only: calling {@code build()} again on
     * a builder that holds a store hands the same store to a second owner, which shares its key
     * namespace and closes it independently.
     *
     * <p><b>Default Values:</b>
     * <ul>
     * <li>capacityInMB: required (must be set to a positive value)</li>
     * <li>maxBlockSizeInBytes: 8192 (8KB)</li>
     * <li>evictDelay: 0 (periodic maintenance disabled, lazy expiry and pressure eviction still active)</li>
     * <li>defaultLiveTime: 0 (no TTL expiration)</li>
     * <li>defaultMaxIdleTime: 0 (no idle timeout)</li>
     * <li>vacatingFactor: 0.2 (20%)</li>
     * <li>serializer: {@code null} (use default Kryo or JSON)</li>
     * <li>deserializer: {@code null} (use default Kryo or JSON)</li>
     * <li>offHeapStore: {@code null} (memory-only mode)</li>
     * <li>statsTimeOnDisk: {@code false}</li>
     * <li>testerForLoadingItemFromDiskToMemory: {@code null} (no auto-promotion)</li>
     * <li>storeSelector: {@code null} (default routing)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b>
     * <pre>{@code
     * // Simple cache with basic settings
     * OffHeapCache<String, Data> cache = OffHeapCache.<String, Data>builder()
     *     .capacityInMB(100)
     *     .evictDelay(60000)
     *     .defaultLiveTime(3600000)
     *     .build();
     *
     * // Advanced cache with disk spillover
     * // OffHeapStore is an interface; supply your own implementation (e.g., a file-backed store).
     * OffHeapStore<String> diskStore = myFileBackedOffHeapStore(Paths.get("/tmp/cache"));
     * OffHeapCache<String, Data> advancedCache = OffHeapCache.<String, Data>builder()
     *     .capacityInMB(100)
     *     .maxBlockSizeInBytes(16384)
     *     .evictDelay(60000)
     *     .vacatingFactor(0.3f)
     *     .offHeapStore(diskStore)
     *     .statsTimeOnDisk(true)
     *     .build();
     *
     * // Cache with custom serialization
     * OffHeapCache<String, User> customCache = OffHeapCache.<String, User>builder()
     *     .capacityInMB(50)
     *     .serializer((user, os) -> customSerializer.serialize(user, os))
     *     .deserializer((bytes, type) -> customDeserializer.deserialize(bytes))
     *     .build();
     * }</pre>
     *
     * @param <K> the type of keys used to identify cache entries
     * @param <V> the type of values stored in the cache
     * @see OffHeapCache#builder()
     */
    @Data
    @Accessors(chain = true, fluent = true)
    public static class Builder<K, V> {

        /**
         * Creates a new builder instance with default configuration values.
         * Set {@code capacityInMB} to a positive value before calling {@link #build()}.
         * Prefer the factory method {@link OffHeapCache#builder()} over invoking this constructor directly.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * // Prefer the factory; OffHeapCache.builder() simply returns new Builder()
         * OffHeapCache.Builder<String, Data> builder = OffHeapCache.builder(); // never null
         *
         * // Setters are fluent (chain = true): each returns this same builder instance
         * builder.capacityInMB(100)      // required; positive
         *        .evictDelay(60000)
         *        .defaultLiveTime(3600000); // returns the same builder reference
         *
         * OffHeapCache<String, Data> cache = builder.build(); // allocates native memory for an application-scoped cache
         * }</pre>
         */
        public Builder() {
            // Default constructor with default values
        }

        /**
         * The total off-heap memory capacity in megabytes.
         * This is a required field and must be set to a positive value before calling {@link #build()}.
         * The actual capacity will be {@code capacityInMB * 1048576L} bytes.
         *
         * <p>Default: 0 (must be set to a positive value)
         */
        private int capacityInMB;

        /**
         * Maximum size of a single memory block in bytes.
         * Values larger than this are split across multiple blocks.
         * Must be {@code 0} (replaced with the default 8192 by {@link #build()}) or between 1024 and
         * {@code SEGMENT_SIZE} (1,048,576), and is rounded up to the
         * nearest multiple of {@code MIN_BLOCK_SIZE} (64 bytes).
         * Larger blocks reduce the number of slots needed for large values; each segment is
         * dedicated to a single slot size and may have an unused tail when that size does not divide it.
         *
         * <p>Default: 8192 bytes (8KB)
         */
        private int maxBlockSizeInBytes = DEFAULT_MAX_BLOCK_SIZE;

        /**
         * Delay between eviction runs in milliseconds.
         * Controls how frequently the cache scans for expired entries and reclaims empty segments.
         * Use 0 or negative to disable periodic maintenance (expired entries are still removed lazily on access).
         *
         * <p>Default: 0 (periodic maintenance disabled)
         */
        private long evictDelay;

        /**
         * Default time-to-live for cache entries in milliseconds.
         * Entries older than this are considered expired and removed.
         * Use 0 or negative for no TTL expiration.
         * Can be overridden per entry in {@code put} operations.
         *
         * <p>Default: 0 (no TTL expiration)
         */
        private long defaultLiveTime;

        /**
         * Default maximum idle time for cache entries in milliseconds.
         * Entries not accessed within this duration are considered expired and removed.
         * Use 0 or negative for no idle timeout.
         * Can be overridden per entry in {@code put} operations.
         *
         * <p>Default: 0 (no idle timeout)
         */
        private long defaultMaxIdleTime;

        /**
         * Target fraction of memory entries reclaimed by a pressure eviction pass. The pass
         * counts expired entries toward the target before choosing live entries by access time.
         * A value of {@code 0.0} selects the default ({@code 0.2}).
         *
         * <p>Default: 0.2 (20%)
         */
        private float vacatingFactor = DEFAULT_VACATING_FACTOR;

        /**
         * Custom serializer for converting values to byte streams.
         * The serializer receives the value and a ByteArrayOutputStream, and should write
         * the complete serialized form to the stream. Primitive {@code byte[]} and
         * {@link java.nio.ByteBuffer} values use the cache's direct raw-byte paths and do not
         * invoke this serializer.
         *
         * <p>Default: {@code null} (uses Kryo if available, otherwise JSON)
         */
        private BiConsumer<? super V, ByteArrayOutputStream> serializer;

        /**
         * Custom deserializer for converting byte arrays back to values.
         * The function receives the byte array and type information, and should return
         * the deserialized value instance. Primitive {@code byte[]} and
         * {@link java.nio.ByteBuffer} values use the cache's direct raw-byte paths and do not
         * invoke this deserializer.
         *
         * <p>The function receives a cache-owned working array and may decode it in place. When a
         * disk read may be promoted to off-heap memory, the cache preserves a separate pristine
         * copy for that promotion.
         *
         * <p>Default: {@code null} (uses Kryo if available, otherwise JSON)
         */
        private BiFunction<byte[], Type<V>, ? extends V> deserializer;

        /**
         * Optional disk store for spillover when memory is full.
         * When configured, values that don't fit in memory can be stored to disk instead of being rejected.
         * The disk store manages persistence and retrieval of overflow entries.
         *
         * <p>Default: {@code null} (memory-only mode)
         */
        private OffHeapStore<K> offHeapStore;

        /**
         * Whether to collect detailed disk I/O timing statistics.
         * When {@code true}, tracks min/max/average read and write times to disk.
         * This has minimal performance overhead and is useful for monitoring disk performance.
         * Only applies when {@link #offHeapStore(OffHeapStore)} is configured.
         *
         * <p>Default: {@code false}
         */
        private boolean statsTimeOnDisk;

        /**
         * Predicate to determine when to load items from disk back to memory based on access patterns.
         * The predicate receives:
         * <ul>
         * <li>{@link ActivityPrint} - access pattern statistics for the entry</li>
         * <li>{@link Integer} - size of the entry in bytes</li>
         * <li>{@link Long} - I/O elapsed time in milliseconds</li>
         * </ul>
         * Return {@code true} to promote the value from disk to memory.
         * Treat the supplied live {@link ActivityPrint} as read-only. A successful promotion preserves
         * the original TTL deadline, latest access time, idle limit, and access count.
         * Only applies when {@link #offHeapStore(OffHeapStore)} is configured.
         *
         * <p>Default: {@code null} (automatic promotion disabled)
         */
        private TriPredicate<ActivityPrint, Integer, Long> testerForLoadingItemFromDiskToMemory;

        /**
         * Function to determine storage location for each put operation.
         * The function receives the key, value, and size (in bytes), and should return:
         * <ul>
         * <li>0 - default routing (try memory first, fallback to disk if memory unavailable)</li>
         * <li>1 - memory only (never store to disk, operation fails if memory unavailable)</li>
         * <li>2 - disk only (always store to disk via {@link #offHeapStore(OffHeapStore)}, skip memory; the value is
         * also never promoted into memory by {@link #testerForLoadingItemFromDiskToMemory(TriPredicate)})</li>
         * </ul>
         * The selector is evaluated for every put. Disk routing requires an
         * {@link #offHeapStore(OffHeapStore)}; without one, disk-only puts return {@code false}.
         * Any other return value, including {@code null}, makes the put throw
         * {@link IllegalArgumentException}.
         *
         * <p>Default: {@code null} (default routing behavior)
         */
        private TriFunction<? super K, ? super V, Integer, Integer> storeSelector;

        /**
         * Sets the total off-heap memory capacity in megabytes ({@code capacityInMB * 1048576L} bytes).
         * Must be set to a positive value before calling {@link #build()}.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.capacityInMB(64);   // reserves 64 MiB when build() runs
         * }</pre>
         *
         * @param capacityInMB the total off-heap memory capacity in megabytes
         * @return this builder
         */
        public Builder<K, V> capacityInMB(final int capacityInMB) {
            this.capacityInMB = capacityInMB;
            return this;
        }

        /**
         * Sets the maximum size of a single memory block in bytes.
         * Must be {@code 0} (replaced with the default {@code 8192} by {@link #build()}) or between
         * {@code 1024} and {@code 1,048,576} (rounded up to a multiple of {@code 64} bytes).
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.maxBlockSizeInBytes(4100);   // rounds up to 4160 bytes at build time
         * }</pre>
         *
         * @param maxBlockSizeInBytes the maximum block size in bytes
         * @return this builder
         */
        public Builder<K, V> maxBlockSizeInBytes(final int maxBlockSizeInBytes) {
            this.maxBlockSizeInBytes = maxBlockSizeInBytes;
            return this;
        }

        /**
         * Sets the delay in milliseconds between background expiration sweeps and empty-segment reclamation passes.
         * A non-positive value disables periodic maintenance. Expiration on access and
         * asynchronous eviction under memory pressure remain active.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.evictDelay(0);   // disables periodic scans, leaving expiry on access enabled
         * }</pre>
         *
         * @param evictDelay the maintenance delay in milliseconds
         * @return this builder
         */
        public Builder<K, V> evictDelay(final long evictDelay) {
            this.evictDelay = evictDelay;
            return this;
        }

        /**
         * Sets the default time-to-live (TTL) for cache entries in milliseconds.
         * Use {@code 0} or negative for no default TTL expiration.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.defaultLiveTime(900_000);   // caps the lifetime at 15 minutes even for frequent reads
         * }</pre>
         *
         * @param defaultLiveTime the default TTL in milliseconds
         * @return this builder
         */
        public Builder<K, V> defaultLiveTime(final long defaultLiveTime) {
            this.defaultLiveTime = defaultLiveTime;
            return this;
        }

        /**
         * Sets the default maximum idle time for cache entries in milliseconds.
         * Use {@code 0} or negative for no default idle timeout.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.defaultMaxIdleTime(30_000);   // expires entries after 30 seconds without access
         * }</pre>
         *
         * @param defaultMaxIdleTime the default maximum idle time in milliseconds
         * @return this builder
         */
        public Builder<K, V> defaultMaxIdleTime(final long defaultMaxIdleTime) {
            this.defaultMaxIdleTime = defaultMaxIdleTime;
            return this;
        }

        /**
         * Sets the target fraction of memory-resident entries to reclaim under memory pressure.
         * Expired entries count toward the target. The pass then chooses the least recently
         * accessed entries, sparing any read or replaced since selection. A value of
         * {@code 0.0f} selects the default ({@code 0.2f}).
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.vacatingFactor(0.25f);   // targets a quarter of the in-memory entries under pressure
         * }</pre>
         *
         * @param vacatingFactor the vacating fraction in {@code [0.0, 1.0]}
         * @return this builder
         */
        public Builder<K, V> vacatingFactor(final float vacatingFactor) {
            this.vacatingFactor = vacatingFactor;
            return this;
        }

        /**
         * Sets the optional disk spillover store, or {@code null} for memory-only mode.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.offHeapStore(store);   // transfers the dedicated store to the cache at build time
         * }</pre>
         *
         * @param offHeapStore the spillover store, or {@code null}
         * @return this builder
         */
        public Builder<K, V> offHeapStore(final OffHeapStore<K> offHeapStore) {
            this.offHeapStore = offHeapStore;
            return this;
        }

        /**
         * Sets whether disk read and write timing statistics are recorded when an {@link OffHeapStore} is configured.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * builder.offHeapStore(store).statsTimeOnDisk(true);   // includes disk timings in stats()
         * }</pre>
         *
         * @param statsTimeOnDisk {@code true} to record disk I/O timing statistics, {@code false} otherwise
         * @return this builder
         */
        public Builder<K, V> statsTimeOnDisk(final boolean statsTimeOnDisk) {
            this.statsTimeOnDisk = statsTimeOnDisk;
            return this;
        }

        /**
         * Sets the serializer used to convert values to byte streams.
         * Write the full payload to the supplied stream. Do not retain the stream or its
         * backing array, which the cache recycles after the put. Raw {@code byte[]} and
         * {@link java.nio.ByteBuffer} values bypass this callback.
         * If you leave the deserializer unset, write the ordinary Kryo parser format when
         * Kryo is available, or the ordinary JSON parser format otherwise.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * // Pair this writer with a UTF-8 reader on a String-valued cache.
         * builder.serializer((text, out) -> {
         *     byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
         *     out.write(bytes, 0, bytes.length);   // writes the payload without a length prefix
         * });
         * }</pre>
         *
         * @param serializer the serializer to use
         * @return this builder
         * @throws IllegalArgumentException if {@code serializer} is {@code null}
         */
        public Builder<K, V> serializer(final BiConsumer<? super V, ByteArrayOutputStream> serializer) throws IllegalArgumentException {
            N.checkArgNotNull(serializer, cs.serializer);

            this.serializer = serializer;
            return this;
        }

        /**
         * Sets the deserializer used to reconstruct values from byte arrays.
         * The callback may decode the supplied bytes in place and must return a non-null value.
         * Raw {@code byte[]} and {@link java.nio.ByteBuffer} values bypass this callback.
         * If you leave the serializer unset, this callback receives the ordinary Kryo parser
         * format when Kryo is available, or the ordinary JSON parser format otherwise.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * // Read the raw UTF-8 bytes produced by the matching String serializer.
         * builder.deserializer((bytes, type) -> new String(bytes, StandardCharsets.UTF_8));   // also handles empty strings
         * }</pre>
         *
         * @param deserializer the deserializer to use
         * @return this builder
         * @throws IllegalArgumentException if {@code deserializer} is {@code null}
         */
        public Builder<K, V> deserializer(final BiFunction<byte[], Type<V>, ? extends V> deserializer) throws IllegalArgumentException {
            N.checkArgNotNull(deserializer, cs.deserializer);

            this.deserializer = deserializer;
            return this;
        }

        /**
         * Sets the predicate used to decide whether an item should be loaded from disk to memory.
         * The arguments are the entry's live {@link ActivityPrint} (treat as read-only), its
         * serialized size in bytes, and the elapsed store read time in whole milliseconds.
         * Returning {@code true} requests promotion if the value still fits and has not expired.
         * The cache skips this predicate for values the {@link #storeSelector(TriFunction)}
         * routed disk-only ({@code 2}) and for values that cannot fit even in an empty cache.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * // Request promotion for small entries whose disk reads take at least five milliseconds.
         * builder.testerForLoadingItemFromDiskToMemory(
         *         (activity, bytes, millis) -> bytes <= 4096 && millis >= 5);   // applies to spillover entries
         * }</pre>
         *
         * @param testerForLoadingItemFromDiskToMemory the predicate to use
         * @return this builder
         * @throws IllegalArgumentException if {@code testerForLoadingItemFromDiskToMemory} is {@code null}
         */
        public Builder<K, V> testerForLoadingItemFromDiskToMemory(final TriPredicate<ActivityPrint, Integer, Long> testerForLoadingItemFromDiskToMemory)
                throws IllegalArgumentException {
            N.checkArgNotNull(testerForLoadingItemFromDiskToMemory, cs.testerForLoadingItemFromDiskToMemory);

            this.testerForLoadingItemFromDiskToMemory = testerForLoadingItemFromDiskToMemory;
            return this;
        }

        /**
         * Sets the function used to choose the storage location for a put operation.
         * The selector receives the key, the original value and the serialized size in bytes.
         * Leave the value unchanged. Return {@code 0} to try memory with disk fallback,
         * {@code 1} for memory only or {@code 2} for disk only. A disk-only put without
         * a store returns {@code false}. Any other result, including {@code null}, causes
         * the put to throw {@link IllegalArgumentException}.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * // Keep large values on disk. Smaller values can still spill to the store.
         * builder.offHeapStore(store).storeSelector(
         *         (key, value, bytes) -> bytes > 65_536 ? 2 : 0);   // disk only above 64 KiB
         * }</pre>
         *
         * @param storeSelector the storage selector to use
         * @return this builder
         * @throws IllegalArgumentException if {@code storeSelector} is {@code null}
         */
        public Builder<K, V> storeSelector(final TriFunction<? super K, ? super V, Integer, Integer> storeSelector) throws IllegalArgumentException {
            N.checkArgNotNull(storeSelector, cs.storeSelector);

            this.storeSelector = storeSelector;
            return this;
        }

        /**
         * Builds and returns a new {@link OffHeapCache} with the current builder settings.
         * All configured values are forwarded to the full constructor, where they are validated.
         * If {@code maxBlockSizeInBytes} is {@code 0}, the default block size (8192)
         * is applied.
         *
         * <p><b>Memory Management:</b>
         * Calling this method immediately allocates native memory using {@code sun.misc.Unsafe}.
         * The cache registers a JVM shutdown hook for application-lifetime cleanup; call
         * {@link OffHeapCache#close()} only to release it deliberately before JVM shutdown.
         *
         * <p><b>Usage Examples:</b>
         * <pre>{@code
         * // Basic cache with required fields
         * OffHeapCache<String, Data> cache = OffHeapCache.<String, Data>builder()
         *     .capacityInMB(200)
         *     .evictDelay(60000)
         *     .vacatingFactor(0.3f)
         *     .build();                              // application-scoped cache; native memory now allocated
         * cache.put("key", data);                    // returns true once the value is stored
         * Data retrieved = cache.getOrNull("key");   // returns the stored value, or null if absent
         *
         * // maxBlockSizeInBytes(0) is replaced with the default 8192 (does NOT throw)
         * OffHeapCache<String, Data> defaultBlock = OffHeapCache.<String, Data>builder()
         *     .capacityInMB(100)
         *     .maxBlockSizeInBytes(0)        // 0 -> default block size 8192
         *     .build();                      // returns an application-scoped cache
         *
         * // Invalid configuration is rejected by build()
         * OffHeapCache.<String, Data>builder().build();                                          // throws IllegalArgumentException (capacityInMB not positive)
         * OffHeapCache.<String, Data>builder().capacityInMB(8).maxBlockSizeInBytes(512).build(); // throws IllegalArgumentException (non-zero, < 1024)
         *
         * // Advanced cache with disk spillover
         * // OffHeapStore is an interface; supply your own implementation (e.g., a file-backed store).
         * OffHeapStore<String> store = myFileBackedOffHeapStore(Paths.get("/tmp/cache"));
         * OffHeapCache<String, Data> advancedCache = OffHeapCache.<String, Data>builder()
         *     .capacityInMB(100)
         *     .maxBlockSizeInBytes(16384)
         *     .evictDelay(30000)
         *     .defaultLiveTime(3600000)
         *     .defaultMaxIdleTime(1800000)
         *     .vacatingFactor(0.25f)
         *     .offHeapStore(store)
         *     .statsTimeOnDisk(true)
         *     .build();                      // returns an application-scoped cache backed by memory + disk spillover
         * }</pre>
         *
         * @return a new {@link OffHeapCache} instance configured with the builder settings
         * @throws IllegalArgumentException if {@code capacityInMB} is not positive, if
         *                                  {@code maxBlockSizeInBytes} is non-zero and outside
         *                                  [1024, 1048576] (a value of 0 is replaced with the default 8192),
         *                                  or if {@code vacatingFactor} is NaN or outside [0.0, 1.0]
         * @throws OutOfMemoryError if native memory allocation fails, or if the Java heap cannot hold the
         *                          cache's per-megabyte segment bookkeeping (possible for a very large {@code capacityInMB})
         * @throws RejectedExecutionException if {@code evictDelay} is positive and the maintenance scheduler rejects its task
         * @throws IllegalStateException if the JVM is already shutting down when the cache registers its shutdown hook
         */
        public OffHeapCache<K, V> build() throws IllegalArgumentException, OutOfMemoryError, IllegalStateException, RejectedExecutionException {
            return new OffHeapCache<>(capacityInMB, maxBlockSizeInBytes == 0 ? DEFAULT_MAX_BLOCK_SIZE : maxBlockSizeInBytes, evictDelay, defaultLiveTime,
                    defaultMaxIdleTime, vacatingFactor, serializer, deserializer, offHeapStore, statsTimeOnDisk, testerForLoadingItemFromDiskToMemory,
                    storeSelector);
        }
    }
}
